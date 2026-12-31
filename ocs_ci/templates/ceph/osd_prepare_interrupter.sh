#!/bin/bash
# RHSTOR-10127. Privileged hostPID pod on an isolated worker with host /dev.
# Wait for the test to confirm the prepare pod before sending any signal.
set -euo pipefail
: "${TARGET_DISK_ID:?missing spare PV disk ID}"
MKFS='ceph-os[d].*--mkfs'
TARGET=/dev/disk/by-id/$TARGET_DISK_ID
result=resumed
stopped=()

die() { echo "$*" >&2; exit 1; }
info() { echo "INFO $*"; }
state() { ps -o stat= -p "$1"; }
parent() { ps -o ppid= -p "$1" | tr -d ' '; }
matches() { tr '\0' ' ' <"/proc/$1/cmdline" | grep -E "$2" >/dev/null; }
in_pod() { tr '_' '-' <"/proc/$1/cgroup" | grep -F "pod$uid" >/dev/null; }

# Treat a missing PID or zombie as exited. Other inspection errors are fatal.
alive() {
    local status
    [[ -d /proc/$1 ]] || return 1
    if ! status=$(state "$1"); then
        [[ ! -d /proc/$1 ]] || die "Cannot read PID $1"
        return 1
    fi
    [[ -n $status ]] || die "Missing state for PID $1"
    [[ $status != Z* ]]
}

check_pause() {
    local pid
    for pid in "${stopped[@]}"; do
        in_pod "$pid" && [[ $(state "$pid") == T* ]] || die "Lost pause of PID $pid"
    done
}

resume() {
    in_pod "$1" && kill -CONT "$1" || return 1
    for _ in {1..10}; do
        case $(state "$1") in
            R*|S*|D*) in_pod "$1" || [[ ! -d /proc/$1 ]]; return ;;
            Z*) return 0 ;;
            '') [[ ! -d /proc/$1 ]]; return ;;
            T*) sleep 0.1 ;;
            *) return 1 ;;
        esac
    done
    return 1
}

cleanup() {
    local rc=$? pid
    trap '' TERM INT
    for pid in "${stopped[@]}"; do
        resume "$pid" || { echo "Cannot verify resume of PID $pid" >&2; rc=1; }
    done
    (( rc == 0 )) || result=error
    echo "WATCH $result"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 1' TERM INT

# Rebuild the process tree immediately before interrupting it.
check_tree() {
    local pid ancestor
    in_pod "$mkfs" && matches "$mkfs" "$MKFS" && [[ $(parent "$mkfs") == "$volume" ]] ||
        die "Original mkfs changed"
    matches "$volume" ceph-volume && in_pod "$volume" || die "Unexpected mkfs parent"
    pids=$(pgrep -f "$MKFS")
    grep -Fxq "$mkfs" <<<"$pids" || die "Original mkfs exited"
    for pid in $pids; do
        in_pod "$pid" || die "Other prepare on worker"
        ancestor=$pid
        while [[ $ancestor != "$mkfs" ]]; do
            ancestor=$(parent "$ancestor")
            (( ancestor > 1 )) || die "Unrelated mkfs $pid"
        done
    done
}

# Match device numbers across the prepare and host mount namespaces.
check_disk() {
    [[ -b $disk && -b $TARGET && $(readlink -f "$TARGET") == "$target" ]] ||
        die "Target disk changed"
    [[ $(stat -Lc %t:%T "$disk") == "$devno" ]] || die "Device number changed"
    local sys=/sys/class/block/${disk##*/} source sources swaps holders
    if [[ $disk != "$target" ]]; then
        grep -q '^CRYPT-LUKS' "$sys/dm/uuid" &&
            [[ $(ls "$sys/slaves") == "${target##*/}" ]] || die "Unexpected LUKS mapping"
    fi
    holders=$(ls -A "$sys/holders")
    [[ ! -e $sys/partition && -z $holders ]] ||
        die "$disk is a partition or has holders"
    [[ $(lsblk -nr -o KNAME "$disk") == "${disk##*/}" ]] || die "$disk has children"
    awk -v dev="$major:$minor" '$3 == dev {exit 1}' /proc/1/mountinfo ||
        die "$disk is mounted"
    sources=$(awk '{for(i=1;i<=NF;i++) if($i=="-") print $(i+2)}' /proc/1/mountinfo)
    swaps=$(awk 'NR>1 {print $1}' /proc/swaps)
    for source in $sources $swaps; do
        [[ $source != /dev/* || $(readlink -f "$source") != "$disk" ]] || die "$disk in use"
    done
}

# Read exactly the label blocks that fit on this device, including backup copies.
metadata() {
    local offset
    for offset in "${offsets[@]}"; do
        dd if="$disk" bs=4096 skip="$offset" count=1 iflag=direct status=none || return 1
    done > /tmp/metadata
    [[ $(stat -c %s /tmp/metadata) == $((${#offsets[@]} * 4096)) ]] || return 1
    sha256sum /tmp/metadata
}

check_writers() {
    if pgrep -f "$MKFS" >/dev/null; then
        die "Another mkfs started"
    else
        [[ $? == 1 ]] || die "Cannot check remaining writers"
    fi
}

# Write a partial label only after the test confirms the disposable spare.
tear_label() {
    local offset input=/tmp/torn
    # The test must recheck the Job, pod and PV binding before any writes.
    local mode=raw initial
    [[ $disk == "$target" ]] || mode=luks
    initial=$(metadata)
    local deadline=$((SECONDS + 120))
    until [[ -e /tmp/tear-$mode-$uid ]]; do
        (( SECONDS < deadline )) || die "Missing target confirmation for $mode $uid"
        check_pause
        sleep 1
    done
    [[ $(metadata) == "$initial" ]] || die "Label changed before injection"
    signature || die "Missing BlueStore signature"
    head -c 64 /tmp/metadata > /tmp/torn
    truncate -s 4096 /tmp/torn
    for offset in "${offsets[@]}"; do
        check_pause
        check_disk
        check_writers
        dd if="$input" of="$disk" bs=4096 seek="$offset" count=1 oflag=direct conv=notrunc status=none
        input=/dev/zero
    done
}

show_label() {
    rc=0
    label=$(ceph-bluestore-tool show-label --dev "$disk" 2>&1) || rc=$?
    info "show-label rc=$rc: ${label:0:300}"
    # An unreadable label also ends with "(2) No such file or directory", so match it first.
    if (( rc != 0 )) &&
        grep -Eqi 'no valid bdev label|(unable|failed) to decode .*label|label.*(corrupt|invalid|crc|end_of_buffer)' <<<"$label"; then
        return
    fi
    if grep -Eqi 'permission denied|operation not permitted|input/output error|i/o error|no such (file|device)|busy' <<<"$label"; then
        die "Cannot access $disk"
    fi
    (( rc == 0 )) || die "Unrecognized label error"
}

echo "WATCH armed"
until mkfs=$(pgrep -of "$MKFS"); do sleep 0.1; done
# Keep the pod available for the marker write even if mkfs finishes first.
until compgen -G '/tmp/target-*' >/dev/null; do sleep 0.05; done
targets=(/tmp/target-*)
(( ${#targets[@]} == 1 )) || die "Ambiguous prepare pod"
alive "$mkfs" || { result=blocked; exit 0; }
uid=${targets[0]#/tmp/target-}
volume=$(parent "$mkfs")
check_tree
data=$(tr '\0' ' ' <"/proc/$mkfs/cmdline" | sed -n 's/.*--osd-data \([^ ]*\).*/\1/p')
[[ $data == /* ]] || die "Missing OSD data directory"
raw=$(readlink "/proc/$mkfs/root$data/block")
[[ $raw == /* ]] || die "Unexpected block link"
devno=$(stat -Lc %t:%T "/proc/$mkfs/root$raw")
major=$((16#${devno%:*}))
minor=$((16#${devno#*:}))
sys=$(readlink -e "/sys/dev/block/$major:$minor")
disk=/dev/${sys##*/}
target=$(readlink -e "$TARGET")
check_disk
info "target=$TARGET backing=$target device=$disk pod=$uid mkfs=$mkfs ceph-volume=$volume"

signature() {
    dd if="$disk" of=/tmp/header bs=4096 count=1 iflag=direct status=none || die "Read failed"
    [[ $(stat -c %s /tmp/header) == 4096 ]] || die "Short signature read"
    [[ $(head -c 22 /tmp/header) == 'bluestore block device' ]]
}
until signature; do alive "$mkfs" || die "mkfs exited"; sleep 0.05; done
check_disk
check_tree
pid=$(parent "$volume")
while (( pid > 1 )) && in_pod "$pid"; do
    if matches "$pid" 'rook ceph osd provisio[n]'; then
        [[ $(state "$pid") =~ ^[RSD] ]] || die "Provisioner unavailable or already stopped"
        # Defer termination until cleanup knows which provisioner to resume.
        interrupted=0
        trap 'interrupted=1' TERM INT
        kill -STOP "$pid"
        stopped+=("$pid")
        trap 'exit 1' TERM INT
        (( interrupted == 0 )) || exit 1
    fi
    pid=$(parent "$pid")
done
(( ${#stopped[@]} )) || die "No target provisioner"
for pid in "${stopped[@]}"; do
    for _ in {1..50}; do [[ $(state "$pid") == T* ]] && break; sleep 0.1; done
done
check_pause
check_tree
info "stopped=${stopped[*]} mkfs tree=${pids//$'\n'/ }"
alive "$mkfs" || die "mkfs already exited"
kill -KILL "$mkfs"
for pid in $pids; do
    if [[ $pid != "$mkfs" ]] && alive "$pid"; then
        in_pod "$pid" && kill -KILL "$pid" || die "Cannot stop $pid"
    fi
done
for pid in $pids "$volume"; do
    for _ in {1..600}; do alive "$pid" || break; sleep 0.2; done
    alive "$pid" && die "Writer $pid still running"
done
check_writers
check_pause
echo "WATCH paused"
size=$(blockdev --getsize64 "$disk")
(( size >= 4096 )) || die "Invalid disk size"
offsets=(0)
for n in 262144 2621440 26214400 262144000; do
    (( (n + 1) * 4096 <= size )) && offsets+=("$n")
done
show_label
tear_label
info "Simulated torn label"
show_label
(( rc != 0 )) && signature || die "Expected a signature with an unreadable label"

python3 - "$disk" "$target" <<'PY'
import json, os, subprocess, sys
targets = set(sys.argv[1:])
for args in ([], [sys.argv[1]]):
    data = json.loads(subprocess.check_output(["ceph-volume", "raw", "list", *args, "--format", "json"]))
    print("raw list", args or "all", str(data)[:300])
    if not isinstance(data, dict) or (args and data):
        sys.exit("Unexpected raw inventory")
    for key, osd in data.items():
        if not isinstance(osd, dict) or any(os.path.realpath(p) in targets for p in (key, osd.get("device", ""))):
            sys.exit("Invalid entry or target present in raw inventory")
PY
check_pause
before=$(metadata)
info "metadata checksum: $before"
echo "WATCH verified"
until [[ -e /tmp/resume ]]; do check_pause; sleep 1; done
check_pause
after=$(metadata)
[[ $before == "$after" ]] || die "Metadata changed during pause"
