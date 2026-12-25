#!/bin/sh
# Interrupt an OSD prepare at the initial BlueStore metadata write and hold it
# paused until /tmp/resume is created. Based on RHSTOR-10127, comment 19751670.
#
# Runs as root in a privileged hostPID pod with the host /dev mounted.
# WARNING: affects ALL matching processes visible on the node. Use it only on an
# isolated test worker with a single prepare attempt.
set -eu

MKFS="ceph-os[d].*--mkfs"
PROVISION="rook ceph osd provisio[n]"

report() { echo "WATCH $1"; }
die() { echo "$*" >&2; exit 1; }
# Set to the ceph-volume PID while it is stopped and not yet killed
STOPPED_VOLUME_PID=""
# Always let the Rook provisioner continue, so that it detects the exit of
# its child processes and retries the prepare. A ceph-volume process left
# stopped by an early termination is killed, so that it cannot block the retry.
cleanup() {
    rc=$?
    [ -z "$STOPPED_VOLUME_PID" ] || kill -KILL "$STOPPED_VOLUME_PID" 2>/dev/null || true
    pkill -CONT -f "$PROVISION" || true
    if [ "$rc" -eq 0 ]; then report resumed; else report error; fi
}
trap cleanup EXIT
trap 'exit 0' TERM INT

report armed
until MKFS_PID=$(pgrep -of "$MKFS"); do sleep 0.1; done

OSD_DATA=$(tr '\0' ' ' </proc/$MKFS_PID/cmdline | sed 's/.*--osd-data \([^ ]*\).*/\1/')
BLOCK=$(readlink "/proc/$MKFS_PID/root$OSD_DATA/block")
VOLUME_PID=$(ps -o ppid= -p "$MKFS_PID" | tr -d ' ')

until [ "$(dd if="$BLOCK" bs=4096 count=1 iflag=direct 2>/dev/null | head -c 22)" = "bluestore block device" ]; do
    sleep 0.05
done

# Pause the provisioner and ceph-volume, then terminate the OSD mkfs and ceph-volume
pkill -STOP -f "$PROVISION"
kill -STOP "$VOLUME_PID"
STOPPED_VOLUME_PID=$VOLUME_PID
pkill -KILL -f "$MKFS" || true
kill -KILL "$VOLUME_PID"
STOPPED_VOLUME_PID=""
report paused

# The disk must keep a BlueStore signature, an unreadable label and no usable OSD
if ceph-bluestore-tool show-label --dev "$BLOCK" >/dev/null 2>&1; then
    die "BlueStore label of $BLOCK is already readable"
fi
[ "$(ceph-volume raw list "$BLOCK" --format json | tr -d ' \n')" = "{}" ] ||
    die "ceph-volume raw list reports a usable OSD on $BLOCK"
report verified

until [ -e /tmp/resume ]; do sleep 1; done
