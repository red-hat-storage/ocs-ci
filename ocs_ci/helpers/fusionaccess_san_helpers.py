"""
Helper functions for the Fusion Access Metro-DR SAN disk failure test cases.

The SAN disks are taken away from the cluster under test on the FlashSystem
array through :class:`ocs_ci.utility.flashsystem.FlashSystem`. The Fusion
Access DR application wrappers and checks come from
:mod:`ocs_ci.helpers.fusionaccess_dr_helpers`.
"""

import logging
import subprocess
import time

from ocs_ci.framework import config
from ocs_ci.helpers.fusionaccess_dr_helpers import (
    CONTINUOUS_IO_SERVICE_NAME,
    get_filesystem_names,
    get_localdisks_for_filesystem,
    switch_to_app_primary,
)
from ocs_ci.ocs import constants, scale_dr_helpers
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    FlashSystemConnectionError,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility.flashsystem import FlashSystem, get_localdisk_wwns, normalize_wwn
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

# A SAN-disk-only outage does not reliably make GPFS raise the SGPanic event
# and unmount the filesystem the way a full node/cluster shutdown does -
# tracked as bug 12621. See verify_sgpanic_event_recorded().
SGPANIC_EVENT_REASON = "SGPanic"


def get_san_disks():
    """
    Get the topology of the SAN disks of the current cluster.

    Returns:
        dict: LocalDisk resource name mapped to the 32 character WWN of the
            SAN volume backing it

    Raises:
        UnexpectedBehaviour: If the cluster has no SAN disk

    """
    disks = get_localdisk_wwns()
    if not disks:
        raise UnexpectedBehaviour("No SAN disk (LocalDisk) found on the cluster")
    logger.info(f"SAN disk topology of the cluster: {disks}")
    return disks


def get_active_io_san_disk():
    """
    Find the SAN disk that is actively serving IO.

    The LocalDisks backing each filesystem are found through the
    ``scale.spectrum.ibm.com/filesystem`` label (see
    :func:`ocs_ci.helpers.fusionaccess_dr_helpers.get_localdisks_for_filesystem`) -
    those are the disks the applications' IO goes to, the other LocalDisks are
    not part of any filesystem. When the filesystems have several disks the
    first one by name is returned.

    Returns:
        tuple: (LocalDisk name, WWN) of a disk used by a filesystem

    Raises:
        UnexpectedBehaviour: If no filesystem has a disk

    """
    active = set()
    for fs_name in get_filesystem_names():
        disk_names = [
            disk["metadata"]["name"] for disk in get_localdisks_for_filesystem(fs_name)
        ]
        logger.info(f"Filesystem {fs_name} uses LocalDisk(s) {disk_names}")
        active.update(disk_names)

    if not active:
        raise UnexpectedBehaviour(
            "No filesystem has a LocalDisk, cannot tell which SAN disk is serving IO"
        )
    disk_name = sorted(active)[0]
    if len(active) > 1:
        logger.warning(
            f"{len(active)} SAN disks are in use by filesystems {sorted(active)}, "
            f"using {disk_name}"
        )
    logger.info(f"SAN disk {disk_name} is actively serving IO")
    return disk_name, normalize_wwn(disk_name)


class SanDiskOutage:
    """
    Take SAN disks away from the cluster under test on the FlashSystem array
    and bring them back, as a failure that can be undone safely.

    The array is only reached through :class:`ocs_ci.utility.flashsystem.FlashSystem`,
    which scopes every change to the PBHA storage partition and by default to
    the hosts of the current cluster, so the peer cluster keeps its paths.
    The context that is active when the object is created decides which
    cluster is affected.

    This is not just a thin wrapper around
    :meth:`ocs_ci.utility.flashsystem.FlashSystem.detached_lun` - that is a
    single-WWN context manager that expects the SSH connection to stay open
    for its whole scope, which is fine for a block that detaches, does one
    thing and reattaches, but not for this class's purpose: taking one or more
    disks down, letting the rest of a long test run (failover, verification,
    relocation back) happen in between, and only then bringing them back up,
    without holding a single SSH session open for that entire duration.

    """

    def __init__(self):
        self.array = FlashSystem()
        self.removed = {}

    def bring_down(self, wwns):
        """
        Unmap the disks from the hosts of the current cluster.

        Args:
            wwns (list): WWNs of the disks to take away

        Raises:
            FlashSystemError: Re-raised from detach_lun. If the detach itself
                partially failed and its own rollback could not restore every
                mapping either, the mappings it still managed to identify as
                missing (``unrestored_mappings``) are kept in ``self.removed``
                so a later bring_up() can still retry them, instead of this
                disk being silently dropped from recovery.

        """
        with self.array:
            for wwn in wwns:
                logger.info(f"Taking SAN disk {wwn} down")
                try:
                    self.removed[wwn] = self.array.detach_lun(wwn)
                except Exception as ex:
                    unrestored = getattr(ex, "unrestored_mappings", None)
                    if unrestored:
                        self.removed[wwn] = unrestored
                    raise

    def bring_up(self):
        """
        Map every disk that is still detached back to the hosts it was taken
        from, with the SCSI ids it had. Calling it again, or after the disks
        were never taken down, does nothing.

        A failure restoring one disk does not stop the others from being
        attempted - a disk that fails stays in ``self.removed`` for a later
        call (such as the finalizer) to retry, while the rest are still
        brought back up in this same call.

        Raises:
            UnexpectedBehaviour: If the array connection could not be
                established after retrying, or if one or more disks could not
                be restored. In the connection case, ``self.removed`` is left
                untouched so a later call (such as the finalizer retrying
                again) can still attempt the restore.

        """
        if not self.removed:
            return
        # bring_up() is usually the last chance to undo bring_down() - e.g.
        # when called from the finalizer - so a transient SSH hiccup here
        # must not be allowed to abandon every recorded disk outright; retry
        # the connection itself before giving up.
        try:
            retry(FlashSystemConnectionError, tries=3, delay=10, backoff=2)(
                self.array.connect
            )()
        except FlashSystemConnectionError as ex:
            raise UnexpectedBehaviour(
                f"Could not connect to the FlashSystem array to bring the "
                f"following SAN disk(s) back up: {list(self.removed)}; they "
                f"remain detached: {ex}"
            ) from ex

        failures = {}
        try:
            for wwn, mappings in list(self.removed.items()):
                try:
                    present = {m["host_name"] for m in self.array.get_mappings(wwn)}
                    missing = [m for m in mappings if m["host_name"] not in present]
                    if missing:
                        logger.info(f"Bringing SAN disk {wwn} back up")
                        self.array.attach_lun(wwn, mappings=missing)
                    # attach_lun() only verifies the (possibly partial)
                    # `missing` subset it was given, not hosts that already
                    # had a mapping - so without this, one of those could
                    # have a stale mapping (wrong SCSI id, volume not online)
                    # left over from a failed attempt and still be reported
                    # as restored unchecked.
                    self.array.verify_attached(wwn, mappings)
                except Exception as ex:
                    logger.error(f"Failed to bring SAN disk {wwn} back up: {ex}")
                    failures[wwn] = ex
                    continue
                del self.removed[wwn]
        finally:
            self.array.disconnect()
        if failures:
            raise UnexpectedBehaviour(
                f"Failed to bring the following SAN disk(s) back up: "
                f"{list(failures)}; they remain detached, see the log above "
                f"for each disk's error"
            ) from next(iter(failures.values()))


def verify_localdisks_report_io_errors(timeout=300, sleep=10):
    """
    Wait for every LocalDisk backing a filesystem of the current cluster to
    report the IO errors caused by the lost SAN disk.

    The Filesystem resource's own ``Mounted`` condition is not a reliable
    signal of this in practice: it has been observed to stay ``True`` for 15+
    minutes after every path to the disk was already gone, and separately to
    flip to ``Unknown`` instead of ``False`` when its own health-check command
    times out, rather than ever reporting ``False``. The LocalDisk's
    ``Ready``/``LocalDiskIO`` conditions react within about two minutes and
    stay reliably unhealthy afterwards, so those are checked instead - note
    that LocalDisk's ``Healthy`` condition does not reflect this failure
    either, it stays True throughout.

    Args:
        timeout (int): Time in seconds to wait for the LocalDisks to report
            the errors
        sleep (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If a LocalDisk still reports working IO after
            the timeout

    """

    def still_working():
        working = {}
        for fs_name in get_filesystem_names():
            io_states = scale_dr_helpers.get_localdisk_io_state(fs_name)
            logger.info(f"Filesystem {fs_name} LocalDisk IO state: {io_states}")
            working.update(
                {
                    name: reason
                    for name, reason in io_states.items()
                    if reason != scale_dr_helpers.LOCALDISK_IO_FAIL
                }
            )
        return working

    try:
        for working in TimeoutSampler(timeout, sleep, still_working):
            if not working:
                logger.info("All LocalDisks report the IO error")
                return
    except TimeoutExpiredError as ex:
        raise UnexpectedBehaviour(
            f"The LocalDisks did not report the IO error within {timeout} "
            f"seconds, still: {still_working()}"
        ) from ex


def verify_sgpanic_event_recorded(timeout=600, sleep=15):
    """
    Wait for every filesystem of the current cluster to record an SGPanic
    event for this outage.

    A full node/cluster shutdown reliably makes GPFS raise its own SGPanic
    protection (a ``LocalDiskIOStatus`` event: "LocalDisks I/O fails and
    causes SGPanic for N nodes ... filesystem is unmounted from all nodes"),
    which the other Fusion Access Metro-DR failure tests rely on, alongside a
    ``Filesystem`` "Failed to list NSD filesystems" event. A SAN-disk-only
    outage does not reliably trigger either here: the LocalDisk's own
    conditions flip (see :func:`verify_localdisks_report_io_errors`) but the
    filesystem itself can take a long time to panic/unmount, or never does -
    a known gap tracked as bug 12621. Failing over while the filesystem still
    believes it is healthy hits that bug, so this is checked as its own,
    separate step and fails the test if the event never shows up, rather than
    only warning about it.

    Args:
        timeout (int): Time in seconds to wait for the SGPanic event
        sleep (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If a filesystem still has not recorded an
            SGPanic event after the timeout - bug 12621

    """

    def missing_sgpanic_event():
        missing = []
        for fs_name in get_filesystem_names():
            events = (
                OCP(kind="Event", namespace=constants.IBM_STORAGE_SCALE_NAMESPACE)
                .get(field_selector=f"involvedObject.name={fs_name}")
                .get("items", [])
            )
            sgpanic_events = [
                e for e in events if e.get("reason") == SGPANIC_EVENT_REASON
            ]
            if sgpanic_events:
                logger.info(
                    f"Filesystem {fs_name} recorded {len(sgpanic_events)} "
                    f"{SGPANIC_EVENT_REASON} event(s): "
                    f"{[e.get('message') for e in sgpanic_events]}"
                )
            else:
                missing.append(fs_name)
        return missing

    try:
        for missing in TimeoutSampler(timeout, sleep, missing_sgpanic_event):
            if not missing:
                logger.info("Every filesystem recorded an SGPanic event")
                return
    except TimeoutExpiredError as ex:
        raise UnexpectedBehaviour(
            f"No {SGPANIC_EVENT_REASON} event was recorded within {timeout} "
            f"seconds on filesystem(s) {missing_sgpanic_event()} even though "
            f"their LocalDisk(s) report IO failure - the filesystem never "
            f"panicked/unmounted, this hits bug 12621"
        ) from ex


def _vm_file_mtime(app, file_path):
    """
    Read the modification time of a file inside the VM of an application.

    Args:
        app (FusionAccessDRApp): VM based application
        file_path (str): Path of the file inside the VM

    Returns:
        str: Modification time, seconds since the epoch

    """
    return app.vm_obj.run_ssh_cmd(
        f"stat -c %Y {file_path}", username=app.vm_username
    ).strip()


def verify_vm_io_halted(apps, sample_seconds=60):
    """
    Verify the continuous IO of every VM based application has stopped.

    IO has stopped when the VM can no longer be reached, because its disk is
    gone, or when the file the continuous FIO workload writes to stops being
    modified.

    Args:
        apps (list): List of FusionAccessDRApp instances
        sample_seconds (int): Time in seconds between the two samples of the
            modification time

    Raises:
        AssertionError: If IO is still going on in one of the VMs

    """
    restore_index = config.cur_index
    file_path = f"/{CONTINUOUS_IO_SERVICE_NAME}.dat"
    for app in [app for app in apps if app.is_vm]:
        switch_to_app_primary(app)
        try:
            first = _vm_file_mtime(app, file_path)
            time.sleep(sample_seconds)
            second = _vm_file_mtime(app, file_path)
            halted = first == second
        except (CommandFailed, subprocess.TimeoutExpired) as ex:
            logger.info(f"VM of application {app} is not reachable: {ex}")
            halted = True
        logger.assertion(f"IO halted on VM of application {app}: halted={halted}")
        assert halted, f"IO is still running on the VM of application {app}"
    config.switch_ctx(restore_index)
