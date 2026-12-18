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
    switch_to_app_primary,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility.flashsystem import (
    FlashSystem,
    get_localdisk_wwns,
    normalize_wwn,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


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


def get_filesystems():
    """
    Get the IBM Storage Scale Filesystem resources of the current cluster
    (``oc get filesystem -n ibm-spectrum-scale``).

    Returns:
        list: Filesystem resources (dicts)

    """
    return (
        OCP(
            kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND,
            namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
        )
        .get()
        .get("items", [])
    )


def get_active_io_san_disk():
    """
    Find the SAN disk that is actively serving IO.

    The disks a filesystem is built on are listed in the Filesystem resource,
    in ``status.pools[].disks`` (``oc describe fs -n ibm-spectrum-scale <fs>``).
    Those are the disks the applications' IO goes to, the other LocalDisks are
    not part of any filesystem. When the filesystems have several disks the
    first one by name is returned.

    Returns:
        tuple: (LocalDisk name, WWN) of a disk used by a filesystem

    Raises:
        UnexpectedBehaviour: If no filesystem has a disk

    """
    active = set()
    for filesystem in get_filesystems():
        for pool in filesystem.get("status", {}).get("pools", []):
            disks = pool.get("disks") or []
            logger.info(
                f"Filesystem {filesystem['metadata']['name']} pool "
                f"{pool.get('name')} uses disks {disks}"
            )
            active.update(disks)

    if not active:
        raise UnexpectedBehaviour(
            "No filesystem has a LocalDisk in status.pools, cannot tell which "
            "SAN disk is serving IO"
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

    """

    def __init__(self):
        self.array = FlashSystem()
        self.removed = {}

    def bring_down(self, wwns):
        """
        Unmap the disks from the hosts of the current cluster.

        Args:
            wwns (list): WWNs of the disks to take away

        """
        with self.array:
            for wwn in wwns:
                logger.info(f"Taking SAN disk {wwn} down")
                self.removed[wwn] = self.array.detach_lun(wwn)

    def bring_up(self):
        """
        Map every disk that is still detached back to the hosts it was taken
        from, with the SCSI ids it had. Calling it again, or after the disks
        were never taken down, does nothing.

        """
        if not self.removed:
            return
        with self.array:
            for wwn, mappings in list(self.removed.items()):
                present = {m["host_name"] for m in self.array.get_mappings(wwn)}
                missing = [m for m in mappings if m["host_name"] not in present]
                if missing:
                    logger.info(f"Bringing SAN disk {wwn} back up")
                    self.array.attach_lun(wwn, mappings=missing)
                del self.removed[wwn]


def verify_filesystems_report_io_errors(timeout=900, sleep=30):
    """
    Wait for every IBM Storage Scale filesystem of the current cluster to
    report the IO errors caused by the lost SAN disk.

    When the disk IO fails the GPFS daemon panics the filesystem (``SGPanic``
    event raised by ``LocalDiskIOStatus``) and the ``Mounted`` condition of the
    Filesystem resource turns False with reason ``Unmounted``.

    Args:
        timeout (int): Time in seconds to wait for the filesystems to report
            the errors
        sleep (int): Time in seconds between two checks

    Raises:
        UnexpectedBehaviour: If a filesystem is still mounted after the timeout

    """

    def still_mounted():
        mounted = []
        for filesystem in get_filesystems():
            conditions = {
                c["type"]: c for c in filesystem.get("status", {}).get("conditions", [])
            }
            mounted_condition = conditions.get("Mounted", {})
            logger.info(
                f"Filesystem {filesystem['metadata']['name']}: "
                f"Mounted={mounted_condition.get('status')}, "
                f"reason={mounted_condition.get('reason')}, "
                f"message={mounted_condition.get('message')}"
            )
            if mounted_condition.get("status") != "False":
                mounted.append(filesystem["metadata"]["name"])
        return mounted

    try:
        for mounted in TimeoutSampler(timeout, sleep, still_mounted):
            if not mounted:
                logger.info("All filesystems report IO errors and are unmounted")
                return
    except TimeoutExpiredError as ex:
        raise UnexpectedBehaviour(
            f"The filesystems did not report IO errors within {timeout} seconds, "
            f"still mounted: {still_mounted()}"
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
