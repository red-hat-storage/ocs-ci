"""
Helper functions for the Fusion Access Metro-DR SAN disk failure test cases.

The SAN disks are taken away from the cluster under test on the FlashSystem
array through :class:`ocs_ci.utility.flashsystem.FlashSystem`. The Fusion
Access DR application wrappers and checks come from
:mod:`ocs_ci.helpers.fusionaccess_dr_helpers`.
"""

import logging

from ocs_ci.ocs.exceptions import UnexpectedBehaviour
from ocs_ci.utility.flashsystem import FlashSystem, get_localdisk_wwns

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
            UnexpectedBehaviour: If one or more disks could not be restored.
                Raised only after every disk has been attempted.

        """
        if not self.removed:
            return
        failures = {}
        with self.array:
            for wwn, mappings in list(self.removed.items()):
                try:
                    present = {m["host_name"] for m in self.array.get_mappings(wwn)}
                    missing = [m for m in mappings if m["host_name"] not in present]
                    if missing:
                        logger.info(f"Bringing SAN disk {wwn} back up")
                        self.array.attach_lun(wwn, mappings=missing)
                    else:
                        # Every host already has a mapping, but attach_lun()'s
                        # own verify_attached() never ran for this disk in
                        # that case - without it, a mapping left behind by a
                        # prior failed attempt (wrong SCSI id, or volume not
                        # online) would be reported as restored unchecked.
                        self.array.verify_attached(wwn, mappings)
                except Exception as ex:
                    logger.error(f"Failed to bring SAN disk {wwn} back up: {ex}")
                    failures[wwn] = ex
                    continue
                del self.removed[wwn]
        if failures:
            raise UnexpectedBehaviour(
                f"Failed to bring the following SAN disk(s) back up: "
                f"{list(failures)}; they remain detached, see the log above "
                f"for each disk's error"
            ) from next(iter(failures.values()))
