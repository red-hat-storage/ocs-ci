import logging

from ocs_ci.ocs import constants
from ocs_ci.helpers.helpers import (
    get_rbd_image_info,
    get_reclaimspacecronjob_for_pvc,
)
from ocs_ci.ocs.exceptions import TimeoutExpiredError, UnexpectedBehaviour
from ocs_ci.utility.utils import TimeoutSampler
from ocs_ci.framework.pytest_customization.marks import (
    green_squad,
    polarion_id,
    tier2,
)

log = logging.getLogger(__name__)

# Size of the data written to each block device, in GiB.
WRITTEN_DATA_GIB = 2.0

# ``rbd du`` reports the sum of the allocated objects of an image, which never
# settles on an exact value: writes are flushed asynchronously and ``rbd
# sparsify`` may leave a few partially used objects behind. Comparing the
# reported size with ``==`` therefore fails intermittently, so allow a small
# margin instead. 0.1 GiB is ~5% of the data written by this test.
IMAGE_SIZE_TOLERANCE_GIB = 0.1

# The StorageClass schedules reclaim space every 3 minutes, so a
# ReclaimSpaceJob is only created on the next cron tick after the pods are
# deleted, and the job then has to sparsify the image. Allow several cron
# periods before giving up.
RECLAIM_SPACE_TIMEOUT = 900

# 2 GiB is written to each device with ``oflag=direct`` and the writes of all
# pods run concurrently, so give the writes time to drain.
WRITE_COMPLETION_TIMEOUT = 600

# Interval between two ``rbd du`` samples.
SAMPLE_INTERVAL = 15

# Time allowed for the controller to create the ReclaimSpaceCronJob after the
# PVC is provisioned from the annotated StorageClass.
CRONJOB_CREATION_TIMEOUT = 300


@green_squad
@polarion_id("OCS-6197")
class TestStorageClassReclamespace:
    def get_image_used_size(self, pvc_obj):
        """
        Get the currently used size of the RBD image backing a PVC.

        Args:
            pvc_obj (PVC): PVC object backed by the RBD image.

        Returns:
            float: Used size of the RBD image in GiB, or None when ``rbd du``
                does not report the image yet.

        """
        rbd_image_name = pvc_obj.get_rbd_image_name
        image_info = get_rbd_image_info(self.pool_name, rbd_image_name) or {}
        used_size = image_info.get("used_size_gib")
        log.info(f"RBD image {rbd_image_name} used size is {used_size} GiB")
        return used_size

    def wait_till_expected_image_size(
        self,
        pvc_obj,
        expected_size,
        timeout,
        tolerance=IMAGE_SIZE_TOLERANCE_GIB,
    ):
        """
        Wait until the used size of the RBD image reaches the expected size.

        The size reported by ``rbd du`` is compared with a tolerance rather
        than for exact equality, because the allocated size of an image does
        not settle on an exact value.

        Args:
            pvc_obj (PVC): PVC object backed by the RBD image.
            expected_size (float): Expected used size of the image, in GiB.
            timeout (int): Seconds to wait for the expected size.
            tolerance (float): Accepted deviation from expected_size, in GiB.

        Returns:
            bool: True once the image reaches the expected size.

        Raises:
            UnexpectedBehaviour: If the image does not reach the expected size
                within the timeout.

        """
        rbd_image_name = pvc_obj.get_rbd_image_name
        log.info(
            f"Waiting up to {timeout}s for RBD image {rbd_image_name} to reach "
            f"{expected_size} GiB (tolerance {tolerance} GiB)"
        )
        used_size = None
        try:
            for used_size in TimeoutSampler(
                timeout=timeout,
                sleep=SAMPLE_INTERVAL,
                func=self.get_image_used_size,
                pvc_obj=pvc_obj,
            ):
                if (
                    used_size is not None
                    and abs(used_size - expected_size) <= tolerance
                ):
                    log.info(
                        f"RBD image {rbd_image_name} reached the expected size of "
                        f"{expected_size} GiB (actual {used_size} GiB)"
                    )
                    return True
        except TimeoutExpiredError:
            raise UnexpectedBehaviour(
                f"RBD image {rbd_image_name} size did not reach {expected_size} GiB "
                f"(tolerance {tolerance} GiB) within {timeout} seconds. "
                f"Last reported size is {used_size} GiB."
            )

    @tier2
    def test_storageclass_reclaimspace(
        self, storageclass_factory, multi_pvc_factory, pod_factory
    ):
        """
        Test Space Reclaim Operation with Storageclass annotation.

        Steps:

        1. Create a RBD storageclass with  reclaimspace annotations.
        "reclaimspace.csiaddons.openshift.io/schedule: */3 * * * *".
        2. Create a 3 PVC
        3. Create a pod w.r.t each PVC
        4. Verify a ReclaimSpaceCronJob is created for each PVC
        5. Write a 2.0GiB on block device mounted in the pod.
        6. destroy all pods
        7. wait for reclaimspace operation to be complete
        8. verify reclaimspace Job ran successfully for the storageclass.
        """

        # Storegeclass ReclaimSpace annotations.
        reclaimspace_annotations = {
            constants.RECLAIMSPACE_SCHEDULE_ANNOTATION: "*/3 * * * *"
        }

        # Creating StorageClass with reclaimspace annotations.
        self.sc_obj = storageclass_factory(
            interface=constants.CEPHBLOCKPOOL, annotations=reclaimspace_annotations
        )
        self.pool_name = self.sc_obj.data["parameters"]["pool"]

        # Create a PVC's with volume block mode
        pvc_objs = multi_pvc_factory(
            size=5,
            storageclass=self.sc_obj,
            num_of_pvc=3,
            access_modes=[f"{constants.ACCESS_MODE_RWO}-Block"],
            wait_each=True,
        )

        # Create POds
        self.pod_objs = []

        # Create pods
        for pvc in pvc_objs:
            pod_obj = pod_factory(
                pvc=pvc,
                status=constants.STATUS_RUNNING,
                raw_block_pv=True,
            )
            self.pod_objs.append(pod_obj)

        # Verify that the StorageClass annotation is honoured. Without a
        # ReclaimSpaceCronJob no space is ever reclaimed, and failing here
        # points at the controller instead of at the image size check below.
        for pvc_obj in pvc_objs:
            get_reclaimspacecronjob_for_pvc(pvc_obj, timeout=CRONJOB_CREATION_TIMEOUT)

        # Writing data to the block device
        for pod_obj, pvc_obj in zip(self.pod_objs, pvc_objs):
            storage_path = pod_obj.get_storage_path("block")
            log.info(f"Writing {WRITTEN_DATA_GIB}GiB of data to the block device")
            pod_obj.exec_cmd_on_pod(
                f"dd if=/dev/zero of={storage_path} bs=1M count=2048 oflag=direct > /dev/null 2>&1 &",
                shell=True,
            )

        # Wait until all writes are complete and the RBD image shows the expected size.
        for pvc_obj in pvc_objs:
            assert self.wait_till_expected_image_size(
                pvc_obj, WRITTEN_DATA_GIB, timeout=WRITE_COMPLETION_TIMEOUT
            ), (
                f"RBD Image '{pvc_obj.get_rbd_image_name}' expected size of "
                f"'{WRITTEN_DATA_GIB} GiB' does not match the actual size."
            )

        # Delete all pods
        for pod_obj in self.pod_objs:
            pod_obj.delete()
            pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)

        # Wait till reclaim space operations is complete
        for pvc_obj in pvc_objs:
            assert self.wait_till_expected_image_size(
                pvc_obj, 0.0, timeout=RECLAIM_SPACE_TIMEOUT
            ), (
                f"RBD Image '{pvc_obj.get_rbd_image_name}' expected size of "
                f"'0.0 GiB' does not match the actual size."
            )

        log.info("ReclaimSpace JOB has ran successfully. ")
