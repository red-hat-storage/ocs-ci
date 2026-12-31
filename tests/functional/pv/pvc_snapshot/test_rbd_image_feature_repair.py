"""
Tests for detection and offline repair of RBD PVC images that are missing the
``exclusive-lock``, ``object-map`` and ``fast-diff`` features.

A StorageClass whose ``imageFeatures`` lack these features produces PVC images
without them. ODF 5.1 repairs the intermediate parent images (clone ``-temp``
images and ``csi-snap-*`` images) automatically while provisioning. The PVC
images themselves are repaired offline, after the workloads are stopped.

The dedicated ODF CLI scan/repair command is not available yet, so the
detection and repair are implemented in ``get_missing_rbd_image_features`` and
``repair_rbd_image`` of ``ocs_ci.ocs.rbd_image``. Replace
only those two functions when the dedicated command lands.

Alert checks are not covered because they are not verified yet.

RHSTOR-9634
"""

import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import green_squad
from ocs_ci.framework.testlib import (
    ManageTest,
    polarion_id,
    skipif_external_mode,
    skipif_hci_provider_and_client,
    skipif_ocs_version,
    tier1,
)
from ocs_ci.helpers import helpers
from ocs_ci.helpers.odf_cli import odf_cli_setup_helper
from ocs_ci.helpers.pod_helpers import (
    verify_files_md5sum,
    write_and_verify_files,
    write_file_with_fio,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.rbd_image import (
    delete_pods_and_wait_for_no_rbd_watchers,
    get_missing_rbd_image_features,
    get_omap_generator_logs,
    get_rbd_image_inventory,
    repair_rbd_image,
    time_rbd_diff,
    verify_automatic_parent_repair,
    verify_rbd_image_repaired,
)
from ocs_ci.ocs.resources.pod import check_file_existence, get_file_path
from ocs_ci.utility.utils import ceph_health_check

log = logging.getLogger(__name__)

# The seconds by which the rbd diff after the repair may exceed the rbd diff
# before it, to tolerate the noise of a single timing sample
RBD_DIFF_TIME_TOLERANCE_SEC = 2


def _extent_exists(extent):
    """
    Check the ``exists`` state of an ``rbd diff`` extent. The JSON output of
    ``rbd diff`` has the strings ``"true"`` and ``"false"``, not booleans.

    Args:
        extent (dict): An ``rbd diff`` extent

    Returns:
        bool: True if the extent exists, False otherwise
    """
    return str(extent["exists"]).lower() == "true"


def get_lost_rbd_diff_extents(extents_before, extents_after):
    """
    Get the ``rbd diff`` extents that the other diff does not fully cover with
    the same existence state.

    Args:
        extents_before (list): The reference extents, dicts with the keys
            ``offset``, ``length`` and ``exists``
        extents_after (list): The extents to compare against the reference

    Returns:
        list: The reference extents with a byte range that is not covered by
            the extents of the same existence state, empty if all are covered
    """
    exists_ranges = []
    not_exists_ranges = []

    # Merge the extents after the repair into sorted, non-overlapping byte
    # ranges, kept separately for the extents that exist and for the extents
    # that do not exist. A range is a ``[start, end]`` list, where ``end`` is
    # the first byte after the range.
    for extent_after in sorted(extents_after, key=lambda e: e["offset"]):
        if _extent_exists(extent_after):
            merged_ranges = exists_ranges
        else:
            merged_ranges = not_exists_ranges
        extent_start = extent_after["offset"]
        extent_end = extent_after["offset"] + extent_after["length"]
        last_merged_end = merged_ranges[-1][1] if merged_ranges else None
        if last_merged_end is not None and extent_start <= last_merged_end:
            # The extent touches or overlaps the last merged range: extend it
            merged_ranges[-1][1] = max(last_merged_end, extent_end)
        else:
            merged_ranges.append([extent_start, extent_end])

    # Collect the extents before the repair whose whole byte range is not
    # inside a single merged range with the same existence state after the repair
    lost_extents = []
    for extent_before in extents_before:
        if _extent_exists(extent_before):
            merged_ranges = exists_ranges
        else:
            merged_ranges = not_exists_ranges
        extent_start = extent_before["offset"]
        extent_end = extent_before["offset"] + extent_before["length"]
        is_covered = False
        for range_start, range_end in merged_ranges:
            if range_start <= extent_start and extent_end <= range_end:
                is_covered = True
                break
        if not is_covered:
            lost_extents.append(extent_before)
    return lost_extents


@green_squad
@tier1
@skipif_ocs_version("<5.1")
@skipif_external_mode
@skipif_hci_provider_and_client
class TestRbdImageFeatureRepair(ManageTest):
    """
    Detect and repair RBD PVC images created without the
    exclusive-lock, object-map and fast-diff features.

    The test is skipped on external mode and on provider-client clusters. There
    the RBD and ODF CLI commands must target the Ceph cluster that owns the
    images, with its pool and RADOS namespace, while the workloads run on the
    client or ODF OpenShift cluster. The helpers do not support this yet.
    """

    @pytest.fixture(autouse=True)
    def setup(
        self,
        rbd_storageclass_with_image_features_factory,
        project_factory,
        pvc_factory,
        snapshot_factory,
        snapshot_restore_factory,
        pvc_clone_factory,
        pod_factory,
    ):
        """
        Initialize the ODF CLI runner, create the test StorageClass and store
        the factories.

        The factories are requested so that pods are deleted before the clones,
        restores, snapshots and PVCs, and the StorageClass is deleted last.
        """
        self.odf_cli_runner = odf_cli_setup_helper()
        self.storageclass_factory = rbd_storageclass_with_image_features_factory
        self.test_sc = self.storageclass_factory(constants.BASIC_RBD_IMAGE_FEATURES)
        self.default_sc = helpers.default_storage_class(constants.CEPHBLOCKPOOL)
        self.pool = self.test_sc.get()["parameters"]["pool"]
        self.project = project_factory()
        self.pvc_size_gi = 20
        self.pvc_factory = pvc_factory
        self.snapshot_factory = snapshot_factory
        self.snapshot_restore_factory = snapshot_restore_factory
        self.pvc_clone_factory = pvc_clone_factory
        self.pod_factory = pod_factory
        # The PVCs, pods and the md5sums of their files, by workload name
        self.pvcs = {}
        self.pods = {}
        self.files = {}

    def _create_pod(self, pvc):
        """
        Create a pod that mounts the PVC.
        """
        return self.pod_factory(
            interface=constants.CEPHBLOCKPOOL, pvc=pvc, status=constants.STATUS_RUNNING
        )

    def _create_pvc_and_pod(self, storageclass):
        """
        Create a PVC and a pod that mounts it.

        Args:
            storageclass (OCS): The StorageClass of the PVC

        Returns:
            tuple: The PVC and the pod
        """
        pvc = self.pvc_factory(
            interface=constants.CEPHBLOCKPOOL,
            project=self.project,
            storageclass=storageclass,
            size=self.pvc_size_gi,
            status=constants.STATUS_BOUND,
        )
        return pvc, self._create_pod(pvc)

    def _add_workload(self, name, pvc, pod, files):
        """
        Store a PVC, its pod and the md5sums of its files.

        Args:
            name (str): The workload name, for example ``p0``
            pvc (PVC): The PVC
            pod (Pod): The pod that mounts the PVC
            files (dict): File name to md5sum
        """
        self.pvcs[name] = pvc
        self.pods[name] = pod
        self.files[name] = files

    def _create_control_pvc(self, size_mb=16):
        """
        Create the healthy control PVC from the default StorageClass, write a
        file to it and verify that its image has all the required features.

        Args:
            size_mb (int): Size of the written file in MiB
        """
        pvc, pod = self._create_pvc_and_pod(self.default_sc)
        files = {"control.bin": write_file_with_fio(pod, "control.bin", size_mb)}
        self._add_workload("control", pvc, pod, files)
        log.info("The control image has all the required features")
        assert not get_missing_rbd_image_features(self.pool, pvc.get_rbd_image_name)

    def _create_p0_clone_and_restore(
        self,
        original_size_mb=128,
        later_size_mb=64,
        clone_only_size_mb=32,
        restore_only_size_mb=32,
        image_features=None,
    ):
        """
        Create PVC P0 on the test StorageClass with a snapshot, a clone and a
        restore, write files and verify that the clone has the source files and
        the restore excludes the file written after the snapshot.

        Args:
            original_size_mb (int): Size in MiB of the file written to P0
                before the snapshot
            later_size_mb (int): Size in MiB of the file written to P0 after
                the snapshot
            clone_only_size_mb (int): Size in MiB of the file written to the
                clone
            restore_only_size_mb (int): Size in MiB of the file written to the
                restore
            image_features (str): Comma separated RBD image features. When
                passed, ``self.test_sc`` is replaced by a new StorageClass with
                these ``imageFeatures``. By default, the existing
                ``self.test_sc`` is used.
        """
        if image_features:
            self.test_sc = self.storageclass_factory(image_features)
        p0_pvc, p0_pod = self._create_pvc_and_pod(self.test_sc)
        p0_files = {
            "original.bin": write_file_with_fio(
                p0_pod, "original.bin", original_size_mb
            )
        }
        snapshot = self.snapshot_factory(p0_pvc)
        p0_files["later.bin"] = write_file_with_fio(p0_pod, "later.bin", later_size_mb)

        clone_pvc = self.pvc_clone_factory(p0_pvc, storageclass=self.test_sc.name)
        restore_pvc = self.snapshot_restore_factory(
            snapshot, storageclass=self.test_sc.name, status=constants.STATUS_BOUND
        )
        clone_pod = self._create_pod(clone_pvc)
        restore_pod = self._create_pod(restore_pvc)
        clone_files = {
            "original.bin": p0_files["original.bin"],
            "later.bin": p0_files["later.bin"],
            "clone-only.bin": write_file_with_fio(
                clone_pod, "clone-only.bin", clone_only_size_mb
            ),
        }
        restore_files = {
            "original.bin": p0_files["original.bin"],
            "restore-only.bin": write_file_with_fio(
                restore_pod, "restore-only.bin", restore_only_size_mb
            ),
        }
        log.info("The clone has the source files and the restore excludes later.bin")
        verify_files_md5sum(clone_pod, clone_files)
        verify_files_md5sum(restore_pod, restore_files)
        assert not check_file_existence(
            restore_pod, get_file_path(restore_pod, "later.bin")
        )
        self._add_workload("p0", p0_pvc, p0_pod, p0_files)
        self._add_workload("clone", clone_pvc, clone_pod, clone_files)
        self._add_workload("restore", restore_pvc, restore_pod, restore_files)

    def _verify_images_lack_required_features(self, images):
        """
        Verify that the images are missing all the required features.

        Args:
            images (dict): Workload name to RBD image name
        """
        for name, image in images.items():
            missing = get_missing_rbd_image_features(self.pool, image)
            log.info(
                f"The {name} image {image} lacks {constants.REQUIRED_RBD_IMAGE_FEATURES}"
            )
            assert missing == list(constants.REQUIRED_RBD_IMAGE_FEATURES), (
                f"Image {image} should be missing all required features, "
                f"got {missing}"
            )

    def _run_io_and_verify_automatic_parent_repair(self, images):
        """
        Run verified I/O on all the workloads and verify that the CSI
        controller repaired the intermediate parents of the clone and the
        restore.

        Args:
            images (dict): Workload name to RBD image name
        """
        for name in ("p0", "clone", "restore", "control"):
            self.files[name].update(write_and_verify_files(self.pods[name], "io"))
        controller_logs = get_omap_generator_logs()
        verify_automatic_parent_repair(self.pool, images["clone"], controller_logs)
        verify_automatic_parent_repair(self.pool, images["restore"], controller_logs)

    def _stop_pods_and_repair_images(self, images):
        """
        Stop all the pods, time ``rbd diff`` of the clone and the restore, and
        repair the images offline.

        Args:
            images (dict): Workload name to RBD image name to repair

        Returns:
            dict: Workload name to the ``rbd diff`` elapsed seconds and extents
                before the repair
        """
        delete_pods_and_wait_for_no_rbd_watchers(
            self.pool, list(self.pods.values()), list(self.pvcs.values())
        )
        diff_before = {
            name: time_rbd_diff(self.pool, images[name])
            for name in ("clone", "restore")
        }
        for image in images.values():
            repair_rbd_image(self.odf_cli_runner, self.pool, image)
        return diff_before

    def _verify_repaired_images(self, images, inventory_before, diff_before):
        """
        Verify the features, flags, object maps, image IDs, parents and
        ``rbd diff`` of the repaired images.

        The ``rbd diff`` must keep the range and the existence state of every
        extent. New extents are logged as a warning. It may be at most
        ``RBD_DIFF_TIME_TOLERANCE_SEC`` seconds slower than before the repair.

        Args:
            images (dict): Workload name to RBD image name
            inventory_before (dict): Workload name to the image inventory before
                the repair
            diff_before (dict): Workload name to the ``rbd diff`` elapsed seconds
                and extents before the repair
        """
        for name, image in images.items():
            verify_rbd_image_repaired(self.pool, image)
            inventory_after = get_rbd_image_inventory(self.pool, image)
            log.info(f"The {name} image ID and parent are unchanged")
            assert inventory_after == inventory_before[name]
        diff_after = {
            name: time_rbd_diff(self.pool, images[name])
            for name in ("clone", "restore")
        }
        for name in ("clone", "restore"):
            elapsed_before, extents_before = diff_before[name]
            elapsed_after, extents_after = diff_after[name]
            log.info(f"The {name} rbd diff keeps all the extents after the repair")
            lost_extents = get_lost_rbd_diff_extents(extents_before, extents_after)
            assert not lost_extents, (
                f"The {name} rbd diff lost or changed the extents {lost_extents} "
                f"after the repair"
            )
            new_extents = get_lost_rbd_diff_extents(extents_after, extents_before)
            if new_extents:
                # Not a failure: the diff without the object map may skip
                # existing objects that the rebuilt object map lists
                log.warning(
                    f"The {name} rbd diff returned new extents after the repair: "
                    f"{new_extents}"
                )
            log.info(
                f"The {name} rbd diff after the repair is at most "
                f"{RBD_DIFF_TIME_TOLERANCE_SEC}s slower than before it"
            )
            assert elapsed_after <= elapsed_before + RBD_DIFF_TIME_TOLERANCE_SEC, (
                f"rbd diff of the {name} took {elapsed_after:.3f}s after "
                f"the repair and {elapsed_before:.3f}s before it"
            )

    def _remount_and_verify_pvcs(self, images):
        """
        Remount the PVCs, verify the data, resume I/O and rerun the detection.

        Args:
            images (dict): Workload name to RBD image name
        """
        for name, pvc in self.pvcs.items():
            self.pods[name] = self._create_pod(pvc)
        for name, pod in self.pods.items():
            verify_files_md5sum(pod, self.files[name])
        log.info("The restore still excludes later.bin and the clone keeps it")
        assert not check_file_existence(
            self.pods["restore"], get_file_path(self.pods["restore"], "later.bin")
        )
        assert check_file_existence(
            self.pods["clone"], get_file_path(self.pods["clone"], "later.bin")
        )
        for pod in self.pods.values():
            write_and_verify_files(pod, "resumed", num_of_files=1)
        for name, image in images.items():
            log.info(f"The detection finds no missing features on the {name} image")
            assert not get_missing_rbd_image_features(self.pool, image)

    def _create_new_pvc_and_verify_all(self, images):
        """
        Create a new PVC on the unchanged test StorageClass, verify that it is
        usable and lacks the required features, and that the repaired and the
        control PVCs are intact.

        Args:
            images (dict): Workload name to RBD image name of the repaired PVCs
        """
        standalone_pvc, standalone_pod = self._create_pvc_and_pod(self.test_sc)
        write_and_verify_files(standalone_pod, "standalone", num_of_files=1)
        log.info("The new PVC image lacks the required features and is usable")
        assert get_missing_rbd_image_features(
            self.pool, standalone_pvc.get_rbd_image_name
        ) == list(
            constants.REQUIRED_RBD_IMAGE_FEATURES
        ), "The new PVC on the test StorageClass should lack the required features"
        control_image = self.pvcs["control"].get_rbd_image_name
        for image in (*images.values(), control_image):
            verify_rbd_image_repaired(self.pool, image)
        for name, pod in self.pods.items():
            verify_files_md5sum(pod, self.files[name])

    def _create_pvcs_and_pods_with_default_features(self, num_of_pvcs=3):
        """
        Create PVCs and pods on the default StorageClass, verify that the PVC
        images have all the required features, run small I/O and check the Ceph
        health.

        Args:
            num_of_pvcs (int): Number of PVCs and pods to create
        """
        for index in range(num_of_pvcs):
            pvc, pod = self._create_pvc_and_pod(self.default_sc)
            image = pvc.get_rbd_image_name
            log.info(f"The image {image} has all the required features")
            assert not get_missing_rbd_image_features(
                self.pool, image
            ), f"Image {image} on the default StorageClass lacks required features"
            write_and_verify_files(pod, f"default-sc-{index}", num_of_files=1)
        log.info("Check the Ceph health")
        assert ceph_health_check(), "Ceph cluster health is not OK"

    @polarion_id("OCS-8488")
    def test_detect_and_repair_pvc_images_offline(self):
        """
        Detect PVC images that lack exclusive-lock, object-map and fast-diff
        and repair them offline.

        Steps:
            1. Create the test StorageClass (done by the fixture) and a healthy
               control PVC from the default StorageClass.
            2. Create PVC P0 with a snapshot, a clone and a restore on the test
               StorageClass. Record checksums, image IDs and parents. Verify the
               PVC images lack the features.
            3. Run verified I/O and check that the intermediate parents were
               repaired automatically by the CSI controller.
            4. Stop the pods, time ``rbd diff`` of the clone and the restore,
               and repair the three PVC images offline.
            5. Verify the features, flags, object maps, image IDs and parents of
               the repaired images, that ``rbd diff`` keeps all the extents and
               is not slower than before the repair by more than the tolerance.
            6. Remount, verify data, I/O, and rerun the detection.
            7. Create a new PVC on the unchanged test StorageClass and verify it
               is usable and still lacks the features, and that the repaired
               and the healthy PVCs are intact.
            8. Create PVCs and pods on the default StorageClass, verify that
               their images have all the required features, run small I/O and
               check the Ceph health.
        """
        log.test_step("Create the healthy control PVC from the default StorageClass")
        self._create_control_pvc()

        log.test_step(
            "Create P0, snapshot S0, a clone and a restore on the test StorageClass"
        )
        self._create_p0_clone_and_restore()
        images = {
            name: self.pvcs[name].get_rbd_image_name
            for name in ("p0", "clone", "restore")
        }
        inventory_before = {
            name: get_rbd_image_inventory(self.pool, image)
            for name, image in images.items()
        }
        log.info(f"RBD image inventory before the repair: {inventory_before}")

        log.test_step("Verify the PVC images lack the required features")
        self._verify_images_lack_required_features(images)

        log.test_step("Run verified I/O and check the automatic repair of the parents")
        self._run_io_and_verify_automatic_parent_repair(images)

        log.test_step(
            "Stop the pods, time rbd diff and repair the three PVC images offline"
        )
        diff_before = self._stop_pods_and_repair_images(images)

        log.test_step("Verify the features, object maps, image IDs and parents")
        self._verify_repaired_images(images, inventory_before, diff_before)

        log.test_step(
            "Remount the PVCs, verify the data, resume I/O and rerun detection"
        )
        self._remount_and_verify_pvcs(images)

        log.test_step("Create a new PVC on the unchanged test StorageClass")
        self._create_new_pvc_and_verify_all(images)

        log.test_step(
            "Create PVCs and pods on the default StorageClass, verify their image "
            "features, run I/O and check the Ceph health"
        )
        self._create_pvcs_and_pods_with_default_features()
