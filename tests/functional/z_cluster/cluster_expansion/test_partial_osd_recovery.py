"""
Tests for partial OSD preparation recovery after controlled interruption.

RHSTOR-9486
"""

import logging
import os
import re
import time

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    brown_squad,
    skipif_external_mode,
    skipif_hci_provider_and_client,
    skipif_managed_service,
    skipif_no_lso,
    skipif_stretch_cluster,
)
from ocs_ci.framework.testlib import (
    ManageTest,
    ignore_leftover_label,
    polarion_id,
    skipif_ocs_version,
    tier4b,
)
from ocs_ci.helpers.partial_osd_recovery_helpers import (
    count_osd_prepare_wipes,
    deploy_osd_prepare_interrupter,
    get_osd_dump_map,
    get_osd_prepare_recovery_lines,
    is_single_flexible_replica1_device_set,
    resume_paused_osd_prepare,
    verify_osd_prepare_retry_logs,
    verify_osd_recovery,
    wait_for_interrupter_state,
)
from ocs_ci.helpers.pod_helpers import verify_files_md5sum, write_file_with_fio
from ocs_ci.helpers.sanity_helpers import Sanity
from ocs_ci.ocs import constants
from ocs_ci.ocs.device_classes import verify_available_pvs_for_deviceclass
from ocs_ci.ocs.exceptions import CommandFailed, UnexpectedBehaviour
from ocs_ci.ocs.node import get_node_boot_id
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources import pod, storage_cluster
from ocs_ci.ocs.resources.job import get_all_jobs, wait_for_job_completion
from ocs_ci.ocs.resources.pv import get_pv_in_status
from ocs_ci.ocs.resources.pvc import get_osd_node_pvc_pv_map, get_pvc_pv_uids
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)


@brown_squad
@tier4b
# The expansion permanently adds an OSD pod and its PVC
@ignore_leftover_label(
    constants.OSD_APP_LABEL,
    f"{constants.OSD_PVC_GENERIC_LABEL}={constants.DEFAULT_DEVICESET_LSO_PVC_NAME}-0",
)
@skipif_ocs_version("<5.1")
@skipif_no_lso
@skipif_external_mode
@skipif_managed_service
@skipif_hci_provider_and_client
@skipif_stretch_cluster
class TestPartialOSDRecovery(ManageTest):
    """
    Test recovery of partial OSD preparation after a controlled interruption.
    """

    @pytest.fixture(autouse=True)
    def setup(self, project_factory, pvc_factory, pod_factory):
        """
        Validate prerequisites, record the baseline cluster state, and create
        RBD and CephFS workloads with test files.
        """
        if config.multicluster:
            pytest.skip("Requires a disposable standalone cluster")

        self.sanity_helpers = Sanity()
        sc_name = config.ENV_DATA["storage_cluster_name"]
        storage_cluster_obj = storage_cluster.get_storage_cluster()
        sc_spec = storage_cluster_obj.get(sc_name)["spec"]
        if not is_single_flexible_replica1_device_set(sc_spec):
            pytest.skip("Requires one flexible LSO device set with replica 1")
        if self._has_unfinished_prepare_job():
            pytest.skip("Another prepare job is active or unsuccessful")

        self.device_set = sc_spec["storageDeviceSets"][0]
        self.encrypted = sc_spec.get("encryption", {}).get("clusterWide", False)

        # Record baseline OSDs and PV-PVC bindings
        self.original_osds = get_osd_dump_map()
        self.original_bindings = get_osd_node_pvc_pv_map()
        if len(self.original_osds) != self.device_set["count"] or set(
            self.original_bindings
        ) != set(self.original_osds):
            pytest.skip("Existing OSD count differs from the requested device count")

        # Create RBD and CephFS workloads with test files and record their md5sums
        self.workloads = []
        project = project_factory()
        for interface in (constants.CEPHBLOCKPOOL, constants.CEPHFILESYSTEM):
            pvc = pvc_factory(interface=interface, project=project, size=1)
            app_pod = pod_factory(interface=interface, pvc=pvc)
            files = {"original.bin": write_file_with_fio(app_pod, "original.bin", 4)}
            self.workloads.append((pvc, app_pod, get_pvc_pv_uids(pvc), files))

    @pytest.fixture
    def verify_spare_pv(self):
        """
        Ensure a spare LSO PV exists, discover the target node, and record its boot ID.
        """
        self._verify_spare_pv()
        self.boot_id = get_node_boot_id(self.node)

    def _verify_spare_pv(self):
        """
        Add a disk if there is no spare LSO PV, and discover the target node.
        The spare PV determines the target node and the expected PV and claim.
        Skip the test if there is not exactly one spare PV.
        """
        lso_sc_name = storage_cluster.get_deviceset_sc_name(self.device_set)
        verify_available_pvs_for_deviceclass(lso_sc_name, num_of_pvs=1)
        spare_pvs = get_pv_in_status(lso_sc_name, constants.STATUS_AVAILABLE)
        if len(spare_pvs) != 1:
            pytest.skip(f"Requires exactly one spare PV, found {len(spare_pvs)}")
        self.pv_name = spare_pvs[0]["metadata"]["name"]
        self.spare_pv_uid = spare_pvs[0]["metadata"]["uid"]
        self.node = spare_pvs[0]["metadata"]["labels"][constants.HOSTNAME_LABEL]
        self.disk_id = os.path.basename(spare_pvs[0]["spec"]["local"]["path"])

    def _has_unfinished_prepare_job(self):
        """
        Check if there is an OSD prepare job that is still active or did not succeed.
        The interrupter affects all the prepare processes on the target node, so the
        test must run with no other prepare attempt.

        Returns:
            bool: True if there is an unfinished OSD prepare job, False otherwise
        """
        return any(
            job["metadata"]["name"].startswith("rook-ceph-osd-prepare-")
            and not job.get("status", {}).get("succeeded")
            for job in get_all_jobs()
        )

    def _verify_prepare_pod_env(self, prepare_pod):
        """
        Verify the Rook environment variables of the prepare pod container.

        Args:
            prepare_pod (Pod): The prepare Pod object
        """
        (container,) = prepare_pod.data["spec"]["containers"]
        env_vars = {e["name"]: e.get("value") for e in container.get("env", [])}
        expected_env_vars = {
            "ROOK_WIPE_DEVICES_FROM_OTHER_CLUSTERS": "true",
            "ROOK_PVC_NAME": self.claim["name"],
            "ROOK_ENCRYPTED_DEVICE": str(self.encrypted).lower(),
        }
        for name, expected_value in expected_env_vars.items():
            if env_vars.get(name) != expected_value:
                raise UnexpectedBehaviour(
                    f"Prepare pod {prepare_pod.name} env var {name} is "
                    f"{env_vars.get(name)}, expected {expected_value}"
                )

    def _get_target_prepare_pods(self):
        """
        Find the OSD prepare pods of the target PVC claim.

        Returns:
            list[Pod]: Matching prepare pod objects
        """
        return pod.get_osd_prepare_pods(
            osd_prepare_label=(
                f"{constants.OSD_PREPARE_APP_LABEL},"
                f"{constants.CEPH_ROOK_IO_PVC_LABEL}={self.claim['name']}"
            ),
        )

    def _wait_for_target_prepare_pod(self):
        """
        Wait for the target prepare pod to be scheduled and verify that it is owned
        by a Job, runs on the target node and has the expected Rook env vars.

        Returns:
            Pod: The target prepare Pod object
        """
        for prepare_pods in TimeoutSampler(120, 1, self._get_target_prepare_pods):
            if len(prepare_pods) > 1:
                raise UnexpectedBehaviour("Multiple prepare pods for the target claim")
            if prepare_pods and prepare_pods[0].data["spec"].get("nodeName"):
                prepare_pod = prepare_pods[0]
                break

        if not pod.is_pod_owned_by_job(prepare_pod):
            raise UnexpectedBehaviour(
                f"Prepare pod {prepare_pod.name} has no owner Job"
            )
        prepare_pod_node = pod.get_pod_node(prepare_pod).name
        if prepare_pod_node != self.node:
            raise UnexpectedBehaviour(
                f"Prepare pod {prepare_pod.name} runs on node {prepare_pod_node}, "
                f"expected {self.node}"
            )
        self._verify_prepare_pod_env(prepare_pod)
        return prepare_pod

    def _expand_storage_device_set(self):
        """
        Increment the storage device set count by 1 to trigger OSD preparation
        on the spare LSO disk and discover the prepare pod.

        Returns:
            Pod: The target prepare Pod object
        """
        storage_cluster.set_deviceset_count(self.device_set["count"] + 1)

        pv_ocp = OCP(kind=constants.PV)
        pv_ocp.wait_for_resource(
            condition=constants.STATUS_BOUND, resource_name=self.pv_name, timeout=240
        )
        pv = pv_ocp.get(self.pv_name)
        if pv["metadata"]["uid"] != self.spare_pv_uid:
            raise UnexpectedBehaviour(
                f"PV {self.pv_name} UID changed from {self.spare_pv_uid} "
                f"to {pv['metadata']['uid']}"
            )
        self.claim = pv["spec"]["claimRef"]
        if self.claim["namespace"] != config.ENV_DATA[
            "cluster_namespace"
        ] or not self.claim["name"].startswith(self.device_set["name"] + "-"):
            raise UnexpectedBehaviour(
                f"PV {self.pv_name} is bound to an unexpected claim: {self.claim}"
            )
        log.info(f"Spare PV {self.pv_name} is now Bound to PVC {self.claim['name']}")

        return self._wait_for_target_prepare_pod()

    def _verify_prepare_job(self, prepare_pod):
        """Require the target PVC to have one Job owning this pod."""
        target_job_uids = [
            job["metadata"]["uid"]
            for job in get_all_jobs()
            if job["metadata"]["labels"].get(constants.CEPH_ROOK_IO_PVC_LABEL)
            == self.claim["name"]
        ]
        assert target_job_uids == [
            prepare_pod.data["metadata"]["ownerReferences"][0]["uid"]
        ]

    def _verify_original_prepare(self, prepare_pod):
        """Verify the original pod and job and return the prepare container state."""
        pods = self._get_target_prepare_pods()
        assert len(pods) == 1, "Expected exactly one prepare pod for the PVC"
        current = pods[0].data
        uid = prepare_pod.data["metadata"]["uid"]
        assert current["metadata"]["uid"] == uid, "Prepare pod replaced"
        self._verify_prepare_job(prepare_pod)
        containers = current["status"].get("containerStatuses", [])
        assert len(containers) == 1, "Cannot confirm prepare container status"
        assert containers[0].get("restartCount") == 0, "Prepare container restarted"
        return containers[0].get("state", {})

    def _wait_for_prepare_retry_logs(self, target_device, timeout=300):
        """
        Wait until the logs of a target prepare pod show the automatic recovery
        path. The operator deletes the prepare job together with its pod logs when
        it starts a new one, so the logs must be checked before the OSD recovery
        completes.

        Args:
            target_device (str): Backing device verified by the interrupter
            timeout (int): Timeout in seconds

        Raises:
            TimeoutExpiredError: If no prepare pod shows the recovery path in time
        """

        def get_retry_logs():
            for prepare_pod in self._get_target_prepare_pods():
                try:
                    logs = pod.get_pod_logs(prepare_pod.name, container="provision")
                    verify_osd_prepare_retry_logs(
                        logs, target_device, self.claim["name"], self.encrypted
                    )
                    return prepare_pod.name, logs
                except (AssertionError, CommandFailed):
                    continue
            return None

        for retry_logs in TimeoutSampler(timeout, 2, get_retry_logs):
            if retry_logs:
                # The operator deletes these logs with the prepare pod, so save them
                prepare_pod_name, logs = retry_logs
                log.info(
                    f"Recovery decisions in the logs of prepare pod {prepare_pod_name}:\n"
                    f"{get_osd_prepare_recovery_lines(logs)}"
                )
                return

    def _get_prepare_wipes(self):
        """
        Get the number of wipe decisions in the logs of each target prepare pod.

        Returns:
            dict[str, int]: Wipe counts by pod UID. Missing logs are inconclusive.
        """
        wipes = {}
        for prepare_pod in self._get_target_prepare_pods():
            uid = prepare_pod.data["metadata"]["uid"]
            try:
                logs = pod.get_pod_logs(prepare_pod.name, container="provision")
            except CommandFailed as exc:
                raise UnexpectedBehaviour(
                    f"Cannot verify wipes for {prepare_pod.name}"
                ) from exc
            if not logs.strip():
                raise UnexpectedBehaviour(f"Empty prepare logs for {prepare_pod.name}")
            wipes[uid] = count_osd_prepare_wipes(logs)
        return wipes

    def _verify_wipe_flag_and_log_operator_activity(self, prepare_pod):
        """
        Verify that the initial prepare pod was started with the wipe devices
        from other clusters flag, and log the rook-ceph-operator messages related
        to the target PVC claim.

        Args:
            prepare_pod (Pod): The initial prepare Pod object
        """
        first_logs = pod.get_pod_logs(prepare_pod.name, container="provision")
        assert "--wipe-devices-from-other-clusters=true" in first_logs
        for operator_pod in pod.get_operator_pods():
            log.info(
                pod.get_pod_logs(
                    operator_pod.name,
                    since="10m",
                    grep=self.claim["name"],
                    first_match_only=False,
                )
            )

    def _verify_workloads_and_cluster_stability_after_recovery(self, recovered_osds):
        """
        Trigger reconciliation, verify the OSD UUIDs stay unchanged, verify the
        cluster health and the application workloads data integrity.

        Args:
            recovered_osds (dict[int, str]): Dict of recovered OSD IDs to UUIDs
        """
        baseline_wipes = self._get_prepare_wipes()
        assert storage_cluster.trigger_storage_cluster_reconciliation(
            config.ENV_DATA["storage_cluster_name"]
        )

        # Start sampling immediately, before workload I/O can delay observation.
        deadline = time.monotonic() + 60
        next_uuid_check = 0
        while True:
            for uid, wipes in self._get_prepare_wipes().items():
                assert wipes == baseline_wipes.get(
                    uid, 0
                ), f"Unexpected wipe count for prepare pod UID {uid}"
            now = time.monotonic()
            if now >= next_uuid_check or now >= deadline:
                assert get_osd_dump_map() == recovered_osds, "OSD UUIDs changed"
                next_uuid_check = now + 10
            if now >= deadline:
                break
            time.sleep(min(2, deadline - now))

        for pvc, app_pod, uids, files in self.workloads:
            assert get_pvc_pv_uids(pvc) == uids, f"PVC binding changed for {pvc.name}"
            verify_files_md5sum(app_pod, files)
            new_files = {"new.bin": write_file_with_fio(app_pod, "new.bin", 4)}
            verify_files_md5sum(app_pod, new_files)

        self.sanity_helpers.health_check()
        assert get_node_boot_id(self.node) == self.boot_id, "Target node rebooted"
        assert self.original_bindings.items() <= get_osd_node_pvc_pv_map().items()

    def _verify_missed_interruption(self, prepare_pod):
        """Require the original prepare attempt to succeed without a retry."""
        for current in TimeoutSampler(300, 10, prepare_pod.get):
            phase = current.get("status", {}).get("phase")
            if phase not in (constants.STATUS_PENDING, constants.STATUS_RUNNING):
                assert phase == constants.STATUS_SUCCEED, f"Prepare pod phase: {phase}"
                break

        job = prepare_pod.data["metadata"]["ownerReferences"][0]["name"]
        wait_for_job_completion(job, prepare_pod.namespace, timeout=60, sleep_time=5)
        state = self._verify_original_prepare(prepare_pod)
        code = state.get("terminated", {}).get("exitCode")
        assert code == 0, f"Prepare container exit code: {code}"
        self._verify_expansion()

    def _verify_expansion(self):
        """Check recovery before teardown can restore the original wipe policy."""
        return verify_osd_recovery(
            original_osds=self.original_osds,
            target_node=self.node,
            claim_uid=self.claim["uid"],
            spare_pv_uid=self.spare_pv_uid,
            encrypted=self.encrypted,
        )

    @polarion_id("OCS-8510")
    def test_partial_osd_recovery_after_prepare_interruption(
        self, request, enable_wipe_devices_from_other_clusters, verify_spare_pv
    ):
        """
        Recover partial OSD preparation after a controlled interruption.

        Steps:
        1. With wipeDevicesFromOtherClusters enabled (by the fixture), deploy the
           OSD prepare interrupter on the target node and expand the storage
           device set, to start the OSD prepare on the spare LSO disk.
        2. Pause Rook and interrupt mkfs on the disposable spare. Verify the
           target before writing a partial BlueStore label and clearing its
           backup copies. Preserve the signature.
        3. Verify that the BlueStore label is unreadable, ceph-volume raw list
           shows no usable OSD, the prepare pod is paused without restarts or
           replacement jobs, the wipe flag is set and the target node did not
           reboot.
        4. Resume the prepare process and allow the prepare job to clean and
           prepare the disk.
        5. Verify the OSD recovery, the new OSD creation, the OSD prepare retry
           logs, the encryption, and the stable UUIDs.
        6. Trigger StorageCluster reconciliation, verify the OSD UUIDs, Ceph
           health, StorageCluster Ready status, PV/PVC bindings, and the
           read/write I/O and checksums on the test workloads.
        """
        # Step 1: Deploy the interrupter and expand the device set to start OSD preparation
        log.info("Step 1: Deploying the interrupter and expanding the device set")
        log.warning("Writing a partial BlueStore label on spare %s", self.disk_id)
        interrupter_pod = deploy_osd_prepare_interrupter(self.node, self.disk_id)
        request.addfinalizer(interrupter_pod.delete)
        prepare_pod = self._expand_storage_device_set()
        self._verify_prepare_job(prepare_pod)
        pod_uid = prepare_pod.data["metadata"]["uid"]
        interrupter_pod.exec_cmd_on_pod(f"touch /tmp/target-{pod_uid}")

        # Step 2 & 3: Wait for the interrupter to verify the partial OSD state
        log.info("Step 2 & 3: Waiting for the interrupter to verify the partial OSD")
        if wait_for_interrupter_state(interrupter_pod.name, "paused") == "blocked":
            self._verify_missed_interruption(prepare_pod)
            pytest.skip("OSD preparation succeeded before we could interrupt mkfs")
        self._verify_original_prepare(prepare_pod)
        self._verify_wipe_flag_and_log_operator_activity(prepare_pod)
        assert get_node_boot_id(self.node) == self.boot_id, "Target node rebooted"
        pv = OCP(kind=constants.PV).get(self.pv_name)
        assert pv["metadata"]["uid"] == self.spare_pv_uid
        assert pv["spec"]["claimRef"]["uid"] == self.claim["uid"]
        assert os.path.basename(pv["spec"]["local"]["path"]) == self.disk_id
        mode = "luks" if self.encrypted else "raw"
        interrupter_pod.exec_cmd_on_pod(f"touch /tmp/tear-{mode}-{pod_uid}")

        wait_for_interrupter_state(interrupter_pod.name, "verified")
        evidence = pod.get_pod_logs(interrupter_pod.name)
        log.info(f"Interrupter logs:\n{evidence}")
        assert "INFO Simulated torn label" in evidence.splitlines()
        self._verify_original_prepare(prepare_pod)
        assert get_node_boot_id(self.node) == self.boot_id, "Target node rebooted"

        # Step 4: Resume the paused prepare to allow automatic cleanup and OSD preparation
        log.info("Step 4: Resuming the paused OSD prepare")
        resume_paused_osd_prepare(interrupter_pod)
        wait_for_interrupter_state(interrupter_pod.name, "resumed")
        resumed_logs = pod.get_pod_logs(interrupter_pod.name)
        log.info(f"Interrupter logs:\n{resumed_logs}")

        # Step 5: Wait for OSD recovery and verify new OSD properties
        log.info("Step 5: Verifying OSD recovery and encryption")
        target = re.search(
            rf"^INFO target=/dev/disk/by-id/{re.escape(self.disk_id)} backing=(/dev/\S+) ",
            resumed_logs,
            re.MULTILINE,
        )
        assert target, "Missing verified backing device in interrupter logs"
        self._wait_for_prepare_retry_logs(target[1])

        log.info("Step 6: Verifying expansion, cluster stability and workload data")
        recovered_osds = self._verify_expansion()
        self._verify_workloads_and_cluster_stability_after_recovery(recovered_osds)
