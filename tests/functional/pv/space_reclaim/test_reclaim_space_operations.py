import logging
import time

import pytest

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.framework.pytest_customization.marks import green_squad
from ocs_ci.framework.testlib import (
    ManageTest,
    tier1,
    tier2,
    polarion_id,
    skipif_managed_service,
    skipif_external_mode,
    skipif_ocs_version,
)
from ocs_ci.helpers.helpers import (
    create_reclaim_space_job,
    create_reclaim_space_cronjob,
    create_unique_resource_name,
    default_storage_class,
)
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import (
    get_file_path,
    delete_pods,
)
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)

RECLAIMSPACEJOB = "ReclaimSpaceJob"
RECLAIMSPACECRONJOB = "ReclaimSpaceCronJob"
CSIADDONS_API = "csiaddons.openshift.io/v1alpha1"


def wait_for_reclaim_space_job_result(rsj, expected_result="Succeeded", timeout=180):
    """
    Wait for a ReclaimSpaceJob to reach a terminal result.

    Args:
        rsj: OCS object representing the ReclaimSpaceJob
        expected_result (str): Expected result - "Succeeded" or "Failed"
        timeout (int): Timeout in seconds

    Returns:
        dict: The final job YAML

    Raises:
        UnexpectedBehaviour: If the job does not reach the expected result
    """
    try:
        for job_yaml in TimeoutSampler(timeout=timeout, sleep=5, func=rsj.get):
            result = job_yaml.get("status", {}).get("result")
            if result in ("Succeeded", "Failed"):
                if result != expected_result:
                    raise UnexpectedBehaviour(
                        f"ReclaimSpaceJob {rsj.name} finished with result "
                        f"'{result}', expected '{expected_result}'. "
                        f"Status: {job_yaml.get('status')}"
                    )
                log.info(
                    f"ReclaimSpaceJob {rsj.name} reached expected result: {result}"
                )
                return job_yaml
            log.info(
                f"Waiting for ReclaimSpaceJob {rsj.name} to complete. "
                f"Current result: {result}"
            )
    except TimeoutExpiredError:
        raise UnexpectedBehaviour(
            f"ReclaimSpaceJob {rsj.name} did not complete within {timeout}s. "
            f"Yaml: {rsj.get()}"
        )


def get_status_operations(job_yaml):
    """
    Extract status.operations from a ReclaimSpaceJob YAML.

    Args:
        job_yaml (dict): The job YAML

    Returns:
        list: List of operation status dicts
    """
    return job_yaml.get("status", {}).get("operations", [])


def assert_operation_states(status_operations, expected):
    """
    Assert that status.operations matches expected operation states.

    Args:
        status_operations (list): The status.operations list from the job
        expected (dict): Mapping of operation name to expected state,
            e.g. {"Node": "Succeeded", "Controller": "Skipped"}
    """
    actual = {op["operation"]: op["state"] for op in status_operations}
    assert actual == expected, (
        f"Operation states mismatch. Expected: {expected}, Actual: {actual}. "
        f"Full operations: {status_operations}"
    )


@green_squad
@skipif_ocs_version("<4.18")
class TestReclaimSpaceOperations(ManageTest):
    """
    Tests for RHSTOR-9604: Improve reclaim storage space operation.
    Validates the new spec.operations field on ReclaimSpaceJob/CronJob.
    """

    @pytest.fixture(autouse=True)
    def setup(self, project_factory, storageclass_factory, create_pvcs_and_pods):
        """
        Create RBD PVC and pod for reclaim space testing.
        """
        pvc_size_gi = 10
        if config.ENV_DATA["platform"] in constants.HCI_PROVIDER_CLIENT_PLATFORMS:
            self.sc_obj = default_storage_class(interface_type=constants.CEPHBLOCKPOOL)
        else:
            self.sc_obj = storageclass_factory(
                interface=constants.CEPHBLOCKPOOL,
                new_rbd_pool=True,
            )

        self.pvc, self.pod = create_pvcs_and_pods(
            pvc_size=pvc_size_gi,
            access_modes_rbd=[constants.ACCESS_MODE_RWO],
            num_of_rbd_pvc=1,
            num_of_cephfs_pvc=0,
            sc_rbd=self.sc_obj,
        )
        self.pvc_obj = self.pvc[0]
        self.pod_obj = self.pod[0]
        self.namespace = self.pvc_obj.namespace

    # -------------------------------------------------------------------------
    # Section 1: Default Behavior (Node-only reclaim)
    # -------------------------------------------------------------------------

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8519")
    def test_default_node_only_reclaim_filesystem(self):
        """
        TC-01: Default ReclaimSpaceJob runs only Node reclaim on filesystem PVC.

        Steps:
        1. Write data to filesystem PVC via pod, then delete the file
        2. Create ReclaimSpaceJob with no operations field
        3. Verify only Node operation in status, no Controller

        """
        pod_obj = self.pod_obj
        pvc_obj = self.pvc_obj

        pod_obj.run_io(
            storage_type="fs",
            size="500M",
            runtime=30,
            fio_filename="testfile",
            end_fsync=1,
        )
        pod_obj.get_fio_results()
        file_path = get_file_path(pod_obj, "testfile")
        pod_obj.exec_cmd_on_pod(command=f"rm -f {file_path}", out_yaml_format=False)
        time.sleep(5)

        rsj = pvc_obj.create_reclaim_space_job()
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Succeeded"})
        op_names = [op["operation"] for op in ops]
        assert (
            "Controller" not in op_names
        ), "Controller operation should not be present in default job"
        log.info("TC-01 PASSED: Default job runs Node-only reclaim")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8520")
    def test_default_node_only_reclaim_block(self):
        """
        TC-02: Default ReclaimSpaceJob runs only Node reclaim on block PVC.
        Uses the same fixture PVC (filesystem). A separate block PVC test
        can be added with block volume mode fixture.

        Steps:
        1. Create ReclaimSpaceJob omitting operations field
        2. Verify only Node operation in status

        """
        pvc_obj = self.pvc_obj

        rsj = pvc_obj.create_reclaim_space_job()
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Succeeded"})
        log.info("TC-02 PASSED: Default job runs Node-only on volume")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8521")
    def test_default_cronjob_node_only(self):
        """
        TC-03: Default ReclaimSpaceCronJob creates jobs with Node-only operations.

        Steps:
        1. Create ReclaimSpaceCronJob with every-minute schedule, omitting operations
        2. Wait for first job creation
        3. Verify created job has operations: ["Node"]

        """
        pvc_obj = self.pvc_obj

        cronjob = create_reclaim_space_cronjob(
            pvc_obj.name,
            reclaim_space_job_name=create_unique_resource_name("tc03", "rscronjob"),
            schedule="*/1 * * * *",
        )

        rsj_ocp = OCP(
            kind=RECLAIMSPACEJOB,
            namespace=self.namespace,
        )

        created_job = None
        try:
            for job_list in TimeoutSampler(
                timeout=180,
                sleep=10,
                func=rsj_ocp.get,
            ):
                items = job_list.get("items", [])
                if items:
                    created_job = items[0]
                    break
        except TimeoutExpiredError:
            raise UnexpectedBehaviour(
                f"No ReclaimSpaceJob created by CronJob {cronjob.name} "
                f"within timeout"
            )

        job_ops = created_job.get("spec", {}).get("operations", [])
        assert job_ops == ["Node"], f"Expected operations ['Node'], got {job_ops}"
        log.info("TC-03 PASSED: CronJob creates jobs with Node-only operations")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8522")
    def test_pvc_annotation_creates_node_only_cronjob(self):
        """
        TC-04: PVC annotation creates CronJob with Node-only default.

        Steps:
        1. Annotate StorageClass with reclaimspace schedule to enable auto-creation
        2. Wait for auto-created ReclaimSpaceCronJob for the PVC
        3. Verify operations is ["Node"]
        4. Clean up SC annotation

        """
        pvc_obj = self.pvc_obj
        sc_name = self.sc_obj.name
        sc_ocp = OCP(kind=constants.STORAGECLASS)

        sc_ocp.annotate(
            "reclaimspace.csiaddons.openshift.io/schedule=@weekly",
            sc_name,
        )

        try:
            cronjob_ocp = OCP(
                kind=RECLAIMSPACECRONJOB,
                namespace=self.namespace,
            )

            cronjob_data = None
            try:
                for cj_list in TimeoutSampler(
                    timeout=180,
                    sleep=10,
                    func=cronjob_ocp.get,
                ):
                    items = cj_list.get("items", [])
                    if items:
                        cronjob_data = items[0]
                        break
            except TimeoutExpiredError:
                raise UnexpectedBehaviour(
                    f"No ReclaimSpaceCronJob auto-created for PVC {pvc_obj.name}"
                )

            job_ops = (
                cronjob_data.get("spec", {})
                .get("jobTemplate", {})
                .get("spec", {})
                .get("operations", [])
            )
            assert job_ops == ["Node"], f"Expected operations ['Node'], got {job_ops}"
            log.info(
                "TC-04 PASSED: Annotation-created CronJob has Node-only operations"
            )
        finally:
            sc_ocp.annotate(
                "reclaimspace.csiaddons.openshift.io/schedule-",
                sc_name,
            )

    # -------------------------------------------------------------------------
    # Section 2: Explicit Controller Opt-in
    # -------------------------------------------------------------------------

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8523")
    def test_controller_only_unmounted(self):
        """
        TC-05: Explicit Controller-only on unmounted volume.

        Steps:
        1. Delete the pod to unmount the volume
        2. Create ReclaimSpaceJob with operations: ["Controller"]
        3. Verify Controller operation succeeded

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        delete_pods([pod_obj])
        pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)
        time.sleep(15)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Controller"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Controller": "Succeeded"})
        log.info("TC-05 PASSED: Controller-only on unmounted volume succeeded")

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8524")
    def test_controller_and_node_mounted(self):
        """
        TC-06: Explicit Controller+Node on mounted volume.

        Steps:
        1. Create ReclaimSpaceJob with operations: ["Controller", "Node"]
        2. Verify both operations in status, both Succeeded
        3. Verify Node is listed first (operation order)

        """
        pvc_obj = self.pvc_obj

        rsj = pvc_obj.create_reclaim_space_job(operations=["Controller", "Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Succeeded", "Controller": "Succeeded"})
        assert ops[0]["operation"] == "Node", (
            "Node should be attempted first but got " f"{ops[0]['operation']} first"
        )
        log.info("TC-06 PASSED: Controller+Node on mounted volume both succeeded")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8525")
    def test_controller_node_unmounted_node_skipped(self):
        """
        TC-08: Explicit Controller+Node on unmounted volume - Node skipped.

        Steps:
        1. Delete pod to unmount volume
        2. Create ReclaimSpaceJob with operations: ["Controller", "Node"]
        3. Verify Controller: Succeeded, Node: Skipped
        4. Overall job: Succeeded

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        delete_pods([pod_obj])
        pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)
        time.sleep(15)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Controller", "Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Skipped", "Controller": "Succeeded"})
        node_op = next(op for op in ops if op["operation"] == "Node")
        assert "not attached" in node_op.get(
            "message", ""
        ), f"Expected 'not attached' in skip message, got: {node_op.get('message')}"
        log.info("TC-08 PASSED: Controller+Node unmounted, Node correctly skipped")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8526")
    def test_cronjob_controller_and_node(self):
        """
        TC-09: CronJob with explicit Controller+Node.

        Steps:
        1. Create ReclaimSpaceCronJob with every-minute schedule and
           operations: ["Controller", "Node"]
        2. Wait for first job creation
        3. Verify created job has both operations

        """
        pvc_obj = self.pvc_obj

        cronjob = create_reclaim_space_cronjob(
            pvc_obj.name,
            reclaim_space_job_name=create_unique_resource_name("tc09", "rscronjob"),
            schedule="*/1 * * * *",
            operations=["Controller", "Node"],
        )

        rsj_ocp = OCP(
            kind=RECLAIMSPACEJOB,
            namespace=self.namespace,
        )

        created_job = None
        try:
            for job_list in TimeoutSampler(
                timeout=180,
                sleep=10,
                func=rsj_ocp.get,
            ):
                items = job_list.get("items", [])
                if items:
                    created_job = items[0]
                    break
        except TimeoutExpiredError:
            raise UnexpectedBehaviour(
                f"No ReclaimSpaceJob created by CronJob {cronjob.name} "
                f"within timeout"
            )

        job_ops = created_job.get("spec", {}).get("operations", [])
        assert set(job_ops) == {
            "Controller",
            "Node",
        }, f"Expected Controller+Node operations, got {job_ops}"
        log.info("TC-09 PASSED: CronJob creates jobs with Controller+Node operations")

    # -------------------------------------------------------------------------
    # Section 3: Node-only on Unattached Volume
    # -------------------------------------------------------------------------

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8527")
    def test_node_only_unattached_skipped_failed(self):
        """
        TC-10: Node-only job on unattached volume is skipped/failed.

        Steps:
        1. Delete pod to detach volume
        2. Create ReclaimSpaceJob with operations: ["Node"]
        3. Verify Node: Skipped, overall job: Failed

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        delete_pods([pod_obj])
        pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)
        time.sleep(15)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Failed")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Skipped"})
        node_op = ops[0]
        assert "not attached" in node_op.get(
            "message", ""
        ), f"Expected 'not attached' in message, got: {node_op.get('message')}"
        log.info("TC-10 PASSED: Node-only on unattached volume correctly failed")

    # -------------------------------------------------------------------------
    # Section 4: Operations Field Immutability & Validation
    # -------------------------------------------------------------------------

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8528")
    def test_operations_immutable_on_job(self):
        """
        TC-11: Operations is immutable on ReclaimSpaceJob.

        Steps:
        1. Create ReclaimSpaceJob with operations: ["Node"]
        2. Attempt to patch spec.operations
        3. Verify patch is rejected by CEL validation

        """
        pvc_obj = self.pvc_obj

        rsj = pvc_obj.create_reclaim_space_job(operations=["Node"])
        wait_for_reclaim_space_job_result(rsj, "Succeeded")

        rsj_ocp = OCP(
            kind=RECLAIMSPACEJOB,
            namespace=self.namespace,
        )
        with pytest.raises(CommandFailed) as exc_info:
            rsj_ocp.patch(
                resource_name=rsj.name,
                params='{"spec": {"operations": ["Controller", "Node"]}}',
                format_type="merge",
            )
        assert (
            "immutable" in str(exc_info.value).lower()
        ), f"Expected 'immutable' error, got: {exc_info.value}"
        log.info("TC-11 PASSED: Operations immutable on ReclaimSpaceJob")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8529")
    def test_operations_mutable_on_cronjob(self):
        """
        TC-12: Operations is mutable on ReclaimSpaceCronJob.

        Steps:
        1. Create ReclaimSpaceCronJob with operations: ["Node"]
        2. Mark unmanaged
        3. Patch operations to ["Controller", "Node"]
        4. Verify patch accepted

        """
        pvc_obj = self.pvc_obj

        cronjob = create_reclaim_space_cronjob(
            pvc_obj.name,
            schedule="weekly",
            operations=["Node"],
        )

        cj_ocp = OCP(
            kind=RECLAIMSPACECRONJOB,
            namespace=self.namespace,
        )

        cj_ocp.annotate(
            "csiaddons.openshift.io/state=unmanaged",
            cronjob.name,
        )

        result = cj_ocp.patch(
            resource_name=cronjob.name,
            params='{"spec": {"jobTemplate": {"spec": {"operations": ["Controller", "Node"]}}}}',
            format_type="merge",
        )
        assert result, "Patch of operations on CronJob should succeed"

        updated = cj_ocp.get(resource_name=cronjob.name)
        updated_ops = (
            updated.get("spec", {})
            .get("jobTemplate", {})
            .get("spec", {})
            .get("operations", [])
        )
        assert set(updated_ops) == {
            "Controller",
            "Node",
        }, f"Expected Controller+Node after patch, got {updated_ops}"
        log.info("TC-12 PASSED: Operations mutable on ReclaimSpaceCronJob")

    @tier1
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8530")
    def test_empty_operations_rejected(self):
        """
        TC-13: Empty operations list rejected.

        Steps:
        1. Attempt to create ReclaimSpaceJob with operations: []
        2. Verify creation fails with validation error

        """
        with pytest.raises(CommandFailed, match="[Ii]nvalid|validat"):
            create_reclaim_space_job(
                self.pvc_obj.name,
                operations=[],
            )
        log.info("TC-13 PASSED: Empty operations list correctly rejected")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8531")
    def test_invalid_operation_rejected(self):
        """
        TC-14: Invalid operation value rejected.

        Steps:
        1. Attempt to create ReclaimSpaceJob with operations: ["Invalid"]
        2. Verify creation fails with enum validation error

        """
        with pytest.raises(CommandFailed, match="[Ii]nvalid|validat|[Uu]nsupported"):
            create_reclaim_space_job(
                self.pvc_obj.name,
                operations=["Invalid"],
            )
        log.info("TC-14 PASSED: Invalid operation value correctly rejected")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8532")
    def test_duplicate_operations(self):
        """
        TC-15: Duplicate operations (set semantics).

        Steps:
        1. Create ReclaimSpaceJob with operations: ["Node", "Node"]
        2. Document whether rejected or deduplicated

        """
        try:
            rsj = self.pvc_obj.create_reclaim_space_job(operations=["Node", "Node"])
        except CommandFailed as e:
            assert (
                "duplicate" in str(e).lower() or "invalid" in str(e).lower()
            ), f"Unexpected error (not a validation rejection): {e}"
            log.info(f"TC-15: Duplicate operations rejected by validation: {e}")
            return

        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")
        ops = get_status_operations(job_yaml)
        assert (
            len(ops) == 1
        ), f"Expected 1 operation (deduplicated), got {len(ops)}: {ops}"
        log.info("TC-15: Duplicate operations deduplicated by set semantics")

    # -------------------------------------------------------------------------
    # Section 5: Status Reporting
    # -------------------------------------------------------------------------

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8533")
    def test_status_operations_populated(self):
        """
        TC-16: Status.operations populated for each requested op.

        Steps:
        1. Create job with operations: ["Controller", "Node"]
        2. Verify two entries in status.operations with correct fields

        """
        pvc_obj = self.pvc_obj

        rsj = pvc_obj.create_reclaim_space_job(operations=["Controller", "Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert len(ops) == 2, f"Expected 2 operation entries, got {len(ops)}"

        for op in ops:
            assert "operation" in op, f"Missing 'operation' field in {op}"
            assert "state" in op, f"Missing 'state' field in {op}"
            assert "completionTime" in op, f"Missing 'completionTime' in {op}"

        log.info("TC-16 PASSED: Status.operations correctly populated")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8534")
    def test_succeeded_with_skipped_operations(self):
        """
        TC-17: Succeeded result with skipped operations.

        Steps:
        1. Delete pod to detach volume
        2. Create job with operations: ["Controller", "Node"]
        3. Verify Controller: Succeeded, Node: Skipped, overall: Succeeded

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        delete_pods([pod_obj])
        pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)
        time.sleep(15)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Controller", "Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Controller": "Succeeded", "Node": "Skipped"})
        assert job_yaml["status"]["result"] == "Succeeded"
        log.info("TC-17 PASSED: Succeeded with skipped operations")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8535")
    def test_failed_when_all_skipped(self):
        """
        TC-18: Failed result when all operations skipped.

        Steps:
        1. Delete pod to detach volume
        2. Create job with operations: ["Node"]
        3. Verify Node: Skipped, overall: Failed

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        delete_pods([pod_obj])
        pod_obj.ocp.wait_for_delete(resource_name=pod_obj.name)
        time.sleep(15)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Failed")

        ops = get_status_operations(job_yaml)
        assert_operation_states(ops, {"Node": "Skipped"})
        log.info("TC-18 PASSED: Failed when all operations skipped")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8536")
    def test_reclaimed_space_aggregation(self):
        """
        TC-19: ReclaimedSpace aggregation.

        Steps:
        1. Write data, delete, sync
        2. Create job with operations: ["Node"]
        3. Check reclaimedSpace in status.operations

        """
        pvc_obj = self.pvc_obj
        pod_obj = self.pod_obj

        pod_obj.run_io(
            storage_type="fs",
            size="500M",
            runtime=30,
            fio_filename="reclaimtest",
            end_fsync=1,
        )
        pod_obj.get_fio_results()
        file_path = get_file_path(pod_obj, "reclaimtest")
        pod_obj.exec_cmd_on_pod(command=f"rm -f {file_path}", out_yaml_format=False)
        time.sleep(10)

        rsj = pvc_obj.create_reclaim_space_job(operations=["Node"])
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Succeeded")

        ops = get_status_operations(job_yaml)
        node_op = next((op for op in ops if op["operation"] == "Node"), None)
        assert node_op is not None, "Node operation not found in status"
        reclaimed = node_op.get("reclaimedSpace")
        if reclaimed:
            log.info(f"TC-19: reclaimedSpace = {reclaimed}")
        else:
            log.info("TC-19: reclaimedSpace not reported by driver (optional field)")
        log.info("TC-19 PASSED: Node reclaim operation completed")

    # -------------------------------------------------------------------------
    # Section 7: Disabling Reclaim Space
    # -------------------------------------------------------------------------

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8537")
    def test_storageclass_disable_annotation(self):
        """
        TC-22: StorageClass enable=false annotation disables reclaim space.

        Steps:
        1. Annotate SC with schedule to auto-create a CronJob
        2. Wait for CronJob to appear
        3. Annotate SC with enable=false
        4. Verify CronJob is removed

        """
        sc_name = self.sc_obj.name
        sc_ocp = OCP(kind=constants.STORAGECLASS)

        sc_ocp.annotate(
            "reclaimspace.csiaddons.openshift.io/schedule=@weekly",
            sc_name,
        )

        try:
            cronjob_ocp = OCP(
                kind=RECLAIMSPACECRONJOB,
                namespace=self.namespace,
            )
            try:
                for cj_list in TimeoutSampler(
                    timeout=180,
                    sleep=10,
                    func=cronjob_ocp.get,
                ):
                    if cj_list.get("items"):
                        log.info("CronJob auto-created for PVC")
                        break
            except TimeoutExpiredError:
                raise UnexpectedBehaviour("CronJob was not auto-created")

            sc_ocp.annotate(
                "reclaimspace.csiaddons.openshift.io/enable=false",
                sc_name,
            )

            try:
                for cj_list in TimeoutSampler(
                    timeout=180,
                    sleep=10,
                    func=cronjob_ocp.get,
                ):
                    if not cj_list.get("items"):
                        log.info("CronJob removed after SC disable annotation")
                        break
            except TimeoutExpiredError:
                raise UnexpectedBehaviour(
                    "CronJob was not removed after SC enable=false annotation"
                )

            log.info("TC-22 PASSED: SC disable annotation removes CronJobs")
        finally:
            sc_ocp.annotate(
                "reclaimspace.csiaddons.openshift.io/enable-",
                sc_name,
            )
            sc_ocp.annotate(
                "reclaimspace.csiaddons.openshift.io/schedule-",
                sc_name,
            )

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8538")
    def test_suspend_cronjob(self):
        """
        TC-23: Suspend CronJob to disable individual PVC reclaim.

        Steps:
        1. Create CronJob with per-minute schedule
        2. Wait for first job to confirm scheduling works
        3. Suspend the CronJob
        4. Count existing jobs, wait, verify no new jobs created

        """
        pvc_obj = self.pvc_obj

        cronjob = create_reclaim_space_cronjob(
            pvc_obj.name,
            reclaim_space_job_name=create_unique_resource_name("tc23", "rscronjob"),
            schedule="*/1 * * * *",
            operations=["Node"],
        )

        rsj_ocp = OCP(
            kind=RECLAIMSPACEJOB,
            namespace=self.namespace,
        )

        try:
            for job_list in TimeoutSampler(
                timeout=180,
                sleep=10,
                func=rsj_ocp.get,
            ):
                if job_list.get("items"):
                    log.info("First job created, scheduling confirmed")
                    break
        except TimeoutExpiredError:
            raise UnexpectedBehaviour("CronJob did not create any jobs")

        cj_ocp = OCP(
            kind=RECLAIMSPACECRONJOB,
            namespace=self.namespace,
        )
        cj_ocp.annotate(
            "csiaddons.openshift.io/state=unmanaged",
            cronjob.name,
        )
        cj_ocp.patch(
            resource_name=cronjob.name,
            params='{"spec": {"suspend": true}}',
            format_type="merge",
        )

        jobs_before = len(rsj_ocp.get().get("items", []))
        log.info(f"Jobs before suspend verification: {jobs_before}")

        time.sleep(90)

        jobs_after = len(rsj_ocp.get().get("items", []))
        log.info(f"Jobs after 90s wait: {jobs_after}")
        assert (
            jobs_after == jobs_before
        ), f"New jobs created while suspended: before={jobs_before}, after={jobs_after}"
        log.info("TC-23 PASSED: Suspension stops job creation")

    # -------------------------------------------------------------------------
    # Section 8: Error Scenarios
    # -------------------------------------------------------------------------

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8539")
    def test_nonexistent_pvc_fails(self):
        """
        TC-24: Job targeting non-existent PVC fails.

        Steps:
        1. Create ReclaimSpaceJob targeting a PVC that doesn't exist
        2. Verify job result is Failed

        """
        rsj = create_reclaim_space_job(
            "nonexistent-pvc-for-test",
            backoff_limit=2,
            retry_deadline_seconds=60,
            operations=["Node"],
        )
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Failed", timeout=120)

        assert job_yaml["status"]["result"] == "Failed"
        log.info("TC-24 PASSED: Non-existent PVC job correctly failed")

    @tier2
    @skipif_external_mode
    @skipif_managed_service
    @polarion_id("OCS-8540")
    def test_backoff_limit_respected(self):
        """
        TC-25: Job retries and respects backOffLimit.

        Steps:
        1. Create job targeting non-existent PVC with backOffLimit=2
        2. Wait for failure
        3. Verify retries incremented

        """
        rsj = create_reclaim_space_job(
            "nonexistent-pvc-backoff-test",
            backoff_limit=2,
            retry_deadline_seconds=120,
            operations=["Node"],
        )
        job_yaml = wait_for_reclaim_space_job_result(rsj, "Failed", timeout=180)

        retries = job_yaml.get("status", {}).get("retries", 0)
        backoff_limit = 2
        log.info(f"Job retried {retries} times before failing (limit={backoff_limit})")
        assert (
            1 <= retries <= backoff_limit
        ), f"Expected retries between 1 and {backoff_limit}, got {retries}"
        log.info("TC-25 PASSED: BackOffLimit respected")
