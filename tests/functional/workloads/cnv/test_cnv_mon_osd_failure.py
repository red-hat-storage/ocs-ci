import random
import time
import pytest
import logging


from ocs_ci.ocs import constants
from ocs_ci.framework.pytest_customization.marks import (
    polarion_id,
    magenta_squad,
    skipif_external_mode,
)
from ocs_ci.helpers.helpers import modify_deployment_replica_count
from ocs_ci.ocs.resources.pod import get_deployment_name, wait_for_pods_by_label_count
from ocs_ci.helpers.cnv_helpers import cal_md5sum_vm, run_dd_io
from ocs_ci.ocs.cluster import (
    CephCluster,
    check_osds_in_hosts_are_up,
    exec_ceph_osd_tree_with_retry,
)
from ocs_ci.ocs.resources.pod import get_osd_pods
from ocs_ci.utility import utils
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


def wait_for_osd_pods_running(expected_count=3, timeout=600, sleep=20):
    """
    Wait until 'expected_count' OSD pods exist and all of them are Running.

    'wait_for_pods_by_label_count' on its own is not sufficient here: it counts
    pod objects in any phase, so right after scaling a deployment back up it
    matches the freshly created Pending pod and returns immediately. It also
    only logs a warning on timeout, so it can never fail a test.

    Args:
        expected_count (int): Number of OSD pods expected in the cluster
        timeout (int): Time in seconds to wait for the OSD pods
        sleep (int): Time in seconds to sleep between attempts

    Raises:
        TimeoutExpiredError: If the OSD pods are not all Running in time

    """

    def _osd_pods_running():
        osd_pods = get_osd_pods()
        if len(osd_pods) != expected_count:
            logger.info(f"Found {len(osd_pods)} OSD pods, waiting for {expected_count}")
            return False
        not_running = [
            pod_obj.name
            for pod_obj in osd_pods
            if pod_obj.status() != constants.STATUS_RUNNING
        ]
        if not_running:
            logger.info(f"OSD pods not in Running state yet: {not_running}")
            return False
        return True

    for osd_pods_running in TimeoutSampler(
        timeout=timeout, sleep=sleep, func=_osd_pods_running
    ):
        if osd_pods_running:
            logger.info(f"All {expected_count} OSD pods are Running")
            return


def wait_for_osds_up_and_pgs_clean(osd_up_timeout=900, rebalance_timeout=2400):
    """
    Wait for Ceph to fully recover after an OSD was brought back:
    every OSD reported 'up' in the ceph osd tree and every PG back to
    'active+clean'.

    A Running OSD pod is not the same thing as an OSD that rejoined the
    cluster, and backfill after a long outage takes considerably longer than
    the pod restart, so both have to be waited on explicitly.

    Args:
        osd_up_timeout (int): Time in seconds to wait for all OSDs to be 'up'
        rebalance_timeout (int): Time in seconds to wait for the re-balance

    Raises:
        TimeoutExpiredError: If the OSDs did not all come up in time
        AssertionError: If the PGs did not get back to 'active+clean' in time

    """
    logger.info("Waiting for all OSDs to be reported 'up' in the ceph osd tree")
    for osds_up in TimeoutSampler(
        timeout=osd_up_timeout,
        sleep=30,
        func=lambda: check_osds_in_hosts_are_up(exec_ceph_osd_tree_with_retry()),
    ):
        if osds_up:
            logger.info("All OSDs are 'up' in the ceph osd tree")
            break

    logger.info("Waiting for all PGs to get back to 'active+clean'")
    assert CephCluster().wait_for_rebalance(
        timeout=rebalance_timeout
    ), f"PGs did not get back to 'active+clean' within {rebalance_timeout} seconds"
    logger.info("Ceph re-balance completed, all PGs are 'active+clean'")


@pytest.fixture(scope="class")
def setup_cnv_workload(
    request, setup_cnv, project_factory_class, multi_cnv_workload_class
):
    """
    Set up CNV workload and create initial data.
    """
    logger.test_step("Set up CNV workload and create initial data")
    proj_obj = project_factory_class()
    file_paths = ["/source_file.txt", "/new_file.txt"]
    (
        vm_objs_def,
        vm_objs_aggr,
        _,
        _,
    ) = multi_cnv_workload_class(namespace=proj_obj.namespace)
    all_vms = vm_objs_def + vm_objs_aggr
    logger.info(f"Created {len(all_vms)} VMs for mon/OSD failure testing")
    # multi_cnv_workload swallows per-VM creation errors and just logs them, so
    # an empty list here means every VM failed to come up. Without this guard
    # the data integrity loops below are no-ops and the tests pass vacuously.
    assert all_vms, (
        "No VMs were created for mon/OSD failure testing. Check the "
        "'Error occurred while creating VM' entries in the log."
    )
    source_csums = {
        vm_obj.name: run_dd_io(vm_obj, file_path=file_paths[0], verify=True)
        for vm_obj in all_vms
    }
    return all_vms, source_csums, file_paths


@magenta_squad
@skipif_external_mode
@pytest.mark.usefixtures("setup_cnv_workload")
class TestMonAndOSDFailures:
    """
    Tests Mon and OSD failures while CNV workloads are running.
    """

    @polarion_id("OCS-6609")
    @pytest.mark.parametrize("mon_count", [1, 2])
    def test_mon_failures(self, mon_count, request, setup_cnv_workload):
        """
        Test mon failure with VM workloads running in the background

        """
        ceph_obj = CephCluster()
        logger.test_step(f"Simulate {mon_count} mon failure(s)")

        mons = ceph_obj.get_mons_from_cluster()[:mon_count]

        def teardown():
            logger.info("Restoring mons back to 1 replica each")
            errors = []
            for mon in mons:
                try:
                    modify_deployment_replica_count(mon, 1)
                except Exception as e:
                    logger.exception(f"Failed to restore mon '{mon}': {e}")
                    errors.append(str(e))
            if errors:
                raise RuntimeError(
                    f"MON restoration failed for {len(errors)} deployment(s): {errors}"
                )

        request.addfinalizer(teardown)

        for mon in mons:
            logger.info(f"Scaling down mon deployment '{mon}' to 0 replicas")
            modify_deployment_replica_count(mon, 0)

        logger.info(
            f"Waiting 300 seconds to simulate {mon_count} mon(s) being inaccessible"
        )
        time.sleep(300)

        logger.test_step("Restore mons and verify Ceph health")
        for mon in mons:
            logger.info(f"Scaling mon deployment '{mon}' back to 1 replica")
            modify_deployment_replica_count(mon, 1)

        wait_for_pods_by_label_count(
            label=constants.MON_APP_LABEL, expected_count=3, timeout=300
        )
        logger.info("Running Ceph health check")
        utils.ceph_health_check(tries=20)

        logger.test_step("Verify data integrity and run I/O on all VMs")
        all_vms, source_csums, file_paths = setup_cnv_workload
        for vm_obj in all_vms:
            vm_obj.wait_for_ssh_connectivity()
            md5sum_after = cal_md5sum_vm(vm_obj, file_path=file_paths[0])
            logger.assertion(
                f"Data integrity: vm='{vm_obj.name}', "
                f"expected='{source_csums[vm_obj.name]}', actual='{md5sum_after}', "
                f"match={source_csums[vm_obj.name] == md5sum_after}"
            )
            assert (
                source_csums[vm_obj.name] == md5sum_after
            ), f"MD5 mismatch for VM '{vm_obj.name}' after mon failure"
            run_dd_io(vm_obj=vm_obj, file_path=file_paths[1])
        logger.info("Data integrity verified and I/O completed on all VMs")

    @polarion_id("OCS-6608")
    def test_single_osd_failure(self, request, setup_cnv_workload):
        """
        Test single osd failure with VM workloads running in the background

        """
        logger.test_step("Simulate single OSD failure")

        osd_pods = get_osd_pods()
        osd_pod_to_fail = random.choice(osd_pods).name
        osd_dep = get_deployment_name(osd_pod_to_fail)
        logger.info(
            f"Selected OSD pod '{osd_pod_to_fail}' (deployment: '{osd_dep}') for failure"
        )

        osd_count = len(osd_pods)

        def teardown():
            # The test body restores the OSD itself; this is the safety net for
            # the case where it failed before getting there. Leaving the OSD
            # down fails the session level ceph health check with a
            # CephHealthNotRecoveredException ~30 minutes later, far away from
            # the test that actually caused it.
            logger.info(f"Restoring OSD deployment '{osd_dep}' to 1 replica")
            try:
                modify_deployment_replica_count(osd_dep, 1)
                wait_for_osd_pods_running(expected_count=osd_count)
                wait_for_osds_up_and_pgs_clean()
            except Exception as e:
                logger.exception(f"Failed to restore OSD deployment '{osd_dep}': {e}")
                raise

        request.addfinalizer(teardown)

        logger.info(f"Scaling down OSD deployment '{osd_dep}' to 0 replicas")
        assert modify_deployment_replica_count(
            osd_dep, 0
        ), f"Failed to scale down OSD deployment '{osd_dep}'"
        logger.info("Waiting 600 seconds to simulate OSD being down")
        time.sleep(600)

        logger.test_step("Restore OSD and verify pod recovery")
        logger.info(f"Scaling OSD deployment '{osd_dep}' back to 1 replica")
        assert modify_deployment_replica_count(
            osd_dep, 1
        ), f"Failed to scale up OSD deployment '{osd_dep}'"

        wait_for_osd_pods_running(expected_count=osd_count)
        wait_for_osds_up_and_pgs_clean()

        logger.test_step("Verify data integrity and run I/O on all VMs")
        all_vms, source_csums, file_paths = setup_cnv_workload
        for vm_obj in all_vms:
            vm_obj.wait_for_ssh_connectivity()
            md5sum_after = cal_md5sum_vm(vm_obj, file_path=file_paths[0])
            logger.assertion(
                f"Data integrity: vm='{vm_obj.name}', "
                f"expected='{source_csums[vm_obj.name]}', actual='{md5sum_after}', "
                f"match={source_csums[vm_obj.name] == md5sum_after}"
            )
            assert (
                source_csums[vm_obj.name] == md5sum_after
            ), f"MD5 mismatch for VM '{vm_obj.name}' after OSD failure"
            run_dd_io(vm_obj=vm_obj, file_path=file_paths[1])
        logger.info("Data integrity verified and I/O completed on all VMs")
