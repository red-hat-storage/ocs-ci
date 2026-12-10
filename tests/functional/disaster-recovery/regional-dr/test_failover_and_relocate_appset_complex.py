import logging
from time import sleep

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.testlib import tier1, skipif_ocs_version
from ocs_ci.framework.pytest_customization.marks import rdr, turquoise_squad
from ocs_ci.helpers import dr_helpers
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs import constants

logger = logging.getLogger(__name__)


@rdr
@tier1
@turquoise_squad
@skipif_ocs_version("<4.16")
class TestFailoverAndRelocateAppSetComplex:
    """
    Test Failover and Relocate with Complex Data-Centric ApplicationSet (GitOps) Workloads.
    Workloads: postgres, postgres-wal, redis, rabbitmq, kafka, orders, shared-files.
    """

    @pytest.mark.parametrize(
        argnames=["pvc_interface", "workload"],
        argvalues=[
            pytest.param(constants.CEPHBLOCKPOOL, "postgres"),
            pytest.param(constants.CEPHFILESYSTEM, "postgres"),
            pytest.param(constants.CEPHBLOCKPOOL, "postgres-wal"),
            pytest.param(constants.CEPHFILESYSTEM, "postgres-wal"),
            pytest.param(constants.CEPHBLOCKPOOL, "redis"),
            pytest.param(constants.CEPHFILESYSTEM, "redis"),
            pytest.param(constants.CEPHBLOCKPOOL, "rabbitmq"),
            pytest.param(constants.CEPHFILESYSTEM, "rabbitmq"),
            pytest.param(constants.CEPHBLOCKPOOL, "kafka"),
            pytest.param(constants.CEPHFILESYSTEM, "kafka"),
            pytest.param(constants.CEPHBLOCKPOOL, "orders"),
            pytest.param(constants.CEPHFILESYSTEM, "orders"),
            pytest.param(constants.CEPHFILESYSTEM, "shared-files"),
        ],
    )
    def test_failover_and_relocate_appset_complex_workload(
        self,
        dr_workload,
        pvc_interface,
        workload,
    ):
        """
        Verify ApplicationSet deployment, validation, failover, and relocate for complex workloads:
            1) Deploy AppSet workload via GitOps/ACM and verify initial health / integrity
            2) Failover to secondary cluster and assert consistency / health
            3) Relocate back to primary and assert zero data loss / integrity
        """
        rdr_workload = dr_workload(
            num_of_subscription=0,
            num_of_appset=1,
            pvc_interface=pvc_interface,
            workloads=workload,
        )[0]

        primary_cluster_name_before_failover = (
            dr_helpers.get_current_primary_cluster_name(
                rdr_workload.workload_namespace,
                discovered_apps=False,
                resource_name=f"{rdr_workload.appset_placement_name}-drpc",
            )
        )
        config.switch_to_cluster_by_name(primary_cluster_name_before_failover)

        # Validate initial deployment health, deployments, pods, PVCs, images, viewer health
        if hasattr(rdr_workload, "validate_workload"):
            rdr_workload.validate_workload()

        secondary_cluster_name = dr_helpers.get_current_secondary_cluster_name(
            rdr_workload.workload_namespace,
            discovered_apps=False,
            resource_name=f"{rdr_workload.appset_placement_name}-drpc",
        )

        scheduling_interval = dr_helpers.get_scheduling_interval(
            rdr_workload.workload_namespace,
            discovered_apps=False,
            resource_name=f"{rdr_workload.appset_placement_name}-drpc",
        )
        drpc_obj = DRPC(
            namespace=constants.GITOPS_CLUSTER_NAMESPACE,
            resource_name=f"{rdr_workload.appset_placement_name}-drpc",
        )
        wait_time = 2 * scheduling_interval
        logger.info(f"Waiting for {wait_time} minutes to run IOs")
        sleep(wait_time * 60)

        if pvc_interface == constants.CEPHFILESYSTEM:
            config.switch_to_cluster_by_name(secondary_cluster_name)
            dr_helpers.wait_for_replication_destinations_creation(
                rdr_workload.workload_pvc_count, rdr_workload.workload_namespace
            )

        logger.info("Checking for lastGroupSyncTime")
        dr_helpers.verify_last_group_sync_time(drpc_obj, scheduling_interval)

        # Failover to secondary cluster
        logger.info(f"Initiating Failover to {secondary_cluster_name}")
        dr_helpers.failover(
            failover_cluster=secondary_cluster_name,
            namespace=rdr_workload.workload_namespace,
            discovered_apps=False,
            workload_placement_name=rdr_workload.appset_placement_name,
            old_primary=primary_cluster_name_before_failover,
            workload_instance=rdr_workload,
        )

        # Verify resources creation on secondary cluster (failover cluster)
        config.switch_to_cluster_by_name(secondary_cluster_name)
        dr_helpers.wait_for_all_resources_creation(
            rdr_workload.workload_pvc_count,
            rdr_workload.workload_pod_count,
            rdr_workload.workload_namespace,
            timeout=1200,
            discovered_apps=False,
        )

        # Post-failover integrity validation
        if hasattr(rdr_workload, "validate_failover"):
            rdr_workload.validate_failover()

        if pvc_interface == constants.CEPHFILESYSTEM:
            config.switch_to_cluster_by_name(secondary_cluster_name)
            dr_helpers.wait_for_replication_destinations_deletion(
                rdr_workload.workload_namespace
            )
            config.switch_to_cluster_by_name(primary_cluster_name_before_failover)
            dr_helpers.wait_for_replication_destinations_creation(
                rdr_workload.workload_pvc_count, rdr_workload.workload_namespace
            )

        # Relocate back to primary
        primary_cluster_name_after_failover = (
            dr_helpers.get_current_primary_cluster_name(
                rdr_workload.workload_namespace,
                discovered_apps=False,
                resource_name=f"{rdr_workload.appset_placement_name}-drpc",
            )
        )
        config.switch_to_cluster_by_name(primary_cluster_name_before_failover)
        secondary_cluster_name = dr_helpers.get_current_secondary_cluster_name(
            rdr_workload.workload_namespace,
            discovered_apps=False,
            resource_name=f"{rdr_workload.appset_placement_name}-drpc",
        )

        scheduling_interval = dr_helpers.get_scheduling_interval(
            rdr_workload.workload_namespace,
            discovered_apps=False,
            resource_name=f"{rdr_workload.appset_placement_name}-drpc",
        )

        logger.info("Running Relocate Steps")
        wait_time = 2 * scheduling_interval
        logger.info(f"Waiting for {wait_time} minutes to run IOs")
        sleep(wait_time * 60)

        logger.info("Checking for lastGroupSyncTime")
        dr_helpers.verify_last_group_sync_time(drpc_obj, scheduling_interval)

        dr_helpers.relocate(
            preferred_cluster=secondary_cluster_name,
            namespace=rdr_workload.workload_namespace,
            workload_placement_name=rdr_workload.appset_placement_name,
            discovered_apps=False,
            old_primary=primary_cluster_name_after_failover,
            workload_instance=rdr_workload,
        )

        # Verify resources creation on target cluster
        config.switch_to_cluster_by_name(primary_cluster_name_before_failover)
        dr_helpers.wait_for_all_resources_creation(
            rdr_workload.workload_pvc_count,
            rdr_workload.workload_pod_count,
            rdr_workload.workload_namespace,
            timeout=1200,
            discovered_apps=False,
        )

        # Post-relocate integrity validation (zero data loss)
        if hasattr(rdr_workload, "validate_relocate"):
            rdr_workload.validate_relocate()

        if pvc_interface == constants.CEPHFILESYSTEM:
            config.switch_to_cluster_by_name(primary_cluster_name_before_failover)
            dr_helpers.wait_for_replication_destinations_deletion(
                rdr_workload.workload_namespace
            )
            config.switch_to_cluster_by_name(primary_cluster_name_after_failover)
            dr_helpers.wait_for_replication_destinations_creation(
                rdr_workload.workload_pvc_count, rdr_workload.workload_namespace
            )
