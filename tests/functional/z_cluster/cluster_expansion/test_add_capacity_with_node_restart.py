import logging
import math

import pytest

from ocs_ci.framework.pytest_customization.marks import brown_squad
from ocs_ci.framework.testlib import (
    ignore_leftovers,
    ManageTest,
    tier4b,
    skipif_managed_service,
    skipif_hci_provider_and_client,
    skipif_external_mode,
)
from ocs_ci.framework import config
from ocs_ci.helpers.ceph_helpers import wait_for_percent_used_capacity_reached
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources import pod as pod_helpers
from ocs_ci.ocs.resources import storage_cluster
from ocs_ci.ocs.resources.job import wait_for_job_completion
from ocs_ci.ocs.node import get_ocs_nodes, wait_for_nodes_status
from ocs_ci.ocs.resources.storage_cluster import osd_encryption_verification
from ocs_ci.ocs.cluster import (
    CephCluster,
    check_ceph_health_after_add_capacity,
    get_percent_used_capacity,
    is_flexible_scaling_enabled,
    is_vsphere_ipi_cluster,
)

logger = logging.getLogger(__name__)


@brown_squad
@ignore_leftovers
@tier4b
@skipif_managed_service
@skipif_hci_provider_and_client
@skipif_external_mode
class TestAddCapacityNodeRestart(ManageTest):
    """
    Test add capacity when one of the worker nodes got restart
    in the middle of the process.
    """

    @pytest.mark.polarion_id("OCS-1313")
    def test_add_capacity_node_restart(
        self, add_capacity_setup, nodes, supported_configuration, fill_job_factory
    ):
        """Fill the cluster to 11% and restart one node during capacity expansion."""
        node_list = get_ocs_nodes(num_of_nodes=1)
        assert node_list, "No node to restart"

        max_osds = 15
        osd_pods_before = pod_helpers.get_osd_pods()
        assert len(osd_pods_before) < max_osds, "Maximum OSD count reached"

        target_percent = 11
        used_percent = get_percent_used_capacity()
        if used_percent >= target_percent:
            pytest.skip(f"Cluster usage already meets the {target_percent}% target")

        capacity_gib = CephCluster().get_ceph_capacity()
        data_gib = capacity_gib * (target_percent - used_percent) / 100
        # Incompressible fio writes 92% of the PVC to leave filesystem headroom.
        pvc_gib = math.ceil(data_gib / 0.92)
        fill_job = fill_job_factory(
            fill_mode="incompressible", storage=f"{pvc_gib}Gi", block_size="4M"
        )
        wait_for_job_completion(fill_job.name, fill_job.namespace, timeout=3600)
        wait_for_percent_used_capacity_reached(target_percent, timeout=120)

        osd_size = storage_cluster.get_osd_size()
        logger.info("Calling add_capacity function...")
        result = storage_cluster.add_capacity(osd_size)
        if result:
            logger.info("add capacity finished successfully")
        else:
            logger.info("add capacity failed")

        # Restart nodes while additional storage is being added
        node_names = [n.name for n in node_list]
        logger.info(f"Restart nodes: {node_names}")
        if is_vsphere_ipi_cluster():
            nodes.restart_nodes(nodes=node_list, wait=False)
            wait_for_nodes_status(node_names, constants.STATUS_READY, timeout=300)
        else:
            nodes.restart_nodes(nodes=node_list, wait=True)

        logger.info("Finished restarting the node list")

        # The exit criteria verification conditions here are not complete. When the branch
        # 'wip-add-capacity-e_e' will be merged into master I will use the functions from this branch.

        pod = OCP(kind=constants.POD, namespace=config.ENV_DATA["cluster_namespace"])
        if is_flexible_scaling_enabled():
            replica_count = 1
        else:
            replica_count = 3
        pod.wait_for_resource(
            timeout=600,
            condition=constants.STATUS_RUNNING,
            selector="app=rook-ceph-osd",
            resource_count=result * replica_count,
        )

        # Verify OSDs are encrypted
        if config.ENV_DATA.get("encryption_at_rest"):
            osd_encryption_verification()

        logger.info("Finished verifying add capacity osd storage with node restart")
        logger.info("Waiting for ceph health check to finished...")
        check_ceph_health_after_add_capacity()
