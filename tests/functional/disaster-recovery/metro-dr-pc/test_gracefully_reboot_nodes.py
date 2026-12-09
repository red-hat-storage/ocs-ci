import logging

import pytest

from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.framework.pytest_customization.marks import mdr, tier2, turquoise_squad
from ocs_ci.helpers.dr_helpers import (
    enable_unfence,
    get_current_primary_cluster_name,
    get_fence_state,
    gracefully_reboot_ocp_nodes,
    set_current_primary_cluster_context,
)
from ocs_ci.ocs import constants

logger = logging.getLogger(__name__)

polarion_id_cnv_primary_up = "OCS-XXXX"
polarion_id_cnv_primary_down = "OCS-XXXX"


@mdr
@tier2
@turquoise_squad
class TestNodeReboot:
    """
    Includes tests related to CNV discovered application workloads on MDR environment.
    """

    @pytest.fixture(autouse=True)
    def teardown(self, request, discovered_apps_dr_workload_cnv):
        """
        Teardown function: If fenced, un-fence the cluster and reboot nodes
        """

        def finalizer():
            if (
                self.primary_cluster_name is not None
                and get_fence_state(self.primary_cluster_name) == "Fenced"
            ):
                enable_unfence(self.primary_cluster_name)
                gracefully_reboot_ocp_nodes(
                    drcluster_name=self.primary_cluster_name, disable_eviction=True
                )

        request.addfinalizer(finalizer)

    def test_node_reboot(
        self,
        nodes_multicluster,
        discovered_apps_dr_workload_cnv,
        node_restart_teardown,
    ):
        """
        Tests to verify CNV discovered application failover and relocate between
        managed clusters using the MDR fencing and unfencing workflow.
        """
        self.primary_cluster_name = None

        CNVInstaller().download_and_extract_virtctl_binary()

        cnv_workloads = discovered_apps_dr_workload_cnv(
            pvc_vm=1, vm_type=constants.VM_VOLUME_DVT
        )
        self.wl_namespace = cnv_workloads[0].workload_namespace
        self.resource_name = cnv_workloads[0].discovered_apps_placement_name

        set_current_primary_cluster_context(
            self.wl_namespace,
            discovered_apps=True,
            resource_name=self.resource_name,
        )

        self.primary_cluster_name = get_current_primary_cluster_name(
            self.wl_namespace,
            discovered_apps=True,
            resource_name=self.resource_name,
        )
        logger.info(
            f"Primary cluster name: {self.primary_cluster_name}. Rebooting nodes"
        )
        gracefully_reboot_ocp_nodes(
            drcluster_name=self.primary_cluster_name, disable_eviction=True
        )
