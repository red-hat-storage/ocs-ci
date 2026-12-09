import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import mdr, tier2, turquoise_squad
from ocs_ci.helpers.dr_helpers import (
    enable_unfence,
    get_fence_state,
    gracefully_reboot_ocp_nodes,
)
from ocs_ci.ocs.utils import get_primary_cluster_config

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
    def teardown(self, request):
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
        node_restart_teardown,
    ):
        """
        Tests to verify CNV discovered application failover and relocate between
        managed clusters using the MDR fencing and unfencing workflow.
        """
        self.primary_cluster_name = None

        self.primary_cluster_name = get_primary_cluster_config().ENV_DATA[
            "cluster_name"
        ]
        logger.info(
            f"Primary cluster name: {self.primary_cluster_name}. Rebooting nodes"
        )
        gracefully_reboot_ocp_nodes(
            drcluster_name=self.primary_cluster_name, disable_eviction=True
        )
