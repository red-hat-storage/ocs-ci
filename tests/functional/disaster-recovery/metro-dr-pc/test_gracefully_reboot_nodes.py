import logging

from ocs_ci.framework.pytest_customization.marks import mdr, tier2, turquoise_squad
from ocs_ci.helpers.dr_helpers import (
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
    Test reboot node
    """

    def test_node_reboot(
        self,
        nodes_multicluster,
        node_restart_teardown,
    ):
        """
        Test reboot node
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
