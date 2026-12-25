"""
Helpers for Fusion Access SAN (iSCSI) operations shared by UI tests.
"""

import logging
import re
from time import sleep

from ocs_ci.framework import config
from ocs_ci.ocs import ocp

logger = logging.getLogger(__name__)


def discover_and_login_san_iscsi_on_workers(wait_for_luns_seconds=120):
    """
    Run iSCSI discovery and login on all worker nodes, then wait for LUNs.

    Uses ``ENV_DATA.san_iscsi_ip`` and ``ENV_DATA.san_iscsi_iqn``. Needed after
    node reboots (e.g. post FDF/OCP upgrade) when initiator sessions may drop.

    Args:
        wait_for_luns_seconds (int): Seconds to wait after login so LUNs can
            appear to the UI / Scale stack. Defaults to 120.

    Raises:
        ValueError: If san_iscsi_ip / san_iscsi_iqn are missing or invalid
    """
    san_details = config.AUTH.get("san_details", {})
    iscsi_ip = san_details.get("san_iscsi_ip")
    iscsi_iqn = san_details.get("san_iscsi_iqn")

    if not re.fullmatch(r"[\d]{1,3}(\.[\d]{1,3}){3}", iscsi_ip or ""):
        raise ValueError(f"san_iscsi_ip '{iscsi_ip}' is not a valid IPv4 address")
    if not re.fullmatch(r"iqn\.\d{4}-\d{2}\.[a-zA-Z0-9.\-:]+", iscsi_iqn or ""):
        raise ValueError(f"san_iscsi_iqn '{iscsi_iqn}' is not a valid IQN")

    logger.info("Starting LUN discovery on all worker nodes")
    ocp_obj = ocp.OCP()
    ocp_obj.exec_oc_cmd(
        f"get nodes -l node-role.kubernetes.io/worker --no-headers -o name "
        f"| xargs -I {{}} -- oc debug {{}} -- bash -c "
        f'\'chroot /host iscsiadm -m discovery -t st -p "{iscsi_ip}"; '
        f'chroot /host iscsiadm --mode node --target "{iscsi_iqn}" '
        f'--portal "{iscsi_ip}" -l || [ $? -eq 15 ]\' 2> /dev/null',
        shell=True,
        out_yaml_format=False,
        secrets=[iscsi_ip, iscsi_iqn],
    )
    logger.info("LUN discovery completed on all worker nodes")
    logger.info(
        f"Waiting {wait_for_luns_seconds} seconds for LUNs to become visible..."
    )
    sleep(wait_for_luns_seconds)
