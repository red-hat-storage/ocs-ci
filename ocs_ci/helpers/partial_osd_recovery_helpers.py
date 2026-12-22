"""
Helpers for partial OSD preparation recovery testing (RHSTOR-9486).

Provides functions to deploy and control the OSD prepare interrupter pod, record
the OSD to PVC/PV bindings, verify the OSD prepare retry logs and validate the OSD
recovery.
"""

import logging
import re

from ocs_ci.framework import config
from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants
from ocs_ci.ocs.cluster import CephCluster, verify_osd_under_node_in_osd_tree
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources import pod, storage_cluster
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.resources.pvc import get_osd_node_pvc_pv_map
from ocs_ci.utility import templating
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)


def deploy_osd_prepare_interrupter(node_name, namespace=None):
    """
    Deploy the OSD prepare interrupter pod on the target worker node with
    hostPID and /dev mount to intercept the ceph-osd prepare process, and wait
    for it to be armed.

    Args:
        node_name (str): Target worker node hostname
        namespace (str): Target cluster namespace

    Returns:
        Pod: The deployed interrupter Pod resource object
    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    ceph_cluster_ocp = OCP(kind=constants.CEPH_CLUSTER, namespace=namespace)
    ceph_cluster_data = ceph_cluster_ocp.get()["items"][0]
    with open(constants.OSD_PREPARE_INTERRUPTER_SCRIPT) as script_file:
        script = script_file.read()
    pod_name = helpers.create_unique_resource_name("osd-interrupter", "pod")
    pod_data = templating.generate_yaml_from_jinja2_template_with_data(
        constants.OSD_PREPARE_INTERRUPTER_POD_YAML,
        pod_name=pod_name,
        namespace=namespace,
        node_name=node_name,
        image=ceph_cluster_data["spec"]["cephVersion"]["image"],
    )
    pod_data["spec"]["containers"][0]["command"] = ["sh", "-c", script]

    log.info(f"Deploying OSD prepare interrupter pod {pod_name} on node {node_name}")
    resource = OCS(**pod_data)
    try:
        resource.create()
        resource.ocp.wait(pod_name, condition="Ready", timeout=120)
        interrupter_pod = pod.get_pod_obj(pod_name, namespace)
        wait_for_interrupter_state(pod_name, "armed", namespace=namespace)
    except Exception:
        # The pod may not exist if its creation failed
        resource.ocp.exec_oc_cmd(
            f"delete pod {pod_name} --ignore-not-found", out_yaml_format=False
        )
        raise
    return interrupter_pod


def wait_for_interrupter_state(
    interrupter_pod_name, expected_state, timeout=300, namespace=None
):
    """
    Wait for the interrupter pod to report the expected state in its logs.

    Args:
        interrupter_pod_name (str): Name of the interrupter pod
        expected_state (str): Expected state string (e.g. 'armed', 'verified', 'resumed')
        timeout (int): Timeout in seconds
        namespace (str): Cluster namespace

    Raises:
        RuntimeError: If the interrupter reports an error
        TimeoutExpiredError: If the expected state is not reported within the timeout
    """
    namespace = namespace or config.ENV_DATA["cluster_namespace"]
    for logs in TimeoutSampler(
        timeout, 2, pod.get_pod_logs, interrupter_pod_name, namespace=namespace
    ):
        states = [
            line.split()[1] for line in logs.splitlines() if line.startswith("WATCH ")
        ]
        if states and states[-1] == "error":
            raise RuntimeError(f"Interrupter failed. Pod logs:\n{logs}")
        if states and states[-1] == expected_state:
            log.info(f"Interrupter pod {interrupter_pod_name} is {expected_state}")
            return


def resume_paused_osd_prepare(interrupter_pod):
    """
    Signal the interrupter pod to let the paused OSD prepare process continue,
    by creating the /tmp/resume file in the interrupter pod.

    Args:
        interrupter_pod (Pod): The interrupter Pod object
    """
    if interrupter_pod.get()["status"]["phase"] == constants.STATUS_RUNNING:
        log.info(f"Signaling interrupter pod {interrupter_pod.name} to resume")
        interrupter_pod.exec_cmd_on_pod("touch /tmp/resume")


def is_single_flexible_replica1_device_set(sc_spec):
    """
    Check that the StorageCluster has flexible scaling enabled and exactly one
    storage device set with replica 1.

    Args:
        sc_spec (dict): The StorageCluster spec

    Returns:
        bool: True if the StorageCluster has one flexible device set with replica 1,
            False otherwise
    """
    device_sets = sc_spec["storageDeviceSets"]
    return (
        bool(sc_spec.get("flexibleScaling"))
        and len(device_sets) == 1
        and device_sets[0]["replica"] == 1
    )


def get_osd_dump_map():
    """
    Get a dictionary mapping OSD ID to OSD UUID for all the OSDs in the ceph osd dump.

    Returns:
        dict[int, str]: Dict mapping OSD ID (int) to OSD UUID (str)
    """
    ceph_tools_pod = pod.get_ceph_tools_pod()
    osd_dump = ceph_tools_pod.exec_ceph_cmd("ceph osd dump")
    return {osd["osd"]: osd["uuid"] for osd in osd_dump["osds"]}


def verify_osd_prepare_retry_logs(logs, encrypted=False):
    """
    Verify that Rook's prepare logs demonstrate the automatic recovery path:
    detecting the ceph signature with unreadable bluestore label, wiping the device,
    and successfully re-running raw prepare.

    Args:
        logs (str): Complete logs from the OSD prepare pod
        encrypted (bool): Whether the OSD device is encrypted
    """
    unreadable_label_match = re.search(
        r'device "([^"]+)" has a ceph signature but no readable bluestore label', logs
    )
    assert (
        unreadable_label_match
    ), "No unreadable label decision found in target prepare logs"
    unreadable_label_device = unreadable_label_match[1]

    wipe_matches = list(
        re.finditer(
            r'wiping \S+ device "([^"]+)" so that the OSD can be prepared again', logs
        )
    )
    assert (
        len(wipe_matches) == 1 and wipe_matches[0][1] == unreadable_label_device
    ), f"Expected exactly 1 wipe decision for device {unreadable_label_device}, found: {wipe_matches}"
    wipe_match = wipe_matches[0]

    logs_before_unreadable_label = logs[: unreadable_label_match.start()]
    logs_between_unreadable_label_and_wipe = logs[
        unreadable_label_match.end() : wipe_match.start()
    ]
    logs_after_wipe = logs[wipe_match.end() :]

    assert (
        unreadable_label_match.end() < wipe_match.start()
    ), "Wipe log appeared before unreadable label decision"
    assert (
        "raw prepare" in logs_after_wipe
    ), "No raw prepare found after wipe in prepare logs"
    if encrypted:
        assert re.search(
            r"cryptsetup .*open", logs_before_unreadable_label, re.I
        ), "No cryptsetup open command found before decision in encrypted prepare logs"
        assert re.search(
            r"cryptsetup .*close|dmsetup remove",
            logs_between_unreadable_label_and_wipe,
            re.I,
        ), "No cryptsetup close/dmsetup remove command found between decision and wipe"
    log.info("Verified automatic wipe and prepare retry path in prepare pod logs")


def _is_cluster_ready(expected_osd_count, ceph_cluster):
    """
    Check that the ceph osd dump has the expected number of OSDs, Ceph is HEALTH_OK,
    all the PGs are active+clean and the StorageCluster is Ready.

    Args:
        expected_osd_count (int): The expected number of OSDs in the ceph osd dump
        ceph_cluster (CephCluster): The CephCluster object

    Returns:
        bool: True if the cluster is ready, False otherwise
    """
    return (
        len(get_osd_dump_map()) == expected_osd_count
        and ceph_cluster.is_health_ok()
        and bool(ceph_cluster.get_rebalance_status())
        and storage_cluster.get_storage_cluster_state(
            config.ENV_DATA["storage_cluster_name"]
        )
        == constants.STATUS_READY
    )


def verify_osd_recovery(
    original_osds, target_node, claim_uid, spare_pv_uid, encrypted=False, timeout=900
):
    """
    Wait for the Ceph cluster to recover with the newly prepared OSD, and verify:
    1. The OSD count increased by 1 and the original OSD UUIDs are unchanged.
    2. Ceph is HEALTH_OK, all PGs are active+clean and the StorageCluster is Ready.
    3. The new OSD is located on the target node in the ceph osd tree.
    4. All the OSD pods are Running.
    5. The new OSD is bound to the target node, the claim and the spare PV.
    6. The OSD encryption verification passes if encrypted.

    Args:
        original_osds (dict[int, str]): Dict of baseline OSD ID to UUID
        target_node (str): Expected node name for the new OSD
        claim_uid (str): Expected UID of the OSD PVC
        spare_pv_uid (str): Expected UID of the spare PV
        encrypted (bool): Whether the OSD is encrypted
        timeout (int): Timeout in seconds to wait for recovery

    Returns:
        dict[int, str]: Dict of recovered OSD IDs to UUIDs
    """
    log.info(f"Waiting up to {timeout}s for OSD recovery and cluster health")
    sample = TimeoutSampler(
        timeout, 10, _is_cluster_ready, len(original_osds) + 1, CephCluster()
    )
    assert sample.wait_for_func_status(
        result=True
    ), f"The cluster was not ready within {timeout}s"

    recovered_osds = get_osd_dump_map()
    assert (
        original_osds.items() <= recovered_osds.items()
    ), f"Original OSDs {original_osds} not a subset of recovered OSDs {recovered_osds}"
    (new_osd_id,) = recovered_osds.keys() - original_osds.keys()
    log.info(f"Recovered OSD {new_osd_id} (UUID: {recovered_osds[new_osd_id]})")

    verify_osd_under_node_in_osd_tree(new_osd_id, target_node)

    pod_obj = OCP(kind=constants.POD, namespace=config.ENV_DATA["cluster_namespace"])
    pod_obj.wait_for_resource(
        condition=constants.STATUS_RUNNING,
        selector=constants.OSD_APP_LABEL,
        resource_count=len(recovered_osds),
        timeout=180,
        sleep=10,
    )
    osd_node_pvc_pv_map = get_osd_node_pvc_pv_map()
    new_osd_binding = osd_node_pvc_pv_map[new_osd_id]
    assert new_osd_binding == (target_node, claim_uid, spare_pv_uid), (
        f"New OSD {new_osd_id} is bound to (node, PVC UID, PV UID) {new_osd_binding}, "
        f"expected {(target_node, claim_uid, spare_pv_uid)}"
    )

    if encrypted:
        log.info("Verifying OSD encryption after recovery")
        storage_cluster.osd_encryption_verification()

    return recovered_osds
