"""
Helper functions for Fusion Access Metro-DR (MDR) test cases.

Contains helpers to inspect and update the VolumeGroupReplication (VGR)
resources created by Ramen for IBM Storage Scale filesystems.
"""

import json
import logging

from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import ResourceNotFoundError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility.utils import exec_cmd

logger = logging.getLogger(__name__)

# Prefix of the VolumeGroupReplication (VGR) resources created by Ramen for
# every IBM Storage Scale consistency group
GLOBAL_VGR_PREFIX = "global-"

# Replication states of a VGR (``spec.replicationState`` / ``status.state``)
VGR_STATE_PRIMARY = "Primary"
VGR_STATE_SECONDARY = "Secondary"
VGR_VALID_STATES = (VGR_STATE_PRIMARY, VGR_STATE_SECONDARY)

# VGR labels set by the IBM Storage Scale DR integration
VGR_DR_STATE_LABEL = "scale.spectrum.ibm.com/dr-state"
VGR_DR_PRIMARY_LABEL = "scale.spectrum.ibm.com/dr-primary"
VGR_DR_PRIMARY_RELOCATED = "relocated"
VGR_VALID_DR_STATES = (
    "Unmounting",
    "Unmounted",
    "recovering",
    "Active",
    "passive",
)


def get_global_vgrs(namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get all global VolumeGroupReplication (VGR) resources of a namespace.

    Args:
        namespace (str): Namespace to look for the VGRs in

    Returns:
        list: VGR resources (dicts) whose name starts with ``global-``

    """
    vgr_ocp = OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace)
    vgrs = [
        vgr
        for vgr in vgr_ocp.get().get("items", [])
        if vgr["metadata"]["name"].startswith(GLOBAL_VGR_PREFIX)
    ]
    logger.info(
        f"Found {len(vgrs)} global VGR(s) in namespace {namespace}: "
        f"{[vgr['metadata']['name'] for vgr in vgrs]}"
    )
    return vgrs


def get_vgr_name_by_fs_name(fs_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get the name of the global VGR backing a filesystem.

    The filesystem is matched against ``spec.volumeGroupReplicationClassName``
    of the global VGRs (for example ``lg1``).

    Args:
        fs_name (str): Name of the FileSystem, e.g. ``lg1``
        namespace (str): Namespace to look for the VGR in

    Returns:
        str: Name of the VGR, e.g. ``global-aaa8300a-6a9715fb``

    Raises:
        ResourceNotFoundError: If no global VGR exists for the filesystem

    """
    for vgr in get_global_vgrs(namespace):
        if vgr["spec"].get("volumeGroupReplicationClassName") == fs_name:
            vgr_name = vgr["metadata"]["name"]
            logger.info(f"VGR {vgr_name} belongs to filesystem {fs_name}")
            return vgr_name
    raise ResourceNotFoundError(
        f"No global VGR found for filesystem {fs_name} in namespace {namespace}"
    )


def get_vgr(vgr_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE):
    """
    Get a VolumeGroupReplication resource.

    Args:
        vgr_name (str): Name of the VGR
        namespace (str): Namespace of the VGR

    Returns:
        dict: The VGR resource

    """
    return OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace).get(
        resource_name=vgr_name
    )


def get_vgr_replication_state(
    vgr_name, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE
):
    """
    Get the current replication state (``spec.replicationState``) of a VGR.

    Args:
        vgr_name (str): Name of the VGR
        namespace (str): Namespace of the VGR

    Returns:
        str: Replication state as set in the spec, e.g. ``secondary``

    """
    state = get_vgr(vgr_name, namespace)["spec"]["replicationState"]
    logger.info(f"VGR {vgr_name} replication state: {state}")
    return state


def verify_vgr_replication_state(
    vgr_name, state, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE
):
    """
    Verify that ``spec.replicationState`` and ``status.state`` of a VGR both
    match the state passed by the test (comparison is case insensitive).

    Args:
        vgr_name (str): Name of the VGR
        state (str): Expected state, Primary or Secondary
        namespace (str): Namespace of the VGR

    Raises:
        AssertionError: If the passed state is invalid or does not match

    """
    assert state in VGR_VALID_STATES, f"State {state!r} not in {VGR_VALID_STATES}"
    vgr = get_vgr(vgr_name, namespace)
    spec_state = vgr["spec"].get("replicationState", "")
    status_state = vgr.get("status", {}).get("state", "")
    logger.info(
        f"VGR {vgr_name}: spec.replicationState={spec_state}, "
        f"status.state={status_state}, expected={state}"
    )
    assert (
        spec_state.lower() == state.lower()
    ), f"VGR {vgr_name} spec.replicationState is {spec_state!r}, expected {state!r}"
    assert (
        status_state.lower() == state.lower()
    ), f"VGR {vgr_name} status.state is {status_state!r}, expected {state!r}"


def verify_vgr_labels(
    vgr_name, dr_state, namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE
):
    """
    Verify the IBM Storage Scale DR labels of a VGR.

    Args:
        vgr_name (str): Name of the VGR
        dr_state (str): Expected value of the ``scale.spectrum.ibm.com/dr-state``
            label, one of Unmounting, Unmounted, recovering, Active, passive
        namespace (str): Namespace of the VGR

    Raises:
        AssertionError: If dr_state is invalid or a label is missing or does
            not match. ``scale.spectrum.ibm.com/dr-primary`` must be relocated.

    """
    assert (
        dr_state in VGR_VALID_DR_STATES
    ), f"dr-state {dr_state!r} not in {VGR_VALID_DR_STATES}"
    labels = get_vgr(vgr_name, namespace)["metadata"].get("labels", {})
    logger.info(f"VGR {vgr_name} labels: {labels}")
    assert labels.get(VGR_DR_STATE_LABEL) == dr_state, (
        f"VGR {vgr_name} label {VGR_DR_STATE_LABEL} is "
        f"{labels.get(VGR_DR_STATE_LABEL)!r}, expected {dr_state!r}"
    )
    assert labels.get(VGR_DR_PRIMARY_LABEL) == VGR_DR_PRIMARY_RELOCATED, (
        f"VGR {vgr_name} label {VGR_DR_PRIMARY_LABEL} is "
        f"{labels.get(VGR_DR_PRIMARY_LABEL)!r}, expected {VGR_DR_PRIMARY_RELOCATED!r}"
    )


def update_vgr_status_state(
    vgr_name,
    state=VGR_STATE_SECONDARY,
    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
):
    """
    Update ``status.state`` of a VGR through the status subresource, using::

        oc patch VolumeGroupReplication <name> -n <namespace> \\
            --subresource status --type merge -p '{"status": {"state": "Secondary"}}'

    Args:
        vgr_name (str): Name of the VGR
        state (str): State to set, Primary or Secondary (default Secondary)
        namespace (str): Namespace of the VGR

    """
    assert state in VGR_VALID_STATES, f"State {state!r} not in {VGR_VALID_STATES}"
    patch = json.dumps({"status": {"state": state}})
    cmd = (
        f"oc patch {constants.VOLUME_GROUP_REPLICATION} {vgr_name} "
        f"-n {namespace} --subresource status --type merge -p '{patch}'"
    )
    logger.info(f"Setting status.state of VGR {vgr_name} to {state}")
    exec_cmd(cmd)
