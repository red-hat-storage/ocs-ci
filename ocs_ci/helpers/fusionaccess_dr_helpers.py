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

logger = logging.getLogger(__name__)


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
        if vgr["metadata"]["name"].startswith(constants.GLOBAL_VGR_PREFIX)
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
        str: Replication state as set in the spec, e.g. ``secondary``, or an
            empty string if the VGR has no ``spec.replicationState``

    """
    state = (get_vgr(vgr_name, namespace).get("spec") or {}).get(
        "replicationState"
    ) or ""
    logger.info(f"VGR {vgr_name} replication state: {state}")
    return state


def _normalize_vgr_state(state):
    """
    Map a VGR state to its canonical spelling, ignoring the case.

    Args:
        state (str): State to normalize, e.g. ``primary`` or ``Secondary``

    Returns:
        str: ``Primary`` or ``Secondary``

    Raises:
        AssertionError: If the state is not a valid VGR state

    """
    for valid_state in constants.VGR_VALID_STATES:
        if str(state).lower() == valid_state.lower():
            return valid_state
    raise AssertionError(f"State {state!r} not in {constants.VGR_VALID_STATES}")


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
    state = _normalize_vgr_state(state)
    vgr = get_vgr(vgr_name, namespace)
    spec_state = (vgr.get("spec") or {}).get("replicationState") or ""
    status_state = (vgr.get("status") or {}).get("state") or ""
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
    vgr_name,
    dr_state,
    dr_primary=constants.VGR_DR_PRIMARY_RELOCATED,
    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
):
    """
    Verify the IBM Storage Scale DR labels of a VGR.

    Args:
        vgr_name (str): Name of the VGR
        dr_state (str): Expected value of the ``scale.spectrum.ibm.com/dr-state``
            label, one of Unmounting, Unmounted, recovering, Active, passive
        dr_primary (str): Expected value of the
            ``scale.spectrum.ibm.com/dr-primary`` label. Defaults to
            ``relocated``. Pass None to skip checking this label, for DR
            lifecycle phases where it holds a different value.
        namespace (str): Namespace of the VGR

    Raises:
        AssertionError: If dr_state is invalid, or a label is missing or does
            not match

    """
    assert (
        dr_state in constants.VGR_VALID_DR_STATES
    ), f"dr-state {dr_state!r} not in {constants.VGR_VALID_DR_STATES}"
    labels = (get_vgr(vgr_name, namespace).get("metadata") or {}).get("labels") or {}
    logger.info(f"VGR {vgr_name} labels: {labels}")
    actual_dr_state = labels.get(constants.VGR_DR_STATE_LABEL)
    assert actual_dr_state == dr_state, (
        f"VGR {vgr_name} label {constants.VGR_DR_STATE_LABEL} is "
        f"{actual_dr_state!r}, expected {dr_state!r}"
    )
    if dr_primary is not None:
        actual_dr_primary = labels.get(constants.VGR_DR_PRIMARY_LABEL)
        assert actual_dr_primary == dr_primary, (
            f"VGR {vgr_name} label {constants.VGR_DR_PRIMARY_LABEL} is "
            f"{actual_dr_primary!r}, expected {dr_primary!r}"
        )


def update_vgr_status_state(
    vgr_name,
    state=constants.VGR_STATE_SECONDARY,
    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
):
    """
    Update ``status.state`` of a VGR through the status subresource, using::

        oc patch VolumeGroupReplication <name> -n <namespace> \\
            --subresource status --type merge -p '{"status": {"state": "Secondary"}}'

    The command is run through :class:`OCP`, so it goes to the cluster of the
    current context in a multicluster run.

    Args:
        vgr_name (str): Name of the VGR
        state (str): State to set, Primary or Secondary, in any case
            (default Secondary)
        namespace (str): Namespace of the VGR

    """
    state = _normalize_vgr_state(state)
    patch = json.dumps({"status": {"state": state}})
    logger.info(f"Setting status.state of VGR {vgr_name} to {state}")
    OCP(kind=constants.VOLUME_GROUP_REPLICATION, namespace=namespace).exec_oc_cmd(
        f"patch {constants.VOLUME_GROUP_REPLICATION} {vgr_name} "
        f"--subresource status --type merge -p '{patch}'",
        out_yaml_format=False,
    )
