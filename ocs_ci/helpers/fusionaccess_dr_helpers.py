"""
Helper functions for Fusion Access Metro-DR (MDR) test cases.

Contains helpers to inspect and update the VolumeGroupReplication (VGR)
resources created by Ramen for IBM Storage Scale filesystems, and to bring a
freshly deployed Fusion Access pair to the state a Metro-DR test needs:
filesystem and disks healthy, the replication of the filesystem handed over to
the SAN, and the recovery data copied from the primary site to the peer.
"""

import glob
import json
import logging
import os
import shlex
import shutil
import stat
import tarfile
import tempfile

from ocs_ci.framework import config
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed, ResourceNotFoundError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.utils import get_non_acm_cluster_config
from ocs_ci.utility.utils import TimeoutSampler, download_with_retries, exec_cmd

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


def _unmet_conditions(resource, expected_conditions):
    """
    Get the conditions of a resource that are not True yet.

    Args:
        resource (dict): Resource to inspect
        expected_conditions (list): Condition types expected to be True

    Returns:
        list: Condition types that are missing or not True, each as a
            ``<type>=<status>`` string so the caller can log what is wrong

    """
    conditions = {
        condition.get("type"): condition.get("status")
        for condition in (resource.get("status") or {}).get("conditions") or []
    }
    return [
        f"{condition_type}={conditions.get(condition_type, 'missing')}"
        for condition_type in expected_conditions
        if conditions.get(condition_type) != "True"
    ]


def get_filesystem_names(namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the names of the IBM Storage Scale filesystems of the cluster of the
    current context.

    Args:
        namespace (str): Namespace of the filesystems

    Returns:
        list: Names of the filesystems

    """
    # dont_raise, the recovery cluster of a fresh setup has the Scale CRDs but
    # no filesystem at all
    filesystems = (
        OCP(kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace).get(
            dont_raise=True
        )
        or {}
    )
    return [
        filesystem["metadata"]["name"] for filesystem in filesystems.get("items", [])
    ]


def is_filesystem_mounted(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Check whether a filesystem reports its Mounted condition True.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the filesystem is mounted

    """
    return not _unmet_conditions(
        get_filesystem(fs_name, namespace), (constants.SCALE_FS_CONDITION_MOUNTED,)
    )


def get_managed_cluster_indexes():
    """
    Get the multicluster indexes of the two managed clusters of a Metro-DR run.

    Returns:
        list: The two indexes

    """
    indexes = [
        cluster.MULTICLUSTER["multicluster_index"]
        for cluster in get_non_acm_cluster_config()
    ]
    assert len(indexes) == 2, (
        f"A Fusion Access Metro-DR setup has two managed clusters, this run has "
        f"{len(indexes)}: {indexes}"
    )
    return indexes


def get_peer_cluster_index(index):
    """
    Get the index of the managed cluster that is the peer of the given one.

    Args:
        index (int): Multicluster index of a managed cluster

    Returns:
        int: Multicluster index of its peer

    """
    indexes = get_managed_cluster_indexes()
    assert index in indexes, f"{index} is not one of the managed clusters {indexes}"
    return next(peer for peer in indexes if peer != index)


def get_filesystem_cluster_map(
    fs_names=None, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Map each managed cluster to the filesystems it is the primary of.

    The LUN group wizard is run per cluster, so a pair can perfectly well end
    up with some filesystems created on one site and some on the other, and
    each of them has to have its recovery data copied the other way. The map
    keeps the two directions apart.

    A filesystem whose CR exists on one site only is primary there, which is
    the state of a freshly created one. Once its recovery data has been
    applied the peer has a CR too, and the primary is then the site where the
    filesystem is mounted: ``applyFsRecoveryData.sh`` uses ``kubectl apply``,
    which does not write the status subresource, so the copy on the recovery
    site never reports Mounted.

    Args:
        fs_names (list): Names of the filesystems to map. Defaults to every
            filesystem found on either managed cluster.
        namespace (str): Namespace of the filesystems

    Returns:
        dict: Multicluster index of a managed cluster mapped to the names of
            the filesystems it is the primary of. Only holds the clusters that
            are the primary of at least one filesystem.

    Raises:
        ResourceNotFoundError: If a requested filesystem is on neither managed
            cluster, if no filesystem was found at all, or if the primary site
            of one of them cannot be told apart

    """
    indexes = get_managed_cluster_indexes()
    present_on = {}
    mounted_on = {}
    for index in indexes:
        with config.RunWithConfigContext(index):
            found = get_filesystem_names(namespace)
            for name in found:
                present_on.setdefault(name, []).append(index)
                if is_filesystem_mounted(name, namespace):
                    mounted_on.setdefault(name, []).append(index)
            # inside the context, so the line is tagged with the cluster it is
            # about rather than with whichever one happens to be current
            logger.info(
                f"Cluster {config.get_cluster_name_by_index(index)} has the "
                f"filesystem(s) {found}"
            )

    if fs_names:
        missing = [name for name in fs_names if name not in present_on]
        if missing:
            raise ResourceNotFoundError(
                f"Filesystem(s) {missing} are on neither managed cluster, which "
                f"hold {sorted(present_on)}"
            )
    else:
        fs_names = sorted(present_on)
    if not fs_names:
        raise ResourceNotFoundError(
            f"Neither managed cluster out of {indexes} holds the filesystem(s) "
            f"of a Fusion Access Metro-DR setup"
        )

    cluster_map = {}
    ambiguous = {}
    for name in fs_names:
        present = present_on[name]
        if len(present) == 1:
            primary_index = present[0]
        elif len(mounted_on.get(name, [])) == 1:
            # already set up once, both sites have the CR but only one mounts it
            primary_index = mounted_on[name][0]
        else:
            ambiguous[name] = [
                config.get_cluster_name_by_index(index)
                for index in mounted_on.get(name, [])
            ]
            continue
        cluster_map.setdefault(primary_index, []).append(name)

    if ambiguous:
        raise ResourceNotFoundError(
            f"Filesystem(s) {ambiguous} have a CR on both managed clusters and "
            f"are mounted on the listed ones, so their primary site is ambiguous"
        )
    logger.info(
        "Fusion Access primary sites: "
        + ", ".join(
            f"{config.get_cluster_name_by_index(index)} holds {names}"
            for index, names in cluster_map.items()
        )
    )
    return cluster_map


def get_filesystem(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get an IBM Storage Scale Filesystem resource.

    Args:
        fs_name (str): Name of the filesystem, e.g. ``lungroup1``
        namespace (str): Namespace of the filesystem

    Returns:
        dict: The Filesystem resource

    """
    return OCP(
        kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace
    ).get(resource_name=fs_name)


def verify_filesystem_healthy(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=600,
    sleep=30,
):
    """
    Wait until every condition of
    :const:`~ocs_ci.ocs.constants.SCALE_FS_HEALTHY_CONDITIONS` of a filesystem
    is True, meaning the filesystem is created, healthy, mounted and has its
    StorageClasses in place.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem
        timeout (int): Time in seconds to wait for the filesystem
        sleep (int): Time in seconds between two checks

    Raises:
        TimeoutExpiredError: If the filesystem is not healthy within the timeout

    """
    logger.info(f"Waiting for filesystem {fs_name} to report healthy")
    for unmet in TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=lambda: _unmet_conditions(
            get_filesystem(fs_name, namespace), constants.SCALE_FS_HEALTHY_CONDITIONS
        ),
    ):
        if not unmet:
            logger.info(
                f"Filesystem {fs_name} is healthy, all of "
                f"{list(constants.SCALE_FS_HEALTHY_CONDITIONS)} are True"
            )
            return
        logger.info(f"Filesystem {fs_name} is not healthy yet, waiting for {unmet}")


def get_localdisks_for_filesystem(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Get the LocalDisks backing a filesystem, selected by the
    ``scale.spectrum.ibm.com/filesystem`` label the Scale operator sets on
    every disk that is part of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the LocalDisks

    Returns:
        list: LocalDisk resources (dicts)

    Raises:
        ResourceNotFoundError: If the filesystem has no LocalDisk

    """
    localdisks = (
        OCP(kind=constants.IBM_STORAGE_SCALE_LOCALDISK_KIND, namespace=namespace)
        .get(selector=f"{constants.SCALE_LOCALDISK_FS_LABEL}={fs_name}")
        .get("items", [])
    )
    if not localdisks:
        raise ResourceNotFoundError(
            f"No LocalDisk labelled {constants.SCALE_LOCALDISK_FS_LABEL}={fs_name} "
            f"found in namespace {namespace}"
        )
    logger.info(
        f"Filesystem {fs_name} is backed by LocalDisk(s): "
        f"{[disk['metadata']['name'] for disk in localdisks]}"
    )
    return localdisks


def verify_localdisks_healthy(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=600,
    sleep=30,
):
    """
    Wait until every LocalDisk backing a filesystem has all the conditions of
    :const:`~ocs_ci.ocs.constants.SCALE_LOCALDISK_HEALTHY_CONDITIONS` True.

    A disk that lost its SAN paths keeps its Filesystem healthy for a while, so
    the disks are checked separately from the filesystem.

    Args:
        fs_name (str): Name of the filesystem the disks belong to
        namespace (str): Namespace of the LocalDisks
        timeout (int): Time in seconds to wait for the disks
        sleep (int): Time in seconds between two checks

    Raises:
        ResourceNotFoundError: If the filesystem has no LocalDisk
        TimeoutExpiredError: If a disk is not healthy within the timeout

    """

    def _unhealthy_disks():
        unhealthy = {}
        for disk in get_localdisks_for_filesystem(fs_name, namespace):
            unmet = _unmet_conditions(
                disk, constants.SCALE_LOCALDISK_HEALTHY_CONDITIONS
            )
            if unmet:
                unhealthy[disk["metadata"]["name"]] = unmet
        return unhealthy

    logger.info(f"Waiting for the LocalDisks of filesystem {fs_name} to report healthy")
    for unhealthy in TimeoutSampler(
        timeout=timeout, sleep=sleep, func=_unhealthy_disks
    ):
        if not unhealthy:
            logger.info(f"All LocalDisks of filesystem {fs_name} are healthy")
            return
        logger.info(f"LocalDisks of filesystem {fs_name} not healthy yet: {unhealthy}")


def get_filesystem_replication(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Get ``spec.local.replication`` of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The replication, e.g. ``1-way``, or an empty string if the
            filesystem is not a local one and has no ``spec.local``

    """
    filesystem = get_filesystem(fs_name, namespace)
    replication = ((filesystem.get("spec") or {}).get("local") or {}).get(
        "replication"
    ) or ""
    logger.info(f"Filesystem {fs_name} replication: {replication}")
    return replication


def set_filesystem_replication_external(
    fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Hand the replication of a filesystem over to the SAN, the equivalent of::

        oc patch filesystem <fs_name> -n ibm-spectrum-scale --type=merge \\
            -p '{"spec":{"local":{"replication":"external"}}}'

    The Fusion Access LUN group wizard creates a filesystem as ``1-way``, where
    Scale itself keeps the replicas. In a Metro-DR setup the SAN mirrors the
    LUNs instead, so the filesystem has to be moved to ``external``. That is
    also what makes the Scale operator label the StorageClasses and create the
    VolumeGroupReplicationClass the recovery data scripts collect.

    External is the only replication a Fusion Access Metro-DR setup supports,
    so there is nothing else to set it to. The patch is a no-op if the
    filesystem is already external, which lets the caller run this on an
    already configured cluster.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the filesystem was patched, False if it was already
            external

    Raises:
        AssertionError: If the patch was rejected

    """
    replication = constants.SCALE_FS_REPLICATION_EXTERNAL
    current = get_filesystem_replication(fs_name, namespace)
    if current == replication:
        logger.info(f"Filesystem {fs_name} is already {replication}, nothing to patch")
        return False

    logger.info(
        f"Patching the replication of filesystem {fs_name} from "
        f"{current or 'unset'} to {replication}"
    )
    params = json.dumps({"spec": {"local": {"replication": replication}}})
    assert OCP(
        kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND, namespace=namespace
    ).patch(
        resource_name=fs_name, params=params, format_type="merge"
    ), f"Failed to patch the replication of filesystem {fs_name} to {replication}"
    return True


def wait_for_filesystem_dr_labels(
    fs_name,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
    timeout=900,
    sleep=30,
):
    """
    Wait for the Scale operator to stamp the DR labels on a filesystem.

    The labels only appear once the filesystem has been moved to external
    replication, and the recovery data scripts refuse to collect a filesystem
    that is missing any of them.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem
        timeout (int): Time in seconds to wait for the labels
        sleep (int): Time in seconds between two checks

    Returns:
        dict: The labels of the filesystem

    Raises:
        TimeoutExpiredError: If a label is still missing after the timeout

    """
    expected_labels = (
        constants.RAMEN_GROUP_REPLICATION_ID_LABEL,
        constants.RAMEN_STORAGE_ID_LABEL,
        constants.VGR_DR_PRIMARY_LABEL,
    )
    logger.info(f"Waiting for the DR labels {list(expected_labels)} on {fs_name}")
    for labels in TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=lambda: (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
            "labels"
        )
        or {},
    ):
        missing = [label for label in expected_labels if not labels.get(label)]
        if not missing:
            logger.info(f"Filesystem {fs_name} has the DR labels: {labels}")
            return labels
        logger.info(f"Filesystem {fs_name} is still missing the labels {missing}")


def verify_recovery_script_dependencies():
    """
    Verify the binaries the IBM recovery data scripts call are on the PATH.

    The scripts shell out to ``kubectl`` rather than ``oc``, which an ocs-ci
    runner does not necessarily have, so this is checked up front instead of
    letting a script fail half way through.

    Raises:
        CommandFailed: If a binary is missing

    """
    missing = [
        binary for binary in ("kubectl", "jq", "tar") if not shutil.which(binary)
    ]
    if missing:
        raise CommandFailed(
            f"The IBM filesystem recovery data scripts need {missing} on the PATH. "
            f"Install them on the runner before running a Fusion Access DR setup."
        )


def download_fs_recovery_scripts(target_dir, ref=None):
    """
    Download the IBM filesystem recovery data scripts.

    The scripts are maintained outside of ocs-ci in
    https://github.com/IBM/storage-fusion/tree/master/fusion-access and are
    fetched at runtime from a pinned commit, so a change on the IBM side never
    silently changes what a CI run applies to a cluster.

    They are executed with access to the kubeconfigs of both managed clusters,
    so they are downloaded with the server certificate verified. That is not
    the default of the download helper, which makes it a named argument here
    rather than something left implicit.

    Args:
        target_dir (str): Directory to download the scripts into
        ref (str): Git ref to download the scripts from. Defaults to
            ``ENV_DATA['fa_mdr_recovery_scripts_ref']``, falling back to
            :const:`~ocs_ci.ocs.constants.FA_MDR_RECOVERY_SCRIPTS_REF`

    Returns:
        dict: Script file name mapped to the path it was downloaded to

    Raises:
        CommandFailed: If a script could not be downloaded

    """
    ref = ref or config.ENV_DATA.get(
        "fa_mdr_recovery_scripts_ref", constants.FA_MDR_RECOVERY_SCRIPTS_REF
    )
    target_dir = os.path.abspath(target_dir)
    scripts = {}
    for script in (
        constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT,
        constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT,
    ):
        url = constants.FA_MDR_RECOVERY_SCRIPTS_URL.format(ref=ref, script=script)
        path = os.path.join(target_dir, script)
        logger.info(f"Downloading {url} to {path}")
        if not download_with_retries(url, path, verify=True):
            raise CommandFailed(f"Failed to download the recovery script from {url}")
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
        scripts[script] = path
    return scripts


def _run_recovery_script(script_path, args, workdir, kubeconfig, ignore_error=False):
    """
    Run one of the IBM recovery data scripts against a specific cluster.

    ``exec_cmd`` overwrites KUBECONFIG in the environment of the command with
    the one of the current run, so the kubeconfig of the wanted cluster is
    passed as a shell assignment on the command line instead.

    Both scripts write every diagnostic to stdout and leave stderr empty, so
    the CommandFailed ``exec_cmd`` raises on its own carries no message at all.
    ``exec_cmd`` is therefore told to ignore the return code, and the error is
    raised here instead, with the output of the script in it.

    Args:
        script_path (str): Absolute path of the script to run
        args (list): Arguments to pass to the script
        workdir (str): Absolute path of the directory to run the script in,
            the collect script writes its tarball to the current directory
        kubeconfig (str): Path of the kubeconfig of the cluster to run against
        ignore_error (bool): True to return the result of a script that exited
            non zero instead of raising

    Returns:
        CompletedProcess: The result of the command

    Raises:
        CommandFailed: If the script exited non zero and ignore_error is False

    """
    command = " ".join(
        [
            f"KUBECONFIG={shlex.quote(kubeconfig)}",
            shlex.quote(script_path),
            *(shlex.quote(arg) for arg in args),
        ]
    )
    # the return code is handled here, so that the output of the script makes
    # it into the error rather than being dropped by exec_cmd
    completed_process = exec_cmd(
        command, shell=True, cwd=workdir, timeout=1800, ignore_error=True
    )
    script_name = os.path.basename(script_path)
    output = "\n".join(
        stream.decode(errors="replace").strip()
        for stream in (completed_process.stdout, completed_process.stderr)
        if stream
    )
    logger.info(f"{script_name} output:\n{output}")
    if completed_process.returncode and not ignore_error:
        raise CommandFailed(
            f"{script_name} exited {completed_process.returncode}:\n{output}"
        )
    return completed_process


def collect_fs_recovery_data(fs_names, workdir, kubeconfig):
    """
    Run ``collectFsRecoveryData.sh`` on the primary cluster.

    The script collects the Filesystem, LocalDisk, StorageClass,
    VolumeGroupReplicationClass and FilesystemRecoveryData resources of the
    given filesystems into a tarball that
    :func:`apply_fs_recovery_data` replays on the peer cluster.

    Has to be called in the config context of the primary cluster, the
    replication of the filesystems is read through it.

    Args:
        fs_names (list): Names of the filesystems to collect
        workdir (str): Directory holding the scripts, the tarball is written here
        kubeconfig (str): Path of the kubeconfig of the primary cluster

    Returns:
        str: Path of the collected tarball

    Raises:
        CommandFailed: If a filesystem is not on external replication yet, if
            the script produced no tarball, or a tarball that is missing one of
            the filesystems

    """
    workdir = os.path.abspath(workdir)

    # the script hard gates on the replication: a filesystem that is still on
    # one of the n-way modes is skipped with nothing but a line on stdout, and
    # the script exits 0 all the same. Catching it here says why
    replications = {
        fs_name: get_filesystem_replication(fs_name) for fs_name in fs_names
    }
    not_external = {
        fs_name: replication
        for fs_name, replication in replications.items()
        if replication != constants.SCALE_FS_REPLICATION_EXTERNAL
    }
    if not_external:
        raise CommandFailed(
            f"Filesystem(s) {not_external} are not on "
            f"{constants.SCALE_FS_REPLICATION_EXTERNAL} replication. "
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} skips those, set "
            f"spec.local.replication before collecting the recovery data."
        )

    script = os.path.join(workdir, constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT)
    logger.info(f"Collecting the recovery data of filesystem(s) {fs_names}")
    _run_recovery_script(script, ["--fs", ",".join(fs_names)], workdir, kubeconfig)

    tarballs = glob.glob(os.path.join(workdir, "fs-recovery-data-*.tar.gz"))
    if not tarballs:
        raise CommandFailed(
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} did not write a "
            f"recovery data tarball to {workdir}"
        )
    tarball = max(tarballs, key=os.path.getmtime)

    # the script skips a filesystem whose resources are not labelled yet and
    # still exits 0 as long as it collected at least one, so a tarball on its
    # own does not mean every filesystem made it in
    with tarfile.open(tarball) as archive:
        collected = {
            os.path.basename(member)[: -len(".json")]
            for member in archive.getnames()
            if member.endswith(".json")
        }
    missing = [fs_name for fs_name in fs_names if fs_name not in collected]
    if missing:
        raise CommandFailed(
            f"{constants.FA_MDR_COLLECT_RECOVERY_DATA_SCRIPT} skipped the "
            f"filesystem(s) {missing}, {tarball} holds only {sorted(collected)}. "
            f"They are most likely missing the Ramen DR labels."
        )
    logger.info(f"Collected the recovery data of {fs_names} into {tarball}")
    return tarball


def apply_fs_recovery_data(tarball, fs_names, workdir, kubeconfig):
    """
    Run ``applyFsRecoveryData.sh`` on the recovery cluster.

    The script replays the resources collected by
    :func:`collect_fs_recovery_data`, replacing the storage id of the primary
    cluster with a placeholder the Ramen relocation controller fills in with
    the id of the recovery cluster.

    Args:
        tarball (str): Path of the tarball returned by the collect step
        fs_names (list): Names of the filesystems to apply
        workdir (str): Directory holding the scripts
        kubeconfig (str): Path of the kubeconfig of the recovery cluster

    """
    workdir = os.path.abspath(workdir)
    script = os.path.join(workdir, constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT)
    tarball = os.path.abspath(tarball)
    logger.info(f"Applying the recovery data of filesystem(s) {fs_names}")

    # the script strips every space out of the path it is given, so quoting
    # the argument is not enough, the tarball has to live somewhere without
    # one. The log directory of a run is free to have a space in it
    staging_dir = None
    if " " in tarball:
        staging_dir = tempfile.mkdtemp(prefix="fa-mdr-recovery-data-")
        staged = os.path.join(staging_dir, os.path.basename(tarball).replace(" ", "_"))
        logger.info(
            f"The path of {tarball} has a space in it, which "
            f"{constants.FA_MDR_APPLY_RECOVERY_DATA_SCRIPT} drops, staging it "
            f"as {staged}"
        )
        shutil.copyfile(tarball, staged)
        tarball = staged

    try:
        _run_recovery_script(
            script,
            ["--tar", tarball, "--fs", ",".join(fs_names)],
            workdir,
            kubeconfig,
        )
    finally:
        if staging_dir:
            shutil.rmtree(staging_dir, ignore_errors=True)
    logger.info(f"Applied the recovery data of {fs_names} to the recovery cluster")


def get_filesystem_storage_id(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the ``ramendr.openshift.io/storageid`` label of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The storage id, or an empty string if the filesystem is not
            labelled yet

    """
    labels = (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
        "labels"
    ) or {}
    return labels.get(constants.RAMEN_STORAGE_ID_LABEL, "")


# Cluster scoped resources the Scale operator labels with the storage id of
# the filesystem, and that Ramen pairs across the two sites
STORAGE_ID_LABELLED_KINDS = (
    constants.STORAGECLASS,
    constants.VOLUME_GROUP_REPLICATION_CLASS,
)


def _get_dr_labelled_resources(kind, group_replication_id):
    """
    Get the cluster scoped resources of a kind carrying a
    ``groupreplicationid`` label.

    Args:
        kind (str): Kind to look for, e.g. StorageClass
        group_replication_id (str): Value of the
            ``ramendr.openshift.io/groupreplicationid`` label

    Returns:
        list: The matching resources (dicts)

    """
    selector = f"{constants.RAMEN_GROUP_REPLICATION_ID_LABEL}={group_replication_id}"
    return OCP(kind=kind).get(selector=selector).get("items", [])


def _get_group_replication_id(fs_name, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE):
    """
    Get the ``ramendr.openshift.io/groupreplicationid`` label of a filesystem.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace of the filesystem

    Returns:
        str: The group replication id, or an empty string if the filesystem is
            not labelled yet

    """
    labels = (get_filesystem(fs_name, namespace).get("metadata") or {}).get(
        "labels"
    ) or {}
    return labels.get(constants.RAMEN_GROUP_REPLICATION_ID_LABEL, "")


def _get_storage_ids_by_kind(group_replication_id):
    """
    Get the storage ids carried by the resources of a group replication id,
    per kind, so that a kind that has no resource at all can be told apart
    from one whose resources are simply not labelled.

    Args:
        group_replication_id (str): Value of the
            ``ramendr.openshift.io/groupreplicationid`` label

    Returns:
        dict: Each of :const:`STORAGE_ID_LABELLED_KINDS` mapped to the set of
            storage ids its resources carry. The set is empty for a kind with
            no resource, and holds an empty string for a resource that carries
            no storage id.

    """
    return {
        kind: {
            (resource["metadata"].get("labels") or {}).get(
                constants.RAMEN_STORAGE_ID_LABEL, ""
            )
            for resource in _get_dr_labelled_resources(kind, group_replication_id)
        }
        for kind in STORAGE_ID_LABELLED_KINDS
    }


def _missing_storage_id_kinds(storage_ids_by_kind):
    """
    Get the kinds Ramen pairs the two sites through that have no resource of
    the filesystem at all.

    Args:
        storage_ids_by_kind (dict): As returned by
            :func:`_get_storage_ids_by_kind`

    Returns:
        list: The kinds with no resource

    """
    return [kind for kind, ids in storage_ids_by_kind.items() if not ids]


def _is_own_storage_id(storage_ids, primary_storage_id):
    """
    Check whether a set of storage ids is a single one the recovery cluster
    can own: present, the same on every resource, not the one of the primary
    and not the placeholder ``applyFsRecoveryData.sh`` leaves behind.

    Args:
        storage_ids (set): Storage ids found on the recovery cluster
        primary_storage_id (str): Storage id of the filesystem on the primary

    Returns:
        bool: True if the ids are usable as they are

    """
    if len(storage_ids) != 1:
        return False
    storage_id = next(iter(storage_ids))
    return (
        bool(storage_id)
        and storage_id != primary_storage_id
        and (not storage_id.startswith(f"{constants.SCALE_STORAGE_ID_PLACEHOLDER}-"))
    )


def is_recovery_data_applied(
    fs_name, primary_storage_id, namespace=constants.IBM_STORAGE_SCALE_NAMESPACE
):
    """
    Check whether a cluster already holds the recovery data of a filesystem.

    True means the filesystem has been copied here, every resource Ramen pairs
    the two sites through is here with it, and they carry a storage id of
    their own, so running the collect and apply scripts again would change
    nothing. Run this on the recovery cluster.

    A storage id on its own is not enough to answer with: the apply script
    creates a StorageClass and a VolumeGroupReplicationClass per filesystem,
    and the one that did make it over would otherwise vouch for the one that
    did not.

    Args:
        fs_name (str): Name of the filesystem
        primary_storage_id (str): Storage id the filesystem has on the primary
        namespace (str): Namespace of the filesystem

    Returns:
        bool: True if the recovery data is already in place

    """
    if fs_name not in get_filesystem_names(namespace):
        return False
    group_replication_id = _get_group_replication_id(fs_name, namespace)
    if not group_replication_id:
        return False

    storage_ids_by_kind = _get_storage_ids_by_kind(group_replication_id)
    missing_kinds = _missing_storage_id_kinds(storage_ids_by_kind)
    if missing_kinds:
        logger.info(
            f"Filesystem {fs_name} is on this cluster but has no {missing_kinds}, "
            f"its recovery data has to be applied again"
        )
        return False
    return _is_own_storage_id(
        set().union(*storage_ids_by_kind.values()), primary_storage_id
    )


def ensure_peer_storage_id(
    fs_name,
    primary_storage_id,
    peer_storage_id=None,
    namespace=constants.IBM_STORAGE_SCALE_NAMESPACE,
):
    """
    Make sure the StorageClasses and VolumeGroupReplicationClasses of a
    filesystem on the recovery cluster carry a storage id of their own.

    ``applyFsRecoveryData.sh`` is supposed to replace the cluster id part of
    ``ramendr.openshift.io/storageid`` with a ``XXX`` placeholder, which the
    Ramen relocation controller then substitutes with the id of the recovery
    cluster. Neither half of that always happens, and a DRPolicy only builds
    its peerClasses out of two StorageClasses whose storage ids genuinely
    differ, so the placeholder and a copy of the primary's id are both fixed up
    here. The VolumeGroupReplicationClasses get the same value as the
    StorageClasses, otherwise Ramen cannot match the two.

    Run this on the recovery cluster, after :func:`apply_fs_recovery_data`.

    Args:
        fs_name (str): Name of the filesystem
        primary_storage_id (str): Storage id the filesystem has on the primary
            cluster, the value the recovery cluster must not end up with
        peer_storage_id (str): Storage id to set, which takes precedence over
            whatever the recovery cluster currently carries. Defaults to
            ``ENV_DATA['fa_mdr_peer_storage_id']``, falling back to the
            filesystem id of the primary prefixed with the uid of the Scale
            Cluster of the recovery cluster, which is unique per cluster and
            stable across runs.
        namespace (str): Namespace of the filesystem

    Returns:
        str: The storage id the recovery cluster ended up with

    Raises:
        ResourceNotFoundError: If the filesystem has no groupreplicationid, or
            one of the kinds Ramen pairs the sites through is not on the
            recovery cluster
        AssertionError: If the storage id asked for is the one of the primary

    """
    group_replication_id = _get_group_replication_id(fs_name, namespace)
    if not group_replication_id:
        raise ResourceNotFoundError(
            f"Filesystem {fs_name} on the recovery cluster has no "
            f"{constants.RAMEN_GROUP_REPLICATION_ID_LABEL} label, the recovery "
            f"data was not applied"
        )

    storage_ids_by_kind = _get_storage_ids_by_kind(group_replication_id)
    missing_kinds = _missing_storage_id_kinds(storage_ids_by_kind)
    if missing_kinds:
        raise ResourceNotFoundError(
            f"The recovery cluster has no {missing_kinds} of filesystem "
            f"{fs_name}, which Ramen pairs the two sites through. Relabelling "
            f"what is here would hide that the recovery data is incomplete."
        )
    current_ids = set().union(*storage_ids_by_kind.values())

    # an explicitly requested id wins over whatever is on the cluster, so it is
    # resolved and checked before deciding there is nothing to do
    storage_id = peer_storage_id or config.ENV_DATA.get("fa_mdr_peer_storage_id")
    assert storage_id != primary_storage_id, (
        f"The storage id {storage_id} asked for is the one of the primary "
        f"cluster, the DRPolicy would not pair the two sites"
    )
    if storage_id:
        # the resources are already on the requested id
        usable = current_ids == {storage_id}
    else:
        usable = _is_own_storage_id(current_ids, primary_storage_id)
    if usable:
        storage_id = storage_id or next(iter(current_ids))
        logger.info(
            f"The recovery cluster already has its own storage id {storage_id} "
            f"for filesystem {fs_name}, nothing to relabel"
        )
        return storage_id

    logger.info(
        f"Storage id(s) {sorted(current_ids)} of filesystem {fs_name} on the "
        f"recovery cluster are not the wanted ones, the primary has "
        f"{primary_storage_id}"
    )
    if not storage_id:
        filesystem_id = primary_storage_id.split("-", 1)[-1]
        scale_cluster = OCP(
            kind=constants.IBM_STORAGE_SCALE_CLUSTER_KIND, namespace=namespace
        ).get(resource_name=constants.IBM_STORAGE_SCALE_CLUSTER_NAME)
        storage_id = f"{scale_cluster['metadata']['uid'].split('-')[0]}-{filesystem_id}"
        assert storage_id != primary_storage_id, (
            f"The storage id {storage_id} derived for the recovery cluster is "
            f"the one of the primary cluster, which means the two run the same "
            f"Scale cluster. The DRPolicy would not pair the two sites."
        )

    for kind in STORAGE_ID_LABELLED_KINDS:
        for resource in _get_dr_labelled_resources(kind, group_replication_id):
            name = resource["metadata"]["name"]
            logger.info(f"Labelling {kind} {name} with storage id {storage_id}")
            OCP(kind=kind).exec_oc_cmd(
                f"label --overwrite {kind} {name} "
                f"{constants.RAMEN_STORAGE_ID_LABEL}={storage_id}",
                out_yaml_format=False,
            )
    return storage_id
