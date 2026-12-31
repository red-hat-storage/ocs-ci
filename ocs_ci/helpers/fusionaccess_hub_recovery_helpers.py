"""
Helper functions for Fusion Access Metro-DR hub recovery test cases.

Hub recovery moves the ACM hub role from an active hub to a passive one using
the ACM backup and restore mechanism. The generic Regional-DR helpers in
:mod:`ocs_ci.helpers.dr_helpers` already implement the backup, the restore and
the KlusterletConfig handling, and they are reused as-is. What this module adds
is the part that is specific to a Fusion Access Metro-DR setup:

* Fusion Access has **no** ODF, no Noobaa and no token exchange agent, so the
  Ramen hub S3 secrets are created by ocs-ci rather than by the Multicluster
  Orchestrator. They come out unlabelled and are therefore never backed up,
  which is the workaround applied by :func:`label_ramen_s3_secrets_for_backup`.
* The configuration entry point ``dr_helpers.configure_rdr_hub_recovery()``
  reaches into ``Deployment().get_rdr_conf()``, which does not exist, so it
  cannot be called. :func:`configure_hub_recovery` performs the same
  preparation without that detour.
* Promoting the recovered hub has to be reflected in the run configuration, or
  every later ``switch_acm_ctx()`` would go back to the hub that was shut down.
* IBM Storage Scale puts a placeholder in the ``storageid`` label of the
  StorageClasses it creates on the peer site, which wedges a post hub recovery
  failover until it is replaced.

Every workaround in here is named after the bug it covers and is written so it
does nothing once the bug is fixed, so the whole group can be deleted in one
go when the fixes land.
"""

import json
import logging
import os
import stat
import tempfile
import time
from contextlib import contextmanager

import pytest
import yaml

from ocs_ci.framework import config
from ocs_ci.helpers import dr_helpers
from ocs_ci.ocs import constants
from ocs_ci.ocs.acm.acm import validate_cluster_import
from ocs_ci.ocs.exceptions import (
    ResourceNotFoundError,
    ResourceWrongStatusException,
    UnexpectedBehaviour,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import wait_for_pods_to_be_running
from ocs_ci.ocs.utils import get_active_acm_index, get_passive_acm_index
from ocs_ci.utility.flashsystem import FlashSystem, normalize_wwn
from ocs_ci.utility.utils import TimeoutSampler, exec_cmd

logger = logging.getLogger(__name__)

# Label the ACM credentials backup schedule selects secrets on. A secret
# without it is silently left out of every backup.
ACM_BACKUP_LABEL = "cluster.open-cluster-management.io/backup"
ACM_BACKUP_LABEL_VALUE = "ramen"

# IBM Storage Scale resources. Kept local to this module rather than added to
# constants.py, the way ocs_ci.utility.flashsystem keeps its own, because they
# are only meaningful to a Fusion Access cluster.
SCALE_NAMESPACE = constants.IBM_STORAGE_SCALE_NAMESPACE
LOCALDISK_KIND = "LocalDisk.scale.spectrum.ibm.com"
LOCALDISK_FS_LABEL = "scale.spectrum.ibm.com/filesystem"
FS_MOUNTED_CONDITION = "Mounted"

# applyFsRecoveryData.sh writes the cluster id half of the storageid label as
# this placeholder on the peer site and leaves the real value to the Ramen
# relocation controller.
STORAGE_ID_PLACEHOLDER_PREFIX = "XXX-"

# Suffix ACM gives the ManifestWork that carries a VolumeReplicationGroup.
VRG_MANIFESTWORK_SUFFIX = "-vrg-mw"

# Name of the KlusterletConfig that carries the AppliedManifestWork eviction
# grace period, created by dr_helpers.create_klusterlet_config().
GLOBAL_KLUSTERLET_CONFIG_NAME = "global"


def get_hub_indexes():
    """
    Get the cluster indexes of the active and the passive hub.

    Returns:
        tuple: (active hub index, passive hub index). The passive index is
            None when the run has only one hub.

    """
    return get_active_acm_index(), get_passive_acm_index()


def skip_if_no_passive_hub():
    """
    Skip the calling test when the run has no passive hub to recover onto.

    Hub recovery restores the ACM backup onto a second hub, so a run that was
    given only one hub cannot exercise it at all.

    Returns:
        tuple: (active hub index, passive hub index)

    Raises:
        pytest.skip.Exception: If no passive hub is configured

    """
    active_index, passive_index = get_hub_indexes()
    if passive_index is None:
        pytest.skip(
            "Hub recovery needs one more hub to be configured: the run has "
            f"only the active hub {config.get_cluster_name_by_index(active_index)} "
            f"and no passive hub to restore the ACM backup onto. Add a second "
            f"ACM cluster to the run configuration with 'acm_cluster: true' and "
            f"'active_acm_cluster: false'."
        )
    logger.info(
        f"Hub recovery pair: active hub "
        f"{config.get_cluster_name_by_index(active_index)}, passive hub "
        f"{config.get_cluster_name_by_index(passive_index)}"
    )
    return active_index, passive_index


def get_ramen_s3_secret_names(hub_index=None):
    """
    Get the names of the S3 secrets the Ramen hub operator is configured with.

    Args:
        hub_index (int): Cluster index of the hub to read. Defaults to the
            active hub.

    Returns:
        list: Secret names referenced by the s3 store profiles

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    with config.RunWithConfigContext(hub_index):
        configmap = OCP(
            kind=constants.CONFIGMAP,
            namespace=constants.OPENSHIFT_OPERATORS,
            resource_name=constants.DR_RAMEN_HUB_OPERATOR_CONFIG,
        ).get()
    ramen_config = yaml.safe_load(configmap["data"]["ramen_manager_config.yaml"])
    return [
        profile["s3SecretRef"]["name"]
        for profile in ramen_config.get("s3StoreProfiles", [])
    ]


def label_ramen_s3_secrets_for_backup(hub_index=None):
    """
    Workaround for DFBUGS-10135, remove once the bug is fixed.

    The ACM credentials backup schedule only picks up secrets that carry one of
    three labels, and on a Fusion Access setup the Ramen hub S3 secrets carry
    none of them: there is no token exchange agent, so the Multicluster
    Orchestrator never creates these secrets and never labels them, and ocs-ci
    creates them with a plain ``oc create secret generic``. The restored hub
    therefore comes up with a Ramen configuration that points at secrets which
    do not exist, and both DRClusters report ``Validated=False``.

    Labelling them before the backup schedule is created puts them in the
    backup, which is where they have to be for a recovery to be clean.

    Args:
        hub_index (int): Cluster index of the hub to label the secrets on.
            Defaults to the active hub.

    Returns:
        list: Names of the secrets that were labelled

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    secret_names = get_ramen_s3_secret_names(hub_index)
    if not secret_names:
        raise ResourceNotFoundError(
            f"The Ramen hub ConfigMap "
            f"{constants.DR_RAMEN_HUB_OPERATOR_CONFIG} references no s3 store "
            f"profiles, so there are no S3 secrets to include in the backup"
        )
    with config.RunWithConfigContext(hub_index):
        secret_ocp = OCP(kind=constants.SECRET, namespace=constants.OPENSHIFT_OPERATORS)
        for name in secret_names:
            logger.info(
                f"Workaround DFBUGS-10135: labelling the Ramen S3 secret {name} "
                f"so the ACM credentials backup includes it"
            )
            secret_ocp.add_label(
                resource_name=name,
                label=f"{ACM_BACKUP_LABEL}={ACM_BACKUP_LABEL_VALUE} --overwrite",
            )
    return secret_names


def copy_ramen_s3_secrets(source_index, target_index):
    """
    Workaround for DFBUGS-10135, remove once the bug is fixed.

    The fallback for when the backup was already taken without the secrets, for
    example on a setup that was configured for hub recovery before
    :func:`label_ramen_s3_secrets_for_backup` existed. The secrets are copied
    straight from a cluster that still has them onto the recovered hub.

    Args:
        source_index (int): Cluster index to copy the secrets from
        target_index (int): Cluster index of the recovered hub

    Returns:
        list: Names of the secrets that were copied

    """
    secret_names = get_ramen_s3_secret_names(target_index)
    copied = []
    for name in secret_names:
        with config.RunWithConfigContext(target_index):
            existing = OCP(
                kind=constants.SECRET,
                namespace=constants.OPENSHIFT_OPERATORS,
                resource_name=name,
            ).get(dont_raise=True)
        if existing:
            logger.info(f"The recovered hub already has the S3 secret {name}")
            continue
        with config.RunWithConfigContext(source_index):
            secret = OCP(
                kind=constants.SECRET,
                namespace=constants.OPENSHIFT_OPERATORS,
                resource_name=name,
            ).get()
        # Everything the API server owns has to go, or the create is rejected
        # on the recovered hub for referring to a resourceVersion and a uid
        # that belong to another cluster.
        secret["metadata"] = {
            "name": name,
            "namespace": constants.OPENSHIFT_OPERATORS,
            "labels": {ACM_BACKUP_LABEL: ACM_BACKUP_LABEL_VALUE},
        }
        secret.pop("status", None)
        # The file holds the S3 credentials in the clear, so it is created
        # empty at 0600 before anything is written to it and removed in a
        # finally. It is never logged.
        handle, path = tempfile.mkstemp(prefix="ramen-s3-secret-", suffix=".yaml")
        os.close(handle)
        try:
            os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
            with open(path, "w") as secret_file:
                yaml.safe_dump(secret, secret_file)
            logger.info(
                f"Workaround DFBUGS-10135: copying the Ramen S3 secret {name} "
                f"onto {config.get_cluster_name_by_index(target_index)}, which "
                f"the ACM backup did not carry"
            )
            with config.RunWithConfigContext(target_index):
                exec_cmd(f"oc apply -f {path}")
        finally:
            os.remove(path)
        copied.append(name)
    return copied


def verify_backup_restore_policy_compliant(hub_index):
    """
    Verify the ACM backup and restore policy is compliant on a hub.

    Args:
        hub_index (int): Cluster index of the hub to check

    Raises:
        ResourceWrongStatusException: If the policy is not Compliant

    """
    with config.RunWithConfigContext(hub_index):
        policy = OCP(
            kind=constants.ACM_POLICY,
            namespace=constants.ACM_HUB_BACKUP_NAMESPACE,
            resource_name=constants.ACM_POLICY_BACKUP_RESTORE,
        ).get()
    compliant = (policy.get("status") or {}).get("compliant")
    if compliant != constants.ACM_POLICY_COMPLIANT:
        raise ResourceWrongStatusException(
            f"Policy {constants.ACM_POLICY_BACKUP_RESTORE} on "
            f"{config.get_cluster_name_by_index(hub_index)} is {compliant}, not "
            f"{constants.ACM_POLICY_COMPLIANT}. The hub is not ready for "
            f"backup and restore."
        )
    logger.info(
        f"Policy {constants.ACM_POLICY_BACKUP_RESTORE} is "
        f"{constants.ACM_POLICY_COMPLIANT} on "
        f"{config.get_cluster_name_by_index(hub_index)}"
    )


def is_hub_recovery_configured():
    """
    Check whether the hubs are already set up for hub recovery.

    A setup counts as configured when the active hub runs an enabled
    BackupSchedule, which is the only piece the test creates and the piece a
    restore cannot do without.

    Returns:
        bool: True if a backup schedule is enabled on the active hub

    """
    with config.RunWithConfigContext(get_active_acm_index()):
        schedules = (
            OCP(
                kind=constants.ACM_BACKUP_SCHEDULE,
                namespace=constants.ACM_HUB_BACKUP_NAMESPACE,
            ).get(dont_raise=True)
            or {}
        ).get("items", [])
    phases = [(s.get("status") or {}).get("phase") for s in schedules]
    logger.info(f"BackupSchedule phases on the active hub: {phases or 'none'}")
    return "Enabled" in phases


def configure_hub_recovery(backup_wait=420):
    """
    Configure both hubs for hub recovery, unless that was already done.

    This is the Fusion Access counterpart of
    ``dr_helpers.configure_rdr_hub_recovery()``, which cannot be reused: it
    calls ``Deployment().get_rdr_conf()``, a method that does not exist, and
    then passes its result to a deployment class whose constructor takes no
    arguments.

    Args:
        backup_wait (int): Seconds to wait for the first backup to be taken

    Returns:
        bool: True when the hubs were configured by this call, False when they
            already were

    """
    active_index, passive_index = get_hub_indexes()
    if is_hub_recovery_configured():
        logger.info(
            "The active hub already runs an enabled BackupSchedule, the hubs "
            "are set up for hub recovery"
        )
        # The label is still applied, because a schedule created before the
        # workaround existed has been backing up without the S3 secrets.
        label_ramen_s3_secrets_for_backup(active_index)
        return False

    logger.info("Configuring the hubs for Fusion Access Metro-DR hub recovery")
    label_ramen_s3_secrets_for_backup(active_index)

    logger.info("Creating the backup schedule on the active hub")
    dr_helpers.create_backup_schedule()
    logger.info(f"Waiting {backup_wait} seconds for the first backup to be taken")
    time.sleep(backup_wait)
    dr_helpers.verify_backup_is_taken()

    for hub_index in (active_index, passive_index):
        verify_backup_restore_policy_compliant(hub_index)

    logger.info(
        "Labelling openshift-operators for cluster monitoring on the passive "
        "hub, needed for the VolumeSynchronizationDelay alert"
    )
    with config.RunWithConfigContext(passive_index):
        exec_cmd(
            f"oc label namespace {constants.OPENSHIFT_OPERATORS} "
            f"openshift.io/cluster-monitoring=true --overwrite"
        )
    return True


def promote_passive_hub_to_active():
    """
    Make the passive hub the active hub of the run configuration.

    ``switch_acm_ctx()`` and ``RunWithAcmConfigContext`` resolve the hub from
    the ``active_acm_cluster`` flag, so without this every helper called after
    the recovery would go back to the hub that was shut down.

    Returns:
        int: Cluster index of the new active hub

    """
    active_index, passive_index = get_hub_indexes()
    if passive_index is None:
        raise UnexpectedBehaviour(
            "There is no passive hub to promote, the run has a single hub"
        )
    for cluster in config.clusters:
        if not cluster.MULTICLUSTER.get("acm_cluster"):
            continue
        index = cluster.MULTICLUSTER["multicluster_index"]
        cluster.MULTICLUSTER["active_acm_cluster"] = index == passive_index
    logger.info(
        f"Hub {config.get_cluster_name_by_index(passive_index)} is now the "
        f"active hub of the run, "
        f"{config.get_cluster_name_by_index(active_index)} is the passive one"
    )
    return passive_index


def remove_klusterlet_config_eviction_grace_period(hub_index=None):
    """
    Drop the AppliedManifestWork eviction grace period from the global
    KlusterletConfig.

    The grace period is what stops a managed cluster from deleting the DR
    protected workloads while it has no hub to talk to. Once the recovered hub
    is managing the clusters again it has to go, or the resources of the old
    primary are never evicted.

    This is ``dr_helpers.remove_parameter_klusterlet_config()`` with the hub
    chosen by the caller. The generic one always goes to the passive hub, and
    after :func:`promote_passive_hub_to_active` the passive hub is the one that
    was shut down. It also patches whichever KlusterletConfig happens to come
    first, while there is a second one on an ocs-ci deployed hub for the MCE
    import.

    Args:
        hub_index (int): Cluster index of the hub. Defaults to the active hub.

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    with config.RunWithConfigContext(hub_index):
        klusterlet_config_ocp = OCP(kind=constants.KLUSTERLET_CONFIG)
        klusterlet_config = klusterlet_config_ocp.get(
            resource_name=GLOBAL_KLUSTERLET_CONFIG_NAME, dont_raise=True
        )
        if not klusterlet_config:
            logger.info(
                f"The hub has no KlusterletConfig "
                f"{GLOBAL_KLUSTERLET_CONFIG_NAME}, there is no eviction grace "
                f"period to remove"
            )
            return
        if not klusterlet_config.get("spec"):
            logger.info(
                f"KlusterletConfig {GLOBAL_KLUSTERLET_CONFIG_NAME} has no spec, "
                f"the eviction grace period was already removed"
            )
            return
        logger.info(
            f"Removing the AppliedManifestWork eviction grace period from "
            f"KlusterletConfig {GLOBAL_KLUSTERLET_CONFIG_NAME}"
        )
        klusterlet_config_ocp.patch(
            resource_name=GLOBAL_KLUSTERLET_CONFIG_NAME,
            params=json.dumps([{"op": "remove", "path": "/spec"}]),
            format_type="json",
        )


def refresh_managed_cluster_import(cluster_name, hub_index=None):
    """
    Make the hub retry the import of a managed cluster.

    A managed cluster that was down while the restore ran comes back after the
    hub has given up retrying the auto import, and nothing restarts it: the
    ``ManagedClusterImportSucceeded`` condition stays on the stale failure from
    while the cluster was off. Restarting the import controller picks it up
    again within about a minute.

    Args:
        cluster_name (str): Name of the managed cluster
        hub_index (int): Cluster index of the hub. Defaults to the active hub.

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    with config.RunWithConfigContext(hub_index):
        logger.info(
            f"Restarting the managed cluster import controller so the hub "
            f"retries the import of {cluster_name}"
        )
        exec_cmd(
            "oc rollout restart deployment/managedcluster-import-controller-v2 "
            "-n multicluster-engine"
        )


def wait_for_managed_cluster_import(cluster_name, hub_index=None, timeout=1800):
    """
    Wait for a managed cluster to be imported on a hub and its add-ons to run.

    Args:
        cluster_name (str): Name of the managed cluster
        hub_index (int): Cluster index of the hub. Defaults to the active hub.
        timeout (int): Time in seconds to wait for the import

    Raises:
        UnexpectedBehaviour: If the cluster is not imported within the timeout

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    for imported in TimeoutSampler(
        timeout=timeout,
        sleep=15,
        func=validate_cluster_import,
        cluster_name=cluster_name,
        switch_ctx=hub_index,
    ):
        if imported:
            logger.info(f"Managed cluster {cluster_name} is imported on the hub")
            break
        logger.error(f"Import of managed cluster {cluster_name} has not succeeded yet")
        raise UnexpectedBehaviour(
            f"Import of managed cluster {cluster_name} failed post hub recovery"
        )
    config.switch_to_cluster_by_name(cluster_name)
    wait_for_pods_to_be_running(
        namespace=constants.ACM_ADDONS_NAMESPACE, timeout=300, sleep=15
    )


def recover_to_passive_hub(managed_cluster_names, restore_wait=360):
    """
    Move the hub role to the passive hub and make it the active one.

    The active hub is expected to be down already. The sequence is the one the
    Regional-DR hub recovery test uses, with the Fusion Access specific S3
    secret workaround and the promotion of the recovered hub added.

    Args:
        managed_cluster_names (list): Names of the managed clusters that have
            to come back under the recovered hub
        restore_wait (int): Seconds to wait for the restores to run before
            their status is checked

    Returns:
        int: Cluster index of the recovered, now active, hub

    """
    active_index, passive_index = get_hub_indexes()

    logger.info("Creating the KlusterletConfig on the passive hub")
    dr_helpers.create_klusterlet_config()

    logger.info("Restoring the ACM backup on the passive hub")
    dr_helpers.restore_backup()
    logger.info(f"Waiting {restore_wait} seconds for the restores to run")
    time.sleep(restore_wait)
    dr_helpers.verify_restore_is_completed()

    # Done before the managed clusters are checked: a DRCluster whose S3
    # secret is missing reports Validated=False, and the DRPolicy check below
    # would fail on that rather than on anything the restore did wrong.
    copy_ramen_s3_secrets(source_index=active_index, target_index=passive_index)

    for cluster_name in managed_cluster_names:
        wait_for_managed_cluster_import(cluster_name, hub_index=passive_index)

    logger.info("Verifying the DRPolicy on the recovered hub")
    dr_helpers.verify_drpolicy_cli(switch_ctx=passive_index)

    return promote_passive_hub_to_active()


def get_cluster_storage_ids(cluster_name):
    """
    Read the Ramen storage id of every StorageClass on a managed cluster.

    Args:
        cluster_name (str): Name of the managed cluster

    Returns:
        dict: StorageClass name mapped to its ``storageid`` label value, for
            the StorageClasses that carry one

    """
    with config.RunWithConfigContext(config.get_cluster_index_by_name(cluster_name)):
        storage_classes = OCP(kind=constants.STORAGECLASS).get().get("items", [])
    return {
        sc["metadata"]["name"]: (sc["metadata"].get("labels") or {}).get(
            constants.RAMEN_STORAGE_ID_LABEL
        )
        for sc in storage_classes
        if (sc["metadata"].get("labels") or {}).get(constants.RAMEN_STORAGE_ID_LABEL)
    }


def fix_vrg_manifestwork_storage_ids(cluster_name, hub_index=None):
    """
    Workaround for DFBUGS-10666, remove once the bug is fixed.

    The Fusion Access recovery script creates the StorageClasses on the peer
    site with the cluster id half of the ``storageid`` label replaced by an
    ``XXX`` placeholder, and leaves the real value to be filled in once that
    site is promoted. CNSA does rewrite the StorageClass on promotion, but the
    DRPolicy cannot recompute its peer classes while a DR cluster is down, so
    the corrected value never reaches the VolumeReplicationGroup. The VRG keeps
    the placeholder and the failover stops at ``WaitForReadiness``.

    The error Ramen reports is misleading - it blames offload support, because
    the peer class is matched on the storage id and the mismatch surfaces as a
    failed offload lookup::

        mismatched peerClass offload support (false) with current StorageClass
        (san-fs1) offload support (true) for PVC (...)

    The fix is applied to the VRG ManifestWork on the hub rather than to the
    VRG itself, because Ramen retains the VRG's own peer classes while the
    DRPolicy status is empty, which is exactly the state a hub recovery leaves
    behind.

    Only the StorageClasses that the promoted cluster has given a real storage
    id are touched. A filesystem CNSA has not promoted legitimately still reads
    as a placeholder, and rewriting it would create the very mismatch this
    works around.

    Args:
        cluster_name (str): Name of the managed cluster the applications were
            failed over to
        hub_index (int): Cluster index of the hub. Defaults to the active hub.

    Returns:
        list: Names of the ManifestWorks that were patched

    """
    hub_index = get_active_acm_index() if hub_index is None else hub_index
    real_storage_ids = get_cluster_storage_ids(cluster_name)
    usable = {
        name: storage_id
        for name, storage_id in real_storage_ids.items()
        if not storage_id.startswith(STORAGE_ID_PLACEHOLDER_PREFIX)
    }
    if not usable:
        logger.info(
            f"No StorageClass on {cluster_name} carries a real storage id yet, "
            f"there is nothing for the DFBUGS-10666 workaround to replace"
        )
        return []

    patched = []
    with config.RunWithConfigContext(hub_index):
        manifestwork_ocp = OCP(kind=constants.MANIFEST_WORKS, namespace=cluster_name)
        manifestworks = (manifestwork_ocp.get(dont_raise=True) or {}).get("items", [])
        for manifestwork in manifestworks:
            name = manifestwork["metadata"]["name"]
            if not name.endswith(VRG_MANIFESTWORK_SUFFIX):
                continue
            patches = _placeholder_storage_id_patches(manifestwork, usable)
            if not patches:
                continue
            logger.info(
                f"Workaround DFBUGS-10666: replacing {len(patches)} placeholder "
                f"storage id(s) in ManifestWork {name} of managed cluster "
                f"{cluster_name}"
            )
            manifestwork_ocp.patch(
                resource_name=name,
                params=json.dumps(patches),
                format_type="json",
            )
            patched.append(name)
    if not patched:
        logger.info(
            f"No VRG ManifestWork of {cluster_name} carries a placeholder "
            f"storage id, the DFBUGS-10666 workaround had nothing to do"
        )
    return patched


def _placeholder_storage_id_patches(manifestwork, real_storage_ids):
    """
    Build the JSON patches that replace the placeholder storage ids of a VRG
    ManifestWork.

    Args:
        manifestwork (dict): ManifestWork resource
        real_storage_ids (dict): StorageClass name mapped to the storage id the
            promoted cluster reports for it

    Returns:
        list: JSON patch operations, empty when nothing needs replacing

    """
    patches = []
    manifests = (manifestwork["spec"].get("workload") or {}).get("manifests") or []
    for manifest_index, manifest in enumerate(manifests):
        if manifest.get("kind") != constants.VOLUME_REPLICATION_GROUP:
            continue
        peer_classes = ((manifest.get("spec") or {}).get("async") or {}).get(
            "peerClasses"
        ) or []
        for peer_index, peer_class in enumerate(peer_classes):
            storage_class_name = peer_class.get("storageClassName")
            real_storage_id = real_storage_ids.get(storage_class_name)
            if not real_storage_id:
                continue
            for id_index, storage_id in enumerate(peer_class.get("storageID") or []):
                if not storage_id.startswith(STORAGE_ID_PLACEHOLDER_PREFIX):
                    continue
                patches.append(
                    {
                        "op": "replace",
                        "path": (
                            f"/spec/workload/manifests/{manifest_index}/spec/async"
                            f"/peerClasses/{peer_index}/storageID/{id_index}"
                        ),
                        "value": real_storage_id,
                    }
                )
    return patches


def get_localdisks(fs_name=None, namespace=SCALE_NAMESPACE):
    """
    Get the CNSA LocalDisks of the current cluster.

    Args:
        fs_name (str): Only return the LocalDisks of this filesystem
        namespace (str): Namespace the Scale resources live in

    Returns:
        list: LocalDisk resources

    """
    selector = f"{LOCALDISK_FS_LABEL}={fs_name}" if fs_name else None
    localdisks = (
        OCP(kind=LOCALDISK_KIND, namespace=namespace).get(
            selector=selector, dont_raise=True
        )
        or {}
    ).get("items", [])
    return localdisks


def pick_failover_lun(fs_name=None, namespace=SCALE_NAMESPACE):
    """
    Choose the LUN a failover test takes away from the cluster.

    ``ENV_DATA['san_failover_lun_wwn']`` names the LUN explicitly. Without it
    the first LocalDisk of the filesystem is used, which is enough to put the
    filesystem into maintenance mode, and the choice is logged so a rerun can
    be pinned to the same disk.

    Args:
        fs_name (str): Filesystem to take a disk of. Defaults to any.
        namespace (str): Namespace the Scale resources live in

    Returns:
        tuple: (WWN of the LUN, name of the filesystem it belongs to)

    Raises:
        ResourceNotFoundError: If the cluster has no matching LocalDisk

    """
    localdisks = get_localdisks(fs_name, namespace)
    if not localdisks:
        raise ResourceNotFoundError(
            f"No LocalDisk of filesystem {fs_name or 'any'} on "
            f"{config.ENV_DATA.get('cluster_name')}, there is no LUN to detach"
        )

    requested = config.ENV_DATA.get("san_failover_lun_wwn")
    by_wwn = {normalize_wwn(disk["metadata"]["name"]): disk for disk in localdisks}
    if requested:
        wwn = normalize_wwn(requested)
        if wwn not in by_wwn:
            raise ResourceNotFoundError(
                f"The LUN {wwn} named by ENV_DATA san_failover_lun_wwn is not a "
                f"LocalDisk of filesystem {fs_name or 'any'} on "
                f"{config.ENV_DATA.get('cluster_name')}, which has {sorted(by_wwn)}"
            )
    else:
        wwn = sorted(by_wwn)[0]

    disk = by_wwn[wwn]
    disk_fs_name = (disk["metadata"].get("labels") or {}).get(
        LOCALDISK_FS_LABEL, fs_name
    )
    logger.info(
        f"LUN {wwn} of filesystem {disk_fs_name} will be detached from "
        f"{config.ENV_DATA.get('cluster_name')}. Set ENV_DATA "
        f"san_failover_lun_wwn to pin a rerun to the same disk."
    )
    return wwn, disk_fs_name


@contextmanager
def detached_cluster_lun(wwn, cluster_name):
    """
    Detach a LUN from one cluster's hosts for the duration of a block.

    The array is reachable whether or not the cluster that uses the LUN is up,
    so this works on a cluster that has been shut down. The mappings are
    restored when the block ends, including when it raises, so a failure never
    leaves the site without its disk. The peer site keeps its own mappings
    throughout, which is what the applications are failed over onto.

    Args:
        wwn (str): WWN of the LUN
        cluster_name (str): Name of the cluster whose hosts lose the LUN

    Yields:
        list: The mappings that were removed

    """
    logger.info(f"Detaching LUN {normalize_wwn(wwn)} from the hosts of {cluster_name}")
    # The array connection details are read out of ENV_DATA on construction, so
    # the session is built in the context of the cluster the LUN belongs to.
    # The block itself runs across the hub and both managed clusters.
    with config.RunWithConfigContext(config.get_cluster_index_by_name(cluster_name)):
        flashsystem = FlashSystem(host_prefix=cluster_name)
    with flashsystem:
        with flashsystem.detached_lun(wwn) as removed:
            yield removed
    logger.info(f"LUN {normalize_wwn(wwn)} is mapped back to {cluster_name}")


def is_filesystem_mounted(fs_name, namespace=SCALE_NAMESPACE):
    """
    Check whether a Scale filesystem reports itself as mounted.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace the Scale resources live in

    Returns:
        bool: True while the Mounted condition is True

    """
    filesystem = OCP(
        kind=constants.IBM_STORAGE_SCALE_FILESYSTEM_KIND,
        namespace=namespace,
        resource_name=fs_name,
    ).get(dont_raise=True)
    if not filesystem:
        logger.info(f"Filesystem {fs_name} does not exist on this cluster")
        return False
    conditions = (filesystem.get("status") or {}).get("conditions") or []
    return any(
        condition.get("type") == FS_MOUNTED_CONDITION
        and condition.get("status") == "True"
        for condition in conditions
    )


def wait_for_filesystem_unmounted(fs_name, namespace=SCALE_NAMESPACE, timeout=1800):
    """
    Wait for a Scale filesystem to stop being mounted.

    A node that comes back up without the LUN behind its filesystem cannot
    mount it, and the applications are only expected to be cleaned off that
    cluster once Scale has agreed the filesystem is down.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace the Scale resources live in
        timeout (int): Time in seconds to wait

    Raises:
        TimeoutExpiredError: If the filesystem is still mounted

    """
    logger.info(f"Waiting for filesystem {fs_name} to unmount")
    for mounted in TimeoutSampler(
        timeout=timeout,
        sleep=30,
        func=is_filesystem_mounted,
        fs_name=fs_name,
        namespace=namespace,
    ):
        if not mounted:
            logger.info(f"Filesystem {fs_name} is no longer mounted")
            return


def wait_for_filesystem_mounted(fs_name, namespace=SCALE_NAMESPACE, timeout=1800):
    """
    Wait for a Scale filesystem to be mounted again.

    Giving the LUN back is not the same as the filesystem being usable: Scale
    has to bring the disk up and remount before anything can be relocated onto
    the cluster.

    Args:
        fs_name (str): Name of the filesystem
        namespace (str): Namespace the Scale resources live in
        timeout (int): Time in seconds to wait

    Raises:
        TimeoutExpiredError: If the filesystem does not mount

    """
    logger.info(f"Waiting for filesystem {fs_name} to mount")
    for mounted in TimeoutSampler(
        timeout=timeout,
        sleep=30,
        func=is_filesystem_mounted,
        fs_name=fs_name,
        namespace=namespace,
    ):
        if mounted:
            logger.info(f"Filesystem {fs_name} is mounted")
            return
