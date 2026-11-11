import base64
import json
import logging
import os
import random
import subprocess
import tempfile
import time
import traceback
from abc import ABC, abstractmethod
import yaml
import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from ocs_ci import framework
from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.deployment.hyperconverged import HyperConverged
from ocs_ci.deployment.mce import MCEInstaller, set_mirror_registry_configmap
from ocs_ci.deployment.deployment import Deployment
from ocs_ci.deployment.fdf_standalone import is_fdf_standalone_deployment
from ocs_ci.deployment.helpers.hypershift_base import (
    HyperShiftBase,
    get_hosted_cluster_names,
    get_hosted_cluster_namespace,
    kubeconfig_exists_decorator,
    get_current_nodepool_size,
    get_available_hosted_clusters_to_ocp_ver_dict,
    create_cluster_dir,
    fix_hypershift_webhook_ca_bundle,
    worker_nodes_deployed,
    wait_for_worker_nodes_to_be_ready,
)
from ocs_ci.deployment.metallb import MetalLBInstaller
from ocs_ci.framework.logger_helper import log_step, reset_current_module_log_steps
from ocs_ci.framework import config as ocsci_config, Config, config
from ocs_ci.helpers import helpers
from ocs_ci.helpers.helpers import (
    get_cephfs_subvolumegroup_names,
    create_project,
    create_resource,
)
from ocs_ci.ocs import constants, defaults, ocp
from ocs_ci.ocs.constants import HCI_PROVIDER_CLIENT_PLATFORMS, FUSION_CONF_DIR
from ocs_ci.ocs.exceptions import (
    ConnectivityFail,
    ProviderModeNotFoundException,
    CommandFailed,
    TimeoutExpiredError,
    ResourceWrongStatusException,
    UnexpectedDeploymentConfiguration,
)
from ocs_ci.ocs.managedservice import get_consumer_names
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.rados_utils import (
    fetch_pool_names,
    fetch_rados_namespaces,
    fetch_filesystem_names,
    get_ec_pool_names,
)
from ocs_ci.ocs.resources import storage_cluster
from ocs_ci.ocs.resources.catalog_source import CatalogSource
from ocs_ci.ocs.resources.csv import check_all_csvs_are_succeeded
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.resources.pod import (
    wait_for_pods_to_be_in_statuses_concurrently,
    wait_for_pods_to_be_running,
    get_pod_logs,
)
from ocs_ci.ocs.resources.storageconsumer import (
    create_storage_consumer_on_default_cluster,
    check_consumers_rns,
    check_consumers_svg,
    check_consumer_rns,
    get_ready_consumers_names,
    check_consumer_svg,
    verify_storage_consumer_resources,
    verify_last_heartbeat_timestamp,
    get_cluster_name_from_storage_consumer,
)
from ocs_ci.ocs.utils import get_pod_name_by_pattern
from ocs_ci.ocs.version import if_version
from ocs_ci.utility import templating, version
from ocs_ci.utility.version import get_ocp_ga_version
from ocs_ci.utility.json import SetToListJSONEncoder
from ocs_ci.utility.managedservice import generate_onboarding_token
from ocs_ci.utility.networking import create_drs_machine_config, create_drs_nad
from ocs_ci.utility.retry import retry, catch_exceptions
from ocs_ci.utility.utils import (
    exec_cmd,
    TimeoutSampler,
    wait_for_machineconfigpool_status,
    get_server_version,
    get_registry_svc,
    get_client_type_by_name,
)
from ocs_ci.utility.aws import AWS, get_unused_vpc_cidr, get_cluster_region
from botocore.exceptions import ClientError
from ocs_ci.ocs.resources.storage_client import StorageClient
from ocs_ci.utility.ssl_certs import (
    create_ocs_ca_bundle,
    generate_client_mtls_material,
    get_provider_server_cert_sans,
    get_root_ca_cert,
    get_service_ca_certificate,
)
from ocs_ci.utility.version import (
    get_running_odf_version,
    get_running_odf_client_version,
    get_semantic_version,
)

logger = logging.getLogger(__name__)


def _check_agents_approved(namespace):
    """
    Check if all agents are approved

    Args:
        namespace (str): Namespace to check agents in

    Returns:
        bool: True if all agents are approved, False otherwise
    """
    agent_obj = OCP(kind="Agent", namespace=namespace)
    agents_list = agent_obj.get().get("items", [])

    if not agents_list:
        logger.warning(f"No agents found in namespace {namespace}")
        return False

    for agent in agents_list:
        agent_name = agent["metadata"]["name"]
        approved = agent.get("spec", {}).get("approved", False)
        if not approved:
            logger.debug(f"Agent {agent_name} is not yet approved")
            return False

    return True


def _check_agents_available(namespace, expected_count):
    """
    Check if a specific number of agents are available

    Args:
        namespace (str): Namespace to check agents in
        expected_count (int): Expected number of agents

    Returns:
        bool: True if the expected number of agents are available, False otherwise
    """
    agent_obj = OCP(kind="Agent", namespace=namespace)
    try:
        agents_list = agent_obj.get().get("items", [])
        current_count = len(agents_list)

        if current_count >= expected_count:
            logger.info(
                f"Found {current_count} agents in namespace {namespace} "
                f"(expected: {expected_count})"
            )
            return True
        else:
            logger.warning(
                f"Only {current_count} agents available in namespace {namespace}, "
                f"waiting for {expected_count}"
            )
            return False
    except Exception as e:
        logger.debug(f"Error checking agents in namespace {namespace}: {e}")
        return False


@if_version(">4.17")
@catch_exceptions((CommandFailed, TimeoutExpiredError))
def apply_hosted_cluster_mirrors_max_items_wa():
    """
    Apply workaround for MCE mirrors max items issue.
    This workaround is needed to avoid the error:
    "The number of items in the mirrors list exceeds the maximum allowed limit of 25"
    """
    logger.warning(
        "!!! Workaround for OCPBUGS-57957: apply MCE mirrors max items workaround !!!"
    )
    logger.warning("!!! Remove when resolved !!!")
    ocp_obj = OCP(kind=constants.CRD_KIND)
    params = (
        '[{"op": "replace", '
        '"path": "/spec/versions/0/schema/openAPIV3Schema/properties/spec/properties/imageContentSources/items'
        '/properties/mirrors/maxItems",'
        '"value": 255}]'
    )
    ocp_obj.patch(
        resource_name=constants.HOSTED_CLUSTERS_CRD_NAME,
        params=params,
        format_type="json",
    )


@if_version(">4.17")
@catch_exceptions((CommandFailed, TimeoutExpiredError))
def apply_hosted_control_plane_mirrors_max_items_wa():
    """
    Apply workaround for Hosted Control Plane mirrors max items issue.
    This workaround is needed to avoid the error:
    "The number of items in the mirrors list exceeds the maximum allowed limit of 25"
    """
    logger.warning(
        "!!! Workaround for OCPBUGS-56015: apply Hosted Control Plane mirrors max items workaround !!!"
    )
    logger.warning("!!! Remove when resolved !!!")
    ocp_obj = OCP(kind=constants.CRD_KIND)
    patch_paths = [
        "/spec/versions/0/schema/openAPIV3Schema/properties/spec/properties/imageContentSources/items/properties"
        "/mirrors/maxItems",
        "/spec/versions/0/schema/openAPIV3Schema/properties/spec/properties/imageContentSources/maxItems",
    ]
    for path in patch_paths:
        params = f'[{{"op": "replace", "path": "{path}", "value": 255}}]'
        ocp_obj.patch(
            resource_name=constants.HOSTED_CONTROL_PLANE_CRD_NAME,
            params=params,
            format_type="json",
        )


def apply_cluster_roles_wa(cluster_names):
    """
    Apply workaround for OCPBUGS-56015: apply cluster roles to all hosted clusters
    """
    logger.warning(
        "!!! Workaround for OCPBUGS-56015: apply cluster roles to all hosted clusters !!!"
    )
    logger.warning("!!! Remove when resolved !!!")
    rbac_wa_file = os.path.join(
        constants.TEMPLATE_DIR, "hosted-cluster", "rbac-wa.yaml"
    )
    rbac_wa_data = templating.load_yaml(rbac_wa_file, multi_document=True)
    for cluster_name in cluster_names:
        # Deep copy the original data to avoid modifying it for subsequent clusters
        cluster_rbac_data = [copy.deepcopy(doc) for doc in rbac_wa_data]

        # Modify each document as needed
        for doc in cluster_rbac_data:
            if "namespace" in doc.get("metadata", {}):
                doc["metadata"]["namespace"] = doc["metadata"]["namespace"].format(
                    cluster_name
                )

            if doc.get("kind") == "RoleBinding":
                for subject in doc.get("subjects", []):
                    if "namespace" in subject:
                        subject["namespace"] = subject["namespace"].format(cluster_name)

        # Create a temporary file for the modified YAML
        rbac_wa_file_modified_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="rbac_wa_modified", delete=False
        )
        templating.dump_data_to_temp_yaml(
            cluster_rbac_data, rbac_wa_file_modified_file.name
        )
        try:
            exec_cmd(
                f"oc create -f {format(rbac_wa_file_modified_file.name)}",
                shell=True,
                silent=True,
            )
        except CommandFailed:
            logger.warning("rbac w/a already exist")


def _get_kubevirtmachine_crd_if_minlength_bug():
    """
    Fetch the KubevirtMachine CRD and check for the minLength: 1 bug.

    Returns:
        dict: The CRD data dict if the bug is present, None otherwise

    """
    crd_name = "kubevirtmachines.infrastructure.cluster.x-k8s.io"
    try:
        crd_json = exec_cmd(f"oc get crd {crd_name} -o json", silent=True)
        crd_data = json.loads(crd_json.stdout)
    except (CommandFailed, json.JSONDecodeError):
        return None

    for version_entry in crd_data.get("spec", {}).get("versions", []):
        conditions = (
            version_entry.get("schema", {})
            .get("openAPIV3Schema", {})
            .get("properties", {})
            .get("status", {})
            .get("properties", {})
            .get("conditions", {})
            .get("items", {})
            .get("properties", {})
        )
        if not conditions:
            continue
        for field_name in ("message", "reason"):
            if conditions.get(field_name, {}).get("minLength") == 1:
                return crd_data
    return None


# Grace period (seconds) to allow rolling updates to self-heal before
# checking for the DFBUGS-12445 CRD bug
KUBEVIRTMACHINE_CRD_WA_GRACE_PERIOD = 180
# Timeout (seconds) to wait for worker nodes to recover after applying
# the CRD patch workaround
KUBEVIRTMACHINE_CRD_WA_RECOVERY_TIMEOUT = 900


def apply_kubevirtmachine_crd_wa(cluster_names):
    """
    Workaround for DFBUGS-12445 / OCPBUGS-132920:
    Patch KubevirtMachine CRD to fix minLength validation on status conditions.

    Only applied when:
    - At least one cluster uses KubeVirt platform
    - Worker nodes are stuck (status.replicas != spec.replicas) after waiting
    - The CRD actually has the minLength: 1 bug

    The CAPK controller writes empty strings for status.conditions[].message and
    status.conditions[].reason, but the CRD shipped in MCE 5.0 enforces
    minLength: 1. This causes all machine condition updates to be rejected,
    blocking rolling updates.

    Fix is in MCE 5.1 only (https://github.com/openshift/hypershift/pull/10082).
    Remove this workaround when MCE 5.0 is no longer supported.

    Args:
        cluster_names (list of str): Hosted cluster names to check and fix

    Returns:
        bool: True if workaround was applied and nodes recovered, False otherwise

    """
    kubevirt_clusters = [
        name
        for name in cluster_names
        if config.ENV_DATA.get("clusters", {})
        .get(name, {})
        .get("hosted_cluster_platform", "kubevirt")
        == "kubevirt"
    ]
    if not kubevirt_clusters:
        logger.debug(
            "No KubeVirt platform clusters found, " "skipping DFBUGS-12445 workaround"
        )
        return False

    stuck_clusters = [
        name for name in kubevirt_clusters if not worker_nodes_deployed(name)
    ]
    if not stuck_clusters:
        logger.info(
            "All KubeVirt hosted cluster worker nodes match desired "
            "replica count, DFBUGS-12445 workaround not needed"
        )
        return False

    logger.warning(
        f"Worker nodes stuck on clusters: {stuck_clusters}. "
        f"Waiting {KUBEVIRTMACHINE_CRD_WA_GRACE_PERIOD}s before checking "
        f"for DFBUGS-12445 CRD issue..."
    )
    time.sleep(KUBEVIRTMACHINE_CRD_WA_GRACE_PERIOD)

    stuck_clusters = [
        name for name in stuck_clusters if not worker_nodes_deployed(name)
    ]
    if not stuck_clusters:
        logger.info("Worker nodes recovered during wait period, workaround not needed")
        return False

    crd_data = _get_kubevirtmachine_crd_if_minlength_bug()
    if crd_data is None:
        logger.info(
            "KubevirtMachine CRD does not have minLength: 1 bug, "
            "stuck nodes are due to a different issue"
        )
        return False

    crd_name = "kubevirtmachines.infrastructure.cluster.x-k8s.io"
    logger.warning(
        f"!!! Workaround for DFBUGS-12445 / OCPBUGS-132920: "
        f"patching {crd_name} minLength validation !!!"
    )
    logger.warning("!!! Remove when MCE 5.0 is no longer supported !!!")

    for version_entry in crd_data.get("spec", {}).get("versions", []):
        conditions = (
            version_entry.get("schema", {})
            .get("openAPIV3Schema", {})
            .get("properties", {})
            .get("status", {})
            .get("properties", {})
            .get("conditions", {})
            .get("items", {})
            .get("properties", {})
        )
        if not conditions:
            continue
        for field_name in ("message", "reason"):
            field = conditions.get(field_name, {})
            if field.get("minLength") == 1:
                field["minLength"] = 0
                logger.info(
                    f"Patched {crd_name} status.conditions[].{field_name}: "
                    f"minLength 1 -> 0"
                )

    patched_file = tempfile.NamedTemporaryFile(
        mode="w",
        prefix="kubevirtmachine_crd_patched_",
        suffix=".json",
        delete=False,
    )
    json.dump(crd_data, patched_file)
    patched_file.close()

    try:
        exec_cmd(f"oc replace -f {patched_file.name}", silent=True)
        logger.info(f"Successfully replaced {crd_name} CRD with patched version")
    except CommandFailed as e:
        logger.error(f"Failed to replace {crd_name} CRD: {e}")
        return False
    finally:
        os.unlink(patched_file.name)

    for cluster_name in stuck_clusters:
        ns = f"clusters-{cluster_name}"
        try:
            exec_cmd(
                f"oc rollout restart deploy/capi-provider -n {ns}",
                silent=True,
            )
            logger.info(f"Restarted capi-provider in namespace {ns}")
        except CommandFailed as e:
            logger.warning(f"Could not restart capi-provider in {ns}: {e}")

    logger.info(
        "DFBUGS-12445 workaround applied. " "Waiting for worker nodes to recover..."
    )
    recovered = True
    for cluster_name in stuck_clusters:
        if not wait_for_worker_nodes_to_be_ready(
            cluster_name, timeout=KUBEVIRTMACHINE_CRD_WA_RECOVERY_TIMEOUT
        ):
            logger.error(
                f"Cluster '{cluster_name}' worker nodes did not recover "
                f"after DFBUGS-12445 workaround"
            )
            recovered = False
        else:
            logger.info(
                f"Cluster '{cluster_name}' worker nodes recovered " f"after workaround"
            )
    return recovered


def skip_if_not_hcp_provider(func):
    """
    Decorator to skip the function execution if deployment is not Hosted Control Plane provider

    Returns:
        function: wrapped function
    """

    def wrapper(*args, **kwargs):
        if (
            config.default_cluster_ctx.ENV_DATA["platform"].lower()
            not in HCI_PROVIDER_CLIENT_PLATFORMS
        ):
            return
        return func(*args, **kwargs)

    return wrapper


@if_version(">4.18")
def verify_backing_ceph_storage_for_clients():
    """
    Verify that backing Ceph storage classes exist on the Provider cluster

    Returns:
        bool: True if all checks passed, False otherwise
    """

    all_checks = [check_consumers_svg(), check_consumers_rns()]
    return all(all_checks)


def enable_nested_virtualization():
    """
    Enable nested virtualization for the hosted OCP cluster
    """
    # Enable nested virtualization on nodes
    machine_config_data = templating.load_yaml(
        constants.MACHINE_CONFIG_YAML, multi_document=True
    )
    templating.dump_data_to_temp_yaml(
        machine_config_data, constants.MACHINE_CONFIG_YAML
    )
    ocp_obj = ocp.OCP()
    ocp_obj.exec_oc_cmd(f"apply -f {constants.MACHINE_CONFIG_YAML}")
    wait_for_machineconfigpool_status(node_type="all")
    logger.info("All the nodes are upgraded")


@config.run_with_provider_context_if_available
def create_agent_service_config():
    """
    Create AgentServiceConfig resource in case it does not exist

    """
    if not len(OCP(kind=constants.AGENT_SERVICE_CONFIG).get(dont_raise=True)["items"]):
        template_yaml = os.path.join(
            constants.TEMPLATE_DIR, "hosted-cluster", "agent_service_config.yaml"
        )
        agent_service_config_data = templating.load_yaml(template_yaml)
        # TODO: Add custom OS image details
        helpers.create_resource(**agent_service_config_data)

        # Verify new pods that should be created
        wait_for_pods_to_be_in_statuses_concurrently(
            app_selectors_to_resource_count_list=[
                {"app=assisted-service": 1},
                {"app=assisted-image-service": 1},
            ],
            namespace="multicluster-engine",
            timeout=600,
            status=constants.STATUS_RUNNING,
        )
        logger.info("Created AgentServiceConfig.")
    else:
        logger.info("AgentServiceConfig already exists.")


def get_onboarding_token_from_secret(secret_name):
    """
    Get onboarding token from the secret

    Args:
        secret_name (str): Name of the secret

    Returns:
        str: Onboarding token
    """
    ocp_obj = OCP(
        kind="secret",
        namespace=config.ENV_DATA["cluster_namespace"],
        resource_name=secret_name,
    )
    secret_obj = ocp_obj.get(retry=6, wait=10, silent=True)
    return secret_obj.get("data", {}).get("onboarding-token")


def get_autodistributed_storage_classes(skip_virt_sc=True):
    """
    Get the list of StorageClasses that were provisioned by ODF and should be auto-distributed

    Args:
        skip_virt_sc (bool): If True, do not select virtualization storage class

    Returns:
        list: List of StorageClass names that were provisioned by ODF

    """

    storage_class = OCP(
        kind=constants.STORAGECLASS, namespace=config.ENV_DATA["cluster_namespace"]
    )
    storage_classes = storage_class.get()
    # filter only those that were provisioned by ODF
    storage_classes["items"] = [
        item
        for item in storage_classes["items"]
        if item["provisioner"]
        in [
            constants.RBD_PROVISIONER,
            constants.CEPHFS_PROVISIONER,
        ]
    ]
    # filter out virtualization storage class. We supposed to have it on vSphere and BM, where CRD created
    if skip_virt_sc:
        storage_classes["items"] = [
            item
            for item in storage_classes["items"]
            if item["metadata"]["name"] != constants.DEFAULT_STORAGECLASS_VIRTUALIZATION
        ]
    storage_class_names = [
        item["metadata"]["name"] for item in storage_classes["items"]
    ]
    return storage_class_names


def get_autodistributed_volume_snapshot_classes():
    """
    Get the list of VolumeSnapshotClasses that were provisioned by ODF and should be auto-distributed
    upon client connection

    Returns:
        list: List of VolumeSnapshotClass names that were provisioned by ODF

    """
    snapshot_class = OCP(
        kind=constants.VOLUMESNAPSHOTCLASS,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    snapshot_classes = snapshot_class.get()
    # filter only those that were provisioned by ODF
    snapshot_classes["items"] = [
        item
        for item in snapshot_classes["items"]
        if item["driver"]
        in [
            constants.RBD_PROVISIONER,
            constants.CEPHFS_PROVISIONER,
        ]
    ]
    snapshot_class_names = [
        item["metadata"]["name"] for item in snapshot_classes["items"]
    ]
    return snapshot_class_names


def get_autodistributed_volumegroup_snapshot_classes():
    """
    Get the list of VolumeGroupSnapshotClasses that were provisioned by ODF

    Returns:
        list: List of VolumeGroupSnapshotClass names that were created by ODF

    """
    groupsnapshot_class = OCP(
        kind=constants.VOLUMEGROUPSNAPSHOTCLASS,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    groupsnapshot_classes = groupsnapshot_class.get()

    # Filter VolumeGroupSnapshotClass by ODF
    groupsnapshot_classes["items"] = [
        item
        for item in groupsnapshot_classes["items"]
        if item["driver"]
        in [
            constants.RBD_PROVISIONER,
            constants.CEPHFS_PROVISIONER,
        ]
    ]
    groupsnapshot_class_names = [
        item["metadata"]["name"] for item in groupsnapshot_classes["items"]
    ]
    return groupsnapshot_class_names


def get_autodistributed_network_fence_classes():
    """
    Get the list of NetworkFenceClass

    Returns:
        list: List of NetworkFenceClass names

    """
    network_fence_class = OCP(
        kind=constants.NETWORK_FENCE_CLASS,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    network_fence_classes = network_fence_class.get()
    network_fence_class_names = [
        item["metadata"]["name"] for item in network_fence_classes.get("items", [])
    ]
    return network_fence_class_names


def get_provider_address():
    """
    Get the provider address
    """
    ocp_obj = OCP(namespace=config.ENV_DATA["cluster_namespace"])
    storage_provider_endpoint = ocp_obj.exec_oc_cmd(
        (
            "get storageclusters.ocs.openshift.io -o jsonpath={'.items[*].status.storageProviderEndpoint'}"
        ),
        out_yaml_format=False,
    )
    logger.info(f"Provider address: {storage_provider_endpoint}")
    return storage_provider_endpoint


def _extract_version_from_channel_string(version_string, cluster_name):
    """
    Extract a numeric version from a channel-prefixed version string.

    Strips known channel prefixes ("latest", "stable") and returns the
    remaining numeric version. Falls back to the cluster's odf_version
    config when the channel string has no numeric component.

    Args:
        version_string (str): Version string, possibly prefixed with channel
            tags like "stable-4.23", "latest-stable-4.23", or bare "4.23.0-41".
        cluster_name (str): Cluster name for fallback lookup.

    Returns:
        str: A version string suitable for semantic version parsing.

    Raises:
        ValueError: If no numeric version can be determined.

    """
    if any(tag in version_string for tag in ["latest", "stable"]):
        parts = [
            p for p in version_string.split("-") if p not in ("latest", "stable", "")
        ]
        if parts:
            version_string = "-".join(parts)
        else:
            fallback = (
                config.ENV_DATA.get("clusters", {})
                .get(cluster_name, {})
                .get("odf_version")
            )
            if fallback:
                logger.warning(
                    "hosted_odf_version '%s' has no numeric version, "
                    "falling back to odf_version '%s'",
                    version_string,
                    fallback,
                )
                version_string = fallback
            else:
                raise ValueError(
                    f"hosted_odf_version '{version_string}' for cluster "
                    f"'{cluster_name}' contains no numeric version and no "
                    f"odf_version fallback is available"
                )
    return version_string


def config_has_hosted_odf_image(cluster_name):
    """
    Check if the config has hosted ODF image set for the cluster

    Args:
        cluster_name:

    Returns:
        bool: True if the config has hosted ODF image, False otherwise

    """
    version_exists = (
        config.ENV_DATA.get("clusters")
        .get(cluster_name)
        .get("hosted_odf_version", False)
    )

    return version_exists


def is_fdf_on_provider():
    """
    Check if FDF (Fusion Data Foundation) is installed on the management/provider cluster
    by examining the odf-operator CSV displayName for 'Fusion'.

    Returns:
        bool: True if FDF is installed, False otherwise

    """
    ocp_obj = OCP(
        kind=constants.CLUSTER_SERVICE_VERSION,
        namespace=config.ENV_DATA["cluster_namespace"],
    )
    try:
        csvs = ocp_obj.get(all_namespaces=False)
        for csv in csvs.get("items", []):
            name = csv.get("metadata", {}).get("name", "")
            if name.startswith("odf-operator"):
                display_name = csv.get("spec", {}).get("displayName", "")
                if "Fusion" in display_name:
                    logger.info(
                        f"FDF detected on provider: {name} displayName='{display_name}'"
                    )
                    return True
    except CommandFailed as e:
        logger.warning(f"Failed to check for FDF on provider: {e}")
    return False


_fdf_catalog_image_cache = None


def _resolve_image_through_itms(image):
    """
    Resolve a container image reference through ImageTagMirrorSet on the
    management cluster. If the image source matches an ITMS entry, replace
    the source with the mirror URL so it is pullable from spoke clusters
    that lack ITMS support (e.g. HyperShift hosted clusters).

    Args:
        image (str): Original image reference (e.g. icr.io/cpopen/catalog:v4.21)

    Returns:
        str: Resolved image with mirror URL, or original if no ITMS match

    """
    ocp_obj = OCP(kind="ImageTagMirrorSet")
    try:
        itms_list = ocp_obj.get(all_namespaces=True)
    except CommandFailed:
        logger.debug("No ImageTagMirrorSet resources found on management cluster")
        return image

    for itms in itms_list.get("items", []):
        for entry in itms.get("spec", {}).get("imageTagMirrors", []):
            source = entry.get("source", "")
            mirrors = entry.get("mirrors", [])
            if source and mirrors and image.startswith(source):
                resolved = image.replace(source, mirrors[0], 1)
                logger.info(f"Resolved image through ITMS: {image} -> {resolved}")
                return resolved
    return image


def get_fdf_catalog_image():
    """
    Get the FDF CatalogSource image from the management cluster.
    If the image uses a registry that requires ITMS (tag-based mirrors),
    resolve it through the management cluster's ImageTagMirrorSet so it is
    pullable from spoke clusters.
    Result is cached to avoid redundant API calls across HostedFDF instances.

    For a standard FDF / Fusion deployment the CatalogSource is named
    ``isf-data-foundation-catalog`` (``defaults.FUSION_CATALOG_NAME``).
    For a standalone FDF deployment (``fdf_standalone_deployment: true``)
    the CatalogSource is named ``ibm-operators``
    (``constants.FDF_STANDALONE_CATALOG_SOURCE_NAME``).

    Returns:
        str: The pullable image reference for the FDF CatalogSource

    Raises:
        ValueError: If the CatalogSource is not found or has no image

    """
    global _fdf_catalog_image_cache
    if _fdf_catalog_image_cache:
        return _fdf_catalog_image_cache

    catalog_name = (
        constants.FDF_STANDALONE_CATALOG_SOURCE_NAME
        if is_fdf_standalone_deployment()
        else defaults.FUSION_CATALOG_NAME
    )

    ocp_obj = OCP(
        kind=constants.CATSRC,
        namespace=constants.MARKETPLACE_NAMESPACE,
    )
    try:
        catsrc = ocp_obj.get(resource_name=catalog_name)
    except CommandFailed as e:
        raise ValueError(
            f"FDF CatalogSource '{catalog_name}' not found "
            f"on management cluster: {e}"
        )
    image = catsrc.get("spec", {}).get("image", "")
    if not image:
        raise ValueError(f"FDF CatalogSource '{catalog_name}' has no image in spec")

    image = _resolve_image_through_itms(image)

    logger.info(f"FDF CatalogSource image for spoke: {image}")
    _fdf_catalog_image_cache = image
    return image


def storage_installation_requested(cluster_name):
    """
    Check if the storage client installation was requested in the config

    Args:
        cluster_name (str): Name of the cluster

    Returns:
        bool: True if the storage client installation was requested, False otherwise
    """
    return (
        config.ENV_DATA.get("clusters", {})
        .get(cluster_name, {})
        .get("setup_storage_client", False)
    )


def check_ceph_resources(cluster_names):
    """
    Check that all RNS and SVG that should be created for the clients are present in the backing Ceph cluster
    """
    consumer_names = get_ready_consumers_names()
    # we want to validate only consumers that are in ready status, that are newly deployed
    # and storage installation for them was requested from ENV_DATA.clusters.<cluster_name>.setup_storage_client
    consumers_to_validate = [
        consumer_name
        for consumer_name in consumer_names
        if any(
            [
                cluster_name
                for cluster_name in cluster_names
                if (
                    (cluster_name in consumer_name)
                    and storage_installation_requested(cluster_name)
                )
            ]
        )
    ]
    logger.info(
        f"Consumers to validate: {consumers_to_validate} "
        f"from all consumers: {consumer_names}"
    )
    pool_names = fetch_pool_names()
    ec_pool_names = set(get_ec_pool_names())
    pool_names = [p for p in pool_names if p not in ec_pool_names]
    rados_namespaces = fetch_rados_namespaces()
    svg_names = get_cephfs_subvolumegroup_names()
    filesystems = fetch_filesystem_names()
    rns_for_consumer_verified = []
    svg_for_consumer_verified = []
    for consumer in consumers_to_validate:
        consumer_rns_verified = check_consumer_rns(
            consumer, pool_names, rados_namespaces
        )
        consumer_svg_verified = check_consumer_svg(consumer, filesystems, svg_names)
        rns_for_consumer_verified.append(consumer_rns_verified)
        svg_for_consumer_verified.append(consumer_svg_verified)
    return rns_for_consumer_verified, svg_for_consumer_verified


def check_odf_prerequisites():
    """
    Check prerequisites for ODF installation and Client cluster connection
    """
    # Storage Cluster resource of hub cluster should have hostNetwork set to true
    # If hostNetwork is true, then providerAPIServerServiceType is set to NodePort automatically

    sc = storage_cluster.get_storage_cluster()
    sc_spec = sc.get()["items"][0]["spec"]
    if sc_spec.get("hostNetwork"):
        logger.info(
            "Storage Cluster resource of hub cluster has hostNetwork set to true"
        )
        if sc_spec.get("providerAPIServerServiceType") == "NodePort":
            logger.info(
                "Storage Cluster resource of hub cluster has providerAPIServerServiceType set to NodePort"
            )
            return
        else:
            raise AssertionError(
                "Storage Cluster resource of hub cluster has providerAPIServerServiceType not set to NodePort"
            )
    else:
        raise AssertionError(
            "Storage Cluster resource of hub cluster has hostNetwork not set to true"
        )


@catch_exceptions(Exception)
def get_aws_hosted_cluster_names_from_hub():
    """
    Discover AWS HostedClusters on the live hub (management) cluster.

    The hub is considered an AWS cluster when ``infrastructure/cluster`` has
    ``spec.platformSpec.type`` (or ``spec.platformSpec.aws``) set to AWS. In that case
    every HostedCluster with ``spec.platform.type`` equal to AWS is returned.

    Returns:
        list: Names of AWS HostedClusters found on the hub, empty list if the hub is not
            an AWS cluster. None if the discovery failed
    """
    infra = OCP(kind="infrastructure", resource_name="cluster").get()
    platform_spec = infra.get("spec", {}).get("platformSpec", {})
    hub_is_aws = (
        str(platform_spec.get("type", "")).lower() == constants.AWS_PLATFORM
        or constants.AWS_PLATFORM in platform_spec
    )
    if not hub_is_aws:
        logger.info("Hub cluster platform is not AWS, skipping HostedCluster scan")
        return []
    hosted_clusters = OCP(kind=constants.HOSTED_CLUSTERS).get(all_namespaces=True)
    return [
        hc["metadata"]["name"]
        for hc in hosted_clusters.get("items", [])
        if str(hc.get("spec", {}).get("platform", {}).get("type", "")).lower()
        == constants.AWS_PLATFORM
    ]


@catch_exceptions(Exception)
def destroy_aws_hcp_clusters(cluster_names_list=None):
    """
    Destroy all AWS HCP hosted clusters and clean up their AWS resources.

    AWS HCP clusters are collected from two sources: ``config.ENV_DATA["clusters"]``
    (``hosted_cluster_platform`` is aws) and the live hub cluster, where AWS
    HostedClusters are discovered when the hub itself runs on AWS. Calls
    ``destroy_aws_hcp_cluster()`` on each one. Must be called before the management
    cluster is destroyed.

    Args:
        cluster_names_list (list): Optional list of cluster names to destroy.
            If not provided, discovers all hosted clusters from the hub.

    Returns:
        bool: True if all clusters destroyed successfully, False otherwise. None if an
            unexpected exception was caught
    """
    if not cluster_names_list:
        cluster_names_list = get_hosted_cluster_names()
    clusters_config = config.ENV_DATA.get("clusters", {})
    aws_hcp_names = [
        name
        for name in cluster_names_list
        if clusters_config.get(name, {}).get("hosted_cluster_platform")
        == constants.AWS_PLATFORM
    ]
    aws_hcp_names += [
        name
        for name in get_aws_hosted_cluster_names_from_hub() or []
        if name in cluster_names_list and name not in aws_hcp_names
    ]

    if not aws_hcp_names:
        logger.info("No AWS HCP clusters found to destroy")
        return True

    logger.info(f"Destroying {len(aws_hcp_names)} AWS HCP cluster(s): {aws_hcp_names}")

    all_success = True
    for cluster_name in aws_hcp_names:
        logger.info(f"--- Destroying AWS HCP cluster '{cluster_name}' ---")
        try:
            aws_hcp = HypershiftAWSHostedOCP(cluster_name)
            result = aws_hcp.destroy_aws_hcp_cluster()
            if not result:
                logger.warning(f"Destroy of '{cluster_name}' completed with issues")
                all_success = False
            else:
                logger.info(f"Successfully destroyed '{cluster_name}'")
        except Exception as e:
            logger.error(f"Failed to destroy '{cluster_name}': {e}")
            all_success = False

    return all_success


def deploy_hosted_ocp_clusters(cluster_names_list=None):
    """
    Deploy multiple hosted OCP clusters on Provider platform

    Args:
        cluster_names_list (list): List of cluster names to deploy. If not provided, all clusters
                                             in config.ENV_DATA["clusters"] will be deployed (optional argument)

    Returns:
        list: The list of cluster names for all hosted OCP clusters deployed by the func successfully
    """

    # Get the list of cluster names to deploy
    if cluster_names_list:
        cluster_names_desired = [
            name
            for name in cluster_names_list
            if name in config.ENV_DATA["clusters"].keys()
            and config.ENV_DATA["clusters"][name].get("cluster_type") == "hci_client"
        ]
    else:
        cluster_names_desired = [
            name
            for name, data in config.ENV_DATA.get("clusters", {}).items()
            if data.get("cluster_type") == "hci_client"
        ]
    number_of_clusters_to_deploy = len(cluster_names_desired)
    deployment_mode = (
        "only specified clusters"
        if cluster_names_list
        else "clusters from deployment configuration"
    )
    logger.info(
        f"Deploying '{number_of_clusters_to_deploy}' number of {deployment_mode}"
    )

    cluster_names = []

    for index, cluster_name in enumerate(cluster_names_desired):
        logger.info(f"Creating hosted OCP cluster: {cluster_name}")

        # Determine the hosted cluster platform (kubevirt, agent, or aws)
        hosted_cluster_platform = (
            config.ENV_DATA["clusters"]
            .get(cluster_name)
            .get("hosted_cluster_platform", "kubevirt")
        )

        # Instantiate the appropriate class based on platform
        if hosted_cluster_platform == "aws":
            logger.info(f"Cluster '{cluster_name}' will be deployed on AWS platform")
            hosted_ocp_cluster = HypershiftAWSHostedOCP(cluster_name)
        else:
            logger.info(
                f"Cluster '{cluster_name}' will be deployed on {hosted_cluster_platform} platform"
            )
            hosted_ocp_cluster = HypershiftHostedOCP(cluster_name)

        # we need to ensure that all dependencies are installed so for the first cluster we will install all,
        # operators and finish the rest preparation steps. For the rest of the clusters we will only deploy OCP
        # with hcp command.
        first_ocp_deployment = index == 0

        # Put logic on checking and deploying dependencies here
        if first_ocp_deployment:
            # ACM installation is a default for Provider/Converged deployments
            deploy_acm_hub = config.ENV_DATA.get("deploy_acm_hub_cluster", False)
            # CNV installation is a default for Provider/Converged deployments
            deploy_cnv = config.DEPLOYMENT.get("cnv_deployment", False)
            deploy_mce = config.DEPLOYMENT.get("deploy_mce", False)
            deploy_hyperconverged = config.ENV_DATA.get("deploy_hyperconverged", False)

            # Validate conflicting deployments
            if deploy_acm_hub and deploy_mce:
                raise UnexpectedDeploymentConfiguration(
                    "Conflict: Both 'deploy_acm_hub_cluster' and 'deploy_mce' are enabled. Choose one."
                )
            if deploy_cnv and deploy_hyperconverged:
                raise UnexpectedDeploymentConfiguration(
                    "Conflict: Both 'cnv_deployment' and 'deploy_hyperconverged' are enabled. Choose one."
                )

        else:
            deploy_acm_hub = False
            deploy_cnv = False
            deploy_hyperconverged = False
            deploy_mce = False

        platform = config.ENV_DATA["platform"].lower()
        if (
            platform not in HCI_PROVIDER_CLIENT_PLATFORMS
            and platform != constants.AWS_PLATFORM
        ):
            raise ProviderModeNotFoundException(
                f"Platform {config.ENV_DATA['platform']} "
                f"is not supported for Hosted Control Plane provider deployment"
            )

        if hosted_cluster_platform == constants.AWS_PLATFORM:
            deploy_hypershift_oidc = first_ocp_deployment
            create_deployer_iam_role = first_ocp_deployment
        else:
            deploy_hypershift_oidc = False
            create_deployer_iam_role = False

        try:
            hosted_ocp_cluster.deploy_dependencies(
                deploy_acm_hub=deploy_acm_hub,
                deploy_cnv=deploy_cnv,
                deploy_metallb=first_ocp_deployment,
                download_hcp_binary=first_ocp_deployment,
                deploy_hyperconverged=deploy_hyperconverged,
                deploy_mce=deploy_mce,
                deploy_hypershift_oidc=deploy_hypershift_oidc,
                create_deployer_iam_role=create_deployer_iam_role,
            )

            cluster_name = hosted_ocp_cluster.deploy_ocp()
            if cluster_name:
                cluster_names.append(cluster_name)
        except (RuntimeError, CommandFailed, ClientError) as e:
            logger.error(
                f"Failed to deploy hosted OCP cluster '{cluster_name}': {e}. "
                "Skipping and continuing with remaining clusters."
            )

    cluster_names_existing = get_hosted_cluster_names()
    cluster_names_desired_left = [
        cluster_name
        for cluster_name in cluster_names_desired
        if cluster_name not in cluster_names_existing
    ]
    if cluster_names_desired_left:
        logger.error("Some of the desired hosted OCP clusters were not created")
    else:
        logger.info("All desired hosted OCP clusters exist")

    return cluster_names


class ExternalClients:
    """
    The class is intended to deploy multiple external ODF clients on top of pre-existing OCP clusters and connect them
    to the storage Hub cluster.
    Kubeconfig of running OCP clusters must be provided with ENV_DATA.clusters.<cluster_name>.kubeconfig_path
    """

    def __init__(self):
        self.kubeconfig_paths = []

    def do_deploy(self):
        """
        Deploy multiple external ODF clients on top of pre-existing OCP clusters
        and connect them to the storage Hub cluster. Unlike HostedClients.do_deploy, this method does not deploy OCP
        clusters, only ODF clients on top of existing OCP clusters. This is a reason why we do not provide cluster_names
        dynamically, but take all clusters from config.ENV_DATA.clusters.

        Stages:

        1. Validate kubeconfig presence
        2. Network checks (ping + port) to provider
        3. Deploy ODF client operator (if image configured)
        4. Verify ODF client operator installed
        5. Create StorageClient (connect to Hub) + enable console plugin
        6. Validate storage resources (SCs, consumer objects, backing Ceph entities)

        Returns:
            list(ExternalODF): ExternalODF objects successfully connected.
        Raises:
            FileNotFoundError: If kubeconfig file for any cluster is not found
            AssertionError: If any of the verification steps fail

        """

        cluster_names_all = [
            name
            for name, data in config.ENV_DATA.get("clusters", {}).items()
            if data.get("cluster_type") == "ext_client"
        ]

        if not cluster_names_all:
            logger.warning(
                "No clusters defined under ENV_DATA.clusters; nothing to do."
            )

            return []

        # stage 1
        reset_current_module_log_steps()
        log_step("Verify kubeconfig files for all external clusters")
        for cluster_name in cluster_names_all:

            kubeconfig_path = ExternalOCP(cluster_name).cluster_kubeconfig
            if not kubeconfig_path or not os.path.exists(kubeconfig_path):
                raise FileNotFoundError(
                    f"Kubeconfig file for cluster '{cluster_name}' not found at path: {kubeconfig_path}, provided via "
                    f"'ENV_DATA.clusters.{cluster_name}.cluster_path'"
                )
            self.kubeconfig_paths.append(kubeconfig_path)
            logger.info(
                f"Kubeconfig file for cluster '{cluster_name}' found at path: {kubeconfig_path}"
            )

        # stage 2
        log_step(
            "Verify network connectivity between Hub cluster and External clusters"
        )
        check_odf_prerequisites()
        provider_address = get_provider_address()
        try:
            provider_host, provider_port = provider_address.split(":")
        except ValueError:
            raise AssertionError(
                f"Provider address '{provider_address}' is not in expected 'host:port' format"
            )

        valid_clusters = []
        skipped_clusters = {}
        for cluster_name in cluster_names_all:
            ext = ExternalODF(cluster_name)
            latency_ok = ext.verify_ping_to_provider(provider_host)
            if not latency_ok:
                msg = "Ping latency threshold exceeded"
                logger.error(
                    f"{msg} for cluster '{cluster_name}'. Skipping deployment."
                )
                skipped_clusters[cluster_name] = msg
                continue

            port_ok = ext.verify_port_on_provider(provider_host, provider_port)
            if not port_ok:
                msg = (
                    f"Port {provider_port} connectivity test failed. "
                    "Check firewall / security group / routing / asymmetric NAT."
                )
                logger.error(f"{msg} Cluster '{cluster_name}'. Skipping deployment.")
                skipped_clusters[cluster_name] = msg
                continue

            valid_clusters.append(cluster_name)

        if not valid_clusters:
            logger.error("No valid clusters found for ODF client deployment. Exiting.")
            return []

        if skipped_clusters:
            logger.warning(
                "The following clusters were skipped due to network issues: "
                + ", ".join(f"{c} ({r})" for c, r in skipped_clusters.items())
            )

        # Stage 3
        log_step("Deploy ODF client on all eligible External Spoke clusters")
        for cluster_name in valid_clusters:
            if not config_has_hosted_odf_image(cluster_name):
                logger.info(
                    f"ODF image not set for cluster '{cluster_name}', skipping ODF operator deployment"
                )
                continue
            logger.info(f"Deploying ODF client operator on '{cluster_name}'")
            ExternalODF(cluster_name).do_deploy()

        # Stage 4
        log_step("Verify ODF client operator installed on all applicable clusters")
        odf_installed_results = {}
        for cluster_name in list(
            valid_clusters
        ):  # iterate over a snapshot since we may remove
            if config_has_hosted_odf_image(cluster_name):
                ext = ExternalODF(cluster_name)
                installed = ext.odf_client_installed()
                odf_installed_results[cluster_name] = installed
                if not installed:
                    logger.warning(
                        f"ODF client operator not installed on '{cluster_name}'. Removing from valid_clusters."
                    )
                    valid_clusters.remove(cluster_name)
                else:
                    logger.info(
                        f"ODF client operator install status on '{cluster_name}': {installed}"
                    )

        # Stage 5
        log_step("Connect External Spoke clusters to the Hub cluster")
        client_setup_results = {}
        external_odf_clusters_installed = []
        for cluster_name in valid_clusters:
            ext = ExternalODF(cluster_name)
            logger.info(
                f"Connecting External Spoke cluster '{cluster_name}' to Hub (StorageClient)"
            )
            client_created = ext.setup_storage_client_converged(
                storage_consumer_name=f"{constants.STORAGECONSUMER_NAME_PREFIX}{cluster_name}"
            )
            client_setup_results[cluster_name] = client_created
            if client_created:
                external_odf_clusters_installed.append(ext)
                logger.info("Enabling client console plugin")
                if not ext.enable_client_console_plugin():
                    logger.error(
                        f"Client console plugin enable failed for cluster '{cluster_name}'"
                    )

        # stage 6 validate ODF resources and assert all checks passed
        # we will validate only those clients that were deployed and storage setup was requested
        # from ENV_DATA.clusters.<cluster_name>.setup_storage_client:true.
        # Clusters that failed deployment stages will not pass assertion.
        log_step("Validate ODF resources on all external clusters")
        # StorageClasses
        logger.info(
            "Verify storage classes availability on clusters requesting storage setup"
        )
        sc_checks = {}
        for name in valid_clusters:
            if storage_installation_requested(name):
                ext = ExternalODF(name)
                sc_checks[name] = ext.verify_storage_classes_on_client()

        # StorageConsumer resources
        logger.info("Verify storage consumers + configmaps for newly deployed clients")
        storage_consumer_checks = {}
        for ext in external_odf_clusters_installed:
            cname = ext.name
            try:
                if get_client_type_by_name(cname) == constants.HOSTED_CLUSTER_KUBEVIRT:
                    skip_virt_sc = True
                else:
                    skip_virt_sc = False
                storage_classes = get_autodistributed_storage_classes(
                    skip_virt_sc=skip_virt_sc
                )
                volume_snapshot_classes = get_autodistributed_volume_snapshot_classes()
                verify_storage_consumer_resources(
                    f"{constants.STORAGECONSUMER_NAME_PREFIX}{cname}",
                    storage_classes,
                    volume_snapshot_classes,
                )
                storage_consumer_checks[cname] = True
            except Exception as e:
                # we expect this blind error handling since we collected results and assertion is done outside
                logger.error(
                    f"Storage consumer resource verification failed for cluster '{cname}': {e}"
                )
                storage_consumer_checks[cname] = False

        # Backing Ceph resources
        logger.info("Verify backing Ceph storage (RNS + SVG)")
        rns_verified, svg_verified = check_ceph_resources(valid_clusters)

        # Aggregate failures
        failures = []

        if odf_installed_results and not all(odf_installed_results.values()):
            failed = [c for c, ok in odf_installed_results.items() if not ok]
            failures.append(f"ODF client operator not installed on: {failed}")

        if client_setup_results and not all(client_setup_results.values()):
            failed = [c for c, ok in client_setup_results.items() if not ok]
            failures.append(f"Storage client setup failed on: {failed}")

        if sc_checks and not all(sc_checks.values()):
            failed = [c for c, ok in sc_checks.items() if not ok]
            failures.append(f"Missing/invalid StorageClasses on: {failed}")

        if not all(rns_verified):
            failures.append("RNS verification failed for one or more consumers")
        if not all(svg_verified):
            failures.append("SVG verification failed for one or more consumers")

        if storage_consumer_checks and not all(storage_consumer_checks.values()):
            failed = [c for c, ok in storage_consumer_checks.items() if not ok]
            failures.append(
                f"StorageConsumer resources verification failed on: {failed}"
            )

        if failures:
            raise AssertionError(
                "External ODF deployment validation failed:\n - "
                + "\n - ".join(failures)
            )

        logger.info(
            "External ODF deployment: all validations passed for clusters: "
            + ", ".join(c.name for c in external_odf_clusters_installed)
        )
        return external_odf_clusters_installed


class HostedClients(HyperShiftBase):
    """
    The class is intended to deploy multiple hosted OCP clusters on Provider platform and setup ODF client on them.
    All functions are for multiple clusters deployment or the helper functions.
    All functions related to OCP deployment or ODF client setup are in the respective classes.
    """

    def __init__(self):
        HyperShiftBase.__init__(self)
        self.kubeconfig_paths = []

    def do_deploy(self, cluster_names=None):
        """
        Deploy multiple hosted OCP clusters on Provider platform and setup ODF client on them
        Perform the 7 stages of deployment:
        1. Deploy multiple hosted OCP clusters
        2. Download kubeconfig files
        3. Verify OCP clusters are ready
        4. Deploy ODF on all hosted clusters if version set in ENV_DATA
        5. Verify ODF client is installed on all hosted clusters if deployed
        6. Setup storage client on all hosted clusters if ENV_DATA.clusters.<cluster_name> has setup_storage_client:true
        7. Verify all hosted clusters are ready and print kubeconfig paths to the console

        If the CNV, OCP versions are unreleased we can not use that with released upstream MCE which is
        a component of Openshift Virtualization operator, MCE will be always behind failing the cluster creation.
        solution: disable MCE and install upstream Hypershift on the cluster

        ! Important !
        due to n-1 logic we are assuming that desired CNV version <= OCP version of managing/Provider cluster

        Args:
            cluster_names (list): cluster names to deploy, if None, all clusters from ENV_DATA will be deployed

        Returns:
            list: the list of HostedODF objects for all hosted OCP clusters deployed by the method successfully
        """

        # stage 1 deploy multiple hosted OCP clusters
        # Check which desired clusters already exist and only deploy the ones that don't.
        if not cluster_names:
            cluster_names = [
                name
                for name, data in config.ENV_DATA.get("clusters", {}).items()
                if data.get("cluster_type") == "hci_client"
            ]

        existing_clusters = get_hosted_cluster_names()
        clusters_to_deploy = [
            name for name in cluster_names if name not in existing_clusters
        ]
        if clusters_to_deploy:
            deploy_hosted_ocp_clusters(clusters_to_deploy)
        else:
            logger.info(
                "All desired hosted OCP clusters already exist, "
                "skipping OCP deployment"
            )

        # stage 2 download all available kubeconfig files
        logger.test_step("Download kubeconfig for all clusters")
        kubeconfig_paths = self.download_hosted_clusters_kubeconfig_files()
        password_paths = self.download_hosted_clusters_kubeadmin_password_files()
        if not password_paths or not all(password_paths):
            logger.warning(
                "kubeadmin-password could not be downloaded for one or more "
                "hosted clusters"
            )

        # stage 3 verify OCP clusters are ready
        logger.test_step(
            "Ensure clusters were deployed successfully, wait for them to be ready"
        )
        hosted_ocp_verification_passed = self.verify_hosted_ocp_clusters_from_provider()
        if not hosted_ocp_verification_passed:
            logger.error("\n\n*** Some of the clusters are not ready ***\n")

            apply_cluster_roles_wa(cluster_names)

            logger.warning("Going through the verification process again")
            hosted_ocp_verification_passed = (
                self.verify_hosted_ocp_clusters_from_provider()
            )

        if not hosted_ocp_verification_passed:
            logger.warning(
                "OCP verification did not pass for all hosted clusters. "
                "Continuing with storage deployment stages since API server "
                "may still be available."
            )

        # configure proxy object with trusted ca bundle for custom ingress ssl certificate
        if config.DEPLOYMENT.get("use_custom_ingress_ssl_cert"):
            ssl_ca_cert = get_root_ca_cert()
            ocs_ca_bundle_name = "ocs-ca-bundle"
            create_ocs_ca_bundle(ssl_ca_cert, ocs_ca_bundle_name, namespace="clusters")
            patch = f'{{"spec":{{"configuration":{{"proxy":{{"trustedCA":{{"name":"{ocs_ca_bundle_name}"}}}}}}}}}}'
            if ssl_ca_cert:
                for cluster_name in cluster_names:
                    cmd = (
                        f"oc patch -n clusters {constants.HOSTED_CLUSTERS}/{cluster_name} --type=merge "
                        f"--patch='{patch}'"
                    )
                    try:
                        exec_cmd(cmd)
                    except CommandFailed as e:
                        logger.error(
                            f"Failed to patch proxy trusted CA for cluster '{cluster_name}': {e}. "
                            "Skipping and continuing with remaining clusters."
                        )

        any_cluster_needs_storage = any(
            config_has_hosted_odf_image(n) for n in cluster_names
        )

        # Need to create networkpolicy as mentioned in bug 2281536,
        # https://bugzilla.redhat.com/show_bug.cgi?id=2281536#c21
        if any_cluster_needs_storage:
            storage_client = StorageClient()
            failed_network_policy = []
            for cluster_name in [
                n for n in cluster_names if config_has_hosted_odf_image(n)
            ]:
                try:
                    storage_client.create_network_policy(
                        namespace_to_create_storage_client=f"clusters-{cluster_name}"
                    )
                except (CommandFailed, AssertionError) as e:
                    logger.error(
                        f"Failed to create network policy for cluster '{cluster_name}': {e}. "
                        "Dropping cluster from storage deployment stages."
                    )
                    failed_network_policy.append(cluster_name)

            if failed_network_policy:
                cluster_names = [
                    name for name in cluster_names if name not in failed_network_policy
                ]
                logger.warning(
                    f"Clusters dropped due to network policy failure: {failed_network_policy}. "
                    f"Remaining clusters: {cluster_names}"
                )

        if any_cluster_needs_storage:
            any_cluster_needs_storage = any(
                config_has_hosted_odf_image(n) for n in cluster_names
            )

        # stage 3.5: Setup data replication separation network configuration
        # This must be done before ODF deployment to avoid node reboots after ODF is deployed
        if config.DEPLOYMENT.get("enable_data_replication_separation_public"):
            logger.test_step(
                "Setup data replication separation (MachineConfig and NetworkAttachmentDefinition)"
            )
            create_drs_machine_config()
            for cluster_name in cluster_names:
                create_drs_nad(cluster_name)

            # Re-verify only this job's hosted clusters after MachineConfig-induced node reboots
            # to avoid race conditions with parallel jobs
            logger.test_step(
                "Re-verify hosted OCP clusters after data replication separation setup"
            )
            logger.info(
                "Waiting for hosted clusters to recover after networking changes"
            )
            drs_verification_results = []
            for cluster_name in cluster_names:
                drs_verification_results.append(
                    self.verify_hosted_ocp_cluster_from_provider(
                        cluster_name, timeout_hosted_cluster_completed_min=45
                    )
                )
            # Update hosted_ocp_verification_passed only if all clusters verified
            if all(drs_verification_results):
                hosted_ocp_verification_passed = True

        # stage 3.6: Setup VPC peering, routing, and security groups for AWS HCP clusters
        # This must be done before ODF deployment to ensure network connectivity
        logger.test_step(
            "Setup network for AWS HCP clusters (VPC peering, routing, security groups)"
        )
        for cluster_name in cluster_names:
            cluster_config = config.ENV_DATA.get("clusters", {}).get(cluster_name, {})
            hosted_cluster_platform = cluster_config.get(
                "hosted_cluster_platform", "kubevirt"
            )

            if hosted_cluster_platform == "aws":
                try:
                    aws_hcp = HypershiftAWSHostedOCP(cluster_name)
                    aws_hcp.setup_and_verify_network(
                        nodeport=constants.CEPH_NODE_PORT,
                    )
                except (ConnectivityFail, ClientError, ValueError) as e:
                    logger.error(
                        f"Network setup failed for cluster '{cluster_name}': {e}"
                    )
                    logger.warning(
                        "Continuing with deployment, but network connectivity may fail"
                    )

        # Workaround DFBUGS-12445: if rolling updates are stuck on KubeVirt clusters
        # due to KubevirtMachine CRD minLength bug (MCE 5.0), patch and recover
        if not hosted_ocp_verification_passed or any(
            not worker_nodes_deployed(name) for name in cluster_names
        ):
            wa_result = apply_kubevirtmachine_crd_wa(cluster_names)
            if wa_result:
                hosted_ocp_verification_passed = True

        # stage 4 deploy ODF/FDF client on all hosted clusters if not already deployed
        fdf_on_provider = False
        logger.test_step("Deploy storage client on hosted OCP clusters")
        if any_cluster_needs_storage:
            check_odf_prerequisites()
            fdf_on_provider = is_fdf_on_provider()
            if fdf_on_provider:
                logger.info(
                    "FDF detected on provider, will deploy FDF Client on spoke clusters"
                )
            for cluster_name in cluster_names:

                if not config_has_hosted_odf_image(cluster_name):
                    logger.info(
                        f"Hosted ODF image not set for cluster '{cluster_name}', skipping deployment"
                    )
                    continue

                if fdf_on_provider:
                    logger.info(
                        f"Setup FDF client on hosted OCP cluster '{cluster_name}'"
                    )
                    hosted_odf = HostedFDF(cluster_name)
                else:
                    logger.info(
                        f"Setup ODF client on hosted OCP cluster '{cluster_name}'"
                    )
                    hosted_odf = HostedODF(cluster_name)
                hosted_odf.do_deploy()

        # stage 5 verify ODF/FDF client is installed on all hosted clusters
        odf_installed = []
        logger.test_step(
            "Verify storage client is installed on all hosted OCP clusters"
        )
        for cluster_name in cluster_names:
            if config_has_hosted_odf_image(cluster_name):
                logger.info(
                    f"Validate storage client operator installed on hosted OCP cluster '{cluster_name}'"
                )
                hosted_odf = (
                    HostedFDF(cluster_name)
                    if fdf_on_provider
                    else HostedODF(cluster_name)
                )
                if not hosted_odf.odf_client_installed():
                    hosted_odf.exec_oc_cmd(
                        "delete catalogsource --all -n openshift-marketplace"
                    )
                    logger.info("wait 30 sec and create catalogsource again")
                    time.sleep(30)
                    hosted_odf.create_catalog_source()
                odf_installed.append(hosted_odf.odf_client_installed())

        # stage 6 setup storage client on all requested hosted clusters
        logger.test_step("Setup storage client on hosted OCP clusters")
        client_setup_res = []
        hosted_odf_clusters_installed = []
        for cluster_name in cluster_names:
            if storage_installation_requested(
                cluster_name
            ) and config_has_hosted_odf_image(cluster_name):
                logger.info(
                    f"Setting up Storage client on hosted OCP cluster '{cluster_name}'"
                )
                hosted_odf = (
                    HostedFDF(cluster_name)
                    if fdf_on_provider
                    else HostedODF(cluster_name)
                )

                client_installed = hosted_odf.setup_storage_client_converged(
                    storage_consumer_name=f"{constants.STORAGECONSUMER_NAME_PREFIX}{cluster_name}"
                )

                client_setup_res.append(client_installed)
                if client_installed:
                    hosted_odf_clusters_installed.append(hosted_odf)
                    logger.info("enable client console plugin")
                    if not hosted_odf.enable_client_console_plugin():
                        # we may want to skip UI tests for this client in the future, setting config value to skip UI
                        logger.error("Client console plugin enable failed")
            else:
                logger.info(
                    f"Storage client installation not requested for cluster '{cluster_name}', "
                    "skipping storage client setup"
                )
        # stage 7 verify all hosted clusters are ready and print kubeconfig paths on Agent
        logger.info(
            "kubeconfig files for all hosted OCP clusters:\n"
            + "\n".join(
                [
                    f"kubeconfig path: {kubeconfig_path}"
                    for kubeconfig_path in kubeconfig_paths
                ]
            )
        )

        logger.test_step("Verify storage is available on all hosted ODF clusters")
        hosted_odf_storage_verified = []

        for name in cluster_names:
            hosted_odf = HostedFDF(name) if fdf_on_provider else HostedODF(name)
            if storage_installation_requested(name):
                hosted_odf_storage_verified.append(
                    hosted_odf.verify_storage_classes_on_client()
                )

        logger.test_step(
            "Verify storage consumers and configmaps for newly deployed clients"
        )
        storage_consumers_verified = []
        for hosted_odf_obj in hosted_odf_clusters_installed:
            cluster_name = hosted_odf_obj.name
            if (
                get_client_type_by_name(cluster_name)
                == constants.HOSTED_CLUSTER_KUBEVIRT
            ):
                skip_virt_sc = True
            else:
                skip_virt_sc = False
            try:
                storage_classes = get_autodistributed_storage_classes(
                    skip_virt_sc=skip_virt_sc
                )
                volume_snapshot_classes = get_autodistributed_volume_snapshot_classes()

                verify_storage_consumer_resources(
                    f"{constants.STORAGECONSUMER_NAME_PREFIX}{cluster_name}",
                    storage_classes,
                    volume_snapshot_classes,
                )
                storage_consumers_verified.append(True)
            except Exception as e:
                logger.error(
                    f"Storage consumer resources verification failed for cluster {cluster_name}: {e}"
                )
                storage_consumers_verified.append(False)

        rns_for_consumer_verified = []
        svg_for_consumer_verified = []
        heartbeat_stable = []
        if any_cluster_needs_storage:
            logger.test_step("verify backing Ceph storage for newly deployed clients")
            rns_for_consumer_verified, svg_for_consumer_verified = check_ceph_resources(
                cluster_names
            )
            for cluster_name in cluster_names:
                if storage_installation_requested(cluster_name):
                    heartbeat_stable.append(
                        verify_last_heartbeat_timestamp(cluster_name)
                    )

        assert (
            hosted_ocp_verification_passed
        ), "Some of the hosted OCP clusters are not ready"

        if any_cluster_needs_storage:
            assert all(
                odf_installed
            ), "ODF client was not deployed on all hosted OCP clusters"
            assert all(
                client_setup_res
            ), "Storage client was not set up on all hosted ODF clusters"
            assert all(
                hosted_odf_storage_verified
            ), "Storage is not available on all hosted ODF clusters"
            assert all(
                rns_for_consumer_verified
            ), "RNS for consumers of deployed clusters failed verification"
            assert all(
                svg_for_consumer_verified
            ), "SVG for consumers of deployed clusters failed verification"
            assert all(
                storage_consumers_verified
            ), "Storage consumer resources verification failed for some of the clusters"
            assert all(
                heartbeat_stable
            ), "Last heartbeat timestamp verification failed on some of the consumer clusters"

        return hosted_odf_clusters_installed

    def verify_hosted_ocp_clusters_from_provider(self):
        """
        Verify multiple HyperShift hosted clusters from provider. If cluster_names is not provided at ENV_DATA,
        it will get the list of hosted clusters from the provider to verify them all

        Returns:
            bool: True if all hosted clusters passed verification, False otherwise

        """
        cluster_names = list(config.ENV_DATA.get("clusters").keys())
        cluster_names = [
            name
            for name in cluster_names
            if config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
            == "hci_client"
        ]

        if not cluster_names:
            cluster_names = get_hosted_cluster_names()
        futures = []
        try:
            with ThreadPoolExecutor(len(cluster_names)) as executor:
                for name in cluster_names:
                    futures.append(
                        executor.submit(
                            self.verify_hosted_ocp_cluster_from_provider,
                            name,
                        )
                    )
            return all(future.result() for future in futures)
        except Exception as e:
            logger.error(
                f"Failed to verify HyperShift hosted clusters from provider: {e}"
            )
            return False

    def download_hosted_clusters_kubeconfig_files(
        self, cluster_names_paths_dict=None, from_hcp=True
    ):
        """
        Get HyperShift hosted cluster kubeconfig for multiple clusters.
        Provided cluster_names_paths_dict will always be a default source of cluster names and paths

        Args:
            cluster_names_paths_dict (dict): Optional argument. The function will download all kubeconfigs
            to the folders specified in the configuration, or download a specific cluster's kubeconfig
            to the folder provided as an argument.
            from_hcp (bool): If True, download kubeconfig from HCP, otherwise from the secret

        Returns:
            list: the list of hosted cluster kubeconfig paths
        """

        if cluster_names_paths_dict is None:
            cluster_names_paths_dict = dict()
        if not (self.hcp_binary_exists() and self.hypershift_binary_exists()):
            self.update_hcp_binary()

        cluster_names = (
            list(cluster_names_paths_dict.keys())
            if cluster_names_paths_dict
            else list(config.ENV_DATA.get("clusters", {}).keys())
        )
        # filter out non-hosted clusters if they exist in the provided config
        cluster_names = [
            name
            for name in cluster_names
            if (
                config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
                is None
                or config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
                == "hci_client"
            )
        ]

        for name in cluster_names:
            path = cluster_names_paths_dict.get(name) or config.ENV_DATA.setdefault(
                "clusters", {}
            ).setdefault(name, {}).get("hosted_cluster_path")
            self.kubeconfig_paths.append(
                self.download_hosted_cluster_kubeconfig(name, path, from_hcp=from_hcp)
            )

        return self.kubeconfig_paths

    def download_hosted_clusters_kubeadmin_password_files(
        self, cluster_names_paths_dict=None
    ):
        """
        Download kubeadmin-password for multiple HyperShift hosted clusters.

        Args:
            cluster_names_paths_dict (dict): Optional mapping of cluster name
                to cluster path. If omitted, uses clusters from config.

        Returns:
            list: paths to downloaded kubeadmin-password files

        """
        if cluster_names_paths_dict is None:
            cluster_names_paths_dict = dict()

        cluster_names = (
            list(cluster_names_paths_dict.keys())
            if cluster_names_paths_dict
            else list(config.ENV_DATA.get("clusters", {}).keys())
        )
        cluster_names = [
            name
            for name in cluster_names
            if (
                config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
                is None
                or config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
                == "hci_client"
            )
        ]

        password_paths = []
        for name in cluster_names:
            path = cluster_names_paths_dict.get(name) or config.ENV_DATA.setdefault(
                "clusters", {}
            ).setdefault(name, {}).get("hosted_cluster_path")
            password_paths.append(
                self.download_hosted_cluster_kubeadmin_password(name, path)
            )
        return password_paths

    def get_kubeconfig_path(self, cluster_name):
        """
        Get the kubeconfig path for the cluster

        Args:
            cluster_name (str): Name of the cluster
        Returns:
            str: Path to the kubeconfig file

        """
        if not self.kubeconfig_paths:
            self.download_hosted_clusters_kubeconfig_files()
        for kubeconfig_path in self.kubeconfig_paths:
            if cluster_name in kubeconfig_path:
                return kubeconfig_path
        return None

    def deploy_multiple_odf_clients(self):
        """
        Deploy multiple ODF clients on hosted OCP clusters. Method tries to deploy ODF client on all hosted OCP clusters
        If ODF was already deployed on some of the clusters, it will be skipped for those clusters.

        """
        self.update_hcp_binary()

        hosted_cluster_names = get_hosted_cluster_names()

        for cluster_name in hosted_cluster_names:
            logger.info(f"Deploying ODF client on hosted OCP cluster '{cluster_name}'")
            hosted_odf = HostedODF(cluster_name)
            hosted_odf.do_deploy()

    def apply_idms_to_hosted_clusters(self):
        """
        Apply ImageDigestMirrorSet data to all existing HostedClusters as imageContentSources.
        This patches spec.imageContentSources of the HostedCluster resource in the management (hub) cluster,
        replacing old items.
        """
        try:
            with config.RunWithProviderConfigContextIfAvailable():
                hosted_cluster_names = get_hosted_cluster_names()
                for hc_name in hosted_cluster_names:
                    self.apply_idms_to_hosted_cluster(
                        name=hc_name,
                        replace=True,
                    )
        except Exception as e:
            # this is non-critical operation, it should not fail deployment or upgrade on multiple clusters,
            # thus exception is broad
            logger.error(f"Failed to apply IDMS mirrors to HostedClusters: {e}")

    def upgrade_ocp_on_kubevirt_clusters(self):
        """
        Upgrade OCP on hosted OCP clusters deployed using KubeVirt platform.
        """
        if MCEInstaller().wait_mce_resources():
            raise UnexpectedDeploymentConfiguration(
                "MCE resources are present, cannot proceed with OCP upgrade on KubeVirt clusters"
            )

        # apply admin ack on hosting clusters to allow OCP upgrade for 4.19 version
        # https://access.redhat.com/articles/7130599
        # checked manually - there are no Removed Kubernetes APIs on the deployed IBM BM multi-client cluster
        if config.ENV_DATA.get("ocp_version", "") == "4.19":
            OCP().exec_oc_cmd(
                f"patch cm admin-acks -n {constants.OPENSHIFT_CONFIG_NAMESPACE} "
                f'--patch \'{{"data":{{"ack-4.19-admissionregistration-v1beta1-api-removals-in-4.20":"true"}}}}\' '
            )

        cluster_names = list(config.ENV_DATA.get("clusters").keys())
        cluster_names = [
            name
            for name in cluster_names
            if config.ENV_DATA.get("clusters", {}).get(name, {}).get("cluster_type")
            == "hci_client"
        ]

        if not cluster_names:
            cluster_names = get_hosted_cluster_names()

        if cluster_names:
            self.update_hcp_binary(install_latest=True)
            wait_for_machineconfigpool_status("all")

        ocp_upgrade_results = []
        for cluster_name in cluster_names:
            if not self.verify_hosted_ocp_cluster_from_provider(cluster_name):
                logger.warning(
                    f"Skipping OCP upgrade on hosted OCP cluster '{cluster_name}' since it is not ready"
                )
                continue

            logger.info(f"Upgrading OCP on hosted OCP cluster '{cluster_name}'")
            hypershift_cluster = HypershiftHostedOCP(cluster_name)

            hypershift_cluster.apply_admin_acks_to_hosted_cluster()
            hypershift_cluster.patch_hosted_cluster_for_ocp_upgrade()
            hypershift_cluster.patch_nodepool_for_ocp_upgrade()

            logger.info(
                "Waiting 7 min, to not pollute logs while image download, reconcile are in progress"
            )
            time.sleep(60 * 7)

            ocp_upgrade_results.append(
                hypershift_cluster.wait_hosted_cluster_upgrade_completed()
            )

        assert all(
            ocp_upgrade_results
        ), "OCP upgrade failed on some of the hosted OCP clusters"

        heartbeat_stable = []
        for cluster_name in cluster_names:
            heartbeat_stable.append(verify_last_heartbeat_timestamp(cluster_name))

        assert all(heartbeat_stable), (
            "Last heartbeat timestamp verification failed "
            "on some of the storage consumers post Upgrade"
        )


class SpokeOCP(ABC):
    """
    A base class representing a Spoke OCP cluster.

    This abstract base class provides common functionality for all spoke clusters.
    Concrete implementations must define their platform-specific initialization
    and implement the abstract methods.
    """

    @property
    def is_external(self):
        """Check if this instance is an ExternalOCP cluster"""
        return self.__class__.__name__ in ["ExternalOCP", "ExternalODF"]

    def __init__(self, name):
        self.name = name
        self.timeout_check_resources_exist_sec = 6

        # when hosted_cluster_path will be dropped from config(s), we will use only cluster_path
        cluster_path_key = "cluster_path" if self.is_external else "hosted_cluster_path"

        cluster_info = config.ENV_DATA.get("clusters", {}).get(self.name)
        if cluster_info:
            cluster_path = cluster_info.get(cluster_path_key)
            if cluster_path:
                self.cluster_kubeconfig = os.path.expanduser(
                    os.path.join(cluster_path, "auth", "kubeconfig")
                )
            else:
                self.cluster_kubeconfig = None
                logger.warning(
                    f"'{cluster_path}' not found for cluster '{self.name}' in ENV_DATA."
                )
        else:
            self.cluster_kubeconfig = None
            logger.error(
                f"ENV_DATA.clusters does not contain config for desired cluster '{self.name}'"
            )

    @kubeconfig_exists_decorator
    def exec_oc_cmd(self, cmd, timeout=300, ignore_error=False, **kwargs):
        """
        Execute command on spoke cluster using oc command and providing kubeconfig

        Args:
          cmd (str): Command to execute
          timeout (int): Timeout for the command
          ignore_error (bool): True for ignoring error
          **kwargs: Additional arguments for exec_cmd

        Raises:
          CommandFailed: In case the command execution fails

        Returns:
          (CompletedProcess) A CompletedProcess object of the command that was executed
          CompletedProcess attributes:
          args: The list or str args passed to run().
          returncode (str): The exit code of the process, negative for signals.
          stdout     (str): The standard output (None if not captured).
          stderr     (str): The standard error (None if not captured).

        """
        cmd = "oc --kubeconfig {} {}".format(self.cluster_kubeconfig, cmd)
        return helpers.exec_cmd(
            cmd=cmd, timeout=timeout, ignore_error=ignore_error, **kwargs
        )

    def network_policy_exists(self, namespace):
        """
        Check if the network policy is created

        Returns:
            bool: True if the network policy exists, False otherwise
        """
        ocp = OCP(kind=constants.NETWORK_POLICY, namespace=namespace)
        return ocp.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name="openshift-storage-egress",
            should_exist=True,
        )

    def apply_network_policy(self):
        """
        Apply network policy to the client namespace. Network policy is created always on Provider side.

        Returns:
            bool: True if network policy is created or existed before, False otherwise
        """
        namespace = f"clusters-{self.name}"

        network_policy_data = templating.load_yaml(
            constants.NETWORK_POLICY_PROVIDER_TO_CLIENT_TEMPLATE
        )
        network_policy_data["metadata"]["namespace"] = f"clusters-{self.name}"

        if self.network_policy_exists(namespace=namespace):
            logger.info(f"Network policy {namespace} already exists")
            return True

        network_policy_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="network_policy", delete=False
        )
        templating.dump_data_to_temp_yaml(network_policy_data, network_policy_file.name)

        try:
            exec_cmd(f"oc apply -f {network_policy_file.name}", timeout=120)
        except CommandFailed as e:
            logger.error(f"Error during network policy creation: {e}")
            return False

        return self.network_policy_exists(namespace=namespace)

    def get_hosted_cluster_ocp_version(self):
        """
        Get hosted cluster OCP version from version history.

        Returns:
            Optional[str]: Version string (e.g. 4.18.9) if available, otherwise None.
        """
        try:
            history = get_hosted_cluster_version_history(self.name)
            if not history:
                logger.warning(
                    f"No version history found for HostedCluster '{self.name}'"
                )
                return None

            def _parse_ts(ts):
                if not ts:
                    return datetime.min.replace(tzinfo=timezone.utc)
                return datetime.fromisoformat(ts.replace("Z", "+00:00"))

            completed = [e for e in history if e.get("state") == "Completed"]
            candidates = completed or history
            candidates.sort(
                key=lambda e: _parse_ts(
                    e.get("completionTime") or e.get("startedTime")
                ),
                reverse=True,
            )
            hosted_ocp_version_history = candidates[0].get("version")
            if not hosted_ocp_version_history:
                logger.warning(
                    f"Latest version entry missing 'version' for HostedCluster '{self.name}'"
                )
                return None
            return hosted_ocp_version_history
        except Exception as e:
            logger.error(
                f"Failed to determine hosted cluster OCP version for '{self.name}': {e}"
            )
            return None

    def compute_target_release_image(self, upgrade_scenario=False):
        """
        Compute the target release image for OCP upgrade based on:

        - Configured ocp_version in config.ENV_DATA["clusters"][cluster_name] and configured
          version is lower than provider version
        - If configured version is matching to existing hosted ocp version,
          use the provider OCP version from get_server_version()

        Args:
            upgrade_scenario (bool): If True, the method is being called in the context of OCP upgrade,
            and additional checks may be applied to determine the target release image.

        Returns:
            str: Full release image reference, or None if it cannot be determined.

        """
        ocp_version = (
            config.ENV_DATA.get("clusters", {}).get(self.name, {}).get("ocp_version")
        )
        ocp_version = str(ocp_version).strip() if ocp_version is not None else None
        provider_version = get_server_version()

        if (
            ocp_version
            and "nightly" not in ocp_version
            and len(ocp_version.split(".")) == 2
        ):
            try:
                ocp_version = get_ocp_ga_version(ocp_version)
            except Exception as e:
                # since hypershift client can be not the only one in upgrade scenario, proceed with warning
                logger.warning(
                    f"Bad configuration. Failed to resolve GA version for '{ocp_version}': {e}"
                )

        if not ocp_version:
            logger.info(
                f"No ocp_version configured for cluster '{self.name}'; will use provider version"
            )
        elif upgrade_scenario:
            desired_sem = get_semantic_version(ocp_version)
            provider_sem = get_semantic_version(provider_version)
            if desired_sem >= provider_sem:
                logger.warning(
                    "desired ocp_version from configuration is higher or equal to provider version"
                )
                return None

            # TODO: improve code - ensure get_hosted_cluster_ocp_version is called only in upgrade scenario
            running_hosted_ocp_version = self.get_hosted_cluster_ocp_version()
            if get_semantic_version(running_hosted_ocp_version) >= desired_sem:
                logger.warning(
                    f"Hosted cluster '{self.name}' is at version '{running_hosted_ocp_version}' "
                    f"which matches or higher than desired ocp_version '{ocp_version}', proceed with provider version"
                )
                ocp_version = None
        else:
            logger.info(
                f"Using configured ocp_version '{ocp_version}' for cluster '{self.name}'"
            )

        target_version = ocp_version or provider_version
        if "nightly" in target_version:
            return f"{get_registry_svc(target_version)}:{target_version}"
        return f"{constants.QUAY_REGISTRY_SVC}:{target_version}-x86_64"

    @abstractmethod
    def deploy_dependencies(
        self,
        deploy_acm_hub=False,
        deploy_cnv=False,
        deploy_metallb=False,
        download_hcp_binary=False,
        deploy_hyperconverged=False,
        deploy_mce=False,
        deploy_hypershift_oidc=False,
        create_deployer_iam_role=False,
    ):
        """
        Deploy dependencies required for the cluster.
        Must be implemented by child classes.

        Args:
            deploy_acm_hub (bool): Deploy ACM Hub
            deploy_cnv (bool): Deploy CNV
            deploy_metallb (bool): Deploy MetalLB
            download_hcp_binary (bool): Download HCP binary
            deploy_hyperconverged (bool): Deploy Hyperconverged
            deploy_mce (bool): Deploy MCE
            deploy_hypershift_oidc (bool): AWS-specific, setup S3 bucket for OIDC
            create_deployer_iam_role (bool): AWS-specific, create IAM role for deployer

        """
        pass

    @abstractmethod
    def deploy_ocp(self, **kwargs):
        """
        Deploy OCP cluster.
        Must be implemented by child classes.

        Args:
            **kwargs: Additional arguments for deploy_hosted_ocp_cluster (currently not in use)

        Returns:
            str: Name of the hosted cluster
        """
        pass


class ExternalOCP(SpokeOCP, Deployment):
    """Class to represent functionality necessary to interact with external OCP cluster from the Hub cluster"""

    # the latency we used to have for RDR clusters communication, this is a hard requirement for hub-spoke setup
    latency_threshold_ms = 10

    def __init__(self, name):
        SpokeOCP.__init__(self, name)
        Deployment.__init__(self)

    def deploy_dependencies(self, **kwargs):
        logger.info(
            f"ExternalOCP '{self.name}': OCP already exists, skipping dependency deployment."
        )

    def deploy_ocp(self, **kwargs):
        logger.info(
            f"ExternalOCP '{self.name}': OCP already exists, skipping OCP deployment."
        )

    @kubeconfig_exists_decorator
    def verify_ping_to_provider(self, ip_address):
        """
        Verify ping from external OCP cluster to provider address

        Args:
            ip_address (str): Address to ping, usually to one of the worker nodes

        Returns:
            bool: True if ping is successful and latency is normal, False otherwise
        """
        label = "node-role.kubernetes.io/worker"
        ocp_node_obj = ocp.OCP(
            kind=constants.NODE, cluster_kubeconfig=self.cluster_kubeconfig
        )
        nodes = ocp_node_obj.get(selector=label).get("items")
        random_node = random.choice(nodes)
        random_node_name = random_node.get("metadata", {}).get("name")
        cmd = f"ping -c 10 {ip_address} | tail -1 | awk -F'/' '{{print $5}}'"
        latency_str = ocp_node_obj.exec_oc_debug_cmd(
            node=random_node_name, timeout=60, cmd_list=[cmd]
        )
        try:
            latency = float(latency_str)
            if latency < self.latency_threshold_ms:
                logger.info(
                    f"Ping to {ip_address} successful with latency {latency} ms"
                )
                return True
            else:
                logger.error(f"High latency detected: {latency} ms")
                return False
        except ValueError:
            logger.error(
                f"Failed to parse latency value: {latency_str}. Bad output from ping command."
            )
            return False

    @catch_exceptions(CommandFailed)
    def verify_port_on_provider(self, ip_address, port):
        """
        Verify if a specific port on the provider address is open from the external OCP cluster

        Args:
            ip_address (str): Address to check, usually one of the worker nodes
            port (int): Port number to check

        Returns:
            bool: True if the port is open, False otherwise
        """
        label = "node-role.kubernetes.io/worker"
        ocp_node_obj = ocp.OCP(
            kind=constants.NODE, cluster_kubeconfig=self.cluster_kubeconfig
        )
        nodes = ocp_node_obj.get(selector=label).get("items")
        random_node = random.choice(nodes)
        random_node_name = random_node.get("metadata", {}).get("name")

        cmd = f"nc -zv {ip_address} {port}"
        try:
            ocp_node_obj.exec_oc_debug_cmd(
                node=random_node_name, timeout=20, cmd_list=[cmd]
            )
        except CommandFailed:
            logger.error(f"Port {port} on {ip_address} is not open")
            return False

        logger.debug(f"Port {port} on {ip_address} is open")
        return True


@catch_exceptions(Exception)
def get_hosted_cluster_version_history(cluster_name: str):
    """
    Get hosted cluster version history.

    Args:
        cluster_name (str): Name of the cluster

    Returns:
        list: json list of version history entries. example for a deploy and upgrade [
            {"completionTime":"2025-05-07T13:12:04Z","image":"quay.io/openshift-release-dev/ocp-release@sha256:<sha>",
            "startedTime":"2025-05-07T13:07:19Z","state":"Completed","verified":false,"version":"4.19.0-ec.5"},
            {"completionTime":"2025-04-30T08:27:46Z","image":"quay.io/openshift-release-dev/ocp-release@sha256:<sha>",
            "startedTime":"2025-04-30T08:19:01Z","state":"Completed","verified":false,"version":"4.18.9"}]

    """
    with config.RunWithProviderConfigContextIfAvailable():
        ocp_hc = OCP(
            kind=constants.HOSTED_CLUSTERS,
            namespace=get_hosted_cluster_namespace(cluster_name),
        )
        hosted = ocp_hc.get(cluster_name)
        history = hosted.get("status", {}).get("version", {}).get("history") or []
        if not isinstance(history, list):
            logger.warning(
                f"Unexpected type for version history on HostedCluster '{cluster_name}': {type(history)}"
            )
            return []
        return history


@config.run_with_provider_context_if_available
def create_patch_provisioning():
    """
    Create or patch the provisioning resource to set watchAllNamespaces to true.
    This is required for hosted cluster creation using agent platform.
    """
    provisioning_ocp = OCP(kind=constants.PROVISIONING)
    provisioning_items = provisioning_ocp.get(dont_raise=True) or {}
    provisioning_item_list = provisioning_items.get("items") or []
    if not provisioning_item_list:
        template_yaml = os.path.join(
            constants.TEMPLATE_DIR, "hosted-cluster", "provisioning.yaml"
        )
        provisioning_data = templating.load_yaml(template_yaml)
        helpers.create_resource(**provisioning_data)
        for provisioning_items in TimeoutSampler(
            300, 10, provisioning_ocp.get, dont_raise=True
        ):
            provisioning_item_list = provisioning_items.get("items") or []
            if provisioning_item_list:
                break

    provisioning_obj = OCS(**provisioning_item_list[0])
    if not provisioning_obj.data["spec"].get("watchAllNamespaces"):
        provisioning_obj.ocp.patch(
            resource_name=provisioning_obj.name,
            params='{"spec":{"watchAllNamespaces": true }}',
            format_type="merge",
        )
        assert provisioning_obj.get()["spec"].get(
            "watchAllNamespaces"
        ), "Cannot proceed with hosted cluster creation using agent."


class HypershiftHostedOCP(
    SpokeOCP,
    HyperShiftBase,
    MetalLBInstaller,
    CNVInstaller,
    Deployment,
    MCEInstaller,
    HyperConverged,
):
    """Class to represent functionality necessary to deploy and manage Hosted OCP cluster from the Hub cluster"""

    def __init__(self, name):
        SpokeOCP.__init__(self, name)
        Deployment.__init__(self)
        HyperShiftBase.__init__(self)
        MetalLBInstaller.__init__(self)
        CNVInstaller.__init__(self)
        MCEInstaller.__init__(self)
        HyperConverged.__init__(self)
        self.agent_workflow = AgentWorkflow(name)
        # min image to boot worker machines for HCP Agent deployments
        self.boot_image_path = None

    def deploy_ocp(self, **kwargs) -> str:
        """
        Deploy hosted OCP cluster on provisioned Provider platform

        Args:
            **kwargs: Additional arguments for create_kubevirt_ocp_cluster (currently not in use)

        Returns:
            str: Name of the hosted cluster
        """
        hcp_image = config.ENV_DATA["clusters"].get(self.name).get("hcp_image")
        ocp_version = None

        # Find image using OCP version if an image is not provided
        if not hcp_image:
            ocp_version = str(config.ENV_DATA["clusters"][self.name].get("ocp_version"))
            if ocp_version and len(ocp_version.split(".")) == 2:
                # if ocp_version is provided in form x.y, we need to get the full form x.y.z
                ocp_version = get_ocp_ga_version(ocp_version)

        # use default value 6 for cpu_cores_per_hosted_cluster as used in create_kubevirt_ocp_cluster()
        cpu_cores_per_hosted_cluster = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("cpu_cores_per_hosted_cluster", defaults.HYPERSHIFT_CPU_CORES_DEFAULT)
        )
        # use default value 12Gi for memory_per_hosted_cluster as used in create_kubevirt_ocp_cluster()
        memory_per_hosted_cluster = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("memory_per_hosted_cluster", defaults.HYPERSHIFT_MEMORY_DEFAULT)
        )
        # use default value 2 for nodepool_replicas as used in create_kubevirt_ocp_cluster()
        nodepool_replicas = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("nodepool_replicas", defaults.HYPERSHIFT_NODEPOOL_REPLICAS_DEFAULT)
        )
        cp_availability_policy = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("cp_availability_policy", constants.AVAILABILITY_POLICY_HA)
        )
        infra_availability_policy = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("infra_availability_policy", constants.AVAILABILITY_POLICY_HA)
        )
        disable_default_sources = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("disable_default_sources", True)
        )
        data_replication_separation_public = config.DEPLOYMENT.get(
            "enable_data_replication_separation_public"
        )
        auto_repair = config.ENV_DATA.get("auto_repair", True)
        auto_repair = (
            config.ENV_DATA["clusters"].get(self.name).get("auto_repair", auto_repair)
        )

        hosted_cluster_platform = (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("hosted_cluster_platform", "kubevirt")
        )
        if hosted_cluster_platform == "agent":
            # make agent machines pull images from quay.io/acm-d instead of registry.redhat.io/multicluster-engine
            log_step(
                f"Deploy HyperShift hosted OCP cluster '{self.name}' using Agent platform"
            )
            set_mirror_registry_configmap()

            if self.name in get_hosted_cluster_names():
                logger.info(f"HyperShift hosted cluster {self.name} already exists")
                return self.name

            log_step("Create host inventory and wait for min image creation")
            self.agent_workflow.create_host_inventory()
            self.agent_workflow.wait_for_image_created_in_infraenv()

            log_step("Boot machines for Agent hosted cluster with min image")
            if not self.boot_machines_for_agent():
                # this cluster will not be added to the list of deployed clusters and ODF installation will be skipped
                return ""

            log_step("wait for agents to be available in the infraenv namespace")
            with config.RunWithConfigContext(
                config.get_cluster_index_by_name(self.name)
            ):
                worker_number = config.ENV_DATA["worker_replicas"]
            if not worker_number:
                logger.error(
                    "worker_replicas is not set in the configuration for the cluster. "
                    "Cannot proceed with Agent hosted cluster deployment."
                )
                return ""
            if not self.agent_workflow.wait_agents_available(worker_number):
                return ""

            log_step("Approve agents for Agent hosted cluster")
            self.agent_workflow.approve_agents()

            return self.create_agent_ocp_cluster(
                name=self.name,
                nodepool_replicas=nodepool_replicas,
                ocp_version=ocp_version,
                cp_availability_policy=cp_availability_policy,
                infra_availability_policy=infra_availability_policy,
                disable_default_sources=disable_default_sources,
                auto_repair=auto_repair,
                hcp_image=hcp_image,
            )
        else:
            return self.create_kubevirt_ocp_cluster(
                name=self.name,
                nodepool_replicas=nodepool_replicas,
                cpu_cores=cpu_cores_per_hosted_cluster,
                memory=memory_per_hosted_cluster,
                ocp_version=ocp_version,
                cp_availability_policy=cp_availability_policy,
                infra_availability_policy=infra_availability_policy,
                disable_default_sources=disable_default_sources,
                data_replication_separation=data_replication_separation_public,
                auto_repair=auto_repair,
                hcp_image=hcp_image,
            )

    def deploy_dependencies(
        self,
        deploy_acm_hub=False,
        deploy_cnv=False,
        deploy_metallb=False,
        download_hcp_binary=False,
        deploy_hyperconverged=False,
        deploy_mce=False,
        deploy_hypershift_oidc=False,
        create_deployer_iam_role=False,
    ):
        """
        Deploy dependencies for hosted OCP cluster.

        Args:
            deploy_acm_hub (bool): Deploy ACM Hub
            deploy_cnv (bool): Deploy CNV
            deploy_metallb (bool): Deploy MetalLB
            download_hcp_binary (bool): Download HCP binary
            deploy_hyperconverged (bool): Deploy Hyperconverged
            deploy_mce (bool): Deploy MCE
            deploy_hypershift_oidc (bool): AWS-specific, ignored in base class
            create_deployer_iam_role (bool): AWS-specific, ignored in base class

        """
        # AWS-specific parameters are ignored in the base class
        if deploy_hypershift_oidc or create_deployer_iam_role:
            logger.debug(
                "deploy_hypershift_oidc and create_deployer_iam_role are AWS-specific "
                "and ignored in HypershiftHostedOCP base class"
            )

        # log out all args in one log.info
        logger.info(
            f"Deploying dependencies for hosted OCP cluster '{self.name}': "
            f"deploy_acm_hub={deploy_acm_hub}, deploy_cnv={deploy_cnv}, "
            f"deploy_metallb={deploy_metallb}, download_hcp_binary={download_hcp_binary}, "
            f"deploy_mce={deploy_mce}, deploy_hyperconverged={deploy_hyperconverged}"
        )

        # local import to avoid circular import issues
        from ocs_ci.deployment.deployment import enable_wildcard_routes

        enable_wildcard_routes()

        initial_default_sc = helpers.get_default_storage_class()
        logger.info(f"Initial default StorageClass: {initial_default_sc}")
        if not initial_default_sc == constants.CEPHBLOCKPOOL_SC:
            logger.info(
                f"Changing the default StorageClass to {constants.CEPHBLOCKPOOL_SC}"
            )
            try:
                helpers.change_default_storageclass(scname=constants.CEPHBLOCKPOOL_SC)
            except CommandFailed as e:
                logger.error(f"Failed to change default StorageClass: {e}")

        if deploy_cnv and not deploy_hyperconverged:
            self.deploy_cnv(check_cnv_ready=True)
        elif deploy_hyperconverged and not deploy_cnv:
            self.deploy_hyperconverged()
        elif deploy_cnv and deploy_hyperconverged:
            raise UnexpectedDeploymentConfiguration(
                "Both deploy_cnv and deploy_hyperconverged are set to True. "
                "Please choose only one of them."
            )

        if deploy_acm_hub and not deploy_mce:
            self.deploy_acm_hub()
        elif deploy_mce and not deploy_acm_hub:
            self.deploy_mce()
        elif deploy_acm_hub and deploy_mce:
            raise UnexpectedDeploymentConfiguration(
                "Both deploy_acm_hub and deploy_mce are set to True. "
                "Please choose only one of them."
            )

        logger.info("Correct max items in hostedclsuters crd")
        apply_hosted_cluster_mirrors_max_items_wa()

        logger.info("Correct max items in hostedcontrolplane crd")
        apply_hosted_control_plane_mirrors_max_items_wa()

        if deploy_metallb:
            self.deploy_lb()
        self.ensure_hcp_binaries(download_hcp_binary=download_hcp_binary)

        # Enable central infrastructure management service for agent
        if config.DEPLOYMENT.get("hosted_cluster_platform") == "agent":
            # create Provisioning resource if not present

            create_patch_provisioning()
            create_agent_service_config()

    @if_version("<4.20")
    def apply_admin_acks_to_hosted_cluster(self):
        """
        perform patch to hosted cluster necessary for 4.19 to 4.20 upgrade
        """
        self.exec_oc_cmd(
            f"patch cm admin-acks -n {constants.OPENSHIFT_CONFIG_NAMESPACE} "
            f'--patch \'{{"data":{{"ack-4.19-admissionregistration-v1beta1-api-removals-in-4.20":"true"}}}}\' '
        )

    def patch_hosted_cluster_for_ocp_upgrade(self):
        """
        Patch hosted cluster to allow OCP upgrade

        Returns:
            bool: True if patch is applied, False otherwise

        """
        image = self.compute_target_release_image(upgrade_scenario=True)
        if not image:
            return False
        try:
            with config.RunWithProviderConfigContextIfAvailable():
                ocp_hc = OCP(
                    kind=constants.HOSTED_CLUSTERS,
                    namespace=get_hosted_cluster_namespace(self.name),
                )
                patch_body = json.dumps({"spec": {"release": {"image": image}}})
                logger.info(
                    f"Patching HostedCluster '{self.name}' to target release image: {image}"
                )
                # Use exec_oc_cmd directly to avoid return parsing quirks
                ocp_hc.exec_oc_cmd(
                    f"patch hostedclusters {self.name} --type=merge -p '{patch_body}'",
                    out_yaml_format=False,
                )
                return True
        except Exception as e:
            logger.error(
                f"Failed to patch HostedCluster '{self.name}' for OCP upgrade: {e}"
            )
            return False

    def patch_nodepool_for_ocp_upgrade(
        self,
    ):
        """
        Patch nodepool to allow OCP upgrade

        Returns:
            bool: True if patch is applied, False otherwise

        """
        image = self.compute_target_release_image(upgrade_scenario=True)
        if not image:
            return False
        try:
            with config.RunWithProviderConfigContextIfAvailable():
                ocp_np = OCP(
                    kind="nodepools",
                    namespace=get_hosted_cluster_namespace(self.name),
                )
                patch_body = json.dumps({"spec": {"release": {"image": image}}})
                logger.info(
                    f"Patching NodePool '{self.name}' to target release image: {image}"
                )
                ocp_np.exec_oc_cmd(
                    f"patch nodepools {self.name} --type=merge -p '{patch_body}'",
                    out_yaml_format=False,
                )
                return True
        except Exception as e:
            logger.error(f"Failed to patch NodePool '{self.name}' for OCP upgrade: {e}")
            return False

    def wait_hosted_cluster_upgrade_completed(self, timeout=3600):
        """
        Wait for hosted cluster upgrade to complete.

        Args:
            timeout (int): Timeout in seconds to wait for upgrade completion.

        Checks:
          - HostedCluster `.status.version.history[0].state` == "Completed"
          - NodePool `.status.conditions[?(@.type=="UpdatingVersion")].status` != "True"

        Returns:
            bool: True if upgrade completed within timeout, False otherwise.

        """
        logger.info(
            f"Waiting for hosted cluster '{self.name}' upgrade completion (timeout={timeout}s)"
        )
        sleep_interval = 60

        try:
            with config.RunWithProviderConfigContextIfAvailable():
                ocp_np = OCP(
                    kind="nodepools",
                    namespace=get_hosted_cluster_namespace(self.name),
                )
                jsonpath = '{.status.conditions[?(@.type=="UpdatingVersion")].status}'

                def _sample():
                    history = get_hosted_cluster_version_history(self.name)
                    latest_state_sample = None
                    if history and isinstance(history, list) and len(history) > 0:
                        latest_state_sample = history[0].get("state")

                    try:
                        nodepool_status_sample = ocp_np.exec_oc_cmd(
                            f"get nodepools {self.name} -o jsonpath='{jsonpath}'",
                            out_yaml_format=False,
                        )
                    except Exception as e:
                        logger.debug(
                            f"Could not get nodepool status for '{self.name}': {e}"
                        )
                        nodepool_status_sample = ""

                    return latest_state_sample, nodepool_status_sample

                for latest_state, nodepool_status in TimeoutSampler(
                    timeout, sleep_interval, _sample
                ):
                    logger.debug(
                        f"HostedCluster '{self.name}' latest state='{latest_state}', "
                        f"NodePool '{self.name}' UpdatingVersion='{nodepool_status}'"
                    )
                    if not latest_state or not nodepool_status:
                        logger.error(
                            f"Hosted cluster '{self.name}' or its nodepool not found"
                        )
                        return False

                    if (
                        latest_state == "Completed"
                        and nodepool_status.lower() != "true"
                    ):
                        logger.info(f"Hosted cluster '{self.name}' upgrade completed")
                        return True

        except TimeoutExpiredError:
            logger.error(
                f"Timeout waiting for hosted cluster '{self.name}' upgrade to complete"
            )
            return False
        except Exception as exc:
            logger.error(
                f"Error while waiting for hosted cluster '{self.name}' upgrade: {exc}"
            )
            return False

        return False

    def apply_idms_to_hosted_clusters(self):
        """
        Apply ImageDigestMirrorSet data to all existing HostedClusters as imageContentSources.
        This patches spec.imageContentSources of the HostedCluster resource in the management (hub) cluster.
        """
        try:
            with config.RunWithProviderConfigContextIfAvailable():
                hosted_cluster_names = get_hosted_cluster_names()
                for hc_name in hosted_cluster_names:
                    self.apply_idms_to_hosted_cluster(
                        name=hc_name,
                        replace=False,
                    )
        except Exception as e:
            # this is non-critical operation, it should not fail deployment or upgrade on multiple clusters,
            # thus exception is broad
            logger.error(f"Failed to apply IDMS mirrors to HostedClusters: {e}")

    def boot_machines_for_agent(self):
        """
        Boot the bare metal machines and acks on successful boot
        This method uses VSPHEREAgentAI deployer to boot the machines and is running within the Client context

        Returns: bool: True if machines are booted successfully, False otherwise
        """

        from ocs_ci.deployment.vmware import VSPHEREAgentAI

        with config.RunWithConfigContext(config.get_cluster_index_by_name(self.name)):
            # assumption: within this multicluster context, config.DEPLOYMENT has parameters for the current cluster
            deployer = VSPHEREAgentAI()
            try:
                deployer.deploy_cluster(log_cli_level="INFO")
            except RuntimeError as e:
                logger.error(f"Error during booting machines for Agent cluster: {e}")
                return False
            except FileNotFoundError as e:
                logger.error(f"Required file not found during deployment: {e}")
                return False
            return True


class HypershiftAWSHostedOCP(SpokeOCP, HyperShiftBase, Deployment, MCEInstaller, AWS):
    """
    Class to represent functionality necessary to deploy and manage AWS HCP
    (Hosted Control Plane) cluster with EC2 worker nodes.

    Control plane runs on the management cluster (hub).
    Worker nodes run as independent EC2 instances in AWS.

    Inherits:
        - SpokeOCP: Base spoke cluster functionality (kubeconfig, exec_oc_cmd)
        - HyperShiftBase: HCP binary management, cluster operations
        - Deployment: Deployment utilities and base methods
        - MCEInstaller: MCE installation (if needed for HCP)

    ODF Deployment: Use SpokeODF methods via instantiation, not inheritance
    Orchestration: Integrates with existing HostedClients class
    """

    def __init__(self, name):
        """
        Initialize AWS HCP cluster deployment.

        Args:
            name (str): Cluster name
        """
        SpokeOCP.__init__(self, name)
        HyperShiftBase.__init__(self)
        MCEInstaller.__init__(self)

        # Load AWS-specific configuration BEFORE initializing AWS class
        # This ensures we have the correct region for boto3 clients
        self._load_aws_config()

        # Initialize AWS with the cluster-specific region
        AWS.__init__(self, region_name=self.aws_region)

        # Load AWS-specific configuration
        self.vpc_cidr = None
        self.oidc_secret_name = None
        self.oidc_bucket_arn = None
        self.oidc_bucket_name = None

        # Path to STS session credentials file
        self.sts_credentials_file = None

        # Path to AWS HCP files directory and infra output file
        self.aws_hcp_files_dir = None
        self.output_infra_file = None

        # Infrastructure ID for AWS resources
        self.infra_id = f"{self.name}-infra"

        # Role ARN for deployer
        self.role_arn = None

        # Infrastructure zone IDs and machine CIDR
        self.public_zone_id = None
        self.private_zone_id = None
        self.local_zone_id = None
        self.infra_machine_cidr = None

        # Path to IAM output file
        self.output_iam_file = None

        # OIDC bucket region
        self.oidc_bucket_region = None

    def _load_aws_config(self):
        """
        Load AWS-specific configuration from ENV_DATA.

        Reads AWS region, instance types, networking configuration, and other
        AWS-specific parameters from the cluster configuration.
        """
        cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})

        # client cluster region must match the region of hosting cluster, hence safe to fetch region from
        # running infrastructure
        self.aws_region = cluster_config.get("region") or get_cluster_region()

        self.worker_instance_type = cluster_config.get(
            "worker_instance_type", "m5.xlarge"
        )

        self.base_domain = cluster_config.get(
            "base_domain", config.ENV_DATA["base_domain"]
        )
        if not self.base_domain:
            logger.warning(
                f"base_domain not set for cluster '{self.name}' in config. "
                "Using global base_domain from ENV_DATA."
            )
            self.base_domain = config.ENV_DATA["base_domain"]

        logger.info(
            f"Loaded AWS config for cluster '{self.name}': "
            f"region={self.aws_region}, instance_type={self.worker_instance_type}"
        )

    def retrieve_sts_session_token(self, duration_seconds=7200, output_file=None):
        """
        Retrieve AWS STS session token and save it to a file.

        This method retrieves temporary AWS credentials and stores the file path
        in self.sts_credentials_file for later use.

        Args:
            duration_seconds (int): Duration of the session token in seconds.
                Default is 7200 (2 hours). Valid range: 900 (15 min) to 129600 (36 hours).
            output_file (str): Path to the file where credentials will be saved.
                If not provided, creates a temp file with cluster name prefix.

        Returns:
            str: Path to the credentials file

        """
        if not output_file:
            output_file = tempfile.NamedTemporaryFile(
                mode="w",
                prefix=f"sts-creds-{self.name}-",
                suffix=".json",
                delete=False,
            ).name

        result = self.get_session_token(
            duration_seconds=duration_seconds,
            output_file=output_file,
        )

        # Store the credentials file path
        self.sts_credentials_file = result["credentials_file"]

        logger.info(
            f"STS credentials saved to: {self.sts_credentials_file}\n"
            f"  Expires at: {result['credentials']['Expiration']}"
        )

        return self.sts_credentials_file

    def retrieve_sts_session_token_via_cli(
        self, duration_seconds=7200, output_file=None
    ):
        """
        Alternative method to retrieve AWS STS session token using AWS CLI directly.

        Executes: aws sts get-session-token --duration-seconds <duration> > <output_file>

        This is an alternative to retrieve_sts_session_token() that uses the AWS CLI
        command directly instead of using boto3. Useful when boto3 has issues or when
        you need to match exact CLI behavior.

        Args:
            duration_seconds (int): Duration of the session token in seconds.
                Default is 7200 (2 hours). Valid range: 900 (15 min) to 129600 (36 hours).
            output_file (str): Path to the file where credentials will be saved.
                If not provided, saves to cluster_path/sts-creds-{cluster_name}.json

        Returns:
            str: Path to the credentials file

        Raises:
            CommandFailed: If AWS CLI command fails

        """
        logger.info(
            f"Retrieving STS session token via AWS CLI for cluster '{self.name}' "
            f"(duration: {duration_seconds}s)"
        )

        if not output_file:
            output_file = tempfile.NamedTemporaryFile(
                mode="w",
                prefix=f"sts-creds-{self.name}-",
                suffix=".json",
                delete=False,
            ).name

        # Build AWS CLI command
        cmd = f"aws sts get-session-token --duration-seconds {duration_seconds}"

        try:
            # Execute AWS CLI command and capture output
            result = exec_cmd(cmd, shell=True)

            # Write output to file
            with open(output_file, "w") as f:
                f.write(result.stdout.decode("utf-8"))

            # Parse the output to get expiration time for logging
            try:
                creds_data = json.loads(result.stdout.decode("utf-8"))
                expiration = creds_data.get("Credentials", {}).get(
                    "Expiration", "Unknown"
                )
                logger.info(f"AWS CLI: Session token saved to file: {output_file}")
                logger.info(f"AWS CLI: Session token expires at: {expiration}")
            except json.JSONDecodeError:
                logger.warning("Could not parse AWS CLI output for expiration time")
                expiration = "Unknown"

            # Store the credentials file path
            self.sts_credentials_file = output_file

            logger.info(
                f"STS credentials saved to: {self.sts_credentials_file}\n"
                f"  Command used: {cmd}\n"
                f"  Expires at: {expiration}"
            )

            return self.sts_credentials_file

        except CommandFailed as e:
            logger.error(f"Failed to retrieve STS session token via AWS CLI: {e}")
            raise
        except Exception as e:
            logger.error(f"Unexpected error retrieving STS session token: {e}")
            raise

    def validate_sts_credentials_not_expired(self):
        """
        Validate that STS credentials file exists and credentials are not expired.

        Returns:
            bool: True if credentials are valid and not expired, False otherwise

        Raises:
            FileNotFoundError: If credentials file doesn't exist
        """
        if not self.sts_credentials_file:
            logger.error("STS credentials file path is not set")
            return False

        if not os.path.exists(self.sts_credentials_file):
            raise FileNotFoundError(
                f"STS credentials file not found: {self.sts_credentials_file}"
            )

        try:
            with open(self.sts_credentials_file, "r") as f:
                creds_data = json.load(f)

            expiration_str = creds_data.get("Credentials", {}).get("Expiration")
            if not expiration_str:
                logger.warning("No expiration time found in STS credentials file")
                return True  # Assume valid if no expiration

            # Parse expiration time
            from dateutil import parser as date_parser

            expiration_time = date_parser.parse(expiration_str)

            # Make timezone-aware comparison
            import datetime

            current_time = datetime.datetime.now(expiration_time.tzinfo)

            if current_time >= expiration_time:
                logger.error(
                    f"STS credentials have EXPIRED!\n"
                    f"  Expiration: {expiration_str}\n"
                    f"  Current time: {current_time.isoformat()}\n"
                    f"  Call retrieve_sts_session_token() to get new credentials."
                )
                return False

            time_remaining = expiration_time - current_time
            logger.info(f"STS credentials are valid. Time remaining: {time_remaining}")
            return True

        except Exception as e:
            logger.error(f"Error validating STS credentials: {e}")
            return False

    def _create_aws_hcp_files_dir(self):
        """
        Create a directory for AWS HCP files inside the hosted_cluster_path.

        Creates a folder called 'aws_hcp_files' inside the cluster's hosted_cluster_path
        directory. This folder is used to store AWS-specific files like infra output,
        STS credentials, etc.

        Returns:
            str: Path to the created aws_hcp_files directory

        Raises:
            ValueError: If hosted_cluster_path is not configured for the cluster

        """
        cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
        hosted_cluster_path = cluster_config.get("hosted_cluster_path")

        if not hosted_cluster_path:
            raise ValueError(
                f"hosted_cluster_path not configured for cluster '{self.name}'. "
                "Set ENV_DATA.clusters.<cluster_name>.hosted_cluster_path in config."
            )

        hosted_cluster_path = os.path.expanduser(hosted_cluster_path)

        # Create the aws_hcp_files directory
        aws_hcp_files_dir = os.path.join(hosted_cluster_path, "aws_hcp_files")

        if not os.path.exists(aws_hcp_files_dir):
            logger.info(f"Creating AWS HCP files directory: {aws_hcp_files_dir}")
            os.makedirs(aws_hcp_files_dir, mode=0o755, exist_ok=True)
        else:
            logger.info(f"AWS HCP files directory already exists: {aws_hcp_files_dir}")

        self.aws_hcp_files_dir = aws_hcp_files_dir
        return aws_hcp_files_dir

    def create_aws_infra(self, timeout=1800):
        """
        Create AWS infrastructure for HyperShift hosted cluster.

        Executes 'hypershift create infra aws' command to create the necessary
        AWS infrastructure (VPC, subnets, security groups, etc.) for the hosted cluster.
        Automatically selects an unused VPC CIDR to avoid conflicts with existing VPCs.

        Equivalent to:
            hypershift create infra aws --name $NAME \\
                --sts-creds $STS_CREDENTIALS \\
                --base-domain $BASEDOMAIN \\
                --infra-id $INFRA_ID \\
                --region $REGION \\
                --role-arn $ROLE_ARN \\
                --output-file $OUTPUT_INFRA_FILE \\
                --vpc-cidr $VPC_CIDR

        Args:
            timeout (int): Timeout in seconds for the infra creation command.
                Default is 1800 (30 minutes).

        Returns:
            str: Path to the output infra file if successful

        Raises:
            ValueError: If required parameters are missing
            CommandFailed: If the infrastructure creation fails

        """
        logger.info(f"Creating AWS infrastructure for cluster '{self.name}'")

        # Validate required parameters
        if not self.sts_credentials_file:
            raise ValueError(
                "STS credentials file not set. Call retrieve_sts_session_token() first."
            )

        if not self.role_arn:
            raise ValueError("Role ARN not set. Call create_deployer_iam_role() first.")

        if not self.aws_hcp_files_dir:
            self._create_aws_hcp_files_dir()

        self.output_infra_file = os.path.join(
            self.aws_hcp_files_dir, f"{self.name}-infra-output.json"
        )

        # Check if infrastructure already exists
        logger.info(f"Checking if infrastructure '{self.infra_id}' already exists")
        try:
            existing_vpcs = self.get_vpc_from_existing_infra()

            if existing_vpcs:
                logger.info(
                    f"Infrastructure '{self.infra_id}' already exists. "
                    f"Found {len(existing_vpcs)} VPC(s) with matching tag. Skipping creation."
                )

                if os.path.exists(self.output_infra_file):
                    logger.info(
                        f"Using existing infrastructure output file: {self.output_infra_file}, "
                        f"reloading infra to class attributes"
                    )
                    self.read_infra_output()
                    return self.output_infra_file
                else:
                    logger.warning(
                        f"Infrastructure exists but output file not found: {self.output_infra_file}. "
                        "Reconstructing output file from existing AWS resources."
                    )
                    self._reconstruct_infra_output(existing_vpcs)
                    return self.output_infra_file
        except ClientError as e:
            logger.error(
                f"AWS API error while checking for existing infrastructure: {e}"
            )
            raise

        logger.info(f"Finding unused VPC CIDR in region {self.aws_region}")
        try:
            self.vpc_cidr = get_unused_vpc_cidr(region_name=self.aws_region)
            logger.info(f"Selected unused VPC CIDR: {self.vpc_cidr}")
        except ClientError as e:
            logger.error(f"AWS API error while finding unused VPC CIDR: {e}")
            raise
        except RuntimeError as e:
            logger.error(f"Failed to find unused VPC CIDR: {e}")
            raise

        cmd = (
            f"{self.hypershift_binary_path} create infra aws "
            f"--name {self.name} "
            f"--sts-creds {self.sts_credentials_file} "
            f"--base-domain {self.base_domain} "
            f"--infra-id {self.infra_id} "
            f"--region {self.aws_region} "
            f"--role-arn {self.role_arn} "
            f"--output-file {self.output_infra_file} "
            f"--vpc-cidr {self.vpc_cidr} "
        )

        logger.debug(f"Executing hypershift create infra aws command: {cmd}")

        try:
            result = exec_cmd(cmd, timeout=timeout)
            logger.info("AWS infrastructure creation command completed successfully")
            stdout = result.stdout.decode("utf-8") if result.stdout else ""
            stderr = result.stderr.decode("utf-8") if result.stderr else ""
            if stdout:
                logger.info(f"hypershift create infra stdout:\n{stdout}")
            if stderr:
                logger.warning(f"hypershift create infra stderr:\n{stderr}")
        except CommandFailed as e:
            logger.error("Failed to create AWS infrastructure")
            self._log_cmd_output(e)
            raise
        except subprocess.TimeoutExpired as e:
            logger.error(f"hypershift create infra aws timed out after {timeout}s")
            self._log_cmd_output(e)
            raise CommandFailed(
                f"hypershift create infra aws timed out after {timeout}s"
            )

        # Verify output file was created
        if not os.path.exists(self.output_infra_file):
            raise CommandFailed(
                f"Infrastructure output file was not created: {self.output_infra_file}"
            )

        logger.info(f"AWS infrastructure output file created: {self.output_infra_file}")

        # Verify infrastructure exists by checking the output file content
        try:
            with open(self.output_infra_file, "r") as f:
                infra_data = json.load(f)
                logger.info(
                    f"AWS infrastructure created successfully:\n"
                    f"  Infra ID: {self.infra_id}\n"
                    f"  Output file: {self.output_infra_file}\n"
                    f"  Infrastructure details: {json.dumps(infra_data, indent=2)}"
                )
        except (json.JSONDecodeError, IOError) as e:
            logger.warning(f"Could not read/parse infra output file: {e}")

        return self.output_infra_file

    def _reconstruct_infra_output(self, existing_vpcs):
        """
        Reconstruct the infrastructure output JSON file from existing AWS resources.

        Queries Route53 for public/private/local hosted zones by cluster name and
        base domain, and reads the VPC CIDR from the existing VPC. Writes the
        reconstructed data to self.output_infra_file and populates instance attributes.

        If Route53 zones are missing the infrastructure is considered incomplete
        (partial creation from a prior failed run) and a RuntimeError is raised
        with instructions to clean up before retrying.

        Args:
            existing_vpcs (list): List of VPC dicts returned by describe_vpcs.

        Raises:
            RuntimeError: If Route53 zones are missing (partial infra state).
        """
        zone_name = f"{self.name}.{self.base_domain}."
        logger.info(f"Querying Route53 for hosted zones with name '{zone_name}'")

        r53 = self.route53_client
        paginator = r53.get_paginator("list_hosted_zones")
        public_zone_id = None
        private_zone_id = None
        local_zone_id = None

        for page in paginator.paginate():
            for zone in page["HostedZones"]:
                if zone["Name"] != zone_name:
                    continue
                zone_id = zone["Id"].split("/")[-1]
                if zone["Config"]["PrivateZone"]:
                    tags_resp = r53.list_tags_for_resource(
                        ResourceType="hostedzone", ResourceId=zone_id
                    )
                    tags = {
                        t["Key"]: t["Value"]
                        for t in tags_resp["ResourceTagSet"]["Tags"]
                    }
                    if tags.get("Name", "").endswith("-local"):
                        local_zone_id = zone_id
                    else:
                        private_zone_id = zone_id
                else:
                    public_zone_id = zone_id

        if not public_zone_id or not private_zone_id:
            vpc_id = (
                existing_vpcs[0].get("VpcId", "unknown") if existing_vpcs else "unknown"
            )
            raise RuntimeError(
                f"Partial infrastructure detected for cluster '{self.name}': "
                f"VPC '{vpc_id}' (tag: kubernetes.io/cluster/{self.infra_id}=owned) exists "
                f"but Route53 hosted zones for '{zone_name}' are missing. "
                f"This is a leftover from a previous failed run. "
                f"Delete the VPC and its associated resources, then retry."
            )

        vpc_cidr = existing_vpcs[0].get("CidrBlock") if existing_vpcs else None

        logger.info(
            f"Reconstructed infra data: infraID={self.infra_id}, "
            f"publicZoneID={public_zone_id}, privateZoneID={private_zone_id}, "
            f"localZoneID={local_zone_id}, machineCIDR={vpc_cidr}"
        )

        infra_data = {
            "infraID": self.infra_id,
            "publicZoneID": public_zone_id,
            "privateZoneID": private_zone_id,
            "localZoneID": local_zone_id,
            "machineCIDR": vpc_cidr,
        }

        os.makedirs(os.path.dirname(self.output_infra_file), exist_ok=True)
        with open(self.output_infra_file, "w") as f:
            json.dump(infra_data, f, indent=2)
        logger.info(
            f"Reconstructed infrastructure output written to {self.output_infra_file}"
        )

        self.read_infra_output()

    def get_vpc_from_existing_infra(self, infra_id=None):
        """
        Check for existing VPCs with the tag corresponding to the infrastructure ID.

        Args:
            infra_id (str): Optional infrastructure ID to check for. If not provided, uses self.infra_id.

        Returns:
            list: List of existing VPCs matching the infrastructure tag. Empty if none found.
        """

        if not infra_id:
            infra_id = self.infra_id

        vpcs = self.ec2_client.describe_vpcs(
            Filters=[
                {
                    "Name": "tag:kubernetes.io/cluster/" + infra_id,
                    "Values": ["owned"],
                }
            ]
        )
        existing_vpcs = vpcs.get("Vpcs", [])
        return existing_vpcs

    def read_infra_output(self):
        """
        Read the infrastructure output file and extract zone IDs and machine CIDR.

        Reads the JSON output file created by 'hypershift create infra aws' and
        assigns the relevant values to instance attributes:
        - self.infra_id from 'infraID'
        - self.public_zone_id from 'publicZoneID'
        - self.private_zone_id from 'privateZoneID'
        - self.local_zone_id from 'localZoneID'
        - self.infra_machine_cidr from 'machineCIDR'

        Returns:
            dict: The parsed infrastructure output data

        Raises:
            FileNotFoundError: If output_infra_file does not exist
            ValueError: If output_infra_file is not set
            json.JSONDecodeError: If the file is not valid JSON
        """
        if not self.output_infra_file:
            raise ValueError(
                "output_infra_file not set. Call create_aws_infra() first."
            )

        if not os.path.exists(self.output_infra_file):
            raise FileNotFoundError(
                f"Infrastructure output file not found: {self.output_infra_file}"
            )

        logger.info(f"Reading infrastructure output from: {self.output_infra_file}")

        try:
            with open(self.output_infra_file, "r") as f:
                infra_data = json.load(f)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse infrastructure output file: {e}")
            raise

        # Extract and assign zone IDs, machine CIDR, and infra ID
        self.infra_id = infra_data.get("infraID")
        self.public_zone_id = infra_data.get("publicZoneID")
        self.private_zone_id = infra_data.get("privateZoneID")
        self.local_zone_id = infra_data.get("localZoneID")
        self.infra_machine_cidr = infra_data.get("machineCIDR")

        logger.info(
            f"Extracted infrastructure configuration:\n"
            f"  Infra ID: {self.infra_id}\n"
            f"  Public Zone ID: {self.public_zone_id}\n"
            f"  Private Zone ID: {self.private_zone_id}\n"
            f"  Local Zone ID: {self.local_zone_id}\n"
            f"  Machine CIDR: {self.infra_machine_cidr}"
        )

        return infra_data

    def create_aws_iam(self, timeout=1800):
        """
        Create AWS IAM resources for HyperShift hosted cluster.

        Executes 'hypershift create iam aws' command to create the necessary
        IAM resources (roles, policies, etc.) for the hosted cluster.

        Equivalent to:
            hypershift create iam aws --infra-id $INFRA_ID \\
                --sts-creds $STS_CREDENTIALS \\
                --role-arn $ROLE_ARN \\
                --oidc-storage-provider-s3-bucket-name $OIDC_BUCKET_NAME \\
                --oidc-storage-provider-s3-region $OIDC_BUCKET_REGION \\
                --region $REGION \\
                --public-zone-id $PUBLIC_ZONE_ID \\
                --private-zone-id $PRIVATE_ZONE_ID \\
                --local-zone-id $LOCAL_ZONE_ID \\
                --output-file $OUTPUT_IAM_FILE

        Args:
            timeout (int): Timeout in seconds for the IAM creation command.
                Default is 1800 (30 minutes).

        Returns:
            str: Path to the output IAM file if successful

        Raises:
            ValueError: If required parameters are missing
            CommandFailed: If the IAM creation fails
        """
        logger.info(f"Creating AWS IAM resources for cluster '{self.name}'")

        # Validate required parameters
        if not self.infra_id:
            raise ValueError("infra_id not set. Call create_aws_infra() first.")

        if not self.sts_credentials_file:
            raise ValueError(
                "STS credentials file not set. Call retrieve_sts_session_token() first."
            )

        if not self.validate_sts_credentials_not_expired():
            raise ValueError(
                "STS credentials are expired or invalid. "
                "Call retrieve_sts_session_token() to get new credentials."
            )

        if not self.role_arn:
            raise ValueError("Role ARN not set. Call create_deployer_iam_role() first.")

        if not self.oidc_bucket_name:
            raise ValueError(
                "OIDC bucket name not set. Ensure self.oidc_bucket_name is configured."
            )

        if not self.oidc_bucket_region:
            raise ValueError(
                "OIDC bucket region not set. Ensure self.oidc_bucket_region is configured."
            )

        if (
            not self.public_zone_id
            or not self.private_zone_id
            or not self.local_zone_id
        ):
            raise ValueError(
                "Zone IDs not set. Call read_infra_output() first to extract zone IDs."
            )

        if not self.aws_hcp_files_dir:
            self._create_aws_hcp_files_dir()

        # Set output IAM file path
        self.output_iam_file = os.path.join(
            self.aws_hcp_files_dir, f"{self.name}-iam-output.json"
        )

        # TODO: remove this workaround once hypershift create iam properly creates
        #  the OIDC discovery documents in the S3 bucket
        #
        # # CRITICAL: Create OIDC documents BEFORE running hypershift create iam
        # # This ensures documents exist when AWS IAM OIDC provider is registered
        # issuer_url = f"https://{self.oidc_bucket_name}.s3.{self.oidc_bucket_region}.amazonaws.com/{self.infra_id}"
        # logger.info(
        #     "Pre-creating OIDC discovery documents before IAM creation "
        #     "(required for OIDC provider registration)"
        # )
        # if not self._create_oidc_discovery_documents(issuer_url):
        #     logger.warning(
        #         "Failed to pre-create OIDC documents. "
        #         "Will retry validation after IAM creation."
        #     )
        # else:
        #     logger.info("✅ OIDC documents pre-created successfully")

        # Build the hypershift create iam aws command
        cmd = (
            f"{self.hypershift_binary_path} create iam aws "
            f"--infra-id {self.infra_id} "
            f"--sts-creds {self.sts_credentials_file} "
            f"--role-arn {self.role_arn} "
            f"--oidc-storage-provider-s3-bucket-name {self.oidc_bucket_name} "
            f"--oidc-storage-provider-s3-region {self.oidc_bucket_region} "
            f"--region {self.aws_region} "
            f"--public-zone-id {self.public_zone_id} "
            f"--private-zone-id {self.private_zone_id} "
            f"--local-zone-id {self.local_zone_id} "
            f"--output-file {self.output_iam_file}"
        )

        logger.debug(f"Executing hypershift create iam aws command: {cmd}")

        try:
            result = exec_cmd(cmd, timeout=timeout)
            logger.info("AWS IAM creation command completed successfully")
            stdout = result.stdout.decode("utf-8") if result.stdout else ""
            stderr = result.stderr.decode("utf-8") if result.stderr else ""
            if stdout:
                logger.info(f"hypershift create iam stdout:\n{stdout}")
            if stderr:
                logger.warning(f"hypershift create iam stderr:\n{stderr}")
        except CommandFailed as e:
            logger.error("Failed to create AWS IAM resources")
            self._log_cmd_output(e)
            raise
        except subprocess.TimeoutExpired as e:
            logger.error(f"hypershift create iam aws timed out after {timeout}s")
            self._log_cmd_output(e)
            raise CommandFailed(f"hypershift create iam aws timed out after {timeout}s")

        # Verify output file was created
        if not os.path.exists(self.output_iam_file):
            raise CommandFailed(
                f"IAM output file was not created: {self.output_iam_file}"
            )

        logger.info(f"AWS IAM output file created: {self.output_iam_file}")

        # Verify IAM resources exist by checking the output file content
        try:
            with open(self.output_iam_file, "r") as f:
                iam_data = json.load(f)
                issuer_url = iam_data.get("issuerURL", "")
                logger.info(
                    f"AWS IAM resources created successfully:\n"
                    f"  Infra ID: {self.infra_id}\n"
                    f"  Issuer URL: {issuer_url}\n"
                    f"  Output file: {self.output_iam_file}\n"
                    f"  IAM details: {json.dumps(iam_data, indent=2)[:500]}..."
                )

                # Validate OIDC discovery document is accessible
                if issuer_url:
                    logger.info("Validating OIDC discovery document accessibility...")
                    if not self._validate_and_create_oidc_docs(issuer_url):
                        logger.warning(
                            "OIDC discovery document validation failed. "
                            "Cluster may fail to authenticate."
                        )

        except (json.JSONDecodeError, IOError) as e:
            logger.warning(f"Could not read/parse IAM output file: {e}")

        return self.output_iam_file

    def _create_oidc_discovery_documents(self, issuer_url):
        """
        Manually create and upload OIDC discovery documents to S3.

        This is a fallback for when hypershift create iam doesn't upload them.

        Args:
            issuer_url (str): The OIDC issuer URL

        Returns:
            bool: True if successful, False otherwise
        """
        logger.info(f"Manually creating OIDC discovery documents for: {issuer_url}")

        # Extract bucket and path from issuer URL
        # Format: https://bucket-name.s3.region.amazonaws.com/infra-id
        import re

        match = re.match(
            r"https://([^.]+)\.s3\.([^.]+)\.amazonaws\.com/(.+)", issuer_url
        )
        if not match:
            logger.error(f"Could not parse issuer URL: {issuer_url}")
            return False

        bucket_name = match.group(1)
        region = match.group(2)
        infra_id = match.group(3)

        logger.info(
            f"Parsed: bucket={bucket_name}, region={region}, infra_id={infra_id}"
        )

        # Create OIDC configuration
        oidc_config = {
            "issuer": issuer_url,
            "jwks_uri": f"{issuer_url}/.well-known/jwks.json",
            "response_types_supported": ["id_token"],
            "subject_types_supported": ["public"],
            "id_token_signing_alg_values_supported": ["RS256"],
        }

        # Create JWKS (empty - will be populated by hypershift operator)
        jwks = {"keys": []}

        try:
            # Upload openid-configuration
            config_key = f"{infra_id}/.well-known/openid-configuration"
            logger.info(
                f"Uploading openid-configuration to s3://{bucket_name}/{config_key}"
            )
            self.s3_client.put_object(
                Bucket=bucket_name,
                Key=config_key,
                Body=json.dumps(oidc_config, indent=2).encode("utf-8"),
                ContentType="application/json",
            )
            logger.info("✅ Uploaded openid-configuration")

            # Upload jwks.json
            jwks_key = f"{infra_id}/.well-known/jwks.json"
            logger.info(f"Uploading jwks.json to s3://{bucket_name}/{jwks_key}")
            self.s3_client.put_object(
                Bucket=bucket_name,
                Key=jwks_key,
                Body=json.dumps(jwks, indent=2).encode("utf-8"),
                ContentType="application/json",
            )
            logger.info("✅ Uploaded jwks.json")
            logger.info("✅ Successfully created and uploaded OIDC discovery documents")
            return True

        except Exception as e:
            logger.error(f"Failed to upload OIDC discovery documents: {e}")
            return False

    def _validate_and_create_oidc_docs(self, issuer_url, max_retries=5, retry_delay=10):
        """
        Validate that OIDC discovery document is accessible, create if missing.

        Args:
            issuer_url (str): The OIDC issuer URL
            max_retries (int): Maximum number of retry attempts
            retry_delay (int): Seconds to wait between retries

        Returns:
            bool: True if accessible or successfully created, False otherwise
        """
        from urllib.request import urlopen
        from urllib.error import HTTPError

        discovery_url = f"{issuer_url}/.well-known/openid-configuration"
        logger.info(f"Checking OIDC discovery document: {discovery_url}")

        # Try to access the document
        for attempt in range(1, max_retries + 1):
            try:
                with urlopen(discovery_url, timeout=10) as response:
                    if response.status == 200:
                        content = response.read().decode("utf-8")
                        discovery_doc = json.loads(content)
                        if "issuer" in discovery_doc:
                            logger.info(
                                f"✅ OIDC discovery document is accessible (attempt {attempt}/{max_retries})"
                            )
                            logger.info(f"   Issuer: {discovery_doc['issuer']}")
                            return True
            except HTTPError as e:
                if e.code == 403 or e.code == 404:
                    logger.warning(
                        f"   OIDC discovery document not found (HTTP {e.code}) "
                        f"(attempt {attempt}/{max_retries})"
                    )
                    if attempt == 1:
                        # On first 403/404, try to create the documents
                        logger.info("Attempting to create OIDC documents manually...")
                        if self._create_oidc_discovery_documents(issuer_url):
                            logger.info("Waiting 5 seconds for S3 propagation...")
                            time.sleep(5)
                            continue  # Retry immediately after creation
                else:
                    logger.warning(f"   HTTP Error {e.code}: {e.reason}")
            except Exception as e:
                logger.warning(f"   Error: {e}")

            if attempt < max_retries:
                logger.info(f"   Waiting {retry_delay} seconds before retry...")
                time.sleep(retry_delay)

        logger.error("❌ OIDC discovery document is NOT accessible after all attempts!")
        logger.error(f"   URL: {discovery_url}")
        logger.error("   This will cause ValidAWSIdentityProvider: WebIdentityErr")
        return False

    def deploy_ocp(self, **kwargs) -> str:
        """
        Deploy AWS HCP cluster with EC2 workers.

        This method orchestrates the complete AWS HCP cluster deployment including:
        1. Validation of AWS prerequisites
        2. Creation of AWS credentials secret
        3. HCP cluster creation via hcp CLI
        4. Waiting for EC2 workers to become ready

        Args:
            **kwargs: Additional arguments (reserved for future use)

        Returns:
            str: Name of the hosted cluster if successful, empty string if failed

        """

        # Get node pool configuration
        nodepool_replicas = self._get_nodepool_replicas()

        # Get availability policies
        cp_availability_policy = self._get_cp_availability_policy()
        infra_availability_policy = self._get_infra_availability_policy()

        # Get disable default sources setting
        disable_default_sources = self._get_disable_default_sources()

        # Get generate SSH setting
        generate_ssh = self._get_generate_ssh()

        # Check if cluster already exists
        if self.name in get_hosted_cluster_names():
            logger.info(f"AWS HCP cluster '{self.name}' already exists")
            return self.name

        log_step(f"Validating AWS prerequisites for cluster '{self.name}'")
        if not self.validate_aws_prerequisites():
            logger.error("AWS prerequisites validation failed")
            return ""

        release_image = self.compute_target_release_image(upgrade_scenario=False)

        log_step(
            f"Creating AWS HCP cluster '{self.name}' with {nodepool_replicas} workers"
        )
        cluster_name = self.create_aws_hcp_cluster(
            nodepool_replicas=nodepool_replicas,
            release_image=release_image,
            worker_instance_type=self.worker_instance_type,
            cp_availability_policy=cp_availability_policy,
            infra_availability_policy=infra_availability_policy,
            disable_default_sources=disable_default_sources,
            generate_ssh=generate_ssh,
        )

        if not cluster_name:
            logger.error(f"Failed to create AWS HCP cluster '{self.name}'")
            return ""

        logger.info(f"Successfully deployed AWS HCP cluster '{self.name}'")
        return cluster_name

    def deploy_dependencies(
        self,
        deploy_acm_hub=False,
        deploy_mce=False,
        download_hcp_binary=False,
        deploy_cnv=False,
        deploy_metallb=False,
        deploy_hyperconverged=False,
        deploy_hypershift_oidc=True,
        create_deployer_iam_role=True,
    ):
        """
        Deploy dependencies for AWS HCP cluster.

        AWS HCP clusters don't require CNV, MetalLB, or HyperConverged since
        workers run as EC2 instances, not as VMs on the management cluster.

        Args:
            deploy_acm_hub (bool): Deploy ACM hub (mutually exclusive with MCE)
            deploy_mce (bool): Deploy MCE (mutually exclusive with ACM)
            download_hcp_binary (bool): Download HCP binary
            deploy_cnv (bool): Ignored for AWS (not needed)
            deploy_metallb (bool): Ignored for AWS (not needed)
            deploy_hyperconverged (bool): Ignored for AWS (not needed)
            deploy_hypershift_oidc (bool): Setup S3 bucket for HyperShift OIDC provider and
                create secret with bucket info. Default True (required for create_aws_iam).
            create_deployer_iam_role (bool): Create IAM role for deployer. Default True
                (required for create_aws_infra and create_aws_iam). Set to False only if
                role_arn is pre-configured.
        """
        logger.info(
            f"Deploying dependencies for AWS HCP cluster '{self.name}': "
            f"deploy_acm_hub={deploy_acm_hub}, deploy_mce={deploy_mce}, "
            f"download_hcp_binary={download_hcp_binary}"
        )

        if deploy_cnv or deploy_metallb or deploy_hyperconverged:
            logger.warning(
                "CNV, MetalLB, and HyperConverged are not required for AWS HCP clusters "
                "(workers run as EC2 instances). Skipping these installations."
            )

        if deploy_acm_hub and deploy_mce:
            raise UnexpectedDeploymentConfiguration(
                "Conflict: Both 'deploy_acm_hub' and 'deploy_mce' are enabled. Choose one."
            )

        initial_default_sc = helpers.get_default_storage_class()
        logger.info(f"Initial default StorageClass: {initial_default_sc}")
        if initial_default_sc != constants.CEPHBLOCKPOOL_SC:
            logger.info(
                f"Changing the default StorageClass to {constants.CEPHBLOCKPOOL_SC}"
            )
            try:
                helpers.change_default_storageclass(scname=constants.CEPHBLOCKPOOL_SC)
            except CommandFailed as e:
                logger.error(f"Failed to change default StorageClass: {e}")

        if deploy_acm_hub:
            self.deploy_acm_hub()
        elif deploy_mce:
            self.deploy_mce()
            self.enable_hypershift_preview()

        self.ensure_hcp_binaries(download_hcp_binary=download_hcp_binary)

        log_step("Saving IDMS mirrors list to file for image-content-sources")
        self.save_mirrors_list_to_file()

        if deploy_hypershift_oidc:
            log_step("Setting up S3 bucket for HyperShift OIDC provider")
            # Check if a shared OIDC bucket is configured
            cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
            shared_bucket = cluster_config.get("oidc_bucket_name")
            if shared_bucket:
                logger.info(f"Using shared OIDC bucket: {shared_bucket}")
                self.setup_hypershift_oidc(bucket_name=shared_bucket)
            else:
                logger.info("Creating cluster-specific OIDC bucket")
                self.setup_hypershift_oidc()
        else:
            # If not deploying OIDC, check if configuration is pre-set
            cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
            self.oidc_bucket_name = cluster_config.get("oidc_bucket_name")
            self.oidc_bucket_region = cluster_config.get(
                "oidc_bucket_region", self.aws_region
            )
            if self.oidc_bucket_name:
                logger.info(
                    f"Using pre-configured OIDC bucket: {self.oidc_bucket_name} "
                    f"in region {self.oidc_bucket_region}"
                )
            else:
                # Try to discover existing OIDC bucket from the cluster secret
                secret_name = constants.HCP_OIDC_S3_SECRET
                secret_ns = cluster_config.get("oidc_secret_namespace", "local-cluster")
                secret_obj = OCP(
                    kind="secret",
                    namespace=secret_ns,
                    resource_name=secret_name,
                )
                if secret_obj.is_exist():
                    secret_data = secret_obj.get()
                    encoded = secret_data.get("data", {})
                    self.oidc_bucket_name = base64.b64decode(
                        encoded.get("bucket", "")
                    ).decode()
                    self.oidc_bucket_region = (
                        base64.b64decode(encoded.get("region", "")).decode()
                        or self.aws_region
                    )
                    logger.info(
                        f"Discovered existing OIDC bucket from secret "
                        f"'{secret_name}': {self.oidc_bucket_name} "
                        f"in region {self.oidc_bucket_region}"
                    )

        if create_deployer_iam_role:
            log_step(
                "Setting up IAM role for a deployer to create AWS infrastructure for hosted cluster"
            )
            role_result = self.create_deployer_iam_role(
                role_name=constants.HCP_DEPLOYER_IAM_ROLE,
                policy_name=constants.HCP_DEPLOYER_IAM_POLICY,
            )
            self.role_arn = role_result["role_arn"]
        else:
            # Try to discover existing IAM role
            if not self.role_arn:
                try:
                    existing_role = self.iam_client.get_role(
                        RoleName=constants.HCP_DEPLOYER_IAM_ROLE
                    )
                    self.role_arn = existing_role["Role"]["Arn"]
                    logger.info(
                        f"Discovered existing deployer IAM role: " f"{self.role_arn}"
                    )
                except ClientError:
                    pass

        log_step("Creating AWS infrastructure for the hosted cluster")

        if not self.role_arn:
            raise ValueError(
                "role_arn is not set. Either call with create_deployer_iam_role=True "
                "or pre-configure self.role_arn before calling deploy_dependencies()."
            )

        if not self.oidc_bucket_name or not self.oidc_bucket_region:
            raise ValueError(
                "OIDC bucket configuration is missing. Either call with "
                "deploy_hypershift_oidc=True or pre-configure self.oidc_bucket_name "
                "and self.oidc_bucket_region before calling deploy_dependencies()."
            )

        logger.info(
            f"OIDC Configuration validated:\n"
            f"  Bucket Name: {self.oidc_bucket_name}\n"
            f"  Bucket Region: {self.oidc_bucket_region}"
        )

        self.retrieve_sts_session_token_via_cli()
        logger.info(
            "Waiting 30 seconds to ensure STS credentials are available before proceeding..."
        )
        time.sleep(30)
        self.create_aws_infra()
        self.read_infra_output()
        logger.info(
            "Waiting 30 seconds to ensure AWS infrastructure is fully available before proceeding "
            "to IAM creation..."
        )
        time.sleep(30)
        self.create_aws_iam()

    def validate_aws_prerequisites(self):
        """
        Validate AWS prerequisites before cluster deployment.

        Checks:
        - AWS credentials are available
        - Base domain is configured
        - AWS region is valid
        - VPC exists (if specified)
        - Subnets are available (if specified)

        Returns:
            bool: True if all prerequisites are met, False otherwise
        """
        logger.info(f"Validating AWS prerequisites for cluster '{self.name}'")

        if not self.base_domain:
            logger.error(
                f"Base domain not configured for cluster '{self.name}'. "
                "Set 'base_domain' in ENV_DATA.clusters.<cluster_name>"
            )
            return False

        if not self.aws_region:
            logger.error(f"AWS region not configured for cluster '{self.name}'")
            return False

        logger.info("AWS prerequisites validation passed")
        return True

    def create_aws_hcp_cluster(
        self,
        nodepool_replicas,
        release_image,
        worker_instance_type,
        cp_availability_policy=constants.AVAILABILITY_POLICY_SINGLE,
        infra_availability_policy=constants.AVAILABILITY_POLICY_SINGLE,
        disable_default_sources=True,
        generate_ssh=True,
    ):
        """
        Create AWS HCP cluster using the hypershift CLI.

        Executes the 'hypershift create cluster aws' command with appropriate parameters
        to create a hosted control plane cluster with EC2 worker nodes.

        This method assumes the following functions have already been called:
        - retrieve_sts_session_token() - creates self.sts_credentials_file
        - create_aws_infra() - creates self.output_infra_file and self.vpc_cidr
        - read_infra_output() - populates zone IDs and infra_id
        - create_aws_iam() - creates self.output_iam_file

        Args:
            nodepool_replicas (int): Number of worker nodes
            release_image (str): The OCP release image for the cluster. If none, command will run without
            --release-image flag and default will be used.
            worker_instance_type (str): AWS EC2 instance type (e.g., "m5.xlarge")
            cp_availability_policy (str): Control plane availability policy
                (default: constants.AVAILABILITY_POLICY_HA)
            infra_availability_policy (str): Infrastructure availability policy
                (default: constants.AVAILABILITY_POLICY_HA)
            disable_default_sources (bool): Disable default operator sources (default: True)
            generate_ssh (bool): Generate SSH key for node access (default: True)

        Returns:
            str: Cluster name if successful, empty string if failed
        """
        # timeout is stretched due to AWS EC2 capacity/provisioning delays
        nodes_creation_timeout = 100 * 60

        logger.info(
            f"Creating AWS HCP cluster '{self.name}' with release image: {release_image}"
        )

        # Validate required parameters that should have been set by prerequisite functions
        if not self.sts_credentials_file:
            raise ValueError(
                "STS credentials file not set. Call retrieve_sts_session_token() first."
            )

        if not self.output_infra_file:
            raise ValueError(
                "Infrastructure output file not set. Call create_aws_infra() first."
            )

        if not self.output_iam_file:
            raise ValueError("IAM output file not set. Call create_aws_iam() first.")

        if not self.role_arn:
            raise ValueError("Role ARN not set. Call create_deployer_iam_role() first.")

        if not self.infra_id:
            raise ValueError("Infra ID not set. Call read_infra_output() first.")

        if not self.vpc_cidr:
            raise ValueError(
                "VPC CIDR not set. Should be set during create_aws_infra()."
            )

        cmd_parts = [
            f"{self.hypershift_binary_path} create cluster aws",
            f"--region {self.aws_region}",
            f"--infra-id {self.infra_id}",
            f"--name {self.name}",
            f"--sts-creds {self.sts_credentials_file}",
            f"--role-arn {self.role_arn}",
            f"--infra-json {self.output_infra_file}",
            f"--iam-json {self.output_iam_file}",
            f"--instance-type {worker_instance_type}",
            f"--node-pool-replicas {nodepool_replicas}",
            f"--vpc-cidr {self.vpc_cidr}",
        ]

        if not release_image:
            logger.warning(
                "Release image not set. Call retrieve_sts_session_token() first."
            )
        else:
            cmd_parts.append(f"--release-image {release_image}")

        pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
        if os.path.exists(pull_secret_path):
            cmd_parts.append(f"--pull-secret {pull_secret_path}")
        else:
            raise FileNotFoundError(
                f"Pull secret file not found at expected path: {pull_secret_path}"
            )

        if (
            cp_availability_policy
            and cp_availability_policy in constants.AVAILABILITY_POLICIES
        ):
            cmd_parts.append(
                f"--control-plane-availability-policy {cp_availability_policy}"
            )
            logger.info(f"Control plane availability policy: {cp_availability_policy}")
        else:
            logger.warning(
                f"Control plane availability policy '{cp_availability_policy}' is not valid. "
                f"Valid values are: {constants.AVAILABILITY_POLICIES}. Skipping flag."
            )

        # Add infrastructure availability policy
        if (
            infra_availability_policy
            and infra_availability_policy in constants.AVAILABILITY_POLICIES
        ):
            cmd_parts.append(f"--infra-availability-policy {infra_availability_policy}")
            logger.info(
                f"Infrastructure availability policy: {infra_availability_policy}"
            )
        else:
            logger.warning(
                f"Infrastructure availability policy '{infra_availability_policy}' is not valid. "
                f"Valid values are: {constants.AVAILABILITY_POLICIES}. Skipping flag."
            )

        if disable_default_sources:
            cmd_parts.append("--olm-disable-default-sources")
            logger.info("OLM default sources will be disabled")

        if generate_ssh:
            cmd_parts.append("--generate-ssh")
            logger.info("SSH key generation enabled for cluster nodes")

        if hasattr(self, "idms_mirrors_path") and os.path.exists(
            self.idms_mirrors_path
        ):
            if os.path.getsize(self.idms_mirrors_path) > 0:
                cmd_parts.append(f"--image-content-sources {self.idms_mirrors_path}")
                logger.info(
                    f"Using image content sources from: {self.idms_mirrors_path}"
                )

        # Add --wait flag as the last parameter to wait for cluster to be ready
        cmd_parts.append("--wait")
        # set command timeout to just under 45 minutes to allow for cluster creation
        # to complete without hitting the timeout
        cmd_parts.append(f"--timeout {44}m")

        cmd = " ".join(cmd_parts)

        logger.info(
            f"Executing hypershift create cluster aws command for cluster '{self.name}'"
        )
        logger.debug(f"Command: {cmd}")

        try:
            result = exec_cmd(cmd, timeout=2700)
            logger.info("Cluster creation command completed successfully")
            stdout = result.stdout.decode("utf-8") if result.stdout else ""
            stderr = result.stderr.decode("utf-8") if result.stderr else ""
            if stdout:
                logger.info(f"hypershift create cluster stdout:\n{stdout}")
            if stderr:
                logger.info(f"hypershift create cluster stderr:\n{stderr}")

            logger.info(f"Verifying HostedCluster '{self.name}' was created...")
            for sample in TimeoutSampler(
                timeout=nodes_creation_timeout, sleep=30, func=get_hosted_cluster_names
            ):
                if self.name in sample:
                    logger.info(f"HostedCluster '{self.name}' created successfully")
                    return self.name

            logger.error(
                f"HostedCluster '{self.name}' was not found after cluster creation"
            )
            return ""

        except CommandFailed as e:
            if "x509: certificate signed by unknown authority" in str(
                e
            ) and "hostedclusters.hypershift.openshift.io" in str(e):
                logger.warning(
                    "HyperShift webhook TLS error detected — applying CA bundle fix and retrying"
                )
                fix_hypershift_webhook_ca_bundle()
                exec_cmd(cmd, timeout=2700)
            else:
                logger.error(f"Failed to create AWS HCP cluster '{self.name}'")
                self._log_cmd_output(e)
                raise
            logger.error(f"Failed to create AWS HCP cluster '{self.name}'")
            self._log_cmd_output(e)
            raise
        except subprocess.TimeoutExpired as e:
            logger.error(
                f"hypershift create cluster aws timed out after 2700s "
                f"for '{self.name}'"
            )
            self._log_cmd_output(e)
            return ""
        except TimeoutExpiredError as e:
            logger.error(
                f"Timeout waiting for AWS HCP cluster '{self.name}' creation: {e}"
            )
            return ""

    def setup_hypershift_oidc(self, bucket_name=None):
        """
        Setup S3 bucket for HyperShift OIDC provider.

        Creates an S3 bucket with public read policy and a Kubernetes secret
        containing AWS credentials and bucket information needed for HyperShift
        OIDC provider functionality.

        Args:
            bucket_name (str, optional): Name of the S3 bucket to create.
                If not provided, defaults to "{cluster_name}-oidc-bucket".
                To reuse an existing shared bucket across clusters, pass the bucket name.

        Returns:
            bool: True if setup successful, False otherwise
        """
        # Allow configuration override for shared OIDC bucket
        cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
        configured_bucket_name = cluster_config.get("oidc_bucket_name")

        if not bucket_name:
            if configured_bucket_name:
                bucket_name = configured_bucket_name
                logger.info(f"Using configured OIDC bucket name: {bucket_name}")
            else:
                bucket_name = f"{self.name}-oidc-bucket"
                logger.info(f"Using default OIDC bucket naming: {bucket_name}")

        # Get namespace for the secret from config or use default
        secret_namespace = cluster_config.get("oidc_secret_namespace", "local-cluster")

        logger.info(
            f"Setting up S3 bucket '{bucket_name}' for HyperShift OIDC provider "
            f"in region '{self.aws_region}'"
        )

        try:
            result = self.create_s3_bucket_for_hypershift_oidc(
                bucket_name=bucket_name,
                region=self.aws_region,
                namespace=secret_namespace,
            )

            logger.info(
                f"HyperShift OIDC S3 bucket setup completed:\n"
                f"  Bucket: {result['bucket_name']}\n"
                f"  Region: {result['region']}\n"
                f"  ARN: {result['bucket_arn']}\n"
                f"  Secret: {result['secret_name']} (namespace: {result['namespace']})"
            )

            self.oidc_bucket_name = result["bucket_name"]
            self.oidc_bucket_arn = result["bucket_arn"]
            self.oidc_bucket_region = result["region"]
            self.oidc_secret_name = result["secret_name"]

            return True

        except Exception as e:
            logger.error(f"Failed to setup HyperShift OIDC S3 bucket: {e}")
            logger.error(traceback.format_exc())
            return False

    def create_s3_bucket_for_hypershift_oidc(
        self, bucket_name, region, namespace="local-cluster"
    ):
        """
        Create an S3 bucket for HyperShift OIDC provider with public read policy
        and create Kubernetes secret with bucket credentials.

        This function:

        1. Creates an S3 bucket in the specified region
        2. Applies a public read policy to allow OIDC discovery
        3. Creates a Kubernetes secret with AWS credentials and bucket info

        Args:
            bucket_name (str): Name of the S3 bucket to create
            region (str): AWS region where the bucket should be created
            namespace (str): Kubernetes namespace for the secret
                (default: "local-cluster")

        Returns:
            dict: Dictionary with bucket details:

                - ``bucket_name`` (str): Name of the bucket
                - ``region`` (str): AWS region of the bucket
                - ``bucket_arn`` (str): ARN of the bucket
                - ``location`` (str): URL location of the bucket
                - ``secret_name`` (str): Name of the Kubernetes secret
                - ``namespace`` (str): Kubernetes namespace of the secret

        Raises:
            ClientError: If bucket creation or policy application fails
            CommandFailed: If Kubernetes secret creation fails

        """
        logger.info(
            f"Creating S3 bucket '{bucket_name}' for HyperShift OIDC provider in region '{region}'"
        )
        aws_credentials_path = os.path.expanduser(config.DEPLOYMENT["aws_cred_path"])

        if not os.path.exists(aws_credentials_path):
            logger.warning(
                f"AWS credentials file not found at {aws_credentials_path}. "
                "Assuming credentials are available via environment or IAM role."
            )
            aws_credentials_path = None

        try:
            existing_buckets = self.list_buckets()
            if any(bucket["Name"] == bucket_name for bucket in existing_buckets):
                # Verify actual bucket region — it may differ from the
                # requested region if a previous deployment in another
                # region created it (S3 bucket names are globally unique).
                location_resp = self.s3_client.get_bucket_location(Bucket=bucket_name)
                actual_region = location_resp.get("LocationConstraint") or "us-east-1"
                if actual_region != region:
                    logger.warning(
                        f"Bucket '{bucket_name}' exists in '{actual_region}', "
                        f"not in requested '{region}'. Using actual region."
                    )
                    region = actual_region
                logger.info(
                    f"Bucket '{bucket_name}' already exists in region "
                    f"'{region}', reusing it"
                )
                bucket_location = f"http://{bucket_name}.s3.amazonaws.com/"
                bucket_arn = f"arn:aws:s3:::{bucket_name}"
            else:
                logger.info(f"Creating S3 bucket '{bucket_name}' in region '{region}'")
                try:
                    create_response = self.s3_client.create_bucket(
                        Bucket=bucket_name,
                        CreateBucketConfiguration={"LocationConstraint": region},
                    )

                    bucket_location = create_response.get("Location")
                    bucket_arn = f"arn:aws:s3:::{bucket_name}"
                    logger.info(
                        f"Bucket created successfully. Location: {bucket_location}, ARN: {bucket_arn}"
                    )

                except ClientError as e:
                    error_code = e.response.get("Error", {}).get("Code", "")
                    if error_code == "BucketAlreadyOwnedByYou":
                        logger.info(f"Bucket '{bucket_name}' already owned by you")
                        bucket_location = f"http://{bucket_name}.s3.amazonaws.com/"
                        bucket_arn = f"arn:aws:s3:::{bucket_name}"
                    else:
                        logger.error(f"Failed to create bucket: {e}")
                        raise

        except ClientError as e:
            logger.error(f"Error checking/creating bucket: {e}")
            raise

        bucket_policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": "*",
                    "Action": "s3:GetObject",
                    "Resource": f"{bucket_arn}/*",
                }
            ],
        }

        # Disable Block Public Access settings to allow public policy
        # This is required because AWS S3 buckets have Block Public Access enabled by default
        # which prevents applying any public policies. For HyperShift OIDC to work,
        # the bucket must be publicly accessible for OIDC discovery documents.
        try:
            logger.info(
                f"Disabling Block Public Access settings for bucket '{bucket_name}' "
                "to allow public OIDC discovery"
            )
            self.s3_client.put_public_access_block(
                Bucket=bucket_name,
                PublicAccessBlockConfiguration={
                    "BlockPublicAcls": False,
                    "IgnorePublicAcls": False,
                    "BlockPublicPolicy": False,  # Must be False to allow public bucket policies
                    "RestrictPublicBuckets": False,
                },
            )
            logger.info("Block Public Access settings disabled successfully")
        except ClientError as e:
            # Continue anyway - might already be disabled at account level or might succeed anyway
            logger.warning(f"Could not disable Block Public Access settings: {e}")
            logger.warning(
                "Continuing anyway - settings might already be disabled at account level"
            )

        try:
            logger.info(f"Applying public read policy to bucket '{bucket_name}'")
            self.s3_client.put_bucket_policy(
                Bucket=bucket_name, Policy=json.dumps(bucket_policy)
            )
            logger.info("Bucket policy applied successfully")

            response = self.s3_client.get_bucket_policy(Bucket=bucket_name)
            policy_str = response.get("Policy")
            if policy_str:
                policy_dict = json.loads(policy_str)
                logger.info(
                    f"Verified bucket policy: {json.dumps(policy_dict, indent=2)}"
                )
            else:
                logger.warning("Could not verify bucket policy")

        except ClientError as e:
            logger.error(f"Failed to apply bucket policy: {e}")
            raise

        secret_name = constants.HCP_OIDC_S3_SECRET
        logger.info(
            f"Creating Kubernetes secret '{secret_name}' in namespace '{namespace}'"
        )

        # Delete existing secret if it exists (might be from previous cluster)
        secret_obj = OCP(kind="secret", namespace=namespace, resource_name=secret_name)
        if secret_obj.is_exist():
            logger.info(f"Found existing secret '{secret_name}', deleting it")
            secret_obj.delete(resource_name=secret_name)
            logger.info(f"Deleted old secret '{secret_name}'")

        try:
            if aws_credentials_path:
                cmd = (
                    f"oc create secret generic {secret_name} "
                    f"--from-file=credentials={aws_credentials_path} "
                    f"--from-literal=bucket={bucket_name} "
                    f"--from-literal=region={region} "
                    f"-n {namespace}"
                )
            else:
                logger.warning(
                    "No credentials file provided. Creating secret with bucket info only. "
                    "Ensure AWS credentials are available via IAM role or environment."
                )
                cmd = (
                    f"oc create secret generic {secret_name} "
                    f"--from-literal=bucket={bucket_name} "
                    f"--from-literal=region={region} "
                    f"-n {namespace}"
                )

            logger.debug(f"Executing command: {cmd}")
            exec_cmd(cmd, shell=True)
            logger.info(
                f"Kubernetes secret '{secret_name}' created successfully in namespace '{namespace}'"
            )

        except CommandFailed as e:
            if "already exists" in str(e).lower():
                logger.info(
                    f"Secret '{secret_name}' already exists in namespace '{namespace}', skipping creation"
                )
            else:
                logger.error(f"Failed to create Kubernetes secret: {e}")
                raise

        result = {
            "bucket_name": bucket_name,
            "region": region,
            "bucket_arn": bucket_arn,
            "location": bucket_location,
            "secret_name": secret_name,
            "namespace": namespace,
        }

        logger.info(
            f"HyperShift OIDC S3 bucket setup completed successfully:\n{json.dumps(result, indent=2)}"
        )
        return result

    def _check_nodepool_ready(self):
        """
        Internal helper to check if NodePool is ready.

        Returns:
            bool: True if NodePool has all replicas ready, False otherwise
        """
        # TODO: Implement NodePool readiness check
        # Get NodePool for this cluster
        # Check .status.replicas == .status.readyReplicas
        return False

    def destroy_aws_hcp_cluster(self, timeout=1200):
        """
        Orchestrate the full destruction of an AWS HCP cluster and its resources.

        Runs the following steps in order:
        1. Destroy cluster via hypershift CLI
        2. Verify infrastructure is gone, fallback to hypershift destroy infra
        3. Manual VPC cleanup if infrastructure still exists
        4. Clean up IAM resources (roles, OIDC provider)
        5. Clean up S3 OIDC documents for this infra_id
        6. Delete stale OIDC providers for this cluster's OIDC bucket
        7. Clean up VPC peering routes from management cluster
        8. Clean up HostedCluster secrets from management cluster

        Args:
            timeout (int): Timeout in seconds for the hypershift destroy cluster command

        Returns:
            bool: True if all resources cleaned up, False if any remain
        """
        all_clean = True

        self._discover_hosted_cluster_config()
        self._discover_oidc_config()

        hypershift_cli_available = bool(self._ensure_hypershift_binary())
        sts_credentials_available = self._ensure_sts_credentials()

        if not self.role_arn:
            try:
                existing_role = self.iam_client.get_role(
                    RoleName=constants.HCP_DEPLOYER_IAM_ROLE
                )
                self.role_arn = existing_role["Role"]["Arn"]
                logger.info(f"Discovered deployer IAM role ARN: {self.role_arn}")
            except ClientError as e:
                logger.warning(f"Could not discover deployer IAM role: {e}")
                hypershift_cli_available = False

        # Remove VPC peering and cross-VPC security group rules early.
        # These create dependencies that cause hypershift destroy to loop
        # on DependencyViolation errors when deleting security groups.
        if not self._cleanup_vpc_peering():
            all_clean = False

        if hypershift_cli_available and sts_credentials_available:
            if not self._destroy_cluster_via_hypershift(timeout=timeout):
                all_clean = False

            if not self._verify_infra_destroyed(timeout=60, interval=15):
                if not self._terminate_cluster_ec2_instances():
                    all_clean = False

                if not self._destroy_infra_via_hypershift():
                    all_clean = False

                if not self._verify_infra_destroyed():
                    vpcs = self.get_vpc_from_existing_infra()
                    for vpc in vpcs:
                        if not self._cleanup_vpc_resources(vpc["VpcId"]):
                            all_clean = False
        else:
            logger.warning(
                "Hypershift CLI not available or STS creds or role ARN missing. "
                "Skipping CLI-based destroy, proceeding with manual cleanup."
            )
            if not self._terminate_cluster_ec2_instances():
                all_clean = False
            vpcs = self.get_vpc_from_existing_infra()
            for vpc in vpcs:
                if not self._cleanup_vpc_resources(vpc["VpcId"]):
                    all_clean = False

        if not self._cleanup_iam_resources():
            all_clean = False

        if not self._cleanup_s3_oidc_objects():
            all_clean = False

        if not self._cleanup_stale_oidc_providers():
            all_clean = False

        if not self._cleanup_hosted_cluster_secrets():
            all_clean = False

        if not self._cleanup_management_cluster_resources():
            all_clean = False

        verified = self._verify_destroy_complete()
        if not verified:
            all_clean = False

        if all_clean:
            logger.info(
                f"All AWS resources for cluster '{self.name}' cleaned up successfully"
            )
        else:
            if verified:
                logger.warning(
                    f"Cleanup of '{self.name}' had non-fatal errors during "
                    "intermediate steps, but final verification confirms all "
                    "critical resources are gone."
                )
            else:
                logger.warning(
                    f"Some AWS resources for cluster '{self.name}' may not "
                    "have been fully cleaned up. Check the logs above."
                )

        return verified

    @catch_exceptions(Exception)
    def _ensure_hypershift_binary(self):
        """
        Ensure hcp and hypershift binaries exist before destroying the cluster.

        The destroy flow may run in a different workspace than the deployment, so the binaries
        are downloaded when missing. On failure the destroy continues with the manual cleanup.

        Returns:
            bool: True if the hypershift binary is available, None if the check failed
        """
        self.ensure_hcp_binaries()
        return self.hypershift_binary_exists()

    @catch_exceptions(Exception)
    def _discover_hosted_cluster_config(self):
        """
        Discover infra ID and base domain from the live HostedCluster CR.

        Clusters not deployed by ocs-ci have no entry in ``ENV_DATA["clusters"]``,
        so ``self.infra_id`` and ``self.base_domain`` are taken from
        ``spec.infraID`` and ``spec.dns.baseDomain`` of the HostedCluster when it exists.
        On failure the existing values are kept.
        """
        hosted_cluster = OCP(
            kind=constants.HOSTED_CLUSTERS,
            namespace=get_hosted_cluster_namespace(self.name),
            resource_name=self.name,
        ).get()
        spec = hosted_cluster.get("spec", {})
        self.infra_id = spec.get("infraID") or self.infra_id
        self.base_domain = spec.get("dns", {}).get("baseDomain") or self.base_domain
        logger.info(
            f"Using infra_id '{self.infra_id}' and base_domain '{self.base_domain}' "
            f"from HostedCluster '{self.name}'"
        )

    def _discover_oidc_config(self):
        """
        Discover OIDC bucket configuration for cleanup.

        During destroy, ``deploy_dependencies()`` is not called, so
        ``oidc_bucket_name`` and ``oidc_bucket_region`` remain ``None``.
        This method discovers the OIDC bucket configuration using
        multiple strategies (in order):

        1. Cluster config (``ENV_DATA["clusters"][name]["oidc_bucket_name"]``)
        2. Kubernetes secret on management cluster
        3. Naming convention fallback: ``{name}-oidc-bucket``

        Sets ``self.oidc_bucket_name`` and ``self.oidc_bucket_region``.
        """
        if self.oidc_bucket_name and self.oidc_bucket_region:
            logger.info(
                f"OIDC config already set: bucket={self.oidc_bucket_name}, "
                f"region={self.oidc_bucket_region}"
            )
            return

        cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
        self.oidc_bucket_name = cluster_config.get("oidc_bucket_name")
        self.oidc_bucket_region = cluster_config.get(
            "oidc_bucket_region", self.aws_region
        )

        if self.oidc_bucket_name:
            logger.info(
                f"OIDC bucket from cluster config: {self.oidc_bucket_name} "
                f"in region {self.oidc_bucket_region}"
            )
            return

        try:
            secret_name = constants.HCP_OIDC_S3_SECRET
            secret_ns = cluster_config.get("oidc_secret_namespace", "local-cluster")
            secret_obj = OCP(
                kind="secret",
                namespace=secret_ns,
                resource_name=secret_name,
            )
            if secret_obj.is_exist():
                secret_data = secret_obj.get()
                encoded = secret_data.get("data", {})
                bucket = base64.b64decode(encoded.get("bucket", "")).decode()
                region = base64.b64decode(encoded.get("region", "")).decode()
                if bucket:
                    self.oidc_bucket_name = bucket
                    self.oidc_bucket_region = region or self.aws_region
                    logger.info(
                        f"OIDC bucket from K8s secret '{secret_name}': "
                        f"{self.oidc_bucket_name} in region {self.oidc_bucket_region}"
                    )
                    return
        except (CommandFailed, Exception) as e:
            logger.debug(f"Could not discover OIDC bucket from K8s secret: {e}")

        self.oidc_bucket_name = f"{self.name}-oidc-bucket"
        self.oidc_bucket_region = self.aws_region
        logger.info(
            f"Using OIDC bucket naming convention fallback: "
            f"{self.oidc_bucket_name} in region {self.oidc_bucket_region}"
        )

    def _ensure_sts_credentials(self):
        """
        Ensure STS credentials are available and not expired.

        Checks if STS credentials file exists and is valid. If missing or expired,
        attempts to refresh them via CLI.

        Returns:
            bool: True if valid STS credentials are available, False otherwise
        """
        try:
            if (
                self.sts_credentials_file
                and self.validate_sts_credentials_not_expired()
            ):
                return True
        except FileNotFoundError:
            logger.warning("STS credentials file not found, will attempt to refresh")
        except (ValueError, json.JSONDecodeError, OSError) as e:
            logger.warning(f"STS credentials validation failed: {e}")

        try:
            self.retrieve_sts_session_token_via_cli()
            return True
        except (CommandFailed, FileNotFoundError, OSError) as e:
            logger.error(f"Failed to refresh STS credentials: {e}")
            return False

    def _destroy_cluster_via_hypershift(self, timeout=1200):
        """
        Destroy AWS HCP cluster using the hypershift CLI.

        Runs ``hypershift destroy cluster aws`` which handles deleting the
        HostedCluster CR, waiting for finalizers, destroying AWS infrastructure,
        and deleting K8s secrets.

        Includes ``--infra-id`` and ``--base-domain`` so the command can
        proceed even if the HostedCluster CR is already gone.

        Uses ``--preserve-iam`` so IAM cleanup is handled separately.

        Args:
            timeout (int): Timeout in seconds for the command

        Returns:
            bool: True if command succeeded, False otherwise
        """
        logger.info(f"Destroying AWS HCP cluster '{self.name}' via hypershift CLI")

        cmd = (
            f"{self.hypershift_binary_path} destroy cluster aws "
            f"--name {self.name} "
            f"--infra-id {self.infra_id} "
            f"--base-domain {self.base_domain} "
            f"--region {self.aws_region} "
            f"--role-arn {self.role_arn} "
            f"--sts-creds {self.sts_credentials_file} "
            f"--preserve-iam"
        )

        try:
            result = exec_cmd(cmd, timeout=timeout)
            stdout = result.stdout.decode("utf-8") if result.stdout else ""
            stderr = result.stderr.decode("utf-8") if result.stderr else ""
            logger.info(
                f"Hypershift destroy cluster command completed for '{self.name}'"
            )
            if stdout:
                logger.info(f"stdout: {stdout}")
            if stderr:
                logger.info(f"stderr: {stderr}")
            return True
        except CommandFailed as e:
            logger.error(f"Hypershift destroy cluster command failed for '{self.name}'")
            self._log_cmd_output(e)
            return False
        except subprocess.TimeoutExpired as e:
            logger.error(
                f"Hypershift destroy cluster timed out after {timeout}s "
                f"for '{self.name}'"
            )
            self._log_cmd_output(e)
            return False
        except (FileNotFoundError, OSError) as e:
            logger.error(f"Hypershift binary not found for '{self.name}': {e}")
            return False

    @staticmethod
    def _log_cmd_output(exc):
        """
        Log stdout/stderr from a failed command exception.

        Args:
            exc: CommandFailed or subprocess.TimeoutExpired exception
        """
        stdout = getattr(exc, "stdout", None) or getattr(exc, "output", None)
        stderr = getattr(exc, "stderr", None)
        if stdout:
            if isinstance(stdout, bytes):
                stdout = stdout.decode("utf-8", errors="replace")
            logger.info(f"Command stdout:\n{stdout}")
        if stderr:
            if isinstance(stderr, bytes):
                stderr = stderr.decode("utf-8", errors="replace")
            logger.info(f"Command stderr:\n{stderr}")

    def _destroy_infra_via_hypershift(self, timeout=600):
        """
        Destroy AWS infrastructure using the hypershift CLI as a fallback.

        Runs ``hypershift destroy infra aws`` to clean up VPC, subnets,
        route tables, NAT gateways, etc.

        Args:
            timeout (int): Timeout in seconds for the command

        Returns:
            bool: True if command succeeded, False otherwise
        """
        logger.info(
            f"Running hypershift destroy infra aws for infra_id '{self.infra_id}'"
        )

        cmd = (
            f"{self.hypershift_binary_path} destroy infra aws "
            f"--infra-id {self.infra_id} "
            f"--sts-creds {self.sts_credentials_file} "
            f"--base-domain {self.base_domain} "
            f"--role-arn {self.role_arn} "
            f"--region {self.aws_region}"
        )

        try:
            result = exec_cmd(cmd, timeout=timeout)
            stdout = result.stdout.decode("utf-8") if result.stdout else ""
            stderr = result.stderr.decode("utf-8") if result.stderr else ""
            logger.info("Hypershift destroy infra command completed")
            if stdout:
                logger.info(f"stdout: {stdout}")
            if stderr:
                logger.info(f"stderr: {stderr}")
            return True
        except CommandFailed as e:
            logger.error("Hypershift destroy infra command failed")
            self._log_cmd_output(e)
            return False
        except subprocess.TimeoutExpired as e:
            logger.error(f"Hypershift destroy infra timed out after {timeout}s")
            self._log_cmd_output(e)
            return False
        except (FileNotFoundError, OSError) as e:
            logger.error(f"Hypershift binary not found: {e}")
            return False

    def _verify_infra_destroyed(self, timeout=300, interval=30):
        """
        Verify that AWS infrastructure (VPC) has been destroyed.

        Polls ``get_vpc_from_existing_infra()`` until no VPCs are found
        or timeout is reached.

        Args:
            timeout (int): Maximum time to wait in seconds
            interval (int): Polling interval in seconds

        Returns:
            bool: True if no VPC found (infra destroyed), False if VPC still exists
        """
        logger.info(
            f"Verifying infrastructure destroyed for infra_id '{self.infra_id}'"
        )

        try:
            for sample in TimeoutSampler(
                timeout=timeout,
                sleep=interval,
                func=self.get_vpc_from_existing_infra,
            ):
                if not sample:
                    logger.info(
                        f"No VPC found for infra_id '{self.infra_id}' — "
                        "infrastructure is destroyed"
                    )
                    return True
                logger.info(
                    f"VPC still exists for infra_id '{self.infra_id}', waiting..."
                )
        except TimeoutExpiredError:
            logger.warning(
                f"Timeout waiting for infrastructure to be destroyed "
                f"(infra_id: {self.infra_id})"
            )
            return False

    def _cleanup_vpc_resources(self, vpc_id):
        """
        Manually clean up all resources within a VPC using boto3.

        Deletes VPC child resources in the correct order:
        EC2 instances, VPC endpoints, NAT gateways, EIPs, internet
        gateways, ELBs, ENIs, security groups, subnets, VPC peering
        connections (with route cleanup on both sides), route tables,
        and finally the VPC itself.

        Args:
            vpc_id (str): VPC ID to clean up

        Returns:
            bool: True if VPC was deleted, False if any step failed
        """
        logger.info(f"Starting manual VPC cleanup for VPC {vpc_id}")
        success = True

        try:
            instances = self.ec2_client.describe_instances(
                Filters=[
                    {"Name": "vpc-id", "Values": [vpc_id]},
                    {
                        "Name": "instance-state-name",
                        "Values": [
                            "pending",
                            "running",
                            "stopping",
                            "stopped",
                        ],
                    },
                ]
            )
            instance_ids = [
                inst["InstanceId"]
                for res in instances.get("Reservations", [])
                for inst in res.get("Instances", [])
            ]
            if instance_ids:
                logger.info(
                    f"Terminating {len(instance_ids)} EC2 instance(s) "
                    f"in VPC {vpc_id}: {instance_ids}"
                )
                self.ec2_client.terminate_instances(InstanceIds=instance_ids)
                waiter = self.ec2_client.get_waiter("instance_terminated")
                logger.info("Waiting for EC2 instances to terminate...")
                waiter.wait(
                    InstanceIds=instance_ids,
                    WaiterConfig={"Delay": 15, "MaxAttempts": 40},
                )
                logger.info("All EC2 instances terminated")
            else:
                logger.info(f"No running EC2 instances in VPC {vpc_id}")
        except ClientError as e:
            logger.warning(f"Failed to terminate EC2 instances in {vpc_id}: {e}")
            success = False

        try:
            endpoints = self.ec2_client.describe_vpc_endpoints(
                Filters=[
                    {"Name": "vpc-id", "Values": [vpc_id]},
                    {
                        "Name": "vpc-endpoint-state",
                        "Values": [
                            "available",
                            "pending",
                            "pendingAcceptance",
                        ],
                    },
                ]
            ).get("VpcEndpoints", [])
            if endpoints:
                ep_ids = [ep["VpcEndpointId"] for ep in endpoints]
                logger.info(f"Deleting {len(ep_ids)} VPC endpoint(s): {ep_ids}")
                self.ec2_client.delete_vpc_endpoints(VpcEndpointIds=ep_ids)
                for sample in TimeoutSampler(
                    timeout=120,
                    sleep=10,
                    func=self._check_vpc_endpoints_deleted,
                    vpc_id=vpc_id,
                ):
                    if sample:
                        logger.info("All VPC endpoints deleted")
                        break
        except (ClientError, TimeoutExpiredError) as e:
            logger.warning(f"Issue with VPC endpoint cleanup for {vpc_id}: {e}")
            success = False

        nat_eip_alloc_ids = set()
        try:
            nat_gateways = self.ec2_client.describe_nat_gateways(
                Filters=[
                    {"Name": "vpc-id", "Values": [vpc_id]},
                    {
                        "Name": "state",
                        "Values": ["available", "pending", "deleting", "failed"],
                    },
                ]
            ).get("NatGateways", [])

            for ngw in nat_gateways:
                ngw_id = ngw["NatGatewayId"]
                for addr in ngw.get("NatGatewayAddresses", []):
                    if addr.get("AllocationId"):
                        nat_eip_alloc_ids.add(addr["AllocationId"])
                if ngw["State"] in ("available", "pending", "failed"):
                    try:
                        self.ec2_client.delete_nat_gateway(NatGatewayId=ngw_id)
                        logger.info(f"Initiated deletion of NAT gateway: {ngw_id}")
                    except ClientError as e:
                        logger.warning(f"Failed to delete NAT gateway {ngw_id}: {e}")
                        success = False

            if nat_gateways:
                logger.info("Waiting for NAT gateways to be deleted...")
                for sample in TimeoutSampler(
                    timeout=300,
                    sleep=15,
                    func=self._check_nat_gateways_deleted,
                    vpc_id=vpc_id,
                ):
                    if sample:
                        logger.info("All NAT gateways deleted")
                        break
        except (ClientError, TimeoutExpiredError) as e:
            logger.warning(f"Issue with NAT gateway cleanup for {vpc_id}: {e}")
            success = False

        try:
            addresses = self.ec2_client.describe_addresses(
                Filters=[
                    {
                        "Name": "tag:kubernetes.io/cluster/" + self.infra_id,
                        "Values": ["owned"],
                    }
                ]
            ).get("Addresses", [])
            for addr in addresses:
                nat_eip_alloc_ids.add(addr["AllocationId"])

            for alloc_id in nat_eip_alloc_ids:
                try:
                    addr_info = self.ec2_client.describe_addresses(
                        AllocationIds=[alloc_id]
                    ).get("Addresses", [])
                    if addr_info and addr_info[0].get("AssociationId"):
                        self.ec2_client.disassociate_address(
                            AssociationId=addr_info[0]["AssociationId"]
                        )
                    self.ec2_client.release_address(AllocationId=alloc_id)
                    logger.info(f"Released EIP: {alloc_id}")
                except ClientError as e:
                    error_code = e.response.get("Error", {}).get("Code", "")
                    if error_code == "InvalidAllocationID.NotFound":
                        logger.debug(f"EIP {alloc_id} already released")
                    else:
                        logger.warning(f"Failed to release EIP {alloc_id}: {e}")
                        success = False
        except ClientError as e:
            logger.warning(f"Failed to list EIPs for {self.infra_id}: {e}")
            success = False

        try:
            igws = self.ec2_client.describe_internet_gateways(
                Filters=[{"Name": "attachment.vpc-id", "Values": [vpc_id]}]
            ).get("InternetGateways", [])
            for igw in igws:
                igw_id = igw["InternetGatewayId"]
                try:
                    self.ec2_client.detach_internet_gateway(
                        InternetGatewayId=igw_id, VpcId=vpc_id
                    )
                    self.ec2_client.delete_internet_gateway(InternetGatewayId=igw_id)
                    logger.info(f"Detached and deleted internet gateway: {igw_id}")
                except ClientError as e:
                    logger.warning(f"Failed to delete internet gateway {igw_id}: {e}")
                    success = False
        except ClientError as e:
            logger.warning(f"Failed to list internet gateways for {vpc_id}: {e}")
            success = False

        try:
            nis = self.ec2_client.describe_network_interfaces(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("NetworkInterfaces", [])

            elb_names = set()
            for ni in nis:
                description = ni.get("Description", "")
                if description.startswith("ELB "):
                    elb_name = description.split(" ", 1)[1]
                    elb_names.add(elb_name)

            for elb_name in elb_names:
                try:
                    self.elb_client.delete_load_balancer(LoadBalancerName=elb_name)
                    logger.info(f"Deleted Classic ELB: {elb_name}")
                except ClientError as e:
                    logger.warning(f"Failed to delete Classic ELB {elb_name}: {e}")
                    success = False

            if elb_names:
                logger.info("Waiting for ELB network interfaces to be released...")
                time.sleep(15)

            for ni in nis:
                ni_id = ni["NetworkInterfaceId"]
                try:
                    if ni.get("Attachment", {}).get("AttachmentId"):
                        self.ec2_client.detach_network_interface(
                            AttachmentId=ni["Attachment"]["AttachmentId"],
                            Force=True,
                        )
                        time.sleep(5)
                    self.ec2_client.delete_network_interface(NetworkInterfaceId=ni_id)
                    logger.info(f"Deleted network interface: {ni_id}")
                except ClientError as e:
                    logger.warning(f"Failed to delete network interface {ni_id}: {e}")
                    success = False
        except ClientError as e:
            logger.warning(f"Failed to list network interfaces for {vpc_id}: {e}")
            success = False

        try:
            sgs = self.ec2_client.describe_security_groups(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("SecurityGroups", [])

            for sg in sgs:
                sg_id = sg["GroupId"]
                for perm in sg.get("IpPermissions", []):
                    sg_refs = [
                        pair
                        for pair in perm.get("UserIdGroupPairs", [])
                        if pair.get("GroupId") != sg_id
                    ]
                    if sg_refs:
                        try:
                            self.ec2_client.revoke_security_group_ingress(
                                GroupId=sg_id, IpPermissions=[perm]
                            )
                        except ClientError:
                            pass
                for perm in sg.get("IpPermissionsEgress", []):
                    sg_refs = [
                        pair
                        for pair in perm.get("UserIdGroupPairs", [])
                        if pair.get("GroupId") != sg_id
                    ]
                    if sg_refs:
                        try:
                            self.ec2_client.revoke_security_group_egress(
                                GroupId=sg_id, IpPermissions=[perm]
                            )
                        except ClientError:
                            pass

            for sg in sgs:
                if sg["GroupName"] == "default":
                    continue
                sg_id = sg["GroupId"]
                try:
                    self.ec2_client.delete_security_group(GroupId=sg_id)
                    logger.info(f"Deleted security group: {sg_id}")
                except ClientError as e:
                    logger.warning(f"Failed to delete security group {sg_id}: {e}")
                    success = False
        except ClientError as e:
            logger.warning(f"Failed to list security groups for {vpc_id}: {e}")
            success = False

        try:
            subnets = self.ec2_client.describe_subnets(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("Subnets", [])
            for subnet in subnets:
                subnet_id = subnet["SubnetId"]
                try:
                    self.ec2_client.delete_subnet(SubnetId=subnet_id)
                    logger.info(f"Deleted subnet: {subnet_id}")
                except ClientError as e:
                    logger.warning(f"Failed to delete subnet {subnet_id}: {e}")
                    success = False
        except ClientError as e:
            logger.warning(f"Failed to list subnets for {vpc_id}: {e}")
            success = False

        try:
            pcxs = self._find_all_vpc_peering_connections(vpc_id)
            for pcx in pcxs:
                pcx_id = pcx["VpcPeeringConnectionId"]
                requester_vpc = pcx.get("RequesterVpcInfo", {}).get("VpcId")
                accepter_vpc = pcx.get("AccepterVpcInfo", {}).get("VpcId")
                if requester_vpc == vpc_id:
                    peer_vpc_id = accepter_vpc
                else:
                    peer_vpc_id = requester_vpc

                self._delete_peering_routes_from_vpc(vpc_id, pcx_id)

                if peer_vpc_id:
                    client_cidr = (
                        pcx.get("RequesterVpcInfo", {}).get("CidrBlock")
                        if requester_vpc == vpc_id
                        else pcx.get("AccepterVpcInfo", {}).get("CidrBlock")
                    )
                    if client_cidr:
                        self._remove_peering_routes(peer_vpc_id, client_cidr)
                        self._remove_ceph_sg_rules(peer_vpc_id, client_cidr)

                try:
                    self.ec2_client.delete_vpc_peering_connection(
                        VpcPeeringConnectionId=pcx_id
                    )
                    logger.info(f"Deleted VPC peering connection: {pcx_id}")
                except ClientError as e:
                    logger.warning(
                        f"Failed to delete VPC peering connection " f"{pcx_id}: {e}"
                    )
                    success = False
        except ClientError as e:
            logger.warning(
                f"Failed to clean up VPC peering connections for " f"{vpc_id}: {e}"
            )
            success = False

        try:
            rts = self.ec2_client.describe_route_tables(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("RouteTables", [])
            for rt in rts:
                rt_id = rt["RouteTableId"]
                is_main = any(
                    assoc.get("Main", False) for assoc in rt.get("Associations", [])
                )

                for route in rt.get("Routes", []):
                    if route.get("GatewayId") == "local":
                        continue
                    dest_cidr = route.get("DestinationCidrBlock")
                    dest_prefix = route.get("DestinationPrefixListId")
                    if not dest_cidr and not dest_prefix:
                        continue
                    try:
                        delete_args = {"RouteTableId": rt_id}
                        if dest_cidr:
                            delete_args["DestinationCidrBlock"] = dest_cidr
                        else:
                            delete_args["DestinationPrefixListId"] = dest_prefix
                        self.ec2_client.delete_route(**delete_args)
                        dest_display = dest_cidr or dest_prefix
                        logger.info(
                            f"Deleted route {dest_display} from " f"route table {rt_id}"
                        )
                    except ClientError as e:
                        dest_display = dest_cidr or dest_prefix
                        logger.warning(
                            f"Failed to delete route {dest_display} "
                            f"from {rt_id}: {e}"
                        )

                if is_main:
                    continue
                try:
                    for assoc in rt.get("Associations", []):
                        if not assoc.get("Main", False):
                            self.ec2_client.disassociate_route_table(
                                AssociationId=assoc["RouteTableAssociationId"]
                            )
                    self.ec2_client.delete_route_table(RouteTableId=rt_id)
                    logger.info(f"Deleted route table: {rt_id}")
                except ClientError as e:
                    logger.warning(f"Failed to delete route table {rt_id}: {e}")
                    success = False
        except ClientError as e:
            logger.warning(f"Failed to list route tables for {vpc_id}: {e}")
            success = False

        try:
            self.ec2_client.delete_vpc(VpcId=vpc_id)
            logger.info(f"Deleted VPC: {vpc_id}")
        except ClientError as e:
            logger.error(f"Failed to delete VPC {vpc_id}: {e}")
            success = False

        return success

    def _check_nat_gateways_deleted(self, vpc_id):
        """
        Check if all NAT gateways in a VPC have been deleted.

        Args:
            vpc_id (str): VPC ID to check

        Returns:
            bool: True if no active/pending NAT gateways remain
        """
        nat_gateways = self.ec2_client.describe_nat_gateways(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "state", "Values": ["available", "pending", "deleting"]},
            ]
        ).get("NatGateways", [])
        return len(nat_gateways) == 0

    def _check_vpc_endpoints_deleted(self, vpc_id):
        """
        Check if all VPC endpoints in a VPC have been deleted.

        Args:
            vpc_id (str): VPC ID to check

        Returns:
            bool: True if no active/pending/deleting VPC endpoints remain
        """
        endpoints = self.ec2_client.describe_vpc_endpoints(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {
                    "Name": "vpc-endpoint-state",
                    "Values": ["available", "pending", "deleting"],
                },
            ]
        ).get("VpcEndpoints", [])
        return len(endpoints) == 0

    def _find_all_vpc_peering_connections(self, vpc_id):
        """
        Find all VPC peering connections where the given VPC is either
        the requester or the accepter.

        Args:
            vpc_id (str): VPC ID to search for

        Returns:
            list: List of VPC peering connection dicts
        """
        active_states = ["active", "pending-acceptance", "provisioning"]

        as_requester = self.ec2_client.describe_vpc_peering_connections(
            Filters=[
                {"Name": "requester-vpc-info.vpc-id", "Values": [vpc_id]},
                {"Name": "status-code", "Values": active_states},
            ]
        ).get("VpcPeeringConnections", [])

        as_accepter = self.ec2_client.describe_vpc_peering_connections(
            Filters=[
                {"Name": "accepter-vpc-info.vpc-id", "Values": [vpc_id]},
                {"Name": "status-code", "Values": active_states},
            ]
        ).get("VpcPeeringConnections", [])

        seen_ids = set()
        result = []
        for pcx in as_requester + as_accepter:
            pcx_id = pcx["VpcPeeringConnectionId"]
            if pcx_id not in seen_ids:
                seen_ids.add(pcx_id)
                result.append(pcx)

        logger.info(f"Found {len(result)} VPC peering connection(s) for VPC {vpc_id}")
        return result

    def _delete_peering_routes_from_vpc(self, vpc_id, pcx_id):
        """
        Delete all routes that target a specific VPC peering connection
        from all route tables in a VPC (including the main route table).

        Args:
            vpc_id (str): VPC ID containing the route tables
            pcx_id (str): Peering connection ID to remove routes for
        """
        logger.info(f"Deleting routes targeting peering {pcx_id} from VPC {vpc_id}")
        try:
            rts = self.ec2_client.describe_route_tables(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("RouteTables", [])

            for rt in rts:
                rt_id = rt["RouteTableId"]
                for route in rt.get("Routes", []):
                    if route.get("VpcPeeringConnectionId") == pcx_id:
                        dest = route.get("DestinationCidrBlock")
                        if dest:
                            try:
                                self.ec2_client.delete_route(
                                    RouteTableId=rt_id,
                                    DestinationCidrBlock=dest,
                                )
                                logger.info(
                                    f"Deleted peering route {dest} -> "
                                    f"{pcx_id} from {rt_id}"
                                )
                            except ClientError as e:
                                logger.warning(
                                    f"Failed to delete route {dest} "
                                    f"from {rt_id}: {e}"
                                )
        except ClientError as e:
            logger.warning(f"Failed to list route tables for VPC {vpc_id}: {e}")

    def _cleanup_iam_resources(self):
        """
        Clean up IAM resources created by ``hypershift create iam aws``.

        Finds all IAM roles prefixed with ``{infra_id}-``, detaches policies,
        removes from instance profiles, deletes instance profiles, and deletes
        the roles. Also deletes the OIDC provider for this infra_id.

        Returns:
            bool: True if all IAM resources cleaned up, False otherwise
        """
        logger.info(f"Cleaning up IAM resources for infra_id '{self.infra_id}'")
        success = True

        try:
            iam_roles = self.get_iam_roles(self.infra_id)
            logger.info(
                f"Found {len(iam_roles)} IAM roles with prefix '{self.infra_id}'"
            )

            for role_info in iam_roles:
                role_name = role_info["RoleName"]
                try:
                    attached_policies = self.get_attached_role_policies(role_name)
                    for policy in attached_policies:
                        try:
                            self.detach_role_policy(role_name, policy["PolicyArn"])
                        except ClientError as e:
                            logger.warning(
                                f"Failed to detach policy "
                                f"{policy['PolicyArn']} from {role_name}: {e}"
                            )
                            success = False

                    inline_policies = self.get_role_policies(role_name)
                    for policy_name in inline_policies:
                        try:
                            self.delete_role_policy(role_name, policy_name)
                        except ClientError as e:
                            logger.warning(
                                f"Failed to delete inline policy "
                                f"{policy_name} from {role_name}: {e}"
                            )
                            success = False

                    instance_profiles = self.get_instance_profiles_for_role(role_name)
                    for profile in instance_profiles:
                        profile_name = profile["InstanceProfileName"]
                        try:
                            self.remove_role_from_instance_profile(
                                role_name, profile_name
                            )
                        except ClientError as e:
                            logger.warning(
                                f"Failed to remove {role_name} from "
                                f"instance profile {profile_name}: {e}"
                            )
                            success = False
                        try:
                            self.iam_client.delete_instance_profile(
                                InstanceProfileName=profile_name
                            )
                            logger.info(f"Deleted instance profile: {profile_name}")
                        except ClientError as e:
                            logger.warning(
                                f"Failed to delete instance profile "
                                f"{profile_name}: {e}"
                            )
                            success = False

                    try:
                        self.delete_iam_role(role_name)
                    except ClientError as e:
                        logger.error(f"Failed to delete IAM role {role_name}: {e}")
                        success = False

                except (ClientError, CommandFailed) as e:
                    logger.error(f"Failed to clean up IAM role {role_name}: {e}")
                    success = False

        except (ClientError, KeyError) as e:
            logger.error(f"Failed to list IAM roles for '{self.infra_id}': {e}")
            success = False

        try:
            if self.oidc_bucket_name and self.oidc_bucket_region:
                provider_name = (
                    f"{self.oidc_bucket_name}.s3.{self.oidc_bucket_region}"
                    f".amazonaws.com/{self.infra_id}"
                )
                self.delete_oidc_provider(provider_name)
                logger.info(f"Deleted OIDC provider: {provider_name}")
            else:
                logger.warning(
                    "OIDC bucket name or region not set, skipping OIDC provider cleanup"
                )
        except ClientError as e:
            logger.warning(f"Failed to delete OIDC provider: {e}")
            success = False

        return success

    def _cleanup_stale_oidc_providers(self):
        """
        Delete all OIDC providers associated with this cluster's OIDC bucket.

        Each HCP deployment creates an OIDC provider with a URL like
        ``{bucket}.s3.{region}.amazonaws.com/{infra_id}``. When a deployment
        is aborted or destroyed without proper cleanup, stale providers
        accumulate in the AWS account. AWS enforces a hard limit of 100
        OIDC providers per account, and exceeding it blocks new deployments
        with ``LimitExceeded: Cannot exceed quota for
        OpenIdConnectProvidersPerAccount: 100``.

        This method finds and deletes all OIDC providers whose URL starts
        with this cluster's bucket prefix
        (``{oidc_bucket_name}.s3.{oidc_bucket_region}.amazonaws.com``).
        This is safe because the bucket name contains the cluster name,
        so only this cluster's providers are affected.

        Returns:
            bool: True if cleanup succeeded or was skipped, False on error.
        """
        if not self.oidc_bucket_name or not self.oidc_bucket_region:
            logger.debug(
                "OIDC bucket name or region not set, "
                "skipping stale OIDC provider cleanup"
            )
            return True

        url_prefix = (
            f"{self.oidc_bucket_name}.s3.{self.oidc_bucket_region}.amazonaws.com"
        )
        logger.info(f"Cleaning up all OIDC providers matching prefix '{url_prefix}'")
        try:
            self.cleanup_oidc_providers_by_prefix(url_prefix)
            return True
        except Exception as e:
            logger.warning(f"Stale OIDC provider cleanup failed: {e}")
            return False

    def _cleanup_s3_oidc_objects(self):
        """
        Clean up S3 OIDC bucket/objects for this cluster.

        For per-cluster OIDC buckets (named ``{name}-oidc-bucket``), deletes
        the entire bucket including all objects. For shared OIDC buckets,
        deletes only objects under the ``{infra_id}/`` prefix.

        Returns:
            bool: True if cleanup succeeded, False otherwise
        """
        logger.info(f"Cleaning up S3 OIDC objects for infra_id '{self.infra_id}'")

        if not self.oidc_bucket_name:
            logger.warning("OIDC bucket name not set, skipping S3 OIDC object cleanup")
            return True

        try:
            self.s3_client.head_bucket(Bucket=self.oidc_bucket_name)
        except ClientError:
            logger.info(
                f"OIDC bucket '{self.oidc_bucket_name}' does not exist, "
                "nothing to clean up"
            )
            return True

        success = True
        is_per_cluster_bucket = self.oidc_bucket_name == f"{self.name}-oidc-bucket"

        if is_per_cluster_bucket:
            try:
                logger.info(
                    f"Deleting per-cluster OIDC bucket '{self.oidc_bucket_name}' "
                    "and all its contents"
                )
                paginator = self.s3_client.get_paginator("list_objects_v2")
                for page in paginator.paginate(Bucket=self.oidc_bucket_name):
                    objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
                    if objects:
                        self.s3_client.delete_objects(
                            Bucket=self.oidc_bucket_name,
                            Delete={"Objects": objects},
                        )
                self.s3_client.delete_bucket(Bucket=self.oidc_bucket_name)
                logger.info(
                    f"Deleted per-cluster OIDC bucket '{self.oidc_bucket_name}'"
                )
            except ClientError as e:
                logger.error(
                    f"Failed to delete per-cluster OIDC bucket "
                    f"'{self.oidc_bucket_name}': {e}"
                )
                success = False
        else:
            prefix = f"{self.infra_id}/"
            try:
                paginator = self.s3_client.get_paginator("list_objects_v2")
                objects_to_delete = []

                for page in paginator.paginate(
                    Bucket=self.oidc_bucket_name, Prefix=prefix
                ):
                    for obj in page.get("Contents", []):
                        objects_to_delete.append({"Key": obj["Key"]})

                if not objects_to_delete:
                    logger.info(
                        f"No S3 objects found under prefix '{prefix}' "
                        f"in bucket '{self.oidc_bucket_name}'"
                    )
                    return True

                logger.info(
                    f"Deleting {len(objects_to_delete)} S3 objects from "
                    f"'{self.oidc_bucket_name}' with prefix '{prefix}'"
                )

                batch_size = 1000
                for i in range(0, len(objects_to_delete), batch_size):
                    batch = objects_to_delete[i : i + batch_size]
                    self.s3_client.delete_objects(
                        Bucket=self.oidc_bucket_name,
                        Delete={"Objects": batch},
                    )

                logger.info("S3 OIDC objects deleted successfully")

            except ClientError as e:
                logger.error(f"Failed to clean up S3 OIDC objects: {e}")
                success = False
            except (KeyError, ValueError) as e:
                logger.error(f"Unexpected error cleaning up S3 OIDC objects: {e}")
                success = False

        return success

    def _cleanup_vpc_peering(self):
        """
        Clean up VPC peering connection and related routes/security group rules
        between the client VPC and the management cluster VPC.

        Removes:
        - Ceph port ingress rules from management security group for the client CIDR
        - Route to client VPC CIDR from management route tables
        - The VPC peering connection itself

        Returns:
            bool: True if cleanup succeeded, False otherwise
        """
        logger.info(f"Cleaning up VPC peering for cluster '{self.name}'")
        success = True

        try:
            client_vpcs = self.get_vpc_from_existing_infra()
            if not client_vpcs:
                logger.info(
                    "Client VPC already deleted, looking for peering connections "
                    "by infra_id tag"
                )
                return self._cleanup_orphaned_peering_connections()

            client_vpc_id = client_vpcs[0]["VpcId"]
            client_vpc_cidr = client_vpcs[0].get("CidrBlock")

            mgmt_vpc_id = None
            try:
                mgmt_vpc_id = self.get_mgmt_vpc_id()
            except (ValueError, ClientError, CommandFailed) as e:
                logger.warning(f"Could not determine management VPC ID: {e}")

            peerings = self.ec2_client.describe_vpc_peering_connections(
                Filters=[
                    {
                        "Name": "requester-vpc-info.vpc-id",
                        "Values": [client_vpc_id],
                    },
                    {
                        "Name": "status-code",
                        "Values": [
                            "active",
                            "pending-acceptance",
                            "provisioning",
                        ],
                    },
                ]
            ).get("VpcPeeringConnections", [])

            if not peerings:
                logger.info("No active VPC peering connections found")
                return True

            for pcx in peerings:
                pcx_id = pcx["VpcPeeringConnectionId"]
                accepter_vpc_id = pcx.get("AccepterVpcInfo", {}).get("VpcId")

                if client_vpc_cidr and accepter_vpc_id:
                    self._remove_ceph_sg_rules(accepter_vpc_id, client_vpc_cidr)
                    self._remove_peering_routes(accepter_vpc_id, client_vpc_cidr)

                if mgmt_vpc_id and client_vpc_cidr:
                    self._remove_peering_routes(mgmt_vpc_id, client_vpc_cidr)

                try:
                    self.ec2_client.delete_vpc_peering_connection(
                        VpcPeeringConnectionId=pcx_id
                    )
                    logger.info(f"Deleted VPC peering connection: {pcx_id}")
                except ClientError as e:
                    logger.warning(
                        f"Failed to delete VPC peering connection {pcx_id}: {e}"
                    )
                    success = False

        except (ClientError, ValueError) as e:
            logger.error(f"Failed to clean up VPC peering: {e}")
            success = False

        return success

    def _cleanup_orphaned_peering_connections(self):
        """
        Clean up VPC peering connections that reference a deleted client VPC.

        Searches for peering connections tagged with the infra_id.

        Returns:
            bool: True if cleanup succeeded, False otherwise
        """
        success = True

        try:
            mgmt_vpc_id = self.get_mgmt_vpc_id()
            peerings = self.ec2_client.describe_vpc_peering_connections(
                Filters=[
                    {
                        "Name": "accepter-vpc-info.vpc-id",
                        "Values": [mgmt_vpc_id],
                    },
                    {
                        "Name": "status-code",
                        "Values": [
                            "active",
                            "pending-acceptance",
                        ],
                    },
                ]
            ).get("VpcPeeringConnections", [])

            for pcx in peerings:
                requester_vpc_id = pcx.get("RequesterVpcInfo", {}).get("VpcId")
                requester_cidr = pcx.get("RequesterVpcInfo", {}).get("CidrBlock")
                pcx_id = pcx["VpcPeeringConnectionId"]

                vpcs_for_requester = []
                try:
                    vpcs_for_requester = self.ec2_client.describe_vpcs(
                        VpcIds=[requester_vpc_id]
                    ).get("Vpcs", [])
                except ClientError:
                    pass

                if not vpcs_for_requester:
                    if requester_cidr:
                        self._remove_peering_routes(mgmt_vpc_id, requester_cidr)
                        self._remove_ceph_sg_rules(mgmt_vpc_id, requester_cidr)
                    try:
                        self.ec2_client.delete_vpc_peering_connection(
                            VpcPeeringConnectionId=pcx_id
                        )
                        logger.info(
                            f"Deleted orphaned VPC peering connection: {pcx_id}"
                        )
                    except ClientError as e:
                        logger.warning(
                            f"Failed to delete orphaned peering {pcx_id}: {e}"
                        )
                        success = False

        except (ValueError, ClientError, CommandFailed) as e:
            logger.warning(f"Could not clean up orphaned peering connections: {e}")

        return success

    def _remove_ceph_sg_rules(self, vpc_id, source_cidr):
        """
        Remove Ceph port ingress rules from security groups in a VPC for a given CIDR.

        Args:
            vpc_id (str): VPC ID containing the security groups
            source_cidr (str): CIDR block to revoke rules for
        """
        logger.info(
            f"Removing Ceph port SG rules for CIDR {source_cidr} from VPC {vpc_id}"
        )
        ports_config = [
            {
                "FromPort": constants.CEPH_MON_MSGR2_PORT,
                "ToPort": constants.CEPH_MON_MSGR2_PORT,
            },
            {
                "FromPort": constants.CEPH_MON_LEGACY_PORT,
                "ToPort": constants.CEPH_MON_LEGACY_PORT,
            },
            {
                "FromPort": constants.CEPH_EXPORTER_PORT,
                "ToPort": constants.CEPH_EXPORTER_PORT,
            },
            {
                "FromPort": constants.CEPH_OSD_PORT_MIN,
                "ToPort": constants.CEPH_OSD_PORT_MAX,
            },
        ]

        try:
            sgs = self.ec2_client.describe_security_groups(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("SecurityGroups", [])

            for sg in sgs:
                sg_id = sg["GroupId"]
                for port in ports_config:
                    try:
                        self.ec2_client.revoke_security_group_ingress(
                            GroupId=sg_id,
                            IpPermissions=[
                                {
                                    "IpProtocol": "tcp",
                                    "FromPort": port["FromPort"],
                                    "ToPort": port["ToPort"],
                                    "IpRanges": [{"CidrIp": source_cidr}],
                                }
                            ],
                        )
                        logger.debug(f"Revoked rule {port} from SG {sg_id}")
                    except ClientError as e:
                        error_code = e.response.get("Error", {}).get("Code", "")
                        if error_code == "InvalidPermission.NotFound":
                            continue
                        logger.warning(f"Failed to revoke SG rule from {sg_id}: {e}")
        except ClientError as e:
            logger.warning(f"Failed to list security groups for VPC {vpc_id}: {e}")

    def _remove_peering_routes(self, vpc_id, destination_cidr):
        """
        Remove routes for a given destination CIDR from all route tables in a VPC.

        Args:
            vpc_id (str): VPC ID
            destination_cidr (str): Destination CIDR to remove routes for
        """
        logger.info(f"Removing routes for CIDR {destination_cidr} from VPC {vpc_id}")
        try:
            rts = self.ec2_client.describe_route_tables(
                Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
            ).get("RouteTables", [])

            for rt in rts:
                rt_id = rt["RouteTableId"]
                for route in rt.get("Routes", []):
                    if route.get("DestinationCidrBlock") == destination_cidr:
                        try:
                            self.ec2_client.delete_route(
                                RouteTableId=rt_id,
                                DestinationCidrBlock=destination_cidr,
                            )
                            logger.info(
                                f"Deleted route {destination_cidr} from "
                                f"route table {rt_id}"
                            )
                        except ClientError as e:
                            logger.warning(f"Failed to delete route from {rt_id}: {e}")
        except ClientError as e:
            logger.warning(f"Failed to list route tables for VPC {vpc_id}: {e}")

    def _cleanup_hosted_cluster_secrets(self):
        """
        Clean up remaining HostedCluster secrets from the management cluster.

        Deletes secrets in the ``clusters`` namespace that are prefixed with
        the cluster name.

        Returns:
            bool: True if cleanup succeeded, False otherwise
        """
        logger.info(f"Cleaning up HostedCluster secrets for cluster '{self.name}'")
        success = True

        try:
            if self.name in get_hosted_cluster_names():
                logger.warning(
                    f"HostedCluster '{self.name}' still exists on management cluster"
                )
                success = False

            ocp_secrets = OCP(kind="secret", namespace="clusters")
            secrets = ocp_secrets.get()
            matching_secrets = [
                s
                for s in secrets.get("items", [])
                if s["metadata"]["name"].startswith(self.name)
            ]

            for secret in matching_secrets:
                secret_name = secret["metadata"]["name"]
                try:
                    ocp_secrets.delete(resource_name=secret_name)
                    logger.info(
                        f"Deleted secret '{secret_name}' from 'clusters' namespace"
                    )
                except CommandFailed as e:
                    logger.warning(f"Failed to delete secret '{secret_name}': {e}")
                    success = False

        except (CommandFailed, TimeoutExpiredError) as e:
            logger.warning(f"Failed to clean up HostedCluster secrets: {e}")
            success = False

        return success

    def _cleanup_management_cluster_resources(self):
        """
        Clean up OCP resources on the management cluster that may survive
        ``hypershift destroy cluster aws``.

        Deletes:
        - HostedCluster CR in the ``clusters`` namespace
        - NodePool CRs belonging to this cluster in the ``clusters`` namespace
        - The ``clusters-{name}`` control plane namespace

        Returns:
            bool: True if all resources cleaned up, False otherwise
        """
        logger.info(f"Cleaning up management cluster resources for '{self.name}'")
        success = True

        hc_ocp = OCP(
            kind=constants.HOSTED_CLUSTERS,
            namespace=get_hosted_cluster_namespace(self.name),
        )
        if hc_ocp.is_exist(resource_name=self.name):
            logger.warning(
                f"HostedCluster '{self.name}' still exists after destroy, "
                "deleting manually"
            )
            try:
                logger.info(
                    f"Attempting graceful delete of HostedCluster "
                    f"'{self.name}' (grace-period=180s)"
                )
                hc_ocp.exec_oc_cmd(
                    f"delete {constants.HOSTED_CLUSTERS} {self.name} "
                    f"--grace-period=180 --wait=true",
                    timeout=300,
                )
                logger.info(f"Gracefully deleted HostedCluster CR '{self.name}'")
            except CommandFailed as e:
                logger.warning(
                    f"Graceful delete failed for HostedCluster "
                    f"'{self.name}': {e}. Retrying with force delete."
                )
                try:
                    hc_ocp.delete(resource_name=self.name, wait=True, force=True)
                    logger.info(f"Force deleted HostedCluster CR '{self.name}'")
                except CommandFailed as e:
                    logger.error(f"Failed to force delete HostedCluster CR: {e}")
                    success = False

        np_ocp = OCP(
            kind="nodepools",
            namespace=get_hosted_cluster_namespace(self.name),
        )
        try:
            nodepools = np_ocp.get()
            for np_item in nodepools.get("items", []):
                np_name = np_item["metadata"]["name"]
                cluster_ref = np_item.get("spec", {}).get("clusterName", "")
                if np_name.startswith(self.name) or cluster_ref == self.name:
                    logger.info(f"Deleting NodePool '{np_name}'")
                    try:
                        np_ocp.delete(resource_name=np_name, wait=True, force=True)
                        logger.info(f"Deleted NodePool CR '{np_name}'")
                    except CommandFailed as e:
                        logger.error(f"Failed to delete NodePool '{np_name}': {e}")
                        success = False
        except CommandFailed as e:
            logger.warning(f"Failed to list NodePools: {e}")
            success = False

        cp_namespace = f"clusters-{self.name}"
        ns_ocp = OCP(kind="namespace")
        if ns_ocp.is_exist(resource_name=cp_namespace):
            logger.info(
                f"Control plane namespace '{cp_namespace}' still exists, " "deleting"
            )
            try:
                ns_ocp.delete(resource_name=cp_namespace, wait=True)
                logger.info(f"Deleted namespace '{cp_namespace}'")
            except CommandFailed as e:
                logger.error(f"Failed to delete namespace '{cp_namespace}': {e}")
                success = False

        return success

    def _verify_destroy_complete(self):
        """
        Final verification that all critical resources have been destroyed.

        Checks:
        - No VPC with the infra_id tag exists
        - No IAM roles with the infra_id prefix exist
        - HostedCluster CR is gone from the management cluster

        Returns:
            bool: True if all critical resources are confirmed gone
        """
        logger.info(f"Running final verification for cluster '{self.name}'")
        verified = True

        remaining_vpcs = self.get_vpc_from_existing_infra()
        if remaining_vpcs:
            vpc_ids = [v["VpcId"] for v in remaining_vpcs]
            logger.error(
                f"VPC(s) still exist for infra_id '{self.infra_id}': {vpc_ids}"
            )
            verified = False
        else:
            logger.info("Verified: no VPC remains")

        try:
            remaining_roles = self.get_iam_roles(self.infra_id)
            if remaining_roles:
                role_names = [r["RoleName"] for r in remaining_roles]
                logger.error(
                    f"IAM roles still exist with prefix '{self.infra_id}': "
                    f"{role_names}"
                )
                verified = False
            else:
                logger.info("Verified: no IAM roles remain")
        except (ClientError, KeyError) as e:
            logger.warning(f"Could not verify IAM roles: {e}")

        try:
            if self.name in get_hosted_cluster_names():
                logger.error(
                    f"HostedCluster '{self.name}' still exists on " "management cluster"
                )
                verified = False
            else:
                logger.info("Verified: HostedCluster CR is gone")
        except CommandFailed as e:
            logger.warning(f"Could not verify HostedCluster status: {e}")

        if verified:
            logger.info(
                f"Final verification passed: all critical resources for "
                f"'{self.name}' are confirmed destroyed"
            )

        return verified

    def _terminate_cluster_ec2_instances(self):
        """
        Terminate all EC2 instances belonging to this cluster's VPC.

        Finds the VPC by infra_id tag, discovers all running/pending/stopped
        instances, terminates them, and waits for termination to complete.

        This is called as the first step of destroy to ensure worker nodes
        are stopped before any infrastructure cleanup begins.

        Returns:
            bool: True if no instances remain, False on failure
        """
        logger.info(f"Terminating EC2 instances for cluster '{self.name}'")

        vpcs = self.get_vpc_from_existing_infra()
        if not vpcs:
            logger.info("No VPC found, no EC2 instances to terminate")
            return True

        success = True
        for vpc in vpcs:
            vpc_id = vpc["VpcId"]
            try:
                reservations = self.ec2_client.describe_instances(
                    Filters=[
                        {"Name": "vpc-id", "Values": [vpc_id]},
                        {
                            "Name": "instance-state-name",
                            "Values": [
                                "pending",
                                "running",
                                "stopping",
                                "stopped",
                            ],
                        },
                    ]
                ).get("Reservations", [])

                instance_ids = [
                    inst["InstanceId"]
                    for res in reservations
                    for inst in res.get("Instances", [])
                ]

                if not instance_ids:
                    logger.info(f"No running EC2 instances in VPC {vpc_id}")
                    continue

                logger.info(
                    f"Terminating {len(instance_ids)} EC2 instance(s) "
                    f"in VPC {vpc_id}: {instance_ids}"
                )
                self.ec2_client.terminate_instances(InstanceIds=instance_ids)
                waiter = self.ec2_client.get_waiter("instance_terminated")
                logger.info("Waiting for EC2 instances to terminate...")
                waiter.wait(
                    InstanceIds=instance_ids,
                    WaiterConfig={"Delay": 15, "MaxAttempts": 40},
                )
                logger.info(f"All EC2 instances terminated in VPC {vpc_id}")
            except ClientError as e:
                logger.error(
                    f"Failed to terminate EC2 instances in " f"VPC {vpc_id}: {e}"
                )
                success = False

        return success

    def _get_nodepool_replicas(self):
        """
        Get nodepool replicas from configuration.

        Returns:
            int: Number of worker node replicas
        """
        return (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("nodepool_replicas", defaults.HYPERSHIFT_NODEPOOL_REPLICAS_DEFAULT)
        )

    def _get_cp_availability_policy(self):
        """
        Get control plane availability policy from configuration.

        Returns:
            str: Availability policy (e.g., "HighlyAvailable" or "SingleReplica")
        """
        return (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("cp_availability_policy", constants.AVAILABILITY_POLICY_SINGLE)
        )

    def _get_infra_availability_policy(self):
        """
        Get infrastructure availability policy from configuration.

        Returns:
            str: Availability policy (e.g., "HighlyAvailable" or "SingleReplica")
        """
        return (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("infra_availability_policy", constants.AVAILABILITY_POLICY_SINGLE)
        )

    def _get_disable_default_sources(self):
        """
        Get disable_default_sources setting from configuration.

        Returns:
            bool: True if default sources should be disabled, False otherwise
        """
        return (
            config.ENV_DATA["clusters"]
            .get(self.name)
            .get("disable_default_sources", True)
        )

    def _get_generate_ssh(self):
        """
        Get generate_ssh setting from configuration.

        Returns:
            bool: True if SSH key should be generated, False otherwise
        """
        return config.ENV_DATA["clusters"].get(self.name).get("generate_ssh", True)

    def create_deployer_iam_role(
        self,
        role_name,
        policy_name,
        principal_arn=None,
        description="IAM role for HyperShift deployer",
    ):
        """
        Create an IAM role for a deployer with assume role policy and attach a custom policy.

        This function performs the following:

        1. Fetches the caller identity ARN (if principal_arn not provided)
        2. Creates an IAM role with an assume role policy that allows the principal to assume it
        3. Attaches an inline policy to the role
        4. Verifies the policy was attached correctly

        Equivalent to::

            aws iam create-role --role-name <role_name> --assume-role-policy-document <trust_policy>
            aws iam put-role-policy --role-name <role_name> --policy-name <policy_name> --policy-document <policy>

        Args:
            role_name (str): Name of the IAM role to create (e.g., "aws-agent-deployer-role")
            policy_name (str): Name of the inline policy to attach (e.g., "aws-agent-deployer-policy")
            principal_arn (str, optional): The ARN of the principal allowed to assume the role.
                If not provided, uses the caller's ARN from get_caller_identity_arn().
            description (str, optional): Description for the IAM role.

        Returns:
            dict: Dictionary containing role information with keys:

                - ``role_arn`` (str): ARN of the created role
                - ``role_name`` (str): Name of the role
                - ``policy_name`` (str): Name of the attached policy
                - ``principal_arn`` (str): ARN of the principal that can assume the role

        Raises:
            ClientError: If role creation or policy attachment fails

        """

        if not principal_arn:
            principal_arn = self.get_caller_identity_arn()
            logger.info(f"Using caller identity ARN as principal: {principal_arn}")

        # Expected assume role policy structure
        assume_role_policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"AWS": principal_arn},
                    "Action": "sts:AssumeRole",
                }
            ],
        }

        assume_role_policy_str = json.dumps(assume_role_policy)

        with open(constants.HCP_DEPLOYER_POLICY, "r") as f:
            policy_document = json.load(f)
        policy_document_str = json.dumps(policy_document)

        logger.info("Checking if IAM role already exists")
        try:
            existing_role = self.iam_client.get_role(RoleName=role_name)
            role_arn = existing_role["Role"]["Arn"]
            logger.info(
                f"IAM role '{role_name}' already exists with ARN: {role_arn}, checking policies"
            )

            existing_assume_policy = existing_role["Role"].get(
                "AssumeRolePolicyDocument", {}
            )

            def normalize_policy(policy):
                """Normalize policy for comparison"""
                if isinstance(policy, str):
                    policy = json.loads(policy)
                normalized = {
                    "Version": policy.get("Version", "2012-10-17"),
                    "Statement": sorted(
                        policy.get("Statement", []),
                        key=lambda x: json.dumps(x, sort_keys=True),
                    ),
                }
                return json.dumps(normalized, sort_keys=True)

            expected_normalized = normalize_policy(assume_role_policy)
            existing_normalized = normalize_policy(existing_assume_policy)

            if expected_normalized != existing_normalized:
                logger.warning(
                    f"Existing role '{role_name}' has different assume role policy. "
                    f"Expected principal: {principal_arn}"
                )
                logger.info("Updating assume role policy to match expected format")
                try:
                    self.iam_client.update_assume_role_policy(
                        RoleName=role_name,
                        PolicyDocument=assume_role_policy_str,
                    )
                    logger.info("Assume role policy updated successfully")
                    # Wait for IAM role trust policy update to propagate
                    # AWS IAM eventual consistency can take up to 30 seconds
                    propagation_delay = 30
                    logger.info(
                        f"Waiting {propagation_delay} seconds for IAM role trust policy update to propagate..."
                    )
                    time.sleep(propagation_delay)
                    logger.info("IAM role trust policy propagation wait completed")
                except ClientError as update_error:
                    logger.error(f"Failed to update assume role policy: {update_error}")
                    raise
            else:
                logger.info("Existing assume role policy matches expected format")

            # Check if policy with same name already exists
            try:
                self.iam_client.get_role_policy(
                    RoleName=role_name,
                    PolicyName=policy_name,
                )
                logger.info(
                    f"Policy '{policy_name}' already exists on role '{role_name}'. "
                    "Reusing existing role and policy."
                )

                result = {
                    "role_arn": role_arn,
                    "role_name": role_name,
                    "policy_name": policy_name,
                    "principal_arn": principal_arn,
                    "reused": True,
                }

                logger.info(
                    f"Reusing existing deployer IAM role:\n"
                    f"  Role ARN: {role_arn}\n"
                    f"  Role Name: {role_name}\n"
                    f"  Policy Name: {policy_name}\n"
                    f"  Principal ARN: {principal_arn}"
                )

                return result

            except ClientError as policy_error:
                if policy_error.response["Error"]["Code"] == "NoSuchEntity":
                    logger.info(
                        f"Role '{role_name}' exists but policy '{policy_name}' not found. "
                        "Will attach the policy."
                    )
                else:
                    raise

        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchEntity":
                logger.info(f"Creating IAM role: {role_name}")
                try:
                    create_response = self.iam_client.create_role(
                        RoleName=role_name,
                        AssumeRolePolicyDocument=assume_role_policy_str,
                        Description=description,
                    )
                    role_arn = create_response["Role"]["Arn"]
                    logger.info(f"IAM role created successfully. ARN: {role_arn}")
                    # Wait for IAM role trust policy to propagate before it can be assumed
                    # AWS IAM eventual consistency can take up to 30 seconds
                    propagation_delay = 30
                    logger.info(
                        f"Waiting {propagation_delay} seconds for IAM role trust policy to propagate..."
                    )
                    time.sleep(propagation_delay)
                    logger.info("IAM role trust policy propagation wait completed")
                except ClientError as create_error:
                    logger.error(
                        f"Failed to create IAM role '{role_name}': {create_error}"
                    )
                    raise
            else:
                logger.error(f"Error checking IAM role '{role_name}': {e}")
                raise

        logger.info(f"Attaching policy '{policy_name}' to role '{role_name}'")
        try:
            self.iam_client.put_role_policy(
                RoleName=role_name,
                PolicyName=policy_name,
                PolicyDocument=policy_document_str,
            )
            logger.info(
                f"Policy '{policy_name}' attached successfully to role '{role_name}'"
            )
        except ClientError as e:
            logger.error(
                f"Failed to attach policy '{policy_name}' to role '{role_name}': {e}"
            )
            raise

        try:
            logger.info(f"Verifying policy '{policy_name}' on role '{role_name}'")
            policy_response = self.iam_client.get_role_policy(
                RoleName=role_name,
                PolicyName=policy_name,
            )
            logger.info(
                f"Policy verification successful. Policy document: "
                f"{json.dumps(policy_response.get('PolicyDocument', {}), indent=2)}"
            )
        except ClientError as e:
            logger.warning(f"Could not verify policy attachment: {e}")

        result = {
            "role_arn": role_arn,
            "role_name": role_name,
            "policy_name": policy_name,
            "principal_arn": principal_arn,
        }

        logger.info(
            f"Deployer IAM role setup completed:\n"
            f"  Role ARN: {role_arn}\n"
            f"  Role Name: {role_name}\n"
            f"  Policy Name: {policy_name}\n"
            f"  Principal ARN: {principal_arn}"
        )

        return result

    def get_vpc_id_by_node_ip(self, node_ip):
        """
        Get VPC ID by looking up the EC2 instance with the given private IP.

        This method is useful for clusters that don't have kubernetes.io/cluster tags
        (like management clusters or external clusters).

        Args:
            node_ip (str): Private IP address of a node in the cluster

        Returns:
            str: VPC ID where the node resides

        Raises:
            ValueError: If no instance is found with the given IP
        """
        instance_id = self.get_instance_id_by_private_ip(node_ip)
        vpc_id = self.get_vpc_id_by_instance_id(instance_id)
        logger.info(f"Found VPC {vpc_id} for node with IP {node_ip}")
        return vpc_id

    def get_mgmt_vpc_id(self):
        """
        Get VPC ID for the management cluster using a node's private IP.

        This method is used for management clusters that don't have
        kubernetes.io/cluster infra tags. It retrieves a node's private IP
        from the cluster and uses it to find the VPC ID.

        Returns:
            str: VPC ID for the management cluster

        Raises:
            ValueError: If unable to get node IP or VPC ID
        """
        logger.info("Getting management cluster VPC ID via node IP")
        node_ip = self.get_node_private_ip()
        vpc_id = self.get_vpc_id_by_node_ip(node_ip)
        logger.info(f"Found management cluster VPC: {vpc_id} (via node IP {node_ip})")
        return vpc_id

    def get_vpc_id_for_cluster(self, cluster_name=None):
        """
        Get VPC ID for a cluster by looking up the infrastructure with kubernetes.io/cluster tag.

        Args:
            cluster_name (str): Name of the cluster. If not provided, uses self.name

        Returns:
            str: VPC ID for the cluster

        Raises:
            ValueError: If no VPC is found for the cluster
        """
        if not cluster_name:
            cluster_name = self.name

        infra_id = f"{cluster_name}-infra"
        vpcs = self.get_vpc_from_existing_infra(infra_id=infra_id)

        if not vpcs:
            raise ValueError(
                f"No VPC found for cluster '{cluster_name}' with infra-id '{infra_id}'"
            )

        vpc_id = vpcs[0]["VpcId"]
        logger.info(f"Found VPC {vpc_id} for cluster '{cluster_name}'")
        return vpc_id

    def get_vpc_cidr_by_vpc_id(self, vpc_id):
        """
        Get VPC CIDR block by VPC ID.

        Args:
            vpc_id (str): VPC ID

        Returns:
            str: CIDR block for the VPC
        """
        vpcs = self.ec2_client.describe_vpcs(VpcIds=[vpc_id])
        if not vpcs.get("Vpcs"):
            raise ValueError(f"No VPC found with ID '{vpc_id}'")

        cidr_block = vpcs["Vpcs"][0]["CidrBlock"]
        logger.info(f"VPC {vpc_id} has CIDR block: {cidr_block}")
        return cidr_block

    def get_instance_id_by_private_ip(self, private_ip):
        """
        Get EC2 instance ID by private IP address.

        Args:
            private_ip (str): Private IP address of the instance

        Returns:
            str: Instance ID
        """
        instances = self.ec2_client.describe_instances(
            Filters=[
                {
                    "Name": "private-ip-address",
                    "Values": [private_ip],
                }
            ]
        )

        reservations = instances.get("Reservations", [])
        if not reservations:
            raise ValueError(f"No instance found with private IP '{private_ip}'")

        instance_id = reservations[0]["Instances"][0]["InstanceId"]
        logger.info(f"Found instance {instance_id} for private IP {private_ip}")
        return instance_id

    def get_subnet_id_by_instance_id(self, instance_id):
        """
        Get subnet ID for an EC2 instance.

        Args:
            instance_id (str): EC2 instance ID

        Returns:
            str: Subnet ID
        """
        instances = self.ec2_client.describe_instances(InstanceIds=[instance_id])
        subnet_id = instances["Reservations"][0]["Instances"][0]["SubnetId"]
        logger.info(f"Instance {instance_id} is in subnet {subnet_id}")
        return subnet_id

    def get_route_table_id_by_subnet_id(self, subnet_id):
        """
        Get route table ID associated with a subnet.

        Args:
            subnet_id (str): Subnet ID

        Returns:
            str: Route table ID
        """
        route_tables = self.ec2_client.describe_route_tables(
            Filters=[
                {
                    "Name": "association.subnet-id",
                    "Values": [subnet_id],
                }
            ]
        )

        if not route_tables.get("RouteTables"):
            # Try to get the main route table for the VPC
            logger.warning(
                f"No explicit route table found for subnet {subnet_id}, looking for main route table"
            )
            subnet_info = self.ec2_client.describe_subnets(SubnetIds=[subnet_id])
            vpc_id = subnet_info["Subnets"][0]["VpcId"]
            route_tables = self.ec2_client.describe_route_tables(
                Filters=[
                    {"Name": "vpc-id", "Values": [vpc_id]},
                    {"Name": "association.main", "Values": ["true"]},
                ]
            )

        if not route_tables.get("RouteTables"):
            raise ValueError(f"No route table found for subnet '{subnet_id}'")

        rtb_id = route_tables["RouteTables"][0]["RouteTableId"]
        logger.info(f"Subnet {subnet_id} uses route table {rtb_id}")
        return rtb_id

    def get_security_group_id_by_instance_id(self, instance_id):
        """
        Get the first security group ID attached to an EC2 instance.

        Args:
            instance_id (str): EC2 instance ID

        Returns:
            str: Security group ID
        """
        instances = self.ec2_client.describe_instances(InstanceIds=[instance_id])
        security_groups = instances["Reservations"][0]["Instances"][0]["SecurityGroups"]

        if not security_groups:
            raise ValueError(f"No security groups found for instance '{instance_id}'")

        sg_id = security_groups[0]["GroupId"]
        logger.info(f"Instance {instance_id} has security group {sg_id}")
        return sg_id

    def _get_worker_node_sg(self, vpc_id):
        """
        Find the worker node security group in a VPC by name pattern.

        OCP IPI clusters create security groups with a ``*-node`` suffix for
        worker nodes and ``*-controlplane`` for masters. This method finds the
        worker node SG so that Ceph port rules are applied to the correct group.

        Args:
            vpc_id (str): VPC ID to search in.

        Returns:
            str: Security group ID for worker nodes.

        Raises:
            ValueError: If no matching security group is found.
        """
        sgs = self.ec2_client.describe_security_groups(
            Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]
        ).get("SecurityGroups", [])

        for sg in sgs:
            if sg["GroupName"].endswith("-node"):
                logger.info(
                    f"Found worker node SG '{sg['GroupId']}' "
                    f"({sg['GroupName']}) in VPC '{vpc_id}'"
                )
                return sg["GroupId"]

        raise ValueError(
            f"No worker node security group (*-node) found in VPC '{vpc_id}'. "
            f"Available SGs: {[s['GroupName'] for s in sgs]}"
        )

    def create_vpc_peering_connection(self, client_vpc_id, mgmt_vpc_id):
        """
        Create a VPC peering connection between two VPCs.

        Args:
            client_vpc_id (str): VPC ID of the client cluster
            mgmt_vpc_id (str): VPC ID of the management cluster

        Returns:
            str: VPC peering connection ID
        """
        logger.info(
            f"Creating VPC peering connection: {client_vpc_id} -> {mgmt_vpc_id}"
        )

        response = self.ec2_client.create_vpc_peering_connection(
            VpcId=client_vpc_id,
            PeerVpcId=mgmt_vpc_id,
        )

        pcx_id = response["VpcPeeringConnection"]["VpcPeeringConnectionId"]
        logger.info(f"Created VPC peering connection: {pcx_id}")
        return pcx_id

    def accept_vpc_peering_connection(self, pcx_id):
        """
        Accept a VPC peering connection.

        Args:
            pcx_id (str): VPC peering connection ID

        Returns:
            dict: Response from the accept call
        """
        logger.info(f"Accepting VPC peering connection: {pcx_id}")

        response = self.ec2_client.accept_vpc_peering_connection(
            VpcPeeringConnectionId=pcx_id
        )

        status = response["VpcPeeringConnection"]["Status"]["Code"]
        logger.info(f"VPC peering connection {pcx_id} status: {status}")
        return response

    def wait_for_vpc_peering_active(self, pcx_id, timeout=300, interval=10):
        """
        Wait for VPC peering connection to become active.

        Args:
            pcx_id (str): VPC peering connection ID
            timeout (int): Timeout in seconds
            interval (int): Polling interval in seconds

        Returns:
            bool: True if peering is active

        Raises:
            TimeoutExpiredError: If peering doesn't become active within timeout
        """
        logger.info(f"Waiting for VPC peering connection {pcx_id} to become active...")

        for _ in TimeoutSampler(timeout=timeout, sleep=interval, func=lambda: None):
            response = self.ec2_client.describe_vpc_peering_connections(
                VpcPeeringConnectionIds=[pcx_id]
            )
            status = response["VpcPeeringConnections"][0]["Status"]["Code"]
            logger.debug(f"VPC peering {pcx_id} status: {status}")

            if status == "active":
                logger.info(f"VPC peering connection {pcx_id} is now active")
                return True
            elif status in ["failed", "rejected", "deleted", "expired"]:
                raise ValueError(
                    f"VPC peering connection {pcx_id} is in terminal state: {status}"
                )

        raise TimeoutExpiredError(
            f"VPC peering {pcx_id} did not become active within {timeout}s"
        )

    def create_route_to_peering(self, route_table_id, destination_cidr, pcx_id):
        """
        Create a route in a route table to a VPC peering connection.

        Args:
            route_table_id (str): Route table ID
            destination_cidr (str): Destination CIDR block
            pcx_id (str): VPC peering connection ID

        Returns:
            bool: True if route was created successfully
        """
        logger.info(
            f"Creating route in {route_table_id}: {destination_cidr} -> {pcx_id}"
        )

        try:
            response = self.ec2_client.create_route(
                RouteTableId=route_table_id,
                DestinationCidrBlock=destination_cidr,
                VpcPeeringConnectionId=pcx_id,
            )
            success = response.get("Return", False)
            if success:
                logger.info(f"Route created successfully in {route_table_id}")
            else:
                logger.warning(f"Route creation returned False for {route_table_id}")
            return success
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "RouteAlreadyExists":
                logger.info(
                    f"Route to {destination_cidr} already exists in {route_table_id}"
                )
                return True
            raise

    def authorize_security_group_ingress_port(
        self, security_group_id, port, cidr, protocol="tcp"
    ):
        """
        Add an ingress rule to a security group for a specific port.

        Args:
            security_group_id (str): Security group ID
            port (int): Port number to allow
            cidr (str): Source CIDR block
            protocol (str): Protocol (default: tcp)

        Returns:
            dict: Response from the authorize call
        """
        logger.info(
            f"Adding ingress rule to {security_group_id}: port {port}, cidr {cidr}, protocol {protocol}"
        )

        try:
            response = self.ec2_client.authorize_security_group_ingress(
                GroupId=security_group_id,
                IpPermissions=[
                    {
                        "IpProtocol": protocol,
                        "FromPort": port,
                        "ToPort": port,
                        "IpRanges": [{"CidrIp": cidr}],
                    }
                ],
            )
            logger.info(f"Ingress rule added successfully to {security_group_id}")
            return response
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "InvalidPermission.Duplicate":
                logger.info(
                    f"Ingress rule for port {port} already exists in {security_group_id}"
                )
                return {"Return": True, "message": "Rule already exists"}
            raise

    def authorize_security_group_ingress_ports(
        self, security_group_id, ports_config, cidr
    ):
        """
        Add multiple ingress rules to a security group.

        Args:
            security_group_id (str): Security group ID
            ports_config (list): List of port configurations, each being:
                - int: Single port number
                - tuple: (from_port, to_port) for port range
                - dict: {"from_port": int, "to_port": int, "protocol": str}
            cidr (str): Source CIDR block

        Returns:
            dict: Response from the authorize call
        """
        logger.info(
            f"Adding multiple ingress rules to {security_group_id} from CIDR {cidr}"
        )

        ip_permissions = []
        for port_cfg in ports_config:
            if isinstance(port_cfg, int):
                ip_permissions.append(
                    {
                        "IpProtocol": "tcp",
                        "FromPort": port_cfg,
                        "ToPort": port_cfg,
                        "IpRanges": [{"CidrIp": cidr}],
                    }
                )
            elif isinstance(port_cfg, tuple):
                from_port, to_port = port_cfg
                ip_permissions.append(
                    {
                        "IpProtocol": "tcp",
                        "FromPort": from_port,
                        "ToPort": to_port,
                        "IpRanges": [{"CidrIp": cidr}],
                    }
                )
            elif isinstance(port_cfg, dict):
                ip_permissions.append(
                    {
                        "IpProtocol": port_cfg.get("protocol", "tcp"),
                        "FromPort": port_cfg["from_port"],
                        "ToPort": port_cfg["to_port"],
                        "IpRanges": [{"CidrIp": cidr}],
                    }
                )

        logger.info(
            f"Adding {len(ip_permissions)} ingress rules to {security_group_id}"
        )

        try:
            response = self.ec2_client.authorize_security_group_ingress(
                GroupId=security_group_id,
                IpPermissions=ip_permissions,
            )
            logger.info(f"Ingress rules added successfully to {security_group_id}")
            return response
        except ClientError as e:
            error_code = e.response.get("Error", {}).get("Code", "")
            if error_code == "InvalidPermission.Duplicate":
                logger.info(
                    f"Some ingress rules already exist in {security_group_id}, adding individually"
                )
                # Try adding rules individually
                results = []
                for perm in ip_permissions:
                    try:
                        result = self.ec2_client.authorize_security_group_ingress(
                            GroupId=security_group_id,
                            IpPermissions=[perm],
                        )
                        results.append(result)
                    except ClientError as inner_e:
                        if (
                            inner_e.response.get("Error", {}).get("Code")
                            == "InvalidPermission.Duplicate"
                        ):
                            logger.debug(f"Rule already exists: {perm}")
                        else:
                            raise
                return {"Return": True, "results": results}
            raise

    def setup_vpc_peering_and_routing(
        self,
        client_cluster_name,
        mgmt_cluster_name,
        client_instance_id=None,
        mgmt_instance_id=None,
    ):
        """
        Setup VPC peering and routing between client and management clusters.

        This method performs the complete VPC peering setup:
        1. Creates VPC peering connection between client and management VPCs
        2. Accepts the peering connection
        3. Creates routes in both VPCs to enable traffic flow
        4. Waits for the peering to become active

        Args:
            client_cluster_name (str): Name of the client cluster
            mgmt_cluster_name (str): Name of the management cluster
            client_instance_id (str): Optional - EC2 instance ID in client VPC (used to find route table)
            mgmt_instance_id (str): Optional - EC2 instance ID in management VPC (used to find route table)

        Returns:
            dict: Dictionary containing:
                - pcx_id: VPC peering connection ID
                - client_vpc_id: Client VPC ID
                - mgmt_vpc_id: Management VPC ID
                - client_vpc_cidr: Client VPC CIDR
                - mgmt_vpc_cidr: Management VPC CIDR
        """
        logger.info(
            f"Setting up VPC peering and routing between "
            f"client '{client_cluster_name}' and management '{mgmt_cluster_name}'"
        )

        # Get client VPC ID using infra tag
        client_vpc_id = self.get_vpc_id_for_cluster(client_cluster_name)

        # Get management VPC ID using node IP (mgmt clusters don't have infra tags)
        mgmt_vpc_id = self.get_mgmt_vpc_id()

        # Get VPC CIDRs
        client_vpc_cidr = self.get_vpc_cidr_by_vpc_id(client_vpc_id)
        mgmt_vpc_cidr = self.get_vpc_cidr_by_vpc_id(mgmt_vpc_id)

        logger.info(
            f"VPC Details:\n"
            f"  Client VPC: {client_vpc_id} ({client_vpc_cidr})\n"
            f"  Mgmt VPC: {mgmt_vpc_id} ({mgmt_vpc_cidr})"
        )

        # Check if peering already exists
        existing_peerings = self.ec2_client.describe_vpc_peering_connections(
            Filters=[
                {"Name": "requester-vpc-info.vpc-id", "Values": [client_vpc_id]},
                {"Name": "accepter-vpc-info.vpc-id", "Values": [mgmt_vpc_id]},
                {
                    "Name": "status-code",
                    "Values": ["active", "pending-acceptance", "provisioning"],
                },
            ]
        )

        if existing_peerings.get("VpcPeeringConnections"):
            pcx_id = existing_peerings["VpcPeeringConnections"][0][
                "VpcPeeringConnectionId"
            ]
            status = existing_peerings["VpcPeeringConnections"][0]["Status"]["Code"]
            logger.info(
                f"Found existing VPC peering connection: {pcx_id} (status: {status})"
            )
            if status == "pending-acceptance":
                self.accept_vpc_peering_connection(pcx_id)
        else:
            # Create VPC peering connection
            pcx_id = self.create_vpc_peering_connection(client_vpc_id, mgmt_vpc_id)
            # Accept the peering connection
            self.accept_vpc_peering_connection(pcx_id)

        # Wait for peering to be active
        self.wait_for_vpc_peering_active(pcx_id)

        # Setup routing - we need to find route tables for both VPCs
        # If instance IDs are provided, use them to find specific route tables
        # Otherwise, we'll try to find the main route tables

        if mgmt_instance_id:
            mgmt_subnet_id = self.get_subnet_id_by_instance_id(mgmt_instance_id)
            mgmt_rtb_id = self.get_route_table_id_by_subnet_id(mgmt_subnet_id)
        else:
            # Get main route table for management VPC
            mgmt_route_tables = self.ec2_client.describe_route_tables(
                Filters=[
                    {"Name": "vpc-id", "Values": [mgmt_vpc_id]},
                    {"Name": "association.main", "Values": ["true"]},
                ]
            )
            if not mgmt_route_tables.get("RouteTables"):
                raise ValueError(
                    f"No main route table found for management VPC {mgmt_vpc_id}"
                )
            mgmt_rtb_id = mgmt_route_tables["RouteTables"][0]["RouteTableId"]

        if client_instance_id:
            client_subnet_id = self.get_subnet_id_by_instance_id(client_instance_id)
            client_rtb_id = self.get_route_table_id_by_subnet_id(client_subnet_id)
        else:
            # Get main route table for client VPC
            client_route_tables = self.ec2_client.describe_route_tables(
                Filters=[
                    {"Name": "vpc-id", "Values": [client_vpc_id]},
                    {"Name": "association.main", "Values": ["true"]},
                ]
            )
            if not client_route_tables.get("RouteTables"):
                raise ValueError(
                    f"No main route table found for client VPC {client_vpc_id}"
                )
            client_rtb_id = client_route_tables["RouteTables"][0]["RouteTableId"]

        # Create routes in both directions
        # Management -> Client
        self.create_route_to_peering(mgmt_rtb_id, client_vpc_cidr, pcx_id)
        # Client -> Management
        self.create_route_to_peering(client_rtb_id, mgmt_vpc_cidr, pcx_id)

        result = {
            "pcx_id": pcx_id,
            "client_vpc_id": client_vpc_id,
            "mgmt_vpc_id": mgmt_vpc_id,
            "client_vpc_cidr": client_vpc_cidr,
            "mgmt_vpc_cidr": mgmt_vpc_cidr,
            "client_rtb_id": client_rtb_id,
            "mgmt_rtb_id": mgmt_rtb_id,
        }

        logger.info(
            f"VPC peering and routing setup completed:\n"
            f"  Peering Connection: {pcx_id}\n"
            f"  Client VPC: {client_vpc_id} ({client_vpc_cidr})\n"
            f"  Mgmt VPC: {mgmt_vpc_id} ({mgmt_vpc_cidr})\n"
            f"  Client Route Table: {client_rtb_id}\n"
            f"  Mgmt Route Table: {mgmt_rtb_id}"
        )

        return result

    def add_ceph_ports_to_security_group(
        self, security_group_id, source_cidr, nodeport=None
    ):
        """
        Add Ceph-related ports to a security group.

        This method adds the standard Ceph ports plus an optional NodePort:
        - 3300: Ceph Monitor (msgr2)
        - 6789: Ceph Monitor (legacy)
        - 9283: Ceph Exporter (metrics)
        - 6800-7300: Ceph OSD communication

        Args:
            security_group_id (str): Security group ID to modify
            source_cidr (str): Source CIDR block to allow traffic from
            nodeport (int): Optional NodePort to add (e.g., for Ceph RBD service)

        Returns:
            dict: Results of the security group modifications
        """
        logger.info(
            f"Adding Ceph ports to security group {security_group_id} from CIDR {source_cidr}"
        )

        ports_config = [
            constants.CEPH_MON_MSGR2_PORT,  # Ceph Monitor (msgr2)
            constants.CEPH_MON_LEGACY_PORT,  # Ceph Monitor (legacy)
            constants.CEPH_EXPORTER_PORT,  # Ceph Exporter
            (
                constants.CEPH_OSD_PORT_MIN,
                constants.CEPH_OSD_PORT_MAX,
            ),  # Ceph OSD range
        ]

        if nodeport:
            ports_config.append(nodeport)
            logger.info(f"Including NodePort {nodeport} in security group rules")

        result = self.authorize_security_group_ingress_ports(
            security_group_id=security_group_id,
            ports_config=ports_config,
            cidr=source_cidr,
        )

        logger.info(f"Ceph ports added to security group {security_group_id}")
        return result

    def setup_network_for_client_cluster(
        self,
        client_cluster_name,
        mgmt_cluster_name,
        mgmt_instance_id,
        client_instance_id=None,
        nodeport=None,
    ):
        """
        Complete network setup for a client cluster to communicate with management cluster.

        This method performs the full network setup required for a client cluster
        to communicate with a management/provider cluster:
        1. Sets up VPC peering between client and management VPCs
        2. Configures routing in both VPCs
        3. Adds Ceph ports to the management cluster's security group

        Args:
            client_cluster_name (str): Name of the client cluster
            mgmt_cluster_name (str): Name of the management cluster
            mgmt_instance_id (str): EC2 instance ID in management cluster (used for SG and routing)
            client_instance_id (str): Optional EC2 instance ID in client cluster.
                Used to find the correct (private) subnet route table for routing.
                If not provided, falls back to the main VPC route table.
            nodeport (int): Optional NodePort to add to security group rules

        Returns:
            dict: Complete network setup information
        """
        logger.info(
            f"Setting up complete network for client cluster '{client_cluster_name}' "
            f"to communicate with management cluster '{mgmt_cluster_name}'"
        )

        # Setup VPC peering and routing
        peering_result = self.setup_vpc_peering_and_routing(
            client_cluster_name=client_cluster_name,
            mgmt_cluster_name=mgmt_cluster_name,
            mgmt_instance_id=mgmt_instance_id,
            client_instance_id=client_instance_id,
        )

        # Get the worker node security group from the management VPC.
        # Ceph port rules must be on the worker (*-node) SG, not the master
        # (*-controlplane) SG, because NodePort services are reached via workers.
        mgmt_vpc_id = peering_result["mgmt_vpc_id"]
        mgmt_sg_id = self._get_worker_node_sg(mgmt_vpc_id)

        # Add Ceph ports to security group
        client_vpc_cidr = peering_result["client_vpc_cidr"]
        sg_result = self.add_ceph_ports_to_security_group(
            security_group_id=mgmt_sg_id,
            source_cidr=client_vpc_cidr,
            nodeport=nodeport,
        )

        result = {
            **peering_result,
            "mgmt_sg_id": mgmt_sg_id,
            "sg_rules_added": sg_result,
        }

        logger.info(
            f"Complete network setup finished:\n"
            f"  VPC Peering: {peering_result['pcx_id']}\n"
            f"  Security Group: {mgmt_sg_id}\n"
            f"  Client CIDR: {client_vpc_cidr}"
        )

        return result

    @kubeconfig_exists_decorator
    def verify_network_connectivity(self, target_ip, source_node=None, timeout=10):
        """
        Verify network connectivity from a cluster node to a target IP using ping.

        This method runs an 'oc debug' session on a worker node and pings the target IP
        to verify network connectivity is established.

        Args:
            target_ip (str): Target IP address to ping
            source_node (str): Optional - specific node name to use for debug.
                If not provided, uses the first worker node.
            timeout (int): Ping timeout in seconds

        Returns:
            bool: True if ping succeeds, False otherwise
        """
        logger.info(f"Verifying network connectivity to {target_ip}")

        if not source_node:
            ocp_nodes = OCP(kind="node", cluster_kubeconfig=self.cluster_kubeconfig)
            nodes = ocp_nodes.get(selector="node-role.kubernetes.io/worker")
            if not nodes.get("items"):
                logger.error("No worker nodes found in the cluster")
                return False
            source_node = nodes["items"][0]["metadata"]["name"]
            logger.info(f"Using worker node: {source_node}")

        ocp_obj = OCP(cluster_kubeconfig=self.cluster_kubeconfig)
        ping_cmd = f"ping -c 3 -W {timeout} {target_ip}"
        debug_cmd = (
            f"debug nodes/{source_node} --to-namespace=default"
            f' -- chroot /host /bin/bash -c "{ping_cmd}"'
        )

        try:
            result = str(
                ocp_obj.exec_oc_cmd(
                    command=debug_cmd,
                    out_yaml_format=False,
                    timeout=timeout * 3 + 30,
                    ignore_error=True,
                )
            )
            logger.info(f"Ping result:\n{result}")

            if "0% packet loss" in result:
                logger.info(
                    f"Network connectivity to {target_ip} verified successfully"
                )
                return True

            logger.warning(f"Ping to {target_ip} failed:\n{result}")
            return False

        except (CommandFailed, TimeoutExpiredError) as e:
            logger.error(f"Failed to verify network connectivity to {target_ip}: {e}")
            return False
        # this block must be reliable during multistep deployment process, hence using wide Exception
        except Exception as e:
            if "TimeoutExpired" in type(e).__name__:
                logger.error(
                    f"oc debug command timed out verifying connectivity "
                    f"to {target_ip}: {e}"
                )
                return False
            raise

    def get_node_private_ip(self, node_name=None):
        """
        Get the private IP address of a node in a cluster.

        Args:
            node_name (str): Optional - specific node name. If not provided, uses first worker node.

        Returns:
            str: Private IP address of the node
        """
        ocp_obj = OCP(kind="node")

        if not node_name:
            # Get first worker node
            nodes = ocp_obj.get(selector="node-role.kubernetes.io/worker")
            if not nodes.get("items"):
                raise ValueError("No worker nodes found in the cluster")
            node_name = nodes["items"][0]["metadata"]["name"]

        node = ocp_obj.get(resource_name=node_name)
        addresses = node.get("status", {}).get("addresses", [])

        for addr in addresses:
            if addr.get("type") == "InternalIP":
                private_ip = addr.get("address")
                logger.info(f"Node {node_name} has private IP: {private_ip}")
                return private_ip

        raise ValueError(f"No InternalIP found for node {node_name}")

    def setup_and_verify_network(self, nodeport=None):
        """
        Setup VPC peering, routing, security groups and verify network connectivity
        from client cluster to management cluster.

        Args:
            nodeport (int): Optional NodePort to add to security group rules

        Returns:
            dict: Network setup result including peering, security group, and VPC info

        Raises:
            ConnectivityFail: If network connectivity verification fails
            ValueError: If management cluster name is not configured or VPCs not found
            ClientError: If AWS API calls fail
        """
        mgmt_cluster_name = config.ENV_DATA.get("cluster_name")
        if not mgmt_cluster_name:
            raise ValueError("Management cluster name not configured")

        mgmt_vpc_id = self.get_mgmt_vpc_id()

        instances = self.ec2_client.describe_instances(
            Filters=[
                {"Name": "vpc-id", "Values": [mgmt_vpc_id]},
                {"Name": "instance-state-name", "Values": ["running"]},
            ]
        )
        if not instances.get("Reservations"):
            raise ValueError(
                f"No running instances found in management VPC {mgmt_vpc_id}"
            )

        mgmt_instance_id = instances["Reservations"][0]["Instances"][0]["InstanceId"]

        # Get a client worker node instance ID so the route is added to the
        # correct (private) subnet route table, not the main/public one.
        client_instance_id = None
        if self.cluster_kubeconfig:
            try:
                ocp_nodes = OCP(kind="node", cluster_kubeconfig=self.cluster_kubeconfig)
                nodes = ocp_nodes.get(selector="node-role.kubernetes.io/worker")
                if nodes.get("items"):
                    provider_id = (
                        nodes["items"][0].get("spec", {}).get("providerID", "")
                    )
                    # providerID format: aws:///us-west-2a/i-0123456789abcdef0
                    if "/" in provider_id:
                        client_instance_id = provider_id.rsplit("/", 1)[-1]
                        logger.info(
                            f"Client worker instance ID for routing: "
                            f"{client_instance_id}"
                        )
            except (CommandFailed, IndexError, KeyError) as e:
                logger.warning(
                    f"Could not get client instance ID, will use main route "
                    f"table as fallback: {e}"
                )

        network_result = self.setup_network_for_client_cluster(
            client_cluster_name=self.name,
            mgmt_cluster_name=mgmt_cluster_name,
            mgmt_instance_id=mgmt_instance_id,
            client_instance_id=client_instance_id,
            nodeport=nodeport,
        )

        if not self.cluster_kubeconfig:
            logger.warning(
                f"Client cluster kubeconfig not available for '{self.name}', "
                "skipping connectivity verification"
            )
            return network_result

        try:
            mgmt_node_ip = self.get_node_private_ip()
        except (ValueError, CommandFailed) as e:
            logger.warning(f"Could not get management node IP: {e}")
            return network_result

        try:
            for sample in TimeoutSampler(
                timeout=300,
                sleep=30,
                func=self.verify_network_connectivity,
                target_ip=mgmt_node_ip,
            ):
                if sample:
                    break
                logger.warning(
                    f"Connectivity check to {mgmt_node_ip} failed, " "retrying..."
                )
        except TimeoutExpiredError:
            raise ConnectivityFail(
                f"Network connectivity from client cluster '{self.name}' "
                f"to management node {mgmt_node_ip} failed after "
                "multiple attempts (300s timeout)"
            )

        logger.info(
            f"Network setup and verification successful for '{self.name}':\n"
            f"  VPC Peering: {network_result['pcx_id']}\n"
            f"  Connectivity to {mgmt_node_ip}: VERIFIED"
        )
        return network_result


class SpokeODF(SpokeOCP, ABC):
    def __init__(self, name):
        """
        Initialize SpokeODF class with necessary parameters
        """
        super().__init__(name)
        self.odf_version = (
            config.ENV_DATA.get("clusters").get(self.name).get("hosted_odf_version")
        )
        self.odf_registry = (
            config.ENV_DATA.get("clusters")
            .get(self.name)
            .get("hosted_odf_registry", defaults.HOSTED_ODF_REGISTRY_DEFAULT)
        )
        self.catsrc_image = f"{self.odf_registry}:{self.odf_version}"

        # Get cluster namespace - parse from yaml_text_config if present
        cluster_config = config.ENV_DATA.get("clusters", {}).get(self.name, {})
        self.namespace_client = None

        if "yaml_text_config" in cluster_config:
            try:
                nested_config = yaml.safe_load(cluster_config["yaml_text_config"])
                self.namespace_client = nested_config.get("ENV_DATA", {}).get(
                    "cluster_namespace"
                )
            except (yaml.YAMLError, AttributeError, KeyError) as e:
                logger.warning(
                    f"Failed to parse yaml_text_config for cluster {self.name}: {e}"
                )

        # Fall back to direct path or global default
        if not self.namespace_client:
            self.namespace_client = cluster_config.get(
                "cluster_namespace"
            ) or config.ENV_DATA.get("client_namespace", "openshift-storage")
        # default cluster name picked from the storage client yaml
        storage_client_data = templating.load_yaml(
            constants.PROVIDER_MODE_STORAGE_CLIENT
        )
        self.storage_client_name = storage_client_data["metadata"]["name"]
        self.timeout_wait_pod_minutes = 30
        self.timeout_wait_csvs_minutes = 20
        self.storage_quota = (
            config.ENV_DATA.get("clusters", {})
            .get(self.name, {})
            .get("storage_quota", None)
        )

    @kubeconfig_exists_decorator
    def create_ns(self):
        """
        Create namespace for ODF client

        Returns:
            bool: True if namespace is created, False if command execution fails
        """
        ocp = OCP(
            kind="namespace",
            resource_name=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )

        if ocp.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name=self.namespace_client,
            should_exist=True,
        ):
            logger.info(f"Namespace {self.namespace_client} already exists")
            return True

        try:
            self.exec_oc_cmd(f"create namespace {self.namespace_client}")
        except CommandFailed as e:
            logger.error(f"Error during namespace creation: {e}")
            return False

        return ocp.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name=self.namespace_client,
            should_exist=True,
        )

    @if_version(">4.18")
    def setup_storage_client_converged(self, storage_consumer_name):
        """
        Setup storage client for converged cluster

        Returns:
            bool: True if storage client is setup, False otherwise
        """

        log_step("Creating storage consumer")
        if get_client_type_by_name(self.name) == constants.HOSTED_CLUSTER_KUBEVIRT:
            skip_virt_sc = True
        else:
            skip_virt_sc = False

        # For MDR: The MDR client pairs belong to the same provider cluster. Provider cluster cannot be part of MDR pair
        # If one of the storageconsumer in the MDR pair is already present,
        # use tha same value of resourceNameMappingConfigMap
        # Referring ENV_DATA value as an additional reference because MULTICLUSTER config is causing error
        # in client deployment job
        is_mdr_cluster = (
            config.MULTICLUSTER.get("multicluster_mode") == "metro-dr"
            or config.ENV_DATA.get("multicluster_mode") == "metro-dr"
        )
        dr_cluster_relations = config.MULTICLUSTER.get(
            "dr_cluster_relations", []
        ) or config.ENV_DATA.get("dr_cluster_relations", [])
        peer_cluster = None
        peer_consumer = None
        if is_mdr_cluster:
            for clusters_pair in dr_cluster_relations:
                if self.name in clusters_pair:
                    logger.info(
                        f"The client cluster {self.name} is part of MDR pair {clusters_pair}"
                    )
                    if len(clusters_pair) == 2:
                        peer_cluster = (
                            clusters_pair[1]
                            if clusters_pair[0] == self.name
                            else clusters_pair[0]
                        )
                        break

        if is_mdr_cluster and peer_cluster:
            all_clients_data = [
                {name: data}
                for name, data in config.ENV_DATA.get("clusters", {}).items()
            ]
            if (
                all_clients_data[self.name]["provider_cluster_name"]
                != all_clients_data[peer_cluster]["provider_cluster_name"]
            ):
                raise UnexpectedDeploymentConfiguration(
                    f"The MDR cluster pair {self.name} and {peer_cluster} does not have same provider cluster"
                )

            consumer_names = get_consumer_names()
            for consumer in consumer_names:
                try:
                    mapped_client_cluster_name = get_cluster_name_from_storage_consumer(
                        consumer
                    )
                except CommandFailed as cfd:
                    logger.error(
                        f"Failed to get the client cluster name for storageconsumer peer `{consumer}`: {cfd}"
                    )
                    mapped_client_cluster_name = ""
                if mapped_client_cluster_name == peer_cluster:
                    peer_consumer = consumer
                    break

            if not peer_consumer:
                logger.info(
                    f"StorageConsumer for the peer cluster {peer_cluster} not found. "
                    f"The peer cluster might not be ready. Storageconsumer for the cluster {self.name} "
                    "will not refer an existing resourceNameMappingConfigMap value."
                )
        elif is_mdr_cluster:
            logger.info(
                f"The peer MDR cluster name of the cluster {self.name} not found. The cluster can be used for other "
                "purpose or configure the peer cluster later. Continuing storagecluster creation without a reference "
                "for resourceNameMappingConfigMap value"
            )

        if is_mdr_cluster and peer_consumer:
            ocp_obj = OCP(
                kind=constants.STORAGECONSUMER,
                resource_name=peer_consumer,
                namespace=config.ENV_DATA["cluster_namespace"],
            ).get()
            storageconsumer_configmap = (
                ocp_obj.get("status").get("resourceNameMappingConfigMap").get("name")
            )
        else:
            storageconsumer_configmap = None

        storage_class_names = get_autodistributed_storage_classes(
            skip_virt_sc=skip_virt_sc
        )
        volumesnapshot_class_names = get_autodistributed_volume_snapshot_classes()
        volumegroup_snapshot_classes = (
            get_autodistributed_volumegroup_snapshot_classes()
        )
        network_fence_class_names = get_autodistributed_network_fence_classes()

        # External-mode client mTLS material (opt-in via ENV_DATA client_mtls).
        # Generated once here so the same CA/SAN wires both the provider-side
        # StorageConsumer and the client-side StorageClient.
        consumer_mtls_kwargs = {}
        client_mtls_kwargs = None
        if config.ENV_DATA.get("client_mtls"):
            logger.test_step("Generating client mTLS material")
            client_san = f"{storage_consumer_name}.client.ocs.openshift.io"
            client_cert_valid_days = config.ENV_DATA.get("client_mtls_valid_days", 365)
            material = generate_client_mtls_material(
                client_san, valid_days=client_cert_valid_days
            )
            with config.RunWithProviderConfigContextIfAvailable():
                provider_ns = config.ENV_DATA["cluster_namespace"]
                server_ca_pem = get_service_ca_certificate()
                server_cert_sans = get_provider_server_cert_sans(provider_ns)
            server_san = f"ocs-provider-server.{provider_ns}.svc"
            if server_san not in server_cert_sans:
                raise ValueError(
                    f"Expected provider server SAN '{server_san}' not found in "
                    f"ocs-provider-server serving certificate SANs: "
                    f"{server_cert_sans}"
                )
            consumer_mtls_kwargs = {
                "client_ca_pem": material.ca_pem,
                "client_san": material.san,
                "client_ca_configmap_name": f"{storage_consumer_name}-client-ca",
            }
            client_mtls_kwargs = {
                "client_cert_pem": material.cert_pem,
                "client_key_pem": material.key_pem,
                "server_ca_pem": server_ca_pem,
                "server_san": server_san,
                "client_cert_secret_name": f"{storage_consumer_name}-mtls-client-cert",
                "server_ca_configmap_name": f"{storage_consumer_name}-provider-ca",
            }

        start_time = time.time()
        storage_consumer_obj = create_storage_consumer_on_default_cluster(
            storage_consumer_name,
            storage_classes=storage_class_names,
            volume_snapshot_classes=volumesnapshot_class_names,
            volume_group_snapshot_classes=volumegroup_snapshot_classes,
            resource_name_mapping_config_map_name=storageconsumer_configmap,
            network_fence_classes=network_fence_class_names,
            **consumer_mtls_kwargs,
        )
        secret_name = storage_consumer_obj.get_onboarding_ticket_secret()

        log_step("Getting onboarding key from secret")
        onboarding_key = get_onboarding_token_from_secret(secret_name)
        if not onboarding_key:
            logger.error(f"Onboarding key not found in secret {secret_name}")
            return False

        onboarding_key_decrypted = base64.b64decode(onboarding_key).decode("utf-8")

        log_step("Creating storage client")
        try:
            storage_client_created = self.create_storage_client(
                onboarding_key_decrypted, mtls_kwargs=client_mtls_kwargs
            )
        except TimeoutExpiredError as e:
            logger.error(f"Error during storage client creation: {e}")
            storage_client_created = False

        time_taken = time.time() - start_time
        time_sec = int(time_taken % 60) + 1
        provider_server_pod = get_pod_name_by_pattern("ocs-provider-server")[0]
        logs = get_pod_logs(pod_name=provider_server_pod, since=f"{time_sec}s")
        logger.info(
            f"Logs from provider-server pod:\n******************\n{logs}\n******************\n"
        )
        return storage_client_created

    @kubeconfig_exists_decorator
    def odf_client_installed(self):
        """
        Check if ODF client is installed

        Returns:
            bool: True if ODF client is installed, False otherwise
        """
        logger.info("Waiting for ODF client CSV's to be installed")

        try:
            sample = TimeoutSampler(
                timeout=self.timeout_wait_csvs_minutes * 60,
                sleep=15,
                func=check_all_csvs_are_succeeded,
                namespace=self.namespace_client,
                cluster_kubeconfig=self.cluster_kubeconfig,
            )
            sample.wait_for_func_value(value=True)

            app_selectors_to_resource_count_list = [
                {"app.kubernetes.io/name=ocs-client-operator-console": 1},
                {"control-plane=controller-manager": 1},
            ]
        except Exception as e:
            logger.error(f"Error during ODF client CSV's installation: {e}")
            return False

        try:
            pods_are_running = wait_for_pods_to_be_in_statuses_concurrently(
                app_selectors_to_resource_count_list=app_selectors_to_resource_count_list,
                namespace=self.namespace_client,
                timeout=self.timeout_wait_pod_minutes * 60,
                cluster_kubeconfig=self.cluster_kubeconfig,
            )
        except Exception as e:
            logger.error(f"Error during ODF client pods status check: {e}")
            pods_are_running = False

        if not pods_are_running:
            logger.error(
                f"ODF client pods with labels {app_selectors_to_resource_count_list} are not running"
            )
            return False
        else:
            logger.info("ODF client pods are running, CSV's are installed")
            return True

    @kubeconfig_exists_decorator
    def storage_client_exists(self):
        """
        Check if the storage client exists

        Returns:
            bool: True if storage client exists, False otherwise
        """
        ocp = OCP(
            kind=constants.STORAGECLIENTS,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name=config.ENV_DATA.get(
                "storage_client_name", constants.STORAGE_CLIENT_NAME
            ),
            should_exist=True,
        )

    @retry((CommandFailed, TimeoutError), tries=3, delay=30, backoff=1)
    def apply_storage_client_cr(
        self,
        onboarding_key_decrypted,
        client_cert_pem=None,
        client_key_pem=None,
        server_ca_pem=None,
        server_san=None,
        client_cert_secret_name=None,
        server_ca_configmap_name=None,
    ):
        """
        Internal function to apply storage client CR

        Args:
            onboarding_key_decrypted (str): decrypted onboarding key
            client_cert_pem (str): PEM-encoded client certificate (external-mode
                mTLS). When set, client_key_pem, server_ca_pem,
                client_cert_secret_name and server_ca_configmap_name are required.
            client_key_pem (str): PEM-encoded client private key
            server_ca_pem (str): PEM-encoded provider server CA
            server_san (str): expected provider server certificate SAN
            client_cert_secret_name (str): name of the kubernetes.io/tls secret
            server_ca_configmap_name (str): name of the provider-CA ConfigMap

        Returns:
            bool: True if storage client CR is applied and exists on cluster, False otherwise
        """
        if client_cert_pem and not (
            client_key_pem
            and server_ca_pem
            and client_cert_secret_name
            and server_ca_configmap_name
        ):
            raise ValueError(
                "client_key_pem, server_ca_pem, client_cert_secret_name and "
                "server_ca_configmap_name are required when client_cert_pem "
                "is provided"
            )

        storage_client_data = templating.load_yaml(
            constants.PROVIDER_MODE_STORAGE_CLIENT
        )
        storage_client_data["spec"]["storageProviderEndpoint"] = get_provider_address()

        if not onboarding_key_decrypted:
            onboarding_key_decrypted = self.get_onboarding_key()

        if not len(onboarding_key_decrypted):
            return False

        storage_client_data["spec"]["onboardingTicket"] = onboarding_key_decrypted

        if client_cert_pem:
            self._apply_client_mtls_resources(
                client_cert_pem=client_cert_pem,
                client_key_pem=client_key_pem,
                server_ca_pem=server_ca_pem,
                client_cert_secret_name=client_cert_secret_name,
                server_ca_configmap_name=server_ca_configmap_name,
            )
            storage_client_data["spec"]["clientCertSecret"] = {
                "name": client_cert_secret_name
            }
            storage_client_data["spec"]["serverCAConfigMap"] = {
                "name": server_ca_configmap_name,
                "key": "ca.crt",
            }
            storage_client_data["spec"]["serverSAN"] = server_san

        self.storage_client_name = storage_client_data["metadata"]["name"]

        storage_client_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="storage_client", delete=False
        )
        templating.dump_data_to_temp_yaml(storage_client_data, storage_client_file.name)
        self.exec_oc_cmd(f"apply -f {storage_client_file.name}", timeout=120)

        return self.storage_client_exists()

    def _apply_client_mtls_resources(
        self,
        client_cert_pem,
        client_key_pem,
        server_ca_pem,
        client_cert_secret_name,
        server_ca_configmap_name,
    ):
        """
        Create the client mTLS tls secret and provider-CA ConfigMap on the
        spoke (client) cluster using the spoke kubeconfig.
        """
        tls_secret = {
            "apiVersion": "v1",
            "kind": "Secret",
            "type": "kubernetes.io/tls",
            "metadata": {
                "name": client_cert_secret_name,
                "namespace": self.namespace_client,
            },
            "data": {
                "tls.crt": base64.b64encode(client_cert_pem.encode()).decode(),
                "tls.key": base64.b64encode(client_key_pem.encode()).decode(),
            },
        }
        server_ca_cm = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": server_ca_configmap_name,
                "namespace": self.namespace_client,
            },
            "data": {"ca.crt": server_ca_pem},
        }
        for resource in (tls_secret, server_ca_cm):
            resource_file = tempfile.NamedTemporaryFile(
                mode="w+", prefix="client_mtls", suffix=".yaml", delete=False
            )
            try:
                templating.dump_data_to_temp_yaml(resource, resource_file.name)
                self.exec_oc_cmd(f"apply -f {resource_file.name}", timeout=120)
            finally:
                resource_file.close()
                os.remove(resource_file.name)

    @kubeconfig_exists_decorator
    def get_storage_client_status(self):
        """
        Check the status of the storage client

        Returns:
            str: status of the storage client
        """
        cmd = (
            f"get {constants.STORAGECLIENTS} {constants.DEFAULT_CLUSTERNAME} -n {self.namespace_client} | "
            f"awk '/{constants.STORAGE_CLIENT_NAME}/{{print $2}}'"
        )
        return self.exec_oc_cmd(cmd, shell=True).stdout.decode("utf-8").strip()

    @if_version("<4.19")
    def get_onboarding_key(self):
        """
        Get onboarding key using the private key from the secret

        Returns:
             str: onboarding token key
        """
        secret_ocp_obj = ocp.OCP(
            kind=constants.SECRET, namespace=config.ENV_DATA["cluster_namespace"]
        )

        key = (
            secret_ocp_obj.get(
                resource_name=constants.ONBOARDING_PRIVATE_KEY, out_yaml_format=True
            )
            .get("data")
            .get("key")
        )
        decoded_key = base64.b64decode(key).decode("utf-8").strip()

        if not decoded_key or "BEGIN PRIVATE KEY" not in decoded_key:
            logger.error(
                "Onboarding token could not be generated, secret key is missing or invalid"
            )

        config.AUTH.setdefault("managed_service", {}).setdefault(
            "private_key", decoded_key
        )

        try:
            token = generate_onboarding_token(
                private_key=decoded_key,
                use_ticketgen_with_quota=True,
                storage_quota=self.storage_quota,
            )
        except Exception as e:
            logger.error(f"Error during onboarding token generation: {e}")
            token = ""

        if len(token) == 0:
            logger.error("ticketgen.sh failed to generate Onboarding token")
        return token

    def get_onboarding_key_ui(self):
        """
        Get onboarding key from UI

        Returns:
            str: onboarding key from Provider UI
        """
        from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator

        storage_clients = PageNavigator().nav_to_storageclients_page()
        onboarding_key = storage_clients.generate_client_onboarding_ticket()

        return onboarding_key

    @kubeconfig_exists_decorator
    def operator_group_exists(self):
        """
        Check if the operator group exists
        Returns:
            bool: True if the operator group exists, False otherwise
        """
        ocp_obj = OCP(
            kind=constants.OPERATOR_GROUP,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp_obj.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name="openshift-storage-operator-group",
            should_exist=True,
        )

    @kubeconfig_exists_decorator
    def create_operator_group(self):
        """
        Create operator group for ODF

        Returns:
            bool: True if the operator group is created, False otherwise
        """
        if self.operator_group_exists():
            logger.info("OperatorGroup already exists")
            return True

        operator_group_data = templating.load_yaml(
            constants.PROVIDER_MODE_OPERATORGROUP
        )

        # Set the correct namespace for the operator group
        operator_group_data["metadata"]["namespace"] = self.namespace_client

        operator_group_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="operator_group", delete=False
        )
        templating.dump_data_to_temp_yaml(operator_group_data, operator_group_file.name)

        try:
            self.exec_oc_cmd(f"apply -f {operator_group_file.name}", timeout=120)
        except CommandFailed as e:
            logger.error(f"Error during OperatorGroup creation: {e}")
            return False
        return self.operator_group_exists()

    @kubeconfig_exists_decorator
    def catalog_source_exists(self):
        """
        Check if the catalog source exists

        Returns:
            bool: True if the catalog source exists, False otherwise
        """
        catalog_source_data = templating.load_yaml(constants.CATALOG_SOURCE_YAML)
        ocp_obj = OCP(
            kind=constants.CATSRC,
            namespace=constants.MARKETPLACE_NAMESPACE,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp_obj.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name=catalog_source_data["metadata"]["name"],
            should_exist=True,
        )

    @kubeconfig_exists_decorator
    def create_catalog_source(self, reapply=False, odf_version_tag=None):
        """
        Create catalog source for ODF

        Args:
            reapply (bool): If True, will reapply the catalog source even if it exists
            odf_version_tag (str): Optional ODF version tag to use for the catalog source image.

        Returns:
            bool: True if the catalog source is created, False otherwise

        """
        if self.catalog_source_exists():
            logger.info("CatalogSource already exists")
            if not reapply:
                return True

        catalog_source_data = templating.load_yaml(constants.CATALOG_SOURCE_YAML)

        if not config.ENV_DATA.get("clusters").get(self.name).get("hosted_odf_version"):
            if not reapply:
                raise ValueError(
                    "OCS version is not set in the config file, should be set in format similar to '4.14.5-8'"
                    "in the 'hosted_odf_version' key in the 'ENV_DATA.clusters.<name>' section of the config file. "
                )

        if odf_version_tag:
            # If odf_version_tag is provided, use it instead of the one from config
            self.odf_version = odf_version_tag
        else:
            self.odf_version = (
                config.ENV_DATA.get("clusters").get(self.name).get("hosted_odf_version")
            )
        self.odf_registry = (
            config.ENV_DATA.get("clusters")
            .get(self.name)
            .get("hosted_odf_registry", defaults.HOSTED_ODF_REGISTRY_DEFAULT)
        )

        logger.info(
            f"ODF version: {self.odf_version} will be installed on client. Setting up CatalogSource"
        )

        catalog_source_data["spec"]["image"] = f"{self.odf_registry}:{self.odf_version}"

        catalog_source_name = catalog_source_data["metadata"]["name"]

        catalog_source_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="catalog_source", delete=False
        )
        templating.dump_data_to_temp_yaml(catalog_source_data, catalog_source_file.name)

        try:
            self.exec_oc_cmd(f"apply -f {catalog_source_file.name}", timeout=120)
        except CommandFailed as e:
            logger.error(f"Error during CatalogSource creation: {e}")
            return False

        ocs_client_catsrc = CatalogSource(
            resource_name=catalog_source_name,
            namespace=constants.MARKETPLACE_NAMESPACE,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )

        try:
            ocs_client_catsrc.wait_for_state("READY")
        except (TimeoutExpiredError, ResourceWrongStatusException) as e:
            logger.error(f"Error during CatalogSource creation: {e}")
            return False

        return self.catalog_source_exists()

    @kubeconfig_exists_decorator
    def subscription_exists(self):
        """
        Check if the subscription exists

        Returns:
            bool: True if the subscription exists, False otherwise
        """
        ocp_obj = OCP(
            kind=constants.SUBSCRIPTION_COREOS,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp_obj.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name="ocs-client-operator",
            should_exist=True,
        )

    @kubeconfig_exists_decorator
    def create_subscription(self):
        """
        Create subscription for ODF

        Returns:
            bool: True if the subscription is created, False otherwise
        """
        if self.subscription_exists():
            logger.info("Subscription already exists")
            return

        subscription_data = templating.load_yaml(constants.PROVIDER_MODE_SUBSCRIPTION)

        # Set the correct namespace for the subscription
        subscription_data["metadata"]["namespace"] = self.namespace_client

        # since we are allowed to install N+1 on hosted clusters we can not rely on PackageManifest default channel
        hosted_odf_version = (
            config.ENV_DATA.get("clusters").get(self.name).get("hosted_odf_version")
        )
        hosted_odf_version = _extract_version_from_channel_string(
            hosted_odf_version, self.name
        )

        version_semantic = version.get_semantic_version(hosted_odf_version)

        hosted_odf_version = f"{version_semantic.major}.{version_semantic.minor}"
        subscription_data["spec"]["channel"] = f"stable-{str(hosted_odf_version)}"

        subscription_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="subscription", delete=False
        )
        templating.dump_data_to_temp_yaml(subscription_data, subscription_file.name)

        self.exec_oc_cmd(f"apply -f {subscription_file.name}", timeout=120)

        return self.subscription_exists()

    @kubeconfig_exists_decorator
    def storage_class_exists(self, sc_name):
        """
        Check if storage class is ready

        Args:
            sc_name: Name of the storage class

        Returns:
            bool: True if storage class is ready, False otherwise
        """
        timeout_min = 5

        ocp = OCP(
            kind=constants.STORAGECLASS,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp.check_resource_existence(
            timeout=timeout_min * 60,
            resource_name=sc_name,
            should_exist=True,
        )

    def csi_pods_exist(self):
        """
        Check if the CSI pods exist

        Returns:
            bool: True if the CSI pods exist, False otherwise
        """
        ocp_obj = OCP(
            kind=constants.POD,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp_obj.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            selector=helpers.get_node_plugin_label(constants.CEPHFILESYSTEM),
            should_exist=True,
        )

    def odf_csv_installed(self):
        """
        Check if ODF CSV is installed at client's namespace

        Returns:
            bool: True if ODF CSV is installed, False otherwise
        """
        sample = TimeoutSampler(
            timeout=self.timeout_wait_csvs_minutes * 60,
            sleep=15,
            func=check_all_csvs_are_succeeded,
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return sample.wait_for_func_value(value=True)

    @kubeconfig_exists_decorator
    def enable_client_console_plugin(self):
        """
        Enable the ODF client console plugin by patching the console operator

        Returns:
            bool: True if the patch is applied successfully, False otherwise
        """
        try:
            self.exec_oc_cmd(
                "patch console.operator cluster --type json "
                '-p \'[{"op": "add", "path": "/spec/plugins", "value": ["odf-client-console"]}]\'',
                timeout=30,
            )
            # console pod exist from the start, but we want ensure no crash happened
            self.wait_console_plugin_pod_running()

            return True
        except CommandFailed as e:
            logger.error(f"Failed to enable client console plugin: {e}")
            return False

    @kubeconfig_exists_decorator
    def wait_console_plugin_pod_running(self):
        """
        Check if the ODF client console plugin pod is running

        Returns:
            bool: True if the console plugin pod is running, False otherwise
        """
        for sample in TimeoutSampler(
            timeout=300,
            sleep=10,
            func=get_pod_name_by_pattern,
            pattern="ocs-client-operator-console",
            namespace=self.namespace_client,
            cluster_kubeconfig=self.cluster_kubeconfig,
        ):
            if sample:
                return wait_for_pods_to_be_running(
                    pod_names=sample,
                    timeout=300,
                    sleep=10,
                    cluster_kubeconfig=self.cluster_kubeconfig,
                )
        return False

    @kubeconfig_exists_decorator
    def do_deploy(self):
        """
        Deploy ODF client on hosted OCP cluster
        """

        if self.odf_csv_installed():
            logger.info(
                "ODF CSV exists at namespace, assuming ODF client is already installed, skipping further steps"
            )
            return

        logger.info(
            f"Deploying ODF client on hosted OCP cluster '{self.name}'. Creating ODF client namespace"
        )
        self.create_ns()

        logger.info("Creating ODF client operator group")
        self.create_operator_group()

        if self.is_external:
            self.exec_oc_cmd(
                constants.PATCH_SPECIFIC_SOURCES_CMD.format(
                    disable="true", source_name=constants.OPERATOR_CATALOG_SOURCE_NAME
                ).removeprefix("oc ")
            )

        logger.info("Creating ODF client catalog source")
        self.create_catalog_source()

        logger.info("Creating ODF client subscription")
        self.create_subscription()

    @kubeconfig_exists_decorator
    def create_storage_client(self, onboarding_key_decrypted=None, mtls_kwargs=None):
        """
        Create storage client

        Args:
            onboarding_key_decrypted (str): Onboarding key for the storage client.
            After version 4.18 onboarding key is generated and stored in secret.
            Get secret name from configmap created with storageconsumer
            mtls_kwargs (dict): optional external-mode mTLS material forwarded to
            apply_storage_client_cr (client_cert_pem, client_key_pem,
            server_ca_pem, server_san, client_cert_secret_name,
            server_ca_configmap_name)

        Returns:
            bool: True if storage client is created, False otherwise
        """

        storage_client_connected_timeout_min = 5

        if self.storage_client_exists():
            logger.info("Storage client already exists")
            return True

        if not self.apply_storage_client_cr(
            onboarding_key_decrypted, **(mtls_kwargs or {})
        ):
            logger.info("Storage client create Failed")
            return False

        # wait for storage client to Connected
        for sample in TimeoutSampler(
            timeout=storage_client_connected_timeout_min * 60,
            sleep=15,
            func=self.get_storage_client_status,
        ):
            if "Connected" in sample:
                break
            logger.info(f"Storage client status: {sample}")
        else:
            logger.error("Storage client did not reach Connected status in given time")
            return False

        return True

    def verify_storage_classes_on_client(self):
        """
        Verify storage connectivity for a single cluster by checking storage class existence

        Returns:
            bool: True if storage classes exist and are properly configured, False otherwise

        """

        logger.info(f"Verify Storage Classes exist for cluster {self.name}")
        cephfs_storage_class_name = f"{self.storage_client_name}-cephfs"
        rbd_storage_class_name = f"{self.storage_client_name}-ceph-rbd"

        if not self.storage_class_exists(cephfs_storage_class_name):
            logger.error(f"CephFS storage class does not exist for cluster {self.name}")
            return False

        if not self.storage_class_exists(rbd_storage_class_name):
            logger.error(f"RBD storage class does not exist for cluster {self.name}")
            return False

        return True


class ExternalODF(ExternalOCP, SpokeODF):
    """
    Class for managing External ODF clusters.
    """

    def __init__(self, name: str):
        """
        Initialize ExternalODF instance.
        """
        ExternalOCP.__init__(self, name)
        SpokeODF.__init__(self, name)

    @kubeconfig_exists_decorator
    def do_deploy(self):
        """
        Deploy ODF client on hosted OCP cluster
        """
        logger.info("Extract IDMS from image and apply them on External Spoke cluster")
        # our certificates are not trusted by default on Client clusters, so we need to use --insecure

        self.create_idms(insecure=True)

        super().do_deploy()

    def create_idms(self, insecure=False):
        """
        Method to extract IDMS file from image and create it on External Spoke cluster

        """
        idms_file_location = "/idms.yaml"
        idms_file_dest_dir = tempfile.mkdtemp(prefix="idms")
        idms_file_dest_location = os.path.join(idms_file_dest_dir, "idms.yaml")
        pull_secret_path = os.path.join(constants.DATA_DIR, "pull-secret")
        cmd = (
            f"oc image extract --filter-by-os linux/amd64 --registry-config {pull_secret_path} "
            f"{self.catsrc_image} --confirm "
            f"--path {idms_file_location}:{idms_file_dest_dir}"
        )
        if insecure:
            cmd = f"{cmd} --insecure"

        exec_cmd(cmd=cmd, timeout=300)

        if (
            not os.path.exists(idms_file_dest_location)
            or not os.path.getsize(idms_file_dest_location) > 0
        ):
            logger.error("IDMS file not ready after image extract")
            return False

        # apply extracted idms file on spoke cluster
        self.exec_oc_cmd(f"apply -f {idms_file_dest_location}", timeout=300)

        wait_for_machineconfigpool_status(
            node_type=constants.MASTER_MACHINE,
            timeout=1900,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return True


class HostedODF(HypershiftHostedOCP, SpokeODF):
    """
    Class for managing Hosted ODF clusters.
    """

    def __init__(self, name: str):
        """
        Initialize HostedODF instance.
        """
        HypershiftHostedOCP.__init__(self, name)
        SpokeODF.__init__(self, name)


class HostedFDF(HypershiftHostedOCP, SpokeODF):
    """
    Class for managing Hosted FDF (Fusion Data Foundation) client clusters.
    When FDF is installed on the management/provider cluster, this class
    deploys the FDF Client operator on hosted spoke clusters using the
    FDF CatalogSource image from the management cluster.
    """

    def __init__(self, name: str):
        HypershiftHostedOCP.__init__(self, name)
        SpokeODF.__init__(self, name)
        self.catsrc_image = get_fdf_catalog_image()
        # Resolve the catalog name at runtime: standalone FDF uses "ibm-operators",
        # standard FDF / Fusion uses "isf-data-foundation-catalog".  This drives
        # create_catalog_source, catalog_source_exists, and create_subscription.
        self.FDF_CATALOGSOURCE_NAME = (
            constants.FDF_STANDALONE_CATALOG_SOURCE_NAME
            if is_fdf_standalone_deployment()
            else defaults.FUSION_CATALOG_NAME
        )

    @kubeconfig_exists_decorator
    def create_catalog_source(self, reapply=False, odf_version_tag=None):
        """
        Create FDF CatalogSource on the spoke cluster using the same image
        as the management cluster's FDF CatalogSource.
        """
        catalog_source_name = self.FDF_CATALOGSOURCE_NAME
        ocp_obj = OCP(
            kind=constants.CATSRC,
            namespace=constants.MARKETPLACE_NAMESPACE,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        if ocp_obj.check_resource_existence(
            timeout=10,
            resource_name=catalog_source_name,
            should_exist=True,
        ):
            logger.info(f"FDF CatalogSource '{catalog_source_name}' already exists")
            if not reapply:
                return True

        catalog_source_data = templating.load_yaml(
            constants.PROVIDER_MODE_CATALOGSOURCE
        )
        catalog_source_data["metadata"]["name"] = catalog_source_name
        catalog_source_data["spec"]["image"] = self.catsrc_image
        catalog_source_data["spec"]["displayName"] = "Data Foundation Catalog"
        catalog_source_data["spec"]["publisher"] = "IBM"

        catalog_source_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="fdf_catalog_source", delete=False
        )
        templating.dump_data_to_temp_yaml(catalog_source_data, catalog_source_file.name)

        try:
            self.exec_oc_cmd(f"apply -f {catalog_source_file.name}", timeout=120)
        except CommandFailed as e:
            logger.error(f"Error during FDF CatalogSource creation: {e}")
            return False

        ocs_client_catsrc = CatalogSource(
            resource_name=catalog_source_name,
            namespace=constants.MARKETPLACE_NAMESPACE,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        try:
            ocs_client_catsrc.wait_for_state("READY")
        except (TimeoutExpiredError, ResourceWrongStatusException) as e:
            logger.error(f"Error during FDF CatalogSource readiness wait: {e}")
            return False

        return ocp_obj.check_resource_existence(
            timeout=10,
            resource_name=catalog_source_name,
            should_exist=True,
        )

    @kubeconfig_exists_decorator
    def catalog_source_exists(self):
        """
        Check if the FDF CatalogSource exists on the spoke cluster.
        """
        ocp_obj = OCP(
            kind=constants.CATSRC,
            namespace=constants.MARKETPLACE_NAMESPACE,
            cluster_kubeconfig=self.cluster_kubeconfig,
        )
        return ocp_obj.check_resource_existence(
            timeout=self.timeout_check_resources_exist_sec,
            resource_name=self.FDF_CATALOGSOURCE_NAME,
            should_exist=True,
        )

    @kubeconfig_exists_decorator
    def create_subscription(self):
        """
        Create subscription for FDF Client operator, sourcing from the FDF CatalogSource.

        The OLM channel is resolved in order of preference:
        1. ``hosted_odf_version`` from ``ENV_DATA.clusters.<name>`` — used by
           the standard Fusion/FDF path where the version is explicit in config.
        2. The tag component of ``self.catsrc_image`` — used by the FDF standalone
           path where ``hosted_odf_version`` is not set and the version is encoded
           in the catalog image tag (e.g. ``4.23.0-41`` → channel ``stable-4.23``).
        """
        if self.subscription_exists():
            logger.info("FDF Client Subscription already exists")
            return

        subscription_data = templating.load_yaml(constants.PROVIDER_MODE_SUBSCRIPTION)
        subscription_data["metadata"]["namespace"] = self.namespace_client
        subscription_data["spec"]["source"] = self.FDF_CATALOGSOURCE_NAME

        hosted_odf_version = (
            config.ENV_DATA.get("clusters").get(self.name).get("hosted_odf_version")
        )

        if not hosted_odf_version:
            if "@" in self.catsrc_image:
                raise ValueError(
                    f"Cannot determine ODF channel: 'hosted_odf_version' is not set "
                    f"and the catalog image '{self.catsrc_image}' is a digest reference."
                )
            tag = (
                self.catsrc_image.rsplit(":", 1)[-1] if ":" in self.catsrc_image else ""
            )
            if not tag:
                raise ValueError(
                    f"Cannot determine ODF channel: 'hosted_odf_version' is not set "
                    f"and the catalog image '{self.catsrc_image}' has no tag."
                )
            logger.info(
                f"'hosted_odf_version' not set for cluster '{self.name}'; "
                f"deriving channel from catalog image tag '{tag}'"
            )
            hosted_odf_version = tag

        hosted_odf_version = _extract_version_from_channel_string(
            hosted_odf_version, self.name
        )

        version_semantic = version.get_semantic_version(hosted_odf_version)
        hosted_odf_version = f"{version_semantic.major}.{version_semantic.minor}"
        subscription_data["spec"]["channel"] = f"stable-{str(hosted_odf_version)}"

        subscription_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="fdf_subscription", delete=False
        )
        templating.dump_data_to_temp_yaml(subscription_data, subscription_file.name)

        self.exec_oc_cmd(f"apply -f {subscription_file.name}", timeout=120)
        return self.subscription_exists()

    def do_deploy(self):
        """
        Deploy FDF Client on hosted OCP cluster.
        """
        if self.odf_csv_installed():
            logger.info(
                "FDF Client CSV exists, assuming FDF client is already installed"
            )
            return

        logger.info(f"Deploying FDF client on hosted OCP cluster '{self.name}'")
        self.create_ns()

        logger.info("Creating FDF client operator group")
        self.create_operator_group()

        logger.info("Creating FDF client catalog source")
        self.create_catalog_source()

        logger.info("Creating FDF client subscription")
        self.create_subscription()


@skip_if_not_hcp_provider
def hypershift_cluster_factory(
    cluster_names=None,
    ocp_version=None,
    odf_version=None,
    setup_storage_client=None,
    nodepool_replicas=None,
    duty="",
):
    """
    Factory function to create or use existing HyperShift clusters.

    Args:
        cluster_names (list): List of cluster names. Only for duty=="create_hosted_cluster_push_config"
        ocp_version (str): OCP version. Only for duty=="create_hosted_cluster_push_config"
        odf_version (str): ODF version. Only for duty=="create_hosted_cluster_push_config"
        setup_storage_client (bool): Optional. Setup storage client. Only for duty=="create_hosted_cluster_push_config"
        nodepool_replicas (int): Nodepool replicas; supported values are 2,3.
        Only for duty=="create_hosted_cluster_push_config"
        duty (str): Duty to perform; "create_hosted_cluster_push_config" (for creation of hypershift cluster) or
                    "use_existing_hosted_clusters_force_push_configs" (for pushing config even if config exists) or
                    "use_existing_hosted_clusters_push_missing_configs" (for adding only missing configs)
    """

    hosted_clients_obj = HostedClients()
    logger.info(f"hypershift_cluster_factory duty is '{duty}'")

    # this section 1. is to gather and remove configurations and execute deployment due to the duty
    if duty == constants.DUTY_CREATE_HOSTED_CLUSTER_PUSH_CONFIG:
        hosted_cluster_conf_on_provider = {"ENV_DATA": {"clusters": {}}}
        for cluster_name in cluster_names:
            # this configuration is necessary to deploy hosted cluster, but not for running tests with multicluster job
            cluster_path = create_cluster_dir(cluster_name)
            hosted_cluster_conf_on_provider["ENV_DATA"]["clusters"][cluster_name] = {
                "hosted_cluster_path": cluster_path,
                "ocp_version": ocp_version,
                "cpu_cores_per_hosted_cluster": 8,
                "memory_per_hosted_cluster": "12Gi",
                "hosted_odf_registry": "quay.io/rhceph-dev/ocs-registry",
                "hosted_odf_version": odf_version,
                "setup_storage_client": setup_storage_client,
                "nodepool_replicas": nodepool_replicas,
            }

        logger.info(
            "Creating a hosted clusters with following deployment config: \n%s",
            json.dumps(
                hosted_cluster_conf_on_provider, indent=4, cls=SetToListJSONEncoder
            ),
        )
        ocsci_config.update(hosted_cluster_conf_on_provider)

        deployed_hosted_cluster_objects = hosted_clients_obj.do_deploy(cluster_names)
        deployed_clusters = [obj.name for obj in deployed_hosted_cluster_objects]

    elif duty in [
        constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_FORCE_PUSH_CONFIG,
        constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_PUSH_MISSING_CONFIG,
    ]:
        cl_name_ver_dict = get_available_hosted_clusters_to_ocp_ver_dict()
        if not cl_name_ver_dict:
            logger.warning("Hosted clusters were not found.")
            return
        deployed_clusters = list(cl_name_ver_dict.keys())

        if constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_FORCE_PUSH_CONFIG in duty:
            existing_clusters = {
                conf.ENV_DATA.get("cluster_name") for conf in config.clusters
            }
            # remove clusters from config that are already deployed and exist in MultiClusterConfig
            clusters_to_remove = existing_clusters.intersection(deployed_clusters)
            if clusters_to_remove:
                for cluster_name in clusters_to_remove:
                    logger.info(
                        f"Removing cluster config {cluster_name} from config file, as it is already deployed"
                    )
                    config.remove_cluster_by_name(cluster_name)
            # assign to deployed_clusters remaining clusters after removal
            deployed_clusters = {
                conf.ENV_DATA.get("cluster_name") for conf in config.clusters
            }
        if duty == constants.DUTY_USE_EXISTING_HOSTED_CLUSTERS_PUSH_MISSING_CONFIG:
            clusters_in_config = {
                conf.ENV_DATA.get("cluster_name") for conf in config.clusters
            }
            deployed_clusters = [
                c for c in deployed_clusters if c not in clusters_in_config
            ]

    else:
        logger.warning("Factory function was called without deployment duty")
        deployed_clusters = []

    # this section 2. is to push the config of the existing clusters to MultiClusterConfig due to the duty,
    # including newly created clusters, in case we can detect nodes of guest cluster and ODF version
    for cluster_name in deployed_clusters:
        default_index = config.get_provider_index()

        if not nodepool_replicas:
            nodepool_replicas = get_current_nodepool_size(cluster_name)

        try:
            nodepool_size = int(nodepool_replicas)
            if nodepool_size not in [2, 3]:
                raise ValueError
        except (TypeError, ValueError):
            logger.error(
                "Invalid nodepool size %s for cluster %s",
                nodepool_replicas,
                cluster_name,
            )
            continue

        # creating this configuration is necessary to run multicluster job. It will have actual specs of the cluster.
        client_conf_default_dir = os.path.join(
            FUSION_CONF_DIR, f"hypershift_client_bm_{nodepool_replicas}w.yaml"
        )
        if not os.path.exists(client_conf_default_dir):
            raise FileNotFoundError(f"File {client_conf_default_dir} not found")
        with open(client_conf_default_dir) as file_stream:
            def_client_config_dict = {
                k: (v if v is not None else {})
                for (k, v) in yaml.safe_load(file_stream).items()
            }

            def_client_config_dict.get("ENV_DATA").update(
                {"cluster_name": cluster_name}
            )
            def_client_config_dict["ENV_DATA"].setdefault(
                "default_cluster_context_index", default_index
            )
            try:
                running_odf_version = get_running_odf_version()
            except IndexError:
                # Hard Requirement: ODF operator and ODF client operator must run on the same version
                logger.error(
                    "No existing ODF operator and its version found for the cluster, trying Client operator"
                )
                try:
                    running_odf_version = get_running_odf_client_version()
                except IndexError:
                    logger.error(
                        "No existing ODF client operator and its version found for the cluster, ODF is not installed"
                    )
                    continue

            if running_odf_version:
                env_data = def_client_config_dict.setdefault("ENV_DATA", {})
                env_data["ocs_version"] = running_odf_version

            # upd cl_name_ver_dict for both deployment and using existing clusters
            cl_name_ver_dict = get_available_hosted_clusters_to_ocp_ver_dict()
            running_ocp_version = cl_name_ver_dict[cluster_name]
            if running_ocp_version:
                # update config.DEPLOYMENT["installer_version"] with ocp version
                def_client_config_dict.setdefault("DEPLOYMENT", {})[
                    "installer_version"
                ] = running_ocp_version

            with ocsci_config.RunWithProviderConfigContextIfAvailable():
                cluster_path = create_cluster_dir(cluster_name)
                def_client_config_dict["ENV_DATA"]["cluster_path"] = cluster_path
                kubeconf_paths = (
                    hosted_clients_obj.download_hosted_clusters_kubeconfig_files(
                        {cluster_name: cluster_path}, from_hcp=False
                    )
                )
                pw_paths = hosted_clients_obj.download_hosted_clusters_kubeadmin_password_files(
                    {cluster_name: cluster_path}
                )
                if not pw_paths or not all(pw_paths):
                    logger.warning(
                        "kubeadmin-password could not be downloaded for "
                        "hosted cluster %s",
                        cluster_name,
                    )
                if not kubeconf_paths:
                    logger.warning(
                        "kubeconfig was not found after download attempt; "
                        "abort pushing kubeconfig to the multicluster config"
                    )
                    continue
                else:
                    kubeconf_path = [
                        path for path in kubeconf_paths if cluster_name in path
                    ][0]
            logger.debug(f"Kubeconfig path: {kubeconf_path}")

            logger.debug(
                "Setting default context to config. Every config should have same default context"
            )
            # sync our configurations with the one in MultiClusterConfig to have the same default context index
            # we set provider's index to every client config
            def_client_config_dict.setdefault("RUN", {}).update(
                {"kubeconfig": kubeconf_path}
            )
            run_keys = [
                "run_id",
                "log_dir",
                "bin_dir",
                "jenkins_build_url",
                "logs_url",
                "cluster_dir_full_path",
                "kubeconfig",
            ]
            def_client_config_dict.setdefault("RUN", {})
            for key in run_keys:
                def_client_config_dict["RUN"][key] = (
                    framework.config.RUN.get(key, "")
                    if key != "kubeconfig"
                    else kubeconf_path
                )

            cluster_config = Config()
            cluster_config.update(def_client_config_dict)

            logger.info(
                "Inserting new hosted cluster config to Multicluster Config "
                f"\n{json.dumps(vars(cluster_config), indent=4, cls=SetToListJSONEncoder)}"
            )
            ocsci_config.insert_cluster_config(ocsci_config.nclusters, cluster_config)


class AgentWorkflow:

    def __init__(self, name: str):
        self.name = name

    @config.run_with_provider_context_if_available
    def approve_agents(self):
        """
        Approve agents for the hosted cluster
        Example: oc patch $a -n agents-ns --type=merge -p '{"spec":{"approved":true}}'

        Returns:
            bool: True if agents are approved successfully, False otherwise
        """
        infraenv_obj = OCP(kind=constants.INFRA_ENV, namespace=self.name)
        infraenv_list = infraenv_obj.get().get("items", [])

        if not infraenv_list:
            return False

        agent_obj = OCP(kind=constants.HOSTED_CLUSTER_AGENT, namespace=self.name)
        agents_list = agent_obj.get().get("items", [])

        if not agents_list:
            logger.warning(f"No agents found in namespace {self.name}")
            return False

        logger.info(f"Found {len(agents_list)} agents in namespace {self.name}")

        patch_data = json.dumps({"spec": {"approved": True}})
        for agent in agents_list:
            agent_name = agent["metadata"]["name"]
            try:
                logger.info(f"Approving agent: {agent_name}")
                agent_obj.patch(
                    resource_name=agent_name, params=patch_data, format_type="merge"
                )
            except Exception as e:
                logger.error(f"Failed to approve agent {agent_name}: {e}")
                return False

        # Wait for agents to be approved
        logger.info("Waiting for agents to be approved...")
        try:
            for agent_approved in TimeoutSampler(
                timeout=600,
                sleep=10,
                func=_check_agents_approved,
                namespace=self.name,
            ):
                if agent_approved:
                    logger.info("All agents are approved successfully")
                    return True
        except TimeoutExpiredError:
            logger.error("Timeout waiting for agents to be approved")
            return False

    @config.run_with_provider_context_if_available
    def wait_agents_available(self, expected_count, timeout=600):
        """
        Wait for a specific number of agents to be available in the namespace

        Args:
            expected_count (int): Expected number of agents to wait for
            timeout (int): Timeout in seconds to wait for agents (default: 600 seconds / 10 minutes)

        Returns:
            bool: True if the expected number of agents are available within timeout, False otherwise
        """
        logger.info(
            f"Waiting for {expected_count} agents to be available in namespace {self.name}. "
            f"Timeout: {timeout} seconds"
        )

        try:
            for agents_available in TimeoutSampler(
                timeout=timeout,
                sleep=10,
                func=_check_agents_available,
                namespace=self.name,
                expected_count=expected_count,
            ):
                if agents_available:
                    logger.info(
                        f"Expected number of agents ({expected_count}) are available "
                        f"in namespace {self.name}"
                    )
                    return True
        except TimeoutExpiredError:
            logger.error(
                f"Timeout waiting for {expected_count} agents to be available "
                f"in namespace {self.name} after {timeout} seconds"
            )
            return False

    @config.run_with_provider_context_if_available
    def get_agents_external_ip_list(self):
        """
        Get the external IP address of the agent machines
        Any network masks (CIDR, e.g. "/24") are stripped from the addresses.

        Returns:
            list: List of IPv4 addresses (possibly empty)
        """
        infraenv_obj = OCP(kind=constants.INFRA_ENV, namespace=self.name)
        infraenv_list = infraenv_obj.get().get("items", [])

        if not infraenv_list:
            logger.warning(f"No InfraEnv found in namespace {self.name}")
            return []

        agent_obj = OCP(kind=constants.HOSTED_CLUSTER_AGENT, namespace=self.name)
        agents_list = agent_obj.get().get("items", [])

        if not agents_list:
            logger.warning(f"No agents found in namespace {self.name}")
            return []

        ips = set()

        # Collect IPv4 addresses from all agents' interfaces. Be flexible with key names
        for agent in agents_list:
            interfaces = (
                agent.get("status", {}).get("inventory", {}).get("interfaces", [])
            )
            if not interfaces:
                # Some agents may not have inventory/interfaces populated yet
                continue

            for iface in interfaces:
                # Common key names used in different infra versions
                for key in (
                    "ipv4_addresses",
                    "ipV4Addresses",
                    "ipV4Address",
                    "ipv4Address",
                ):
                    addrs = iface.get(key)
                    if not addrs:
                        continue

                    # Ensure we iterate lists, but also accept single string
                    if isinstance(addrs, str):
                        addrs = [addrs]

                    for addr in addrs:
                        # addr may include CIDR mask (e.g., "192.168.1.10/24") - strip it
                        if not isinstance(addr, str):
                            continue
                        ip = addr.split("/")[0].strip()
                        if ip:
                            ips.add(ip)

        result = sorted(ips)
        if result:
            logger.info(f"External IP addresses of the agent machines: {result}")
        else:
            logger.warning(
                f"No external IPv4 addresses discovered for agents in namespace {self.name}"
            )

        return result

    @config.run_with_provider_context_if_available
    def create_host_inventory(self):
        """
        Create InfraEnv resource for host inventory. For every new Agent cluster there must be specific InfraEnv
        resource, which makes HostedClient attached to InfraEnv by design.

        Returns:
            An OCS instance of kind InfraEnv
        """
        # Create InfraEnv
        template_yaml = os.path.join(
            constants.TEMPLATE_DIR, "hosted-cluster", "infra-env.yaml"
        )
        infra_env_data = templating.load_yaml(file=template_yaml, multi_document=True)
        ssh_pub_file_path = os.path.expanduser(config.DEPLOYMENT["ssh_key"])
        with open(ssh_pub_file_path, "r") as ssh_key:
            ssh_pub_key = ssh_key.read().strip()
        # TODO: Add custom OS image details. Reference
        # https://access.redhat.com/documentation/en-us/red_hat_advanced_cluster_management_for_kubernetes/2.10
        # /html-single/clusters/index#create-host-inventory-cli-steps

        infra_env_namespace = self.name

        ocp_ns = OCP(kind="namespace")
        if ocp_ns.check_resource_existence(
            timeout=5, resource_name=infra_env_namespace, should_exist=True
        ):
            logger.warning(f"Project {infra_env_namespace} already exists")
        else:
            create_project(project_name=infra_env_namespace)

        ocp_infra_env = OCP(kind=constants.INFRA_ENV, namespace=infra_env_namespace)
        if ocp_infra_env.check_resource_existence(
            timeout=5, resource_name=self.name, should_exist=True
        ):
            logger.warning(f"InfraEnv {self.name} already exists in namespace.")
            return ocp_infra_env

        infra_env = None
        for data in infra_env_data:
            if data["kind"] == constants.INFRA_ENV:
                data["spec"]["sshAuthorizedKey"] = ssh_pub_key
                data["metadata"]["name"] = self.name
                # Create new secret in the namespace using the existing secret
                secret_obj = OCP(
                    kind=constants.SECRET,
                    resource_name="pull-secret",
                    namespace=constants.OPENSHIFT_CONFIG_NAMESPACE,
                )
                secret_info = secret_obj.get()
                secret_data = templating.load_yaml(constants.OCS_SECRET_YAML)
                secret_data["data"][".dockerconfigjson"] = secret_info["data"][
                    ".dockerconfigjson"
                ]
                secret_data["metadata"]["namespace"] = infra_env_namespace
                secret_data["metadata"]["name"] = "pull-secret"
                secret_manifest = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="pull_secret", delete=False
                )
                templating.dump_data_to_temp_yaml(secret_data, secret_manifest.name)
                # Create secret like this to avoid printing in logs
                exec_cmd(cmd=f"oc create -f {secret_manifest.name}")
            data["metadata"]["namespace"] = infra_env_namespace
            resource_obj = create_resource(**data)
            if data["kind"] == constants.INFRA_ENV:
                infra_env = resource_obj
        logger.info(f"Created InfraEnv {self.name}.")
        return infra_env

    @config.run_with_provider_context_if_available
    def wait_for_image_created_in_infraenv(self, timeout=300):
        """
        Wait for the image to be created in the InfraEnv using TimeoutSampler

        Args:
            timeout (int): Timeout in seconds, default 5 minutes (300 seconds)

        Returns:
            bool: True if image is created within timeout, False otherwise
        """
        logger.info(
            f"Waiting for image to be created in InfraEnv namespace '{self.name}'. "
            f"Timeout: {timeout} seconds"
        )

        for sample in TimeoutSampler(
            timeout=timeout, sleep=30, func=self._image_created_in_infraenv
        ):
            if sample:
                logger.info(f"Image successfully created in InfraEnv '{self.name}'")
                return True

        logger.error(
            f"Timeout waiting for image creation in InfraEnv '{self.name}' "
            f"after {timeout} seconds"
        )
        return False

    def _image_created_in_infraenv(self):
        """
        Check if the image is created in the InfraEnv

        Returns:
            bool: True if the image is created, False otherwise
        """

        infraenv_obj = OCP(kind=constants.INFRA_ENV, namespace=self.name)
        infraenv_list = infraenv_obj.get().get("items", [])

        if not infraenv_list:
            logger.warning(f"No InfraEnv found in namespace {self.name}")
            return False

        # we assume only one infraenv is created withing clients namsepace
        infraenv = infraenv_list[0]
        conditions = infraenv.get("status", {}).get("conditions", [])

        for condition in conditions:
            if condition.get("type") == "ImageCreated":
                status = condition.get("status", "")
                if status.lower() == "true":
                    logger.info(f"Image creation completed in InfraEnv {self.name}")
                    return True
                else:
                    logger.info(
                        f"ImageCreated condition status is {status} in InfraEnv {self.name}"
                    )
                    return False

        logger.warning(f"ImageCreated condition not found in InfraEnv {self.name}")
        return False
