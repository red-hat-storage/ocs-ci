import contextlib
import json
import os
import logging
from datetime import datetime
from copy import deepcopy
from packaging.version import parse as parse_version
from tempfile import NamedTemporaryFile
import time

from selenium.webdriver.common.by import By

from ocs_ci.deployment.hub_spoke import HostedClients
from ocs_ci.framework import config
from ocs_ci.framework.logger_helper import log_step
from ocs_ci.helpers.helpers import verify_nb_db_psql_version
from ocs_ci.deployment.deployment import (
    create_catalog_source,
    create_ocs_secret,
    Deployment,
)
from ocs_ci.utility.deployment import get_and_apply_idms_from_catalog
from ocs_ci.deployment.disconnected import prepare_disconnected_ocs_deployment
from ocs_ci.deployment.helpers.external_cluster_helpers import (
    ExternalCluster,
    get_external_cluster_client,
)
from ocs_ci.deployment.helpers.odf_deployment_helpers import (
    get_required_csvs,
    set_ceph_config,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.cluster import CephCluster, CephHealthMonitor
from ocs_ci.ocs import defaults
from ocs_ci.ocs.defaults import (
    EXTERNAL_CLUSTER_USER,
    MUST_GATHER_UPSTREAM_IMAGE,
    MUST_GATHER_UPSTREAM_TAG,
)
from ocs_ci.ocs.ocp import get_images, OCP
from ocs_ci.ocs.resources.catalog_source import CatalogSource, disable_specific_source
from ocs_ci.ocs.resources.daemonset import DaemonSet
from ocs_ci.ocs.resources.csv import (
    CSV,
    check_all_csvs_are_succeeded,
    get_csvs_start_with_prefix,
)
from ocs_ci.ocs.resources.install_plan import wait_for_install_plan_and_approve
from ocs_ci.ocs.resources.pod import (
    get_noobaa_pods,
    verify_pods_upgraded,
)
from ocs_ci.ocs.node import get_worker_nodes
from ocs_ci.ocs.resources.packagemanifest import (
    get_selector_for_ocs_operator,
    PackageManifest,
)
from ocs_ci.ocs.resources.storage_cluster import (
    get_osd_count,
    mcg_only_install_verification,
    ocs_install_verification,
)
from ocs_ci.ocs.utils import setup_ceph_toolbox, get_expected_nb_db_psql_version
from ocs_ci.utility import version
from ocs_ci.utility.prometheus import alert_collection
from ocs_ci.utility.reporting import update_live_must_gather_image
from ocs_ci.utility.retry import retry
from ocs_ci.utility.rgwutils import get_rgw_count
from ocs_ci.utility.utils import (
    decode,
    exec_cmd,
    get_latest_ds_olm_tag,
    get_next_version_available_for_upgrade,
    get_ocs_version_from_image,
    load_config_file,
    TimeoutSampler,
    parse_k8s_timestamp,
    wait_for_machineconfigpool_status,
)
from ocs_ci.utility.secret import link_all_sa_and_secret_and_delete_pods
from ocs_ci.utility.templating import dump_data_to_temp_yaml
from ocs_ci.ocs.exceptions import (
    TimeoutException,
    ExternalClusterRGWAdminOpsUserException,
    CSVNotFound,
    UnexpectedCatalogBuildException,
    ChannelNotFound,
)
from ocs_ci.ocs.ui.base_ui import logger, login_ui
from ocs_ci.ocs.ui.views import locators, ODF_OPERATOR
from ocs_ci.utility.utils import get_ocp_version
from ocs_ci.ocs.ui.deployment_ui import DeploymentUI
from ocs_ci.ocs.ui.validation_ui import ValidationUI
from ocs_ci.utility.ibmcloud import run_ibmcloud_cmd

log = logging.getLogger(__name__)


def list_df_repo_idms():
    """
    Return a list of df-repo IDMS objects sorted by creation time (oldest first).
    Each item is a dict: {'name': str, 'created': datetime, 'raw_ts': str}

    Returns:
        list[dict]: list of sorted df-repo IDMS objects

    """
    ocp_idms = OCP(kind=constants.IMAGEDIGESTMIRRORSET)
    data = ocp_idms.get() or {}
    items = data.get("items", [])

    results = []
    for it in items:
        meta = it.get("metadata", {})
        name = meta.get("name", "")
        if not name.startswith("df-repo-"):
            continue
        ts = meta.get("creationTimestamp")
        created = parse_k8s_timestamp(ts) if ts else datetime.min
        results.append({"name": name, "created": created, "raw_ts": ts})
    results.sort(key=lambda x: x["created"])
    return results


def get_latest_df_repo_idms_name():
    """
    Return the name of the newest df-repo ImageDigestMirrorSet, or None if none present.
    """
    df_repo_idms = list_df_repo_idms()
    return df_repo_idms[-1]["name"] if df_repo_idms else None


def prune_old_df_repo_idms(keep_latest: int = 1, force_delete_pods: bool = False):
    """
    Delete older df-repo ImageDigestMirrorSet objects, keeping the newest N (default 1).
    If there is 0 or 1 df-repo IDMS, nothing is deleted.

    Args:
        keep_latest (int): number of latest df-repo IDMS to keep
        force_delete_pods (bool): whether to force delete pods during MCO wait

    Returns:
        list[str] of deleted names

    """
    df_repo_idms = list_df_repo_idms()
    if len(df_repo_idms) <= keep_latest:
        log.info(
            f"df-repo IDMS count ({len(df_repo_idms)}) <= keep_latest ({keep_latest}); nothing to delete."
        )
        return []

    to_delete = [x["name"] for x in df_repo_idms[:-keep_latest]]
    ocp_idms = OCP(kind=constants.IMAGEDIGESTMIRRORSET)
    for name in to_delete:
        log.info(f"Deleting old df-repo ImageDigestMirrorSet {name}")
        ocp_idms.delete(resource_name=name)

    num_nodes = (
        config.ENV_DATA["worker_replicas"]
        + config.ENV_DATA["master_replicas"]
        + config.ENV_DATA.get("infra_replicas", 0)
    )
    timeout = 2800 if num_nodes > 6 else 1900
    wait_for_machineconfigpool_status(
        node_type="all", timeout=timeout, force_delete_pods=force_delete_pods
    )

    return to_delete


def _patch_max_openshift_version_in_annotation(annotation_value, target_version):
    """
    Parse a JSON annotation string containing olm.maxOpenShiftVersion
    and replace its value with target_version.

    Args:
        annotation_value (str): JSON string from CSV annotation
        target_version (str): New maxOpenShiftVersion value

    Returns:
        str: Updated JSON string, or None if no change was needed

    """
    try:
        data = json.loads(annotation_value)
    except (json.JSONDecodeError, TypeError):
        log.warning("Failed to parse annotation value as JSON: %s", annotation_value)
        return None

    changed = False
    if isinstance(data, list):
        for entry in data:
            if (
                isinstance(entry, dict)
                and entry.get("type") == "olm.maxOpenShiftVersion"
            ):
                if entry.get("value") != target_version:
                    entry["value"] = target_version
                    changed = True
    elif isinstance(data, dict):
        props = data.get("properties", [])
        if not isinstance(props, list):
            log.warning(
                "Unexpected type for 'properties' in annotation: %s",
                type(props).__name__,
            )
            return None
        for entry in props:
            if (
                isinstance(entry, dict)
                and entry.get("type") == "olm.maxOpenShiftVersion"
            ):
                if entry.get("value") != target_version:
                    entry["value"] = target_version
                    changed = True

    return json.dumps(data) if changed else None


def patch_csv_max_openshift_version(target_version, csv_prefixes=None, namespace=None):
    """
    Patch maxOpenShiftVersion in olm.properties and
    operatorframework.io/properties annotations on ODF CSVs.

    During EUS-to-EUS upgrades, ODF CSVs restrict OCP upgrades via the
    maxOpenShiftVersion annotation. This patches the restriction so that
    OCP can advance to the target version.

    Args:
        target_version (str): The maxOpenShiftVersion value to set
            (e.g., "4.22")
        csv_prefixes (list): CSV name prefixes to patch. Defaults to
            config UPGRADE.eus_csvs_to_patch or
            ["odf-operator", "odf-dependencies"].
        namespace (str): Namespace where CSVs live. Defaults to
            config ENV_DATA.cluster_namespace.

    """
    if csv_prefixes is None:
        csv_prefixes = config.UPGRADE.get(
            "eus_csvs_to_patch", ["odf-operator", "odf-dependencies"]
        )
    if namespace is None:
        namespace = config.ENV_DATA["cluster_namespace"]

    log.info(
        "EUS upgrade: patching maxOpenShiftVersion to %s on CSVs "
        "matching prefixes %s in namespace %s",
        target_version,
        csv_prefixes,
        namespace,
    )

    annotation_keys = ["olm.properties", "operatorframework.io/properties"]
    csv_ocp = OCP(kind="csv", namespace=namespace)

    for prefix in csv_prefixes:
        matching_csvs = get_csvs_start_with_prefix(prefix, namespace)
        if not matching_csvs:
            log.warning("No CSVs found matching prefix %s", prefix)
            continue

        for csv_data in matching_csvs:
            csv_name = csv_data["metadata"]["name"]
            annotations = csv_data.get("metadata", {}).get("annotations", {})

            for ann_key in annotation_keys:
                ann_value = annotations.get(ann_key)
                if not ann_value:
                    continue

                updated = _patch_max_openshift_version_in_annotation(
                    ann_value, target_version
                )
                if updated is None:
                    log.info(
                        "No maxOpenShiftVersion change needed in %s "
                        "annotation on CSV %s",
                        ann_key,
                        csv_name,
                    )
                    continue

                escaped = json.dumps(updated)
                patch_str = (
                    f'{{"metadata":{{"annotations":' f'{{"{ann_key}":{escaped}}}}}}}'
                )
                log.info(
                    "Patching annotation %s on CSV %s to allow "
                    "maxOpenShiftVersion %s",
                    ann_key,
                    csv_name,
                    target_version,
                )
                csv_ocp.patch(
                    resource_name=csv_name,
                    params=patch_str,
                    format_type="merge",
                )

    log.info("EUS upgrade: maxOpenShiftVersion patch complete")


def get_upgrade_image_info(old_csv_images, new_csv_images):
    """
    Log the info about the images which are going to be upgraded.

    Args:
        old_csv_images (dict): dictionary with the old images from pre upgrade CSV
        new_csv_images (dict): dictionary with the post upgrade images

    Returns:
        tuple: with three sets which contain those types of images
            old_images_for_upgrade - images which should be upgraded
            new_images_to_upgrade - new images to which upgrade
            unchanged_images - unchanged images without upgrade

    """
    old_csv_images = set(old_csv_images.values())
    new_csv_images = set(new_csv_images.values())
    # Ignore the same SHA images for BZ:
    # https://bugzilla.redhat.com/show_bug.cgi?id=1994007
    for old_image in old_csv_images.copy():
        old_image_sha = None
        if constants.SHA_SEPARATOR in old_image:
            _, old_image_sha = old_image.split(constants.SHA_SEPARATOR)
        if old_image_sha:
            for new_image in new_csv_images:
                if old_image_sha in new_image:
                    log.info(
                        f"There is a new image: {new_image} with the same SHA "
                        f"which is the same as the old image: {old_image}. "
                        "This image will be ignored because of this BZ: 1994007"
                    )
                    old_csv_images.remove(old_image)
    old_images_for_upgrade = old_csv_images - new_csv_images
    log.info(
        f"Old images which are going to be upgraded: "
        f"{sorted(old_images_for_upgrade)}"
    )
    new_images_to_upgrade = new_csv_images - old_csv_images
    log.info(f"New images for upgrade: " f"{sorted(new_images_to_upgrade)}")
    unchanged_images = old_csv_images.intersection(new_csv_images)
    log.info(f"Unchanged images after upgrade: " f"{sorted(unchanged_images)}")
    return (
        old_images_for_upgrade,
        new_images_to_upgrade,
        unchanged_images,
    )


@retry(ValueError, tries=20, delay=30, backoff=1)
def get_expected_noobaa_pod_count(upgrade_version):
    """
    Verify if all the images of OCS objects got upgraded

    Args:
        upgrade_version (packaging.version.Version): version of OCS

    Returns:
        int: number of expected noobaa pods

    """
    expected_noobaa_pods = [
        "noobaa-core-0",
        "noobaa-operator",
        "noobaa-db-pg-cluster-1",
        "noobaa-db-pg-cluster-2",
    ]
    if upgrade_version >= parse_version("4.23"):
        expected_noobaa_pods.append("noobaa-core-1")

    endpoint_count = 0
    noobaa_pod_obj = get_noobaa_pods()
    noobaa_pod_names = [pod.name for pod in noobaa_pod_obj]
    logger.info(f"Current noobaa pods under validation: {noobaa_pod_names}")
    for pod in noobaa_pod_obj:
        if "pv-backingstore" in pod.name:
            expected_noobaa_pods.append(pod.name)
        if upgrade_version >= parse_version("4.19"):
            if "noobaa-default-backing-store" in pod.name:
                logger.info(
                    "In some cases like MCG only or HCI we are counting noobaa-default-backing-store"
                )
                expected_noobaa_pods.append(pod.name)
            if "cnpg-controller-manager" in pod.name:
                expected_noobaa_pods.append(pod.name)
        if upgrade_version >= parse_version("5.1"):
            if "noobaa-bg-workers" in pod.name:
                expected_noobaa_pods.append(pod.name)
        if "noobaa-endpoint" in pod.name:
            endpoint_count += 1
            expected_noobaa_pods.append(pod.name)

    noobaa = OCP(kind="noobaa", namespace=config.ENV_DATA["cluster_namespace"])
    resource = noobaa.get()["items"][0]
    endpoints = resource.get("spec", {}).get("endpoints", {})
    max_endpoints = endpoints.get("maxCount", constants.MAX_NB_ENDPOINT_COUNT)
    min_endpoints = endpoints.get(
        "minCount", constants.MIN_NB_ENDPOINT_COUNT_POST_DEPLOYMENT
    )

    if not (min_endpoints <= endpoint_count <= max_endpoints):
        raise ValueError(
            f"Endpoint pod count {endpoint_count} not in allowed range [{min_endpoints}, {max_endpoints}]"
        )

    if len(noobaa_pod_obj) != len(expected_noobaa_pods):
        raise ValueError(
            f"Expected noobaa pods: {expected_noobaa_pods} do not match actual noobaa pods: {noobaa_pod_names}"
        )
    return len(noobaa_pod_obj)


@retry(Exception, tries=3, delay=60, backoff=1)
def verify_noobaa_pods_upgraded(old_images, upgrade_version):
    """
    Verify noobaa pods are upgraded

    Args:
        old_images (set): set with old images
        upgrade_version (packaging.version.Version): version of OCS

    """
    noobaa_pods = get_expected_noobaa_pod_count(upgrade_version)
    noobaa_db_psql_version = get_expected_nb_db_psql_version()
    ignore_psql_12_verification = (
        int(noobaa_db_psql_version) != constants.NOOBAA_POSTGRES_12_VERSION
    )

    num_nodes = (
        config.ENV_DATA["worker_replicas"]
        + config.ENV_DATA["master_replicas"]
        + config.ENV_DATA.get("infra_replicas", 0)
    )
    timeout = 600 if num_nodes < 6 else 900
    # Workaround: In EUS-to-EUS upgrades to ODF 4.22+ the noobaa-core pod takes
    # considerably longer to roll to the new image (the NooBaa DB is migrated to
    # a CNPG-managed PostgreSQL cluster and noobaa-core only rolls once that
    # migration completes). Extend the timeout for this scenario.
    if config.UPGRADE.get("eus_upgrade") and upgrade_version >= parse_version("4.22"):
        timeout = max(timeout, 1800)

    verify_pods_upgraded(
        old_images,
        selector=constants.NOOBAA_APP_LABEL,
        count=noobaa_pods,
        timeout=timeout,
        ignore_psql_12_verification=ignore_psql_12_verification,
    )


def verify_image_versions(old_images, upgrade_version, version_before_upgrade):
    """
    Verify if all the images of OCS objects got upgraded

    Args:
        old_images (set): set with old images
        upgrade_version (packaging.version.Version): version of OCS
        version_before_upgrade (float): version of OCS before upgrade

    """
    # Get all worker nodes for CSI nodeplugin count (they run on all workers, not just storage-labeled)
    all_worker_nodes = get_worker_nodes(skip_master_nodes=False)
    number_of_all_worker_nodes = len(all_worker_nodes)
    verify_pods_upgraded(old_images, selector=constants.OCS_OPERATOR_LABEL)
    if not (
        config.ENV_DATA.get("mcg_only_deployment")
        and (
            upgrade_version >= parse_version("4.20")
            or (
                version_before_upgrade == parse_version("4.19")
                and upgrade_version == parse_version("4.19")
            )
        )
    ):
        verify_pods_upgraded(old_images, selector=constants.OPERATOR_LABEL)
    verify_noobaa_pods_upgraded(old_images, upgrade_version)
    if not config.ENV_DATA.get("mcg_only_deployment"):
        odf_running_version = version.get_ocs_version_from_csv(only_major_minor=True)
        # cephfs and rbdplugin label and count
        csi_cephfsplugin_label = constants.CSI_CEPHFSPLUGIN_LABEL
        csi_rbdplugin_label = constants.CSI_RBDPLUGIN_LABEL
        csi_cephfsplugin_provisioner_label = (
            constants.CSI_CEPHFSPLUGIN_PROVISIONER_LABEL
        )
        csi_rbdplugin_provisioner_label = constants.CSI_RBDPLUGIN_PROVISIONER_LABEL
        # CSI nodeplugin pods run on ALL worker nodes (including app nodes), not just storage-labeled nodes
        count_csi_cephfsplugin_label = count_csi_rbdplugin_label = (
            number_of_all_worker_nodes
        )
        if odf_running_version >= version.VERSION_4_19:
            csi_cephfsplugin_label = constants.CSI_CEPHFSPLUGIN_LABEL_419
            csi_rbdplugin_label = constants.CSI_RBDPLUGIN_LABEL_419
            csi_cephfsplugin_provisioner_label = (
                constants.CSI_CEPHFSPLUGIN_PROVISIONER_LABEL_419
            )
            csi_rbdplugin_provisioner_label = (
                constants.CSI_RBDPLUGIN_PROVISIONER_LABEL_419
            )
            # CSI nodeplugin pods run on ALL worker nodes (including app nodes), not just storage-labeled nodes
            count_csi_cephfsplugin_label = count_csi_rbdplugin_label = (
                number_of_all_worker_nodes
            )
        else:
            log.info(
                f"Label for cephfsplugin and rbdplugin are {csi_cephfsplugin_label} and {csi_rbdplugin_label}"
            )
        verify_pods_upgraded(
            old_images,
            selector=csi_cephfsplugin_label,
            count=count_csi_cephfsplugin_label,
        )
        verify_pods_upgraded(
            old_images, selector=csi_cephfsplugin_provisioner_label, count=2
        )
        verify_pods_upgraded(
            old_images,
            selector=csi_rbdplugin_label,
            count=count_csi_rbdplugin_label,
        )
        verify_pods_upgraded(
            old_images, selector=csi_rbdplugin_provisioner_label, count=2
        )
    if not (
        config.DEPLOYMENT.get("external_mode")
        or config.ENV_DATA.get("mcg_only_deployment")
    ):
        mon_count = 3
        if config.DEPLOYMENT.get("arbiter_deployment"):
            mon_count = 5
        verify_pods_upgraded(
            old_images,
            selector=constants.MON_APP_LABEL,
            count=mon_count,
            timeout=820,
        )
        mgr_count = constants.MGR_COUNT_415
        if upgrade_version < parse_version("4.15"):
            mgr_count = constants.MGR_COUNT
        verify_pods_upgraded(
            old_images, selector=constants.MGR_APP_LABEL, count=mgr_count
        )
        osd_timeout = 600 if upgrade_version >= parse_version("4.5") else 750
        osd_count = get_osd_count()
        # In the debugging issue:
        # https://github.com/red-hat-storage/ocs-ci/issues/5031
        # Noticed that it's taking about 1 more minute from previous check till actual
        # OSD pods getting restarted.
        # Hence adding sleep here for 120 seconds to be sure, OSD pods upgrade started.
        log.info("Waiting for 2 minutes before start checking OSD pods")
        time.sleep(120)
        verify_pods_upgraded(
            old_images,
            selector=constants.OSD_APP_LABEL,
            count=osd_count,
            timeout=osd_timeout * osd_count,
        )
        verify_pods_upgraded(old_images, selector=constants.MDS_APP_LABEL, count=2)
        if config.ENV_DATA.get("platform") in constants.ON_PREM_PLATFORMS:
            rgw_count = get_rgw_count()
            verify_pods_upgraded(
                old_images,
                selector=constants.RGW_APP_LABEL,
                count=rgw_count,
            )
    if upgrade_version >= parse_version("4.6"):
        skip_metrics_exporter = upgrade_version >= parse_version("4.21") and (
            config.DEPLOYMENT.get("external_mode")
            or config.ENV_DATA.get("mcg_only_deployment")
        )
        if not skip_metrics_exporter:
            verify_pods_upgraded(old_images, selector=constants.OCS_METRICS_EXPORTER)
        else:
            log.info(
                "Skipping ocs-metrics-exporter upgrade verification for ODF 4.21 "
                "external mode deployment due to bug DFBUGS-5811"
            )


class OCSUpgrade(object):
    """
    OCS Upgrade helper class

    """

    def __init__(
        self,
        namespace,
        version_before_upgrade,
        ocs_registry_image,
        upgrade_in_current_source,
    ):
        self.namespace = namespace
        self._version_before_upgrade = version_before_upgrade
        self._ocs_registry_image = ocs_registry_image
        self.upgrade_in_current_source = upgrade_in_current_source
        self.subscription_plan_approval = config.DEPLOYMENT.get(
            "subscription_plan_approval"
        )
        self.ocp_version = get_ocp_version()
        if config.UPGRADE.get("ui_upgrade"):
            self.validation_loc = locators[self.ocp_version]["validation"]

    @property
    def version_before_upgrade(self):
        return self._version_before_upgrade

    @property
    def ocs_registry_image(self):
        return self._ocs_registry_image

    @ocs_registry_image.setter
    def ocs_registry_image(self, value):
        self._ocs_registry_image = value

    def get_upgrade_version(self):
        """
        Getting the required upgrade version

        Returns:
            str: version to be upgraded

        """
        upgrade_version = config.UPGRADE.get(
            "upgrade_ocs_version", self.version_before_upgrade
        )
        if self.ocs_registry_image:
            upgrade_version = get_ocs_version_from_image(self.ocs_registry_image)

        return upgrade_version

    def get_parsed_versions(self):
        """
        Getting parsed version names, current version, and upgrade version

        Returns:
            tuple: contains 2 strings with parsed names of current version
                and upgrade version

        """
        parsed_version_before_upgrade = parse_version(self.version_before_upgrade)
        parsed_upgrade_version = parse_version(self.get_upgrade_version())

        return parsed_version_before_upgrade, parsed_upgrade_version

    def load_version_config_file(self, upgrade_version):
        """
        Loads config file to the ocs-ci config with upgrade version

        Args:
            upgrade_version: (str): version to be upgraded

        """

        live_deployment = config.DEPLOYMENT["live_deployment"]
        upgrade_in_same_source = config.UPGRADE.get("upgrade_in_current_source", False)
        version_change = self.get_parsed_versions()[1] > self.get_parsed_versions()[0]
        # When upgrading to internal build of same version, we usually deploy from GAed (live) version.
        # In this case, we need to reload config to get internal must-gather image back to default.
        reload_config = (
            not version_change and live_deployment and not upgrade_in_same_source
        )
        if version_change or reload_config:
            version_config_file = os.path.join(
                constants.OCS_VERSION_CONF_DIR, f"ocs-{upgrade_version}.yaml"
            )
            log.info(f"Reloading config file for OCS/ODF version: {upgrade_version}.")
            load_config_file(version_config_file)
        else:
            log.info(
                f"Upgrade version {upgrade_version} is not higher than old version:"
                f" {self.version_before_upgrade}, config file will not be loaded"
            )
        # For IBM ROKS cloud, there is no possibility to use internal build of must gather image.
        # If we are not testing the live upgrade, then we will need to change images to the upsream.
        managed_ibmcloud_platform = (
            config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"] == "managed"
        )
        use_upstream_mg_image = managed_ibmcloud_platform and not upgrade_in_same_source
        if (
            (live_deployment and upgrade_in_same_source)
            or (managed_ibmcloud_platform and not use_upstream_mg_image)
            or config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM
        ):
            update_live_must_gather_image()
        elif use_upstream_mg_image:
            config.REPORTING["ocs_must_gather_image"] = MUST_GATHER_UPSTREAM_IMAGE
            config.REPORTING["ocs_must_gather_latest_tag"] = MUST_GATHER_UPSTREAM_TAG
        else:
            must_gather_image = config.REPORTING["default_ocs_must_gather_image"]
            must_gather_tag = config.REPORTING["default_ocs_must_gather_latest_tag"]
            log.info(
                f"Reloading to default must gather image: {must_gather_image}:{must_gather_tag}"
            )
            config.REPORTING["ocs_must_gather_image"] = must_gather_image
            config.REPORTING["ocs_must_gather_latest_tag"] = must_gather_tag

    def get_csv_name_pre_upgrade(self, resource_name=None):
        """
        Get pre-upgrade CSV name

        Ealier we used to depend on packagemanifest to find the pre-upgrade
        csv name. Due to issues in catalogsource where csv names were not shown properly once
        catalogsource for upgrade version has been created, we are taking new approach of
        finding csv name from csv list and also look for pre-upgrade ocs version for finding out
        the actual csv

        Args:
            resource_name (str): Operator package name. Defaults to odf-operator.

        """
        if resource_name is None:
            resource_name = defaults.ODF_OPERATOR_NAME
        csv_name = None
        csv_list = get_csvs_start_with_prefix(resource_name, namespace=self.namespace)
        for csv in csv_list:
            if resource_name in csv.get("metadata").get("name"):
                logger.info(
                    "searching for pre-upgrade csv with version: "
                    f"{config.PREUPGRADE_CONFIG.get('ENV_DATA').get('ocs_version')}"
                )
                if config.PREUPGRADE_CONFIG.get("ENV_DATA").get(
                    "ocs_version"
                ) in csv.get("metadata").get("name"):
                    csv_name = csv.get("metadata").get("name")
                    return csv_name
        raise CSVNotFound(f"No preupgrade CSV found for {resource_name}")

    def get_pre_upgrade_image(self, csv_name_pre_upgrade):
        """
        Getting all OCS cluster images, before upgrade

        Args:
            csv_name_pre_upgrade: (str): OCS operator name

        Returns:
            dict: Contains all OCS cluster images
                dict keys: Image name
                dict values: Image full path

        """
        csv_name_pre_upgrade = csv_name_pre_upgrade
        log.info(f"CSV name before upgrade is: {csv_name_pre_upgrade}")
        csv_pre_upgrade = CSV(
            resource_name=csv_name_pre_upgrade, namespace=self.namespace
        )
        return get_images(csv_pre_upgrade.get())

    def set_upgrade_channel(self, resource_name=None):
        """
        Wait for the new package manifest for upgrade.

        Args:
            resource_name (str): Operator package name. Defaults to odf-operator.

        Returns:
            str: OCS subscription channel

        """
        # Check if channel is already configured (required for unreleased versions)
        channel = config.DEPLOYMENT.get("ocs_csv_channel")
        if channel:
            log.info(f"Using pre-configured channel: {channel}")
            return channel

        # For released versions, query packagemanifest for default channel
        if resource_name is None:
            resource_name = defaults.ODF_OPERATOR_NAME

        operator_selector = get_selector_for_ocs_operator()
        package_manifest = PackageManifest(
            resource_name=resource_name,
            selector=operator_selector,
        )
        package_manifest.wait_for_resource(timeout=120)
        channel = package_manifest.get_default_channel()

        return channel

    def update_subscription(self, channel):
        """
        Updating OCS operator subscription

        Args:
            channel: (str): OCS subscription channel

        """
        subscription_name = constants.ODF_SUBSCRIPTION
        kind_name = "subscription.operators.coreos.com"
        subscription = OCP(
            resource_name=subscription_name,
            kind=kind_name,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        current_ocs_source = subscription.data["spec"]["source"]
        log.info(f"Current OCS subscription source: {current_ocs_source}")
        ocs_source = (
            current_ocs_source
            if self.upgrade_in_current_source
            else constants.OPERATOR_CATALOG_SOURCE_NAME
        )
        patch_subscription_cmd = (
            f"patch {kind_name} {subscription_name} "
            f'-n {self.namespace} --type merge -p \'{{"spec":{{"channel": '
            f'"{channel}", "source": "{ocs_source}"}}}}\''
        )
        subscription.exec_oc_cmd(patch_subscription_cmd, out_yaml_format=False)

    def check_if_upgrade_completed(self, channel, csv_name_pre_upgrade):
        """
        Checks if OCS operator finishes it's upgrade

        Args:
            channel: (str): OCS subscription channel
            csv_name_pre_upgrade: (str): OCS operator name

        Returns:
            bool: True if upgrade completed, False otherwise

        """
        if not check_all_csvs_are_succeeded(self.namespace):
            log.warning("One of CSV is still not upgraded!")
            return False
        operator_selector = get_selector_for_ocs_operator()
        package_manifest = PackageManifest(
            resource_name=defaults.ODF_OPERATOR_NAME,
            selector=operator_selector,
            subscription_plan_approval=self.subscription_plan_approval,
        )
        csv_name_post_upgrade = package_manifest.get_current_csv(channel)
        if csv_name_post_upgrade == csv_name_pre_upgrade:
            log.info(f"CSV is still: {csv_name_post_upgrade}")
            return False
        else:
            log.info(f"CSV now upgraded to: {csv_name_post_upgrade}")
            return True

    def get_images_post_upgrade(
        self,
        channel,
        pre_upgrade_images,
        upgrade_version,
        resource_name=None,
    ):
        """
        Checks if all images of OCS cluster upgraded,
            and return list of all images if upgrade success

        Args:
            channel: (str): OCS subscription channel
            pre_upgrade_images: (dict): Contains all OCS cluster images
            upgrade_version: (str): version to be upgraded
            resource_name (str): Operator package name. Defaults to odf-operator.

        Returns:
            set: Contains full path of OCS cluster old images

        """
        if resource_name is None:
            resource_name = defaults.ODF_OPERATOR_NAME
        operator_selector = get_selector_for_ocs_operator()
        package_manifest = PackageManifest(
            resource_name=resource_name,
            selector=operator_selector,
            subscription_plan_approval=self.subscription_plan_approval,
        )
        csv_name_post_upgrade = package_manifest.get_current_csv(channel)
        csv_post_upgrade = CSV(
            resource_name=csv_name_post_upgrade, namespace=self.namespace
        )
        log.info(f"Waiting for CSV {csv_name_post_upgrade} to be in succeeded state")

        # Workaround for patching missing ceph-rook-tools pod after upgrade
        if self.version_before_upgrade == "4.2" and upgrade_version == "4.3":
            log.info("Force creating Ceph toolbox after upgrade 4.2 -> 4.3")
            setup_ceph_toolbox(force_setup=True)
        # End of workaround

        if config.DEPLOYMENT.get("external_mode") or config.ENV_DATA.get(
            "mcg_only_deployment"
        ):
            timeout = 200
        else:
            timeout = 200 * get_osd_count()
        csv_post_upgrade.wait_for_phase("Succeeded", timeout=timeout)

        post_upgrade_images = get_images(csv_post_upgrade.get())
        old_images, _, _ = get_upgrade_image_info(
            pre_upgrade_images, post_upgrade_images
        )

        return old_images

    def set_upgrade_images(self):
        """
        Set images for upgrade

        """
        ocs_catalog = CatalogSource(
            resource_name=constants.OPERATOR_CATALOG_SOURCE_NAME,
            namespace=constants.MARKETPLACE_NAMESPACE,
        )
        stage_testing = config.DEPLOYMENT.get("stage_rh_osbs")
        konflux_build = config.DEPLOYMENT.get("konflux_build")
        if konflux_build and stage_testing:
            log_step("Creating stage TagMirrorSet")
            exec_cmd(f"oc apply -f {constants.STAGE_TAG_MIRROR_SET_YAML}")
            log_step("Creating stage ImageDigestMirrorSet")
            exec_cmd(f"oc apply -f {constants.STAGE_IMAGE_DIGEST_MIRROR_SET_YAML}")
            log_step("Sleeping 60 seconds after applying tag mirror set.")
            time.sleep(60)
            log_step("Waiting max 50 mins for master MCP to get updated")
            exec_cmd(
                "oc wait --for=condition=Updated --timeout=50m mcp/master", timeout=3600
            )
            log_step("Waiting max 30 mins for worker MCP to get updated")
            exec_cmd(
                "oc wait --for=condition=Updated --timeout=30m mcp/worker", timeout=2100
            )
            return
        if not self.upgrade_in_current_source:
            disable_specific_source(constants.OPERATOR_CATALOG_SOURCE_NAME)
            if not ocs_catalog.is_exist():
                log.info("OCS catalog source doesn't exist. Creating new one.")
                create_catalog_source(self.ocs_registry_image, ignore_upgrade=True)
                if config.ENV_DATA.get("platform", "").lower() not in (
                    constants.HCI_PROVIDER_CLIENT_PLATFORMS
                ):
                    prune_old_df_repo_idms()
                else:
                    log.info(
                        "Skipping IDMS pruning during upgrade on "
                        "provider/client platform to avoid "
                        "simultaneous MCP rollout on all workers"
                    )
                # We can return here as new CatalogSource contains right images
                return
            image_url = ocs_catalog.get_image_url()
            image_tag = ocs_catalog.get_image_name()
            log.info(f"Current image is: {image_url}, tag: {image_tag}")
            version_change = (
                self.get_parsed_versions()[1] > self.get_parsed_versions()[0]
            )
            if self.ocs_registry_image:
                image_url, new_image_tag = self.ocs_registry_image.rsplit(":", 1)
            elif config.UPGRADE.get("upgrade_to_latest", True) or version_change:
                new_image_tag = get_latest_ds_olm_tag()
            else:
                new_image_tag = get_next_version_available_for_upgrade(image_tag)
            cs_data = deepcopy(ocs_catalog.data)
            image_for_upgrade = ":".join([image_url, new_image_tag])
            log.info(f"Image: {image_for_upgrade} will be used for upgrade.")
            cs_data["spec"]["image"] = image_for_upgrade

            with NamedTemporaryFile() as cs_yaml:
                dump_data_to_temp_yaml(cs_data, cs_yaml.name)
                ocs_catalog.apply(cs_yaml.name)
                if not config.DEPLOYMENT.get("disconnected"):
                    # on Disconnected cluster, ICSP /IDMS from the ocs-registry image is not needed/valid
                    get_and_apply_idms_from_catalog(f"{image_url}:{new_image_tag}")
                    if config.ENV_DATA.get("platform", "").lower() not in (
                        constants.HCI_PROVIDER_CLIENT_PLATFORMS
                    ):
                        prune_old_df_repo_idms()
                    else:
                        log.info(
                            "Skipping IDMS pruning during upgrade on "
                            "provider/client platform to avoid "
                            "simultaneous MCP rollout on all workers"
                        )

                # Wait for catalog source to be ready
                log.info("Waiting for catalog source to be ready after update.")
                ocs_catalog.wait_for_state("READY", timeout=480)
                log.info("Catalog source is ready.")


def run_ocs_upgrade(
    operation=None,
    upgrade_stats=None,
    threading_lock=None,
    *operation_args,
    **operation_kwargs,
):
    """
    Run upgrade procedure of OCS cluster

    Args:
        operation: (function): Function to run
        upgrade_stats: (dict): Dictionary where can be stored statistics
            gathered during the upgrade
        threading_lock: (threading.RLock): Lock used for synchronization of the
            threads in Prometheus calls. When provided, alerts fired during the
            upgrade are collected and stored in
            upgrade_stats["odf_upgrade"]["alerts"].
        operation_args: (iterable): Function's arguments
        operation_kwargs: (map): Function's keyword arguments

    """
    namespace = config.ENV_DATA["cluster_namespace"]
    platform = config.ENV_DATA["platform"]
    ceph_cluster = CephCluster()
    original_ocs_version = config.ENV_DATA.get("ocs_version")
    upgrade_in_current_source = config.UPGRADE.get("upgrade_in_current_source", False)
    upgrade_ocs = OCSUpgrade(
        namespace=config.ENV_DATA["cluster_namespace"],
        version_before_upgrade=original_ocs_version,
        ocs_registry_image=config.UPGRADE.get("upgrade_ocs_registry_image"),
        upgrade_in_current_source=upgrade_in_current_source,
    )
    upgrade_version = upgrade_ocs.get_upgrade_version()
    assert (
        upgrade_ocs.get_parsed_versions()[1] >= upgrade_ocs.get_parsed_versions()[0]
    ), (
        f"Version you would like to upgrade to: {upgrade_version} "
        f"is not higher or equal to the version you currently running: "
        f"{upgrade_ocs.version_before_upgrade}"
    )

    if config.UPGRADE.get("eus_upgrade"):
        eus_target = config.UPGRADE.get("eus_max_ocp_version_override")
        if eus_target:
            patch_csv_max_openshift_version(eus_target, namespace=namespace)
        else:
            log.warning(
                "EUS upgrade enabled but eus_max_ocp_version_override is not set, "
                "skipping maxOpenShiftVersion patch"
            )

    # Update values CSI_RBD_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE and CSI_CEPHFS_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE
    # in rook-ceph-operator-config configmap
    set_update_strategy()
    if upgrade_stats:
        # Since ODF 4.19 the CSI nodeplugin daemonsets are created by the
        # cephcsi-operator and their names differ from the older ones created
        # by the rook-ceph operator. On HCI provider/client platforms the new
        # names are used regardless of the ODF version.
        if (
            version.get_semantic_version(original_ocs_version, only_major_minor=True)
            >= version.VERSION_4_19
            or platform in constants.HCI_PROVIDER_CLIENT_PLATFORMS
        ):
            cephfs_daemonset_name = constants.DAEMONSET_CSI_CEPHFS
            rbd_daemonset_name = constants.DAEMONSET_CSI_RBD
        else:
            cephfs_daemonset_name = constants.DAEMONSET_CSI_CEPHFS_PRE_419
            rbd_daemonset_name = constants.DAEMONSET_CSI_RBD_PRE_419
        log.info(
            f"Collecting upgrade statistics from daemonsets {rbd_daemonset_name} "
            f"and {cephfs_daemonset_name}"
        )
        cephfs_daemonset = DaemonSet(
            resource_name=cephfs_daemonset_name,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        rbd_daemonset = DaemonSet(
            resource_name=rbd_daemonset_name,
            namespace=config.ENV_DATA["cluster_namespace"],
        )
        upgrade_stats["odf_upgrade"]["rbd_max_unavailable"] = 0
        upgrade_stats["odf_upgrade"]["cephfs_max_unavailable"] = 0

    # create external cluster object
    if config.DEPLOYMENT["external_mode"]:
        host, user, password, ssh_key = get_external_cluster_client()
        external_cluster = ExternalCluster(host, user, password, ssh_key)

    # For external cluster , create the secrets if upgraded version is 4.8
    if (
        config.DEPLOYMENT["external_mode"]
        and original_ocs_version == "4.7"
        and upgrade_version == "4.8"
    ):
        external_cluster.create_object_store_user()
        access_key = config.EXTERNAL_MODE.get("access_key_rgw-admin-ops-user", "")
        secret_key = config.EXTERNAL_MODE.get("secret_key_rgw-admin-ops-user", "")
        if not (access_key and secret_key):
            raise ExternalClusterRGWAdminOpsUserException(
                "Access and secret key for rgw-admin-ops-user not found"
            )
        cmd = (
            f'oc create secret generic --type="kubernetes.io/rook"'
            f' "rgw-admin-ops-user" --from-literal=accessKey={access_key} --from-literal=secretKey={secret_key}'
        )
        exec_cmd(cmd)

    csv_name_pre_upgrade = upgrade_ocs.get_csv_name_pre_upgrade()
    pre_upgrade_images = upgrade_ocs.get_pre_upgrade_image(csv_name_pre_upgrade)
    upgrade_ocs.load_version_config_file(upgrade_version)
    start_time = time.time()
    if config.DEPLOYMENT.get("disconnected") and not config.DEPLOYMENT.get(
        "disconnected_env_skip_image_mirroring"
    ):
        upgrade_ocs.ocs_registry_image = prepare_disconnected_ocs_deployment(
            upgrade=True
        )
        log.info(f"Disconnected upgrade - new image: {upgrade_ocs.ocs_registry_image}")

    # Collect alerts fired during the upgrade so that they can be checked by
    # post upgrade test cases.
    if threading_lock:
        alert_collector = alert_collection(
            threading_lock=threading_lock,
            alert_list=(
                upgrade_stats["odf_upgrade"].setdefault("alerts", [])
                if upgrade_stats is not None
                else None
            ),
            status=(
                upgrade_stats["odf_upgrade"].setdefault("alert_collection", {})
                if upgrade_stats is not None
                else None
            ),
            pre_existing_alert_list=(
                upgrade_stats["odf_upgrade"].setdefault("pre_existing_alerts", [])
                if upgrade_stats is not None
                else None
            ),
        )
    else:
        log.warning(
            "threading_lock was not provided, alerts fired during the ODF "
            "upgrade will not be collected"
        )
        alert_collector = contextlib.nullcontext()

    with alert_collector:
        with CephHealthMonitor(ceph_cluster):
            channel = upgrade_ocs.set_upgrade_channel()
            upgrade_ocs.set_upgrade_images()

            # Check for unexpected catalog builds during y-stream upgrades only
            # Y-stream: 4.21 -> 4.22 (version changes), Z-stream: 4.21 -> 4.21 (same version, different patch)
            parsed_versions = upgrade_ocs.get_parsed_versions()
            version_change = (
                parsed_versions[1].major != parsed_versions[0].major
                or parsed_versions[1].minor != parsed_versions[0].minor
            )

            if version_change and not upgrade_in_current_source:
                # Y-stream upgrade: check for unexpected builds in current channel
                log.info(
                    f"Y-stream upgrade ({original_ocs_version} -> {upgrade_version}). "
                    "Checking for unexpected builds in current channel."
                )

                subscription_name = constants.ODF_SUBSCRIPTION
                subscription_obj = OCP(
                    resource_name=subscription_name,
                    kind="subscription.operators.coreos.com",
                    namespace=namespace,
                )
                current_channel = subscription_obj.data["spec"]["channel"]

                operator_selector = get_selector_for_ocs_operator()
                package_manifest = PackageManifest(
                    resource_name=defaults.ODF_OPERATOR_NAME,
                    selector=operator_selector,
                )
                try:
                    csv_after_catalog_update = package_manifest.get_current_csv(
                        channel=current_channel
                    )
                    if csv_name_pre_upgrade != csv_after_catalog_update:
                        version_pre = version.get_semantic_version(
                            version.extract_version_from_csv_name(csv_name_pre_upgrade)
                        )
                        version_after = version.get_semantic_version(
                            version.extract_version_from_csv_name(
                                csv_after_catalog_update
                            )
                        )

                        # Only block if the new version is HIGHER (which would cause unwanted upgrade)
                        # Allow if version is lower or same (downgrade scenario is OK)
                        if version_after > version_pre:
                            error_msg = (
                                "UPGRADE BLOCKED: Detected unexpected build in catalog. "
                                f"Current channel '{current_channel}' had CSV '{csv_name_pre_upgrade}' "
                                f"before catalog update, but now shows '{csv_after_catalog_update}'. "
                                f"This would cause OLM to upgrade to '{csv_after_catalog_update}' before "
                                "the channel change, creating conflicting upgrade paths."
                            )
                            log.error(error_msg)
                            raise UnexpectedCatalogBuildException(error_msg)
                        else:
                            log.info(
                                f"CSV changed in channel '{current_channel}' from "
                                f"'{csv_name_pre_upgrade}' to '{csv_after_catalog_update}', "
                                f"but version decreased ({version_pre} -> {version_after}). "
                                "This is acceptable and won't cause conflicting upgrade paths."
                            )
                    else:
                        log.info(
                            f"Catalog build check passed. CSV in channel '{current_channel}' "
                            f"remains '{csv_name_pre_upgrade}'."
                        )
                except ChannelNotFound:
                    log.info(
                        f"Channel '{current_channel}' not found in updated catalog. "
                        "Skipping build check."
                    )
            else:
                log.info(
                    f"Z-stream or same-source upgrade ({original_ocs_version} -> {upgrade_version}). "
                    "Skipping catalog build check."
                )

            if platform in constants.HCI_PROVIDER_CLIENT_PLATFORMS:
                HostedClients().apply_idms_to_hosted_clusters()
                wait_for_machineconfigpool_status(node_type="all")

            live_deployment = config.DEPLOYMENT["live_deployment"]
            disable_addon = config.DEPLOYMENT.get("ibmcloud_disable_addon")
            managed_ibmcloud_platform = (
                config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
                and config.ENV_DATA["deployment_type"] == "managed"
            )
            if managed_ibmcloud_platform and live_deployment and not disable_addon:
                clustername = config.ENV_DATA.get("cluster_name")
                cmd = f"ibmcloud ks cluster addon disable openshift-data-foundation --cluster {clustername} -f"
                run_ibmcloud_cmd(cmd)
                time.sleep(120)
                cmd = (
                    f"ibmcloud ks cluster addon enable openshift-data-foundation --cluster {clustername} -f --version "
                    f"{upgrade_version}.0 --param ocsUpgrade=true"
                )
                run_ibmcloud_cmd(cmd)
                time.sleep(120)
            else:
                ui_upgrade_supported = False
                if config.UPGRADE.get("ui_upgrade"):
                    if (
                        version.get_semantic_ocp_version_from_config()
                        == version.VERSION_4_9
                        and original_ocs_version == "4.8"
                        and upgrade_version == "4.9"
                    ):
                        ui_upgrade_supported = True
                    else:
                        log.warning(
                            "UI upgrade combination is not supported. It will fallback to CLI upgrade"
                        )
                if ui_upgrade_supported:
                    ocs_odf_upgrade_ui()
                else:
                    if managed_ibmcloud_platform and not upgrade_in_current_source:
                        create_ocs_secret(config.ENV_DATA["cluster_namespace"])
                    if upgrade_version != "4.9":
                        # In the case of upgrade to ODF 4.9, the ODF operator should upgrade
                        # OCS automatically.
                        upgrade_ocs.update_subscription(channel)
                    if original_ocs_version == "4.8" and upgrade_version == "4.9":
                        deployment = Deployment()
                        deployment.subscribe_ocs()
                    else:
                        # In the case upgrade is not from 4.8 to 4.9 and we have manual approval strategy
                        # we need to wait and approve install plan, otherwise it's approved in the
                        # subscribe_ocs method.
                        subscription_plan_approval = config.DEPLOYMENT.get(
                            "subscription_plan_approval"
                        )
                        if subscription_plan_approval == "Manual":
                            wait_for_install_plan_and_approve(
                                config.ENV_DATA["cluster_namespace"]
                            )
                    if managed_ibmcloud_platform and not upgrade_in_current_source:
                        for attempt in range(2):
                            # We need to do it twice, because some of the SA are updated
                            # after the first load of OCS pod after upgrade. So we need to
                            # link updated SA again.
                            log.info(
                                f"Sleep 1 minute before attempt: {attempt + 1}/2 "
                                "of linking secret/SAs"
                            )
                            time.sleep(60)
                            link_all_sa_and_secret_and_delete_pods(
                                constants.OCS_SECRET,
                                config.ENV_DATA["cluster_namespace"],
                            )
            if operation:
                log.info(f"Calling test function: {operation}")
                _ = operation(*operation_args, **operation_kwargs)
                # Workaround for issue #2531
                time.sleep(30)
                # End of workaround

            for sample in TimeoutSampler(
                timeout=725,
                sleep=5,
                func=upgrade_ocs.check_if_upgrade_completed,
                channel=channel,
                csv_name_pre_upgrade=csv_name_pre_upgrade,
            ):
                if upgrade_stats:
                    rbd_daemonset_status = rbd_daemonset.get_status()
                    cephfs_daemonset_status = cephfs_daemonset.get_status()
                    rbd_unavailable = (
                        rbd_daemonset_status["desiredNumberScheduled"]
                        - rbd_daemonset_status["numberReady"]
                    )
                    cephfs_unavailable = (
                        cephfs_daemonset_status["desiredNumberScheduled"]
                        - cephfs_daemonset_status["numberReady"]
                    )
                    if (
                        rbd_unavailable
                        > upgrade_stats["odf_upgrade"]["rbd_max_unavailable"]
                    ):
                        upgrade_stats["odf_upgrade"][
                            "rbd_max_unavailable"
                        ] = rbd_unavailable
                    if (
                        cephfs_unavailable
                        > upgrade_stats["odf_upgrade"]["cephfs_max_unavailable"]
                    ):
                        upgrade_stats["odf_upgrade"][
                            "cephfs_max_unavailable"
                        ] = cephfs_unavailable
                    log.debug(f"rbd daemonset status: {rbd_daemonset_status}")
                    log.debug(f"cephfs daemonset status: {cephfs_daemonset_status}")
                try:
                    if sample:
                        log.info("Upgrade success!")
                        break
                except TimeoutException:
                    raise TimeoutException("No new CSV found after upgrade!")
            if config.UPGRADE.get(
                "csi_rbd_plugin_update_strategy_max_unavailable_upgrade_middle"
            ) or config.UPGRADE.get(
                "csi_cephfs_plugin_update_strategy_max_unavailable_upgrade_middle"
            ):
                set_update_strategy(
                    config.UPGRADE.get(
                        "csi_rbd_plugin_update_strategy_max_unavailable_upgrade_middle"
                    ),
                    config.UPGRADE.get(
                        "csi_cephfs_plugin_update_strategy_max_unavailable_upgrade_middle"
                    ),
                )
            stop_time = time.time()
            time_taken = stop_time - start_time
            log.info(f"Upgrade took {time_taken} seconds to complete")
            if upgrade_stats:
                upgrade_stats["odf_upgrade"]["upgrade_time"] = time_taken
            old_image = upgrade_ocs.get_images_post_upgrade(
                channel, pre_upgrade_images, upgrade_version
            )

        # verify all required CSV's
        ocs_operator_names = get_required_csvs()
        channel = config.DEPLOYMENT.get("ocs_csv_channel")
        operator_selector = get_selector_for_ocs_operator()
        subscription_plan_approval = config.DEPLOYMENT.get("subscription_plan_approval")

        for ocs_operator_name in ocs_operator_names:
            package_manifest = PackageManifest(
                resource_name=ocs_operator_name,
                selector=operator_selector,
                subscription_plan_approval=subscription_plan_approval,
            )
            package_manifest.wait_for_resource(timeout=300)
            csv_name = package_manifest.get_current_csv(channel=channel)
            csv = CSV(resource_name=csv_name, namespace=namespace)
            csv.wait_for_phase("Succeeded", timeout=720)

        verify_image_versions(
            old_image,
            upgrade_ocs.get_parsed_versions()[1],
            upgrade_ocs.version_before_upgrade,
        )

    verify_nb_db_psql_version(check_image_name_version=False)

    upgrade_version_semantic = version.get_semantic_version(upgrade_version, True)
    # update external secrets
    if config.DEPLOYMENT["external_mode"]:
        if upgrade_version_semantic >= version.VERSION_4_10:
            external_cluster.update_permission_caps()
        else:
            external_cluster.update_permission_caps(EXTERNAL_CLUSTER_USER)
        external_cluster.get_external_cluster_details()

        # update the external cluster details in secrets
        log.info("updating external cluster secret")
        external_cluster_details = NamedTemporaryFile(
            mode="w+",
            prefix="external-cluster-details-",
            delete=False,
        )
        with open(external_cluster_details.name, "w") as fd:
            decoded_external_cluster_details = decode(
                config.EXTERNAL_MODE["external_cluster_details"]
            )
            fd.write(decoded_external_cluster_details)
        cmd = (
            f"oc set data secret/rook-ceph-external-cluster-details -n {config.ENV_DATA['cluster_namespace']} "
            f"--from-file=external_cluster_details={external_cluster_details.name}"
        )
        exec_cmd(cmd)

    if (
        platform in (constants.VSPHERE_PLATFORM, constants.IBMCLOUD_PLATFORM)
        and upgrade_version_semantic >= version.VERSION_4_18
    ):
        # using try/except to not fail deployments since these values are good to have
        # for vsphere platform
        try:
            set_ceph_config(
                entity="global",
                config_name="bluestore_slow_ops_warn_threshold",
                value="7",
            )
            set_ceph_config(
                entity="global",
                config_name="bluestore_slow_ops_warn_lifetime",
                value="10",
            )
        except Exception as ex:
            logger.error(
                f"Failed to set values for bluestore_slow_ops. Exception is: {ex}"
            )

    if config.ENV_DATA.get("mcg_only_deployment"):
        mcg_only_install_verification(ocs_registry_image=upgrade_ocs.ocs_registry_image)
    else:
        # below check is to make sure all the existing CSV's are in succeeded state and nothing
        # in pending state
        is_all_csvs_succeeded = check_all_csvs_are_succeeded(namespace=namespace)
        assert is_all_csvs_succeeded, "Not all CSV's are in succeeded state"
        if not config.DEPLOYMENT["external_mode"]:
            upgrade_version = version.get_semantic_version(upgrade_version, True)
        if (
            config.ENV_DATA.get("is_multus_enabled")
            and upgrade_version == version.VERSION_4_16
        ):
            from ocs_ci.helpers.helpers import upgrade_multus_holder_design

            upgrade_multus_holder_design()

        ocs_install_verification(
            timeout=600,
            skip_osd_distribution_check=True,
            ocs_registry_image=upgrade_ocs.ocs_registry_image,
            post_upgrade_verification=True,
        )


def ocs_odf_upgrade_ui():
    """
    Function to upgrade OCS 4.8 to ODF 4.9 via UI on OCP 4.9
    Pass proper versions and upgrade_ui.yaml while running this function for validation to pass

    """
    set_update_strategy()
    login_ui()
    val_obj = ValidationUI()
    pagenav_obj = ValidationUI()
    dep_obj = DeploymentUI()
    dep_obj.operator = ODF_OPERATOR
    dep_obj.install_ocs_operator()
    original_ocs_version = config.ENV_DATA.get("ocs_version")
    upgrade_in_current_source = config.UPGRADE.get("upgrade_in_current_source", False)
    upgrade_ocs = OCSUpgrade(
        namespace=config.ENV_DATA["cluster_namespace"],
        version_before_upgrade=original_ocs_version,
        ocs_registry_image=config.UPGRADE.get("upgrade_ocs_registry_image"),
        upgrade_in_current_source=upgrade_in_current_source,
    )
    logger.info(
        "Click on Storage System under Provided APIs on Installed Operators Page"
    )
    val_obj.do_click(
        upgrade_ocs.validation_loc["storage-system-on-installed-operators"]
    )
    logger.info("Click on 'ocs-storagecluster-storagesystem' on Operator details page")
    val_obj.do_click(
        upgrade_ocs.validation_loc["ocs-storagecluster-storgesystem"],
        enable_screenshot=True,
    )
    logger.info("Click on Resources")
    val_obj.do_click(
        upgrade_ocs.validation_loc["resources-tab"], enable_screenshot=True
    )
    logger.info("Storage Cluster Status Check")
    storage_cluster_status_check = val_obj.wait_until_expected_text_is_found(
        locator=("//*[text()= 'Ready']", By.XPATH), expected_text="Ready", timeout=1200
    )
    assert (
        storage_cluster_status_check
    ), "Storage Cluster Status reported on UI is not 'Ready', Timeout 1200 seconds exceeded"
    logger.info(
        "Storage Cluster Status reported on UI is 'Ready', verification successful"
    )
    logger.info("Click on 'ocs-storagecluster")
    val_obj.do_click(upgrade_ocs.validation_loc["ocs-storagecluster"])
    val_obj.take_screenshot()
    pagenav_obj.odf_overview_ui()
    pagenav_obj.odf_storagesystems_ui()


def set_update_strategy(rbd_max_unavailable=None, cephfs_max_unavailable=None):
    """
    Update rook-ceph-operator-config configmap with parameters:
    CSI_RBD_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE and CSI_CEPHFS_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE.
    If values are not provided as parameters of this function then values are taken
    from ocs-ci config. If the values are not set in ocs-ci config or function
    parameters then they are not updated.

    Args:
        rbd_max_unavailable (int, str): Value of CSI_RBD_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE
            to be updated in rook-ceph-operator-config configmap.
        cephfs_max_unavailable (int, str): Value of CSI_CEPHFS_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE
            to be updated in rook-ceph-operator-config configmap.

    """
    rbd_max = rbd_max_unavailable or config.UPGRADE.get(
        "csi_rbd_plugin_update_strategy_max_unavailable"
    )
    cephfs_max = cephfs_max_unavailable or config.UPGRADE.get(
        "csi_cephfs_plugin_update_strategy_max_unavailable"
    )
    if rbd_max:
        config_map_patch = f'\'{{"data": {{"CSI_RBD_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE": "{rbd_max}"}}}}\''
        exec_cmd(
            f"oc patch configmap -n {config.ENV_DATA['cluster_namespace']} "
            f"{constants.ROOK_OPERATOR_CONFIGMAP} -p {config_map_patch}"
        )
        logger.info(
            f"CSI_RBD_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE is set to {rbd_max}"
        )
    if cephfs_max:
        config_map_patch = f'\'{{"data": {{"CSI_CEPHFS_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE": "{cephfs_max}"}}}}\''
        exec_cmd(
            f"oc patch configmap -n {config.ENV_DATA['cluster_namespace']} "
            f"{constants.ROOK_OPERATOR_CONFIGMAP} -p {config_map_patch}"
        )
        logger.info(
            f"CSI_CEPHFS_PLUGIN_UPDATE_STRATEGY_MAX_UNAVAILABLE is set to {rbd_max}"
        )
