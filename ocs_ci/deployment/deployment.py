"""
This module provides base class for different deployment
platforms like AWS, VMWare, Baremetal etc.
"""

import configparser
import json
import logging
import os
import shutil
from subprocess import PIPE, Popen
import tempfile
import fauxfactory
import time
from pathlib import Path
import base64

import boto3
import yaml

from botocore.exceptions import BotoCoreError, ClientError

from ocs_ci.deployment.helpers import storage_class
from ocs_ci.utility.azure_utils import AZURE as AzureUtil
from ocs_ci.utility.gcp import (
    build_noobaa_sa_name,
    create_noobaa_gcp_service_account,
    get_wif_params_from_cluster,
    load_service_account_key_dict,
    SERVICE_ACCOUNT_KEY_FILEPATH,
)
from ocs_ci.deployment.ocp import OCPDeployment as BaseOCPDeployment
from ocs_ci.deployment.helpers.external_cluster_helpers import (
    ExternalCluster,
    get_external_cluster_client,
    get_and_apply_rgw_cert_ca,
    _external_ceph_semantic_version_or_none,
)
from ocs_ci.deployment.helpers.mcg_helpers import (
    mcg_only_post_deployment_checks,
)
from ocs_ci.ocs.managedservice import get_provider_service_type
from ocs_ci.ocs.resources.storage_cluster import (
    verify_storage_cluster_extended,
)
from ocs_ci.deployment.helpers.odf_deployment_helpers import (
    get_required_csvs,
    set_ceph_config,
    is_storage_system_needed,
)
from ocs_ci.deployment.acm import Submariner
from ocs_ci.deployment.ingress_node_firewall import (
    restrict_ssh_access_to_nodes,
)
from ocs_ci.deployment.helpers.lso_helpers import (
    setup_local_storage,
    cleanup_nodes_for_lso_install,
)
from ocs_ci.deployment.disconnected import prepare_disconnected_ocs_deployment
from ocs_ci.deployment.metallb import MetalLBInstaller
from ocs_ci.framework import config
from ocs_ci.utility.iscsi_config import iscsi_setup
from ocs_ci.framework.logger_helper import log_step
from ocs_ci.helpers.dr_helpers import (
    configure_drcluster_for_fencing,
    configure_submariner_lighthouse_import_namespace_deny_list,
    get_cluster_set_name,
    create_service_exporter,
    is_cg_enabled,
    validate_storage_cluster_peer_state,
    verify_volsync,
    validate_drpolicy_grouping,
    create_ingress_cert_dr,
    create_multiclusterservice_dr,
    setup_fdf_catsrc_for_hub,
)
from ocs_ci.ocs import constants, ocp, defaults, registry
from ocs_ci.ocs.cluster import (
    validate_cluster_on_pvc,
    validate_pdb_creation,
    CephClusterExternal,
    get_lvm_full_version,
    check_cephcluster_status,
)
from ocs_ci.ocs.exceptions import (
    CephHealthException,
    ChannelNotFound,
    CommandFailed,
    PodNotCreated,
    RBDSideCarContainerException,
    ResourceNameNotSpecifiedException,
    ResourceWrongStatusException,
    TimeoutExpiredError,
    UnavailableResourceException,
    UnexpectedDeploymentConfiguration,
    ResourceNotFoundError,
    ACMClusterConfigurationException,
    ACMObservabilityNotEnabled,
    WrongVersionExpression,
    UnexpectedBehaviour,
)
from ocs_ci.deployment.cert_manager import deploy_cert_manager
from ocs_ci.deployment.zones import create_dummy_zone_labels
from ocs_ci.deployment.racks import create_unique_rack_labels
from ocs_ci.deployment.mce import MCEInstaller
from ocs_ci.deployment.netsplit import get_netsplit_mc
from ocs_ci.ocs.monitoring import (
    create_configmap_cluster_monitoring_pod,
    validate_pvc_created_and_bound_on_monitoring_pods,
    validate_pvc_are_mounted_on_monitoring_pods,
)
from ocs_ci.ocs.node import (
    get_worker_nodes,
    mark_masters_schedulable,
    verify_all_nodes_created,
    label_nodes,
    get_all_nodes,
    get_node_objs,
    get_nodes,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources import machineconfig
from ocs_ci.ocs.resources import packagemanifest
from ocs_ci.ocs.resources.catalog_source import (
    CatalogSource,
    disable_specific_source,
)
from ocs_ci.ocs.resources.csv import CSV, get_csvs_start_with_prefix
from ocs_ci.ocs.resources.install_plan import wait_for_install_plan_and_approve
from ocs_ci.ocs.resources.packagemanifest import (
    get_selector_for_ocs_operator,
    PackageManifest,
)
from ocs_ci.ocs.resources.pod import (
    get_all_pods,
    validate_pods_are_respinned_and_running_state,
    get_pods_having_label,
    get_pod_count,
    wait_for_ceph_cmd_execute_successfully,
    get_operator_pods,
    delete_pods,
    wait_for_pods_by_label_count,
    wait_for_pods_to_be_running,
    wait_for_pods_to_be_in_statuses,
)
from ocs_ci.ocs.resources.storage_cluster import (
    ocs_install_verification,
    get_osd_count,
    StorageCluster,
)
from ocs_ci.ocs.uninstall import uninstall_ocs
from ocs_ci.ocs.utils import (
    get_non_acm_and_non_recovery_cluster_config,
    get_non_acm_cluster_config,
    get_primary_cluster_config,
    setup_ceph_toolbox,
    collect_ocs_logs,
    enable_console_plugin,
    get_all_acm_indexes,
    get_all_acm_and_recovery_indexes,
    get_active_acm_index,
    enable_mco_console_plugin,
    label_pod_security_admission,
    is_acm_cluster,
    is_recovery_cluster,
)
from ocs_ci.utility.deployment import (
    create_external_secret,
    get_and_apply_idms_from_catalog,
    workaround_mark_disks_as_ssd,
)
from ocs_ci.utility.flexy import load_cluster_info
from ocs_ci.deployment.fdf_standalone import create_fdf_standalone_catalog_source
from ocs_ci.utility.networking import (
    annotate_worker_nodes_with_mon_ip,
)
from ocs_ci.utility import (
    templating,
    ibmcloud,
    pgsql,
    version,
)
from ocs_ci.utility.aws import create_and_attach_sts_role
from ocs_ci.utility.multicluster import create_mce_catsrc
from ocs_ci.utility.operators import NMStateOperator, OADPOperator
from ocs_ci.utility.retry import retry
from ocs_ci.utility.secret import link_all_sa_and_secret_and_delete_pods
from ocs_ci.utility.ssl_certs import (
    configure_custom_ingress_cert,
    configure_custom_api_cert,
    get_root_ca_cert,
)
from ocs_ci.utility.storage_cluster_setup import StorageClusterSetup
from ocs_ci.utility.utils import (
    ceph_health_check,
    clone_repo,
    enable_huge_pages,
    exec_cmd,
    get_latest_ds_olm_tag,
    is_cluster_running,
    ocsci_log_path,
    run_cmd,
    run_cmd_multicluster,
    set_selinux_permissions,
    set_registry_to_managed_state,
    add_stage_cert,
    modify_csv,
    wait_for_machineconfigpool_status,
    load_auth_config,
    TimeoutSampler,
    get_latest_acm_tag_unreleased,
    get_oadp_version,
    ceph_health_check_multi_storagecluster_external,
    get_acm_version,
    get_acm_mce_build_tag,
    get_infra_id,
    apply_oadp_workaround,
    mute_mon_netsplit,
    label_nodes_platform_type,
)
from ocs_ci.utility.vsphere_nodes import update_ntp_compute_nodes
from ocs_ci.helpers import helpers
from ocs_ci.helpers.helpers import (
    get_default_storage_class,
    update_volsync_channel,
)
from ocs_ci.ocs.ui.helpers_ui import ui_deployment_conditions
from ocs_ci.utility.ibmcloud import run_ibmcloud_cmd
from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.deployment.kmm import deploy_kmm_operator
from ocs_ci.deployment.image_registry import configure_image_registry_with_pvc

logger = logging.getLogger(__name__)


def get_expected_mon_count():
    """
    Return the expected number of ready MON pods for deployment consumers.

    Validates DEPLOYMENT.mon_count when present. Defaults to 3 only when the
    setting is absent. Used by StorageCluster monCount setup and the
    deploy_ocs MON readiness wait_for_resource() call.

    Returns:
        int: Validated MON count (3 or 5)

    Raises:
        UnexpectedDeploymentConfiguration: If mon_count is set to any value
            other than 3 or 5

    """
    if "mon_count" not in config.DEPLOYMENT:
        return 3

    mon_count = config.DEPLOYMENT["mon_count"]
    # Require a real int (reject bool/float) and only the supported counts.
    if type(mon_count) is not int or mon_count not in constants.SUPPORTED_MON_COUNTS:
        raise UnexpectedDeploymentConfiguration(
            f"DEPLOYMENT.mon_count must be 3 or 5, got {mon_count!r}"
        )
    return mon_count


class Deployment(object):
    """
    Base for all deployment platforms
    """

    def __init__(self):
        self.sts_role_arn = None
        self.azure_noobaa_mi_client_id = None
        self.gcp_noobaa_sa_email = None
        self.gcp_wif_params = None
        storage_class.set_custom_storage_class_path()
        logger.info(
            f"Deployment platform {self.platform} initiated with storage class: {self.storage_class}"
        )

    # Because of for different platform multicluster run, as by wrong design we define only one deployer
    # We need use config to hold the storage class for each cluster.
    # See issue: https://issues.redhat.com/browse/OCSQE-4214 for more details
    @property
    def storage_class(self):
        if not config.ENV_DATA.get("storage_class"):
            sc = storage_class.get_storageclass()
            self.storage_class = sc
            return sc
        return config.ENV_DATA["storage_class"]

    @storage_class.setter
    def storage_class(self, value):
        config.ENV_DATA["storage_class"] = value

    @property
    def platform(self):
        return config.ENV_DATA["platform"]

    @platform.setter
    def platform(self, value):
        config.ENV_DATA["platform"] = value

    @property
    def ocp_deployment_type(self):
        return config.ENV_DATA["deployment_type"]

    @ocp_deployment_type.setter
    def ocp_deployment_type(self, value):
        config.ENV_DATA["ocp_deployment_type"] = value

    @property
    def cluster_path(self):
        return config.ENV_DATA["cluster_path"]

    @cluster_path.setter
    def cluster_path(self, value):
        config.ENV_DATA["cluster_path"] = value

    @property
    def namespace(self):
        return config.ENV_DATA["cluster_namespace"]

    @namespace.setter
    def namespace(self, value):
        config.ENV_DATA["namespace"] = value

    @property
    def custom_storage_class_path(self):
        return config.ENV_DATA["custom_storage_class_path"]

    @custom_storage_class_path.setter
    def custom_storage_class_path(self, value):
        config.ENV_DATA["custom_storage_class_path"] = value

    class OCPDeployment(BaseOCPDeployment):
        """
        This class has to be implemented in child class and should overload
        methods for platform specific config.
        """

        pass

    def do_deploy_ocp(self, log_cli_level):
        """
        Deploy OCP
        Args:
            log_cli_level (str): log level for the installer

        """
        if not config.ENV_DATA["skip_ocp_deployment"]:
            if is_cluster_running(self.cluster_path):
                logger.warning("OCP cluster is already running, skipping installation")
            else:
                try:
                    if (
                        version.get_semantic_ocp_version_from_config()
                        >= version.VERSION_4_21
                    ):
                        logger.info(
                            "setting environment variable OPENSHIFT_INSTALL_EXPERIMENTAL_DISABLE_IMAGE_POLICY to true"
                        )
                        os.environ[
                            "OPENSHIFT_INSTALL_EXPERIMENTAL_DISABLE_IMAGE_POLICY"
                        ] = "true"
                    self.deploy_ocp(log_cli_level)
                    self.post_ocp_deploy()
                except Exception as e:
                    config.RUN["is_ocp_deployment_failed"] = True
                    logger.error(e)
                    if config.REPORTING["gather_on_deploy_failure"]:
                        collect_ocs_logs(
                            "deployment",
                            ocs=False,
                            timeout=defaults.MUST_GATHER_TIMEOUT,
                        )
                    raise

    def do_deploy_submariner(self):
        """
        Deploy Submariner operator

        """
        try:
            if config.ENV_DATA.get("skip_submariner_deployment", False):
                return

            # Multicluster operations
            if config.multicluster:
                # Configure submariner only on non-ACM clusters
                submariner = Submariner()
                submariner.deploy()
                # Temporary workaround for submariner 0.24.1: immediately after
                # submariner is installed, create the submariner-lighthouse-agent
                # configmap
                configure_submariner_lighthouse_import_namespace_deny_list()
        except Exception as e:
            logger.error(e)
            if config.REPORTING["gather_on_deploy_failure"]:
                # Let's do the collections separately to guard against one
                # of them failing
                try:
                    collect_ocs_logs(
                        "submariner_deployment",
                        ocs=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCP logs: {e}")
                try:
                    collect_ocs_logs(
                        "submariner_deployment",
                        ocp=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCS logs: {e}")
            raise

    def deploy_gitops_operator(self, switch_ctx=None):
        """
        Deploy GitOps operator

        Args:
            switch_ctx (int): The cluster index by the cluster name

        """
        if config.ENV_DATA.get("skip_gitops_deployment", False):
            return
        (
            config.switch_ctx(switch_ctx)
            if switch_ctx is not None
            else config.switch_acm_ctx()
        )

        if get_csvs_start_with_prefix(
            csv_prefix=constants.GITOPS_OPERATOR_NAME,
            namespace=constants.GITOPS_NAMESPACE,
        ):
            logger.info(f"Found {constants.GITOPS_OPERATOR_NAME} skipping creation")
            return
        logger.info("Creating Namespace for GitOps Operator ")
        gitops_namespace = OCP(
            kind=constants.NAMESPACE, resource_name=constants.GITOPS_NAMESPACE
        )
        if not gitops_namespace.is_exist():
            run_cmd(f"oc create namespace {constants.GITOPS_NAMESPACE}")

        logger.info("Creating OperatorGroup for GitOps Operator ")
        run_cmd(f"oc apply -f {constants.GITOPS_OPERATORGROUP_YAML}")

        logger.info("Creating GitOps Operator Subscription")
        ocp_version = version.get_semantic_ocp_version_from_config()
        if config.DEPLOYMENT.get("disconnected"):
            gitops_catalog_name = PackageManifest(
                resource_name=constants.GITOPS_OPERATOR_NAME,
            ).get()["metadata"]["labels"]["catalog"]

            gitops_subscription_yaml_data = templating.load_yaml(
                constants.GITOPS_SUBSCRIPTION_YAML
            )
            gitops_subscription_yaml_data["spec"]["source"] = gitops_catalog_name
            gitops_subscription_manifest = tempfile.NamedTemporaryFile(
                mode="w+", prefix="gitops_subscription_manifest", delete=False
            )
            templating.dump_data_to_temp_yaml(
                gitops_subscription_yaml_data,
                gitops_subscription_manifest.name,
            )
            run_cmd(f"oc apply -f {gitops_subscription_manifest.name}")
        else:
            run_cmd(f"oc apply -f {constants.GITOPS_SUBSCRIPTION_YAML}")

        self.wait_for_subscription(
            constants.GITOPS_OPERATOR_NAME,
            namespace=constants.GITOPS_NAMESPACE,
        )
        logger.info("Sleeping for 120 seconds after subscribing to GitOps Operator")
        time.sleep(120)
        subscriptions = ocp.OCP(
            kind=constants.SUBSCRIPTION_WITH_ACM,
            resource_name=constants.GITOPS_OPERATOR_NAME,
            namespace=constants.GITOPS_NAMESPACE,
        ).get()
        gitops_csv_name = subscriptions["status"]["currentCSV"]
        csv = CSV(resource_name=gitops_csv_name, namespace=constants.GITOPS_NAMESPACE)
        csv.wait_for_phase("Succeeded", timeout=720)
        logger.info("GitOps Operator Deployment Succeeded")
        if (
            config.ENV_DATA.get("acm_version") in ["2.14", "2.13"]
            and ocp_version <= version.VERSION_4_19
        ):
            # Apply W/A for https://issues.redhat.com/browse/ACM-23222
            run_cmd(
                "oc adm policy add-role-to-user admin system:serviceaccount:"
                "openshift-gitops:openshift-gitops-applicationset-controller -n openshift-gitops"
            )

    def do_gitops_deploy(self):
        """
        Deploy GitOps operator

        Returns:

        """
        # Multicluster operations
        if config.multicluster:

            # Gitops operator is needed on all clusters for appset type workload deployment using pull model
            for cluster_index in range(config.nclusters):
                self.deploy_gitops_operator(switch_ctx=cluster_index)

            # Switching back context to ACM as below configs are specific to hub cluster
            config.switch_ctx(get_active_acm_index())

            logger.info("Creating GitOps CLuster Resource")
            run_cmd(f"oc apply -f {constants.GITOPS_CLUSTER_YAML}")

            logger.info("Creating GitOps CLuster Placement Resource")
            run_cmd(f"oc apply -f {constants.GITOPS_PLACEMENT_YAML}")

            logger.info("Creating ManagedClusterSetBinding")
            cluster_set = (
                config.ENV_DATA.get("cluster_set") or get_cluster_set_name()[0]
            )

            managed_clusters = (
                ocp.OCP(kind=constants.ACM_MANAGEDCLUSTER).get().get("items", [])
            )
            managedclustersetbinding_obj = templating.load_yaml(
                constants.GITOPS_MANAGEDCLUSTER_SETBINDING_YAML
            )
            managedclustersetbinding_obj["metadata"]["name"] = cluster_set
            managedclustersetbinding_obj["spec"]["clusterSet"] = cluster_set
            managedclustersetbinding = tempfile.NamedTemporaryFile(
                mode="w+", prefix="managedcluster_setbinding", delete=False
            )
            templating.dump_data_to_temp_yaml(
                managedclustersetbinding_obj, managedclustersetbinding.name
            )
            run_cmd(f"oc apply -f {managedclustersetbinding.name}")

            gitops_obj = ocp.OCP(
                resource_name=constants.GITOPS_CLUSTER_NAME,
                namespace=constants.GITOPS_CLUSTER_NAMESPACE,
                kind=constants.GITOPS_CLUSTER,
            )
            gitops_obj._has_phase = True
            gitops_obj.wait_for_phase("successful", timeout=720)

            logger.info(
                "Create clusterrolebinding on both the managed clusters, needed "
                "for appset pull model gitops deployment"
            )

            # Find the DR clusters under test
            dr_cluster_names = []
            dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
            if dr_cluster_relations:
                dr_cluster_names = dr_cluster_relations[0].copy()
                for index, dr_cluster in enumerate(dr_cluster_names):
                    try:
                        idx = config.get_cluster_index_by_name(dr_cluster)
                        _is_hosted = config.clusters[idx].MULTICLUSTER.get(
                            "is_hosted", False
                        )
                    except Exception:
                        _is_hosted = False
                    if _is_hosted:
                        dr_cluster_names[index] = (
                            f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{dr_cluster}"
                        )

            if dr_cluster_names:
                managed_clusters = [
                    cluster
                    for cluster in managed_clusters
                    if cluster["metadata"]["name"] in dr_cluster_names
                ]

            # TODO: Iterate over dr_cluster_names when dr_cluster_names becomes a mandatory config parameter
            for cluster in managed_clusters:
                if cluster["metadata"]["name"] != constants.ACM_LOCAL_CLUSTER:
                    config.switch_to_cluster_by_name(cluster["metadata"]["name"])
                    exec_cmd(
                        f"oc apply -f {constants.CLUSTERROLEBINDING_APPSET_PULLMODEL_PATH}"
                    )

    def do_deploy_ocs(self):
        """
        Deploy OCS/ODF and run verification as well

        """
        try:
            if not config.ENV_DATA["skip_ocs_deployment"]:
                for i in range(config.nclusters):
                    if config.multicluster and (i in get_all_acm_indexes()):
                        continue
                    config.switch_ctx(i)
                    self.deploy_ocs()

                config.reset_ctx()
                # Run ocs_install_verification here only in case of multicluster.
                # For single cluster, test_deployment will take care.
                if config.multicluster:
                    for i in range(config.nclusters):
                        if i in get_all_acm_indexes():
                            continue
                        else:
                            config.switch_ctx(i)
                            ocs_registry_image = config.DEPLOYMENT.get(
                                "ocs_registry_image", None
                            )
                            ocs_install_verification(
                                ocs_registry_image=ocs_registry_image
                            )
                    # if we have Globalnet enabled in case of submariner with RDR
                    # we need to add a flag to storagecluster
                    if config.MULTICLUSTER[
                        "multicluster_mode"
                    ] == "regional-dr" and get_primary_cluster_config().ENV_DATA.get(
                        "enable_globalnet", True
                    ):
                        for cluster in get_non_acm_cluster_config():
                            config.switch_ctx(
                                cluster.MULTICLUSTER["multicluster_index"]
                            )
                            storage_cluster_name = config.ENV_DATA[
                                "storage_cluster_name"
                            ]
                            logger.info(
                                "Updating the StorageCluster resource for globalnet"
                            )
                            storage_cluster = StorageCluster(
                                resource_name=storage_cluster_name,
                                namespace=config.ENV_DATA["cluster_namespace"],
                            )
                            storage_cluster.reload_data()
                            storage_cluster.wait_for_phase(phase="Ready", timeout=1000)
                            if (
                                get_provider_service_type() != "NodePort"
                                and cluster.ENV_DATA.get("cluster_type", "").lower()
                                != constants.HCI_CLIENT
                                and not config.DEPLOYMENT.get("host_network")
                            ):
                                create_multiclusterservice_dr()
                            ocs_registry_image = config.DEPLOYMENT.get(
                                "ocs_registry_image", None
                            )
                            ocs_install_verification(
                                timeout=2000,
                                ocs_registry_image=ocs_registry_image,
                            )
                    config.reset_ctx()
                if config.REPORTING["collect_logs_on_success_run"]:
                    try:
                        collect_ocs_logs("deployment", ocp=False, status_failure=False)
                    except Exception as e:
                        logger.error(
                            f"Failed to collect OCS logs: {e}, but ignoring it as deployment is successful"
                        )
            else:
                logger.warning("OCS deployment will be skipped")
        except Exception as e:
            logger.error(e)
            if config.REPORTING["gather_on_deploy_failure"]:
                # Let's do the collections separately to guard against one
                # of them failing
                try:
                    collect_ocs_logs(
                        "deployment",
                        ocs=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCP logs: {e}")
                try:
                    collect_ocs_logs(
                        "deployment",
                        ocp=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCS logs: {e}")
            raise

    def do_deploy_mce(self):
        """
        Deploy Multicluster Engine
        Shall run on OCP deployment phase

        """
        if config.ENV_DATA["skip_ocs_deployment"]:
            if config.ENV_DATA.get("deploy_mce"):
                mce_installer = MCEInstaller()
                mce_installer.deploy_mce()

    def do_deploy_oadp(self):
        """
        Deploy OADP Operator

        """
        if config.ENV_DATA.get("skip_oadp_deployment", False):
            return
        if config.ENV_DATA.get("skip_dr_deployment", False):
            return

        def version_exist(pm, required_version):
            """
            Check if the given PackageManifest includes the specified OADP version.

            Args:
                pm (dict): The PackageManifest data as a dictionary.
                required_version (str): The OADP version to look for (e.g., "1.5").

            Returns:
                bool: True if the version exists in any channel's entries, False otherwise.

            """
            for channel in pm.get("status", {}).get("channels", []):
                for entry in channel.get("entries", []):
                    entry_version = entry.get("version")
                    if entry_version and version.get_semantic_version(
                        entry_version, only_major_minor=True
                    ) == version.get_semantic_version(
                        required_version, only_major_minor=True
                    ):
                        return True
            return False

        if config.multicluster:
            for cluster in config.clusters:
                index = cluster.MULTICLUSTER["multicluster_index"]
                with config.RunWithConfigContext(index):
                    config.switch_ctx(index)
                    if get_csvs_start_with_prefix(
                        csv_prefix=constants.OADP_OPERATOR_NAME,
                        namespace=constants.OADP_NAMESPACE,
                    ):
                        logger.info(
                            f"Found {constants.OADP_OPERATOR_NAME} CSV, skipping creation"
                        )
                        continue
                    if ocp.OCP(
                        kind=constants.SUBSCRIPTION_WITH_ACM,
                        resource_name=constants.OADP_OPERATOR_NAME,
                        namespace=constants.OADP_NAMESPACE,
                    ).check_resource_existence(
                        timeout=10,
                        should_exist=True,
                        resource_name=constants.OADP_OPERATOR_NAME,
                    ):
                        logger.info(
                            f"Found {constants.OADP_OPERATOR_NAME} subscription, skipping creation"
                        )
                        continue
                    if config.DEPLOYMENT.get("disconnected"):
                        oadp_catsrc_name = PackageManifest(
                            resource_name=constants.OADP_OPERATOR_NAME,
                        ).get()["metadata"]["labels"]["catalog"]
                        oadp_selector = f"catalog={oadp_catsrc_name}"
                    else:
                        oadp_selector = "catalog=redhat-operators"
                        oadp_catsrc_name = constants.OPERATOR_CATALOG_SOURCE_NAME

                    package_manifest = PackageManifest(
                        resource_name=constants.OADP_OPERATOR_NAME,
                        selector=oadp_selector,
                    )
                    try:

                        pm_data = package_manifest.get()
                        pm_list = pm_data if isinstance(pm_data, list) else [pm_data]
                        required_oadp_version = config.ENV_DATA["oadp_version"]
                        logger.info("Creating Namespace")
                        # creating Namespace and operator group for cert-manager
                        logger.info(
                            "Creating namespace and operator group for Openshift-oadp"
                        )
                        run_cmd(f"oc apply -f {constants.OADP_NS_YAML}")
                        logger.info("Creating OADP Operator Subscription")
                        oadp_subscription_yaml_data = templating.load_yaml(
                            constants.OADP_SUBSCRIPTION_YAML
                        )

                        if not any(
                            version_exist(pm, required_oadp_version)
                            and pm.get("status", {}).get("catalogSource")
                            == oadp_catsrc_name
                            for pm in pm_list
                        ):
                            raise ResourceNotFoundError(
                                f"Didn't find OADP {required_oadp_version}"
                            )
                        oadp_default_channel = package_manifest.get_default_channel()
                        if config.MULTICLUSTER["acm_cluster"]:
                            logger.info("Skipping oadp subscription for ACM hub")
                            continue

                        oadp_subscription_yaml_data["spec"][
                            "channel"
                        ] = oadp_default_channel
                        if config.DEPLOYMENT.get("disconnected"):
                            oadp_subscription_yaml_data["spec"][
                                "source"
                            ] = oadp_catsrc_name
                        oadp_subscription_manifest = tempfile.NamedTemporaryFile(
                            mode="w+",
                            prefix="oadp_subscription_manifest",
                            delete=False,
                        )
                        templating.dump_data_to_temp_yaml(
                            oadp_subscription_yaml_data,
                            oadp_subscription_manifest.name,
                        )
                        run_cmd(f"oc apply -f {oadp_subscription_manifest.name}")
                        self.wait_for_subscription(
                            constants.OADP_OPERATOR_NAME,
                            namespace=constants.OADP_NAMESPACE,
                        )
                        logger.info(
                            "Sleeping for 120 seconds after subscribing to OADP Operator"
                        )
                        time.sleep(120)
                        oadp_subscriptions = ocp.OCP(
                            kind=constants.SUBSCRIPTION_WITH_ACM,
                            resource_name=constants.OADP_OPERATOR_NAME,
                            namespace=constants.OADP_NAMESPACE,
                        ).get()
                        oadp_csv_name = oadp_subscriptions["status"]["currentCSV"]
                        csv = CSV(
                            resource_name=oadp_csv_name,
                            namespace=constants.OADP_NAMESPACE,
                        )
                        csv.wait_for_phase("Succeeded", timeout=720)
                        logger.info("OADP Operator Deployment Succeeded")

                    except ResourceNotFoundError as ex:
                        logger.warning(
                            f"OADP operator not available - bringing up unreleased content: {ex}"
                        )

                        if config.MULTICLUSTER["acm_cluster"]:
                            # ACM hub: Only create catalog, ACM handles operator deployment
                            logger.info("Creating OADP catalog for ACM hub")
                            oadp_operator = OADPOperator(create_catalog=True)
                            run_cmd(
                                f"oc -n {constants.ACM_HUB_NAMESPACE} annotate mch multiclusterhub "
                                f"installer.open-cluster-management.io"
                                f'/oadp-subscription-spec=\'{{"source": "{oadp_operator.catalog_name}"}}\' --overwrite'
                            )
                            logger.info(
                                f"OADP catalog '{oadp_operator.catalog_name}' created - ACM will deploy the operator"
                            )
                            continue
                        else:
                            # Non-ACM: Create catalog and deploy operator
                            logger.info("Creating OADP catalog and deploying operator")
                            oadp_operator = OADPOperator(create_catalog=True)
                            oadp_operator.deploy()
                            logger.info("OADP operator deployed successfully")
                    if cluster.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM:
                        apply_oadp_workaround(namespace=constants.OADP_NAMESPACE)

    def do_deploy_rdr(self):
        """
        Call Regional DR deploy

        """
        try:
            # Multicluster: Handle all ODF multicluster DR ops
            if config.ENV_DATA.get("skip_dr_deployment", False):
                return
            if config.multicluster:
                deploy_dr = get_multicluster_dr_deployment()()
                deploy_dr.deploy()
        except Exception as e:
            logger.error(e)
            if config.REPORTING["gather_on_deploy_failure"]:
                # Let's do the collections separately to guard against one
                # of them failing
                try:
                    collect_ocs_logs(
                        "rdr_deployment",
                        ocs=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCP logs: {e}")
                try:
                    collect_ocs_logs(
                        "rdr_deployment",
                        ocp=False,
                        timeout=defaults.MUST_GATHER_TIMEOUT,
                    )
                except Exception as e:
                    logger.error(f"Failed to collect OCS logs: {e}")
            raise

    def do_deploy_lvmo(self):
        """
        call lvm deploy

        """
        self.deploy_lvmo()

    def do_deploy_cert_manager(self):
        """
        Installs cert-manager operator

        """
        if not config.ENV_DATA["skip_ocp_deployment"]:
            cert_manager_operator = defaults.CERT_MANAGER_OPERATOR_NAME
            cert_manager_namespace = defaults.CERT_MANAGER_NAMESPACE
            cert_manager_operator_csv = f"openshift-{cert_manager_operator}"

            # creating Namespace and operator group for cert-manager
            logger.info("Creating namespace and operator group for cert-manager")
            run_cmd(f"oc create -f {constants.CERT_MANAGER_NS_YAML}")

            deploy_cert_manager()
            self.wait_for_subscription(cert_manager_operator, cert_manager_namespace)
            self.wait_for_csv(cert_manager_operator, cert_manager_namespace)
            logger.info(
                f"Sleeping for 30 seconds after {cert_manager_operator} created"
            )
            time.sleep(30)
            package_manifest = PackageManifest(resource_name=cert_manager_operator_csv)
            package_manifest.wait_for_resource(timeout=120)
            csv_name = package_manifest.get_current_csv()
            csv = CSV(resource_name=csv_name, namespace=cert_manager_namespace)
            csv.wait_for_phase("Succeeded", timeout=300)

    def do_deploy_cnv(self):
        """
        Deploy CNV
        We run it in OCP deployment stage, hence `ship_ocs_deployment` is set True.
        When we run it in OCS deployment stage, the `skip_ocs_deployment` is set to False automatically and
        second installation does not happen.
        """
        if (
            config.DEPLOYMENT.get("cnv_deployment")
            and config.ENV_DATA["skip_ocs_deployment"]
        ):
            if config.ENV_DATA.get("skip_cnv_check_if_present"):
                check_cnv_deployed = False
                check_cnv_ready = False
            else:
                check_cnv_deployed = True
                check_cnv_ready = True
            CNVInstaller().deploy_cnv(check_cnv_deployed, check_cnv_ready)

    def do_deploy_hyperconverged(self):
        """
        Deploy HyperConverged Operator and resources that works instead of CNV operator.
        Should run on OCP deployment phase
        """
        if config.ENV_DATA["skip_ocs_deployment"]:
            if config.ENV_DATA.get(
                "deploy_hyperconverged"
            ) and not config.DEPLOYMENT.get("cnv_deployment"):
                from ocs_ci.deployment.hyperconverged import HyperConverged

                hyperconverged = HyperConverged()
                hyperconverged.deploy_hyperconverged()

    def do_deploy_metallb(self):
        """
        Deploy MetalLB
        """
        if config.DEPLOYMENT.get("metallb_operator"):
            MetalLBInstaller().deploy_lb()

    def do_deploy_fusion_access(self):
        """
        Enable IBM Fusion Access for SAN operator deployment after OCP is deployed.
        Triggered when ``config.DEPLOYMENT["fusion_access_deployment"]`` is True.
        """
        if (
            config.DEPLOYMENT.get("fusion_access_deployment")
            and config.ENV_DATA["skip_ocs_deployment"]
        ):
            from ocs_ci.deployment.fusion_access import FusionAccessOperator

            FusionAccessOperator().deploy()

    def do_deploy_fusion_access_storage_cluster(self):
        """
        Create the Fusion Access for SAN storage cluster via the OpenShift Console UI.

        Runs only when ``DEPLOYMENT.fusion_access_deployment`` is ``True`` in the
        active config and UI deployment conditions are met.  Navigation starts from
        :class:`~ocs_ci.ocs.ui.page_objects.page_navigator.PageNavigator`; the
        storage cluster wizard is driven by
        :class:`~ocs_ci.ocs.ui.page_objects.premigration_fusion_access_ui.PreMigrationFusionAccessUI`:

        1. Navigate to Storage → Fusion Access for SAN.
        2. Click "Create storage cluster" and select all worker nodes.
        3. Submit the storage cluster creation form.
        """
        if not config.DEPLOYMENT.get("fusion_access_deployment"):
            return

        if not ui_deployment_conditions():
            logger.warning(
                "Skipping Fusion Access storage cluster UI creation — "
                "UI deployment conditions are not met"
            )
            return

        logger.info(
            "fusion_access_deployment=True — starting Fusion Access storage "
            "cluster creation via UI"
        )
        from ocs_ci.ocs.ui.helpers_ui import login_ui, close_browser
        from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator

        login_ui()
        try:
            (
                PageNavigator()
                .nav_fusion_access_for_san_page()
                .create_fusion_access_storage_cluster()
            )
        finally:
            close_browser()

        logger.info(
            "Fusion Access storage cluster creation via UI completed successfully"
        )

    def do_deploy_hosted_spoke_clusters(self):
        """
        Deploy Hosted cluster(s)
        """
        if config.ENV_DATA.get("clusters", False) and (
            not config.ENV_DATA["skip_ocs_deployment"]
            or config.DEPLOYMENT.get("deploy_hosted_clusters")
        ):
            hosted_client_clusters = {
                name: data
                for name, data in config.ENV_DATA.get("clusters", {}).items()
                if data.get("cluster_type") == "hci_client"
            }
            if not hosted_client_clusters:
                return
            # imported locally due to a circular dependency
            from ocs_ci.deployment.hub_spoke import HostedClients

            HostedClients().do_deploy()

    def do_deploy_external_spoke_clusters(self):
        """
        Deploy External spoke cluster(s)
        """
        if config.ENV_DATA.get("clusters", False) and (
            not config.ENV_DATA["skip_ocs_deployment"]
            or config.DEPLOYMENT.get("deploy_hosted_clusters")
        ):
            ext_client_clusters = {
                name: data
                for name, data in config.ENV_DATA.get("clusters", {}).items()
                if data.get("cluster_type") == "ext_client"
            }
            if not ext_client_clusters:
                return
            # imported locally due to a circular dependency
            from ocs_ci.deployment.hub_spoke import ExternalClients

            ExternalClients().do_deploy()

    def deploy_cluster(self, log_cli_level="DEBUG"):
        """
        We are handling both OCP and OCS deployment here based on flags

        Args:
            log_cli_level (str): log level for installer (default: DEBUG)
        """
        self.do_deploy_ocp(log_cli_level)

        if config.ENV_DATA.get("workaround_mark_disks_as_ssd"):
            workaround_mark_disks_as_ssd()

        # TODO: use temporary directory for all temporary files of
        # ocs-deployment, not just here in this particular case
        tmp_path = Path(tempfile.mkdtemp(prefix="ocs-ci-deployment-"))
        logger.debug("created temporary directory %s", tmp_path)

        if config.DEPLOYMENT.get("install_cert_manager"):
            self.do_deploy_cert_manager()

        # Deployment of network split and or extra latency scripts via
        # machineconfig API happens after OCP but before OCS deployment.
        if (
            config.DEPLOYMENT.get("network_split_setup")
            or config.DEPLOYMENT.get("network_zone_latency")
        ) and not config.ENV_DATA["skip_ocp_deployment"]:
            master_zones = config.ENV_DATA.get("master_availability_zones")
            worker_zones = config.ENV_DATA.get("worker_availability_zones")
            # special external zone, which is directly defined by ip addr list,
            # such zone could represent external services, which we could block
            # access to via ax-bx-cx network split
            if config.DEPLOYMENT.get("network_split_zonex_addrs") is not None:
                x_addr_list = config.DEPLOYMENT["network_split_zonex_addrs"].split(",")
            else:
                x_addr_list = None
            if config.DEPLOYMENT.get("arbiter_deployment"):
                arbiter_zone = get_arbiter_location()
                logger.debug("detected arbiter zone: %s", arbiter_zone)
            else:
                arbiter_zone = None
            mc_dict = get_netsplit_mc(
                tmp_path,
                master_zones,
                worker_zones,
                enable_split=config.DEPLOYMENT.get("network_split_setup"),
                x_addr_list=x_addr_list,
                arbiter_zone=arbiter_zone,
                latency=config.DEPLOYMENT.get("network_zone_latency"),
            )
            machineconfig.deploy_machineconfig(
                tmp_path, "network-split", mc_dict, mcp_num=2
            )
        ocp_version = version.get_semantic_ocp_version_from_config()
        if (
            config.ENV_DATA.get("deploy_acm_hub_cluster")
            and ocp_version >= version.VERSION_4_9
        ):
            self.deploy_acm_hub()

        perform_lso_standalone_deployment = config.DEPLOYMENT.get(
            "lso_standalone_deployment", False
        ) and not ocp.OCP(kind=constants.STORAGECLASS).is_exist(
            resource_name=constants.DEFAULT_STORAGECLASS_LSO
        )
        if perform_lso_standalone_deployment:
            if config.ENV_DATA.get("skip_disks_cleanup", False):
                logger.info("Skipping disks cleanup")
            else:
                logger.info("Performing Disk cleanup")
                cleanup_nodes_for_lso_install()
            setup_local_storage(storageclass=constants.DEFAULT_STORAGECLASS_LSO)

        if config.DEPLOYMENT.get("enable_nested_virtualization"):
            from ocs_ci.deployment.hub_spoke import (
                enable_nested_virtualization,
            )

            enable_nested_virtualization()
        if (
            config.DEPLOYMENT.get("enable_data_replication_separation_public")
            and config.ENV_DATA.get("cluster_type") == "provider"
        ):
            annotate_worker_nodes_with_mon_ip()

        self.do_deploy_lvmo()
        self.do_deploy_submariner()
        if config.DEPLOYMENT.get("unique_rack_node_labels"):
            create_unique_rack_labels()
        self.do_gitops_deploy()
        self.do_deploy_oadp()
        self.do_deploy_ocs()
        self.do_deploy_rdr()
        self.do_deploy_mce()
        self.do_deploy_cnv()
        self.do_deploy_hyperconverged()
        self.do_deploy_metallb()
        self.do_deploy_fusion_access()
        self.do_deploy_fusion_access_storage_cluster()
        self.do_deploy_hosted_spoke_clusters()
        self.do_deploy_external_spoke_clusters()

    def deploy_ocp(self, log_cli_level="DEBUG"):
        """
        Base deployment steps, the rest should be implemented in the child
        class.

        Args:
            log_cli_level (str): log level for installer (default: DEBUG)
        """
        self.ocp_deployment = self.OCPDeployment()
        # self.ocp_deployment.outer is a dependency injection,
        # necessary to refer an outer instance methods from the inner OCPDeployment
        # works for all classes inherited from Deployment
        self.ocp_deployment.outer = self
        self.ocp_deployment.deploy_prereq()
        self.ocp_deployment.deploy(log_cli_level)
        # logging the cluster UUID so that we can ask for it's telemetry data
        cluster_id = run_cmd(
            "oc get clusterversion version -o jsonpath='{.spec.clusterID}'"
        )
        logger.info(f"clusterID (UUID): {cluster_id}")

    def post_ocp_deploy(self):
        """
        Function does post OCP deployment stuff we need to do.
        """
        managed_azure = (
            config.ENV_DATA["platform"] == constants.AZURE_PLATFORM
            and config.ENV_DATA["deployment_type"] == "managed"
        )
        # In the case of ARO deployment we are handling it much earlier in deployment
        # itself as it's needed sooner.
        if not managed_azure:
            if config.DEPLOYMENT.get("use_custom_ingress_ssl_cert"):
                configure_custom_ingress_cert()
            if config.DEPLOYMENT.get("use_custom_api_ssl_cert"):
                configure_custom_api_cert()
        verify_all_nodes_created()
        set_selinux_permissions()
        set_registry_to_managed_state()
        if config.ENV_DATA["deployment_type"] not in (
            constants.MANAGED_DEPL_TYPE,
            constants.MANAGED_CP_DEPL_TYPE,
            constants.AI_AGENT_DEPL_TYPE,
        ):
            add_stage_cert()
        if config.ENV_DATA.get("huge_pages"):
            enable_huge_pages()
        if config.DEPLOYMENT.get("dummy_zone_node_labels"):
            create_dummy_zone_labels()
        ibmcloud_ipi = (
            config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"] == "ipi"
        )
        if ibmcloud_ipi:
            ibmcloud.label_nodes_region()
        vsphere_upi = (
            config.ENV_DATA["platform"] == constants.VSPHERE_PLATFORM
            and config.ENV_DATA["deployment_type"] == "upi"
        )
        # Workaround for OCPBUGS-100052: vSphere UPI nodes are missing the
        # platform-type label after OCP 4.22+. Revert once the bug is fixed.
        if (
            vsphere_upi
            and version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22
        ):
            logger.info("Labeling all nodes with platform-type=vsphere for vSphere UPI")
            label_nodes_platform_type(platform_type="vsphere")
        # configure Ingress Node Firewall and restrict SSH access to nodes
        if config.ENV_DATA.get("restrict_ssh_access_to_nodes", False):
            try:
                restrict_ssh_access_to_nodes()
            except Exception as err:
                logger.warning(
                    f"Ingress Node Firewall deployment and SSH access to nodes restriction failed: {err}"
                )
        # Setup iSCSI if configured
        if config.ENV_DATA.get("iscsi_setup", False):
            try:
                logger.info("Setting up iSCSI configuration after OCP deployment...")
                iscsi_setup()
            except Exception as err:
                logger.warning(
                    f"iSCSI setup failed: {err}. Continuing with deployment..."
                )

        # Deploy KMM operator if configured
        if config.DEPLOYMENT.get("kmm_deployment"):
            try:
                logger.info("Deploying KMM operator after OCP deployment...")
                deploy_kmm_operator()
            except Exception as err:
                logger.warning(
                    f"KMM operator deployment failed: {err}. Continuing with deployment..."
                )

        # Configure image registry with PVC if configured
        if config.DEPLOYMENT.get("image_registry_pvc_deployment"):
            try:
                logger.info(
                    "Configuring image registry with PVC after OCP deployment..."
                )
                configure_image_registry_with_pvc()
            except Exception as err:
                logger.warning(
                    f"Image registry PVC configuration failed: {err}. Continuing with deployment..."
                )

    def label_and_taint_nodes(self):
        """
        Label and taint worker nodes to be used by OCS operator
        """

        # TODO: remove this "heuristics", it doesn't belong there, the process
        # should be explicit and simple, this is asking for trouble, bugs and
        # silently invalid deployments ...
        # See https://github.com/red-hat-storage/ocs-ci/issues/4470
        arbiter_deployment = config.DEPLOYMENT.get("arbiter_deployment")

        nodes = ocp.OCP(kind="node").get().get("items", [])

        worker_nodes = [
            node
            for node in nodes
            if constants.WORKER_LABEL in node["metadata"]["labels"]
        ]
        if not worker_nodes:
            raise UnavailableResourceException("No worker node found!")
        az_worker_nodes = {}
        for node in worker_nodes:
            az = node["metadata"]["labels"].get(constants.ZONE_LABEL)
            az_node_list = az_worker_nodes.get(az, [])
            az_node_list.append(node["metadata"]["name"])
            az_worker_nodes[az] = az_node_list
        logger.debug(f"Found the worker nodes in AZ: {az_worker_nodes}")

        if arbiter_deployment:
            to_label = config.DEPLOYMENT.get("ocs_operator_nodes_to_label", 4)
        else:
            to_label = config.DEPLOYMENT.get("ocs_operator_nodes_to_label")

        distributed_worker_nodes = []
        if arbiter_deployment and config.DEPLOYMENT.get("arbiter_autodetect"):
            for az in list(az_worker_nodes.keys()):
                az_node_list = az_worker_nodes.get(az)
                if az_node_list and len(az_node_list) > 1:
                    node_names = az_node_list[:2]
                    distributed_worker_nodes += node_names
        elif arbiter_deployment and not config.DEPLOYMENT.get("arbiter_autodetect"):
            to_label_per_az = int(
                to_label / len(config.ENV_DATA.get("worker_availability_zones"))
            )
            for az in list(config.ENV_DATA.get("worker_availability_zones")):
                az_node_list = az_worker_nodes.get(az)
                if az_node_list and len(az_node_list) > 1:
                    node_names = az_node_list[:to_label_per_az]
                    distributed_worker_nodes += node_names
                else:
                    raise UnavailableResourceException(
                        "Atleast 2 worker nodes required for arbiter cluster in zone %s",
                        az,
                    )
        else:
            while az_worker_nodes:
                for az in list(az_worker_nodes.keys()):
                    az_node_list = az_worker_nodes.get(az)
                    if az_node_list:
                        node_name = az_node_list.pop(0)
                        distributed_worker_nodes.append(node_name)
                    else:
                        del az_worker_nodes[az]
        logger.info(f"Distributed worker nodes for AZ: {distributed_worker_nodes}")

        to_taint = config.DEPLOYMENT.get("ocs_operator_nodes_to_taint", 0)

        distributed_worker_count = len(distributed_worker_nodes)
        if distributed_worker_count < to_label or distributed_worker_count < to_taint:
            logger.info(f"All nodes: {nodes}")
            logger.info(f"Distributed worker nodes: {distributed_worker_nodes}")
            raise UnavailableResourceException(
                f"Not enough distributed worker nodes: {distributed_worker_count} to label: "
                f"{to_label} or taint: {to_taint}!"
            )

        _ocp = ocp.OCP(kind="node")
        workers_to_label = " ".join(distributed_worker_nodes[:to_label])
        if workers_to_label:
            logger.info(
                f"Label nodes: {workers_to_label} with label: "
                f"{constants.OPERATOR_NODE_LABEL}"
            )
            label_cmds = [
                (
                    f"label nodes {workers_to_label} "
                    f"{constants.OPERATOR_NODE_LABEL} --overwrite"
                )
            ]
            if config.DEPLOYMENT.get("infra_nodes") and not config.ENV_DATA.get(
                "infra_replicas"
            ):
                logger.info(
                    f"Label nodes: {workers_to_label} with label: "
                    f"{constants.INFRA_NODE_LABEL}"
                )
                label_cmds.append(
                    f"label nodes {workers_to_label} "
                    f"{constants.INFRA_NODE_LABEL} --overwrite"
                )

            for cmd in label_cmds:
                _ocp.exec_oc_cmd(command=cmd)

        workers_to_taint = " ".join(distributed_worker_nodes[:to_taint])
        if workers_to_taint:
            logger.info(
                f"Taint nodes: {workers_to_taint} with taint: "
                f"{constants.OPERATOR_NODE_TAINT}"
            )
            taint_cmd = (
                f"adm taint nodes {workers_to_taint} {constants.OPERATOR_NODE_TAINT}"
            )
            _ocp.exec_oc_cmd(command=taint_cmd)

    def subscribe_ocs(self):
        """
        This method subscription manifest and subscribe to OCS operator.

        """
        live_deployment = config.DEPLOYMENT.get("live_deployment")
        platform = config.ENV_DATA["platform"]
        aws_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled")
            and platform in constants.AWS_STS_PLATFORMS
        )
        azure_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled")
            and platform == constants.AZURE_PLATFORM
        )
        gcp_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled") and platform == constants.GCP_PLATFORM
        )
        managed_ibmcloud = (
            platform == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"] == "managed"
        )
        if managed_ibmcloud and not live_deployment:
            link_all_sa_and_secret_and_delete_pods(constants.OCS_SECRET, self.namespace)
        operator_selector = get_selector_for_ocs_operator()
        # wait for package manifest
        # For OCS version >= 4.9, we have odf-operator
        ocs_version = version.get_semantic_ocs_version_from_config()
        if ocs_version >= version.VERSION_4_9:
            ocs_operator_name = defaults.ODF_OPERATOR_NAME
            subscription_file = constants.SUBSCRIPTION_ODF_YAML
        else:
            ocs_operator_name = defaults.OCS_OPERATOR_NAME
            subscription_file = constants.SUBSCRIPTION_YAML

        package_manifest = PackageManifest(
            resource_name=ocs_operator_name,
            selector=operator_selector,
        )
        # Wait for package manifest is ready
        package_manifest.wait_for_resource(timeout=300)
        default_channel = package_manifest.get_default_channel()
        subscription_yaml_data = templating.load_yaml(subscription_file)
        subscription_plan_approval = config.DEPLOYMENT.get("subscription_plan_approval")
        if subscription_plan_approval:
            subscription_yaml_data["spec"][
                "installPlanApproval"
            ] = subscription_plan_approval
        custom_channel = config.DEPLOYMENT.get("ocs_csv_channel")
        if custom_channel:
            logger.info(f"Custom channel will be used: {custom_channel}")
            subscription_yaml_data["spec"]["channel"] = custom_channel
        else:
            logger.info(f"Default channel will be used: {default_channel}")
            subscription_yaml_data["spec"]["channel"] = default_channel
        rosa_hcp_non_ga = platform == constants.ROSA_HCP_PLATFORM and bool(
            config.DEPLOYMENT.get("ocs_registry_image")
        )
        if config.DEPLOYMENT.get("fdf_standalone_deployment", False):
            # Standalone FDF (RHSTOR-8840): resolve odf-operator from the IBM
            # catalog source created by StandaloneFDFCatalogSource, not redhat-operators.
            subscription_yaml_data["spec"][
                "source"
            ] = constants.FDF_STANDALONE_CATALOG_SOURCE_NAME
            logger.info(
                "FDF standalone: subscription source set to '%s'",
                constants.FDF_STANDALONE_CATALOG_SOURCE_NAME,
            )
        elif config.DEPLOYMENT.get("live_deployment") and not rosa_hcp_non_ga:
            subscription_yaml_data["spec"]["source"] = config.DEPLOYMENT.get(
                "live_content_source", defaults.LIVE_CONTENT_SOURCE
            )
        elif platform == constants.ROSA_HCP_PLATFORM and (
            not live_deployment or rosa_hcp_non_ga
        ):
            subscription_yaml_data["spec"]["source"] = constants.OCS_CATALOG_SOURCE_NAME
        if aws_sts_deployment:
            if "config" not in subscription_yaml_data["spec"]:
                subscription_yaml_data["spec"]["config"] = {}
            role_arn_data = {"name": "ROLEARN", "value": self.sts_role_arn}
            if "env" not in subscription_yaml_data["spec"]["config"]:
                subscription_yaml_data["spec"]["config"]["env"] = [role_arn_data]
            else:
                subscription_yaml_data["spec"]["config"]["env"].append([role_arn_data])
        elif azure_sts_deployment:
            if "config" not in subscription_yaml_data["spec"]:
                subscription_yaml_data["spec"]["config"] = {}
            azure_auth_data = config.AUTH["azure_auth"]
            mi_client_id = (
                self.azure_noobaa_mi_client_id or azure_auth_data["client_id"]
            )
            azure_sub_data = [
                {"name": "CLIENTID", "value": mi_client_id},
                {"name": "TENANTID", "value": azure_auth_data["tenant_id"]},
                {
                    "name": "SUBSCRIPTIONID",
                    "value": azure_auth_data["subscription_id"],
                },
                {
                    "name": "RESOURCEGROUP",
                    "value": config.ENV_DATA["cluster_name"],
                },
            ]
            if "env" not in subscription_yaml_data["spec"]["config"]:
                subscription_yaml_data["spec"]["config"]["env"] = azure_sub_data
            else:
                subscription_yaml_data["spec"]["config"]["env"].extend(azure_sub_data)
        elif gcp_sts_deployment:
            if not self.gcp_wif_params or not self.gcp_noobaa_sa_email:
                raise ValueError(
                    "GCP WIF parameters or NooBaa SA email not initialized. "
                    "Ensure deploy_ocs_via_operator() ran the GCP STS block "
                    "before subscribe_ocs()."
                )
            if "config" not in subscription_yaml_data["spec"]:
                subscription_yaml_data["spec"]["config"] = {}
            gcp_sub_data = [
                {
                    "name": "PROJECT_NUMBER",
                    "value": self.gcp_wif_params["project_number"],
                },
                {"name": "POOL_ID", "value": self.gcp_wif_params["pool_id"]},
                {
                    "name": "PROVIDER_ID",
                    "value": self.gcp_wif_params["provider_id"],
                },
                {
                    "name": "SERVICE_ACCOUNT_EMAIL",
                    "value": self.gcp_noobaa_sa_email,
                },
            ]
            if "env" not in subscription_yaml_data["spec"]["config"]:
                subscription_yaml_data["spec"]["config"]["env"] = gcp_sub_data
            else:
                subscription_yaml_data["spec"]["config"]["env"].extend(gcp_sub_data)

        subscription_yaml_data["metadata"]["namespace"] = self.namespace
        subscription_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="subscription_manifest", delete=False
        )
        templating.dump_data_to_temp_yaml(
            subscription_yaml_data, subscription_manifest.name
        )
        run_cmd(f"oc apply -f {subscription_manifest.name}")
        self.wait_for_subscription(ocs_operator_name)
        if subscription_plan_approval == "Manual":
            wait_for_install_plan_and_approve(self.namespace)
            csv_name = package_manifest.get_current_csv(channel=custom_channel)
            csv = CSV(resource_name=csv_name, namespace=self.namespace)
            csv.wait_for_phase("Installing", timeout=60)
        self.wait_for_csv(ocs_operator_name)
        logger.info("Sleeping for 30 seconds after CSV created")
        time.sleep(30)

    def wait_for_subscription(self, subscription_name, namespace=None):
        """
        Wait for the subscription to appear

        Args:
            subscription_name (str): Subscription name pattern
            namespace (str): Namespace name for checking subscription if None then default from ENV_DATA

        """
        if not namespace:
            namespace = self.namespace

        ocp.OCP(kind=constants.SUBSCRIPTION_COREOS, namespace=namespace)
        for sample in TimeoutSampler(
            300,
            10,
            ocp.OCP,
            kind=constants.SUBSCRIPTION_COREOS,
            namespace=namespace,
        ):
            subscriptions = sample.get().get("items", [])
            for subscription in subscriptions:
                found_subscription_name = subscription.get("metadata", {}).get(
                    "name", ""
                )
                if subscription_name in found_subscription_name:
                    logger.info(f"Subscription found: {found_subscription_name}")
                    return
                logger.debug(f"Still waiting for the subscription: {subscription_name}")

    def wait_for_csv(self, csv_name, namespace=None):
        """
        Wait for the CSV to appear

        Args:
            csv_name (str): CSV name pattern
            namespace (str): Namespace where CSV exists

        """
        namespace = namespace or self.namespace
        ocp.OCP(kind="subscription", namespace=namespace)
        for sample in TimeoutSampler(300, 10, ocp.OCP, kind="csv", namespace=namespace):
            csvs = sample.get().get("items", [])
            for csv in csvs:
                found_csv_name = csv.get("metadata", {}).get("name", "")
                if csv_name in found_csv_name:
                    logger.info(f"CSV found: {found_csv_name}")
                    return
                logger.debug(f"Still waiting for the CSV: {csv_name}")

    def deploy_ocs_via_operator(self, image=None):
        """
        Method for deploy OCS via OCS operator

        Args:
            image (str): Image of ocs registry.

        """
        ui_deployment = config.DEPLOYMENT.get("ui_deployment")
        live_deployment = config.DEPLOYMENT.get("live_deployment")
        local_storage = config.DEPLOYMENT.get("local_storage")
        perform_lso_standalone_deployment = config.DEPLOYMENT.get(
            "lso_standalone_deployment", False
        )
        platform = config.ENV_DATA.get("platform").lower()
        aws_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled")
            and platform in constants.AWS_STS_PLATFORMS
        )

        add_new_disks_for_lso = True
        # Simulate bluestore label on worker nodes before deploying OCS.
        # Must run before ui_deployment early-return so it applies to both
        # UI and non-UI paths.
        simulate_bluestore_label = config.ENV_DATA.get(
            "simulate_bluestore_label", False
        )
        if simulate_bluestore_label:
            from ocs_ci.deployment.helpers.ceph_cluster import (
                simulate_full_ceph_bluestore_process_on_wnodes,
            )

            log_step("Simulate Ceph OSD bluestore on worker nodes")
            simulate_full_ceph_bluestore_process_on_wnodes()
            add_new_disks_for_lso = False

        # Standalone FDF (RHSTOR-8840): create the IBM catalog source BEFORE
        # the ui_deployment early-return so the ibm-operators CatalogSource is
        # present and READY regardless of whether the rest of the install is
        # driven by the UI or the CLI path.  deployment_with_ui() will then
        # find the CatalogSource already READY and skip its own
        # create_catalog_source() call (see that method below).
        fdf_standalone = config.DEPLOYMENT.get("fdf_standalone_deployment", False)
        if fdf_standalone:
            logger.test_step(
                "Create FDF standalone CatalogSource (ibm-operators) and wait READY"
            )
            create_fdf_standalone_catalog_source()

        if ui_deployment and ui_deployment_conditions():
            log_step("Start ODF deployment with UI")
            self.deployment_with_ui()
            # Skip the rest of the deployment when deploy via UI
            return
        else:
            log_step("Deployment of OCS via OCS operator")
            if not config.ENV_DATA["mcg_only_deployment"]:
                self.label_and_taint_nodes()

        if aws_sts_deployment:
            log_step("Create STS role and attach AmazonS3FullAccess Policy")
            role_data = create_and_attach_sts_role()
            self.sts_role_arn = role_data["Role"]["Arn"]
        azure_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled")
            and platform == constants.AZURE_PLATFORM
        )
        if azure_sts_deployment:
            logger.test_step("Create Azure managed identity for NooBaa STS")
            azure_util = AzureUtil()
            azure_util.az_login()
            self.azure_noobaa_mi_client_id = azure_util.create_noobaa_managed_identity(
                cluster_name=config.ENV_DATA["cluster_name"],
                resource_group=config.ENV_DATA["cluster_name"],
                subscription_id=config.AUTH["azure_auth"]["subscription_id"],
            )
        gcp_sts_deployment = (
            config.DEPLOYMENT.get("sts_enabled") and platform == constants.GCP_PLATFORM
        )
        if gcp_sts_deployment:
            logger.test_step("Create GCP service account for NooBaa WIF")
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = SERVICE_ACCOUNT_KEY_FILEPATH
            sa_dict = load_service_account_key_dict()
            gcp_project_id = (
                config.ENV_DATA.get("gcp_project_id") or sa_dict["project_id"]
            )
            self.gcp_wif_params = get_wif_params_from_cluster()
            cluster_path = config.ENV_DATA["cluster_path"]
            infra_id = get_infra_id(cluster_path)
            sa_name = build_noobaa_sa_name(infra_id)
            self.gcp_noobaa_sa_email = create_noobaa_gcp_service_account(
                gcp_project_id=gcp_project_id,
                project_number=self.gcp_wif_params["project_number"],
                pool_id=self.gcp_wif_params["pool_id"],
                sa_name=sa_name,
            )
        stage_testing = config.DEPLOYMENT.get("stage_rh_osbs")
        konflux_build = config.DEPLOYMENT.get("konflux_build")
        upgrade = config.UPGRADE.get("upgrade", False)
        rosa_hcp = config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM
        rosa_hcp_non_ga = rosa_hcp and bool(config.DEPLOYMENT.get("ocs_registry_image"))
        # fdf_standalone CatalogSource is created above (before ui_deployment
        # early-return) so it is available for both UI and CLI paths.
        # Here we only need to fall through to the normal OCS catalog source
        # when fdf_standalone is NOT set.
        if (
            not fdf_standalone
            and (not live_deployment or rosa_hcp_non_ga)
            and not (stage_testing and konflux_build and not rosa_hcp)
        ):
            log_step("Create catalog source and wait it to be READY")
            create_catalog_source(image)
        if konflux_build and stage_testing:
            if config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM:
                log_step(
                    "ROSA HCP: mirrors applied via worker filesystem "
                    "inside get_and_apply_idms_from_catalog — skipping IDMS apply and MCP wait"
                )
            else:
                log_step("Creating stage ImageDigestMirrorSet")
                exec_cmd(f"oc apply -f {constants.STAGE_IMAGE_DIGEST_MIRROR_SET_YAML}")
                if not upgrade:
                    log_step("Creating stage TagMirrorSet")
                    exec_cmd(f"oc apply -f {constants.STAGE_TAG_MIRROR_SET_YAML}")
                    log_step("Sleeping 60 seconds after applying tag mirror set.")
                time.sleep(60)
                log_step("Waiting max 30 mins for master MCP to get updated")
                exec_cmd(
                    "oc wait --for=condition=Updated --timeout=30m mcp/master",
                    timeout=2100,
                )
                log_step("Waiting max 30 mins for worker MCP to get updated")
                exec_cmd(
                    "oc wait --for=condition=Updated --timeout=30m mcp/worker",
                    timeout=2100,
                )

        # with Hub/Spoke deployments LSO on IBM BareMetal is a mandatory requirement, it is installed on Dependency
        # stage when config["DEPLOYMENT"]["lso_standalone_deployment"] is set to True
        # hence perform_lso_standalone_deployment must be False if we want to deploy LSO with ODF operator and do not
        # execute 2nd LSO installation
        if local_storage and not perform_lso_standalone_deployment:
            # we only deploy LSO if localblock storageclass is not present, otherwise we will fail with 2nd installation
            lso_deployed = ocp.OCP(kind=constants.STORAGECLASS).is_exist(
                resource_name=constants.DEFAULT_STORAGECLASS_LSO
            )
            if not lso_deployed:
                log_step("Deploy and setup Local Storage Operator")
                setup_local_storage(
                    storageclass=constants.DEFAULT_STORAGECLASS_LSO,
                    add_new_disks=add_new_disks_for_lso,
                )

        simulate_bluestore_label_dmcrypt = config.ENV_DATA.get(
            "simulate_bluestore_label_dmcrypt", False
        )
        if local_storage and simulate_bluestore_label_dmcrypt:
            from ocs_ci.deployment.helpers.ceph_cluster import (
                simulate_full_ceph_bluestore_dmcrypt_process_on_wnodes,
            )

            logger.test_step(
                "Simulate encrypted Ceph BlueStore (dm-crypt) on worker nodes"
            )
            assert simulate_full_ceph_bluestore_dmcrypt_process_on_wnodes(
                add_disks=False, clear_signatures=False
            ), ("Encrypted BlueStore (dm-crypt) simulation failed on " "worker nodes")

        log_step("Creating namespace and operator group")
        # patch OLM YAML with the namespace
        olm_ns_op_group_data = list(templating.load_yaml(constants.OLM_YAML, True))

        if self.namespace != constants.OPENSHIFT_STORAGE_NAMESPACE:
            for cr in olm_ns_op_group_data:
                if cr["kind"] == "Namespace":
                    cr["metadata"]["name"] = self.namespace
                elif cr["kind"] == "OperatorGroup":
                    cr["metadata"]["namespace"] = self.namespace
                    cr["spec"]["targetNamespaces"] = [self.namespace]

            templating.dump_data_to_temp_yaml(olm_ns_op_group_data, constants.OLM_YAML)

        try:
            retry(
                CommandFailed,
                tries=5,
                delay=15,
                backoff=1,
                text_in_exception=(
                    "resource quota evaluation timed out",
                    "Internal error occurred",
                ),
            )(run_cmd)(f"oc create -f {constants.OLM_YAML}")
        except CommandFailed as ex:
            if "AlreadyExists" in str(ex):
                logger.info("OLM resources already exist, calling apply to update!")
                run_cmd(f"oc apply -f {constants.OLM_YAML}")
            else:
                raise

        # Create Multus Networks
        if config.ENV_DATA.get("is_multus_enabled"):
            log_step("Establish Multus Network")
            ocs_version = version.get_semantic_ocs_version_from_config()
            if (
                config.ENV_DATA.get("multus_create_public_net")
                and ocs_version >= version.VERSION_4_16
            ):
                nmstate_operator = NMStateOperator(
                    create_catalog=True,
                )
                nmstate_operator.deploy()
                from ocs_ci.helpers.helpers import (
                    configure_node_network_configuration_policy_on_all_worker_nodes,
                )

                configure_node_network_configuration_policy_on_all_worker_nodes()

            create_public_net = config.ENV_DATA["multus_create_public_net"]
            create_cluster_net = config.ENV_DATA["multus_create_cluster_net"]
            interfaces = set()
            if create_public_net:
                interfaces.add(config.ENV_DATA["multus_public_net_interface"])
            if create_cluster_net:
                interfaces.add(config.ENV_DATA["multus_cluster_net_interface"])
            worker_nodes = get_worker_nodes()
            node_obj = ocp.OCP(kind="node")
            platform = config.ENV_DATA.get("platform").lower()
            if platform not in [
                constants.BAREMETAL_PLATFORM,
                constants.HCI_BAREMETAL,
            ]:
                for node in worker_nodes:
                    for interface in interfaces:
                        ip_link_cmd = f"ip link set promisc on {interface}"
                        node_obj.exec_oc_debug_cmd(
                            node=node,
                            cmd_list=[ip_link_cmd],
                            namespace="default",
                        )

            if create_public_net:
                use_vlan = config.ENV_DATA.get("multus_use_vlan", False)
                logger.info("Creating Multus public network")

                # Determine which template to use
                if use_vlan:
                    nad_to_load = constants.MULTUS_PUBLIC_NET_VLAN_YAML
                    logger.info("Using VLAN-based public network template")
                elif config.DEPLOYMENT.get("ipv6"):
                    nad_to_load = constants.MULTUS_PUBLIC_NET_IPV6_YAML
                else:
                    nad_to_load = constants.MULTUS_PUBLIC_NET_YAML

                public_net_data = templating.load_yaml(nad_to_load)
                public_net_data["metadata"]["name"] = config.ENV_DATA.get(
                    "multus_public_net_name"
                )
                public_net_data["metadata"]["namespace"] = config.ENV_DATA.get(
                    "multus_public_net_namespace"
                )
                public_net_config_str = public_net_data["spec"]["config"]
                public_net_config_dict = json.loads(public_net_config_str)

                # Configure master interface
                if use_vlan:
                    # For VLAN mode, master is the VLAN interface
                    vlan_id = config.ENV_DATA.get("multus_public_net_vlan_id", 201)
                    base_interface = config.ENV_DATA.get("multus_public_net_interface")
                    vlan_interface = f"{base_interface}.{vlan_id}"
                    public_net_config_dict["master"] = vlan_interface
                    logger.info(
                        f"Public network using VLAN interface: {vlan_interface}"
                    )
                else:
                    # For non-VLAN mode, master is the base interface
                    public_net_config_dict["master"] = config.ENV_DATA.get(
                        "multus_public_net_interface"
                    )

                # Configure IP range
                if not config.DEPLOYMENT.get("ipv6"):
                    if use_vlan and config.ENV_DATA.get("multus_public_net_ip_range"):
                        public_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                            "multus_public_net_ip_range"
                        )
                    else:
                        public_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                            "multus_public_net_range"
                        )
                else:
                    public_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                        "multus_public_ipv6_net_range"
                    )

                # Configure IP range limits for VLAN mode
                if use_vlan:
                    # Add routes to shim network (critical for host-to-pod communication)
                    # Default shim network is 192.168.252.0/24 (shim IPs assigned starting at .5)
                    shim_network = config.ENV_DATA.get(
                        "multus_public_net_shim_network", "192.168.252.0/24"
                    )
                    if "routes" not in public_net_config_dict["ipam"]:
                        public_net_config_dict["ipam"]["routes"] = []
                    # Ensure route to shim network exists
                    if not any(
                        r.get("dst") == shim_network
                        for r in public_net_config_dict["ipam"]["routes"]
                    ):
                        public_net_config_dict["ipam"]["routes"].append(
                            {"dst": shim_network}
                        )
                    logger.info(f"Added route to shim network: {shim_network}")

                public_net_config_dict["type"] = config.ENV_DATA.get(
                    "multus_public_net_type"
                )
                public_net_config_dict["mode"] = config.ENV_DATA.get(
                    "multus_public_net_mode"
                )
                public_net_data["spec"]["config"] = json.dumps(public_net_config_dict)
                public_net_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="multus_public", delete=False
                )
                templating.dump_data_to_temp_yaml(public_net_data, public_net_yaml.name)
                run_cmd(f"oc create -f {public_net_yaml.name}")

            if create_cluster_net:
                use_vlan = config.ENV_DATA.get("multus_use_vlan", False)
                logger.info("Creating Multus cluster network")

                # Determine which template to use
                if use_vlan:
                    nad_to_load = constants.MULTUS_CLUSTER_NET_VLAN_YAML
                    logger.info("Using VLAN-based cluster network template")
                elif config.DEPLOYMENT.get("ipv6"):
                    nad_to_load = constants.MULTUS_CLUSTER_NET_IPV6_YAML
                else:
                    nad_to_load = constants.MULTUS_CLUSTER_NET_YAML

                cluster_net_data = templating.load_yaml(nad_to_load)
                cluster_net_data["metadata"]["name"] = config.ENV_DATA.get(
                    "multus_cluster_net_name"
                )
                cluster_net_data["metadata"]["namespace"] = config.ENV_DATA.get(
                    "multus_cluster_net_namespace"
                )
                cluster_net_config_str = cluster_net_data["spec"]["config"]
                cluster_net_config_dict = json.loads(cluster_net_config_str)

                # Configure master interface
                if use_vlan:
                    # For VLAN mode, master is the VLAN interface
                    vlan_id = config.ENV_DATA.get("multus_cluster_net_vlan_id", 202)
                    base_interface = config.ENV_DATA.get("multus_cluster_net_interface")
                    vlan_interface = f"{base_interface}.{vlan_id}"
                    cluster_net_config_dict["master"] = vlan_interface
                    logger.info(
                        f"Cluster network using VLAN interface: {vlan_interface}"
                    )
                else:
                    # For non-VLAN mode, master is the base interface
                    cluster_net_config_dict["master"] = config.ENV_DATA.get(
                        "multus_cluster_net_interface"
                    )

                # Configure IP range
                if not config.DEPLOYMENT.get("ipv6"):
                    if use_vlan and config.ENV_DATA.get("multus_cluster_net_ip_range"):
                        cluster_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                            "multus_cluster_net_ip_range"
                        )
                    else:
                        cluster_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                            "multus_cluster_net_range"
                        )
                else:
                    cluster_net_config_dict["ipam"]["range"] = config.ENV_DATA.get(
                        "multus_cluster_ipv6_net_range"
                    )

                # Configure IP range limits for VLAN mode
                if use_vlan:
                    if config.ENV_DATA.get("multus_cluster_net_ip_range_start"):
                        cluster_net_config_dict["ipam"]["range_start"] = (
                            config.ENV_DATA.get("multus_cluster_net_ip_range_start")
                        )
                    if config.ENV_DATA.get("multus_cluster_net_ip_range_end"):
                        cluster_net_config_dict["ipam"]["range_end"] = (
                            config.ENV_DATA.get("multus_cluster_net_ip_range_end")
                        )
                    # Remove routes for VLAN mode (not needed)
                    cluster_net_config_dict["ipam"].pop("routes", None)

                cluster_net_config_dict["mode"] = config.ENV_DATA.get(
                    "multus_cluster_net_mode"
                )
                cluster_net_data["spec"]["config"] = json.dumps(cluster_net_config_dict)
                cluster_net_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="multus_cluster", delete=False
                )
                templating.dump_data_to_temp_yaml(
                    cluster_net_data, cluster_net_yaml.name
                )
                run_cmd(f"oc create -f {cluster_net_yaml.name}")

        disable_addon = config.DEPLOYMENT.get("ibmcloud_disable_addon")
        managed_ibmcloud = (
            config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"] == "managed"
        )
        if managed_ibmcloud:
            ibmcloud.add_deployment_dependencies()
            if not live_deployment:
                log_step("Create ODF(OCS) secret (mostly for IBM Cloud Storage)")
                create_ocs_secret(self.namespace)
        if config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM:
            if config.DEPLOYMENT.get("create_ibm_cos_secret", True):
                log_step("Creating secret for IBM Cloud storage")
                with open(constants.IBM_COS_SECRET_YAML, "r") as cos_secret_fd:
                    cos_secret_data = yaml.load(cos_secret_fd, Loader=yaml.SafeLoader)
                key_id = config.AUTH["ibmcloud"]["ibm_cos_access_key_id"]
                key_secret = config.AUTH["ibmcloud"]["ibm_cos_secret_access_key"]
                cos_secret_data["data"]["IBM_COS_ACCESS_KEY_ID"] = key_id
                cos_secret_data["data"]["IBM_COS_SECRET_ACCESS_KEY"] = key_secret
                cos_secret_data["metadata"]["namespace"] = config.ENV_DATA[
                    "cluster_namespace"
                ]
                cos_secret_data_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="cos_secret", delete=False
                )
                templating.dump_data_to_temp_yaml(
                    cos_secret_data, cos_secret_data_yaml.name
                )
                exec_cmd(f"oc create -f {cos_secret_data_yaml.name}")
        if managed_ibmcloud and live_deployment and not disable_addon:
            log_step("Deploy ODF addon for IBM cloud managed")
            self.deploy_odf_addon()
            return
        log_step("Subscribe to ODF(OCS) operator and wait CSV to be 'Succeeded'")
        self.subscribe_ocs()
        operator_selector = get_selector_for_ocs_operator()
        subscription_plan_approval = config.DEPLOYMENT.get("subscription_plan_approval")
        ocs_version = version.get_semantic_ocs_version_from_config()
        ocs_operator_names = get_required_csvs()

        channel = config.DEPLOYMENT.get("ocs_csv_channel")
        is_ibm_sa_linked = False

        for ocs_operator_name in ocs_operator_names:
            package_manifest = PackageManifest(
                resource_name=ocs_operator_name,
                selector=operator_selector,
                subscription_plan_approval=subscription_plan_approval,
            )
            package_manifest.wait_for_resource(timeout=600)
            csv_name = package_manifest.get_current_csv(channel=channel)
            csv = CSV(resource_name=csv_name, namespace=self.namespace)
            if managed_ibmcloud and not live_deployment:
                if not is_ibm_sa_linked:
                    logger.info("Wait and apply service accounts")
                    time.sleep(60)
                    link_all_sa_and_secret_and_delete_pods(
                        constants.OCS_SECRET, self.namespace
                    )
                    is_ibm_sa_linked = True
            csv.wait_for_phase("Succeeded", timeout=720)
            # Modify the CSV with custom values if required
            if all(
                key in config.DEPLOYMENT for key in ("csv_change_from", "csv_change_to")
            ):
                # In case someone uses old approach passed via string for one image only
                # directly via config.
                if isinstance(config.DEPLOYMENT["csv_change_from"], str):
                    zipped_csv_changes = [
                        (
                            config.DEPLOYMENT["csv_change_from"],
                            config.DEPLOYMENT["csv_change_to"],
                        ),
                    ]
                else:
                    zipped_csv_changes = zip(
                        config.DEPLOYMENT["csv_change_from"],
                        config.DEPLOYMENT["csv_change_to"],
                    )
                for csv_change_from, csv_change_to in zipped_csv_changes:
                    csvs = CSV(namespace=self.namespace)
                    csv_list = csvs.get()["items"]
                    for _csv in csv_list:
                        modify_csv(
                            csv=_csv["metadata"]["name"],
                            replace_from=csv_change_from,
                            replace_to=csv_change_to,
                        )

        # Create custom storage class early for Azure Performance Plus feature
        # This needs to be done before StorageSystem/StorageCluster creation
        if self.custom_storage_class_path is not None:
            log_step("Creating custom storage class for deployment")
            self.storage_class = storage_class.create_custom_storageclass(
                self.custom_storage_class_path
            )

        if is_storage_system_needed():
            logger.info("Creating StorageSystem")
            # change namespace of storage system if needed
            storage_system_data = templating.load_yaml(
                constants.STORAGE_SYSTEM_ODF_YAML
            )
            storage_system_data["metadata"]["namespace"] = self.namespace
            storage_system_data["spec"]["namespace"] = self.namespace

            # create storage system
            templating.dump_data_to_temp_yaml(
                storage_system_data, constants.STORAGE_SYSTEM_ODF_YAML
            )
            log_step("Apply StorageSystem CR")
            exec_cmd(f"oc apply -f {constants.STORAGE_SYSTEM_ODF_YAML}")

        if managed_ibmcloud:
            log_step("Patching config map to change KUBLET DIR PATH")
            config_map = ocp.OCP(
                kind="configmap",
                namespace=self.namespace,
                resource_name=constants.ROOK_OPERATOR_CONFIGMAP,
            )
            config_map.get(retry=10, wait=5)
            config_map_patch = (
                '\'{"data": {"ROOK_CSI_KUBELET_DIR_PATH": "/var/data/kubelet"}}\''
            )
            exec_cmd(
                f"oc patch configmap -n {self.namespace} "
                f"{constants.ROOK_OPERATOR_CONFIGMAP} -p {config_map_patch}"
            )

        storage_cluster_setup = StorageClusterSetup()
        storage_cluster_setup.setup_storage_cluster()

        if config.DEPLOYMENT["infra_nodes"]:
            log_step("Labeling infra nodes")
            _ocp = ocp.OCP(kind="node")
            _ocp.exec_oc_cmd(
                command=f"annotate namespace {config.ENV_DATA['cluster_namespace']} "
                f"{constants.NODE_SELECTOR_ANNOTATION}"
            )

    def cleanup_pgsql_db(self):
        """
        Perform cleanup for noobaa external pgsql DB in case external pgsq is enabled.
        """
        if config.ENV_DATA.get("noobaa_external_pgsql"):
            pgsql_data = config.AUTH["pgsql"]
            user = pgsql_data["username"]
            password = pgsql_data["password"]
            host = pgsql_data["host"]
            port = pgsql_data["port"]
            pgsql_manager = pgsql.PgsqlManager(
                username=user,
                password=password,
                host=host,
                port=port,
            )
            cluster_name = config.ENV_DATA["cluster_name"]
            db_name = f"nbcore_{cluster_name.replace('-', '_')}"
            pgsql_manager.delete_database(db_name=db_name)

    def deploy_odf_addon(self):
        """
        This method deploy ODF addon.

        """
        logger.info("Deploying odf with ocs addon.")
        clustername = config.ENV_DATA.get("cluster_name")
        ocs_version = version.get_semantic_ocs_version_from_config()
        disable_noobaa = config.COMPONENTS.get("disable_noobaa", False)
        noobaa_cmd_arg = f"--param ignoreNoobaa={str(disable_noobaa).lower()}"
        device_size = int(
            config.ENV_DATA.get("device_size", defaults.DEVICE_SIZE_IBM_CLOUD_MANAGED)
        )
        if device_size < defaults.DEVICE_SIZE_IBM_CLOUD_MANAGED:
            logger.warning(
                f"OSD size provided is less than the minimum required 512Gi."
                f" Setting OSD device size to {defaults.DEVICE_SIZE_IBM_CLOUD_MANAGED}"
            )
            device_size = defaults.DEVICE_SIZE_IBM_CLOUD_MANAGED
        osd_size_arg = f"--param osdSize={device_size}Gi"
        cmd = (
            f"ibmcloud ks cluster addon enable openshift-data-foundation --cluster {clustername} -f --version "
            f"{ocs_version}.0 {noobaa_cmd_arg} {osd_size_arg}"
        )
        run_ibmcloud_cmd(cmd)
        time.sleep(120)
        logger.info("Ocs addon started enabling.")

    def deployment_with_ui(self):
        """
        Deployment OCS Operator via OpenShift Console

        """
        from ocs_ci.ocs.ui.base_ui import login_ui, close_browser
        from ocs_ci.ocs.ui.deployment_ui import DeploymentUI

        live_deployment = config.DEPLOYMENT.get("live_deployment")
        fdf_standalone = config.DEPLOYMENT.get("fdf_standalone_deployment", False)
        if fdf_standalone:
            # ibm-operators CatalogSource was already created and verified READY
            # by create_fdf_standalone_catalog_source() before this method was
            # called — nothing to do here.
            logger.info(
                "FDF standalone: ibm-operators CatalogSource already created, "
                "skipping create_catalog_source()"
            )
        elif not live_deployment:
            create_catalog_source()

        # Complete all CLI prep work (LSO catalog, disk attachment) before
        # opening the browser to avoid stale element errors caused by the
        # console re-rendering while the browser sits idle.
        if config.DEPLOYMENT.get("local_storage"):
            from ocs_ci.deployment.helpers.lso_helpers import (
                add_disk_for_vsphere_platform,
            )
            from ocs_ci.utility.operators import LocalStorageOperator

            LocalStorageOperator(create_catalog=True)
            if config.ENV_DATA.get("platform") == constants.VSPHERE_PLATFORM:
                add_disk_for_vsphere_platform()

        login_ui()
        deployment_obj = DeploymentUI()
        deployment_obj.install_ocs_ui()
        close_browser()

    def set_noobaa_core_for_rgw_ssl(self):
        """
        Set env variables for noobaa-core StatefulSet to inject SSL environment variables
        required for RGW SSL connections in external mode to W/A issue:
        https://issues.redhat.com/browse/DFBUGS-3777#

        This adds NODE_OPTIONS and SSL_CERT_FILE environment variables
        to the noobaa-core container to enable SSL certificate validation.
        """
        logger.info(
            "Setting env variables for noobaa-core StatefulSet for RGW SSL support"
        )

        # Wait for noobaa-core StatefulSet to exist
        sts_obj = ocp.OCP(
            kind="StatefulSet",
            namespace=self.namespace,
            resource_name="noobaa-core",
        )

        # Wait for StatefulSet for noobaa-core exists before patching
        ocs_version = version.get_semantic_ocs_version_from_config()
        expected_replicas = 2 if ocs_version >= version.VERSION_4_23 else 1
        jsonpath: str = f"'{{.status.readyReplicas}}'={expected_replicas}"
        if not sts_obj.wait(
            timeout=600,
            condition=None,
            jsonpath=jsonpath,
        ):
            raise ResourceNotFoundError("noobaa-core StatefulSet not found")

        set_env_cmd = (
            f"oc set env statefulset noobaa-core -n {self.namespace} "
            f"NODE_OPTIONS='--use-openssl-ca' SSL_CERT_FILE='/etc/ocp-injected-ca-bundle/ca-bundle.crt'"
        )

        try:
            run_cmd(set_env_cmd)
            logger.info(
                "Successfully set env variables for noobaa-core StatefulSet with SSL environment variables"
            )
        except CommandFailed as e:
            logger.error(
                f"Failed to set env variables for noobaa-core StatefulSet: {e}"
            )
            raise

    def deploy_with_external_mode(self, image=None):
        """
        This function handles the deployment of OCS on
        external/indpendent RHCS cluster

        Args:
            image (str): Image of ocs registry.

        """
        if config.EXTERNAL_MODE.get("rgw_secure"):
            get_and_apply_rgw_cert_ca()

        if not config.DEPLOYMENT.get("multi_storagecluster"):
            live_deployment = config.DEPLOYMENT.get("live_deployment")
            fdf_standalone = config.DEPLOYMENT.get("fdf_standalone_deployment", False)
            logger.info("Deploying OCS with external mode RHCS")
            ui_deployment = config.DEPLOYMENT.get("ui_deployment")
            if not ui_deployment:
                logger.info("Creating namespace and operator group.")
                run_cmd(f"oc apply -f {constants.OLM_YAML}")
            if fdf_standalone:
                logger.test_step(
                    "Create FDF standalone CatalogSource (ibm-operators) and wait READY"
                )
                create_fdf_standalone_catalog_source()
            elif not live_deployment:
                create_catalog_source(image)
            self.subscribe_ocs()
            operator_selector = get_selector_for_ocs_operator()
            subscription_plan_approval = config.DEPLOYMENT.get(
                "subscription_plan_approval"
            )
            ocs_operator_names = get_required_csvs()
            channel = config.DEPLOYMENT.get("ocs_csv_channel")
            for ocs_operator_name in ocs_operator_names:
                package_manifest = PackageManifest(
                    resource_name=ocs_operator_name,
                    selector=operator_selector,
                    subscription_plan_approval=subscription_plan_approval,
                )
                package_manifest.wait_for_resource(timeout=300)
                csv_name = package_manifest.get_current_csv(channel=channel)
                csv = CSV(resource_name=csv_name, namespace=self.namespace)
                csv.wait_for_phase("Succeeded", timeout=720)
        # Set rook log level
        helpers.set_rook_log_level()

        # get external cluster details
        host, user, password, ssh_key = get_external_cluster_client()
        external_cluster = ExternalCluster(host, user, password, ssh_key)
        external_cluster.get_external_cluster_details()

        # get admin keyring
        external_cluster.get_admin_keyring()

        cluster_data = templating.load_yaml(constants.EXTERNAL_STORAGE_CLUSTER_YAML)

        if config.DEPLOYMENT.get("multi_storagecluster"):
            cluster_data["metadata"]["namespace"] = config.ENV_DATA[
                "external_storage_cluster_namespace"
            ]
            cluster_data["metadata"]["name"] = config.ENV_DATA[
                "external_storage_cluster_name"
            ]
            exec_cmd(
                f"oc create -f {constants.MULTI_STORAGECLUSTER_EXTERNAL_NAMESPACE}"
            )
            label_pod_security_admission(
                namespace=constants.OPENSHIFT_STORAGE_EXTENDED_NAMESPACE
            )
            if is_storage_system_needed():
                exec_cmd(f"oc create -f {constants.STORAGE_SYSTEM_ODF_EXTERNAL}")
        else:
            cluster_data["metadata"]["name"] = config.ENV_DATA["storage_cluster_name"]

        # Create secret for external cluster
        create_external_secret(apply=True)
        # Use Custom Storageclass Names
        if config.ENV_DATA.get("custom_default_storageclass_names"):
            storageclassnames = config.ENV_DATA.get("storageclassnames")

            keys_to_update = [
                constants.OCS_COMPONENTS_MAP["cephfs"],
                constants.OCS_COMPONENTS_MAP["rgw"],
                constants.OCS_COMPONENTS_MAP["blockpools"],
            ]

            cluster_data.setdefault("spec", {}).setdefault("managedResources", {})

            for key in keys_to_update:
                if storageclassnames.get(key):
                    cluster_data["spec"]["managedResources"][key] = {
                        "storageClassName": storageclassnames[key]
                    }

            # Setting up nonResilientPools custome storageclass names
            non_resilient_pool_key = constants.OCS_COMPONENTS_MAP[
                "cephnonresilentpools"
            ]
            non_resilient_pool_data = cluster_data["spec"]["managedResources"].get(
                non_resilient_pool_key, {}
            )

            if non_resilient_pool_data.get("enable"):
                non_resilient_pool_data = {
                    "enable": True,
                    "storageClassName": storageclassnames[non_resilient_pool_key],
                }
            cluster_data["spec"]["managedResources"][
                non_resilient_pool_key
            ] = non_resilient_pool_data

            # Setting up custom storageclass names for 'nfs' service
            if cluster_data["spec"].get("nfs", {}).get("enable"):
                cluster_data["spec"]["nfs"]["storageClassName"] = storageclassnames[
                    "nfs"
                ]

            # Setting up custom storageclass names for 'encryption' service
            if cluster_data["spec"].get("encryption", {}).get("enable"):
                cluster_data["spec"]["encryption"]["storageClassName"] = (
                    storageclassnames["encryption"]
                )

        # Disable NFS when cluster resources are insufficient
        from ocs_ci.utility.nfs_utils import check_cluster_resources_for_nfs

        if not check_cluster_resources_for_nfs():
            logger.info(
                "Disabling NFS for external mode because cluster resources are insufficient "
                "(based on actual node CPU/memory measurement)"
            )
            cluster_data["spec"]["nfs"] = {"enable": False}

        # Enable in-transit encryption.
        if config.ENV_DATA.get("in_transit_encryption"):
            cluster_data["spec"]["network"] = {
                "connections": {"encryption": {"enabled": True}},
            }
        cluster_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="external_cluster_storage", delete=False
        )
        templating.dump_data_to_temp_yaml(cluster_data, cluster_data_yaml.name)
        run_cmd(f"oc apply -f {cluster_data_yaml.name}", timeout=2400)

        # Disable certificate check only for Ceph 19.0+ (Squid)
        # The mgr/cephadm/certificate_check_period config option doesn't exist in earlier versions
        ceph_version = _external_ceph_semantic_version_or_none()
        if ceph_version and ceph_version >= version.get_semantic_version(
            "19.0", only_major_minor=True
        ):
            external_cluster.disable_certificate_check()
        else:
            logger.info(
                f"Skipping disable_certificate_check for Ceph version {ceph_version} "
                "(only supported on Ceph 19.0+)"
            )

        self.external_post_deploy_validation()

        # enable secure connection mode for in-transit encryption
        if config.ENV_DATA.get("in_transit_encryption"):
            external_cluster.enable_secure_connection_mode()
        if config.DEPLOYMENT.get("multi_storagecluster"):
            logger.info("not setting toolbox in multi-storagecluster")
        else:
            setup_ceph_toolbox()
        logger.info("Checking ceph health for external cluster")
        if not config.DEPLOYMENT.get("multi_storagecluster"):
            try:
                res = wait_for_ceph_cmd_execute_successfully(timeout=120, sleep=10)
                if not res:
                    logger.info("Trying to restart the rook-ceph-operator pod...")
                    operator_pods = get_operator_pods()
                    delete_pods(operator_pods)
                ceph_health_check(
                    tries=30,
                    delay=10,
                )
            except CephHealthException:
                raise CephHealthException("External ceph cluster not healthy")
        else:
            try:
                ceph_health_check_multi_storagecluster_external()
            except CephHealthException:
                raise CephHealthException(
                    "External multi-storagecluster external ceph cluster not healthy"
                )
            verify_storage_cluster_extended()

    def external_post_deploy_validation(self):
        """
        This function validates successful deployment of OCS
        in external mode, some of the steps overlaps with
        converged mode

        """
        cephcluster = CephClusterExternal()
        cephcluster.cluster_health_check(timeout=300)

    def odf_deployments_check(self):
        """
        Check on existance of deployments inspired by upstream check:
        https://github.com/red-hat-storage/odf-operator/blob/main/hack/install-odf.sh#L34-L44
        """
        deployments = constants.OCS_DEPLOYMENTS_4_17
        ocs_version = version.get_semantic_ocs_version_from_config()
        if ocs_version == version.VERSION_4_16:
            deployments = constants.OCS_DEPLOYMENTS_4_16
        if ocs_version < version.VERSION_4_16:
            deployments = constants.OCS_DEPLOYMENTS
        deployments_string = " ".join(deployments)
        exec_cmd(
            f"oc wait --timeout=5m --for condition=Available -n {self.namespace} "
            f"deployment {deployments_string}"
        )

    @retry(exception_to_check=AssertionError, tries=12, delay=30, backoff=1)
    def objectstore_user_check(self):
        if self.platform in [
            constants.BAREMETAL_PLATFORM,
            constants.VSPHERE_PLATFORM,
        ]:
            logger.info("Checking cephobjectstore user exist for bug: DFBUGS-2929")
            cephobjectstoreuser = ocp.OCP(
                kind="cephobjectstoreuser",
                namespace=self.namespace,
            )
            cephobjectstoreusers = cephobjectstoreuser.get()["items"]
            for objectstoreuser in cephobjectstoreusers:
                name = objectstoreuser["metadata"]["name"]
                phase = objectstoreuser.get("status", {}).get("phase")
                logger.info(f"ObjectStoreUser user: {name} is in phase: {phase}")
                assert (
                    phase != "ReconcileFailed"
                ), f"ObjectStoreUser {name} is in phase: {phase}"

    def apply_post_deployment_tls_profile(self):
        """
        Apply the ENV_DATA TLSProfile after this deployment path has finished.

        ROSA HCP keeps running checks after ``Deployment.deploy_ocs`` returns.
        ``ROSA.deploy_ocs`` applies the profile after those checks.
        """
        if config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM:
            if (
                config.ENV_DATA.get("enable_tls_profile")
                and config.ENV_DATA.get("fips") != "true"
            ):
                logger.info(
                    "Deferring TLSProfile apply until ROSA HCP deployment checks finish"
                )
            return
        from ocs_ci.helpers.tlsprofile_helper import apply_tls_profile_after_deployment

        apply_tls_profile_after_deployment()

    def deploy_ocs(self):
        """
        Handle OCS deployment, since OCS deployment steps are common to any
        platform, implementing OCS deployment here in base class.
        """
        set_registry_to_managed_state()
        image = None
        ceph_cluster = None
        ceph_cluster = ocp.OCP(kind="CephCluster", namespace=self.namespace)
        try:
            ceph_cluster.get().get("items")[0]
            logger.warning("OCS cluster already exists")
            return
        except (IndexError, CommandFailed):
            logger.info("Running OCS basic installation")

        # disconnected installation?
        load_cluster_info()
        if config.DEPLOYMENT.get("disconnected") and not config.DEPLOYMENT.get(
            "disconnected_env_skip_image_mirroring"
        ):
            image = prepare_disconnected_ocs_deployment()

        if (
            config.ENV_DATA.get("odf_provider_mode_deployment", False)
            and not config.ENV_DATA["skip_ocs_deployment"]
        ):
            enable_wildcard_routes()

            # Mark master nodes schedulable if mark_masters_schedulable: True
            if config.ENV_DATA.get("mark_masters_schedulable", True):
                mark_masters_schedulable()
                # Allow ODF to be deployed on all nodes
                logger.info("labeling all nodes as storage nodes")
                nodes = get_all_nodes()
                node_objs = get_node_objs(nodes)
                label_nodes(nodes=node_objs, label=constants.OPERATOR_NODE_LABEL)
            else:
                logger.info("labeling worker nodes as storage nodes")
                worker_node_objs = get_nodes(node_type=constants.WORKER_MACHINE)
                label_nodes(nodes=worker_node_objs, label=constants.OPERATOR_NODE_LABEL)

        if config.DEPLOYMENT["external_mode"]:
            self.deploy_with_external_mode(image)
        else:
            self.deploy_ocs_via_operator(image)
            if config.ENV_DATA["mcg_only_deployment"]:
                mcg_only_post_deployment_checks()
                self.apply_post_deployment_tls_profile()
                return

            # get ODF version and set MGR count based on ODF version
            ocs_version = version.get_semantic_ocs_version_from_config()
            mgr_count = constants.MGR_COUNT_415
            if ocs_version < version.VERSION_4_15:
                mgr_count = constants.MGR_COUNT

            pod = ocp.OCP(kind=constants.POD, namespace=self.namespace)
            cfs = ocp.OCP(kind=constants.CEPHFILESYSTEM, namespace=self.namespace)
            # Check for Ceph pods
            managed_ibmcloud = (
                config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
                and config.ENV_DATA["deployment_type"] == "managed"
            )
            if managed_ibmcloud:
                mon_pod_timeout = 1800
            else:
                mon_pod_timeout = 900
            expected_mon_count = get_expected_mon_count()
            assert pod.wait_for_resource(
                condition="Running",
                selector="app=rook-ceph-mon",
                resource_count=expected_mon_count,
                timeout=mon_pod_timeout,
            )
            assert pod.wait_for_resource(
                condition="Running",
                selector="app=rook-ceph-mgr",
                resource_count=mgr_count,
                timeout=600,
            )
            osd_count = get_osd_count()
            logger.info(
                "Waiting for %d OSD pods (from StorageCluster deviceSets)",
                osd_count,
            )
            assert pod.wait_for_resource(
                condition="Running",
                selector="app=rook-ceph-osd",
                resource_count=osd_count,
                timeout=600,
            )

            # validate ceph mon/osd volumes are backed by pvc
            validate_cluster_on_pvc()

            # check for odf-console
            if ocs_version >= version.VERSION_4_9:
                assert pod.wait_for_resource(
                    condition="Running",
                    selector="app=odf-console",
                    timeout=600,
                )

            # Creating toolbox pod
            setup_ceph_toolbox()

            assert pod.wait_for_resource(
                condition=constants.STATUS_RUNNING,
                selector="app=rook-ceph-tools",
                resource_count=1,
                timeout=600,
            )

            from ocs_ci.deployment.helpers.ceph_cluster import (
                post_deployment_verify_wipe_devices,
            )
            from ocs_ci.ocs.resources.storage_cluster import (
                osd_encryption_verification,
            )

            post_deployment_verify_wipe_devices()
            if config.ENV_DATA.get("encryption_at_rest"):
                logger.info("Verify OSD encryption at rest")
                osd_encryption_verification()

            if not config.COMPONENTS["disable_cephfs"]:
                # Check for CephFilesystem creation in ocp
                cfs_data = cfs.get()
                cfs_name = cfs_data["items"][0]["metadata"]["name"]

                if helpers.validate_cephfilesystem(cfs_name):
                    logger.info("MDS deployment is successful!")
                    defaults.CEPHFILESYSTEM_NAME = cfs_name
                else:
                    logger.error("MDS deployment Failed! Please check logs!")
            if config.DEPLOYMENT.get("multi_storagecluster"):
                self.deploy_with_external_mode()
                # Checking external cephcluster health
                retry(
                    (CephHealthException, CommandFailed),
                    tries=5,
                    delay=20,
                )(
                    check_cephcluster_status(
                        desired_phase="Connected",
                        desired_health="HEALTH_OK",
                        name=constants.EXTERNAL_CEPHCLUSTER_NAME,
                        namespace=constants.OPENSHIFT_STORAGE_EXTENDED_NAMESPACE,
                    )
                )
        self.odf_deployments_check()

        # Change monitoring backend to OCS
        if config.ENV_DATA.get("monitoring_enabled") and config.ENV_DATA.get(
            "persistent-monitoring"
        ):
            setup_persistent_monitoring()
        elif config.ENV_DATA.get("monitoring_enabled") and config.ENV_DATA.get(
            "telemeter_server_url"
        ):
            # Create configmap cluster-monitoring-config to reconfigure
            # telemeter server url when 'persistent-monitoring' is False
            create_configmap_cluster_monitoring_pod(
                telemeter_server_url=config.ENV_DATA["telemeter_server_url"]
            )

        if not config.COMPONENTS["disable_cephfs"]:
            # Change registry backend to OCS CEPHFS RWX PVC
            registry.change_registry_backend_to_ocs()

        # Enable console plugin
        enable_console_plugin()

        # validate PDB creation of MON, MDS, OSD pods
        if not config.DEPLOYMENT["external_mode"]:
            validate_pdb_creation()

        # Increase bluestore_slow_ops_warn_threshold and bluestore_slow_ops_warn_lifetime
        # till https://issues.redhat.com/browse/DFBUGS-1913 is resolved

        if (
            self.platform == constants.VSPHERE_PLATFORM
            and version.get_semantic_ocs_version_from_config() >= version.VERSION_4_18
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

        # Mute MON_NETSPLIT for arbiter deployments to avoid:
        # https://issues.redhat.com/browse/DFBUGS-4521
        if config.DEPLOYMENT.get("arbiter_deployment"):
            mute_mon_netsplit(namespace=self.namespace)
        # Verify health of ceph cluster
        logger.info("Done creating rook resources, waiting for HEALTH_OK")
        try:
            ceph_health_check(namespace=self.namespace, tries=30, delay=10)
        except CephHealthException as ex:
            err = str(ex)
            logger.warning(f"Ceph health check failed with {err}")
            if "clock skew detected" in err:
                logger.info("Changing NTP on cluster nodes")
                if self.platform == constants.VSPHERE_PLATFORM:
                    update_ntp_compute_nodes()
                assert ceph_health_check(namespace=self.namespace, tries=60, delay=10)

        # In case of RDR, check for bluestore-rdr on osds: 4.14 onwards until 4.17
        if (
            (
                version.VERSION_4_14
                <= version.get_semantic_ocs_version_from_config()
                <= version.VERSION_4_17
            )
            and config.multicluster
            and (config.MULTICLUSTER.get("multicluster_mode") == "regional-dr")
            and config.ENV_DATA.get("rdr_osd_deployment_mode")
            == constants.RDR_OSD_MODE_GREENFIELD
        ):
            if not ceph_cluster:
                ceph_cluster = ocp.OCP(kind="CephCluster", namespace=self.namespace)
            store_type = ceph_cluster.get().get("items")[0]["status"]["storage"]["osd"][
                "storeType"
            ]
            if "bluestore-rdr" in store_type.keys():
                logger.info("OSDs with bluestore-rdr found ")
            else:
                raise UnexpectedDeploymentConfiguration(
                    f"OSDs were not brought up with Regional DR bluestore! instead we have {store_type} "
                )

            if store_type["bluestore-rdr"] == get_osd_count():
                logger.info(
                    f"OSDs found matching with bluestore-rdr count {store_type['bluestore-rdr']}"
                )
            else:
                raise UnexpectedDeploymentConfiguration(
                    f"OSDs count mismatch! bluestore-rdr count = {store_type['bluestore-rdr']} "
                    f"actual osd count = {get_osd_count()}"
                )

        # patch gp2/thin storage class as 'non-default'
        self.patch_default_sc_to_non_default()
        self.objectstore_user_check()
        self.apply_post_deployment_tls_profile()

    def deploy_lvmo(self):
        """
        deploy lvmo for platform specific (for now only vsphere)
        """
        if not config.DEPLOYMENT["install_lvmo"]:
            logger.warning("LVMO deployment will be skipped")
            return

        logger.info(f"Installing lvmo version {config.ENV_DATA['ocs_version']}")
        lvmo_version = config.ENV_DATA["ocs_version"]
        lvmo_version_without_period = lvmo_version.replace(".", "")
        label_version = constants.LVMO_POD_LABEL
        create_catalog_source()
        # this is a workaround for 2103818
        lvm_full_version = get_lvm_full_version()
        major, minor = lvm_full_version.split("-")
        if int(minor) > 105 and major == "4.11.0":
            lvmo_version_without_period = "411"
        elif int(minor) < 105 and major == "4.11.0":
            lvmo_version_without_period = "411-old"

        file_version = lvmo_version_without_period
        if "old" in file_version:
            file_version = file_version.split("-")[0]

        if "lvms" in config.DEPLOYMENT["ocs_registry_image"]:
            cluster_config_file = os.path.join(
                constants.TEMPLATE_DEPLOYMENT_DIR_LVMO,
                "lvms-cluster.yaml",
            )
        else:
            cluster_config_file = os.path.join(
                constants.TEMPLATE_DEPLOYMENT_DIR_LVMO,
                f"lvm-cluster-{file_version}.yaml",
            )

        if version.get_semantic_ocs_version_from_config() >= version.VERSION_4_11:
            lvmo_version_without_period = "default"

        # this is a workaround for 2101343
        if 110 > int(minor) > 98 and major == "4.11.0":
            rolebinding_config_file = os.path.join(
                constants.TEMPLATE_DEPLOYMENT_DIR_LVMO, "role_rolebinding.yaml"
            )
            run_cmd(f"oc create -f {rolebinding_config_file} -n default")
        # end of workaround
        lvm_bundle_filename = (
            "lvms-bundle.yaml"
            if "lvms" in config.DEPLOYMENT["ocs_registry_image"]
            else "lvm-bundle.yaml"
        )

        bundle_config_file = os.path.join(
            constants.TEMPLATE_DEPLOYMENT_DIR_LVMO, lvm_bundle_filename
        )
        run_cmd(f"oc create -f {bundle_config_file} -n {self.namespace}")
        pod = ocp.OCP(kind=constants.POD, namespace=self.namespace)
        assert pod.wait_for_resource(
            condition="Running",
            selector=label_version[lvmo_version_without_period][
                "controller_manager_label"
            ],
            resource_count=1,
            timeout=300,
        )
        time.sleep(30)
        run_cmd(f"oc create -f {cluster_config_file} -n {self.namespace}")
        assert pod.wait_for_resource(
            condition="Running",
            selector=label_version[lvmo_version_without_period][
                "topolvm-controller_label"
            ],
            resource_count=1,
            timeout=300,
        )
        assert pod.wait_for_resource(
            condition="Running",
            selector=label_version[lvmo_version_without_period]["topolvm-node_label"],
            resource_count=1,
            timeout=300,
        )
        assert pod.wait_for_resource(
            condition="Running",
            selector=label_version[lvmo_version_without_period]["vg-manager_label"],
            resource_count=1,
            timeout=300,
        )
        catalgesource = run_cmd(
            "oc -n openshift-marketplace get  "
            "catalogsources.operators.coreos.com redhat-operators -o json"
        )
        json_cts = json.loads(catalgesource)
        logger.info(
            f"LVMO installed successfully from image {json_cts['spec']['image']}"
        )

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Base destroy cluster method, for more platform specific stuff please
        overload this method in child class.

        Args:
            log_level (str): log level for installer (default: DEBUG)
        """
        if config.DEPLOYMENT.get("skip_ocp_installer_destroy"):
            logger.info(
                "OCP Destroy is skipped because skip_ocp_installer_destroy was enabled!"
            )
            return
        if self.platform == constants.IBM_POWER_PLATFORM:
            if not config.ENV_DATA["skip_ocs_deployment"]:
                self.destroy_ocs()

            if not config.ENV_DATA["skip_ocp_deployment"]:
                logger.info("Destroy of OCP not implemented yet.")
        else:
            self.ocp_deployment = self.OCPDeployment()
            try:
                uninstall_ocs()
                # TODO - add ocs uninstall validation function call
                logger.info("OCS uninstalled successfully")
            except Exception as ex:
                logger.error(f"Failed to uninstall OCS. Exception is: {ex}")
                logger.info("resuming teardown")
            try:
                self.ocp_deployment.destroy(log_level)
            finally:
                self.cleanup_pgsql_db()

    def add_node(self):
        """
        Implement platform-specific add_node in child class
        """
        raise NotImplementedError("add node functionality not implemented")

    def patch_default_sc_to_non_default(self):
        """
        Patch storage class which comes as default with installation to non-default
        """
        if not self.storage_class:
            logger.info(
                f"Default StorageClass is not set for this class: {self.__class__.__name__}"
            )
            return

        sc_to_patch = self.storage_class
        if (
            config.ENV_DATA.get("use_custom_sc_in_deployment")
            and self.platform.lower() == constants.VSPHERE_PLATFORM
        ):
            sc_to_patch = "thin-csi"
        logger.info(f"Patch {sc_to_patch} storageclass as non-default")
        patch = ' \'{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}\' '
        run_cmd(
            f"oc patch storageclass {sc_to_patch} "
            f"-p {patch} "
            f"--request-timeout=120s"
        )

    def acm_operator_installed(self):
        """
        Check if ACM HUB is already installed
        Returns:
             bool: True if ACM HUB operator is installed, False otherwise
        """
        ocp_obj = OCP(
            kind=constants.ROOK_OPERATOR, namespace=constants.ACM_HUB_NAMESPACE
        )
        return ocp_obj.check_resource_existence(
            timeout=6,
            should_exist=True,
            resource_name=constants.ACM_HUB_OPERATOR_NAME_WITH_NS,
        )

    def deploy_acm_hub(self):
        """
        Deploy ACM hub cluster
        """

        if self.acm_operator_installed():
            logger.info("ACM Operator is already installed")
            self.deploy_multicluster_hub()
            if config.ENV_DATA.get("configure_acm_to_import_mce"):
                self.configure_acm_to_import_mce_clusters()
            return

        if config.ENV_DATA.get("acm_hub_unreleased"):
            if version.compare_versions(
                f"{config.ENV_DATA.get('acm_version')} >= 2.14"
            ):
                self.deploy_acm_hub_unreleased_konflux()
                self.deploy_multicluster_hub()
            else:
                self.deploy_acm_hub_unreleased()
        else:
            self.deploy_acm_hub_released()
            self.deploy_multicluster_hub()

        if config.ENV_DATA.get("configure_acm_to_import_mce"):
            self.configure_acm_to_import_mce_clusters()
        from ocs_ci.ocs.acm.acm import verify_running_acm

        verify_running_acm()

    def configure_acm_to_import_mce_clusters(self):
        """
        Configure ACM to import MCE operator cluster and hosted clusters
        """

        # Before starting the configuration, verify the presence of the pods cluster-proxy-proxy-agent,
        # klusterlet-addon-workmgr and managed-serviceaccount-addon-agent in the default addons namespace
        acm_version = get_acm_version()
        if version.compare_versions(f"{acm_version} <= 2.14"):
            logger.info(
                "Setting Up Configure ACM to import MCE operator cluster via Manual Way"
            )
            for pod_label in [
                "open-cluster-management.io/addon=cluster-proxy",
                "component=work-manager",
                "addon-agent=managed-serviceaccount",
            ]:
                if not wait_for_pods_by_label_count(
                    label=pod_label,
                    expected_count=1,
                    namespace=constants.ACM_ADDONS_NAMESPACE,
                    timeout=300,
                    sleep=10,
                ):
                    raise ResourceNotFoundError(
                        f"Pod with label {pod_label} not found in the namespace {constants.ACM_ADDONS_NAMESPACE}"
                    )

            # Verify the status of existing pods in the default addons namespace
            all_pods = get_all_pods(namespace=constants.ACM_ADDONS_NAMESPACE)
            if not wait_for_pods_to_be_in_statuses(
                expected_statuses=[
                    constants.STATUS_RUNNING,
                    constants.STATUS_COMPLETED,
                ],
                pod_names=[pod_obj.name for pod_obj in all_pods],
                namespace=constants.ACM_ADDONS_NAMESPACE,
                timeout=300,
                sleep=10,
            ):
                raise ResourceWrongStatusException(
                    f"Some pods in the namespace {constants.ACM_ADDONS_NAMESPACE} are not in expected status."
                )

            # Create AddOnDeploymentConfig to install add-ons in a different multicluster
            # engine operator namespace so that
            # the multicluster engine operator can self-manage with the local-cluster add-ons while
            # ACM manages multicluster engine operator at the same time
            logger.info(
                "Configuring Red Hat Advanced Cluster Management to import multicluster engine operator clusters"
            )
            addon_deployment_config = helpers.create_resource(
                **templating.load_yaml(constants.ACM_ADDON_DEPLOYMENT_CONFIG_YAML)
            )

            # Update the existing ClusterManagementAddOn resources for the add-ons so that the add-ons are installed
            # in the namespace that is specified in the AddOnDeploymentConfig
            patch_cmd = (
                f'{{"spec": {{"installStrategy": {{"placements": [{{"name": "global","namespace": '
                f'"open-cluster-management-global-set","rolloutStrategy": {{"type": "All"}},"configs": [{{"group": '
                f'"addon.open-cluster-management.io","name": "{addon_deployment_config.name}","namespace": '
                f'"{addon_deployment_config.namespace}","resource":"addondeploymentconfigs"}}]}}]}}}}}}'
            )

            addon_obj = OCP(kind=constants.CLUSTERMANAGEMENTADDON)
            for management_addon in [
                "work-manager",
                "managed-serviceaccount",
                "cluster-proxy",
            ]:
                addon_obj.patch(
                    resource_name=management_addon,
                    params=patch_cmd,
                    format_type="merge",
                )

            # Verify the presence and Running status of the pods cluster-proxy-proxy-agent,
            # klusterlet-addon-workmgr and managed-serviceaccount-addon-agent
            for pod_label in [
                "open-cluster-management.io/addon=cluster-proxy",
                "component=work-manager",
                "addon-agent=managed-serviceaccount",
            ]:
                wait_for_pods_by_label_count(
                    label=pod_label,
                    expected_count=1,
                    namespace=addon_deployment_config.data["spec"][
                        "agentInstallNamespace"
                    ],
                    timeout=900,
                    sleep=20,
                )
            wait_for_pods_to_be_running(
                namespace=addon_deployment_config.data["spec"]["agentInstallNamespace"],
                timeout=900,
                sleep=20,
            )

            # Create a KlusterletConfig resource that is used by ManagedCluster resources to import multicluster engine
            # operator clusters so that the klusterlet is installed with a different name to avoid the conflict
            helpers.create_resource(
                **templating.load_yaml(constants.KLUSTERLET_CONFIG_MCE_IMPORT_YAML)
            )

            logger.info(
                "Configured Red Hat ACM to import multicluster engine operator clusters"
            )

        else:
            logger.info(
                "Setting Up Configure ACM to import MCE operator cluster via Automated Way"
            )

            # Get existing customizedVariables to avoid duplicates
            addon_deployment_config = ocp.OCP(
                kind=constants.ADDONDEPLOYMENTCONFIG,
                namespace=constants.MCE_NAMESPACE,
                resource_name=constants.ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG,
            )
            if not addon_deployment_config.check_resource_existence(
                should_exist=True,
                timeout=900,
                resource_name=constants.ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG,
            ):
                raise ResourceNotFoundError(
                    f"Resource {constants.ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG} "
                    f"of kind {constants.ADDONDEPLOYMENTCONFIG} not found in namespace {constants.MCE_NAMESPACE}"
                )
            existing_spec = addon_deployment_config.get()
            existing_vars = existing_spec.get("spec", {}).get("customizedVariables", [])

            # Track if we need to patch
            needs_patch = False

            # Remove duplicates by keeping only the first occurrence of each variable name
            seen_names = set()
            deduplicated_vars = []
            for var in existing_vars:
                var_name = var.get("name")
                if var_name not in seen_names:
                    seen_names.add(var_name)
                    deduplicated_vars.append(var)
                else:
                    logger.warning(f"Removing duplicate customizedVariable: {var_name}")
                    needs_patch = True

            # Add or update configureMceImport
            configure_mce_import_exists = False
            for var in deduplicated_vars:
                if var.get("name") == "configureMceImport":
                    if var.get("value") != "true":
                        var["value"] = "true"
                        needs_patch = True
                        logger.info("Updating configureMceImport to true")
                    else:
                        logger.info("configureMceImport is already set to true")
                    configure_mce_import_exists = True
                    break

            if not configure_mce_import_exists:
                deduplicated_vars.append(
                    {"name": "configureMceImport", "value": "true"}
                )
                needs_patch = True
                logger.info("Adding configureMceImport with value true")

            # Only patch if changes are needed
            if needs_patch:
                patch_data = json.dumps(
                    {"spec": {"customizedVariables": deduplicated_vars}}
                )
                cmd = (
                    f"oc patch addondeploymentconfig hypershift-addon-deploy-config "
                    f"-n multicluster-engine "
                    f"--type=merge "
                    f"-p '{patch_data}'"
                )
                run_cmd(cmd=cmd)
            else:
                logger.info(
                    "No changes needed for hypershift-addon-deploy-config, skipping patch"
                )
            logger.info("Sleeping for 60 Sec for Background Activity")
            time.sleep(60)
            for pod_label in [
                "open-cluster-management.io/addon=cluster-proxy",
                "component=work-manager",
                "addon-agent=managed-serviceaccount",
                "component=application-manager",
            ]:
                if not wait_for_pods_by_label_count(
                    label=pod_label,
                    expected_count=1,
                    namespace=constants.ACM_ADDONS_NAMESPACE_DISCOVERY,
                    timeout=900,
                    sleep=10,
                ):
                    raise ResourceNotFoundError(
                        f"Pod with label {pod_label} not found in the ns {constants.ACM_ADDONS_NAMESPACE_DISCOVERY}"
                    )

        # Configuration for backup and restore. Add backup label to the default and new addondeploymentconfig,
        # clustermanagementaddon and KlusterletConfig
        logger.info(
            "Add label for backup in addondeploymentconfigs, clustermanagementaddons and klusterletconfig"
        )
        backup_label = "cluster.open-cluster-management.io/backup=true"
        addon_deployment_config = OCP(
            kind=constants.ADDONDEPLOYMENTCONFIG,
            namespace=constants.MCE_NAMESPACE,
        )
        klusterlet_config = OCP(
            kind=constants.KLUSTERLET_CONFIG,
            resource_name=constants.KLUSTERLET_CONFIG_MCE_IMPORT_NAME,
        )
        addon_obj = OCP(kind=constants.CLUSTERMANAGEMENTADDON)

        def _exists(ocp_obj, resource_name):
            # Only NotFound means the resource is absent; any other error
            # (authorization, transient API failure) is propagated.
            try:
                ocp_obj.get(resource_name=resource_name, silent=True)
                return True
            except CommandFailed as ex:
                if "NotFound" in str(ex):
                    return False
                raise

        if _exists(
            addon_deployment_config,
            constants.ADDONDEPLOYMENTCONFIG_ADDON_NS_CONFIG_NAME,
        ):
            addon_deployment_config.add_label(
                label=backup_label,
                resource_name=constants.ADDONDEPLOYMENTCONFIG_ADDON_NS_CONFIG_NAME,
            )
        if _exists(
            addon_deployment_config,
            constants.ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG,
        ):
            addon_deployment_config.add_label(
                resource_name=constants.ADDONDEPLOYMENTCONFIG_HYPERSHIFT_ADDON_DEPLOY_CONFIG,
                label=backup_label,
            )

        for management_addon in [
            "work-manager",
            "managed-serviceaccount",
            "cluster-proxy",
            "application-manager",
        ]:
            if _exists(addon_obj, management_addon):
                addon_obj.add_label(resource_name=management_addon, label=backup_label)
        if _exists(klusterlet_config, constants.KLUSTERLET_CONFIG_MCE_IMPORT_NAME):
            klusterlet_config.add_label(
                label=backup_label,
                resource_name=constants.KLUSTERLET_CONFIG_MCE_IMPORT_NAME,
            )

    def deploy_acm_hub_unreleased(self):
        """
        Handle ACM HUB unreleased image deployment
        """
        logger.info("Cloning open-cluster-management deploy repository")
        acm_hub_deploy_dir = os.path.join(
            constants.EXTERNAL_DIR, "acm_hub_unreleased_deploy"
        )
        clone_repo(constants.ACM_HUB_UNRELEASED_DEPLOY_REPO, acm_hub_deploy_dir)

        logger.info("Retrieving quay token")
        docker_config = load_auth_config().get("quay", {}).get("cli_password", {})
        pw = base64.b64decode(docker_config)
        pw = pw.decode().replace("quay.io", "quay.io:443").encode()
        quay_token = base64.b64encode(pw).decode()

        logger.info("Setting env vars")
        kubeconfig_location = os.path.join(self.cluster_path, "auth", "kubeconfig")
        env_vars = os.environ.copy()
        env_vars.update(
            {
                "QUAY_TOKEN": quay_token,
                "COMPOSITE_BUNDLE": "true",
                "CUSTOM_REGISTRY_REPO": "quay.io:443/acm-d",
                "DOWNSTREAM": "true",
                "DEBUG": "true",
                "KUBECONFIG": kubeconfig_location,
            }
        )
        logger.info("Writing pull-secret")
        _templating = templating.Templating(
            os.path.join(constants.TEMPLATE_DIR, "acm-deployment")
        )
        template_data = {"docker_config": docker_config}
        data = _templating.render_template(
            constants.ACM_HUB_UNRELEASED_PULL_SECRET_TEMPLATE,
            template_data,
        )
        pull_secret_path = os.path.join(
            acm_hub_deploy_dir, "prereqs", "pull-secret.yaml"
        )
        with open(pull_secret_path, "w") as f:
            f.write(data)

        logger.info("Creating ImageContentSourcePolicy")
        run_cmd(f"oc apply -f {constants.ACM_HUB_UNRELEASED_ICSP_YAML}")

        logger.info("Writing tag data to snapshot.ver")
        acm_version = config.ENV_DATA.get("acm_version")

        image_tag = config.ENV_DATA.get(
            "acm_unreleased_image"
        ) or get_latest_acm_tag_unreleased(version=acm_version)

        with open(os.path.join(acm_hub_deploy_dir, "snapshot.ver"), "w") as f:
            f.write(image_tag)

        logger.info("Running open-cluster-management deploy")
        cmd = ["./start.sh", "--silent"]
        logger.info("Running cmd: %s", " ".join(cmd))
        proc = Popen(
            cmd,
            cwd=acm_hub_deploy_dir,
            stdout=PIPE,
            stderr=PIPE,
            encoding="utf-8",
            env=env_vars,
        )
        stdout, stderr = proc.communicate()
        logger.info(stdout)
        if proc.returncode:
            logger.error(stderr)
            raise CommandFailed("open-cluster-management deploy script error")

        validate_acm_hub_install()

    def deploy_acm_hub_released(self):
        """
        Handle ACM HUB released image deployment
        """
        channel = config.ENV_DATA.get("acm_hub_channel")
        logger.info("Creating ACM HUB namespace")
        acm_hub_namespace_yaml_data = templating.load_yaml(constants.NAMESPACE_TEMPLATE)
        acm_hub_namespace_yaml_data["metadata"]["name"] = constants.ACM_HUB_NAMESPACE
        acm_hub_namespace_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="acm_hub_namespace_manifest", delete=False
        )
        templating.dump_data_to_temp_yaml(
            acm_hub_namespace_yaml_data, acm_hub_namespace_manifest.name
        )
        run_cmd(f"oc apply -f {acm_hub_namespace_manifest.name}")

        logger.info("Creating OperationGroup for ACM deployment")
        package_manifest = PackageManifest(
            resource_name=constants.ACM_HUB_OPERATOR_NAME,
        )

        run_cmd(
            f"oc apply -f {constants.ACM_HUB_OPERATORGROUP_YAML} -n {constants.ACM_HUB_NAMESPACE}"
        )

        logger.info("Creating ACM HUB Subscription")
        acm_hub_subscription_yaml_data = templating.load_yaml(
            constants.ACM_HUB_SUBSCRIPTION_YAML
        )
        acm_hub_subscription_yaml_data["spec"]["channel"] = channel
        retry(
            (
                ResourceNameNotSpecifiedException,
                ChannelNotFound,
                CommandFailed,
            ),
            tries=10,
            delay=2,
        )(package_manifest.get_current_csv)(channel, constants.ACM_HUB_OPERATOR_NAME)
        acm_hub_subscription_yaml_data["spec"]["startingCSV"] = (
            package_manifest.get_current_csv(
                channel=channel, csv_pattern=constants.ACM_HUB_OPERATOR_NAME
            )
        )

        acm_hub_subscription_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="acm_hub_subscription_manifest", delete=False
        )
        templating.dump_data_to_temp_yaml(
            acm_hub_subscription_yaml_data, acm_hub_subscription_manifest.name
        )
        run_cmd(f"oc apply -f {acm_hub_subscription_manifest.name}")
        logger.info("Sleeping for 90 seconds after subscribing to ACM")
        time.sleep(90)
        csv_name = package_manifest.get_current_csv(channel=channel)
        csv = CSV(resource_name=csv_name, namespace=constants.ACM_HUB_NAMESPACE)
        csv.wait_for_phase("Succeeded", timeout=720)
        logger.info("ACM HUB Operator Deployment Succeeded")

    def deploy_acm_hub_unreleased_konflux(self):
        """
        Handle ACM HUB unreleased image deployment for 2.14 and later version
        """
        logger.info("Creating Konflux Catalogsource for ACM ")
        acm_konflux_catsrc_yaml_data = templating.load_yaml(
            constants.ACM_CATALOGSOURCE_YAML
        )
        if not config.ENV_DATA.get("acm_unreleased_image"):
            acm_image_tag = get_acm_mce_build_tag(
                constants.ACM_CATSRC_IMAGE, config.ENV_DATA.get("acm_version")
            )
        else:
            acm_image_tag = config.ENV_DATA.get("acm_unreleased_image")
        acm_konflux_catsrc_yaml_data["spec"][
            "image"
        ] = f"{constants.ACM_CATSRC_IMAGE}:{acm_image_tag}"

        acm_konflux_catsrc_yaml_data_manifest = tempfile.NamedTemporaryFile(
            mode="w+",
            prefix="acm_konflux_catsrc_yaml_data_manifest",
            delete=False,
        )
        templating.dump_data_to_temp_yaml(
            acm_konflux_catsrc_yaml_data,
            acm_konflux_catsrc_yaml_data_manifest.name,
        )
        run_cmd(f"oc create -f {acm_konflux_catsrc_yaml_data_manifest.name}")

        acm_operator_catsrc = CatalogSource(
            resource_name="acm-dev-catalog",
            namespace=constants.MARKETPLACE_NAMESPACE,
        )
        acm_operator_catsrc.wait_for_state("READY")

        create_mce_catsrc()
        channel = config.ENV_DATA.get("acm_hub_channel")
        logger.info("Creating ACM HUB namespace")
        acm_hub_namespace_yaml_data = templating.load_yaml(constants.NAMESPACE_TEMPLATE)
        acm_hub_namespace_yaml_data["metadata"]["name"] = constants.ACM_HUB_NAMESPACE
        acm_hub_namespace_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="acm_hub_namespace_manifest", delete=False
        )
        templating.dump_data_to_temp_yaml(
            acm_hub_namespace_yaml_data, acm_hub_namespace_manifest.name
        )
        run_cmd(f"oc apply -f {acm_hub_namespace_manifest.name}")

        logger.info("Creating OperationGroup for ACM deployment")
        package_manifest = PackageManifest(
            resource_name=constants.ACM_HUB_OPERATOR_NAME,
            selector="catalog=acm-dev-catalog",
        )

        run_cmd(
            f"oc apply -f {constants.ACM_HUB_OPERATORGROUP_YAML} -n {constants.ACM_HUB_NAMESPACE}"
        )

        logger.info("Creating ACM HUB Subscription")
        acm_hub_subscription_yaml_data = templating.load_yaml(
            constants.ACM_HUB_SUBSCRIPTION_YAML
        )
        acm_hub_subscription_yaml_data["spec"]["channel"] = channel
        retry(
            (
                ResourceNameNotSpecifiedException,
                ChannelNotFound,
                CommandFailed,
            ),
            tries=10,
            delay=2,
        )(package_manifest.get_current_csv)(channel, constants.ACM_HUB_OPERATOR_NAME)
        acm_hub_subscription_yaml_data["spec"]["source"] = "acm-dev-catalog"
        acm_hub_subscription_yaml_data["spec"]["startingCSV"] = (
            package_manifest.get_current_csv(
                channel=channel, csv_pattern=constants.ACM_HUB_OPERATOR_NAME
            )
        )

        acm_hub_subscription_manifest = tempfile.NamedTemporaryFile(
            mode="w+", prefix="acm_hub_subscription_manifest", delete=False
        )
        templating.dump_data_to_temp_yaml(
            acm_hub_subscription_yaml_data, acm_hub_subscription_manifest.name
        )
        run_cmd(f"oc apply -f {acm_hub_subscription_manifest.name}")
        logger.info("Sleeping for 90 seconds after subscribing to ACM")
        time.sleep(90)
        csv_name = package_manifest.get_current_csv(channel=channel)
        csv = CSV(resource_name=csv_name, namespace=constants.ACM_HUB_NAMESPACE)
        csv.wait_for_phase("Succeeded", timeout=720)
        logger.info("ACM HUB Operator Deployment Succeeded")

    def deploy_multicluster_hub(self):
        """
        Handle Multicluster HUB creation
        Returns:
            bool: True if ACM HUB is installed, False otherwise
        """
        logger.info("Creating MultiCluster Hub")

        # check if MCH is already installed
        if OCP(
            kind=constants.ACM_MULTICLUSTER_HUB,
            namespace=constants.ACM_HUB_NAMESPACE,
        ).check_resource_existence(
            should_exist=True,
            resource_name=constants.ACM_MULTICLUSTER_RESOURCE,
            timeout=6,
        ):
            logger.info("MultiClusterHub already installed")
            return True

        exec_cmd(
            f"oc create -f {constants.ACM_HUB_MULTICLUSTERHUB_YAML} -n {constants.ACM_HUB_NAMESPACE}"
        )
        try:
            validate_acm_hub_install()
        except Exception as ex:
            logger.error(f"Failed to install MultiClusterHub. Exception is: {ex}")
            return False

    def muliclusterhub_running(self):
        """
        Check if MultiCluster Hub is running

        Returns:
            bool: True if MultiCluster Hub is running, False otherwise
        """
        ocp_obj = OCP(
            kind=constants.ACM_MULTICLUSTER_HUB,
            namespace=constants.ACM_HUB_NAMESPACE,
        )
        try:
            mch_running = ocp_obj.wait_for_resource(
                condition=constants.STATUS_RUNNING,
                resource_name=constants.ACM_MULTICLUSTER_RESOURCE,
                column="STATUS",
                timeout=6,
                sleep=3,
            )
        except CommandFailed:
            mch_running = False
        return mch_running


def enable_wildcard_routes():
    """
    Enable wildcard routes on the default IngressController.

    KubeVirt-based hosted clusters create passthrough routes with
    ``wildcardPolicy: Subdomain`` so that all ``*.apps.<client>.*``
    traffic is forwarded to the hosted cluster's own router.
    Without this patch the route is rejected with
    ``wildcard routes are not allowed``.
    """
    logger.info("Enabling wildcard routes on default IngressController")
    path = "/spec/routeAdmission"
    value = '{wildcardPolicy: "WildcardsAllowed"}'
    params = f"""[{{"op": "add", "path": "{path}", "value": {value}}}]"""
    patch_cmd = (
        f"patch {constants.INGRESSCONTROLLER} -n {constants.OPENSHIFT_INGRESS_OPERATOR_NAMESPACE} "
        + f"default --type json -p '{params}'"
    )
    ocp.OCP().exec_oc_cmd(command=patch_cmd)


def validate_acm_hub_install():
    """
    Verify the ACM MultiClusterHub installation was successful.
    """
    logger.info("Verify ACM MultiClusterHub Installation")
    acm_mch = ocp.OCP(
        kind=constants.ACM_MULTICLUSTER_HUB,
        namespace=constants.ACM_HUB_NAMESPACE,
    )
    acm_mch.wait_for_resource(
        condition=constants.STATUS_RUNNING,
        resource_name=constants.ACM_MULTICLUSTER_RESOURCE,
        column="STATUS",
        timeout=1200,
        sleep=30,
    )
    logger.info("MultiClusterHub Deployment Succeeded")


def create_ocs_secret(namespace):
    """
    Function for creation of pull secret for OCS. (Mostly for ibmcloud purpose)

    Args:
        namespace (str): namespace where to create the secret

    """
    secret_data = templating.load_yaml(constants.OCS_SECRET_YAML)
    docker_config_json = config.DEPLOYMENT["ocs_secret_dockerconfigjson"]
    secret_data["data"][".dockerconfigjson"] = docker_config_json
    secret_manifest = tempfile.NamedTemporaryFile(
        mode="w+", prefix="ocs_secret", delete=False
    )
    templating.dump_data_to_temp_yaml(secret_data, secret_manifest.name)
    exec_cmd(f"oc apply -f {secret_manifest.name} -n {namespace}", timeout=2400)


def create_catalog_source(image=None, ignore_upgrade=False):
    """
    This prepare catalog source manifest for deploy OCS operator from
    quay registry.

    Args:
        image (str): Image of ocs registry.
        ignore_upgrade (bool): Ignore upgrade parameter.

    """
    rosa_hcp = config.ENV_DATA.get("platform") == constants.ROSA_HCP_PLATFORM
    if not rosa_hcp:
        # Because custom catalog source will be called: redhat-operators, we need to disable
        # default sources. This should not be an issue as OCS internal registry images
        # are now based on OCP registry image
        disable_specific_source(constants.OPERATOR_CATALOG_SOURCE_NAME)
    logger.info("Adding CatalogSource")
    if not image:
        image = config.DEPLOYMENT.get("ocs_registry_image", "")
    if config.DEPLOYMENT.get("stage_rh_osbs"):
        ocp_version = version.get_semantic_ocp_version_from_config()
        image = config.DEPLOYMENT.get("stage_index_image", constants.OSBS_BOUNDLE_IMAGE)
        osbs_image_tag = config.DEPLOYMENT.get(
            "stage_index_image_tag", f"v{ocp_version}"
        )
        image += f":{osbs_image_tag}"
        if not rosa_hcp:
            run_cmd(
                "oc patch image.config.openshift.io/cluster --type merge -p '"
                '{"spec": {"registrySources": {"insecureRegistries": '
                '["registry-proxy.engineering.redhat.com", "registry.stage.redhat.io"]'
                "}}}'"
            )
            run_cmd(f"oc apply -f {constants.STAGE_IMAGE_DIGEST_MIRROR_SET_YAML}")
            wait_for_machineconfigpool_status("all", timeout=1800)
    if not ignore_upgrade:
        upgrade = config.UPGRADE.get("upgrade", False)
    else:
        upgrade = False
    image_and_tag = image.rsplit(":", 1)
    image = image_and_tag[0]
    image_tag = image_and_tag[1] if len(image_and_tag) == 2 else None
    if not image_tag and config.REPORTING.get("us_ds") == "DS":
        image_tag = get_latest_ds_olm_tag(
            upgrade,
            latest_tag=config.DEPLOYMENT.get("default_latest_tag", "latest"),
        )
    if rosa_hcp:
        catalog_source_data = templating.load_yaml(
            constants.PROVIDER_MODE_CATALOGSOURCE
        )
        cs_name = constants.OCS_CATALOG_SOURCE_NAME
    else:
        catalog_source_data = templating.load_yaml(constants.CATALOG_SOURCE_YAML)
        cs_name = constants.OPERATOR_CATALOG_SOURCE_NAME

    # workaround for https://github.com/red-hat-storage/ocs-ci/issues/15085
    # Remove extractContent for disconnected deployments to avoid init container issues
    # in air-gapped environments while keeping memoryTarget to prevent OOM
    if config.DEPLOYMENT.get("disconnected"):
        if "grpcPodConfig" in catalog_source_data.get("spec", {}):
            catalog_source_data["spec"]["grpcPodConfig"].pop("extractContent", None)

    managed_ibmcloud = (
        config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
        and config.ENV_DATA["deployment_type"] == "managed"
    )
    if managed_ibmcloud:
        create_ocs_secret(constants.MARKETPLACE_NAMESPACE)
        catalog_source_data["spec"]["secrets"] = [constants.OCS_SECRET]
    change_cs_condition = (
        (image or image_tag)
        and catalog_source_data["kind"] == "CatalogSource"
        and catalog_source_data["metadata"]["name"] == cs_name
    )
    if change_cs_condition:
        default_image = config.DEPLOYMENT["default_ocs_registry_image"]
        image = image if image else default_image.rsplit(":", 1)[0]
        catalog_source_data["spec"][
            "image"
        ] = f"{image}:{image_tag if image_tag else 'latest'}"
    # apply idms if present in the catalog image
    image = f"{image}:{image_tag if image_tag else 'latest'}"
    insecure_mode = True if config.DEPLOYMENT.get("disconnected") else False
    get_and_apply_idms_from_catalog(image=image, insecure=insecure_mode)

    catalog_source_manifest = tempfile.NamedTemporaryFile(
        mode="w+", prefix="catalog_source_manifest", delete=False
    )
    templating.dump_data_to_temp_yaml(catalog_source_data, catalog_source_manifest.name)
    run_cmd(f"oc apply -f {catalog_source_manifest.name}", timeout=2400)
    catalog_source = CatalogSource(
        resource_name=cs_name,
        namespace=constants.MARKETPLACE_NAMESPACE,
    )
    # Wait for catalog source is ready
    catalog_source.wait_for_state("READY")


@retry(CommandFailed, tries=8, delay=3)
def setup_persistent_monitoring():
    """
    Change monitoring backend to OCS.
    See the procedure at:
    https://docs.redhat.com/en/documentation/red_hat_openshift_data_foundation
    /4.16/html-single/managing_and_allocating_storage_resources/
    """
    sc = helpers.default_storage_class(interface_type=constants.CEPHBLOCKPOOL)

    # Get the list of monitoring pods
    pods_list = get_all_pods(
        namespace=defaults.OCS_MONITORING_NAMESPACE,
        selector=["prometheus", "alertmanager"],
    )

    # Create configmap cluster-monitoring-config and reconfigure
    # storage class and telemeter server (if the url is specified in a
    # config file)
    create_configmap_cluster_monitoring_pod(
        sc_name=sc.name,
        telemeter_server_url=config.ENV_DATA.get("telemeter_server_url"),
    )

    # Take some time to respin the pod
    waiting_time = 45
    logger.info(f"Waiting {waiting_time} seconds...")
    time.sleep(waiting_time)

    # Validate the pods are respinned and in running state
    retry((CommandFailed, ResourceWrongStatusException), tries=3, delay=15)(
        validate_pods_are_respinned_and_running_state
    )(pods_list)

    # Validate the pvc is created on monitoring pods
    validate_pvc_created_and_bound_on_monitoring_pods()

    # Validate the pvc are mounted on pods
    retry((CommandFailed, AssertionError), tries=3, delay=15)(
        validate_pvc_are_mounted_on_monitoring_pods
    )(pods_list)


class RBDDRDeployOps(object):
    """
    All RBD specific DR deployment operations

    """

    def deploy(self):
        self.configure_rbd()

    @retry(ResourceWrongStatusException, tries=10, delay=5)
    def configure_rbd(self):
        odf_running_version = version.get_semantic_ocs_version_from_config()
        if odf_running_version >= version.VERSION_4_19:
            cmd = (
                f"oc get cephblockpoolradosnamespaces -n {config.ENV_DATA['cluster_namespace']}"
                " -o=jsonpath='{.items[*].status.phase}'"
            )
            resource_name = constants.CEPHBLOCKPOOLRADOSNS
            expected_state = constants.STATUS_READY
        else:
            st_string = '{.items[?(@.metadata.ownerReferences[*].kind=="StorageCluster")].spec.mirroring.enabled}'
            cmd = (
                f"oc get CephBlockPool -n {config.ENV_DATA['cluster_namespace']}"
                f" -o=jsonpath='{st_string}'"
            )
            resource_name = constants.CEPHBLOCKPOOL
            expected_state = "true"

        out_list = run_cmd_multicluster(
            cmd,
            skip_index=get_all_acm_and_recovery_indexes()
            + config.get_consumer_indexes_list(raise_exception=False),
        )
        index = 0
        for out in out_list:
            if not out:
                continue
            logger.info(out.stdout.decode())
            if out.stdout.decode() != expected_state:
                # If there are more than one cephblockpoolradosnamespaces resource
                if resource_name == constants.CEPHBLOCKPOOLRADOSNS:
                    item_states = out.stdout.decode().strip().split()
                    if all(
                        rns_state.strip() == expected_state for rns_state in item_states
                    ):
                        index = +1
                        continue
                logger.error(
                    f"On cluster {config.clusters[index].ENV_DATA['cluster_name']}"
                )
                raise ResourceWrongStatusException(
                    resource_or_name=resource_name,
                    expected=expected_state,
                    got=out.stdout.decode(),
                )
            index = +1

        # Check for RBD mirroring pods
        @retry(PodNotCreated, tries=28, delay=5)
        def _get_mirror_pod_count():
            mirror_pod = get_pod_count(label="app=rook-ceph-rbd-mirror")
            if not mirror_pod:
                raise PodNotCreated(
                    f"RBD mirror pod not found on cluster: "
                    f"{cluster.ENV_DATA['cluster_name']}"
                )

        for cluster in get_non_acm_and_non_recovery_cluster_config():
            if cluster.ENV_DATA.get("cluster_type").lower() == constants.HCI_CLIENT:
                with config.RunWithConfigContext(
                    cluster.MULTICLUSTER["multicluster_index"]
                ):
                    context_to_switch = config.get_provider_index()
            else:
                context_to_switch = cluster.MULTICLUSTER["multicluster_index"]
            config.switch_ctx(context_to_switch)
            _get_mirror_pod_count()
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            self.validate_csi_sidecar()

        # Reset CTX back to ACM
        config.switch_acm_ctx()

    def validate_csi_sidecar(self):
        """
        validate sidecar containers for rbd mirroring on each of the
        ODF cluster

        """
        # Number of containers should be 8/8 from 2 pods now which makes total 16 containers
        rbd_pods = (
            f"oc get pods -n {config.ENV_DATA['cluster_namespace']} "
            f"-l app=csi-rbdplugin-provisioner -o jsonpath={{.items[*].spec.containers[*].name}}"
        )
        timeout = 10
        ocs_version = version.get_ocs_version_from_csv(only_major_minor=True)
        if ocs_version <= version.get_semantic_version("4.11", only_major_minor=True):
            rbd_sidecar_count = constants.RBD_SIDECAR_COUNT
        elif ocs_version <= version.get_semantic_version("4.16", only_major_minor=True):
            rbd_sidecar_count = constants.RBD_SIDECAR_COUNT_4_12
        else:
            rbd_sidecar_count = constants.RBD_SIDECAR_COUNT_4_17
        while timeout:
            out = run_cmd(rbd_pods)
            logger.info(out)
            length_sidecar_container = len(out.split(" "))
            logger.info(f"sidecar container count: {length_sidecar_container}")
            if rbd_sidecar_count != length_sidecar_container:
                time.sleep(2)
            else:
                break
            timeout -= 1
        if not timeout:
            RBDSideCarContainerException(
                f"RBD Sidecar container count mismatch. Expected: {rbd_sidecar_count}, "
                f"Current: {length_sidecar_container}"
            )

    def validate_mirror_peer(self, resource_name):
        """
        Validate mirror peer,
        Begins with CTX: ACM

        1. Check initial phase of 'ExchangingSecret'
        2. Check token-exchange-agent pod in 'Running' phase

        Raises:
            ResourceWrongStatusException: If pod is not in expected state

        """
        # Check mirror peer status only on HUB
        mirror_peer = ocp.OCP(
            kind="MirrorPeer",
            namespace=constants.DR_DEFAULT_NAMESPACE,
            resource_name=resource_name,
        )
        mirror_peer._has_phase = True
        mirror_peer.get()
        try:
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22:
                expected_phase = "Ready"
            else:
                expected_phase = "ExchangedSecret"
            mirror_peer.wait_for_phase(phase=expected_phase, timeout=1200)
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22:
                logger.info(
                    "Waiting for MirrorPeer status message 'Setup is completed'"
                )
                try:
                    for sample in TimeoutSampler(
                        timeout=300,
                        sleep=10,
                        func=lambda: mirror_peer.get()
                        .get("status", {})
                        .get("message", ""),
                    ):
                        if sample == "Setup is completed":
                            logger.info(f"MirrorPeer status message: {sample}")
                            break
                        logger.debug(
                            f"Current MirrorPeer status message: '{sample}', waiting for 'Setup is completed'"
                        )
                except TimeoutExpiredError:
                    current_message = (
                        mirror_peer.get().get("status", {}).get("message", "")
                    )
                    raise ResourceWrongStatusException(
                        f"Timeout waiting for MirrorPeer status message. "
                        f"Current message: '{current_message}', expected: 'Setup is completed'"
                    )
            logger.info(f"Mirror peer is in expected phase {expected_phase}")
        except ResourceWrongStatusException:
            logger.exception("Mirror peer couldn't attain expected phase")
            logger.error(
                f"MirrorPeer Phase is {mirror_peer.get().get('status').get('phase')}"
            )
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22:
                logger.error(
                    f"MirrorPeer Status Message is {mirror_peer.get().get('status').get('message')}"
                )
            raise

        # Check for token-exchange-agent pod and its status has to be running
        # on all participating clusters except HUB
        # We will switch config ctx to Participating clusters
        for cluster in config.clusters:
            if (
                cluster.MULTICLUSTER["multicluster_index"]
                == config.get_active_acm_index()
            ):
                continue
            else:
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                token_xchange_agent = get_pods_having_label(
                    constants.TOKEN_EXCHANGE_AGENT_LABEL,
                    config.ENV_DATA["cluster_namespace"],
                )
                pod_status = token_xchange_agent[0]["status"]["phase"]
                pod_name = token_xchange_agent[0]["metadata"]["name"]
                if pod_status != "Running":
                    logger.error(f"On cluster {cluster.ENV_DATA['cluster_name']}")
                    ResourceWrongStatusException(
                        pod_name, expected="Running", got=pod_status
                    )
        # Switching back CTX to ACM
        config.switch_acm_ctx()


def get_multicluster_dr_deployment():
    return MULTICLUSTER_DR_MAP[config.MULTICLUSTER["multicluster_mode"]]


class MultiClusterDROperatorsDeploy(object):
    """
    Implement Multicluster DR operators deploy part here, mainly
    1. ODF Multicluster Orchestrator operator
    2. Metadata object stores (s3 OR MCG)
    3. ODF Hub operator
    4. ODF Cluster operator

    """

    def __init__(self):
        self.meta_obj = self.s3_meta_obj_store()
        self.channel = config.DEPLOYMENT.get("ocs_csv_channel")

    def deploy(self):
        """
        deploy ODF multicluster orchestrator operator

        """

        # Create openshift-dr-system namespace
        run_cmd_multicluster(
            f"oc create -f {constants.OPENSHIFT_DR_SYSTEM_NAMESPACE_YAML} ",
        )
        self.deploy_dr_multicluster_orchestrator()
        # create this only on ACM
        run_cmd(
            f"oc create -f {constants.OPENSHIFT_DR_SYSTEM_OPERATORGROUP}",
        )
        # HUB operator will be deployed by multicluster orechestrator
        self.verify_dr_hub_operator()

    def deploy_dr_multicluster_orchestrator(self, use_fdf_catsrc=False):
        """
        Deploy multicluster orchestrator
        """
        live_deployment = config.DEPLOYMENT.get("live_deployment")
        current_csv = None

        if not live_deployment and not use_fdf_catsrc:
            create_catalog_source()
        odf_multicluster_orchestrator_data = templating.load_yaml(
            constants.ODF_MULTICLUSTER_ORCHESTRATOR
        )

        # Determine the appropriate catalog source selector
        # to avoid non-deterministic package manifest selection when multiple
        # catalogs provide odf-multicluster-orchestrator (e.g., redhat-operators
        # and temp-gitops-wa)
        if use_fdf_catsrc:
            selector = constants.FDF_OPERATOR_SELECTOR
        elif not live_deployment:
            # Dev/testing deployment: use OPERATOR_INTERNAL_SELECTOR to target
            # the custom redhat-operators catalog (with ocs-operator-internal=true)
            # and avoid other catalogs like temp-gitops-wa
            selector = constants.OPERATOR_INTERNAL_SELECTOR
        else:
            # Live/GA deployment: no selector since the real redhat-operators
            # catalog doesn't have the ocs-operator-internal label
            selector = None

        package_manifest = packagemanifest.PackageManifest(
            resource_name=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
            selector=selector,
        )

        retry(
            (
                ResourceNameNotSpecifiedException,
                ChannelNotFound,
                CommandFailed,
            ),
            tries=27,
            delay=20,
        )(package_manifest.get_current_csv)(
            self.channel, constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE
        )

        current_csv = package_manifest.get_current_csv(
            channel=self.channel,
            csv_pattern=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
        )

        logger.info(f"CurrentCSV={current_csv}")
        odf_multicluster_orchestrator_data["spec"]["channel"] = self.channel
        odf_multicluster_orchestrator_data["spec"]["startingCSV"] = current_csv
        if use_fdf_catsrc:
            odf_multicluster_orchestrator_data["spec"][
                "source"
            ] = constants.FDF_CATALOG_NAME
        odf_multicluster_orchestrator = tempfile.NamedTemporaryFile(
            mode="w+", prefix="odf_multicluster_orchestrator", delete=False
        )
        templating.dump_data_to_temp_yaml(
            odf_multicluster_orchestrator_data,
            odf_multicluster_orchestrator.name,
        )
        run_cmd(f"oc create -f {odf_multicluster_orchestrator.name}")
        orchestrator_controller = ocp.OCP(
            kind="Deployment",
            resource_name=constants.ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER,
            namespace=constants.OPENSHIFT_OPERATORS,
        )
        orchestrator_controller.wait_for_resource(
            condition="1", column="AVAILABLE", resource_count=1, timeout=600
        )

    def configure_mirror_peer(self):
        # Current CTX: ACM
        # Create mirror peer
        if config.MULTICLUSTER["multicluster_mode"] == "metro-dr":
            mirror_peer = constants.MIRROR_PEER_MDR
        else:
            mirror_peer = constants.MIRROR_PEER_RDR
        mirror_peer_data = templating.load_yaml(mirror_peer)
        mirror_peer_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="mirror_peer", delete=False
        )
        # Update all the participating clusters in mirror_peer_yaml
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            current_dr_clusters_list = []
            for item in dr_cluster_relations[0]:
                try:
                    idx = config.get_cluster_index_by_name(item)
                    hosted = config.clusters[idx].MULTICLUSTER.get("is_hosted", False)
                except Exception:
                    hosted = False
                if hosted:
                    current_dr_clusters_list.append(
                        f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{item}"
                    )
                else:
                    current_dr_clusters_list.append(item)
        else:
            non_acm_clusters = get_non_acm_cluster_config()
            primary = get_primary_cluster_config()
            non_acm_clusters.remove(primary)
            for cluster in non_acm_clusters:
                logger.info(f"{cluster.ENV_DATA['cluster_name']}")
            current_dr_clusters_list = [
                primary.ENV_DATA["cluster_name"],
                non_acm_clusters[0].ENV_DATA["cluster_name"],
            ]

        storagecluster_name = None
        provider_client_setup = config.is_provider_exist()
        if (
            config.MULTICLUSTER["multicluster_mode"] == "metro-dr"
            and provider_client_setup
        ):
            storagecluster_name = constants.DEFAULT_CLUSTERNAME
            # Remove keys if present
            mirror_peer_data.get("metadata", {}).get("labels", {}).pop(
                "control-plane", None
            )
            mirror_peer_data.get("spec", {}).pop("overlappingCIDR", None)
            mirror_peer_data.get("spec", {}).pop("schedulingIntervals", None)
        index = -1
        # First entry should be the primary cluster
        # in the mirror peer
        for cluster_entry in mirror_peer_data["spec"]["items"]:
            if index == -1:
                cluster_entry["clusterName"] = current_dr_clusters_list[0]
            else:
                cluster_entry["clusterName"] = current_dr_clusters_list[1]
            if storagecluster_name:
                cluster_entry["storageClusterRef"]["name"] = storagecluster_name
            if provider_client_setup:
                # Remove namespace if present
                cluster_entry.get("storageClusterRef", {}).pop("namespace", None)
            index += 1

        # Use unique cluster name to easily identify the managed clusters.
        # Name is derived from the participating cluster pair so each unique
        # pair (e.g. multi-RDR with multiple dr_cluster_relations entries) gets
        # its own MirrorPeer — e.g. "mirrorpeer-primary-secondary".
        mirror_peer_name = "mirrorpeer"
        for cluster_info in mirror_peer_data["spec"]["items"]:
            mirror_peer_name = mirror_peer_name + "-" + cluster_info["clusterName"]
        mirror_peer_data["metadata"]["name"] = mirror_peer_name

        templating.dump_data_to_temp_yaml(mirror_peer_data, mirror_peer_yaml.name)
        # Current CTX: ACM
        # Just being explicit here to make code more readable
        config.switch_acm_ctx()

        # Check if this specific MirrorPeer already exists before creating.
        # In a multi-RDR setup each cluster pair has a distinct name so
        # checking by name is the correct granularity.
        mirror_peer_obj = ocp.OCP(
            kind="MirrorPeer",
            resource_name=mirror_peer_name,
            namespace=constants.DR_DEFAULT_NAMESPACE,
        )
        if mirror_peer_obj.is_exist():
            logger.info(
                f"MirrorPeer '{mirror_peer_name}' already exists — skipping creation"
            )
        else:
            exec_cmd(f"oc create -f {mirror_peer_yaml.name}")
        self.validate_mirror_peer(mirror_peer_data["metadata"]["name"])

    def validate_mirror_peer(self, resource_name):
        """
        Validate mirror peer,
        Begins with CTX: ACM

        1. Check phase: if OCP >= 4.22: 'Ready' (both RDR and MDR)
                        if OCP < 4.22:  RDR → 'ExchangedSecret', MDR → 'S3ProfileSynced'
        2. Check token-exchange-agent pod in 'Running' phase

        Raises:
            ResourceWrongStatusException: If pod is not in expected state

        """
        # Check mirror peer status only on HUB
        mirror_peer = ocp.OCP(
            kind="MirrorPeer",
            namespace=constants.DR_DEFAULT_NAMESPACE,
            resource_name=resource_name,
        )
        mirror_peer._has_phase = True
        mirror_peer.get()
        if config.MULTICLUSTER["multicluster_mode"] == "regional-dr":
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22:
                expected_phase = "Ready"
            else:
                expected_phase = "ExchangedSecret"
        elif config.MULTICLUSTER["multicluster_mode"] == "metro-dr":
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_22:
                expected_phase = "Ready"
            else:
                expected_phase = "S3ProfileSynced"

        try:
            # Need high timeout in case of MDR
            mirror_peer.wait_for_phase(phase=expected_phase, timeout=2400)
            logger.info(f"Mirror peer is in expected phase {expected_phase}")
        except ResourceWrongStatusException:
            logger.exception("Mirror peer couldn't attain expected phase")
            raise

        # Check for token-exchange-agent pod and its status has to be running
        # on all participating clusters except HUB
        # We will switch config ctx to Participating clusters
        for cluster in config.clusters:
            if (
                is_acm_cluster(cluster)
                or is_recovery_cluster(cluster)
                or cluster.ENV_DATA.get("cluster_type").lower()
                in (constants.HCI_CLIENT, constants.EXT_CLIENT)
            ):
                continue
            else:
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                token_xchange_agent = get_pods_having_label(
                    constants.TOKEN_EXCHANGE_AGENT_LABEL,
                    config.ENV_DATA["cluster_namespace"],
                )
                pod_status = token_xchange_agent[0]["status"]["phase"]
                pod_name = token_xchange_agent[0]["metadata"]["name"]
                if pod_status != "Running":
                    logger.error(f"On cluster {cluster.ENV_DATA['cluster_name']}")
                    ResourceWrongStatusException(
                        pod_name, expected="Running", got=pod_status
                    )
        # Switching back CTX to ACM
        config.switch_acm_ctx()

    def update_ramen_config_misc(self):
        config_map_data = self.meta_obj.get_ramen_resource()
        self.update_config_map_commit(config_map_data.data)

    def update_config_map_commit(self, config_map_data, prefix=None):
        """
        merge the config and update the resource

        Args:
            config_map_data (dict): base dictionary which will be later converted to yaml content
            prefix (str): Used to identify temp yaml

        """
        logger.debug(
            "Converting Ramen section (which is string) to dict and updating "
            "config_map_data with the same dict"
        )
        ramen_section = {
            f"{constants.DR_RAMEN_CONFIG_MANAGER_KEY}": yaml.safe_load(
                config_map_data["data"].pop(f"{constants.DR_RAMEN_CONFIG_MANAGER_KEY}")
            )
        }
        logger.debug("Merge back the ramen_section with config_map_data")
        config_map_data["data"].update(ramen_section)
        for key in [
            "annotations",
            "creationTimestamp",
            "resourceVersion",
            "uid",
        ]:
            if config_map_data["metadata"].get(key):
                config_map_data["metadata"].pop(key)

        dr_ramen_configmap_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix=prefix, delete=False
        )
        yaml_serialized = yaml.dump(config_map_data)
        logger.debug(
            "Update yaml stream with a '|' for literal interpretation"
            " which comes exactly right after the key 'ramen_manager_config.yaml'"
        )
        yaml_serialized = yaml_serialized.replace(
            f"{constants.DR_RAMEN_CONFIG_MANAGER_KEY}:",
            f"{constants.DR_RAMEN_CONFIG_MANAGER_KEY}: |",
        )
        logger.info(f"after serialize {yaml_serialized}")
        dr_ramen_configmap_yaml.write(yaml_serialized)
        dr_ramen_configmap_yaml.flush()
        run_cmd(f"oc apply -f {dr_ramen_configmap_yaml.name}")

    def verify_dr_hub_operator(self):
        # ODF HUB operator only on ACM HUB
        package_manifest = PackageManifest(
            resource_name=constants.ACM_ODR_HUB_OPERATOR_RESOURCE
        )
        current_csv = package_manifest.get_current_csv(
            channel=self.channel,
            csv_pattern=constants.ACM_ODR_HUB_OPERATOR_RESOURCE,
        )
        logger.info("Sleeping for 90 seconds after subscribing ")
        time.sleep(90)
        dr_hub_csv = CSV(
            resource_name=current_csv,
            namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
        )
        dr_hub_csv.wait_for_phase("Succeeded")

    def apply_custom_ramen_image(self):
        """
        Replace the downstream Ramen operator image on hub and managed
        clusters when UPGRADE.custom_ramen_image config is set.

        Activated by passing conf/ocsci/custom_ramen_image.yaml via
        --ocsci-conf. The YAML value can be true (uses the default
        upstream image) or a specific image URL string.

        Must be called after configure_mirror_peer() (so managed cluster
        CSVs exist) and before deploy_dr_policy().

        """
        custom_ramen_image = config.UPGRADE.get("custom_ramen_image")
        if not custom_ramen_image:
            return

        upstream_image = (
            custom_ramen_image
            if isinstance(custom_ramen_image, str)
            else constants.RAMEN_UPSTREAM_IMAGE
        )
        logger.info(
            f"[custom_ramen_image] Patching Ramen operator with "
            f"upstream image: {upstream_image}"
        )

        logger.info("[custom_ramen_image] Patching hub CSV on ACM cluster")
        config.switch_acm_ctx()
        self._patch_ramen_csv(
            constants.ACM_ODR_HUB_OPERATOR_RESOURCE,
            constants.OPENSHIFT_OPERATORS,
            upstream_image,
        )

        managed_clusters = get_non_acm_cluster_config()
        for cluster in managed_clusters:
            cluster_name = cluster.ENV_DATA.get(
                "cluster_name",
                f"index-{cluster.MULTICLUSTER['multicluster_index']}",
            )
            logger.info(
                f"[custom_ramen_image] Patching CSV on "
                f"managed cluster: {cluster_name}"
            )
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            self._patch_ramen_csv(
                "odr-cluster-operator",
                constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                upstream_image,
            )

        config.switch_acm_ctx()
        logger.info(
            "[custom_ramen_image] Successfully patched Ramen image "
            f"on hub + {len(managed_clusters)} managed cluster(s)"
        )

    def _patch_ramen_csv(self, csv_prefix, namespace, new_image):
        """
        Patch the manager container image in a Ramen operator CSV.

        Args:
            csv_prefix (str): CSV name prefix (e.g. "odr-hub-operator")
            namespace (str): Namespace of the CSV
            new_image (str): Replacement image URL

        """
        from ocs_ci.ocs.resources.csv import get_csv_name_start_with_prefix

        csv_name = get_csv_name_start_with_prefix(csv_prefix, namespace)
        if not csv_name:
            logger.error(
                f"CSV with prefix '{csv_prefix}' not found in {namespace}, "
                f"skipping image patch"
            )
            return

        patch = json.dumps(
            [
                {
                    "op": "replace",
                    "path": "/spec/install/spec/deployments/0"
                    "/spec/template/spec/containers/0/image",
                    "value": new_image,
                }
            ]
        )
        run_cmd(f"oc patch csv {csv_name} -n {namespace} --type='json' -p='{patch}'")
        logger.info(f"Patched CSV {csv_name} with {new_image}")

    def run_ramenctl_e2e(self):
        """
        Run ramendr e2e tests using ramenctl tool after RDR deployment.

        Activated by passing conf/ocsci/run_ramenctl_e2e.yaml via
        --ocsci-conf. Clones ramenctl repo, builds the binary, generates
        config via 'ramenctl init', and runs e2e tests.

        Must be called after deploy_dr_policy() to ensure all DR resources
        are configured and self.dr_policy_name is set.

        """
        run_e2e = config.ENV_DATA.get("run_ramenctl_e2e")
        if not run_e2e:
            return

        if not hasattr(self, "dr_policy_name"):
            logger.error("[ramenctl-e2e] dr_policy_name not set, skipping e2e tests")
            return

        logger.info("[ramenctl-e2e] Starting ramenctl e2e test execution")

        # Create a dedicated DRPolicy for the e2e run and point
        # ramenctl at it. The existing deployment DRPolicy
        # is left intact, so both policies exist.
        # On failure, fall back to the existing policy so tests can still run.
        try:
            self.dr_policy_name = self._create_ramenctl_dr_policy()
        except Exception:
            logger.exception(
                "[ramenctl-e2e] Failed to create DRPolicy; "
                f"falling back to existing DRPolicy {self.dr_policy_name}"
            )

        ramenctl_repo_url = constants.RAMENCTL_REPO_URL
        ramenctl_branch = constants.RAMENCTL_REPO_BRANCH

        ramenctl_clone_dir = os.path.join(constants.EXTERNAL_DIR, "ramenctl-e2e")
        logger.info(f"[ramenctl-e2e] Using directory: {ramenctl_clone_dir}")

        try:
            logger.info(
                f"[ramenctl-e2e] Cloning ramenctl from {ramenctl_repo_url} "
                f"(branch: {ramenctl_branch})"
            )
            try:
                clone_repo(
                    url=ramenctl_repo_url,
                    location=ramenctl_clone_dir,
                    branch=ramenctl_branch,
                )
            except Exception:
                logger.exception("[ramenctl-e2e] Failed to clone ramenctl repo")
                logger.warning("[ramenctl-e2e] Skipping ramenctl e2e tests")
                return

            if not self._install_ramenctl(ramenctl_clone_dir):
                logger.warning("[ramenctl-e2e] Skipping e2e tests due to build failure")
                return

            config_file = self._generate_ramenctl_config(ramenctl_clone_dir)
            if not config_file:
                logger.warning(
                    "[ramenctl-e2e] Skipping e2e tests due to config generation failure"
                )
                return

            self._execute_ramenctl_e2e(ramenctl_clone_dir, config_file)

            logger.info("[ramenctl-e2e] Completed ramenctl e2e test execution")
        finally:
            logger.info(
                f"[ramenctl-e2e] Cleaning up temporary directory: {ramenctl_clone_dir}"
            )
            shutil.rmtree(ramenctl_clone_dir, ignore_errors=True)

    def _create_ramenctl_dr_policy(self):
        """
        Create a dedicated DRPolicy for the ramenctl e2e run.

        deploy_dr_policy() already created the standard RDR DRPolicy (e.g.
        odr-policy-5m). This creates an additional DRPolicy (default 1m,
        configurable via ENV_DATA.ramenctl_dr_policy_interval), reusing the
        same drClusters as the existing policy, so both policies exist on the hub.
        Idempotent: reuses the policy if it already exists.

        Returns:
            str: Name of the short-interval DRPolicy to use for the e2e run

        """
        interval = config.ENV_DATA.get("ramenctl_dr_policy_interval", 1)
        new_policy_name = f"odr-policy-{interval}m"

        old_ctx = config.cur_index
        try:
            config.switch_acm_ctx()

            # Reuse the drClusters from the existing deployment DRPolicy.
            existing_policy = ocp.OCP(
                kind=constants.DRPOLICY,
                resource_name=self.dr_policy_name,
                namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
            )
            dr_clusters = existing_policy.get()["spec"]["drClusters"]

            new_policy = ocp.OCP(
                kind=constants.DRPOLICY,
                resource_name=new_policy_name,
                namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
            )
            if new_policy.is_exist():
                logger.info(
                    f"[ramenctl-e2e] DRPolicy '{new_policy_name}' already exists "
                    "— reusing"
                )
            else:
                policy_data = {
                    "apiVersion": "ramendr.openshift.io/v1alpha1",
                    "kind": "DRPolicy",
                    "metadata": {
                        "name": new_policy_name,
                        "labels": {
                            "cluster.open-cluster-management.io/backup": "resource"
                        },
                    },
                    "spec": {
                        "drClusters": dr_clusters,
                        "schedulingInterval": f"{interval}m",
                    },
                }
                policy_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="ramenctl_dr_policy_", delete=False
                )
                templating.dump_data_to_temp_yaml(policy_data, policy_yaml.name)
                logger.info(
                    f"[ramenctl-e2e] Creating {interval}m DRPolicy "
                    f"'{new_policy_name}' with drClusters {dr_clusters}"
                )
                exec_cmd(f"oc create -f {policy_yaml.name}")

            # Wait for the new DRPolicy to reach the Succeeded state.
            new_policy.get()
            sample = TimeoutSampler(
                timeout=600,
                sleep=3,
                func=self.meta_obj._get_status,
                resource_data=new_policy,
            )
            if not sample.wait_for_func_status(True):
                raise TimeoutExpiredError(
                    f"DRPolicy '{new_policy_name}' failed to reach Succeeded state"
                )
            logger.info(f"[ramenctl-e2e] DRPolicy '{new_policy_name}' is ready")
            return new_policy_name
        finally:
            config.switch_ctx(old_ctx)

    def _install_ramenctl(self, ramenctl_dir):
        """
        Build ramenctl binary from the cloned repository.

        Args:
            ramenctl_dir (str): Path to cloned ramenctl repository

        Returns:
            bool: True if build successful, False otherwise

        """
        logger.info("[ramenctl-e2e] Building ramenctl binary")
        logger.info(f"[ramenctl-e2e] Build directory: {ramenctl_dir}")

        build_cmd = f"cd {ramenctl_dir} && make ramenctl"
        logger.info(f"[ramenctl-e2e] Build command: {build_cmd}")
        try:
            output = run_cmd(build_cmd, timeout=600, shell=True)
            logger.info("[ramenctl-e2e] ramenctl binary built successfully")
            logger.info(f"[ramenctl-e2e] Build output:\n{output}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] Failed to build ramenctl binary: {e}")
            return False

        binary_path = f"{ramenctl_dir}/ramenctl"
        if not os.path.exists(binary_path):
            logger.error(
                f"[ramenctl-e2e] Binary not found at {binary_path} after build"
            )
            return False

        # Verify binary by running help command (ramenctl doesn't support --version)
        verify_cmd = f"cd {ramenctl_dir} && ./ramenctl help"
        logger.info(f"[ramenctl-e2e] Verifying binary with command: {verify_cmd}")
        try:
            run_cmd(verify_cmd, shell=True)
            logger.info(f"[ramenctl-e2e] ramenctl binary ready at {binary_path}")
        except CommandFailed as e:
            logger.warning(
                f"[ramenctl-e2e] Failed to verify binary, but it exists: {e}"
            )
            return False

        return True

    def _generate_ramenctl_config(self, ramenctl_dir):
        """
        Generate ramenctl configuration file using ramenctl init and
        populate it with cluster information.

        Args:
            ramenctl_dir (str): Path to cloned ramenctl repository

        Returns:
            str: Path to generated config file, or None if generation failed

        """
        logger.info("[ramenctl-e2e] Generating ramenctl configuration")

        init_cmd = f"cd {ramenctl_dir} && ./ramenctl init"
        logger.info(f"[ramenctl-e2e] Init command: {init_cmd}")
        try:
            output = run_cmd(init_cmd, timeout=60, shell=True)
            logger.info("[ramenctl-e2e] Generated default config with ramenctl init")
            logger.info(f"[ramenctl-e2e] Init output:\n{output}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] Failed to run ramenctl init: {e}")
            return None

        config_file = f"{ramenctl_dir}/config.yaml"

        logger.info("[ramenctl-e2e] Building config content with cluster details")
        try:
            ramenctl_config = self._build_ramenctl_config_content(ramenctl_dir)
        except Exception:
            logger.exception("[ramenctl-e2e] Failed to build ramenctl config")
            return None

        try:
            with open(config_file, "w") as f:
                yaml.dump(ramenctl_config, f, default_flow_style=False)
            logger.info(f"[ramenctl-e2e] Updated config at {config_file}")
            config_content = yaml.dump(ramenctl_config, default_flow_style=False)
            logger.info(f"[ramenctl-e2e] Config content:\n{config_content}")
        except IOError as e:
            logger.error(f"[ramenctl-e2e] Failed to write config file: {e}")
            return None

        return config_file

    def _build_ramenctl_config_content(self, ramenctl_dir):
        """
        Build ramenctl configuration content with cluster details.

        Copies kubeconfig files to ramenctl directory and generates config
        matching ramenctl expected format:
        - clusters: dict with hub, passive-hub, c1, c2, etc.
        - clusterSet: ManagedClusterSet name (fetched dynamically)
        - drPolicy: DR policy name (from self.dr_policy_name)
        - pvcSpecs: storage class configurations
        - deployers: deployment types to test
        - tests: test cases to run

        Args:
            ramenctl_dir (str): Path to ramenctl repository directory

        Returns:
            dict: Configuration dictionary for ramenctl

        """
        old_ctx = config.cur_index
        clusters_config = {}

        try:
            config.switch_acm_ctx()
            hub_kubeconfig = config.RUN.get("kubeconfig")

            if hub_kubeconfig and os.path.exists(hub_kubeconfig):
                hub_dest = os.path.join(ramenctl_dir, "hub.yaml")
                shutil.copy(hub_kubeconfig, hub_dest)
                clusters_config["hub"] = {"kubeconfig": "hub.yaml"}
                logger.info(
                    f"[ramenctl-e2e] Copied hub kubeconfig from {hub_kubeconfig} to {hub_dest}"
                )
            else:
                logger.warning(
                    f"[ramenctl-e2e] Hub kubeconfig not found at {hub_kubeconfig}"
                )

            clusters_config["passive-hub"] = {"kubeconfig": ""}

            dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
            if dr_cluster_relations:
                dr_cluster_names = dr_cluster_relations[0]
                managed_clusters = [
                    cluster
                    for cluster in config.clusters
                    if cluster.ENV_DATA["cluster_name"] in dr_cluster_names
                ]
            else:
                managed_clusters = get_non_acm_cluster_config()

            if not managed_clusters:
                logger.warning("[ramenctl-e2e] No DR-policy managed clusters found")

            # Order managed clusters primary-then-secondary (matching the DR
            # policy's drClusters order) so the primary is assigned c1 downstream
            # rather than relying on config.clusters order.
            primary_cluster_name = get_primary_cluster_config().ENV_DATA["cluster_name"]
            managed_clusters = sorted(
                managed_clusters,
                key=lambda cluster: cluster.ENV_DATA.get("cluster_name")
                != primary_cluster_name,
            )

            for idx, cluster in enumerate(managed_clusters, start=1):
                cluster_name = cluster.ENV_DATA.get("cluster_name", f"cluster-{idx}")
                cluster_kubeconfig = cluster.RUN.get("kubeconfig")
                logger.info(
                    f"[ramenctl-e2e] Processing cluster c{idx} ({cluster_name}), "
                    f"kubeconfig: {cluster_kubeconfig}"
                )
                if cluster_kubeconfig and os.path.exists(cluster_kubeconfig):
                    cluster_dest = os.path.join(ramenctl_dir, f"c{idx}.yaml")
                    shutil.copy(cluster_kubeconfig, cluster_dest)
                    clusters_config[f"c{idx}"] = {"kubeconfig": f"c{idx}.yaml"}
                    logger.info(
                        f"[ramenctl-e2e] Copied c{idx} kubeconfig from {cluster_kubeconfig} to {cluster_dest}"
                    )

            dr_policy_name = self.dr_policy_name
            logger.info(f"[ramenctl-e2e] Using DRPolicy: {dr_policy_name}")

            cluster_set_list = get_cluster_set_name()
            cluster_set = cluster_set_list[0] if cluster_set_list else "default"
            logger.info(f"[ramenctl-e2e] Using ManagedClusterSet: {cluster_set}")

        finally:
            config.switch_ctx(old_ctx)

        pvc_specs = [
            {
                "name": "rbd",
                "storageClassName": "ocs-storagecluster-ceph-rbd",
                "accessModes": "ReadWriteOnce",
            },
            {
                "name": "cephfs",
                "storageClassName": "ocs-storagecluster-cephfs",
                "accessModes": "ReadWriteMany",
            },
        ]

        # Build deployers - match ramenctl init defaults
        deployers = [
            {
                "name": "appset",
                "type": "appset",
                "description": "ApplicationSet deployer for ArgoCD",
            },
            {
                "name": "subscr",
                "type": "subscr",
                "description": "Subscription deployer for OCM subscriptions",
            },
            {
                "name": "disapp",
                "type": "disapp",
                "description": "Discovered Application deployer",
            },
            {
                "name": "disapp-recipe",
                "type": "disapp",
                "recipe": {"type": "generate"},
                "description": "Discovered Application deployer with recipe",
            },
            {
                "name": "disapp-recipe-check",
                "type": "disapp",
                "recipe": {"type": "generate", "checkHook": True},
                "description": "Discovered Application deployer with recipe using check hook",
            },
            {
                "name": "disapp-recipe-exec",
                "type": "disapp",
                "recipe": {"type": "generate", "execHook": True},
                "description": "Discovered Application deployer with recipe using exec hook",
            },
            {
                "name": "disapp-recipe-check-exec",
                "type": "disapp",
                "recipe": {"type": "generate", "checkHook": True, "execHook": True},
                "description": "Discovered Application deployer with recipe using check and exec hooks",
            },
        ]

        tests = [
            {
                "workload": "deploy",
                "deployer": "appset",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "appset",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "subscr",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "subscr",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "disapp",
                "pvcSpec": "cephfs",
            },
            {
                "workload": "deploy",
                "deployer": "disapp",
                "pvcSpec": "rbd",
            },
            {
                "workload": "deploy",
                "deployer": "disapp-recipe-check-exec",
                "pvcSpec": "rbd",
            },
        ]

        # Build final config structure matching ramenctl format
        ramenctl_config = {
            "clusters": clusters_config,
            "clusterSet": cluster_set,
            "drPolicy": dr_policy_name,
            "repo": {
                "url": "https://github.com/RamenDR/ocm-ramen-samples.git",
                "branch": "main",
            },
            "pvcSpecs": pvc_specs,
            "deployers": deployers,
            "tests": tests,
        }

        return ramenctl_config

    def _execute_ramenctl_e2e(self, ramenctl_dir, config_file):
        """
        Execute ramenctl test run command.

        Logs errors if tests fail but does not raise exceptions to allow
        deployment to continue.

        Args:
            ramenctl_dir (str): Path to ramenctl repository
            config_file (str): Path to ramenctl config file (should be config.yaml)

        """
        logger.info("[ramenctl-e2e] Executing ramenctl test run")

        # Store test results at a persistent path outside ramenctl_dir so they
        # survive cleanup of the cloned repository directory.
        output_path = os.path.join(ocsci_log_path(), "ramenctl-e2e-results")

        e2e_cmd = " ".join(
            [
                "cd",
                ramenctl_dir,
                "&&",
                "./ramenctl",
                "test",
                "run",
                "-o",
                output_path,
            ]
        )

        logger.info(f"[ramenctl-e2e] Running command: {e2e_cmd}")
        logger.info(f"[ramenctl-e2e] Test results will be saved to: {output_path}")

        e2e_timeout = 7200

        try:
            output = run_cmd(e2e_cmd, timeout=e2e_timeout, shell=True)
            logger.info("[ramenctl-e2e] E2E tests completed successfully")
            logger.info(f"[ramenctl-e2e] Test output:\n{output}")
            logger.info(f"[ramenctl-e2e] Test results available at: {output_path}")
        except CommandFailed as e:
            logger.error(f"[ramenctl-e2e] E2E tests failed: {e}")
            logger.error(f"[ramenctl-e2e] Check detailed results at: {output_path}")
            # The results dir under the ocs-ci log path is not part of the job's
            # archived artifacts, so echo the ramenctl run log into the
            # deployment log (which is archived) to preserve the root cause.
            self._log_ramenctl_result_file(output_path)
        finally:
            self._make_ramenctl_results_readable(output_path)
            # Always attempt to tear down the test artifacts deployed on the
            # clusters by the test run, while config.yaml still exists in
            # ramenctl_dir. Best-effort: failures must not block workspace
            # deletion in the caller.
            self._clean_ramenctl_e2e(ramenctl_dir)

    def _make_ramenctl_results_readable(self, output_path):
        """
        Make a ramenctl results directory readable.

        ramenctl creates its output directory and files with owner-only
        permissions, so they are not accessible to the Jenkins artifact
        server that serves the ocs-ci log directory. Apply ``o+rX``
        recursively (read for files, read+traverse for directories) so the
        results can be browsed. Best-effort: never raises.

        Args:
            output_path (str): ramenctl output directory to make readable

        """
        if not os.path.isdir(output_path):
            return
        try:
            run_cmd(f"chmod -R o+rX {output_path}", shell=True)
            logger.info(f"[ramenctl-e2e] Made results readable at: {output_path}")
        except Exception as e:
            logger.warning(
                f"[ramenctl-e2e] Could not relax permissions on {output_path}: {e}"
            )

    def _log_ramenctl_result_file(self, output_path, max_lines=500):
        """
        Echo the ramenctl test run log into the deployment log.

        The results directory under the ocs-ci log path is not part of the
        Jenkins job's archived artifacts, so on failure its contents are lost
        once the agent workspace is reclaimed. Dumping the tail of
        ``test-run.log`` into the deployment log (which is archived) keeps the
        root cause available. Best-effort: never raises.

        Args:
            output_path (str): ramenctl test run output directory (``-o``)
            max_lines (int): maximum number of trailing lines to log

        """
        log_file = os.path.join(output_path, "test-run.log")
        try:
            if not os.path.exists(log_file):
                logger.warning(f"[ramenctl-e2e] Result log not found at {log_file}")
                return
            with open(log_file) as f:
                lines = f.readlines()
            tail = lines[-max_lines:]
            truncated = len(lines) > max_lines
            logger.error(
                f"[ramenctl-e2e] Contents of {log_file} "
                f"({'last ' + str(max_lines) + ' of ' + str(len(lines)) if truncated else str(len(lines))} lines):\n"
                + "".join(tail)
            )
        except Exception as e:
            logger.warning(f"[ramenctl-e2e] Could not read result log {log_file}: {e}")

    def _clean_ramenctl_e2e(self, ramenctl_dir):
        """
        Best-effort cleanup of test artifacts deployed by the ramenctl test run.

        Runs ``ramenctl test clean`` with a dedicated output directory so the
        test run's diagnostic results are preserved, and swallows any error so
        the caller can proceed with workspace deletion.

        Args:
            ramenctl_dir (str): Path to ramenctl repository

        """
        logger.info("[ramenctl-e2e] Cleaning up ramenctl test artifacts")

        # Keep cleanup diagnostics separate from the test run results so this
        # step does not overwrite or remove them.
        clean_output_path = os.path.join(ocsci_log_path(), "ramenctl-e2e-clean-results")

        clean_cmd = " ".join(
            [
                "cd",
                ramenctl_dir,
                "&&",
                "./ramenctl",
                "test",
                "clean",
                "-o",
                clean_output_path,
            ]
        )

        logger.info(f"[ramenctl-e2e] Running cleanup command: {clean_cmd}")
        try:
            output = run_cmd(clean_cmd, timeout=3600, shell=True)
            logger.info("[ramenctl-e2e] Test artifacts cleaned successfully")
            logger.info(f"[ramenctl-e2e] Cleanup output:\n{output}")
        except Exception as e:
            logger.warning(
                "[ramenctl-e2e] Test cleanup failed, continuing with workspace "
                f"deletion: {e}"
            )
        finally:
            # Make cleanup diagnostics browsable from the Jenkins log dir too.
            self._make_ramenctl_results_readable(clean_output_path)

    def deploy_dr_policy(self):
        # Create DR policy on ACM hub cluster
        dr_policy_hub_data = templating.load_yaml(constants.DR_POLICY_ACM_HUB)
        policy_name_from_yaml = dr_policy_hub_data["metadata"]["name"]
        # Update DR cluster name and s3profile name
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        primary_cluster_name = get_primary_cluster_config().ENV_DATA["cluster_name"]
        if dr_cluster_relations:
            try:
                idx = config.get_cluster_index_by_name(primary_cluster_name)
                primary_is_hosted = config.clusters[idx].MULTICLUSTER.get(
                    "is_hosted", False
                )
            except Exception:
                primary_is_hosted = False
            primary_managed_cluster = (
                f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{primary_cluster_name}"
                if primary_is_hosted
                else primary_cluster_name
            )
        else:
            primary_managed_cluster = primary_cluster_name
        dr_policy_hub_data["spec"]["drClusters"][0] = primary_managed_cluster
        # Fill in for the rest of the non-acm clusters
        # index 0 is filled by primary
        index = 1
        # The dr_cluster_relations is expected to have only 1 pair for deployment, else,
        # the first pair will be considered. This is mainly applicable for client cluster RDR pairs
        # in multiclient configuration and provider cluster contexts will also be present.
        if dr_cluster_relations:
            dr_cluster_names = dr_cluster_relations[0]
            cluster_configs = [
                cluster
                for cluster in config.clusters
                if cluster.ENV_DATA["cluster_name"] in dr_cluster_names
            ]
            dr_policy_hub_data["metadata"]["name"] = dr_policy_hub_data["metadata"][
                "name"
            ] + "-".join(dr_cluster_names)
        else:
            cluster_configs = get_non_acm_cluster_config()
        for cluster in cluster_configs:
            if (
                cluster.ENV_DATA["cluster_name"]
                == get_primary_cluster_config().ENV_DATA["cluster_name"]
            ) or is_recovery_cluster(cluster):
                continue
            secondary_cluster_name = cluster.ENV_DATA["cluster_name"]
            if dr_cluster_relations:
                secondary_managed_cluster = (
                    f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{secondary_cluster_name}"
                    if cluster.MULTICLUSTER.get("is_hosted", False)
                    else secondary_cluster_name
                )
            else:
                secondary_managed_cluster = secondary_cluster_name
            dr_policy_hub_data["spec"]["drClusters"][index] = secondary_managed_cluster
        ibm_cloud_managed = (
            config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM
            and config.ENV_DATA["deployment_type"] == "managed"
        )
        if ibm_cloud_managed:
            dr_policy_hub_data["metadata"][
                "name"
            ] = constants.RDR_DR_POLICY_IBM_CLOUD_MANAGED
            dr_policy_hub_data["spec"]["schedulingInterval"] = "10m"

        if config.MULTICLUSTER["multicluster_mode"] == "metro-dr":
            if dr_policy_hub_data["metadata"]["name"] == policy_name_from_yaml:
                dr_policy_hub_data["metadata"]["name"] = constants.MDR_DR_POLICY
            dr_policy_hub_data["spec"]["schedulingInterval"] = "0m"

        dr_policy_hub_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="dr_policy_hub_", delete=False
        )
        templating.dump_data_to_temp_yaml(dr_policy_hub_data, dr_policy_hub_yaml.name)
        self.dr_policy_name = dr_policy_hub_data["metadata"]["name"]

        # Check if a DRPolicy with this exact name already exists before creating.
        # Each cluster pair / dr_cluster_relations entry produces a distinct policy
        # name so checking by name covers multi-pair (multi-RDR) setups correctly.
        dr_policy_obj = ocp.OCP(
            kind=constants.DRPOLICY,
            resource_name=self.dr_policy_name,
            namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
        )
        if dr_policy_obj.is_exist():
            logger.info(
                f"DRPolicy '{self.dr_policy_name}' already exists — skipping creation"
            )
        else:
            exec_cmd(f"oc create -f {dr_policy_hub_yaml.name}")

        # Check the status of DRPolicy and wait for 'Reason' field to be set to 'Succeeded'
        dr_policy_resource = ocp.OCP(
            kind=constants.DRPOLICY,
            resource_name=self.dr_policy_name,
            namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
        )
        dr_policy_resource.get()
        sample = TimeoutSampler(
            timeout=600,
            sleep=3,
            func=self.meta_obj._get_status,
            resource_data=dr_policy_resource,
        )
        if not sample.wait_for_func_status(True):
            raise TimeoutExpiredError("DR Policy failed to reach Succeeded state")

        # Validate DRPolicy grouping for ODF version >= 4.21
        if is_cg_enabled():
            logger.info("Validating DRPolicy grouping configuration")
            validate_drpolicy_grouping(drpolicy_name=self.dr_policy_name)

    def deploy_dr_policy_via_ui(
        self,
        primary_cluster,
        secondary_cluster,
        policy_name=None,
        replication_interval=5,
        timeout=600,
    ):
        """
        Create DRPolicy via ACM UI wizard.
        This wizard creates both MirrorPeer and DRPolicy in one flow.

        Note: This feature is supported from ODF 4.23+ only.

        Args:
            primary_cluster (str): Primary managed cluster name
            secondary_cluster (str): Secondary managed cluster name
            policy_name (str): DRPolicy name (default: odr-policy-{interval}m)
            replication_interval (int): Replication interval in minutes (default: 5)
            timeout (int): Timeout for pairing completion in seconds (default: 600)

        Raises:
            TimeoutExpiredError: If policy creation times out
            AssertionError: If validation fails at any step
        """
        from ocs_ci.ocs.acm.acm import AcmAddClusters, login_to_acm
        from ocs_ci.ocs.ui.helpers_ui import format_locator

        # Default policy name
        if policy_name is None:
            policy_name = f"odr-policy-{replication_interval}m"

        self.dr_policy_name = policy_name

        # Check if DRPolicy already exists
        dr_policy_obj = ocp.OCP(
            kind=constants.DRPOLICY,
            resource_name=policy_name,
        )
        if dr_policy_obj.is_exist():
            logger.info(
                f"DRPolicy '{policy_name}' already exists — skipping UI creation"
            )
            return policy_name

        logger.info(
            f"Creating DRPolicy '{policy_name}' via UI for clusters: "
            f"{primary_cluster}, {secondary_cluster}"
        )

        # Login to ACM and switch context
        config.switch_acm_ctx()
        login_to_acm()
        acm_obj = AcmAddClusters()
        acm_loc = acm_obj.acm_page_nav

        # Step 0: Navigate to DR Policies page
        logger.info("Step 0: Navigating to DR Policies page")
        acm_obj.navigate_data_services()
        acm_obj.do_click(acm_loc["dr-policies-tab"], enable_screenshot=True, timeout=60)
        acm_obj.page_has_loaded()

        # Click Create DRPolicy button
        logger.info("Clicking 'Create DRPolicy' button")
        acm_obj.do_click(
            acm_loc["dr-create-policy-btn"], enable_screenshot=True, timeout=60
        )
        acm_obj.page_has_loaded()

        # Step 1: Select clusters
        logger.info(
            f"Step 1: Selecting clusters - {primary_cluster}, {secondary_cluster}"
        )
        primary_checkbox_loc = format_locator(
            acm_loc["dr-cluster-checkbox"], primary_cluster
        )
        secondary_checkbox_loc = format_locator(
            acm_loc["dr-cluster-checkbox"], secondary_cluster
        )

        acm_obj.do_click(primary_checkbox_loc, timeout=30)
        acm_obj.do_click(secondary_checkbox_loc, timeout=30)

        # Verify prerequisites met
        logger.info("Verifying prerequisites banner")
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                acm_loc["dr-prerequisites-met"],
                expected_text="All disaster recovery prerequisites met",
                timeout=60,
            ), "Prerequisites banner not found - DR prerequisites not met for clusters"
        except AssertionError:
            acm_obj.take_screenshot("prerequisites_check_failed")
            raise

        # Click Next
        acm_obj.do_click(acm_loc["next-btn"], enable_screenshot=True, timeout=30)
        acm_obj.page_has_loaded()

        # Step 2: Configure - Verify Submariner and Globalnet
        logger.info("Step 2: Verifying Submariner and Globalnet health")
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                acm_loc["dr-submariner-healthy"],
                expected_text="Submariner is healthy",
                timeout=120,
            ), "Submariner is not healthy"
        except AssertionError:
            acm_obj.take_screenshot("submariner_health_failed")
            raise

        if get_primary_cluster_config().ENV_DATA.get("enable_globalnet", True):
            try:
                assert acm_obj.wait_until_expected_text_is_found(
                    acm_loc["dr-globalnet-enabled"],
                    expected_text="Enabled",
                    timeout=60,
                ), "Globalnet is not enabled"
            except AssertionError:
                acm_obj.take_screenshot("globalnet_check_failed")
                raise
            logger.info("Submariner healthy and Globalnet enabled - verified")
        else:
            logger.info(
                "Globalnet not required for this setup - skipping Globalnet UI check. "
                "Submariner verified healthy."
            )

        # Click Next
        acm_obj.do_click(acm_loc["next-btn"], enable_screenshot=True, timeout=30)
        acm_obj.page_has_loaded()

        # Step 3: Enter policy details
        logger.info(f"Step 3: Entering policy name: {policy_name}")
        acm_obj.do_clear(acm_loc["dr-policy-name-input"])
        acm_obj.do_send_keys(acm_loc["dr-policy-name-input"], policy_name)

        # Always set the replication interval explicitly
        logger.info(f"Setting replication interval to {replication_interval} minutes")
        acm_obj.do_clear(acm_loc["dr-replication-interval-input"])
        acm_obj.do_send_keys(
            acm_loc["dr-replication-interval-input"], str(replication_interval)
        )

        # Click Next
        acm_obj.do_click(acm_loc["next-btn"], enable_screenshot=True, timeout=30)
        acm_obj.page_has_loaded()

        # Step 4: Review and verify details
        logger.info("Step 4: Reviewing policy details")

        # Verify Cluster pair configured
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                acm_loc["dr-review-cluster-pair-configured"],
                expected_text="Configured",
                timeout=30,
            ), "Cluster pair not showing as Configured in review"
        except AssertionError:
            acm_obj.take_screenshot("cluster_pair_config_failed")
            raise

        # Click Create
        logger.info("Clicking 'Create' button")
        acm_obj.do_click(acm_loc["dr-create-btn"], enable_screenshot=True, timeout=30)

        # Step 5: Wait for pairing progress
        logger.info("Step 5: Waiting for cluster pairing to complete...")

        # Wait for progress modal to appear
        acm_obj.wait_until_expected_text_is_found(
            acm_loc["dr-pairing-in-progress"],
            expected_text="Cluster pairing in progress",
            timeout=60,
        )

        # Step 6: Wait for success
        logger.info(
            f"Step 6: Waiting for 'Clusters paired successfully' (timeout: {timeout}s)"
        )
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                acm_loc["dr-clusters-paired-success"],
                expected_text="Clusters paired successfully",
                timeout=timeout,
            ), f"Cluster pairing did not complete within {timeout} seconds"
        except AssertionError:
            acm_obj.take_screenshot("cluster_pairing_failed")
            raise

        logger.info("Clusters paired successfully!")

        # Step 7: Click View Policy
        logger.info("Step 7: Clicking 'View policy' button")
        acm_obj.do_click(
            acm_loc["dr-view-policy-btn"], enable_screenshot=True, timeout=30
        )
        acm_obj.page_has_loaded()

        # Step 8: Verify policy in list
        logger.info("Step 8: Verifying policy in policies list")
        policy_name_loc = format_locator(acm_loc["dr-policy-row-name"], policy_name)
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                policy_name_loc,
                expected_text=policy_name,
                timeout=60,
            ), f"Policy '{policy_name}' not found in policies list"
        except AssertionError:
            acm_obj.take_screenshot("policy_list_check_failed")
            raise

        # Verify status is Validated
        policy_status_loc = format_locator(
            acm_loc["dr-policy-status-validated"], policy_name
        )
        try:
            assert acm_obj.wait_until_expected_text_is_found(
                policy_status_loc,
                expected_text="Validated",
                timeout=120,
            ), f"Policy '{policy_name}' status is not Validated"
        except AssertionError:
            acm_obj.take_screenshot("policy_status_check_failed")
            raise

        logger.info(
            f"DRPolicy '{policy_name}' created and validated successfully via UI"
        )

        # Step 9: Verify MirrorPeer via CLI
        logger.info("Step 9: Verifying MirrorPeer created via CLI")
        self._find_and_validate_mirrorpeer(primary_cluster, secondary_cluster)

        return policy_name

    def _find_and_validate_mirrorpeer(self, primary_cluster, secondary_cluster):
        """
        Verify MirrorPeer was created by UI wizard.

        Args:
            primary_cluster (str): Primary cluster name
            secondary_cluster (str): Secondary cluster name

        Raises:
            AssertionError: If MirrorPeer not found or not in Ready phase
        """
        config.switch_acm_ctx()
        mirror_peer_obj = ocp.OCP(
            kind="MirrorPeer",
            namespace=constants.DR_DEFAULT_NAMESPACE,
        )
        mirror_peers = mirror_peer_obj.get().get("items", [])

        # Find MirrorPeer matching both clusters
        mp_name = None
        for mp in mirror_peers:
            mp_clusters = [
                item.get("clusterName") for item in mp.get("spec", {}).get("items", [])
            ]
            if primary_cluster in mp_clusters and secondary_cluster in mp_clusters:
                mp_name = mp.get("metadata", {}).get("name")
                logger.info(f"MirrorPeer found: {mp_name}")
                break

        assert (
            mp_name
        ), f"MirrorPeer for clusters {primary_cluster}, {secondary_cluster} not found"

        # Use existing validation function
        self.validate_mirror_peer(mp_name)
        logger.info("MirrorPeer verified via CLI")

    def enable_cluster_backup(self):
        """
        set cluster-backup to True in mch resource
        Note: changing this flag automatically installs OADP operator
        """
        mch_resource = ocp.OCP(
            kind=constants.ACM_MULTICLUSTER_HUB,
            resource_name=constants.ACM_MULTICLUSTER_RESOURCE,
            namespace=constants.ACM_HUB_NAMESPACE,
        )
        mch_resource._has_phase = True
        resource_dict = mch_resource.get()

        # Check if cluster-backup is already enabled; if so skip the apply
        already_enabled = any(
            c.get("name") == "cluster-backup" and c.get("enabled") is True
            for c in resource_dict["spec"]["overrides"]["components"]
        )
        if already_enabled:
            logger.info("cluster-backup is already enabled in MCH — skipping apply")
            self.backup_pod_status_check()
            return

        for components in resource_dict["spec"]["overrides"]["components"]:
            if components["name"] == "cluster-backup":
                components["enabled"] = True
        mch_resource_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="mch", delete=False
        )
        yaml_serialized = yaml.dump(resource_dict)
        mch_resource_yaml.write(yaml_serialized)
        mch_resource_yaml.flush()
        run_cmd(f"oc apply -f {mch_resource_yaml.name}")
        mch_resource.wait_for_phase("Running")
        self.backup_pod_status_check()

    def create_odf_bucket_and_get_credentials(self, bucket_name):
        """
        Create ODF ObjectBucketClaim on secondary cluster and retrieve credentials.

        This helper function:
        1. Identifies the secondary cluster
        2. Switches context to secondary cluster
        3. Creates an ObjectBucketClaim (OBC) using NooBaa/MCG
        4. Waits for OBC to be bound
        5. Retrieves bucket credentials
        6. Switches back to original context

        Args:
            bucket_name (str): Name of the bucket to create

        Returns:
            tuple: (bucket_name, endpoint, access_key, secret_key)
                - bucket_name (str): Actual bucket name from OBC
                - endpoint (str): S3-compatible endpoint URL
                - access_key (str): Access key for the bucket
                - secret_key (str): Secret key for the bucket

        Raises:
            TimeoutError: If OBC doesn't become bound within 5 minutes
        """
        from ocs_ci.ocs.resources.objectbucket import OBC, MCGOCBucket
        from ocs_ci.ocs.utils import get_secondary_cluster_config

        logger.info("Creating ODF ObjectBucketClaim on secondary cluster")

        # Get secondary cluster configuration
        secondary_cluster_config = get_secondary_cluster_config()
        secondary_cluster_name = secondary_cluster_config.ENV_DATA["cluster_name"]
        logger.info(f"Secondary cluster identified: {secondary_cluster_name}")

        # Switch to secondary cluster
        config.switch_to_cluster_by_name(secondary_cluster_name)

        try:
            # Create OBC using MCGOCBucket class
            logger.info(f"Creating ObjectBucketClaim: {bucket_name}")
            mcg_bucket = MCGOCBucket(name=bucket_name)

            # Wait for OBC to be bound (max 5 minutes)
            logger.info("Waiting for ObjectBucketClaim to be bound...")
            for attempt in range(30):
                try:
                    if mcg_bucket.status == constants.HEALTHY_OBC:
                        logger.info("ObjectBucketClaim is bound and healthy")
                        break
                except KeyError:
                    logger.debug(
                        f"OBC status not available yet, attempt {attempt + 1}/30"
                    )
                time.sleep(10)
            else:
                raise TimeoutError(
                    f"ObjectBucketClaim {bucket_name} did not become bound within 5 minutes"
                )

            # Retrieve bucket credentials using OBC class
            obc_obj = OBC(bucket_name)

            actual_bucket_name = obc_obj.bucket_name
            endpoint = obc_obj.s3_external_endpoint
            access_key = obc_obj.access_key_id
            secret_key = obc_obj.access_key

            # Clean endpoint URL (remove port if present)
            if endpoint and ":" in endpoint:
                if "://" in endpoint:
                    protocol, rest = endpoint.split("://", 1)
                    host = rest.split(":")[0]
                    endpoint = f"{protocol}://{host}"
                else:
                    endpoint = endpoint.split(":")[0]

            logger.info(
                f"Successfully created ODF bucket: {actual_bucket_name} @ {endpoint}"
            )

            return (actual_bucket_name, endpoint, access_key, secret_key)

        finally:
            # Always switch back to original ACM context
            config.switch_acm_ctx()
            logger.info("Switched back to ACM context")

    def should_use_odf_bucket(self):
        """
        Check if ODF bucket should be used by checking use_internal_s3 across all clusters.

        Returns:
            bool: True if any cluster has use_internal_s3=True, False otherwise
        """
        for cluster in config.clusters:
            if cluster.ENV_DATA.get("use_internal_s3", False):
                logger.info(
                    f"Found use_internal_s3=True in cluster: "
                    f"{cluster.ENV_DATA.get('cluster_name', 'unknown')}"
                )
                return True
        return False

    def create_s3_bucket(self, access_key, secret_key, bucket_name):
        """
        Create s3 bucket using AWS S3 or ODF ObjectBucketClaim.

        If config.ENV_DATA.get('use_internal_s3') is True,
        it will create an ODF ObjectBucketClaim from the secondary cluster
        using the create_odf_bucket_and_get_credentials() helper.
        Otherwise, it uses AWS S3 bucket (default behavior).

        Args:
            access_key (str): S3 access key (not used when use_internal_s3=True)
            secret_key (str): S3 secret key (not used when use_internal_s3=True)
            bucket_name (str): Name of the bucket to create

        Returns:
            tuple: (bucket_name, endpoint, access_key, secret_key) when use_internal_s3=True
                   None when using AWS S3 (credentials passed as parameters)
        """
        use_odf_bucket = self.should_use_odf_bucket()

        if use_odf_bucket:
            logger.info("Using ODF ObjectBucketClaim for backup storage")
            return self.create_odf_bucket_and_get_credentials(bucket_name)
        else:
            # Default AWS S3 bucket behavior
            logger.info("Using AWS S3 bucket for backup storage")
            client = boto3.resource(
                "s3",
                verify=True,
                endpoint_url="https://s3.amazonaws.com",
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
            )
            try:
                client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={
                        "LocationConstraint": constants.AWS_REGION
                    },
                )
                logger.info(f"Successfully created backup bucket: {bucket_name}")
            except ClientError as e:
                # BucketAlreadyOwnedByYou: bucket exists and belongs to this account
                # BucketAlreadyExists: bucket exists under a different account
                # Both are safe to treat as success on a re-run.
                error_code = e.response["Error"]["Code"]
                if error_code in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                    logger.warning(
                        f"S3 bucket '{bucket_name}' already exists — skipping creation"
                    )
                else:
                    logger.error(f"Failed to create s3 bucket: {e}")
                    raise
            except BotoCoreError as e:
                logger.error(f"Failed to create s3 bucket: {e}")
                raise
            return None

    def build_bucket_name(self, acm_indexes):
        """
        Create backupname from cluster names
        Args:
            acm_indexes (list): List of acm indexes
        """
        bucket_name = "dr-"
        for index in acm_indexes:
            bucket_name += config.clusters[index].ENV_DATA["cluster_name"]
        return bucket_name

    @retry(
        (
            TimeoutExpiredError,
            ACMClusterConfigurationException,
            WrongVersionExpression,
        ),
        tries=20,
        delay=10,
        backoff=1,
    )
    def backup_pod_status_check(self):
        # 1. Verify the OADP CSV is present and Succeeded
        oadp_csvs = get_csvs_start_with_prefix(
            "oadp-operator", namespace=constants.ACM_HUB_BACKUP_NAMESPACE
        )
        if not oadp_csvs:
            raise ACMClusterConfigurationException(
                "OADP CSV not found in namespace "
                f"{constants.ACM_HUB_BACKUP_NAMESPACE} — operator may still be installing"
            )
        oadp_csv = oadp_csvs[0]
        csv_phase = oadp_csv.get("status", {}).get("phase", "")
        if csv_phase != "Succeeded":
            raise ACMClusterConfigurationException(
                f"OADP CSV phase is '{csv_phase}', expected 'Succeeded'"
            )

        # 2. Verify every Deployment in the namespace has its expected pods available
        deployments = OCP(
            kind=constants.DEPLOYMENT, namespace=constants.ACM_HUB_BACKUP_NAMESPACE
        ).get()["items"]
        if not deployments:
            raise ACMClusterConfigurationException(
                f"No Deployments found in {constants.ACM_HUB_BACKUP_NAMESPACE}"
            )
        for dep in deployments:
            dep_name = dep["metadata"]["name"]
            desired = dep["spec"].get("replicas", 1)
            available = dep.get("status", {}).get("availableReplicas", 0)
            if available != desired:
                raise ACMClusterConfigurationException(
                    f"Deployment '{dep_name}' has {available}/{desired} available replicas"
                )

    def create_generic_credentials(self, access_key, secret_key, acm_indexes):
        """
        Create s3 secret for backup and restore
        Args:
            access_key (str): S3 access key
            secret_key (str): S3 secret key
            acm_indexes (list): List of acm indexes
        """
        s3_cred_str = (
            "[default]\n"
            f"aws_access_key_id={access_key}\n"
            f"aws_secret_access_key={secret_key}\n"
        )
        cred_file = tempfile.NamedTemporaryFile(
            mode="w+", prefix="s3_creds", delete=False
        )
        cred_file.write(s3_cred_str)
        cred_file.flush()

        cmd = (
            f"oc create secret generic cloud-credentials --namespace {constants.ACM_HUB_BACKUP_NAMESPACE} "
            f"--from-file cloud={cred_file.name}"
        )
        old_index = config.cur_index
        # Create on all ACM clusters
        for index in acm_indexes:
            config.switch_ctx(index)
            try:
                run_cmd(f"oc create namespace {constants.ACM_HUB_BACKUP_NAMESPACE}")
            except CommandFailed as ex:
                if "already exists" in str(ex):
                    logger.warning("Namespace already exists!")
                else:
                    raise
            try:
                run_cmd(cmd)
            except CommandFailed as ex:
                if "already exists" in str(ex):
                    # Secret already present — delete and recreate so credentials
                    # are always up to date on a re-run.
                    logger.warning(
                        "Secret 'cloud-credentials' already exists — replacing with current credentials"
                    )
                    exec_cmd(
                        f"oc delete secret cloud-credentials "
                        f"--namespace {constants.ACM_HUB_BACKUP_NAMESPACE} --ignore-not-found"
                    )
                    exec_cmd(cmd)
                else:
                    logger.error(
                        f"Failed to create generic secret cloud-credentials: {ex}"
                    )
                    raise

        config.switch_ctx(old_index)

    def enable_managed_serviceaccount(self):
        """
        update MultiClusterEngine

        """
        old_ctx = config.cur_index
        config.switch_ctx(get_active_acm_index())

        multicluster_engine = ocp.OCP(
            kind="MultiClusterEngine",
            resource_name=constants.MULTICLUSTER_ENGINE,
        )
        multicluster_engine._has_phase = True
        resource = multicluster_engine.get()
        for item in resource["spec"]["overrides"]["components"]:
            if item["name"] == "managedserviceaccount":
                item["enabled"] = True
        multicluster_engine_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="multiengine", delete=False
        )
        yaml_serialized = yaml.dump(resource)
        multicluster_engine_yaml.write(yaml_serialized)
        multicluster_engine_yaml.flush()
        run_cmd(f"oc apply -f {multicluster_engine_yaml.name}")
        multicluster_engine.wait_for_phase("Available")
        config.switch_ctx(old_ctx)

    def create_dpa(self, bucket_name, s3_endpoint=None):
        """
        create DPA
        OADP will be already installed when we enable backup flag
        Here we will create dataprotection application and
        update bucket name and s3 storage link
        Args:
            bucket_name (str): Name of the Bucket
            s3_endpoint (str, optional): S3 endpoint URL (required for ODF buckets)
        """
        oadp_data = templating.load_yaml(constants.ACM_DPA)
        oadp_data["spec"]["backupLocations"][0]["velero"]["objectStorage"][
            "bucket"
        ] = bucket_name
        oadp_version = get_oadp_version(namespace=constants.ACM_HUB_BACKUP_NAMESPACE)

        use_odf_bucket = self.should_use_odf_bucket()
        if use_odf_bucket:
            oadp_data["spec"]["backupLocations"][0]["velero"]["config"][
                "region"
            ] = "noobaa"
            oadp_data["spec"]["snapshotLocations"][0]["velero"]["config"][
                "region"
            ] = "noobaa"

            # Set S3 endpoint URL for ODF bucket
            if s3_endpoint:
                oadp_data["spec"]["backupLocations"][0]["velero"]["config"][
                    "s3ForcePathStyle"
                ] = "true"
                oadp_data["spec"]["backupLocations"][0]["velero"]["config"][
                    "insecureSkipTLSVerify"
                ] = "true"
                oadp_data["spec"]["backupLocations"][0]["velero"]["config"][
                    "s3Url"
                ] = s3_endpoint
                logger.info(f"Configured DPA with ODF S3 endpoint: {s3_endpoint}")
        if version.compare_versions(f"{oadp_version} >= 1.5"):
            # Remove 'restic' under 'configuration' if it exists
            oadp_data["spec"]["configuration"].pop("restic", None)

            if version.compare_versions(f"{oadp_version} >= 1.6"):
                uploader_type = "kopia"
            else:
                uploader_type = "restic"
            # Add 'nodeAgent' under 'configuration'
            oadp_data["spec"]["configuration"]["nodeAgent"] = {
                "enable": True,
                "uploaderType": uploader_type,
            }
        oadp_yaml = tempfile.NamedTemporaryFile(mode="w+", prefix="oadp", delete=False)
        templating.dump_data_to_temp_yaml(oadp_data, oadp_yaml.name)
        # Use apply so re-runs update the DPA config rather than failing with
        # "already exists". DPA is safe to apply idempotently.
        exec_cmd(f"oc apply -f {oadp_yaml.name}")
        # Validation
        self.validate_dpa()

    @retry((CommandFailed, ACMClusterConfigurationException), tries=10, delay=10)
    def validate_dpa(self):
        """
        Validate
        1. 3 restic / Node-agent pods
        2. 1 velero pod
        3. backupstoragelocation resource in "Available" phase
        """

        # Restic pods have been renamed to node-agent after oadp 1.2
        logger.info("Getting OADP version")
        oadp_version = get_oadp_version(namespace=constants.ACM_HUB_BACKUP_NAMESPACE)

        if version.compare_versions(f"{oadp_version} >= 1.2"):
            restic_or_node_agent_pod_prefix = "node-agent"
        else:
            restic_or_node_agent_pod_prefix = "restic"
        restic_or_node_agent_list = get_pods_having_label(
            f"name={restic_or_node_agent_pod_prefix}",
            constants.ACM_HUB_BACKUP_NAMESPACE,
        )
        if len(restic_or_node_agent_list) != constants.RESTIC_OR_NODE_AGENT_POD_COUNT:
            raise ACMClusterConfigurationException("restic/node pod count mismatch")
        for pod in restic_or_node_agent_list:
            if pod["status"]["phase"] != "Running":
                raise ACMClusterConfigurationException(
                    "restic/node-agent pod not in 'Running' phase"
                )

        # Check velero pod
        veleropod = get_pods_having_label(
            "app.kubernetes.io/name=velero", constants.ACM_HUB_BACKUP_NAMESPACE
        )
        if len(veleropod) != constants.VELERO_POD_COUNT:
            raise ACMClusterConfigurationException("Velero pod count mismatch")
        if veleropod[0]["status"]["phase"] != "Running":
            raise ACMClusterConfigurationException("Velero pod not in 'Running' phase")

        # Check backupstoragelocation resource is in "Available" phase
        backupstorage = ocp.OCP(
            kind="BackupStorageLocation",
            resource_name="default",
            namespace=constants.ACM_HUB_BACKUP_NAMESPACE,
        )
        resource = backupstorage.get()
        if resource["status"].get("phase") != "Available":
            raise ACMClusterConfigurationException(
                "Backupstoragelocation resource is not in 'Available' phase"
            )
        logger.info("Dataprotection application successful")

    def validate_secret_creation_oadp(self):
        """
        Verify Secret are created

        Raises:
            ResourceNotFoundError: raised when secret not found

        """
        try:
            secret = ocp.OCP(
                kind=constants.SECRET,
                resource_name="cloud-credentials",
                namespace=constants.ACM_HUB_BACKUP_NAMESPACE,
            )
            secret.get()
            logger.info("Secret found")
        except CommandFailed:
            raise ResourceNotFoundError("Secret Not found")

    @retry(
        exception_to_check=ResourceWrongStatusException,  # or a specific one
        tries=8,
        delay=15,
        backoff=2,
    )
    def validate_policy_compliance_status(
        self, resource_name, resource_namespace, compliance_state
    ):
        """
        Validate policy status for given resource

        Returns: True if compliance check passes else raises ResourceWrongStatusException when resource state
        does not match

        """

        compliance_output = ocp.OCP(
            kind=constants.ACM_POLICY,
            resource_name=resource_name,
            namespace=resource_namespace,
        )
        compliance_status = compliance_output.get()
        if compliance_status["status"]["compliant"] == compliance_state:
            logger.info("Compliance status Matches ")
            return True
        else:
            raise ResourceWrongStatusException("Compliance status does not match")

    def add_cacert_ramen_configmap(self):
        """
        Add CaCert to Ramen hub ConfigMap

        """

        if config.DEPLOYMENT.get("use_custom_ingress_ssl_cert"):
            ca_cert_path = get_root_ca_cert()
            logger.info("Encoding Ca Cert")
            with open(ca_cert_path, "r") as f:
                ca_cert_data_byte = f.read().encode("ascii")
            ca_cert_data_encode = base64.b64encode(ca_cert_data_byte).decode("ascii")
        else:
            with config.RunWithPrimaryConfigContext():
                config_data = ocp.OCP(
                    kind=constants.CONFIGMAP,
                    resource_name="user-ca-bundle",
                    namespace=constants.OPENSHIFT_CONFIG_NAMESPACE,
                ).get()
                ca_cert_data = config_data["data"]["ca-bundle.crt"]
                ca_cert_data_encode = base64.b64encode(
                    ca_cert_data.encode("ascii")
                ).decode("ascii")
        dr_ramen_hub_configmap_data = self.meta_obj.get_ramen_resource()
        ramen_config = yaml.safe_load(
            dr_ramen_hub_configmap_data.data["data"]["ramen_manager_config.yaml"]
        )
        logger.info("Adding Encoded Ca Cert to Ramen Hub configmap")
        for s3profile in ramen_config["s3StoreProfiles"]:
            s3profile["caCertificates"] = ca_cert_data_encode
        dr_ramen_hub_configmap_data_get = dr_ramen_hub_configmap_data.get()
        dr_ramen_hub_configmap_data_get["data"]["ramen_manager_config.yaml"] = str(
            ramen_config
        )
        logger.info("Applying changes to Ramen Hub configmap")
        self.update_config_map_commit(dict(dr_ramen_hub_configmap_data_get))

    def check_mco_presence_and_version(self):
        """
        Verify whether the multicluster orchestrator deployment exists and available. This might be already present if
        the ACM hub cluster is already prepared for DR with another set of managed clusters. If present, ensure that the
        version of MCO and DR Hub Operator is as required.

        Returns:
            bool: True if the MCO deployment exists and version is matching, False if MCO deployment is not present

        Raises:
            UnexpectedBehaviour: In case of version mismactch

        """

        orchestrator_controller = ocp.OCP(
            kind=constants.DEPLOYMENT,
            resource_name=constants.ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER,
            namespace=constants.OPENSHIFT_OPERATORS,
        )
        if orchestrator_controller.is_exist():
            logger.info(
                f"{constants.DEPLOYMENT} {constants.ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER} "
                f"already exists"
            )
            orchestrator_controller.wait_for_resource(
                condition="1",
                column="AVAILABLE",
                resource_count=1,
                timeout=300,
            )

            # Verify the installed orchestrator CSV matches the expected channel
            # version, and that the DR hub operator CSV (deployed automatically
            # by the orchestrator) has reached Succeeded phase.
            # Both checks are opt-in — set ENV_DATA
            # orchestrator_version_check: true to enable them.
            # If the key is absent or false the checks are skipped silently.
            if config.ENV_DATA.get("orchestrator_version_check", False):
                orchestrator_sub = ocp.OCP(
                    kind=constants.SUBSCRIPTION,
                    resource_name=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
                    namespace=constants.OPENSHIFT_OPERATORS,
                )
                installed_csv = orchestrator_sub.get()["status"]["currentCSV"]
                expected_csv = packagemanifest.PackageManifest(
                    resource_name=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE
                ).get_current_csv(
                    channel=self.channel,
                    csv_pattern=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
                )
                logger.info(
                    f"Orchestrator version check — installed CSV: {installed_csv} | "
                    f"expected CSV for channel '{self.channel}': {expected_csv}"
                )
                if installed_csv != expected_csv:
                    raise UnexpectedBehaviour(
                        f"Installed orchestrator CSV '{installed_csv}' does not match "
                        f"expected '{expected_csv}' for channel '{self.channel}'. "
                        f"Re-deploy or upgrade the multicluster orchestrator."
                    )

                logger.info(
                    "Verifying DR hub operator CSV is in Succeeded phase "
                    f"(namespace: {constants.OPENSHIFT_DR_SYSTEM_NAMESPACE})"
                )
                dr_hub_csvs = get_csvs_start_with_prefix(
                    constants.ACM_ODR_HUB_OPERATOR_RESOURCE,
                    constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                )
                if not dr_hub_csvs:
                    raise UnexpectedBehaviour(
                        f"No CSV starting with '{constants.ACM_ODR_HUB_OPERATOR_RESOURCE}' "
                        f"found in {constants.OPENSHIFT_DR_SYSTEM_NAMESPACE}. "
                        f"The DR hub operator may not have been deployed yet."
                    )
                dr_hub_csv = CSV(
                    resource_name=dr_hub_csvs[0]["metadata"]["name"],
                    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                )
                dr_hub_csv.wait_for_phase("Succeeded", timeout=300)
                logger.info(
                    f"DR hub operator CSV '{dr_hub_csvs[0]['metadata']['name']}' "
                    f"is Succeeded"
                )
            return True
        else:
            return False

    class s3_meta_obj_store:
        """
        Internal class to handle aws s3 metadata obj store

        """

        def __init__(self, conf=None):
            self.dr_regions = self.get_participating_regions()
            self.conf = conf if conf else dict()
            self.access_key = None
            self.secret_key = None
            self.bucket_name = None

        def deploy_and_configure(self):
            self.s3_configure()

        def s3_configure(self):
            # Configure s3secret on both primary and secondary clusters
            secret_yaml_files = []
            secret_names = self.get_s3_secret_names()
            for secret in secret_names:
                secret_data = ocp.OCP(
                    kind="Secret",
                    resource_name=secret,
                    namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                )
                secret_data.get()
                for key in ["creationTimestamp", "resourceVersion", "uid"]:
                    secret_data.data["metadata"].pop(key)
                secret_temp_file = tempfile.NamedTemporaryFile(
                    mode="w+", prefix=secret, delete=False
                )
                templating.dump_data_to_temp_yaml(
                    secret_data.data, secret_temp_file.name
                )
                secret_yaml_files.append(secret_temp_file.name)

            # Create s3 secret on all clusters except ACM
            for secret_yaml in secret_yaml_files:
                cmd = f"oc create -f {secret_yaml}"
                run_cmd_multicluster(cmd, skip_index=config.get_active_acm_index())

        def get_participating_regions(self):
            """
            Get all the participating regions in the DR scenario

            Returns:
                list of str: List of participating regions

            """
            # For first cut just returning east and west
            return ["east", "west"]

        def get_s3_secret_names(self):
            """
            Get secret resource names for s3

            """
            s3_secrets = []
            dr_ramen_hub_configmap_data = self.get_ramen_resource()
            ramen_config = yaml.safe_load(
                dr_ramen_hub_configmap_data.data["data"]["ramen_manager_config.yaml"]
            )
            for s3profile in ramen_config["s3StoreProfiles"]:
                s3_secrets.append(s3profile["s3SecretRef"]["name"])
            return s3_secrets

        def get_s3_profiles(self):
            """
            Get names of s3 profiles from hub configmap resource

            """
            s3_profiles = []
            dr_ramen_hub_configmap_data = self.get_ramen_resource()
            ramen_config = yaml.safe_load(
                dr_ramen_hub_configmap_data.data["data"]["ramen_manager_config.yaml"]
            )
            for s3profile in ramen_config["s3StoreProfiles"]:
                s3_profiles.append(s3profile["s3ProfileName"])

            return s3_profiles

        def get_ramen_resource(self):
            dr_ramen_hub_configmap_data = ocp.OCP(
                kind="ConfigMap",
                resource_name=constants.DR_RAMEN_HUB_OPERATOR_CONFIG,
                namespace=constants.OPENSHIFT_OPERATORS,
            )
            dr_ramen_hub_configmap_data.get()
            return dr_ramen_hub_configmap_data

        def _get_status(self, resource_data):
            resource_data.reload_data()
            reason = resource_data.data.get("status").get("conditions")[0].get("reason")
            if reason == "Succeeded":
                return True
            return False

        @staticmethod
        def _are_aws_credentials_valid(access_key, secret_key):
            """
            Check whether the given AWS credentials are accepted by AWS

            Args:
                access_key (str): AWS access key id
                secret_key (str): AWS secret access key

            Returns:
                bool: True if the credentials are valid, False otherwise

            """
            try:
                boto3.client(
                    "sts",
                    aws_access_key_id=access_key,
                    aws_secret_access_key=secret_key,
                ).get_caller_identity()
                return True
            except ClientError as e:
                logger.warning(f"AWS credentials validation failed: {e}")
                return False

        def get_meta_access_secret_keys(self):
            """
            Get aws_access_key_id and aws_secret_access_key
            by default we go with AWS, in case of noobaa it should be
            implemented in mcg_meta_obj_store class

            The credentials are looked up in the following order and the first
            source found is used (the remaining sources are skipped):

            1. AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment
               variables
            2. [default] profile of ~/.aws/credentials

            Raises:
                ACMClusterConfigurationException: if no credentials are found
                    or the credentials are not accepted by AWS

            """
            access_key = os.environ.get("AWS_ACCESS_KEY_ID")
            secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")
            if access_key and secret_key:
                source = "AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY environment variables"
            else:
                source = "~/.aws/credentials"
                parser = configparser.ConfigParser()
                parser.read(os.path.expanduser("~/.aws/credentials"))
                access_key = parser.get("default", "aws_access_key_id", fallback=None)
                secret_key = parser.get(
                    "default", "aws_secret_access_key", fallback=None
                )
            if not (access_key and secret_key):
                raise ACMClusterConfigurationException(
                    "AWS credentials not found. Set AWS_ACCESS_KEY_ID and "
                    "AWS_SECRET_ACCESS_KEY environment variables or configure "
                    "the [default] profile in ~/.aws/credentials"
                )
            logger.info(f"Using AWS credentials from {source}")
            if not self._are_aws_credentials_valid(access_key, secret_key):
                raise ACMClusterConfigurationException(
                    f"AWS credentials from {source} are not valid "
                    "(long-lived IAM user keys are required)"
                )
            self.access_key = access_key
            self.secret_key = secret_key

    class mcg_meta_obj_store:
        def __init__(self):
            raise NotImplementedError("MCG metadata store support not implemented")


class RDRMultiClusterDROperatorsDeploy(MultiClusterDROperatorsDeploy):
    """
    A class for Regional-DR deployments
    """

    def __init__(self):
        super().__init__()

    def deploy(self):
        """
        RDR specific steps for deploy
        """
        # current CTX: ACM

        if not config.DEPLOYMENT.get("use_custom_ingress_ssl_cert"):
            create_ingress_cert_dr()

        acm_indexes = get_all_acm_indexes()
        for i in acm_indexes:
            config.switch_ctx(i)
            # Verify whether the multicluster orchestrator deployment exists and available.
            # This might be already present if the ACM hub cluster is already prepared for RDR
            # with another set of managed clusters
            orchestrator_controller = ocp.OCP(
                kind=constants.DEPLOYMENT,
                resource_name=constants.ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER,
                namespace=constants.OPENSHIFT_OPERATORS,
            )
            if orchestrator_controller.is_exist():
                logger.info(
                    f"{constants.DEPLOYMENT} {constants.ODF_MULTICLUSTER_ORCHESTRATOR_CONTROLLER_MANAGER} "
                    f"already exists"
                )
                orchestrator_controller.wait_for_resource(
                    condition="1",
                    column="AVAILABLE",
                    resource_count=1,
                    timeout=300,
                )

                # --- Version check + DR hub operator check ------------------------
                # Verify the installed orchestrator CSV matches the expected channel
                # version, and that the DR hub operator CSV (deployed automatically
                # by the orchestrator) has reached Succeeded phase.
                # Both checks are opt-in — set ENV_DATA
                # orchestrator_version_check: true to enable them.
                # If the key is absent or false the checks are skipped silently.
                if config.ENV_DATA.get("orchestrator_version_check", False):
                    orchestrator_sub = ocp.OCP(
                        kind=constants.SUBSCRIPTION,
                        resource_name=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
                        namespace=constants.OPENSHIFT_OPERATORS,
                    )
                    installed_csv = orchestrator_sub.get()["status"]["currentCSV"]
                    expected_csv = packagemanifest.PackageManifest(
                        resource_name=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE
                    ).get_current_csv(
                        channel=self.channel,
                        csv_pattern=constants.ACM_ODF_MULTICLUSTER_ORCHESTRATOR_RESOURCE,
                    )
                    logger.info(
                        f"Orchestrator version check — installed CSV: {installed_csv} | "
                        f"expected CSV for channel '{self.channel}': {expected_csv}"
                    )
                    assert installed_csv == expected_csv, (
                        f"Installed orchestrator CSV '{installed_csv}' does not match "
                        f"expected '{expected_csv}' for channel '{self.channel}'. "
                        f"Re-deploy or upgrade the multicluster orchestrator."
                    )

                    logger.info(
                        "Verifying DR hub operator CSV is in Succeeded phase "
                        f"(namespace: {constants.OPENSHIFT_DR_SYSTEM_NAMESPACE})"
                    )
                    dr_hub_csvs = get_csvs_start_with_prefix(
                        constants.ACM_ODR_HUB_OPERATOR_RESOURCE,
                        constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                    )
                    assert dr_hub_csvs, (
                        f"No CSV starting with '{constants.ACM_ODR_HUB_OPERATOR_RESOURCE}' "
                        f"found in {constants.OPENSHIFT_DR_SYSTEM_NAMESPACE}. "
                        f"The DR hub operator may not have been deployed yet."
                    )
                    dr_hub_csv = CSV(
                        resource_name=dr_hub_csvs[0]["metadata"]["name"],
                        namespace=constants.OPENSHIFT_DR_SYSTEM_NAMESPACE,
                    )
                    dr_hub_csv.wait_for_phase("Succeeded", timeout=300)
                    logger.info(
                        f"DR hub operator CSV '{dr_hub_csvs[0]['metadata']['name']}' "
                        f"is Succeeded"
                    )

                continue
            if config.ENV_DATA.get("setup_fdf_catsrc_for_hub"):
                setup_fdf_catsrc_for_hub()

            self.deploy_dr_multicluster_orchestrator(
                use_fdf_catsrc=bool(config.ENV_DATA.get("setup_fdf_catsrc_for_hub"))
            )
            # Enable MCO console plugin
            enable_mco_console_plugin()
        config.switch_acm_ctx()
        odf_running_version = version.get_semantic_ocs_version_from_config()
        if odf_running_version >= version.VERSION_4_19:
            # create service exporter
            create_service_exporter()

        # RBD dr deployment
        rbddops = RBDDRDeployOps()

        # Check if UI-based DR policy creation is enabled and supported
        # Requires both ODF 4.23+ and OCP 4.23+
        create_via_ui = config.ENV_DATA.get("create_dr_policy_via_ui", False)
        ui_supported = (
            odf_running_version >= version.VERSION_4_23
            and version.get_semantic_ocp_version_from_config() >= version.VERSION_4_23
        )

        if create_via_ui and ui_supported:
            # UI creates MirrorPeer + DRPolicy together (ODF 4.23+)
            logger.info(
                "Creating DRPolicy via UI (includes MirrorPeer creation) - ODF 4.23+"
            )

            # Get policy configuration
            replication_interval = config.ENV_DATA.get("dr_policy_interval", 5)
            dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])

            # Get cluster names for UI
            primary_cluster_name = get_primary_cluster_config().ENV_DATA["cluster_name"]
            secondary_managed_cluster = None

            # Find the pair containing primary_cluster_name (supports multi-RDR on same hub)
            current_pair = None
            for pair in dr_cluster_relations:
                if primary_cluster_name in pair:
                    current_pair = pair
                    break

            if current_pair:
                # HCP-aware cluster resolution using dr_cluster_relations
                try:
                    idx = config.get_cluster_index_by_name(primary_cluster_name)
                    primary_is_hosted = config.clusters[idx].MULTICLUSTER.get(
                        "is_hosted", False
                    )
                except Exception:
                    primary_is_hosted = False
                primary_managed_cluster = (
                    f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{primary_cluster_name}"
                    if primary_is_hosted
                    else primary_cluster_name
                )

                # Get secondary from the current pair
                for name in current_pair:
                    if name != primary_cluster_name:
                        try:
                            idx = config.get_cluster_index_by_name(name)
                            is_hosted = config.clusters[idx].MULTICLUSTER.get(
                                "is_hosted", False
                            )
                        except Exception:
                            is_hosted = False
                        secondary_managed_cluster = (
                            f"{constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX}-{name}"
                            if is_hosted
                            else name
                        )
                        break
            else:
                # Standard flow for non-HCP setups
                primary_managed_cluster = primary_cluster_name
                non_acm_clusters = get_non_acm_cluster_config()
                for cluster in non_acm_clusters:
                    cluster_name = cluster.ENV_DATA["cluster_name"]
                    if cluster_name == primary_cluster_name or is_recovery_cluster(
                        cluster
                    ):
                        continue
                    secondary_managed_cluster = cluster_name
                    break

            # Fail with clear message if no secondary cluster was resolved
            if secondary_managed_cluster is None:
                raise ValueError(
                    f"No valid secondary cluster found for DR policy creation. "
                    f"Primary cluster: {primary_cluster_name}"
                )

            # Build policy name (same logic as CLI for HCP compatibility)
            base_policy_name = f"odr-policy-{replication_interval}m"
            if current_pair:
                policy_name = f"{base_policy_name}-" + "-".join(current_pair)
            else:
                policy_name = config.ENV_DATA.get("dr_policy_name", base_policy_name)

            # UI wizard creates MirrorPeer + DRPolicy
            self.deploy_dr_policy_via_ui(
                primary_cluster=primary_managed_cluster,
                secondary_cluster=secondary_managed_cluster,
                policy_name=policy_name,
                replication_interval=replication_interval,
            )

            # Run dependent validations AFTER MirrorPeer is created by UI
            rbddops.deploy()
            # Note: apply_custom_ramen_image() is skipped for UI flow as the wizard
            # creates MirrorPeer + DRPolicy together, preventing mid-flow patching
            if config.UPGRADE.get("custom_ramen_image"):
                logger.warning(
                    "custom_ramen_image is configured but skipped for UI flow. "
                    "UI wizard creates MirrorPeer + DRPolicy together, "
                    "preventing mid-flow patching."
                )

        else:
            if create_via_ui:
                logger.warning(
                    f"DR policy via UI requires ODF 4.23+ and OCP 4.23+, "
                    f"current ODF version: {odf_running_version}, "
                    f"current OCP version: {version.get_semantic_ocp_version_from_config()}. "
                    f"Falling back to CLI method."
                )
            self.configure_mirror_peer()
            rbddops.deploy()
            self.apply_custom_ramen_image()
            logger.info("Deploying DR policy via CLI")
            self.deploy_dr_policy()

        logger.info("Adding CA cert to Ramen configmap")
        self.add_cacert_ramen_configmap()
        multicluster_observability = ocp.OCP(kind="MultiClusterObservability")
        if not multicluster_observability.get()["items"]:
            # TODO: Check whether this need to be enabled for each pair of RDR clusters
            self.enable_acm_observability()

        if odf_running_version >= version.VERSION_4_19:
            # validate storage cluster peer state
            validate_storage_cluster_peer_state()
            verify_volsync()

        self.run_ramenctl_e2e()

        # TODO: Skip backup configuration if the managed clusters under test is client clusters
        #  This configuration is already done for the base clusters and ACM hub while configuring RDR for base clusters.
        #  This should be updated for the client clusters
        # Create DPA when the RDR clusters are client clusters.
        if config.hci_client_exist():
            # The dr_cluster_relations is expected to have only 1 pair for deployment, else,
            # the first pair will be considered. This is mainly applicable for client cluster RDR pairs
            # in multiclient configuration where provider cluster contexts will also be present.
            dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
            if dr_cluster_relations:
                dr_cluster_names = dr_cluster_relations[0]
                cluster_configs = [
                    cluster
                    for cluster in config.clusters
                    if cluster.ENV_DATA["cluster_name"] in dr_cluster_names
                ]
                for cluster in cluster_configs:
                    with config.RunWithConfigContext(
                        cluster.MULTICLUSTER["multicluster_index"]
                    ):
                        logger.info("Creating Resource DataProtectionApplication")
                        exec_cmd(f"oc apply -f {constants.DPA_DISCOVERED_APPS_PATH}")
            return
        # Enable cluster backup on both ACMs
        for i in acm_indexes:
            config.switch_ctx(i)
            self.enable_cluster_backup()
        # Configuring s3 bucket
        # Get AWS credentials only if not using internal ODF bucket
        use_odf_bucket = self.should_use_odf_bucket()
        if not use_odf_bucket:
            self.meta_obj.get_meta_access_secret_keys()
            access_key = self.meta_obj.access_key
            secret_key = self.meta_obj.secret_key
        else:
            # Placeholder values for ODF - will be replaced by create_s3_bucket
            access_key = None
            secret_key = None

        # bucket name formed like '{acm_active_cluster}-{acm_passive_cluster}'
        self.meta_obj.bucket_name = self.build_bucket_name(acm_indexes)

        # create s3 bucket (AWS or ODF based on use_internal_s3 config)
        odf_credentials = self.create_s3_bucket(
            access_key,
            secret_key,
            self.meta_obj.bucket_name,
        )

        # Use ODF credentials if returned, otherwise use AWS credentials
        s3_endpoint = None
        if odf_credentials:
            bucket_name, endpoint, access_key, secret_key = odf_credentials
            self.meta_obj.bucket_name = bucket_name
            self.meta_obj.access_key = access_key
            self.meta_obj.secret_key = secret_key
            s3_endpoint = endpoint  # Store endpoint for DPA configuration

        self.create_generic_credentials(
            self.meta_obj.access_key, self.meta_obj.secret_key, acm_indexes
        )
        self.validate_secret_creation_oadp()
        # Reconfigure OADP on all ACM clusters
        for i in acm_indexes:
            config.switch_ctx(i)
            self.create_dpa(
                self.meta_obj.bucket_name,
                s3_endpoint=s3_endpoint if odf_credentials else None,
            )

        config.switch_acm_ctx()
        if config.ENV_DATA["platform"] == constants.IBMCLOUD_PLATFORM:
            apply_oadp_workaround(namespace=constants.ACM_HUB_BACKUP_NAMESPACE)
        # Only on the active hub enable managedserviceaccount-preview
        managed_clusters = get_non_acm_cluster_config()
        for cluster in managed_clusters:
            index = cluster.MULTICLUSTER["multicluster_index"]
            config.switch_ctx(index)
            logger.info("Creating Resource DataProtectionApplication")
            exec_cmd(f"oc apply -f {constants.DPA_DISCOVERED_APPS_PATH}")
        config.switch_acm_ctx()
        acm_version = get_acm_version()
        logger.info("Getting S3 Secret name from Ramen Config")
        secret_names = self.meta_obj.get_s3_secret_names()
        for secret_name in secret_names:
            logger.info(f"Validation Policy for resource v{secret_name}")
            self.validate_policy_compliance_status(
                resource_name=f"v{secret_name}",
                resource_namespace=constants.OPENSHIFT_OPERATORS,
                compliance_state=constants.ACM_POLICY_COMPLIANT,
            )

        if version.compare_versions(f"{acm_version} >= 2.10"):
            logger.info("Skipping Enabling Managed ServiceAccount")
        else:
            self.enable_managed_serviceaccount()

    @retry(ACMObservabilityNotEnabled, tries=10, delay=30)
    def check_observability_status(self):
        """
        Check observability status

        Raises:
             ACMObservabilityNotEnabled: if the cmd returns False, ACM observability is not enabled

        """

        acm_observability_readiness_status = bool(
            exec_cmd(
                "oc get MultiClusterObservability observability -o jsonpath='{.status.conditions[1].status}'"
            )
        )

        acm_observability_install_status = bool(
            exec_cmd(
                "oc get MultiClusterObservability observability -o jsonpath='{.status.conditions[0].status}'"
            )
        )

        if acm_observability_readiness_status and acm_observability_install_status:
            logger.info("ACM observability is successfully enabled")
        else:
            logger.error("ACM observability could not be enabled, re-trying...")
            raise ACMObservabilityNotEnabled

    def thanos_secret(self):
        """
        Create thanos secret yaml by using Noobaa/ODF bucket or AWS bucket

        If config.ENV_DATA.get('use_internal_s3') is True,
        it will use ODF ObjectBucketClaim from secondary site using the
        create_odf_bucket_and_get_credentials() helper function.
        Otherwise, it uses AWS S3 bucket (default behavior).
        """
        acm_indexes = get_all_acm_indexes()
        thanos_secret_data = templating.load_yaml(constants.THANOS_PATH)

        use_odf_bucket = self.should_use_odf_bucket()

        if use_odf_bucket:
            logger.info("Using ODF ObjectBucketClaim for Thanos storage")

            # Generate unique bucket name for Thanos
            thanos_bucket_name = f"thanos-bkt-int-{fauxfactory.gen_alpha(6).lower()}"

            # Use helper function to create OBC and get credentials
            bucket_name, endpoint, access_key, secret_key = (
                self.create_odf_bucket_and_get_credentials(thanos_bucket_name)
            )

            logger.info(
                f"Retrieved ODF bucket credentials for Thanos: {bucket_name} @ {endpoint}"
            )

        else:
            # Default AWS S3 bucket behavior
            logger.info("Using AWS S3 bucket for Thanos storage")
            self.meta_obj.get_meta_access_secret_keys()
            thanos_bucket_name = (
                f"dr-thanos-bucket-{config.clusters[0].ENV_DATA['cluster_name']}"
            )
            self.create_s3_bucket(
                self.meta_obj.access_key,
                self.meta_obj.secret_key,
                thanos_bucket_name,
            )
            bucket_name = thanos_bucket_name
            endpoint = "s3.amazonaws.com"
            access_key = self.meta_obj.access_key
            secret_key = self.meta_obj.secret_key

        # Configure thanos secret with the selected bucket
        logger.info(f"ACM indexes {acm_indexes}")
        navigate_thanos_yaml = thanos_secret_data["stringData"]["thanos.yaml"]
        navigate_thanos_yaml = yaml.safe_load(navigate_thanos_yaml)
        navigate_thanos_yaml["config"]["bucket"] = bucket_name
        navigate_thanos_yaml["config"]["endpoint"] = endpoint
        navigate_thanos_yaml["config"]["access_key"] = access_key
        navigate_thanos_yaml["config"]["secret_key"] = secret_key
        thanos_secret_data["stringData"]["thanos.yaml"] = yaml.dump(
            navigate_thanos_yaml
        )

        thanos_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="thanos", delete=False
        )
        templating.dump_data_to_temp_yaml(thanos_secret_data, thanos_data_yaml.name)

        logger.info(
            f"Creating thanos-object-storage secret with {'ODF' if use_odf_bucket else 'AWS'} bucket"
        )
        exec_cmd(f"oc create -f {thanos_data_yaml.name}")

    def enable_acm_observability(self):
        """
        Function to enable ACM observability for enabling DR monitoring dashboard for Regional DR on the RHACM console.

        """
        config.switch_acm_ctx()

        defaultstorageclass = get_default_storage_class()

        if not defaultstorageclass:
            logger.warning(
                "No default storage class found. Skipping ACM observability enablement."
            )
            return

        logger.info(f"Creating namespace {constants.ACM_OBSERVABILITY_NAMESPACE}")
        observability_namespace = OCP(
            kind=constants.NAMESPACE,
            resource_name=constants.ACM_OBSERVABILITY_NAMESPACE,
        )
        if not observability_namespace.is_exist():
            exec_cmd(f"oc create namespace {constants.ACM_OBSERVABILITY_NAMESPACE}")

        logger.info("Create thanos secret yaml")
        self.thanos_secret()

        logger.info(
            "Enabling ACM MultiClusterObservability for DR monitoring dashboard"
        )

        # load multiclusterobservability.yaml
        multiclusterobservability_yaml_data = templating.load_yaml(
            constants.MULTICLUSTEROBSERVABILITY_PATH
        )
        multiclusterobservability_yaml_data["spec"]["storageConfig"]["storageClass"] = (
            defaultstorageclass[0]
        )
        multiclusterobservability_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="multiclusterobservability", delete=False
        )
        templating.dump_data_to_temp_yaml(
            multiclusterobservability_yaml_data,
            multiclusterobservability_data_yaml.name,
        )

        exec_cmd(f"oc create -f {multiclusterobservability_data_yaml.name}")

        logger.info("Thanos secret created, checking observability status")
        self.check_observability_status()
        logger.info("Observability status check passed, thanos_secret() completed")

        # Ensure we're in ACM context after thanos_secret() completes
        # (in case context was switched during ODF bucket creation)
        config.switch_acm_ctx()
        logger.info("Switched to ACM context for configmap and namespace labeling")

        logger.info("Whitelist RBD metrics by creating configmap")
        exec_cmd(f"oc create -f {constants.OBSERVABILITYMETRICSCONFIGMAP_PATH}")

        logger.info(
            "Add label for cluster-monitoring needed to fire VolumeSyncronizationDelayAlert on the Hub cluster"
        )
        exec_cmd(
            "oc label namespace openshift-operators openshift.io/cluster-monitoring='true'"
        )


class MDRMultiClusterDROperatorsDeploy(MultiClusterDROperatorsDeploy):
    """
    A class for Metro-DR deployments
    """

    def __init__(self):
        super().__init__()

    def deploy(self):
        # We need multicluster orchestrator on both the active/passive ACM clusters
        acm_indexes = get_all_acm_indexes()
        for i in acm_indexes:
            config.switch_ctx(i)
            if self.check_mco_presence_and_version():
                continue
            if config.ENV_DATA.get("setup_fdf_catsrc_for_hub"):
                setup_fdf_catsrc_for_hub()
            self.deploy_dr_multicluster_orchestrator(
                use_fdf_catsrc=bool(config.ENV_DATA.get("setup_fdf_catsrc_for_hub"))
            )
            # Enable MCO console plugin
            enable_mco_console_plugin()
        # Configure mirror peer
        config.switch_acm_ctx()
        self.configure_mirror_peer()
        self.apply_custom_ramen_image()
        # Deploy dr policy
        self.deploy_dr_policy()
        if not config.is_provider_exist():
            update_volsync_channel()
        # Configure DRClusters for fencing automation
        configure_drcluster_for_fencing()

        # Enable cluster backup on both ACMs
        for i in acm_indexes:
            config.switch_ctx(i)
            self.enable_cluster_backup()
        # Configuring s3 bucket
        self.meta_obj.get_meta_access_secret_keys()
        # bucket name formed like '{acm_active_cluster}-{acm_passive_cluster}'
        self.meta_obj.bucket_name = self.build_bucket_name(acm_indexes)
        # create s3 bucket
        self.create_s3_bucket(
            self.meta_obj.access_key,
            self.meta_obj.secret_key,
            self.meta_obj.bucket_name,
        )
        self.create_generic_credentials(
            self.meta_obj.access_key, self.meta_obj.secret_key, acm_indexes
        )
        self.validate_secret_creation_oadp()
        # Reconfigure OADP on all ACM clusters
        old_ctx = config.cur_index
        for i in acm_indexes:
            config.switch_ctx(i)
            self.create_dpa(self.meta_obj.bucket_name)

        config.switch_acm_ctx()
        # Adding Ca Cert
        self.add_cacert_ramen_configmap()
        # Only on the active hub enable managedserviceaccount-preview
        managed_clusters = get_non_acm_cluster_config()
        for cluster in managed_clusters:
            index = cluster.MULTICLUSTER["multicluster_index"]
            config.switch_ctx(index)
            logger.info("Creating Resource DataProtectionApplication")
            exec_cmd(f"oc apply -f {constants.DPA_DISCOVERED_APPS_PATH}")
        # Only on the active hub enable managedserviceaccount-preview
        config.switch_acm_ctx()
        acm_version = get_acm_version()
        logger.info("Getting S3 Secret name from Ramen Config")
        secret_names = self.meta_obj.get_s3_secret_names()
        for secret_name in secret_names:
            logger.info(f"Validation Policy for resource v{secret_name}")
            self.validate_policy_compliance_status(
                resource_name=f"v{secret_name}",
                resource_namespace=constants.OPENSHIFT_OPERATORS,
                compliance_state=constants.ACM_POLICY_COMPLIANT,
            )
        if version.compare_versions(f"{acm_version} >= 2.10"):
            logger.info("Skipping Enabling Managed ServiceAccount")
        else:
            self.enable_managed_serviceaccount()
        config.switch_ctx(old_ctx)

    def deploy_multicluster_orchestrator(self):
        super().deploy()

    def deploy_dr_policy(self):
        """
        Deploy dr policy with MDR perspective, only on active ACM
        """
        old_ctx = config.cur_index
        active_acm_index = get_active_acm_index()
        config.switch_ctx(active_acm_index)
        super().deploy_dr_policy()
        config.switch_ctx(old_ctx)


MULTICLUSTER_DR_MAP = {
    "regional-dr": RDRMultiClusterDROperatorsDeploy,
    "metro-dr": MDRMultiClusterDROperatorsDeploy,
}


def get_arbiter_location():
    """
    Get arbiter mon location for storage cluster
    """
    if config.DEPLOYMENT.get("arbiter_deployment") and not config.DEPLOYMENT.get(
        "arbiter_autodetect"
    ):
        return config.DEPLOYMENT.get("arbiter_zone")

    # below logic will autodetect arbiter_zone
    nodes = ocp.OCP(kind="node").get().get("items", [])

    worker_nodes_zones = {
        node["metadata"]["labels"].get(constants.ZONE_LABEL)
        for node in nodes
        if constants.WORKER_LABEL in node["metadata"]["labels"]
        and str(constants.OPERATOR_NODE_LABEL)[:-3] in node["metadata"]["labels"]
    }

    master_nodes_zones = {
        node["metadata"]["labels"].get(constants.ZONE_LABEL)
        for node in nodes
        if constants.MASTER_LABEL in node["metadata"]["labels"]
    }

    arbiter_locations = list(master_nodes_zones - worker_nodes_zones)

    if len(arbiter_locations) < 1:
        raise UnavailableResourceException(
            "Atleast 1 different zone required than storage nodes in master nodes to host arbiter mon"
        )

    return arbiter_locations[0]
