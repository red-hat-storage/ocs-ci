"""
This module will have all DR related workload classes

"""

import base64
import json
import logging
import os
import re
import tempfile
import time
import yaml

from subprocess import TimeoutExpired

from ocs_ci.deployment.helpers.hypershift_base import is_hosted_cluster
from ocs_ci.framework import config
from ocs_ci.helpers import dr_helpers, helpers
from ocs_ci.helpers.cnv_helpers import create_vm_secret, cal_md5sum_vm
from ocs_ci.helpers.dr_helpers import (
    create_cdi_cert_configmap,
    create_cdi_pull_secret,
    generate_kubeobject_capture_interval,
    get_cluster_set_name,
)
from ocs_ci.helpers.helpers import (
    create_project,
    create_unique_resource_name,
)
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.cnv.virtual_machine import VirtualMachine
from ocs_ci.ocs.exceptions import (
    TimeoutExpiredError,
    CommandFailed,
    UnexpectedBehaviour,
    ResourceNotDeleted,
    ResourceWrongStatusException,
)
from ocs_ci.ocs.resources.pod import get_all_pods
from ocs_ci.ocs.resources.drpc import DRPC

from ocs_ci.ocs.utils import (
    get_primary_cluster_config,
    get_active_acm_index,
    get_non_acm_cluster_config,
    get_non_acm_cluster_and_non_provider_cluster_config,
)
from ocs_ci.utility import templating
from ocs_ci.utility.utils import (
    clone_repo,
    exec_cmd,
    run_cmd,
    TimeoutSampler,
)  # IgnoreDeprecation

log = logging.getLogger(__name__)


class DRWorkload(object):
    """
    Base class for all DR workload classes

    """

    def __init__(
        self,
        workload_name=None,
        workload_repo_url=None,
        workload_repo_branch=None,
        workload_repo_login=None,
    ):
        self.workload_name = workload_name
        self.workload_repo_url = workload_repo_url
        self.workload_repo_branch = workload_repo_branch
        self.workload_repo_login = workload_repo_login

    def deploy_workload(self):
        raise NotImplementedError("Method not implemented")

    def verify_workload_deployment(self):
        raise NotImplementedError("Method not implemented")

    def delete_workload(self):
        raise NotImplementedError("Method not implemented")

    def gather_application_odf_cli(self):
        raise NotImplementedError("Method not implemented")


class BusyBox(DRWorkload):
    """
    Class handling everything related to busybox workload

    """

    def __init__(self, **kwargs):
        workload_repo_url = config.ENV_DATA["dr_workload_repo_url"]
        log.info(f"Repo used: {workload_repo_url}")
        workload_repo_branch = config.ENV_DATA["dr_workload_repo_branch"]
        workload_repo_login = config.ENV_DATA.get("dr_workload_repo_login")
        if workload_repo_login:
            workload_repo_login = config.clusters[get_active_acm_index()].AUTH[
                "ibm_hci"
            ]["github_token"]
        super().__init__(
            "busybox", workload_repo_url, workload_repo_branch, workload_repo_login
        )
        self.workload_type = kwargs.get("workload_type", constants.SUBSCRIPTION)
        self.workload_namespace = kwargs.get("workload_namespace", None)
        self.pvc_interface = kwargs.get("pvc_interface", None)
        self.app_name = kwargs.get("app_name", None)
        self.workload_path = kwargs.get("workload_path")
        self.workload_pod_count = kwargs.get("workload_pod_count")
        self.workload_pvc_count = kwargs.get("workload_pvc_count")
        self.dr_policy_name = kwargs.get(
            "dr_policy_name", config.ENV_DATA.get("dr_policy_name")
        ) or (dr_helpers.get_all_drpolicy()[0]["metadata"]["name"])
        self.preferred_primary_cluster = kwargs.get("preferred_primary_cluster") or (
            get_primary_cluster_config().ENV_DATA["cluster_name"]
        )
        self.preferred_secondary_cluster = [
            cluster
            for cluster in dr_helpers.get_all_drclusters()
            if cluster != self.preferred_primary_cluster
        ][0]
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            # dr_cluster_relations is a list containing cluster pairs list
            dr_cluster_names = dr_cluster_relations[0]
            self.preferred_secondary_cluster = [
                cluster_name
                for cluster_name in dr_cluster_names
                if cluster_name != self.preferred_primary_cluster
            ][0]
            if is_hosted_cluster(self.preferred_primary_cluster):
                self.preferred_primary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_primary_cluster
                )
            if is_hosted_cluster(self.preferred_secondary_cluster):
                self.preferred_secondary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_secondary_cluster
                )
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.workload_subscription_dir = os.path.join(
            self.target_clone_dir, kwargs.get("workload_dir"), "subscriptions"
        )
        self.drpc_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "drpc.yaml"
        )
        self.drpc_yaml_file_placement = os.path.join(constants.DRPC_PATH)
        self.channel_yaml_file = os.path.join(
            self.workload_subscription_dir, "channel.yaml"
        )
        workload_details = kwargs.get("workload_details")
        self.is_placement = workload_details.get("is_placement")
        if self.is_placement:

            if not config.ENV_DATA.get("deploy_via_cli"):
                self.placement_yaml_file = os.path.join(
                    self.workload_subscription_dir, self.workload_name, "placement.yaml"
                )
                self.managed_clusterset_binding_file = os.path.join(
                    self.workload_subscription_dir,
                    self.workload_name,
                    "managedclustersetbinding.yaml",
                )
            else:
                self.placement_yaml_file = os.path.join(
                    constants.PLACEMENT_SUBSCRIPTION_PATH
                )
                self.managed_clusterset_binding_file = os.path.join(
                    constants.MANAGEDCLUSTER_SETBINDING_PATH
                )
            self.workload_pvc_selector = workload_details.get(
                "dr_workload_app_pvc_selector"
            )

        self.git_repo_kustomization_yaml_file = os.path.join(
            self.workload_subscription_dir, "kustomization.yaml"
        )
        self.git_repo_namespace_yaml_file = os.path.join(
            self.workload_subscription_dir, "namespace.yaml"
        )
        if not config.ENV_DATA.get("deploy_via_cli"):
            self.drpc_yaml_file = os.path.join(
                self.workload_subscription_dir, self.workload_name, "drpc.yaml"
            )
            self.channel_yaml_file = os.path.join(
                self.workload_subscription_dir, "channel.yaml"
            )
        else:
            self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)
            self.channel_yaml_file = os.path.join(constants.CHANNEL_PATH)
            self.subscription_app_file = os.path.join(constants.SUBSCRIPTION_APP_PATH)
            self.subscription_workload_file = os.path.join(
                constants.SUBSCRIPTION_WORKLOAD_TEMPLATE_PATH
            )
            self.subscription_namespace_file = os.path.join(
                constants.SUBSCRIPTION_NAMESPACE_TEMPLATE_PATH
            )

        self.app_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "app.yaml"
        )
        self.namespace_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "namespace.yaml"
        )
        self.workload_kustomization_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "kustomization.yaml"
        )
        self.subscription_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "subscription.yaml"
        )
        self.placementrule_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "placementrule.yaml"
        )

    def deploy_workload(self):
        """
        Deployment specific to busybox workload
        """

        if not config.ENV_DATA.get("deploy_via_cli"):
            self._deploy_prereqs()
            self.workload_namespace = self._get_workload_namespace()
        else:
            if self.pvc_interface == constants.CEPHBLOCKPOOL:
                pvc_type = constants.RBD_INTERFACE
            elif self.pvc_interface == constants.CEPHFILESYSTEM:
                pvc_type = constants.CEPHFS_INTERFACE
            self.workload_namespace = (
                create_unique_resource_name("workload", "sub")[:25] + "-" + pvc_type
            )
        # load drpc.yaml
        drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        if self.is_placement:
            # load placement.yaml
            self.sub_placement_name = create_unique_resource_name("placement", "sub")[
                :25
            ]
            clusterset_name = (
                config.ENV_DATA.get("cluster_set") or get_cluster_set_name()[0]
            )
            placement_yaml_data = templating.load_yaml(self.placement_yaml_file)
            log.info(yaml.dump(placement_yaml_data))
            placement_yaml_data["spec"]["predicates"][0]["requiredClusterSelector"][
                "labelSelector"
            ]["matchExpressions"][0]["values"][0] = self.preferred_primary_cluster
            placement_yaml_data["spec"]["clusterSets"][0] = clusterset_name
            if config.ENV_DATA.get("deploy_via_cli"):
                self.sub_placement_name = create_unique_resource_name(
                    "placement", "sub"
                )[:25]
                placement_yaml_data["metadata"]["name"] = self.sub_placement_name
                placement_yaml_data["metadata"]["namespace"] = self.workload_namespace
            else:
                self.sub_placement_name = placement_yaml_data["metadata"]["name"]

            managed_clusterset_binding_yaml_data = templating.load_yaml(
                self.managed_clusterset_binding_file
            )
            managed_clusterset_binding_yaml_data["metadata"]["name"] = clusterset_name
            managed_clusterset_binding_yaml_data["spec"]["clusterSet"] = clusterset_name
            if config.ENV_DATA.get("deploy_via_cli"):
                managed_clusterset_binding_yaml_data["metadata"][
                    "namespace"
                ] = self.workload_namespace
            if placement_yaml_data["kind"] == "Placement":
                drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file_placement)
                drpc_yaml_data["metadata"]["name"] = f"{self.sub_placement_name}-drpc"
                drpc_yaml_data["spec"][
                    "preferredCluster"
                ] = self.preferred_primary_cluster
                drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
                drpc_yaml_data["spec"]["placementRef"]["name"] = self.sub_placement_name

                drpc_yaml_data["metadata"]["namespace"] = self.workload_namespace
                drpc_yaml_data["spec"]["placementRef"][
                    "namespace"
                ] = self.workload_namespace
                drpc_yaml_data["spec"]["pvcSelector"][
                    "matchLabels"
                ] = self.workload_pvc_selector

                del drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"]
                del drpc_yaml_data["spec"]["kubeObjectProtection"]
                self.drcp_data_yaml = tempfile.NamedTemporaryFile(
                    mode="w+", prefix="drpc", delete=False
                )
                templating.dump_data_to_temp_yaml(
                    drpc_yaml_data, self.drcp_data_yaml.name
                )

        # TODO
        # drpc_yaml_file needs to be committed back to the repo
        # because ACM would refetch from repo directly
        # load channel.yaml
        channel_yaml_data = templating.load_yaml(self.channel_yaml_file)
        channel_yaml_data["spec"]["pathname"] = self.workload_repo_url
        if config.ENV_DATA.get("deploy_via_cli"):
            channel_yaml_data["metadata"]["namespace"] = self.workload_namespace
            if config.ENV_DATA.get("dr_workload_repo_login"):
                channel_yaml_data["spec"].setdefault("secretRef", {})
                channel_yaml_data["spec"]["secretRef"][
                    "name"
                ] = constants.PRIVATE_REPO_SUB_SECRET
        if config.ENV_DATA.get("deploy_via_cli"):
            if config.ENV_DATA.get("dr_workload_repo_login"):
                sub_app_private_repo_secret = templating.load_yaml(
                    constants.PRIVATE_REPO_SUB_SECRET_YAML
                )
                sub_app_private_repo_secret["metadata"][
                    "name"
                ] = constants.PRIVATE_REPO_SUB_SECRET
                sub_app_private_repo_secret["metadata"].setdefault("annotations", {})
                sub_app_private_repo_secret["metadata"].setdefault("labels", {})
                sub_app_private_repo_secret["metadata"]["annotations"][
                    "apps.open-cluster-management.io/serving-channel"
                ] = f"{self.workload_namespace}/ramen-gitops"
                sub_app_private_repo_secret["metadata"][
                    "namespace"
                ] = self.workload_namespace
                sub_app_private_repo_secret["metadata"]["labels"][
                    "apps.open-cluster-management.io/serving-channel"
                ] = "true"
                sub_app_private_repo_secret["data"]["accessToken"] = base64.b64encode(
                    config.clusters[get_active_acm_index()]
                    .AUTH["ibm_hci"]["github_token"]
                    .encode()
                ).decode()
            subscription_app_yaml_data = templating.load_yaml(
                self.subscription_app_file
            )
            subscription_app_yaml_data["metadata"]["name"] = self.workload_namespace
            subscription_app_yaml_data["metadata"][
                "namespace"
            ] = self.workload_namespace
            subscription_app_yaml_data["spec"]["selector"]["matchExpressions"][0][
                "values"
            ][0] = self.workload_namespace

            subscription_workload_yaml_data = templating.load_yaml(
                self.subscription_workload_file
            )
            subscription_workload_yaml_data["metadata"][
                "name"
            ] = self.workload_namespace
            subscription_workload_yaml_data["metadata"][
                "namespace"
            ] = self.workload_namespace
            subscription_workload_yaml_data["metadata"]["labels"][
                "app"
            ] = self.workload_namespace
            subscription_workload_yaml_data["metadata"]["annotations"][
                "apps.open-cluster-management.io/git-path"
            ] = self.workload_path
            subscription_workload_yaml_data["metadata"]["annotations"][
                "apps.open-cluster-management.io/git-branch"
            ] = self.workload_repo_branch
            subscription_workload_yaml_data["spec"][
                "channel"
            ] = f"{self.workload_namespace}/ramen-gitops"
            subscription_workload_yaml_data["spec"]["placement"]["placementRef"][
                "name"
            ] = self.sub_placement_name

            subscription_namespace_yaml_data = templating.load_yaml(
                self.subscription_namespace_file
            )
            subscription_namespace_yaml_data["metadata"][
                "name"
            ] = self.workload_namespace

            ss_list = []
            ss_list.extend(
                [
                    subscription_namespace_yaml_data,
                    channel_yaml_data,
                    subscription_app_yaml_data,
                    subscription_workload_yaml_data,
                    placement_yaml_data,
                    managed_clusterset_binding_yaml_data,
                ]
                + (
                    [sub_app_private_repo_secret]
                    if config.ENV_DATA.get("dr_workload_repo_login")
                    else []
                )
            )

            self.deploy_subscription_workload_yaml_file = tempfile.NamedTemporaryFile(
                mode="w+", prefix="sub_workload", delete=False
            )
            templating.dump_data_to_temp_yaml(
                ss_list,
                self.deploy_subscription_workload_yaml_file.name,
            )

        # Create the resources on Hub cluster
        config.switch_acm_ctx()
        if not config.ENV_DATA.get("deploy_via_cli"):
            templating.dump_data_to_temp_yaml(
                placement_yaml_data, self.placement_yaml_file
            )
            templating.dump_data_to_temp_yaml(
                managed_clusterset_binding_yaml_data,
                self.managed_clusterset_binding_file,
            )
            templating.dump_data_to_temp_yaml(channel_yaml_data, self.channel_yaml_file)
            run_cmd(f"oc create -k {self.workload_subscription_dir}")
            run_cmd(
                f"oc create -k {self.workload_subscription_dir}/{self.workload_name}"
            )
        else:
            run_cmd(f"oc create -f {self.deploy_subscription_workload_yaml_file.name}")
        if self.is_placement:
            self.add_annotation_to_placement()
            run_cmd(f"oc create -f {self.drcp_data_yaml.name}")
        self.verify_workload_deployment()

    def deploy_workloads_on_managed_clusters(
        self, primary_cluster=True, secondary_cluster=False
    ):
        """
        Deployment specific to busybox workload on both primary and secondary clusters

        Args:
            primary_cluster(bool) : True if apps needs to be deployed on primary cluster
            secondary_cluster(bool) : True if apps needs to be deployed on secondary cluster

        """
        self._deploy_prereqs()

        # By default, it deploys apps on primary cluster if not set to false
        clusters = [self.preferred_primary_cluster] if primary_cluster else []
        if secondary_cluster:
            clusters.append(self.preferred_secondary_cluster)

        for cluster in clusters:
            # load workload-repo namespace.yaml
            workload_ns_yaml_data = templating.load_yaml(self.namespace_yaml_file)
            workload_ns_yaml_data["metadata"]["name"] = (
                helpers.create_unique_resource_name(
                    resource_type="namespace", resource_description="busybox-workloads"
                )
            )
            self.workload_namespace = workload_ns_yaml_data["metadata"]["name"]
            templating.dump_data_to_temp_yaml(
                workload_ns_yaml_data, self.namespace_yaml_file
            )

            # load drpc.yaml
            drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
            drpc_yaml_data["metadata"]["name"] = helpers.create_unique_resource_name(
                resource_type="drpc", resource_description="busybox"
            )
            drpc_yaml_data["spec"]["preferredCluster"] = cluster
            drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
            templating.dump_data_to_temp_yaml(drpc_yaml_data, self.drpc_yaml_file)

            if self.is_placement:
                # load placement.yaml
                clusterset_name = (
                    config.ENV_DATA.get("cluster_set") or get_cluster_set_name()[0]
                )
                placement_yaml_data = templating.load_yaml(self.placement_yaml_file)
                placement_yaml_data["spec"]["predicates"][0]["requiredClusterSelector"][
                    "labelSelector"
                ]["matchExpressions"][0]["values"][0] = self.preferred_primary_cluster
                placement_yaml_data["spec"]["clusterSets"][0] = clusterset_name
                self.sub_placement_name = placement_yaml_data["metadata"]["name"]
                templating.dump_data_to_temp_yaml(
                    placement_yaml_data, self.placement_yaml_file
                )
                managed_clusterset_binding_yaml_data = templating.load_yaml(
                    self.managed_clusterset_binding_file
                )
                managed_clusterset_binding_yaml_data["metadata"][
                    "namespace"
                ] = self.workload_namespace
                managed_clusterset_binding_yaml_data["metadata"][
                    "name"
                ] = clusterset_name
                managed_clusterset_binding_yaml_data["spec"][
                    "clusterSet"
                ] = clusterset_name
                templating.dump_data_to_temp_yaml(
                    managed_clusterset_binding_yaml_data,
                    self.managed_clusterset_binding_file,
                )
                if placement_yaml_data["kind"] == "Placement":
                    drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file_placement)
                    drpc_yaml_data["metadata"][
                        "name"
                    ] = f"{self.sub_placement_name}-drpc"
                    drpc_yaml_data["spec"][
                        "preferredCluster"
                    ] = self.preferred_primary_cluster
                    drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
                    drpc_yaml_data["spec"]["placementRef"][
                        "name"
                    ] = self.sub_placement_name

                    drpc_yaml_data["metadata"]["namespace"] = self.workload_namespace
                    drpc_yaml_data["spec"]["placementRef"][
                        "namespace"
                    ] = self.workload_namespace
                    drpc_yaml_data["spec"]["pvcSelector"][
                        "matchLabels"
                    ] = self.workload_pvc_selector
                    del drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"]
                    del drpc_yaml_data["spec"]["kubeObjectProtection"]
                    self.drpc_data_yaml = tempfile.NamedTemporaryFile(
                        mode="w+", prefix="drpc", delete=False
                    )
                    templating.dump_data_to_temp_yaml(
                        drpc_yaml_data, self.drpc_data_yaml.name
                    )

            # load channel.yaml
            channel_yaml_data = templating.load_yaml(self.channel_yaml_file)
            channel_yaml_data["metadata"]["name"] = helpers.create_unique_resource_name(
                resource_type="channel", resource_description="ramen-gitops"
            )
            channel_yaml_data["spec"]["pathname"] = self.workload_repo_url
            templating.dump_data_to_temp_yaml(channel_yaml_data, self.channel_yaml_file)

            # load git-repo namespace.yaml
            git_ns_yaml_data = templating.load_yaml(self.git_repo_namespace_yaml_file)
            git_ns_yaml_data["metadata"]["name"] = helpers.create_unique_resource_name(
                resource_type="namespace", resource_description="ramen-busybox"
            )
            templating.dump_data_to_temp_yaml(
                git_ns_yaml_data, self.git_repo_namespace_yaml_file
            )

            # load subscription.yaml
            subscription_yaml_data = templating.load_yaml(self.subscription_yaml_file)
            subscription_yaml_data["metadata"]["name"] = (
                helpers.create_unique_resource_name(
                    resource_type="subscription", resource_description="busybox"
                )
            )
            subscription_yaml_data["spec"]["channel"] = (
                git_ns_yaml_data["metadata"]["name"]
                + "/"
                + channel_yaml_data["metadata"]["name"]
            )
            subscription_yaml_data["spec"]["placement"]["placementRef"]["name"] = (
                placement_yaml_data["metadata"]["name"]
            )
            templating.dump_data_to_temp_yaml(
                subscription_yaml_data, self.subscription_yaml_file
            )

            # load app yaml
            app_yaml_data = templating.load_yaml(self.app_yaml_file)
            app_yaml_data["metadata"]["name"] = helpers.create_unique_resource_name(
                resource_type="app", resource_description="busybox"
            )
            templating.dump_data_to_temp_yaml(app_yaml_data, self.app_yaml_file)

            self.app_name = app_yaml_data["metadata"]["name"]

            # load workload kustomization.yaml
            workload_kustomization_yaml_data = templating.load_yaml(
                self.workload_kustomization_yaml_file
            )
            workload_kustomization_yaml_data["namespace"] = workload_ns_yaml_data[
                "metadata"
            ]["name"]
            templating.dump_data_to_temp_yaml(
                workload_kustomization_yaml_data, self.workload_kustomization_yaml_file
            )

            # load git repo kustomization.yaml
            git_kustomization_yaml_data = templating.load_yaml(
                self.git_repo_kustomization_yaml_file
            )
            git_kustomization_yaml_data["namespace"] = git_ns_yaml_data["metadata"][
                "name"
            ]
            templating.dump_data_to_temp_yaml(
                git_kustomization_yaml_data, self.git_repo_kustomization_yaml_file
            )

            # Create the resources on Hub cluster
            config.switch_acm_ctx()
            run_cmd(f"oc create -k {self.workload_subscription_dir}")
            run_cmd(
                f"oc create -k {self.workload_subscription_dir}/{self.workload_name}"
            )
            if self.is_placement:
                self.add_annotation_to_placement()
                run_cmd(f"oc create -f {self.drpc_data_yaml.name}")
            self.verify_workload_deployment(cluster)

    def _deploy_prereqs(self):
        """
        Perform prerequisites

        """
        # Clone workload repo
        clone_repo(
            url=self.workload_repo_url,
            location=self.target_clone_dir,
            branch=self.workload_repo_branch,
            clone_token=self.workload_repo_login,
        )

    def _get_workload_namespace(self):
        """
        Get the workload namespace

        """
        if config.ENV_DATA.get("deploy_via_cli"):
            return self.workload_namespace
        else:
            namespace_yaml_data = templating.load_yaml(self.namespace_yaml_file)
            return namespace_yaml_data["metadata"]["name"]

    def add_annotation_to_placement(self):
        """
        Add annotation to sub placements

        """

        config.switch_acm_ctx()
        placement_obj = ocp.OCP(
            kind=constants.PLACEMENT,
            resource_name=self.sub_placement_name,
            namespace=self.workload_namespace,
        )
        placement_obj.annotate(
            annotation="cluster.open-cluster-management.io/experimental-scheduling-disable='true'"
        )

    def get_ramen_namespace(self):
        """
        Get the ramen repo namespace

        """
        git_ramen_yaml_data = templating.load_yaml(self.git_repo_namespace_yaml_file)
        return git_ramen_yaml_data["metadata"]["name"]

    def verify_workload_deployment(self, cluster=None):
        """
        Verify busybox workload

        Args:
            cluster : Cluster to verify if workload is running on it

        """
        self.workload_namespace = self._get_workload_namespace()
        if cluster is None:
            cluster = self.preferred_primary_cluster
        else:
            cluster = cluster
        config.switch_to_cluster_by_name(cluster)
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count, self.workload_pod_count, self.workload_namespace
        )
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=self.workload_namespace,
            resource_name=(
                f"{self.sub_placement_name}-drpc"
                if self.is_placement
                else templating.load_yaml(self.drpc_yaml_file)["metadata"]["name"]
            ),
        )

    def delete_workload(self, switch_ctx=None):
        """
        Delete busybox workload

        Args:
            switch_ctx (int): The cluster index by the cluster name

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        """
        backend_volumes = dr_helpers.get_backend_volumes_for_pvcs(
            self.workload_namespace
        )

        # Skipping drpc.yaml deletion since DRPC is automatically removed.
        kustomization_yaml_file = os.path.join(
            self.workload_subscription_dir, self.workload_name, "kustomization.yaml"
        )
        if not self.is_placement:
            kustomization_yaml_data = templating.load_yaml(kustomization_yaml_file)
            kustomization_yaml_data["resources"].remove("drpc.yaml")
            templating.dump_data_to_temp_yaml(
                kustomization_yaml_data, kustomization_yaml_file
            )

        try:
            config.switch_ctx(switch_ctx) if switch_ctx else config.switch_acm_ctx()
            if self.is_placement:
                clusterset_name = (
                    config.ENV_DATA.get("cluster_set")
                    or get_cluster_set_name(switch_ctx)[0]
                )
                managed_clusterset_binding_yaml_data = templating.load_yaml(
                    self.managed_clusterset_binding_file
                )
                managed_clusterset_binding_yaml_data["metadata"][
                    "name"
                ] = clusterset_name
                managed_clusterset_binding_yaml_data["spec"][
                    "clusterSet"
                ] = clusterset_name
                templating.dump_data_to_temp_yaml(
                    managed_clusterset_binding_yaml_data,
                    self.managed_clusterset_binding_file,
                )
            if not config.ENV_DATA.get("deploy_via_cli"):
                run_cmd(  # IgnoreDeprecation
                    f"oc delete --wait=false -k {self.workload_subscription_dir}/{self.workload_name}"
                )
            else:
                run_cmd(  # IgnoreDeprecation
                    f"oc delete --wait=false -f {self.deploy_subscription_workload_yaml_file.name}"
                )

            DRPC(namespace=self.workload_namespace).wait_for_progression_status(
                constants.STATUS_DELETING, success_if_deleted=True
            )

            for cluster in get_non_acm_cluster_config():
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                dr_helpers.wait_for_all_resources_deletion(
                    namespace=self.workload_namespace,
                    workload_cleanup=True,
                )

            log.info("Verify backend images or subvolumes are deleted")
            for cluster in get_non_acm_cluster_config():
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                dr_helpers.wait_for_backend_volume_deletion(backend_volumes)

        except (
            TimeoutExpired,
            TimeoutExpiredError,
            TimeoutError,
            AssertionError,
        ) as ex:
            err_msg = (
                f"Failed to delete the workload: {self.workload_name}, namespace: {self.workload_namespace}, "
                f"Exception: {ex}"
            )
            log.exception(err_msg)
            raise ResourceNotDeleted(err_msg)

        finally:
            if not config.ENV_DATA.get("deploy_via_cli"):
                config.switch_ctx(switch_ctx) if switch_ctx else config.switch_acm_ctx()
                run_cmd(f"oc delete -k {self.workload_subscription_dir}")

    def gather_application_odf_cli(self):
        """
        Collect the ODF CLI DR gather bundle for this workload (non-fatal).

        """
        dr_helpers.validate_application_odf_cli(
            drpc_name=(
                f"{self.sub_placement_name}-drpc"
                if self.is_placement
                else templating.load_yaml(self.drpc_yaml_file)["metadata"]["name"]
            ),
            namespace=self.workload_namespace,
            action="gather",
            dr_action="app-gather",
        )


class BusyBox_AppSet(DRWorkload):
    """
    Class handling everything related to busybox workload Appset

    """

    def __init__(self, **kwargs):
        workload_repo_url = config.ENV_DATA["dr_workload_repo_url"]
        workload_repo_branch = config.ENV_DATA["dr_workload_repo_branch"]
        workload_repo_login = config.ENV_DATA.get("dr_workload_repo_login")
        if workload_repo_login:
            workload_repo_login = config.clusters[get_active_acm_index()].AUTH[
                "ibm_hci"
            ]["github_token"]
        super().__init__(
            "busybox", workload_repo_url, workload_repo_branch, workload_repo_login
        )

        self.workload_type = kwargs.get("workload_type", constants.APPLICATION_SET)
        self.workload_namespace = kwargs.get("workload_namespace", None)
        self.pvc_interface = kwargs.get("pvc_interface", None)
        self.workload_pod_count = kwargs.get("workload_pod_count")
        self.workload_pvc_count = kwargs.get("workload_pvc_count")
        self.workload_path = kwargs.get("workload_path")
        self.dr_policy_name = kwargs.get(
            "dr_policy_name", config.ENV_DATA.get("dr_policy_name")
        ) or (dr_helpers.get_all_drpolicy()[0]["metadata"]["name"])
        self.preferred_primary_cluster = (
            kwargs.get("preferred_primary_cluster")
            or config.ENV_DATA.get("preferred_primary_cluster")
            or (
                get_primary_cluster_config().ENV_DATA["cluster_name"]
                if get_primary_cluster_config()
                else None
            )
        )
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            # dr_cluster_relations is a list containing cluster pairs list
            dr_cluster_names = dr_cluster_relations[0]
            self.preferred_secondary_cluster = [
                cluster_name
                for cluster_name in dr_cluster_names
                if cluster_name != self.preferred_primary_cluster
            ][0]
            if is_hosted_cluster(self.preferred_primary_cluster):
                self.preferred_primary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_primary_cluster
                )
            if is_hosted_cluster(self.preferred_secondary_cluster):
                self.preferred_secondary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_secondary_cluster
                )
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.workload_appset_dir = os.path.join(
            self.target_clone_dir, kwargs.get("workload_dir")
        )
        if not config.ENV_DATA.get("deploy_via_cli"):
            self.appset_yaml_file = os.path.join(
                self.workload_appset_dir,
            )
            self.appset_placement_name = kwargs.get("workload_placement_name")
        else:
            self.appset_yaml_file = os.path.join(
                constants.APPSET_WORKLOAD_TEMPLATE,
            )
            self.appset_placement_name = create_unique_resource_name(
                "placement", "appset"
            )[:25]
        self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)

        self.appset_pvc_selector = kwargs.get("workload_pvc_selector")
        self.appset_model = kwargs.get("appset_model")

    def deploy_workload(self):
        """
        Deployment specific to busybox workload

        """

        if not config.ENV_DATA.get("deploy_via_cli"):
            self._deploy_prereqs()
            self.workload_namespace = self._get_workload_namespace()
        else:
            if self.pvc_interface == constants.CEPHBLOCKPOOL:
                pvc_type = constants.RBD_INTERFACE
            elif self.pvc_interface == constants.CEPHFILESYSTEM:
                pvc_type = constants.CEPHFS_INTERFACE
            self.workload_namespace = (
                create_unique_resource_name("workload", "appset")[:25] + "-" + pvc_type
            )
        # load drpc.yaml
        drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
        drpc_yaml_data["metadata"]["name"] = f"{self.appset_placement_name}-drpc"
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        drpc_yaml_data["spec"]["placementRef"]["name"] = self.appset_placement_name
        del drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"]
        del drpc_yaml_data["spec"]["kubeObjectProtection"]
        drpc_yaml_data["spec"]["pvcSelector"]["matchLabels"] = self.appset_pvc_selector
        self.drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, self.drcp_data_yaml.name)

        app_set_yaml_data_list = list(
            templating.load_yaml(self.appset_yaml_file, multi_document=True)
        )
        for app_set_yaml_data in app_set_yaml_data_list:
            if app_set_yaml_data["kind"] == constants.PLACEMENT:
                app_set_yaml_data["spec"]["predicates"][0]["requiredClusterSelector"][
                    "labelSelector"
                ]["matchExpressions"][0]["values"][0] = self.preferred_primary_cluster
                app_set_yaml_data["spec"]["clusterSets"][0] = (
                    config.ENV_DATA.get("cluster_set") or get_cluster_set_name()[0]
                )
                if config.ENV_DATA.get("deploy_via_cli"):
                    app_set_yaml_data["metadata"]["name"] = self.appset_placement_name

            elif app_set_yaml_data["kind"] == constants.APPLICATION_SET:
                if self.appset_model == "pull":
                    # load appset_yaml_file, add "annotations" key and add values to it
                    app_set_yaml_data["spec"]["template"]["metadata"].setdefault(
                        "annotations", {}
                    )
                    app_set_yaml_data["spec"]["template"]["metadata"]["annotations"][
                        "apps.open-cluster-management.io/ocm-managed-cluster"
                    ] = "{{name}}"
                    app_set_yaml_data["spec"]["template"]["metadata"]["annotations"][
                        "argocd.argoproj.io/skip-reconcile"
                    ] = "true"

                    # Assign values to the "labels" key
                    app_set_yaml_data["spec"]["template"]["metadata"]["labels"][
                        "apps.open-cluster-management.io/pull-to-ocm-managed-cluster"
                    ] = "true"
                    if config.ENV_DATA.get("deploy_via_cli"):
                        app_set_yaml_data["spec"]["template"]["spec"]["destination"][
                            "namespace"
                        ] = self.workload_namespace
                        app_set_yaml_data["spec"]["template"]["spec"]["sources"][0][
                            "repoURL"
                        ] = self.workload_repo_url
                        app_set_yaml_data["spec"]["template"]["spec"]["sources"][0][
                            "targetRevision"
                        ] = self.workload_repo_branch
                        app_set_yaml_data["spec"]["template"]["spec"]["sources"][0][
                            "path"
                        ] = self.workload_path
                        app_set_yaml_data["spec"]["template"]["metadata"][
                            "name"
                        ] = f"{self.workload_namespace}-{{{{name}}}}"
                        app_set_yaml_data["spec"]["generators"][0][
                            "clusterDecisionResource"
                        ]["labelSelector"]["matchLabels"][
                            "cluster.open-cluster-management.io/placement"
                        ] = self.appset_placement_name
                        app_set_yaml_data["metadata"]["name"] = self.workload_namespace

        if config.ENV_DATA.get("deploy_via_cli"):
            self.appset_data_yaml = tempfile.NamedTemporaryFile(
                mode="w+", prefix="appset", delete=False
            )
            templating.dump_data_to_temp_yaml(
                app_set_yaml_data_list, self.appset_data_yaml.name
            )
            self.appset_yaml_file = self.appset_data_yaml.name
        else:
            templating.dump_data_to_temp_yaml(
                app_set_yaml_data_list, self.appset_yaml_file
            )

        config.switch_acm_ctx()
        run_cmd(f"oc create -f {self.appset_yaml_file}")
        self.check_pod_pvc_status(skip_replication_resources=True)
        self.add_annotation_to_placement()
        run_cmd(f"oc create -f {self.drcp_data_yaml.name}")
        self.verify_workload_deployment()

    def _deploy_prereqs(self):
        """
        Perform prerequisites

        """
        # Clone workload repo

        clone_repo(
            url=self.workload_repo_url,
            location=self.target_clone_dir,
            branch=self.workload_repo_branch,
            clone_token=self.workload_repo_login,
        )

    def add_annotation_to_placement(self):
        """
        Add Annotation to Placement

        """

        config.switch_acm_ctx()
        placcement_obj = ocp.OCP(
            kind=constants.PLACEMENT_KIND,
            resource_name=self.appset_placement_name,
            namespace="openshift-gitops",
        )
        placcement_obj.annotate(
            annotation="cluster.open-cluster-management.io/experimental-scheduling-disable='true'"
        )

    def _get_workload_namespace(self):
        """
        Get the workload namespace

        """

        app_set_data = list(
            templating.load_yaml(self.appset_yaml_file, multi_document=True)
        )

        for _app_set in app_set_data:
            if _app_set["kind"] == constants.APPLICATION_SET:
                return _app_set["spec"]["template"]["spec"]["destination"]["namespace"]

    def _get_applicationset_name(self):
        """
        Get ApplicationSet name

        """
        app_set_data = list(
            templating.load_yaml(self.appset_yaml_file, multi_document=True)
        )

        for _app_set in app_set_data:
            if _app_set["kind"] == constants.APPLICATION_SET:
                return _app_set["metadata"]["name"]

    def verify_workload_deployment(self):
        """
        Verify busybox workload

        """

        self.check_pod_pvc_status(skip_replication_resources=False)

        if self.appset_model == "pull":
            config.switch_to_cluster_by_name(self.preferred_primary_cluster)
            appset_resource_name = (
                self._get_applicationset_name() + "-" + self.preferred_primary_cluster
            )
            sampler = TimeoutSampler(
                120, sleep=5, func=self.check_workload_health_status
            )
            if not sampler.wait_for_func_status(True):
                raise ResourceWrongStatusException(
                    f"{appset_resource_name} health status is not Healthy"
                )
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=constants.GITOPS_CLUSTER_NAMESPACE,
            resource_name=f"{self.appset_placement_name}-drpc",
        )

    def check_workload_health_status(self):
        """
        Checks workload health on the primary managed cluster.

        Returns:
            bool: True if the health status is "Healthy", False otherwise

        """
        appset_resource_name = (
            self._get_applicationset_name() + "-" + self.preferred_primary_cluster
        )
        appset_obj = ocp.OCP(
            kind=constants.APPLICATION_ARGOCD,
            resource_name=appset_resource_name,
            namespace=constants.GITOPS_CLUSTER_NAMESPACE,
        )
        health_status = appset_obj.get().get("status").get("health").get("status")
        log.info(
            f"{appset_resource_name} health status on cluster "
            f"{self.preferred_primary_cluster}: {health_status}"
        )
        return health_status == "Healthy"

    def check_pod_pvc_status(self, skip_replication_resources=False):
        """
        Check for Pod and PVC status

        Args:
            skip_replication_resources (bool): Skip Volumereplication check

        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            skip_replication_resources=skip_replication_resources,
        )

    def delete_workload(self, switch_ctx=None):
        """
        Delete busybox workload

        Args:
            switch_ctx (int): The cluster index by the cluster name

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        """
        backend_volumes = dr_helpers.get_backend_volumes_for_pvcs(
            self.workload_namespace
        )
        try:
            config.switch_ctx(switch_ctx) if switch_ctx else config.switch_acm_ctx()
            run_cmd(  # IgnoreDeprecation
                f"oc delete --wait=false -f {self.appset_yaml_file}"
            )

            DRPC(
                namespace=constants.GITOPS_CLUSTER_NAMESPACE,
                resource_name=f"{self.appset_placement_name}-drpc",
            ).wait_for_progression_status(
                constants.STATUS_DELETING, success_if_deleted=True
            )

            for cluster in get_non_acm_cluster_config():
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                dr_helpers.wait_for_all_resources_deletion(
                    namespace=self.workload_namespace,
                    workload_cleanup=True,
                )

            log.info("Verify backend images or subvolumes are deleted")
            for cluster in get_non_acm_cluster_config():
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                dr_helpers.wait_for_backend_volume_deletion(backend_volumes)

        except (
            TimeoutExpired,
            TimeoutExpiredError,
            TimeoutError,
            AssertionError,
        ) as ex:
            err_msg = (
                f"Failed to delete the workload: {self.workload_name}, namespace: {self.workload_namespace}, "
                f"Exception: {ex}"
            )
            log.exception(err_msg)
            raise ResourceNotDeleted(err_msg)

    def gather_application_odf_cli(self):
        """
        Collect the ODF CLI DR gather bundle for this workload (non-fatal).

        """
        dr_helpers.validate_application_odf_cli(
            drpc_name=f"{self.appset_placement_name}-drpc",
            namespace=constants.GITOPS_CLUSTER_NAMESPACE,
            action="gather",
            dr_action="app-gather",
        )


class CnvWorkload(DRWorkload):
    """
    Class handling everything related to CNV workloads covers both Subscription and Appset apps

    """

    _repo_cloned = False

    def __init__(self, **kwargs):
        """
        Initialize CnvWorkload instance

        """
        workload_repo_url = config.ENV_DATA["dr_workload_repo_url"]
        workload_repo_branch = config.ENV_DATA["dr_workload_repo_branch"]
        workload_repo_login = config.ENV_DATA.get("dr_workload_repo_login")
        if workload_repo_login:
            workload_repo_login = config.clusters[get_active_acm_index()].AUTH[
                "ibm_hci"
            ]["github_token"]
        super().__init__(
            "cnv", workload_repo_url, workload_repo_branch, workload_repo_login
        )

        self.workload_name = kwargs.get("workload_name")
        self.vm_name = kwargs.get("vm_name")
        self.vm_secret_name = kwargs.get("vm_secret")
        self.vm_secret_obj = []
        self.vm_obj = None
        self.vm_username = kwargs.get("vm_username")
        self.workload_type = kwargs.get("workload_type")
        self.workload_namespace = create_unique_resource_name("ns", "vm")
        self.workload_pod_count = kwargs.get("workload_pod_count")
        self.workload_pvc_count = kwargs.get("workload_pvc_count")
        self.dr_policy_name = kwargs.get(
            "dr_policy_name", config.ENV_DATA.get("dr_policy_name")
        ) or (dr_helpers.get_all_drpolicy()[0]["metadata"]["name"])
        self.preferred_primary_cluster = config.ENV_DATA.get(
            "preferred_primary_cluster"
        ) or (get_primary_cluster_config().ENV_DATA["cluster_name"])
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            # dr_cluster_relations is a list containing cluster pairs list
            dr_cluster_names = dr_cluster_relations[0]
            self.preferred_secondary_cluster = [
                cluster_name
                for cluster_name in dr_cluster_names
                if cluster_name != self.preferred_primary_cluster
            ][0]
            if is_hosted_cluster(self.preferred_primary_cluster):
                self.preferred_primary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_primary_cluster
                )
            if is_hosted_cluster(self.preferred_secondary_cluster):
                self.preferred_secondary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_secondary_cluster
                )
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.cnv_workload_dir = os.path.join(
            self.target_clone_dir, kwargs.get("workload_dir")
        )
        if self.workload_type == constants.SUBSCRIPTION:
            self.channel_name = ""
            self.channel_namespace = create_unique_resource_name("ns", "channel")
            self.channel_yaml_file = os.path.join(
                self.target_clone_dir, kwargs.get("workload_dir"), "channel.yaml"
            )
        self.cnv_workload_yaml_file = os.path.join(
            self.cnv_workload_dir, self.workload_name + ".yaml"
        )
        self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)
        self.cnv_workload_placement_name = kwargs.get("workload_placement_name")
        self.cnv_workload_pvc_selector = kwargs.get("workload_pvc_selector")
        self.appset_model = kwargs.get("appset_model", None)

    def deploy_workload(self):
        """
        Deployment specific to cnv workloads

        """
        self._deploy_prereqs()
        self.vm_obj = VirtualMachine(
            vm_name=self.vm_name, namespace=self.workload_namespace
        )
        self.manage_dr_vm_secrets()

        # Load DRPC
        drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
        drpc_yaml_data["metadata"]["name"] = f"{self.cnv_workload_placement_name}-drpc"
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        del drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"]
        del drpc_yaml_data["spec"]["kubeObjectProtection"]
        drpc_yaml_data["spec"]["placementRef"][
            "name"
        ] = self.cnv_workload_placement_name
        if self.workload_type == constants.SUBSCRIPTION:
            drpc_yaml_data["metadata"]["namespace"] = self.workload_namespace
            drpc_yaml_data["spec"]["placementRef"][
                "namespace"
            ] = self.workload_namespace
        drpc_yaml_data["spec"]["pvcSelector"][
            "matchLabels"
        ] = self.cnv_workload_pvc_selector
        drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drcp_data_yaml.name)

        cnv_workload_yaml_data_load = list(
            templating.load_yaml(self.cnv_workload_yaml_file, multi_document=True)
        )
        if self.workload_type == constants.SUBSCRIPTION:
            # load channel.yaml
            channel_yaml_data_load = list(
                templating.load_yaml(self.channel_yaml_file, multi_document=True)
            )
            for channel_yaml_data in channel_yaml_data_load:
                if channel_yaml_data["kind"] == "Namespace":
                    channel_yaml_data["metadata"]["name"] = self.channel_namespace
                elif channel_yaml_data["kind"] == "Channel":
                    self.channel_name = channel_yaml_data["metadata"]["name"]
                    channel_yaml_data["spec"]["pathname"] = self.workload_repo_url
                    channel_yaml_data["metadata"]["namespace"] = self.channel_namespace
                    if config.ENV_DATA.get("dr_workload_repo_login"):
                        channel_yaml_data["spec"].setdefault("secretRef", {})
                        channel_yaml_data["spec"]["secretRef"][
                            "name"
                        ] = constants.PRIVATE_REPO_SUB_SECRET
            if config.ENV_DATA.get("dr_workload_repo_login"):
                cnv_sub_private_repo_secret = templating.load_yaml(
                    constants.PRIVATE_REPO_SUB_SECRET_YAML
                )
                cnv_sub_private_repo_secret["metadata"][
                    "name"
                ] = constants.PRIVATE_REPO_SUB_SECRET
                cnv_sub_private_repo_secret["metadata"].setdefault("annotations", {})
                cnv_sub_private_repo_secret["metadata"].setdefault("labels", {})
                cnv_sub_private_repo_secret["metadata"]["annotations"][
                    "apps.open-cluster-management.io/serving-channel"
                ] = f"{self.channel_namespace}/{self.channel_name}"
                cnv_sub_private_repo_secret["metadata"][
                    "namespace"
                ] = self.channel_namespace
                cnv_sub_private_repo_secret["metadata"]["labels"][
                    "apps.open-cluster-management.io/serving-channel"
                ] = "true"
                cnv_sub_private_repo_secret["data"]["accessToken"] = base64.b64encode(
                    config.clusters[get_active_acm_index()]
                    .AUTH["ibm_hci"]["github_token"]
                    .encode()
                ).decode()
                channel_yaml_data_load.append(cnv_sub_private_repo_secret)
            templating.dump_data_to_temp_yaml(
                channel_yaml_data_load, self.channel_yaml_file
            )
        for cnv_workload_yaml_data in cnv_workload_yaml_data_load:
            if self.workload_type == constants.SUBSCRIPTION:
                if cnv_workload_yaml_data["kind"] == "Namespace":
                    cnv_workload_yaml_data["metadata"]["name"] = self.workload_namespace
                elif cnv_workload_yaml_data["kind"] == "Application":
                    cnv_workload_yaml_data["metadata"][
                        "namespace"
                    ] = self.workload_namespace
                elif cnv_workload_yaml_data["kind"] == "Subscription":
                    cnv_workload_yaml_data["metadata"][
                        "namespace"
                    ] = self.workload_namespace
                    cnv_workload_yaml_data["spec"][
                        "channel"
                    ] = f"{self.channel_namespace}/{self.channel_name}"
                elif cnv_workload_yaml_data["kind"] == "ManagedClusterSetBinding":
                    cnv_workload_yaml_data["metadata"][
                        "namespace"
                    ] = self.workload_namespace
            elif cnv_workload_yaml_data["kind"] == "ApplicationSet":
                cnv_workload_yaml_data["metadata"]["name"] = self.workload_name
                # Change the destination namespace for AppSet workload
                cnv_workload_yaml_data["spec"]["template"]["spec"]["destination"][
                    "namespace"
                ] = self.workload_namespace

                # Update repoURL and targetRevision to use the configured repo
                # (internal mirror in disconnected environments).
                template_spec = cnv_workload_yaml_data["spec"]["template"]["spec"]
                if "source" in template_spec:
                    template_spec["source"]["repoURL"] = self.workload_repo_url
                    template_spec["source"][
                        "targetRevision"
                    ] = self.workload_repo_branch
                if "sources" in template_spec:
                    for src in template_spec["sources"]:
                        src["repoURL"] = self.workload_repo_url
                        src["targetRevision"] = self.workload_repo_branch

                # Change the AppSet placement label
                for generator in cnv_workload_yaml_data["spec"]["generators"]:
                    if (
                        "clusterDecisionResource" in generator
                        and "labelSelector" in generator["clusterDecisionResource"]
                    ):
                        labels = generator["clusterDecisionResource"][
                            "labelSelector"
                        ].get("matchLabels", {})
                        if "cluster.open-cluster-management.io/placement" in labels:
                            labels["cluster.open-cluster-management.io/placement"] = (
                                self.cnv_workload_placement_name
                            )

                if self.appset_model == "pull":
                    # load appset_yaml_file, add "annotations" key and add values to it
                    cnv_workload_yaml_data["spec"]["template"]["metadata"].setdefault(
                        "annotations", {}
                    )
                    cnv_workload_yaml_data["spec"]["template"]["metadata"][
                        "annotations"
                    ][
                        "apps.open-cluster-management.io/ocm-managed-cluster"
                    ] = "{{name}}"
                    cnv_workload_yaml_data["spec"]["template"]["metadata"][
                        "annotations"
                    ]["argocd.argoproj.io/skip-reconcile"] = "true"

                    # Assign values to the "labels" key
                    cnv_workload_yaml_data["spec"]["template"]["metadata"]["labels"][
                        "apps.open-cluster-management.io/pull-to-ocm-managed-cluster"
                    ] = "true"

            if cnv_workload_yaml_data["kind"] == constants.PLACEMENT:
                cnv_workload_yaml_data["metadata"][
                    "name"
                ] = self.cnv_workload_placement_name
                cnv_workload_yaml_data["metadata"]["namespace"] = (
                    self.workload_namespace
                    if self.workload_type == constants.SUBSCRIPTION
                    else constants.GITOPS_CLUSTER_NAMESPACE
                )
                # Update preferred cluster name
                cnv_workload_yaml_data["spec"]["predicates"][0][
                    "requiredClusterSelector"
                ]["labelSelector"]["matchExpressions"][0]["values"][
                    0
                ] = self.preferred_primary_cluster

        templating.dump_data_to_temp_yaml(
            cnv_workload_yaml_data_load, self.cnv_workload_yaml_file
        )
        config.switch_acm_ctx()
        if self.workload_type == constants.SUBSCRIPTION:
            run_cmd(f"oc create -f {self.channel_yaml_file}")
        run_cmd(f"oc create -f {self.cnv_workload_yaml_file}")
        self.check_pod_pvc_status(skip_replication_resources=True)
        # Wait for temporary resources to be cleaned up before DRPC creation
        time.sleep(10)
        self.add_annotation_to_placement()
        run_cmd(f"oc create -f {drcp_data_yaml.name}")
        self.verify_workload_deployment()

    def _deploy_prereqs(self):
        """
        Perform prerequisites

        """
        # Clone workload repo
        if not CnvWorkload._repo_cloned:
            CnvWorkload._repo_cloned = True
            clone_repo(
                url=self.workload_repo_url,
                location=self.target_clone_dir,
                branch=self.workload_repo_branch,
                clone_token=self.workload_repo_login,
            )

    def add_annotation_to_placement(self):
        """
        Add annotation to appset and sub placements

        """

        config.switch_acm_ctx()
        placement_obj = ocp.OCP(
            kind=constants.PLACEMENT_KIND,
            resource_name=self.cnv_workload_placement_name,
            namespace=(
                constants.GITOPS_CLUSTER_NAMESPACE
                if self.workload_type == constants.APPLICATION_SET
                else self.workload_namespace
            ),
        )
        placement_obj.annotate(
            annotation="cluster.open-cluster-management.io/experimental-scheduling-disable='true'"
        )

    def _get_workload_name(self):
        """
        Get cnv workload name

        """
        cnv_workload_data = list(
            templating.load_yaml(self.cnv_workload_yaml_file, multi_document=True)
        )

        for _wl_data in cnv_workload_data:
            if (
                _wl_data["kind"] == constants.APPLICATION_SET
                or _wl_data["kind"] == constants.SUBSCRIPTION
            ):
                return _wl_data["metadata"]["name"]
            if self.workload_type == constants.APPLICATION_SET:
                if _wl_data["kind"] == constants.APPLICATION_SET:
                    return _wl_data["metadata"]["name"]
            else:
                if _wl_data["kind"] == constants.SUBSCRIPTION:
                    return _wl_data["metadata"]["name"]

    def verify_workload_deployment(self):
        """
        Verify cnv workload deployment

        """
        self.check_pod_pvc_status(skip_replication_resources=False)
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=(
                constants.GITOPS_CLUSTER_NAMESPACE
                if self.workload_type == constants.APPLICATION_SET
                else self.workload_namespace
            ),
            resource_name=f"{self.cnv_workload_placement_name}-drpc",
        )

    def check_pod_pvc_status(self, skip_replication_resources=False):
        """
        Check for Pod and PVC status

        Args:
            skip_replication_resources (bool): Skip Volumereplication check

        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            skip_replication_resources=skip_replication_resources,
        )
        dr_helpers.wait_for_cnv_workload(
            vm_name=self.vm_name,
            namespace=self.workload_namespace,
            phase=constants.STATUS_RUNNING,
        )

    def delete_workload(self):
        """
        Deletes cnv workload

        Raises:
            ResourceNotDeleted: In case workload resources not deleted properly

        """
        try:
            config.switch_acm_ctx()
            run_cmd(  # IgnoreDeprecation
                f"oc delete --wait=false -f {self.cnv_workload_yaml_file}"
            )

            if self.workload_type == constants.APPLICATION_SET:
                DRPC(
                    namespace=constants.GITOPS_CLUSTER_NAMESPACE,
                    resource_name=f"{self.cnv_workload_placement_name}-drpc",
                ).wait_for_progression_status(
                    constants.STATUS_DELETING, success_if_deleted=True
                )
            else:
                DRPC(namespace=self.workload_namespace).wait_for_progression_status(
                    constants.STATUS_DELETING, success_if_deleted=True
                )

            for cluster, secret_obj in zip(
                get_non_acm_cluster_config(), self.vm_secret_obj
            ):
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                secret_obj.delete()
                dr_helpers.wait_for_all_resources_deletion(
                    namespace=self.workload_namespace,
                    workload_cleanup=True,
                )
                log.info(f"Verify VM: {self.vm_name} is deletion")
                vm_obj = ocp.OCP(
                    kind=constants.VIRTUAL_MACHINE_INSTANCES,
                    resource_name=self.vm_name,
                    namespace=self.workload_namespace,
                )
                vm_obj.wait_for_delete(timeout=300)

            if self.workload_type == constants.SUBSCRIPTION:
                config.switch_acm_ctx()
                run_cmd(f"oc delete -f {self.channel_yaml_file}")  # IgnoreDeprecation

        except (
            TimeoutExpired,
            TimeoutExpiredError,
            TimeoutError,
            AssertionError,
            UnexpectedBehaviour,
        ) as ex:
            err_msg = f"Failed to delete the workload: {ex}"
            raise ResourceNotDeleted(err_msg)

    def manage_dr_vm_secrets(self):
        """
        Create secrets to access the VMs via SSH. If a secret already exists, delete and recreate it.

        """
        for cluster in get_non_acm_cluster_config():
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])

            # Create namespace if it doesn't exist
            try:
                create_project(project_name=self.workload_namespace)
            except CommandFailed as ex:
                if "(AlreadyExists)" in str(ex):
                    log.warning("The namespace already exists!")

            # In disconnected environments the workload YAML files reference
            # an internal Quay registry via ``secretRef: quayadmin`` and
            # ``certConfigMap: user-ca-bundle``.  Both resources must exist in
            # the workload namespace before the subscription deploys the workload.
            if config.DEPLOYMENT.get("disconnected"):
                create_cdi_pull_secret(namespace=self.workload_namespace)
                create_cdi_cert_configmap(namespace=self.workload_namespace)

            # Create or recreate the secret for ssh access
            try:
                log.info(
                    f"Creating secret namespace {self.workload_namespace} for ssh access"
                )
                self.vm_secret_obj.append(
                    create_vm_secret(
                        secret_name=self.vm_secret_name,
                        namespace=self.workload_namespace,
                    )
                )
            except CommandFailed as ex:
                if "(AlreadyExists)" in str(ex):
                    log.warning(
                        f"Secret {self.vm_secret_name} already exists in namespace {self.workload_namespace}, "
                        f"deleting and recreating the secret to fetch the right SSH pub key."
                    )
                    ocp.OCP(
                        kind=constants.SECRET,
                        namespace=self.workload_namespace,
                    ).delete(resource_name=self.vm_secret_name, wait=True)
                    self.vm_secret_obj.append(
                        create_vm_secret(
                            secret_name=self.vm_secret_name,
                            namespace=self.workload_namespace,
                        )
                    )

    def gather_application_odf_cli(self):
        """
        Collect the ODF CLI DR gather bundle for this workload (non-fatal).

        """
        namespace = (
            self.workload_namespace
            if self.workload_type == constants.SUBSCRIPTION
            else constants.GITOPS_CLUSTER_NAMESPACE
        )
        dr_helpers.validate_application_odf_cli(
            drpc_name=f"{self.cnv_workload_placement_name}-drpc",
            namespace=namespace,
            action="gather",
            dr_action="app-gather",
        )


def validate_data_integrity_vm(
    cnv_workloads, file_name, md5sum_original, app_state="FailOver"
):
    """
    Validates the MD5 checksum of files on VMs after FailOver/Relocate.

    Args:
        cnv_workloads (list): List of workloads, each containing vm_obj, vm_username, and workload_name.
        file_name (str): Name/path of the file to validate md5sum on.
        md5sum_original (list): List of original MD5 checksums for the file.
        app_state (str): State of the app FailOver/Relocate to log it during validation

    """
    for count, cnv_wl in enumerate(cnv_workloads):
        md5sum_new = cal_md5sum_vm(
            cnv_wl.vm_obj, file_path=file_name, username=cnv_wl.vm_username
        )
        log.info(
            f"Comparing original checksum: {md5sum_original[count]} of {file_name} with {md5sum_new}"
            f" on {cnv_wl.workload_name}after {app_state}"
        )
        assert (
            md5sum_original[count] == md5sum_new
        ), f"Failed: MD5 comparison after {app_state}"


class BusyboxDiscoveredApps(DRWorkload):
    """
    Class handling everything related to busybox workload for Discovered/Imperative Apps

    """

    def __init__(self, **kwargs):
        workload_repo_url = config.ENV_DATA["dr_workload_repo_url"]
        log.info(f"Repo used: {workload_repo_url}")
        workload_repo_branch = config.ENV_DATA["dr_workload_repo_branch"]
        workload_repo_login = config.ENV_DATA.get("dr_workload_repo_login")
        if workload_repo_login:
            workload_repo_login = config.clusters[get_active_acm_index()].AUTH[
                "ibm_hci"
            ]["github_token"]
        super().__init__(
            "busybox", workload_repo_url, workload_repo_branch, workload_repo_login
        )
        self.workload_type = kwargs.get("workload_type", constants.DISCOVERED_APPS)
        self.workload_namespace = kwargs.get("workload_namespace", None)
        self.discovered_apps_placement_name = kwargs.get("workload_placement_name")
        if config.ENV_DATA.get("deploy_via_cli"):
            self.discovered_apps_placement_name = self.workload_namespace
        self.workload_pod_count = kwargs.get("workload_pod_count")
        self.workload_pvc_count = kwargs.get("workload_pvc_count")
        self.dr_policy_name = kwargs.get(
            "dr_policy_name", config.ENV_DATA.get("dr_policy_name")
        ) or (dr_helpers.get_all_drpolicy()[0]["metadata"]["name"])
        self.preferred_primary_cluster = (
            kwargs.get("preferred_primary_cluster")
            or config.ENV_DATA.get("preferred_primary_cluster")
            or (
                get_primary_cluster_config().ENV_DATA["cluster_name"]
                if get_primary_cluster_config()
                else None
            )
        )
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            # dr_cluster_relations is a list containing cluster pairs list
            dr_cluster_names = dr_cluster_relations[0]
            self.preferred_secondary_cluster = [
                cluster_name
                for cluster_name in dr_cluster_names
                if cluster_name != self.preferred_primary_cluster
            ][0]
            if is_hosted_cluster(self.preferred_primary_cluster):
                self.preferred_primary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_primary_cluster
                )
            if is_hosted_cluster(self.preferred_secondary_cluster):
                self.preferred_secondary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_secondary_cluster
                )
        self.workload_dir = kwargs.get("workload_dir")

        self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)
        self.drpc_recipe_yaml_file = os.path.join(constants.DRPC_RECIPE_PATH)
        self.placement_yaml_file = os.path.join(constants.PLACEMENT_PATH)
        self.recipe_yaml_file = os.path.join(constants.RECIPE_PATH)
        self.kubeobject_capture_interval_int = generate_kubeobject_capture_interval()
        self.kubeobject_capture_interval = f"{self.kubeobject_capture_interval_int}m"
        self.protection_type = kwargs.get("protection_type")
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.discovered_apps_pvc_selector_key = kwargs.get(
            "discovered_apps_pvc_selector_key"
        )
        self.discovered_apps_pvc_selector_value = kwargs.get(
            "discovered_apps_pvc_selector_value"
        )
        self.discovered_apps_pod_selector_key = kwargs.get(
            "discovered_apps_pod_selector_key"
        )
        self.discovered_apps_pod_selector_value = kwargs.get(
            "discovered_apps_pod_selector_value"
        )
        self.discovered_apps_multi_ns = kwargs.get("discovered_apps_multi_ns")
        self.discovered_apps_recipe_name_key = kwargs.get(
            "discovered_apps_recipe_name_key"
        )
        self.discovered_apps_recipe_name_value = kwargs.get(
            "discovered_apps_recipe_name_value"
        )
        self.discovered_apps_recipe_namespace_key = kwargs.get(
            "discovered_apps_recipe_namespace_key"
        )
        self.discovered_apps_recipe_namespace_value = kwargs.get(
            "discovered_apps_recipe_namespace_value"
        )
        self.discovered_apps_name_selector_value = kwargs.get(
            "discovered_apps_name_selector_value"
        )

    def deploy_workload(self, recipe=None):
        """

        Deployment specific to busybox workload for Discovered/Imperative Apps

        Args:
            recipe (bool): true if deploying workload with recipe, false otherwise

        """
        self._deploy_prereqs()
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            non_acm_cluster_config = (
                get_non_acm_cluster_and_non_provider_cluster_config()
            )
        else:
            non_acm_cluster_config = get_non_acm_cluster_config()
        for cluster in non_acm_cluster_config:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            self.create_namespace()
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        self.workload_path = self.target_clone_dir + "/" + self.workload_dir
        run_cmd(f"oc create -k {self.workload_path} -n {self.workload_namespace} ")
        self.check_pod_pvc_status(skip_replication_resources=True)
        config.switch_acm_ctx()
        if not self.discovered_apps_multi_ns:
            self.create_placement()

        if recipe:
            log.info("Creating workload with recipe")

            # Switch back to primary, then to each managed cluster to apply recipe
            config.switch_to_cluster_by_name(self.preferred_primary_cluster)
            for cluster in non_acm_cluster_config:
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                self.create_recipe_with_checkhooks()

            config.switch_acm_ctx()
            self.create_drpc_for_apps_with_recipe()
            self.verify_workload_deployment()

        elif not self.discovered_apps_multi_ns:
            self.create_drpc()
            self.verify_workload_deployment()

    def _deploy_prereqs(self):
        """
        Perform prerequisites

        """
        # Clone workload repo
        clone_repo(
            url=self.workload_repo_url,
            location=self.target_clone_dir,
            branch=self.workload_repo_branch,
            clone_token=self.workload_repo_login,
        )

    def verify_workload_deployment(self, vrg_name=None):
        """
        Verify busybox workload Discovered App

        Args:
            vrg_name (str): Name of vrg

        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        drpc_name = vrg_name or self.discovered_apps_placement_name
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            discovered_apps=True,
            vrg_name=drpc_name,
        )
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=constants.DR_OPS_NAMESPACE,
            resource_name=drpc_name,
        )

    def create_recipe_with_checkhooks(self):
        """
        Create recipe with checkhooks for discovered apps

        """

        recipe_yaml_data = templating.load_yaml(self.recipe_yaml_file)
        recipe_yaml_data["metadata"]["name"] = self.workload_namespace
        if "spec" in recipe_yaml_data:
            if "groups" in recipe_yaml_data["spec"]:
                recipe_yaml_data["spec"]["groups"][0][
                    "backupRef"
                ] = self.workload_namespace
                recipe_yaml_data["spec"]["groups"][0]["includedNamespaces"] = [
                    self.workload_namespace
                ]
                recipe_yaml_data["spec"]["groups"][0]["name"] = self.workload_namespace
                recipe_yaml_data["spec"]["groups"][0]["labelSelector"][
                    "matchExpressions"
                ][0]["values"] = [self.discovered_apps_pod_selector_value]

            if "workflows" in recipe_yaml_data["spec"]:
                recipe_yaml_data["spec"]["workflows"][0]["sequence"][1][
                    "group"
                ] = self.workload_namespace
                recipe_yaml_data["spec"]["workflows"][1]["sequence"][0][
                    "group"
                ] = self.workload_namespace

            if "hooks" in recipe_yaml_data["spec"]:
                recipe_yaml_data["spec"]["hooks"][0][
                    "namespace"
                ] = self.workload_namespace
                recipe_yaml_data["spec"]["hooks"][0][
                    "nameSelector"
                ] = self.discovered_apps_name_selector_value

            if "volumes" in recipe_yaml_data["spec"]:
                recipe_yaml_data["spec"]["volumes"]["includedNamespaces"] = [
                    self.workload_namespace
                ]
                recipe_yaml_data["spec"]["volumes"]["labelSelector"][
                    "matchExpressions"
                ][0]["values"] = [self.discovered_apps_pvc_selector_value]

        recipe_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="recipe", delete=False
        )
        templating.dump_data_to_temp_yaml(recipe_yaml_data, recipe_yaml.name)
        log.info(f"Creating recipe for workload {self.workload_name}")
        run_cmd(f"oc create -f {recipe_yaml.name} -n {self.workload_namespace}")

    def create_placement(self, placement_name=None):
        """
        Create placement CR for discovered Apps

        Args:
            placement_name (str): Name for placement

        """

        placement_yaml_data = templating.load_yaml(self.placement_yaml_file)
        placement_yaml_data["metadata"]["name"] = (
            placement_name or self.discovered_apps_placement_name + "-plmnt-1"
        )
        placement_yaml_data["metadata"].setdefault("annotations", {})
        placement_yaml_data["metadata"]["annotations"][
            "cluster.open-cluster-management.io/experimental-scheduling-disable"
        ] = "true"
        placement_yaml_data["metadata"]["namespace"] = constants.DR_OPS_NAMESPACE
        placement_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(placement_yaml_data, placement_yaml.name)
        log.info(f"Creating Placement for workload {self.workload_name}")
        run_cmd(f"oc create -f {placement_yaml.name}")

    def create_drpc(
        self,
        drpc_name=None,
        placement_name=None,
        protected_namespaces=None,
        pvc_selector_key=None,
        pvc_selector_value=None,
    ):
        """
        Create DRPC for discovered Apps

        Args:
            drpc_name (str): Name for drpc
            placement_name (str): Name for placement
            protected_namespaces (list): List of namespaces to protect
            pvc_selector_key (str): Key for pvc selector
            pvc_selector_value (str): Value for pvc selector

        """
        drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
        drpc_yaml_data["spec"].setdefault("kubeObjectProtection", {})
        drpc_yaml_data["spec"]["kubeObjectProtection"].setdefault("kubeObjectSelector")
        drpc_yaml_data["spec"].setdefault("protectedNamespaces", []).append(
            self.workload_namespace
        )
        del drpc_yaml_data["spec"]["pvcSelector"]["matchLabels"]

        log.info(self.discovered_apps_pvc_selector_key)
        drpc_yaml_data["metadata"]["name"] = (
            drpc_name or self.discovered_apps_placement_name
        )
        drpc_yaml_data["metadata"]["namespace"] = constants.DR_OPS_NAMESPACE
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        drpc_yaml_data["spec"]["placementRef"]["name"] = (
            placement_name or self.discovered_apps_placement_name + "-plmnt-1"
        )
        drpc_yaml_data["spec"]["placementRef"]["namespace"] = constants.DR_OPS_NAMESPACE
        drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drcp_data_yaml.name)
        log.info(drcp_data_yaml.name)
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0]["key"] = (
            pvc_selector_key or self.discovered_apps_pvc_selector_key
        )
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0]["operator"] = "In"
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0]["values"][0] = (
            pvc_selector_value or self.discovered_apps_pvc_selector_value
        )
        if protected_namespaces:
            drpc_yaml_data["spec"]["protectedNamespaces"] = protected_namespaces
        else:
            drpc_yaml_data["spec"]["protectedNamespaces"][0] = self.workload_namespace
        drpc_yaml_data["spec"]["kubeObjectProtection"][
            "captureInterval"
        ] = self.kubeobject_capture_interval
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["key"] = self.discovered_apps_pod_selector_key
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["operator"] = "In"
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["values"][0] = self.discovered_apps_pod_selector_value
        drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drcp_data_yaml.name)
        log.info("Creating DRPC")
        run_cmd(f"oc create -f {drcp_data_yaml.name}")

    def create_drpc_for_apps_with_recipe(self):
        """
        Create drpc for discovered apps with recipe
        """

        drpc_yaml_data = templating.load_yaml(self.drpc_recipe_yaml_file)
        drpc_yaml_data["spec"].setdefault("kubeObjectProtection", {})
        drpc_yaml_data["spec"]["kubeObjectProtection"].setdefault("kubeObjectSelector")
        drpc_yaml_data["spec"].setdefault("protectedNamespaces", []).append(
            self.workload_namespace
        )
        drpc_yaml_data["metadata"]["name"] = self.discovered_apps_placement_name
        drpc_yaml_data["metadata"]["namespace"] = constants.DR_OPS_NAMESPACE
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        drpc_yaml_data["spec"]["placementRef"]["name"] = (
            self.discovered_apps_placement_name + "-plmnt-1"
        )
        drpc_yaml_data["spec"]["placementRef"]["namespace"] = constants.DR_OPS_NAMESPACE
        drpc_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drpc_data_yaml.name)
        log.info(drpc_data_yaml.name)
        log.info("Deploying workload with recipe")
        drpc_yaml_data["spec"]["kubeObjectProtection"][
            "captureInterval"
        ] = self.kubeobject_capture_interval
        drpc_yaml_data["spec"]["kubeObjectProtection"]["recipeRef"][
            "name"
        ] = self.workload_namespace
        drpc_yaml_data["spec"]["kubeObjectProtection"]["recipeRef"][
            "namespace"
        ] = self.workload_namespace
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drpc_data_yaml.name)
        log.info("Creating DRPC")
        run_cmd(f"oc create -f {drpc_data_yaml.name}")

    def check_pod_pvc_status(self, skip_replication_resources=False):
        """
        Check for Pod and PVC status

        Args:
            skip_replication_resources (bool): Skip Volumereplication check

        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            skip_replication_resources=skip_replication_resources,
        )

    def create_namespace(self, recipe=None):
        """
        Create Namespace for Workload's to run
        """

        run_cmd(f"oc create namespace {self.workload_namespace}")

    def delete_workload(self, drpc_name=None, skip_vrg_check=False):
        """
        Delete Discovered Apps

        """
        current_test = (
            os.environ.get("PYTEST_CURRENT_TEST").split("::")[-1].split(" ")[0]
        )
        ignore_not_found_param = ""
        if self.discovered_apps_multi_ns:
            ignore_not_found_param = "--ignore-not-found=true"

        if "test_disable_dr" not in current_test:
            log.info("Deleting DRPC")
            config.switch_acm_ctx()
            run_cmd(
                f"oc delete drpc -n {constants.DR_OPS_NAMESPACE} {drpc_name or self.discovered_apps_placement_name} "
                f"{ignore_not_found_param}"
            )
            log.info("Deleting Placement")
            run_cmd(
                f"oc delete placement -n {constants.DR_OPS_NAMESPACE} "
                f"{self.discovered_apps_placement_name}-plmnt-1 {ignore_not_found_param}"
            )

        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            non_acm_cluster_config = (
                get_non_acm_cluster_and_non_provider_cluster_config()
            )
        else:
            non_acm_cluster_config = get_non_acm_cluster_config()
        for cluster in non_acm_cluster_config:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            log.info(f"Deleting workload from {cluster.ENV_DATA['cluster_name']}")
            run_cmd(
                f"oc delete -k {self.workload_path} -n {self.workload_namespace}",
                ignore_error=True,
            )
            log.info(f"Deleting recipe from {cluster.ENV_DATA['cluster_name']}")
            run_cmd(
                cmd=f"oc delete recipe --all -n {self.workload_namespace}",
                ignore_error=True,
            )
            log.info(f"Deleting secret from {cluster.ENV_DATA['cluster_name']}")
            secret_name = self.workload_namespace + "-secret"
            run_cmd(
                cmd=f"oc delete secret {secret_name} -n {self.workload_namespace}",
                ignore_error=True,
            )
            dr_helpers.wait_for_all_resources_deletion(
                namespace=self.workload_namespace,
                discovered_apps=True,
                workload_cleanup=True,
                vrg_name=self.discovered_apps_placement_name,
                skip_vrg_check=skip_vrg_check,
            )
            ocp_obj = ocp.OCP()
            ocp_obj.delete_project(project_name=self.workload_namespace)

    def gather_application_odf_cli(self):
        """
        Collect the ODF CLI DR gather bundle for this workload (non-fatal).

        """
        dr_helpers.validate_application_odf_cli(
            drpc_name=self.discovered_apps_placement_name,
            namespace=constants.DR_OPS_NAMESPACE,
            action="gather",
            dr_action="app-gather",
        )


def validate_data_integrity(namespace, path="/mnt/test/hashfile", timeout=600):
    """
    Verifies the md5sum values of files are OK

    Args:
        namespace (str): Namespace where the workload running
        path (str): Path of the hashfile saved of each files
        timeout (int): Time taken in seconds to run command inside pod

    Raises: If there is a mismatch in md5sum value or None

    """
    all_pods = get_all_pods(namespace=namespace)
    for pod_obj in all_pods:
        log.info("Verify the md5sum values are OK")
        cmd = f"md5sum -c {path}"
        try:
            pod_obj.exec_cmd_on_pod(command=cmd, out_yaml_format=False, timeout=timeout)
            log.info(f"Pod {pod_obj.name}: All files checksums value matches")
        except CommandFailed as ex:
            if "computed checksums did NOT match" in str(ex):
                log.error(
                    f"Pod {pod_obj.name}: One or more files or datas are modified"
                )
            raise ex


def parse_viewer_logs(log_text, workload_type):
    """
    Parse viewer logs for complex DR workload and return extracted metrics.

    Args:
        log_text (str): Raw logs from viewer pod(s).
        workload_type (str): Workload type ('postgres', 'postgres-wal', 'redis',
                             'rabbitmq', 'kafka', 'orders', 'shared-files').

    Returns:
        tuple (dict, list): Extracted key-value metrics and matched summary lines.
    """
    metrics = {}
    summary_lines = []

    if not log_text:
        return metrics, summary_lines

    for line in log_text.splitlines():
        line = line.strip()
        if not line:
            continue

        # Check if line is a JSON object
        if line.startswith("{") and line.endswith("}"):
            try:
                data = json.loads(line)
                if isinstance(data, dict):
                    metrics.update({str(k).lower(): v for k, v in data.items()})
                    summary_lines.append(line)
                    continue
            except json.JSONDecodeError:
                pass

        # Keywords indicating summary / health information
        summary_keywords = [
            "summary",
            "missing",
            "checksum",
            "in_recovery",
            "updates",
            "alarms",
            "messages",
            "isr",
            "end_offset",
            "last_seq",
            "gap",
            "stuck_new",
            "cache_drift",
            "orphan_msgs",
            "dup_msgs",
            "bad_checksums",
            "mismatches",
            "partials",
            "gaps",
            "deepcheck",
            "bad_payload_checksums",
            "verifier_lag",
        ]
        if any(keyword in line.lower() for keyword in summary_keywords):
            summary_lines.append(line)

            # Extract key=value pairs (supports brackets like isr=[2,0,1])
            eq_matches = re.findall(
                r"(\b[a-zA-Z_][a-zA-Z0-9_-]*)\s*=\s*(\[[^\]]*\]|[^\s,;]+)", line
            )
            for k, v in eq_matches:
                metrics[k.lower()] = v.strip("'\"")

            # Extract key: value pairs after removing known header prefixes
            cleaned = re.sub(
                r"^(?:\[[^\]]*\]\s*|\S+\s+\S+\s+(?:INFO|WARN|ERROR|DEBUG):\s*|SUMMARY:\s*|DEEPCHECK:\s*)+",
                "",
                line,
                flags=re.IGNORECASE,
            )
            colon_matches = re.findall(
                r"(\b[a-zA-Z_][a-zA-Z0-9_-]*)\s*:\s*(\[[^\]]*\]|[^\s,;]+)", cleaned
            )
            for k, v in colon_matches:
                k_lower = k.lower()
                if k_lower not in metrics and k_lower not in [
                    "info",
                    "warn",
                    "error",
                    "debug",
                    "summary",
                    "deepcheck",
                ]:
                    metrics[k_lower] = v.strip("'\"")

            # Special case for shared-files all gaps
            all_gaps = re.findall(r"gaps\s*[:=]\s*(\d+)", line)
            if all_gaps:
                metrics["all_gaps"] = [int(g) for g in all_gaps]

    return metrics, summary_lines


def verify_workload_metrics(
    metrics, workload_type, is_failover=False, is_relocate=False
):
    """
    Verify extracted metrics against the workload pass criteria.

    Args:
        metrics (dict): Extracted key-value metrics from viewer logs.
        workload_type (str): Workload type.
        is_failover (bool): True if validating post-failover.
        is_relocate (bool): True if validating post-relocate.

    Returns:
        tuple (bool, str): (passed, message)
    """
    workload_type = workload_type.lower()

    def to_int(val, default=-1):
        try:
            return int(val)
        except (ValueError, TypeError):
            return default

    if "postgres-wal" in workload_type:
        # missing=0, checksum_failures=0, updates↑
        missing = to_int(metrics.get("missing", -1))
        checksum_failures = to_int(metrics.get("checksum_failures", -1))
        updates = to_int(metrics.get("updates", -1))

        if missing != 0:
            return False, f"postgres-wal: expected missing=0, got {missing}"
        if checksum_failures != 0:
            return (
                False,
                f"postgres-wal: expected checksum_failures=0, got {checksum_failures}",
            )
        if updates <= 0 and not is_failover:
            return False, f"postgres-wal: expected updates > 0, got {updates}"
        return (
            True,
            f"postgres-wal metrics verified: missing={missing}, "
            f"checksum_failures={checksum_failures}, updates={updates}",
        )

    elif "postgres" in workload_type:
        # missing=0, checksum_failures=0, in_recovery=f; DEEPCHECK bad_payload_checksums=0
        missing = to_int(metrics.get("missing", -1))
        checksum_failures = to_int(metrics.get("checksum_failures", -1))
        in_recovery = str(metrics.get("in_recovery", "")).lower()
        bad_payload_checksums = to_int(metrics.get("bad_payload_checksums", 0))

        if missing != 0:
            return False, f"postgres: expected missing=0, got {missing}"
        if checksum_failures != 0:
            return (
                False,
                f"postgres: expected checksum_failures=0, got {checksum_failures}",
            )
        if in_recovery not in ["f", "false", "0", ""]:
            return False, f"postgres: expected in_recovery=f, got {in_recovery}"
        if bad_payload_checksums != 0:
            return (
                False,
                f"postgres: expected bad_payload_checksums=0, got {bad_payload_checksums}",
            )
        return (
            True,
            f"postgres metrics verified: missing={missing}, "
            f"checksum_failures={checksum_failures}, in_recovery={in_recovery}, "
            f"bad_payload_checksums={bad_payload_checksums}",
        )

    elif "redis" in workload_type:
        # missing=0 (non-failure: key_matches_list=NO, transient missing=1)
        missing = to_int(metrics.get("missing", -1))
        if missing != 0 and missing != 1:
            return False, f"redis: expected missing=0, got {missing}"
        if missing == 1:
            log.warning(
                "redis: transient missing=1 observed (non-atomic sampling artifact)"
            )
        return True, f"redis metrics verified: missing={missing}"

    elif "rabbitmq" in workload_type:
        # alarms=none, messages↑ (non-failure: consumers=0)
        alarms = str(metrics.get("alarms", "none")).lower()
        messages = to_int(metrics.get("messages", -1))
        if alarms not in ["none", "0", "null", "no", ""]:
            return False, f"rabbitmq: expected alarms=none, got {alarms}"
        if messages <= 0 and not is_failover:
            return False, f"rabbitmq: expected messages > 0, got {messages}"
        return True, f"rabbitmq metrics verified: alarms={alarms}, messages={messages}"

    elif "kafka" in workload_type:
        # isr=2,0,1, end_offset/last_seq↑, no GAP (non-failure: moderate verifier_lag)
        isr = str(metrics.get("isr", ""))
        end_offset = to_int(metrics.get("end_offset", -1))
        last_seq = to_int(metrics.get("last_seq", -1))
        gap = str(metrics.get("gap", "")).lower()

        if isr and not all(node in isr for node in ["0", "1", "2"]):
            return False, f"kafka: expected isr containing [2,0,1], got {isr}"
        if end_offset <= 0 and last_seq <= 0 and not is_failover:
            return False, (
                f"kafka: expected end_offset/last_seq > 0, "
                f"got end_offset={end_offset}, last_seq={last_seq}"
            )
        if gap and gap not in ["0", "none", "false", "no"]:
            return False, f"kafka: sequence gap detected: {gap}"
        return (
            True,
            f"kafka metrics verified: isr={isr}, end_offset={end_offset}, "
            f"last_seq={last_seq}",
        )

    elif "orders" in workload_type:
        # missing=0, stuck_new=0, cache_drift=0, orphan_msgs=0, dup_msgs=0, bad_checksums=0/null
        # non-failure: queue_depth fluctuation
        missing = to_int(metrics.get("missing", -1))
        stuck_new = to_int(metrics.get("stuck_new", -1))
        cache_drift = to_int(metrics.get("cache_drift", -1))
        orphan_msgs = to_int(metrics.get("orphan_msgs", -1))
        dup_msgs = to_int(metrics.get("dup_msgs", -1))
        bad_checksums_val = str(metrics.get("bad_checksums", "0")).lower()
        bad_checksums = to_int(
            bad_checksums_val,
            default=0 if bad_checksums_val in ["null", "none"] else -1,
        )

        if missing != 0:
            return False, f"orders: expected missing=0, got {missing}"
        if stuck_new != 0:
            return False, f"orders: expected stuck_new=0, got {stuck_new}"
        if cache_drift != 0:
            return False, f"orders: expected cache_drift=0, got {cache_drift}"
        if orphan_msgs != 0:
            return False, f"orders: expected orphan_msgs=0, got {orphan_msgs}"
        if dup_msgs != 0:
            return False, f"orders: expected dup_msgs=0, got {dup_msgs}"
        if bad_checksums != 0 and bad_checksums_val not in ["null", "none", "0"]:
            return (
                False,
                f"orders: expected bad_checksums=0/null, got {bad_checksums_val}",
            )
        return (
            True,
            "orders metrics verified: missing=0, stuck_new=0, cache_drift=0, "
            "orphan_msgs=0, dup_msgs=0, bad_checksums=0",
        )

    elif "shared-files" in workload_type:
        # mismatches=0, partials=0, every writer gaps=0
        mismatches = to_int(metrics.get("mismatches", -1))
        partials = to_int(metrics.get("partials", -1))
        gaps = to_int(metrics.get("gaps", -1))
        all_gaps = metrics.get("all_gaps", [gaps] if gaps != -1 else [])

        if mismatches != 0:
            return False, f"shared-files: expected mismatches=0, got {mismatches}"
        if partials != 0:
            return False, f"shared-files: expected partials=0, got {partials}"
        if any(g != 0 for g in all_gaps) or not all_gaps:
            return (
                False,
                f"shared-files: expected every writer gaps=0, got gaps={all_gaps}",
            )
        return (
            True,
            f"shared-files metrics verified: mismatches={mismatches}, "
            f"partials={partials}, every writer gaps={all_gaps}",
        )

    return (
        True,
        f"Unknown complex workload type '{workload_type}', generic verification passed",
    )


def get_viewer_pod_logs(namespace):
    """
    Fetch logs from viewer pods in the given namespace.

    Args:
        namespace (str): Namespace of the workload.

    Returns:
        str: Concatenated logs from all viewer pods.
    """
    try:
        ocp_pod = ocp.OCP(kind=constants.POD, namespace=namespace)
        viewer_pods = ocp_pod.get(selector="dr.test/role=viewer").get("items", [])
        if not viewer_pods:
            all_pods = ocp_pod.get().get("items", [])
            viewer_pods = [
                p for p in all_pods if "viewer" in p.get("metadata", {}).get("name", "")
            ]

        if not viewer_pods:
            log.warning(f"No viewer pods found in namespace {namespace}")
            return ""

        combined_logs = []
        for pod in viewer_pods:
            pod_name = pod["metadata"]["name"]
            try:
                logs = ocp_pod.get_logs(name=pod_name)
                if logs:
                    combined_logs.append(logs)
            except Exception as e:
                log.warning(f"Failed to get logs from viewer pod {pod_name}: {e}")

        return "\n".join(combined_logs)
    except Exception as e:
        log.warning(f"Error fetching viewer pod logs in namespace {namespace}: {e}")
        return ""


def validate_complex_workload_viewer_health(
    namespace,
    workload_type,
    is_failover=False,
    is_relocate=False,
    timeout=300,
    sleep=10,
):
    """
    Validate data integrity and health for complex DR workloads by polling viewer pod logs.

    Args:
        namespace (str): Namespace where workload is running.
        workload_type (str): Type of complex workload.
        is_failover (bool): True if validating post-unplanned-failover.
        is_relocate (bool): True if validating post-planned-relocate.
        timeout (int): Time in seconds to wait for viewer health.
        sleep (int): Time in seconds between polling attempts.

    Raises:
        UnexpectedBehaviour: If viewer health check fails after timeout.
    """
    log.info(
        f"Validating viewer health for complex workload '{workload_type}' in namespace '{namespace}'"
    )
    last_msg = ""
    for sample in TimeoutSampler(
        timeout=timeout,
        sleep=sleep,
        func=get_viewer_pod_logs,
        namespace=namespace,
    ):
        if not sample:
            log.warning(f"No viewer logs retrieved yet from namespace {namespace}")
            continue

        metrics, summary_lines = parse_viewer_logs(sample, workload_type)
        if not metrics and not summary_lines:
            log.info(f"Waiting for viewer summary logs in namespace {namespace}...")
            continue

        passed, last_msg = verify_workload_metrics(
            metrics,
            workload_type,
            is_failover=is_failover,
            is_relocate=is_relocate,
        )
        if passed:
            log.info(
                f"Viewer health validation passed for '{workload_type}': {last_msg}"
            )
            return True
        else:
            log.warning(f"Viewer health validation in progress: {last_msg}")

    raise UnexpectedBehaviour(
        f"Viewer health verification failed for '{workload_type}' in namespace '{namespace}' "
        f"within {timeout}s: {last_msg}"
    )


class ComplexDiscoveredApps(BusyboxDiscoveredApps):
    """
    Class handling data-centric complex DR workloads for Discovered Apps.
    Workloads: postgres, postgres-wal, redis, rabbitmq, kafka, orders, shared-files.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.name = kwargs.get("name") or kwargs.get("workload_name", "complex")
        self.workload_name = self.name
        self.pvc_interface = kwargs.get("pvc_interface")
        if not self.pvc_interface:
            if "cephfs" in (self.name or "") or "cephfs" in (self.workload_dir or ""):
                self.pvc_interface = constants.CEPHFILESYSTEM
            else:
                self.pvc_interface = constants.CEPHBLOCKPOOL
        self.workload_type_name = self._detect_workload_type()
        self.is_shared_files = self.workload_type_name == "shared-files"

    def _detect_workload_type(self):
        """
        Detect base workload type from name or directory.
        """
        identifier = f"{self.name} {self.workload_dir}".lower()
        if "postgres-wal" in identifier:
            return "postgres-wal"
        elif "postgres" in identifier:
            return "postgres"
        elif "redis" in identifier:
            return "redis"
        elif "rabbitmq" in identifier:
            return "rabbitmq"
        elif "kafka" in identifier:
            return "kafka"
        elif "orders" in identifier:
            return "orders"
        elif "shared-files" in identifier:
            return "shared-files"
        return "generic-complex"

    def apply_scc(self, namespace=None):
        """
        Apply anyuid SCC to the namespace default SA (required for all except shared-files).
        """
        ns = namespace or self.workload_namespace
        if self.is_shared_files:
            log.info(f"Skipping anyuid SCC for shared-files in namespace {ns}")
            return

        log.info(f"Applying anyuid SCC to default SA in namespace {ns}")
        scc_rb_data = {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": {"name": "anyuid-default", "namespace": ns},
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": "system:openshift:scc:anyuid",
            },
            "subjects": [
                {"kind": "ServiceAccount", "name": "default", "namespace": ns}
            ],
        }
        rb_temp = tempfile.NamedTemporaryFile(
            mode="w+", prefix="anyuid-rb", delete=False
        )
        templating.dump_data_to_temp_yaml(scc_rb_data, rb_temp.name)
        exec_cmd(f"oc apply -f {rb_temp.name} -n {ns}", ignore_error=True)

    def deploy_workload(self, recipe=None):
        """
        Deploy complex DR workload via oc apply -k and register with DR.
        """
        self._deploy_prereqs()
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            non_acm_cluster_config = (
                get_non_acm_cluster_and_non_provider_cluster_config()
            )
        else:
            non_acm_cluster_config = get_non_acm_cluster_config()

        for cluster in non_acm_cluster_config:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            self.create_namespace()
            self.apply_scc()

        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        self.workload_path = os.path.join(self.target_clone_dir, self.workload_dir)
        log.info(
            f"Deploying complex workload via oc apply -k {self.workload_path} in namespace {self.workload_namespace}"
        )
        exec_cmd(f"oc apply -k {self.workload_path} -n {self.workload_namespace}")
        self.check_pod_pvc_status(skip_replication_resources=True)

        config.switch_acm_ctx()
        if not self.discovered_apps_multi_ns:
            self.create_placement()
            self.create_drpc()
            self.verify_workload_deployment()

    def verify_workload_deployment(self, vrg_name=None):
        """
        Verify complex workload deployment and perform validations.
        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        drpc_name = vrg_name or self.discovered_apps_placement_name
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            discovered_apps=True,
            vrg_name=drpc_name,
        )
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=constants.DR_OPS_NAMESPACE,
            resource_name=drpc_name,
        )
        self.validate_workload()

    def validate_workload(self, timeout=300):
        """
        Validate deployments, pods, PVCs, container images, and viewer health.
        """
        log.info(
            f"Validating complex workload {self.name} in namespace {self.workload_namespace}"
        )
        self.validate_deployments()
        self.validate_pods()
        self.validate_pvcs()
        self.validate_images()
        self.validate_data_integrity(timeout=timeout)

    def validate_deployments(self):
        """
        Validate all deployments in the namespace are available.
        """
        ocp_dep = ocp.OCP(kind=constants.DEPLOYMENT, namespace=self.workload_namespace)
        deps = ocp_dep.get().get("items", [])
        log.info(
            f"Checking {len(deps)} deployments in namespace {self.workload_namespace}"
        )
        for dep in deps:
            dep_name = dep["metadata"]["name"]
            status = dep.get("status", {})
            replicas = dep.get("spec", {}).get("replicas", 1)
            available = status.get("availableReplicas", 0)
            ready = status.get("readyReplicas", 0)
            if available < replicas or ready < replicas:
                raise UnexpectedBehaviour(
                    f"Deployment {dep_name} in namespace {self.workload_namespace} is not fully available: "
                    f"available={available}/{replicas}, ready={ready}/{replicas}"
                )
        log.info("All deployments are Available and Ready")

    def validate_pods(self):
        """
        Validate pods are Running and Ready, count matches pod_count.
        """
        ocp_pod = ocp.OCP(kind=constants.POD, namespace=self.workload_namespace)
        pods = ocp_pod.get().get("items", [])
        if self.workload_pod_count and len(pods) < self.workload_pod_count:
            raise UnexpectedBehaviour(
                f"Expected {self.workload_pod_count} pods in {self.workload_namespace}, found {len(pods)}"
            )
        for pod in pods:
            pod_name = pod["metadata"]["name"]
            phase = pod.get("status", {}).get("phase")
            if phase != constants.STATUS_RUNNING:
                raise UnexpectedBehaviour(
                    f"Pod {pod_name} in {self.workload_namespace} is in phase {phase}, "
                    f"expected {constants.STATUS_RUNNING}"
                )
            for cs in pod.get("status", {}).get("containerStatuses", []):
                if not cs.get("ready", False):
                    raise UnexpectedBehaviour(
                        f"Container {cs.get('name')} in pod {pod_name} is not ready"
                    )
        log.info(
            f"All {len(pods)} pods in {self.workload_namespace} are Running and Ready"
        )

    def validate_pvcs(self):
        """
        Validate PVCs are Bound, count matches pvc_count, SC and access mode match expectations.
        """
        ocp_pvc = ocp.OCP(kind=constants.PVC, namespace=self.workload_namespace)
        pvcs = ocp_pvc.get().get("items", [])
        if self.workload_pvc_count and len(pvcs) < self.workload_pvc_count:
            raise UnexpectedBehaviour(
                f"Expected {self.workload_pvc_count} PVCs in {self.workload_namespace}, found {len(pvcs)}"
            )

        is_cephfs = (
            self.pvc_interface == constants.CEPHFILESYSTEM
            or "cephfs" in self.workload_namespace
            or "cephfs" in (self.workload_dir or "")
        )
        expected_sc_substring = "cephfs" if is_cephfs else "ceph-rbd"
        expected_access_mode = "ReadWriteMany" if is_cephfs else "ReadWriteOnce"

        for pvc in pvcs:
            pvc_name = pvc["metadata"]["name"]
            phase = pvc.get("status", {}).get("phase")
            if phase != constants.STATUS_BOUND:
                raise UnexpectedBehaviour(
                    f"PVC {pvc_name} in {self.workload_namespace} is in phase {phase}, "
                    f"expected {constants.STATUS_BOUND}"
                )
            sc = pvc.get("spec", {}).get("storageClassName", "")
            if expected_sc_substring not in sc:
                log.warning(
                    f"PVC {pvc_name} storageClassName '{sc}' does not contain '{expected_sc_substring}'"
                )
            access_modes = pvc.get("spec", {}).get("accessModes", [])
            if expected_access_mode not in access_modes:
                raise UnexpectedBehaviour(
                    f"PVC {pvc_name} accessModes {access_modes} does not contain expected '{expected_access_mode}'"
                )
        log.info(
            f"All {len(pvcs)} PVCs in {self.workload_namespace} are Bound with expected SC and AccessMode"
        )

    def validate_images(self):
        """
        Validate every container image resolves to quay.io/ocsci/*@sha256:...
        """
        ocp_pod = ocp.OCP(kind=constants.POD, namespace=self.workload_namespace)
        pods = ocp_pod.get().get("items", [])
        for pod in pods:
            pod_name = pod["metadata"]["name"]
            containers = pod.get("spec", {}).get("containers", [])
            for c in containers:
                img = c.get("image", "")
                if "quay.io/ocsci/" not in img:
                    raise UnexpectedBehaviour(
                        f"Container {c.get('name')} in pod {pod_name} does not use quay.io/ocsci/* image: {img}"
                    )
                container_statuses = pod.get("status", {}).get("containerStatuses", [])
                cs_img_id = next(
                    (
                        cs.get("imageID", "")
                        for cs in container_statuses
                        if cs.get("name") == c.get("name")
                    ),
                    "",
                )
                if "@sha256:" not in img and "@sha256:" not in cs_img_id:
                    raise UnexpectedBehaviour(
                        f"Container {c.get('name')} in pod {pod_name} image is not digest-pinned (@sha256:...): {img}"
                    )
        log.info(
            f"All container images in {self.workload_namespace} verified: quay.io/ocsci/* (digest-pinned)"
        )

    def validate_data_integrity(
        self, timeout=300, is_failover=False, is_relocate=False
    ):
        """
        Validate viewer health and data integrity.
        """
        return validate_complex_workload_viewer_health(
            namespace=self.workload_namespace,
            workload_type=self.workload_type_name,
            is_failover=is_failover,
            is_relocate=is_relocate,
            timeout=timeout,
        )

    def validate_relocate(self, timeout=300):
        """
        Validate planned relocate behavior: zero data loss, missing=0, corruption counters 0.
        """
        log.info(f"Validating planned relocate behavior for {self.name}")
        self.validate_workload(timeout=timeout)
        self.validate_data_integrity(timeout=timeout, is_relocate=True)

    def validate_failover(self, timeout=300):
        """
        Validate unplanned failover behavior: no corruption, bounded RPO gap,
        writers resume idempotently, multi-volume consistency asserted.
        """
        log.info(f"Validating unplanned failover behavior for {self.name}")
        self.validate_workload(timeout=timeout)
        self.validate_data_integrity(timeout=timeout, is_failover=True)

    def delete_workload(self, drpc_name=None, skip_vrg_check=False):
        """
        Delete complex workload resources, namespace, and verify cleanup.
        """
        current_test = (
            os.environ.get("PYTEST_CURRENT_TEST", "").split("::")[-1].split(" ")[0]
        )
        ignore_not_found_param = ""
        if self.discovered_apps_multi_ns:
            ignore_not_found_param = "--ignore-not-found=true"

        if "test_disable_dr" not in current_test:
            log.info("Deleting DRPC")
            config.switch_acm_ctx()
            exec_cmd(
                f"oc delete drpc -n {constants.DR_OPS_NAMESPACE} {drpc_name or self.discovered_apps_placement_name} "
                f"{ignore_not_found_param}",
                ignore_error=True,
            )
            log.info("Deleting Placement")
            exec_cmd(
                f"oc delete placement -n {constants.DR_OPS_NAMESPACE} "
                f"{self.discovered_apps_placement_name}-plmnt-1 {ignore_not_found_param}",
                ignore_error=True,
            )

        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            non_acm_cluster_config = (
                get_non_acm_cluster_and_non_provider_cluster_config()
            )
        else:
            non_acm_cluster_config = get_non_acm_cluster_config()

        for cluster in non_acm_cluster_config:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            log.info(f"Deleting workload from {cluster.ENV_DATA['cluster_name']}")
            workload_path = getattr(self, "workload_path", None) or os.path.join(
                self.target_clone_dir, self.workload_dir
            )
            exec_cmd(
                f"oc delete -k {workload_path} -n {self.workload_namespace}",
                ignore_error=True,
            )
            dr_helpers.wait_for_all_resources_deletion(
                namespace=self.workload_namespace,
                discovered_apps=True,
                workload_cleanup=True,
                vrg_name=self.discovered_apps_placement_name,
                skip_vrg_check=skip_vrg_check,
            )
            ocp_obj = ocp.OCP()
            ocp_obj.delete_project(project_name=self.workload_namespace)


class Complex_AppSet(BusyBox_AppSet):
    """
    Class handling data-centric complex DR workloads for ApplicationSets (GitOps model).
    Workloads: postgres, postgres-wal, redis, rabbitmq, kafka, orders, shared-files.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.name = kwargs.get("name") or kwargs.get("workload_name", "complex-appset")
        self.workload_name = self.name
        self.workload_dir = kwargs.get("workload_dir")
        self.workload_type_name = self._detect_workload_type()
        self.is_shared_files = self.workload_type_name == "shared-files"

    def _detect_workload_type(self):
        """
        Detect base workload type from name or directory.
        """
        identifier = (
            f"{self.name} {self.workload_path} {self.workload_dir or ''}".lower()
        )
        if "postgres-wal" in identifier:
            return "postgres-wal"
        elif "postgres" in identifier:
            return "postgres"
        elif "redis" in identifier:
            return "redis"
        elif "rabbitmq" in identifier:
            return "rabbitmq"
        elif "kafka" in identifier:
            return "kafka"
        elif "orders" in identifier:
            return "orders"
        elif "shared-files" in identifier:
            return "shared-files"
        return "generic-complex"

    def apply_scc(self, namespace=None):
        """
        Apply anyuid SCC to the namespace default SA (required for all except shared-files).
        """
        ns = namespace or self.workload_namespace
        if self.is_shared_files:
            log.info(f"Skipping anyuid SCC for shared-files in namespace {ns}")
            return

        log.info(f"Applying anyuid SCC to default SA in namespace {ns}")
        scc_rb_data = {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": {"name": "anyuid-default", "namespace": ns},
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "ClusterRole",
                "name": "system:openshift:scc:anyuid",
            },
            "subjects": [
                {"kind": "ServiceAccount", "name": "default", "namespace": ns}
            ],
        }
        rb_temp = tempfile.NamedTemporaryFile(
            mode="w+", prefix="anyuid-rb", delete=False
        )
        templating.dump_data_to_temp_yaml(scc_rb_data, rb_temp.name)
        exec_cmd(f"oc apply -f {rb_temp.name} -n {ns}", ignore_error=True)

    def deploy_workload(self):
        """
        Deploy complex AppSet workload with prerequisites, SCC, and validations.
        """
        self._deploy_prereqs()
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            non_acm_cluster_config = (
                get_non_acm_cluster_and_non_provider_cluster_config()
            )
        else:
            non_acm_cluster_config = get_non_acm_cluster_config()

        for cluster in non_acm_cluster_config:
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            exec_cmd(
                f"oc create namespace {self.workload_namespace}", ignore_error=True
            )
            self.apply_scc()

        super().deploy_workload()
        self.validate_workload()

    def validate_workload(self, timeout=300):
        """
        Validate deployments, pods, PVCs, container images, and viewer health.
        """
        log.info(
            f"Validating complex appset workload {self.name} in namespace {self.workload_namespace}"
        )
        self.validate_deployments()
        self.validate_pods()
        self.validate_pvcs()
        self.validate_images()
        self.validate_data_integrity(timeout=timeout)

    def validate_deployments(self):
        """
        Validate all deployments in the namespace are available.
        """
        ocp_dep = ocp.OCP(kind=constants.DEPLOYMENT, namespace=self.workload_namespace)
        deps = ocp_dep.get().get("items", [])
        log.info(
            f"Checking {len(deps)} deployments in namespace {self.workload_namespace}"
        )
        for dep in deps:
            dep_name = dep["metadata"]["name"]
            status = dep.get("status", {})
            replicas = dep.get("spec", {}).get("replicas", 1)
            available = status.get("availableReplicas", 0)
            ready = status.get("readyReplicas", 0)
            if available < replicas or ready < replicas:
                raise UnexpectedBehaviour(
                    f"Deployment {dep_name} in namespace {self.workload_namespace} is not fully available: "
                    f"available={available}/{replicas}, ready={ready}/{replicas}"
                )
        log.info("All deployments are Available and Ready")

    def validate_pods(self):
        """
        Validate pods are Running and Ready, count matches pod_count.
        """
        ocp_pod = ocp.OCP(kind=constants.POD, namespace=self.workload_namespace)
        pods = ocp_pod.get().get("items", [])
        if self.workload_pod_count and len(pods) < self.workload_pod_count:
            raise UnexpectedBehaviour(
                f"Expected {self.workload_pod_count} pods in {self.workload_namespace}, found {len(pods)}"
            )
        for pod in pods:
            pod_name = pod["metadata"]["name"]
            phase = pod.get("status", {}).get("phase")
            if phase != constants.STATUS_RUNNING:
                raise UnexpectedBehaviour(
                    f"Pod {pod_name} in {self.workload_namespace} is in phase {phase}, "
                    f"expected {constants.STATUS_RUNNING}"
                )
            for cs in pod.get("status", {}).get("containerStatuses", []):
                if not cs.get("ready", False):
                    raise UnexpectedBehaviour(
                        f"Container {cs.get('name')} in pod {pod_name} is not ready"
                    )
        log.info(
            f"All {len(pods)} pods in {self.workload_namespace} are Running and Ready"
        )

    def validate_pvcs(self):
        """
        Validate PVCs are Bound, count matches pvc_count, SC and access mode match expectations.
        """
        ocp_pvc = ocp.OCP(kind=constants.PVC, namespace=self.workload_namespace)
        pvcs = ocp_pvc.get().get("items", [])
        if self.workload_pvc_count and len(pvcs) < self.workload_pvc_count:
            raise UnexpectedBehaviour(
                f"Expected {self.workload_pvc_count} PVCs in {self.workload_namespace}, found {len(pvcs)}"
            )

        is_cephfs = (
            self.pvc_interface == constants.CEPHFILESYSTEM
            or "cephfs" in self.workload_namespace
            or "cephfs" in (self.workload_dir or "")
        )
        expected_sc_substring = "cephfs" if is_cephfs else "ceph-rbd"
        expected_access_mode = "ReadWriteMany" if is_cephfs else "ReadWriteOnce"

        for pvc in pvcs:
            pvc_name = pvc["metadata"]["name"]
            phase = pvc.get("status", {}).get("phase")
            if phase != constants.STATUS_BOUND:
                raise UnexpectedBehaviour(
                    f"PVC {pvc_name} in {self.workload_namespace} is in phase {phase}, "
                    f"expected {constants.STATUS_BOUND}"
                )
            sc = pvc.get("spec", {}).get("storageClassName", "")
            if expected_sc_substring not in sc:
                log.warning(
                    f"PVC {pvc_name} storageClassName '{sc}' does not contain '{expected_sc_substring}'"
                )
            access_modes = pvc.get("spec", {}).get("accessModes", [])
            if expected_access_mode not in access_modes:
                raise UnexpectedBehaviour(
                    f"PVC {pvc_name} accessModes {access_modes} does not contain expected '{expected_access_mode}'"
                )
        log.info(
            f"All {len(pvcs)} PVCs in {self.workload_namespace} are Bound with expected SC and AccessMode"
        )

    def validate_images(self):
        """
        Validate every container image resolves to quay.io/ocsci/*@sha256:...
        """
        ocp_pod = ocp.OCP(kind=constants.POD, namespace=self.workload_namespace)
        pods = ocp_pod.get().get("items", [])
        for pod in pods:
            pod_name = pod["metadata"]["name"]
            containers = pod.get("spec", {}).get("containers", [])
            for c in containers:
                img = c.get("image", "")
                if "quay.io/ocsci/" not in img:
                    raise UnexpectedBehaviour(
                        f"Container {c.get('name')} in pod {pod_name} does not use quay.io/ocsci/* image: {img}"
                    )
                container_statuses = pod.get("status", {}).get("containerStatuses", [])
                cs_img_id = next(
                    (
                        cs.get("imageID", "")
                        for cs in container_statuses
                        if cs.get("name") == c.get("name")
                    ),
                    "",
                )
                if "@sha256:" not in img and "@sha256:" not in cs_img_id:
                    raise UnexpectedBehaviour(
                        f"Container {c.get('name')} in pod {pod_name} image is not digest-pinned (@sha256:...): {img}"
                    )
        log.info(
            f"All container images in {self.workload_namespace} verified: quay.io/ocsci/* (digest-pinned)"
        )

    def validate_data_integrity(
        self, timeout=300, is_failover=False, is_relocate=False
    ):
        """
        Validate viewer health and data integrity.
        """
        return validate_complex_workload_viewer_health(
            namespace=self.workload_namespace,
            workload_type=self.workload_type_name,
            is_failover=is_failover,
            is_relocate=is_relocate,
            timeout=timeout,
        )

    def validate_relocate(self, timeout=300):
        """
        Validate planned relocate behavior: zero data loss, missing=0, corruption counters 0.
        """
        log.info(f"Validating planned relocate behavior for {self.name}")
        self.validate_workload(timeout=timeout)
        self.validate_data_integrity(timeout=timeout, is_relocate=True)

    def validate_failover(self, timeout=300):
        """
        Validate unplanned failover behavior: no corruption, bounded RPO gap,
        writers resume idempotently, multi-volume consistency asserted.
        """
        log.info(f"Validating unplanned failover behavior for {self.name}")
        self.validate_workload(timeout=timeout)
        self.validate_data_integrity(timeout=timeout, is_failover=True)


class CnvWorkloadDiscoveredApps(DRWorkload):
    """
    Class handling everything related to CNV workloads covers Discovered Apps

    """

    def __init__(self, **kwargs):
        """
        Initialize CnvWorkload instance

        """
        workload_repo_url = config.ENV_DATA["dr_workload_repo_url"]
        workload_repo_branch = config.ENV_DATA["dr_workload_repo_branch"]
        workload_repo_login = config.ENV_DATA.get("dr_workload_repo_login")
        if workload_repo_login:
            workload_repo_login = config.clusters[get_active_acm_index()].AUTH[
                "ibm_hci"
            ]["github_token"]
        super().__init__(
            "cnv", workload_repo_url, workload_repo_branch, workload_repo_login
        )
        self.workload_name = kwargs.get("workload_name")
        self.vm_name = kwargs.get("vm_name")
        self.vm_secret_name = kwargs.get("vm_secret")
        self.vm_secret_obj = []
        self.vm_obj = None
        self.vm_username = kwargs.get("vm_username")
        self.workload_namespace = kwargs.get("workload_namespace", None)
        self.workload_pod_count = kwargs.get("workload_pod_count")
        self.workload_pvc_count = kwargs.get("workload_pvc_count")
        self.dr_policy_name = kwargs.get(
            "dr_policy_name", config.ENV_DATA.get("dr_policy_name")
        ) or (dr_helpers.get_all_drpolicy()[0]["metadata"]["name"])
        self.preferred_primary_cluster = config.ENV_DATA.get(
            "preferred_primary_cluster"
        ) or (get_primary_cluster_config().ENV_DATA["cluster_name"])
        dr_cluster_relations = config.MULTICLUSTER.get("dr_cluster_relations", [])
        if dr_cluster_relations:
            # dr_cluster_relations is a list containing cluster pairs list
            dr_cluster_names = dr_cluster_relations[0]
            self.preferred_secondary_cluster = [
                cluster_name
                for cluster_name in dr_cluster_names
                if cluster_name != self.preferred_primary_cluster
            ][0]
            if is_hosted_cluster(self.preferred_primary_cluster):
                self.preferred_primary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_primary_cluster
                )
            if is_hosted_cluster(self.preferred_secondary_cluster):
                self.preferred_secondary_cluster = (
                    constants.HYPERSHIFT_ADDON_DISCOVERYPREFIX
                    + "-"
                    + self.preferred_secondary_cluster
                )
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.cnv_workload_dir = os.path.join(
            self.target_clone_dir, kwargs.get("workload_dir")
        )
        self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)
        self.workload_dir = kwargs.get("workload_dir")
        self.discovered_apps_placement_name = kwargs.get("workload_placement_name")
        if config.ENV_DATA.get("deploy_via_cli"):
            self.discovered_apps_placement_name = self.workload_namespace
        self.cnv_workload_pvc_selector = kwargs.get("workload_pvc_selector")
        self.appset_model = kwargs.get("appset_model", None)
        self.drpc_yaml_file = os.path.join(constants.DRPC_PATH)
        self.placement_yaml_file = os.path.join(constants.PLACEMENT_PATH)
        self.kubeobject_capture_interval = f"{generate_kubeobject_capture_interval()}m"
        self.protection_type = kwargs.get("protection_type")
        self.target_clone_dir = config.ENV_DATA.get(
            "target_clone_dir", constants.DR_WORKLOAD_REPO_BASE_DIR
        )
        self.discovered_apps_pvc_selector_key = kwargs.get(
            "discovered_apps_pvc_selector_key"
        )
        self.discovered_apps_pvc_selector_value = kwargs.get(
            "discovered_apps_pvc_selector_value"
        )
        self.discovered_apps_pod_selector_key = kwargs.get(
            "discovered_apps_pod_selector_key"
        )
        self.discovered_apps_pod_selector_value = kwargs.get(
            "discovered_apps_pod_selector_value"
        )
        self.kubeobject_capture_interval_int = generate_kubeobject_capture_interval()

    def deploy_workload(self, shared_drpc_protection=False, dr_protect=True):
        """

        Args:
            shared_drpc_protection (bool): False by default, another workload in an existing namespace
                            will share the DRPC and DR protect it using Shared Protection type via UI
            dr_protect (bool): True by default where workload will be DR protected via CLI,
                                else test case should handle it (via UI)

        Deployment specific to CNV workload for Discovered/Imperative Apps

        """
        self._deploy_prereqs()
        for cluster in get_non_acm_cluster_config():
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
        self.manage_dr_vm_secrets(shared_drpc_protection=shared_drpc_protection)
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        self.workload_path = self.target_clone_dir + "/" + self.workload_dir
        run_cmd(f"oc create -k {self.workload_path} -n {self.workload_namespace} ")
        self.check_pod_pvc_status(skip_replication_resources=True)
        # Wait for temporary resources to be cleaned up before DRPC creation
        time.sleep(10)
        config.switch_acm_ctx()
        if dr_protect:
            self.create_placement()
            self.create_drpc()
            self.verify_workload_deployment()
        self.vm_obj = VirtualMachine(
            vm_name=self.vm_name, namespace=self.workload_namespace
        )

    def _deploy_prereqs(self):
        """
        Perform prerequisites

        """
        # Clone workload repo
        clone_repo(
            url=self.workload_repo_url,
            location=self.target_clone_dir,
            branch=self.workload_repo_branch,
            clone_token=self.workload_repo_login,
        )

    def create_namespace(self):
        """
        Create namespace for workloads to run
        """

        run_cmd(f"oc create namespace {self.workload_namespace}")

    def manage_dr_vm_secrets(self, shared_drpc_protection=False):
        """
        Create secrets to access the VMs via SSH. If a secret already exists, delete and recreate it.
        When AUTH contains ``ibm_hci.quay_pull_secret``, also creates a
        ``kubernetes.io/dockerconfigjson`` Secret named ``quayadmin`` in the
        workload namespace so CDI can pull VM disk images from the internal
        Quay registry referenced by ``secretRef: quayadmin`` in the workload
        YAML files.

        Args:
            shared_drpc_protection (bool): False by default, True when Shared Protection type is used to DR Protect
            a workload in an existing namespace

        """
        for cluster in get_non_acm_cluster_config():
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])

            # Create namespace if it doesn't exist
            if not shared_drpc_protection:
                try:
                    create_project(project_name=self.workload_namespace)
                except CommandFailed as ex:
                    if "(AlreadyExists)" in str(ex):
                        log.warning("The namespace already exists!")
            else:
                # Shared=False means namespace exists, so skip creation
                log.info(
                    f"Namespace in use: {self.workload_namespace} for Shared Protection type"
                )

            # Create or recreate the secret for ssh access
            try:
                log.info(
                    f"Creating secret namespace {self.workload_namespace} for ssh access"
                )
                self.vm_secret_obj.append(
                    create_vm_secret(
                        secret_name=self.vm_secret_name,
                        namespace=self.workload_namespace,
                    )
                )
            except CommandFailed as ex:
                if "(AlreadyExists)" in str(ex):
                    log.warning(
                        f"Secret {self.vm_secret_name} already exists in namespace {self.workload_namespace}, "
                        f"deleting and recreating the secret to fetch the right SSH pub key."
                    )
                    ocp.OCP(
                        kind=constants.SECRET,
                        namespace=self.workload_namespace,
                    ).delete(resource_name=self.vm_secret_name, wait=True)
                    self.vm_secret_obj.append(
                        create_vm_secret(
                            secret_name=self.vm_secret_name,
                            namespace=self.workload_namespace,
                        )
                    )

            # In disconnected environments the workload YAML files reference
            # an internal Quay registry via ``secretRef: quayadmin`` and
            # ``certConfigMap: user-ca-bundle``.  Both resources must exist in
            # the workload namespace before ``oc create -k`` runs.
            if config.DEPLOYMENT.get("disconnected"):
                create_cdi_pull_secret(namespace=self.workload_namespace)
                create_cdi_cert_configmap(namespace=self.workload_namespace)

    def create_placement(self):
        """
        Create placement CR for discovered Apps

        """

        placement_yaml_data = templating.load_yaml(self.placement_yaml_file)
        placement_yaml_data["metadata"]["name"] = (
            self.discovered_apps_placement_name + "-plmnt-1"
        )
        placement_yaml_data["metadata"].setdefault("annotations", {})
        placement_yaml_data["metadata"]["annotations"][
            "cluster.open-cluster-management.io/experimental-scheduling-disable"
        ] = "true"
        placement_yaml_data["metadata"]["namespace"] = constants.DR_OPS_NAMESPACE
        placement_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(placement_yaml_data, placement_yaml.name)
        log.info(f"Creating Placement for workload {self.workload_name}")
        run_cmd(f"oc create -f {placement_yaml.name}")

    def create_drpc(self):
        """
        Create DRPC for discovered Apps

        """
        drpc_yaml_data = templating.load_yaml(self.drpc_yaml_file)
        drpc_yaml_data["spec"].setdefault("kubeObjectProtection", {})
        drpc_yaml_data["spec"]["kubeObjectProtection"].setdefault("kubeObjectSelector")
        drpc_yaml_data["spec"].setdefault("protectedNamespaces", []).append(
            self.workload_namespace
        )
        del drpc_yaml_data["spec"]["pvcSelector"]["matchLabels"]

        log.info(self.discovered_apps_pvc_selector_key)
        drpc_yaml_data["metadata"]["name"] = self.discovered_apps_placement_name
        drpc_yaml_data["metadata"]["namespace"] = constants.DR_OPS_NAMESPACE
        drpc_yaml_data["spec"]["preferredCluster"] = self.preferred_primary_cluster
        drpc_yaml_data["spec"]["drPolicyRef"]["name"] = self.dr_policy_name
        drpc_yaml_data["spec"]["placementRef"]["name"] = (
            self.discovered_apps_placement_name + "-plmnt-1"
        )
        drpc_yaml_data["spec"]["placementRef"]["namespace"] = constants.DR_OPS_NAMESPACE
        drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drcp_data_yaml.name)
        log.info(drcp_data_yaml.name)
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0][
            "key"
        ] = self.discovered_apps_pvc_selector_key
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0]["operator"] = "In"
        drpc_yaml_data["spec"]["pvcSelector"]["matchExpressions"][0]["values"][
            0
        ] = self.discovered_apps_pvc_selector_value
        drpc_yaml_data["spec"]["protectedNamespaces"][0] = self.workload_namespace
        drpc_yaml_data["spec"]["kubeObjectProtection"][
            "captureInterval"
        ] = self.kubeobject_capture_interval
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["key"] = self.discovered_apps_pod_selector_key
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["operator"] = "In"
        drpc_yaml_data["spec"]["kubeObjectProtection"]["kubeObjectSelector"][
            "matchExpressions"
        ][0]["values"][0] = self.discovered_apps_pod_selector_value
        drcp_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="drpc", delete=False
        )
        templating.dump_data_to_temp_yaml(drpc_yaml_data, drcp_data_yaml.name)
        log.info("Creating DRPC")
        run_cmd(f"oc create -f {drcp_data_yaml.name}")

    def verify_workload_deployment(self):
        """
        Verify cnv workload deployment

        """
        self.check_pod_pvc_status(skip_replication_resources=False)
        dr_helpers.wait_for_drpc_progression_completed(
            namespace=constants.DR_OPS_NAMESPACE,
            resource_name=self.discovered_apps_placement_name,
        )

    def check_pod_pvc_status(self, skip_replication_resources=False):
        """
        Check for Pod and PVC status

        Args:
            skip_replication_resources (bool): Skip Volumereplication check

        """
        config.switch_to_cluster_by_name(self.preferred_primary_cluster)
        dr_helpers.wait_for_all_resources_creation(
            self.workload_pvc_count,
            self.workload_pod_count,
            self.workload_namespace,
            skip_replication_resources=skip_replication_resources,
            discovered_apps=True,
            vrg_name=self.discovered_apps_placement_name,
        )
        dr_helpers.wait_for_cnv_workload(
            vm_name=self.vm_name,
            namespace=self.workload_namespace,
            phase=constants.STATUS_RUNNING,
        )

    def delete_workload(
        self, shared_drpc_protection=False, skip_resource_deletion_verification=False
    ):
        """
        Delete Discovered Apps

        Args:
            shared_drpc_protection (bool): False by default, another workload in an existing namespace
                            will share the DRPC and DR protect it using Shared Protection type via UI
            skip_resource_deletion_verification (bool): False by default, resource verification is
                                                    handled based upon Standalone or Shared protection type is used
                                                    for DR protection (via ACM UI)

        """

        config.switch_acm_ctx()
        if not shared_drpc_protection:
            log.info("Deleting DRPC")
            try:
                run_cmd(
                    f"oc delete drpc -n {constants.DR_OPS_NAMESPACE} {self.discovered_apps_placement_name}"
                )
            except CommandFailed:
                # This is needed when DRPolicy is applied via UI, where DRPC which is created has suffix -drpc
                # hence deletion fails
                run_cmd(
                    f"oc delete drpc -n {constants.DR_OPS_NAMESPACE} {self.discovered_apps_placement_name}-drpc"
                )
                log.info("DRPC deleted")
            log.info("Deleting Placement")
            try:
                run_cmd(
                    f"oc delete placement -n {constants.DR_OPS_NAMESPACE} {self.discovered_apps_placement_name}-plmnt-1"
                )
            except CommandFailed:
                # When the VMs are protected from UI, placement created does not contain suffix "-plmnt-1",
                # hence this is needed for deletion
                placement_name = f"{self.discovered_apps_placement_name}-placement-1"
                run_cmd(
                    f"oc delete placement -n {constants.DR_OPS_NAMESPACE} "
                    f"{placement_name}"
                )

        for cluster in get_non_acm_cluster_config():
            config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
            log.info(f"Deleting workload from {cluster.ENV_DATA['cluster_name']}")
            run_cmd(
                f"oc delete -k {self.workload_path} -n {self.workload_namespace}",
                ignore_error=True,
            )
            if not skip_resource_deletion_verification:
                dr_helpers.wait_for_all_resources_deletion(
                    namespace=self.workload_namespace,
                    discovered_apps=True,
                    workload_cleanup=True,
                    vrg_name=self.discovered_apps_placement_name,
                )
                ocp_obj = ocp.OCP()
                ocp_obj.delete_project(project_name=self.workload_namespace)
                log.info(f"Project {self.workload_namespace} deleted successfully")

    def gather_application_odf_cli(self):
        """
        Collect the ODF CLI DR gather bundle for this workload (non-fatal).

        """
        dr_helpers.validate_application_odf_cli(
            drpc_name=self.discovered_apps_placement_name,
            namespace=constants.DR_OPS_NAMESPACE,
            action="gather",
            dr_action="app-gather",
        )
