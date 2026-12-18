"""
This module contains platform specific methods and classes for deployment
on vSphere platform
"""

import glob
import json
import logging
import os
import gzip
from shutil import rmtree, copyfile
from subprocess import TimeoutExpired
import time

import requests
import base64

from botocore.exceptions import ClientError
from ping3 import ping
import tempfile
import hcl2
import yaml
import re
import shutil
import boto3

from pyVmomi import vmodl
from ocs_ci.deployment.helpers.vsphere_helpers import VSPHEREHELPERS
from ocs_ci.deployment.helpers.prechecks import VSpherePreChecks
from ocs_ci.deployment.helpers.external_cluster_helpers import (
    ExternalCluster,
    get_external_cluster_client,
    remove_csi_users,
)
from ocs_ci.deployment.install_ocp_on_rhel import OCPINSTALLRHEL
from ocs_ci.deployment.ocp import OCPDeployment as BaseOCPDeployment
from ocs_ci.deployment.terraform import Terraform
from ocs_ci.framework import config
from ocs_ci.ocs import constants, defaults, exceptions
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    RDMDiskNotFound,
    PassThroughEnabledDeviceNotFound,
    UnexpectedDeploymentConfiguration,
)
from ocs_ci.ocs.node import (
    get_node_internal_ips,
    get_node_ips,
    get_typed_worker_nodes,
    remove_nodes,
    wait_for_nodes_status,
    get_nodes,
)
from ocs_ci.utility.json import SetToListJSONEncoder
from ocs_ci.utility.proxy import update_kubeconfig_with_proxy_url_for_client
from ocs_ci.utility import templating, version
from ocs_ci.utility.ssl_certs import get_root_ca_cert
from ocs_ci.ocs.openshift_ops import OCP
from ocs_ci.ocs.resources.pv import get_all_pvs
from ocs_ci.ocs.resources.pvc import (
    scale_down_pods_and_remove_pvcs,
)
from ocs_ci.utility.aws import AWS
from ocs_ci.utility.bootstrap import gather_bootstrap
from ocs_ci.utility.csr import approve_pending_csr, wait_for_all_nodes_csr_and_approve
from ocs_ci.utility.ipam import IPAM
from ocs_ci.utility.load_balancer import LoadBalancer
from ocs_ci.utility.retry import retry
from ocs_ci.utility.templating import (
    dump_data_to_json,
    Templating,
    json_to_dict,
)
from ocs_ci.utility.utils import (
    clone_repo,
    convert_yaml2tfvars,
    create_directory_path,
    mirror_image,
    read_file_as_str,
    replace_content_in_file,
    run_cmd,
    exec_cmd,
    upload_file,
    wait_for_co,
    get_infra_id,
    get_ocp_version,
    get_openshift_installer,
    get_terraform,
    set_aws_region,
    get_terraform_ignition_provider,
    get_ocp_upgrade_history,
    download_with_retries,
    expose_ocp_version_safe,
    is_ocp_version_gaed,
)
from ocs_ci.utility.vsphere import VSPHERE as VSPHEREUtil
from semantic_version import Version
from .deployment import Deployment
from .flexy import FlexyVSPHEREUPI
from ocs_ci.utility.vsphere import VSPHERE
from ocs_ci.utility.connection import Connection
from ocs_ci.ocs.exceptions import ConnectivityFail
from ocs_ci.deployment import assisted_installer
from ocs_ci.framework.logger_helper import log_step
from .helpers.hypershift_base import (
    HyperShiftBase,
    create_kubeadmin_password_file_hosted_cluster,
    create_kubeconfig_file_hosted_cluster,
    prepare_vsphere_agent_host_cluster_config,
    wait_for_hosted_cluster_available,
    wait_for_worker_nodes_ready,
)
from .hub_spoke import create_agent_service_config, create_patch_provisioning
from .mce import set_mirror_registry_configmap
from ..helpers.helpers import change_default_storageclass
from ..utility.version import get_ocp_ga_version

logger = logging.getLogger(__name__)

__all__ = ["VSPHEREUPI", "VSPHEREIPI", "VSPHEREAI", "VSPHEREAgentAI"]


class VSPHEREBASE(Deployment):

    def __init__(self):
        """
        This would be base for both IPI and UPI deployment
        """
        super(VSPHEREBASE, self).__init__()
        self.region = config.ENV_DATA["region"]
        self.server = config.ENV_DATA["vsphere_server"]
        self.user = config.ENV_DATA["vsphere_user"]
        self.password = config.ENV_DATA["vsphere_password"]
        self.cluster = config.ENV_DATA["vsphere_cluster"]
        self.datacenter = config.ENV_DATA["vsphere_datacenter"]
        self.datastore = config.ENV_DATA["vsphere_datastore"]
        self.vsphere = VSPHEREUtil(self.server, self.user, self.password)
        self.upi_repo_path = os.path.join(constants.EXTERNAL_DIR, "installer")
        self.upi_scale_up_repo_path = os.path.join(
            constants.EXTERNAL_DIR, "openshift-misc"
        )
        self.cluster_launcer_repo_path = os.path.join(
            constants.EXTERNAL_DIR, "v4-scaleup"
        )
        os.environ["TF_LOG"] = config.ENV_DATA.get("TF_LOG_LEVEL", "TRACE")
        os.environ["TF_LOG_PATH"] = os.path.join(
            config.ENV_DATA.get("cluster_path"), config.ENV_DATA.get("TF_LOG_FILE")
        )

        # pre-checks for the vSphere environment
        # skip pre-checks for destroying cluster
        teardown = config.RUN["cli_params"].get("teardown")
        if not teardown:
            vsphere_prechecks = VSpherePreChecks()
            vsphere_prechecks.get_all_checks()

        self.ocp_version = get_ocp_version()
        config.ENV_DATA["ocp_version"] = self.ocp_version
        config.ENV_DATA["ocp_version_object"] = (
            version.get_semantic_ocp_version_from_config()
        )
        config.ENV_DATA["version_4_9_object"] = version.VERSION_4_9

        self.wait_time = 90
        self.infra_id = None

    def attach_disk(
        self,
        size=100,
        disk_type=constants.VM_DISK_TYPE,
        ssd=False,
        include_masters=False,
    ):
        """
        Add a new disk to worker nodes (and optionally master nodes).

        Args:
            size (int): Size of disk in GB (default: 100)
            ssd (bool): if True, mark disk as SSD
            include_masters (bool): if True, also add disks to control-plane VMs

        """
        deployment_type = config.ENV_DATA.get("deployment_type", "").lower()
        cluster_name = config.ENV_DATA.get("cluster_name")

        if deployment_type == "ipi":
            # IPI deployments create VMs directly in datacenter without resource pools
            # Use infra_id for precise filtering to avoid matching other clusters
            infra_id = get_infra_id(self.cluster_path)
            vms = self.vsphere.get_vms_by_string(infra_id)
        else:
            # UPI deployments use resource pools
            vms = self.vsphere.get_all_vms_in_pool(
                cluster_name, self.datacenter, self.cluster
            )

        for vm in vms:
            if "compute" in vm.name or (include_masters and "control-plane" in vm.name):
                self.vsphere.add_disks_with_same_size(
                    config.ENV_DATA.get("extra_disks", 1), vm, size, disk_type, ssd
                )

    def add_nodes(self):
        """
        Add new nodes to the cluster
        """
        # create separate directory for scale-up terraform data
        scaleup_terraform_data_dir = os.path.join(
            self.cluster_path,
            constants.TERRAFORM_DATA_DIR,
            constants.SCALEUP_TERRAFORM_DATA_DIR,
        )
        create_directory_path(scaleup_terraform_data_dir)
        logger.info(f"scale-up terraform data directory: {scaleup_terraform_data_dir}")

        # git clone repo from openshift-misc
        clone_repo(constants.VSPHERE_SCALEUP_REPO, self.upi_scale_up_repo_path)

        # git clone repo from v4-scaleup
        clone_repo(constants.VSPHERE_CLUSTER_LAUNCHER, self.cluster_launcer_repo_path)

        helpers = VSPHEREHELPERS()
        helpers.modify_scaleup_repo()

        config.ENV_DATA["vsphere_resource_pool"] = config.ENV_DATA.get("cluster_name")

        # sync guest time with host
        sync_time_with_host_file = helpers.get_host_file_for_time_sync()
        if config.ENV_DATA.get("sync_time_with_host"):
            sync_time_with_host(sync_time_with_host_file, True)

        # get the RHCOS worker list
        rhcos_ips = get_node_ips()
        logger.info(f"RHCOS IP's: {json.dumps(rhcos_ips)}")

        # generate terraform variable for scaling nodes
        self.scale_up_terraform_var = helpers.generate_terraform_vars_for_scaleup(
            rhcos_ips
        )

        # choose the vsphere_dir based on OCP version
        # generate cluster_info and config yaml files
        # for OCP version greater than 4.4
        vsphere_dir = os.path.join(
            constants.EXTERNAL_DIR,
            f"v4-scaleup/ocp4-rhel-scaleup/aos-{get_ocp_version(seperator='_')}/vsphere",
        )
        rhel_module = "rhel-worker"
        if Version.coerce(self.ocp_version) >= Version.coerce("4.5"):
            vsphere_dir = os.path.join(
                constants.CLUSTER_LAUNCHER_VSPHERE_DIR,
                f"aos-{get_ocp_version('_')}",
                "vsphere",
            )
            helpers.generate_cluster_info()
            helpers.generate_config_yaml()
            rhel_module = "RHEL_WORKER_LIST"

        # Add nodes using terraform
        scaleup_terraform_tfstate = os.path.join(
            scaleup_terraform_data_dir, "terraform.tfstate"
        )
        scaleup_terraform = Terraform(
            vsphere_dir, state_file_path=scaleup_terraform_tfstate
        )
        previous_dir = os.getcwd()
        os.chdir(scaleup_terraform_data_dir)
        scaleup_terraform.initialize()
        scaleup_terraform.apply(self.scale_up_terraform_var)

        out = scaleup_terraform.output(scaleup_terraform_tfstate, rhel_module)
        if config.ENV_DATA["folder_structure"]:
            rhel_worker_nodes = out.strip().replace('"', "").split(",")
        else:
            rhel_worker_nodes = json.loads(out)["value"]

        logger.info(f"RHEL worker nodes: {rhel_worker_nodes}")
        os.chdir(previous_dir)

        # Install OCP on rhel nodes
        rhel_install = OCPINSTALLRHEL(rhel_worker_nodes)
        rhel_install.prepare_rhel_nodes()
        rhel_install.execute_ansible_playbook()

        # Giving some time to settle down the new nodes
        time.sleep(self.wait_time)

        # wait for nodes to be in READY state
        wait_for_nodes_status(timeout=300)

    def delete_disks(self):
        """
        Delete the extra disks from all targeted cluster VMs.
        Includes master VMs when ec_default_pools + mark_masters_schedulable.
        """
        if config.ENV_DATA.get("sno"):
            vms = self.get_vms_by_string(self.datacenter, self.cluster, "sno")
        else:
            deployment_type = config.ENV_DATA.get("deployment_type", "").lower()
            cluster_name = config.ENV_DATA.get("cluster_name")
            include_masters = config.DEPLOYMENT.get(
                "ec_default_pools"
            ) and config.ENV_DATA.get("mark_masters_schedulable", True)

            if deployment_type == "ipi":
                # IPI deployments create VMs directly in datacenter without resource pools
                infra_id = get_infra_id(self.cluster_path)
                all_vms = self.vsphere.get_vms_by_string(infra_id)
            else:
                # UPI deployments use resource pools
                all_vms = self.vsphere.get_all_vms_in_pool(
                    cluster_name, self.datacenter, self.cluster
                )

            vms = [
                vm
                for vm in all_vms
                if "compute" in vm.name
                or (include_masters and "control-plane" in vm.name)
            ]
        if vms:
            for vm in vms:
                self.vsphere.remove_disks(vm)
        else:
            logger.debug("NO Resource Pool or VMs exists")

    def get_compute_vms(self, dc, cluster):
        """
        Gets the compute VM's from resource pool (UPI) or datacenter (IPI)

        Args:
            dc (str): Datacenter name
            cluster (str): Cluster name

        Returns:
            list: VM instance

        """
        deployment_type = config.ENV_DATA.get("deployment_type", "").lower()
        cluster_name = config.ENV_DATA.get("cluster_name")

        if deployment_type == "ipi":
            # IPI deployments create VMs directly in datacenter without resource pools
            infra_id = get_infra_id(self.cluster_path)
            all_vms = self.vsphere.get_vms_by_string(infra_id)
            return [vm for vm in all_vms if "compute" in vm.name or "rhel" in vm.name]
        elif self.vsphere.is_resource_pool_exist(
            cluster_name, self.datacenter, self.cluster
        ):
            # UPI deployments use resource pools
            vms = self.vsphere.get_all_vms_in_pool(cluster_name, dc, cluster)
            return [vm for vm in vms if "compute" in vm.name or "rhel" in vm.name]
        return []

    def get_vms_by_string(self, dc, cluster, vm_string_to_match):
        """
        Gets the VM's from resource pool (UPI) or datacenter (IPI) matching a string

        Args:
            dc (str): Datacenter name
            cluster (str): Cluster name
            vm_string_to_match (str): string to match the VM's like "compute", "sno" etc

        Returns:
            list: VM instance

        """
        deployment_type = config.ENV_DATA.get("deployment_type", "").lower()
        cluster_name = config.ENV_DATA.get("cluster_name")

        if deployment_type == "ipi":
            # IPI deployments create VMs directly in datacenter without resource pools
            infra_id = get_infra_id(self.cluster_path)
            all_vms = self.vsphere.get_vms_by_string(infra_id)
            return [vm for vm in all_vms if vm_string_to_match in vm.name]
        elif self.vsphere.is_resource_pool_exist(
            cluster_name, self.datacenter, self.cluster
        ):
            # UPI deployments use resource pools
            vms = self.vsphere.get_all_vms_in_pool(cluster_name, dc, cluster)
            return [vm for vm in vms if vm_string_to_match in vm.name]
        return []

    def add_rdm_disks(self):
        """
        Attaches RDM disk to the compute nodes

        Raises:
            RDMDiskNotFound: In case there is no disks found on host

        """
        logger.info("Adding RDM disk to all compute nodes")
        datastore_type = self.vsphere.get_datastore_type_by_name(
            self.datastore, self.datacenter
        )

        compute_vms = self.get_compute_vms(self.datacenter, self.cluster)
        for vm in compute_vms:
            host = self.vsphere.get_host(vm)
            logger.info(f"{vm.name} belongs to host {host.name}")
            devices_available = self.vsphere.available_storage_devices(
                host, datastore_type=datastore_type
            )
            if not devices_available:
                raise RDMDiskNotFound

            # Erase the partition on the disk before adding to node
            device = devices_available[0]
            self.vsphere.erase_partition(host, device)

            # Attach RDM disk to node
            self.attach_rdm_disk(vm, device)

    def attach_rdm_disk(self, vm, device_name):
        """
        Attaches RDM disk to host

        Args:
            vm (vim.VirtualMachine): VM instance
            device_name (str): Device name to add to VM.
                e.g:"/vmfs/devices/disks/naa.600304801b540c0125ef160f3048faba"

        """
        self.vsphere.add_rdm_disk(vm, device_name)

    def add_vmdk_disks(self):
        """
        Attach VMDK disks to all worker nodes (and master nodes when EC with
        schedulable masters is configured), skipping if sufficient disks
        already exist (idempotent).

        Reads device_size, provision_type, extra_disks, hdd_disks, and
        deploy_multiple_device_classes from config. Checks existing non-boot
        disks via disks_available_to_cleanup before attaching to avoid
        duplicates on re-runs.
        """
        ssd_disk = True
        if config.ENV_DATA.get("hdd_disks"):
            ssd_disk = False
        device_size = config.ENV_DATA.get("device_size", defaults.DEVICE_SIZE)
        provision_type = config.DEPLOYMENT.get("provision_type", constants.VM_DISK_TYPE)
        multiple_device_classes = config.DEPLOYMENT.get(
            "deploy_multiple_device_classes"
        )
        include_masters = config.DEPLOYMENT.get(
            "ec_default_pools"
        ) and config.ENV_DATA.get("mark_masters_schedulable", True)

        from ocs_ci.deployment.helpers.baremetal_disk_helpers import (
            disks_available_to_cleanup,
        )

        target_nodes = get_nodes(node_type=constants.WORKER_MACHINE)
        if include_masters:
            target_nodes += get_nodes(node_type=constants.MASTER_MACHINE)
        extra_disks = config.ENV_DATA.get("extra_disks", 1)
        total_available_disks = sum(
            len(disks_available_to_cleanup(n)) for n in target_nodes
        )
        logger.info(
            "Total available (non-boot) disks across %s nodes: %s",
            "all" if include_masters else constants.WORKER_MACHINE,
            total_available_disks,
        )

        expected_disks = len(target_nodes) * extra_disks
        if total_available_disks < expected_disks:
            self.attach_disk(
                device_size,
                provision_type,
                ssd=ssd_disk,
                include_masters=include_masters,
            )
        else:
            logger.info(
                "Nodes already have %s available disks, skipping first "
                "disk attachment",
                total_available_disks,
            )

        if multiple_device_classes:
            if total_available_disks < expected_disks * 2:
                logger.info("Attaching additional disks for the second device class")
                second_device_size = config.ENV_DATA.get(
                    "second_device_size", device_size
                )
                self.attach_disk(
                    second_device_size,
                    provision_type,
                    ssd=ssd_disk,
                    include_masters=include_masters,
                )
            else:
                logger.info(
                    "Workers already have %s available disks, skipping "
                    "second device class disk attachment",
                    total_available_disks,
                )

    def add_pci_devices(self):
        """
        Attach PCI devices to compute nodes

        Raises:
            PassThroughEnabledDeviceNotFound: In case there is no passthrough enabled device
                not found on host

        """
        logger.info("Adding PCI devices to all compute nodes")
        compute_vms = self.get_compute_vms(self.datacenter, self.cluster)
        for vm in compute_vms:
            passthrough_enabled_device = self.vsphere.get_passthrough_enabled_devices(
                vm
            )[0]
            if not passthrough_enabled_device:
                raise PassThroughEnabledDeviceNotFound

            # power off the VM before adding PCI device
            self.vsphere.poweroff_vms([vm])

            # add PCI device
            self.vsphere.add_pci_device(vm, passthrough_enabled_device)

            # power on the VM
            self.vsphere.poweron_vms([vm])

    def post_destroy_checks(self):
        """
        Post destroy checks on cluster
        """
        pool = config.ENV_DATA["cluster_name"]
        try:
            rp_exists = self.vsphere.is_resource_pool_exist(
                pool, self.datacenter, self.cluster
            )
        except vmodl.fault.ManagedObjectNotFound as e:
            if "has already been deleted or has not been completely created" in str(e):
                rp_exists = False
            else:
                raise
        if rp_exists:
            logger.warning(f"Resource pool {pool} exists even after destroying cluster")
            self.vsphere.destroy_pool(pool, self.datacenter, self.cluster)
        else:
            logger.info(
                f"Resource pool {pool} does not exist in " f"cluster {self.cluster}"
            )
        # destroy the folder in templates
        template_folder = get_infra_id(self.cluster_path)
        self.vsphere.destroy_folder(template_folder, self.cluster, self.datacenter)
        # Use infra_id captured before destroy operation
        if self.infra_id:
            template_folder = self.infra_id
            self.vsphere.destroy_folder(template_folder, self.cluster, self.datacenter)

            # delete storage policy created by OCP installer
            # Storage policy name format: openshift-storage-policy-<infraID>
            storage_policy_name = f"openshift-storage-policy-{self.infra_id}"
            logger.info(f"Deleting storage policy: {storage_policy_name}")
            deleted = self.vsphere.delete_storage_policy_by_exact_name(
                storage_policy_name
            )
            if deleted:
                logger.info(
                    f"Successfully deleted storage policy: {storage_policy_name}"
                )
            else:
                logger.info(
                    f"Storage policy not found or failed to delete: {storage_policy_name}"
                )

            # delete tag and tag category created by OCP installer
            tag_name = self.infra_id
            tag_category_name = f"openshift-{self.infra_id}"
            logger.info(
                f"Deleting tag '{tag_name}' from category '{tag_category_name}'"
            )
            self.vsphere.delete_tag(tag_name, tag_category_name)
            logger.info(f"Deleting tag category '{tag_category_name}'")
            self.vsphere.delete_tag_category(tag_category_name)
        else:
            logger.warning(
                "infra_id not available, skipping folder, storage policy,"
                " tag, and tag category deletion"
            )

        # remove .terraform directory ( this is only to reclaim space )
        terraform_plugins_dir = os.path.join(
            config.ENV_DATA["cluster_path"],
            constants.TERRAFORM_DATA_DIR,
            constants.TERRAFORM_PLUGINS_DIR,
        )
        rmtree(terraform_plugins_dir, ignore_errors=True)

    def check_cluster_existence(self, cluster_name_prefix):
        """
        Check cluster existence according to cluster name prefix

        Args:
            cluster_name_prefix (str): The cluster name prefix to look for

        Returns:
            bool: True if a cluster with the same name prefix already exists,
                False otherwise

        """
        cluster_name_pattern = cluster_name_prefix
        rp_exist = self.vsphere.is_resource_pool_prefix_exist(
            cluster_name_pattern, self.datacenter, self.cluster
        )
        if rp_exist:
            logger.error(
                f"Resource pool with the prefix of {cluster_name_prefix} was found"
            )
            return True
        else:
            return False


class VSPHEREUPI(VSPHEREBASE):
    """
    A class to handle vSphere UPI specific deployment
    """

    def __init__(self):
        super(VSPHEREUPI, self).__init__()
        self.ipam = config.ENV_DATA.get("ipam")
        self.token = config.ENV_DATA.get("ipam_token")
        self.cidr = config.ENV_DATA.get("machine_cidr")
        self.vm_network = config.ENV_DATA.get("vm_network")
        if (
            config.DEPLOYMENT.get("dual_stack")
            and config.DEPLOYMENT.get("primary_stack") == "ipv6"
        ):
            self.cidr = config.ENV_DATA.get("machine_cidr_ipv6", self.cidr)

    class OCPDeployment(BaseOCPDeployment):
        def __init__(self):
            super(VSPHEREUPI.OCPDeployment, self).__init__()
            self.public_key = {}
            self.upi_repo_path = os.path.join(constants.EXTERNAL_DIR, "installer")
            self.previous_dir = os.getcwd()

            # get OCP version
            ocp_version = get_ocp_version()

            # create terraform_data directory
            self.terraform_data_dir = os.path.join(
                self.cluster_path, constants.TERRAFORM_DATA_DIR
            )
            create_directory_path(self.terraform_data_dir)

            # Download terraform binary based on ocp version and
            # update the installer path in ENV_DATA
            # use "0.11.14" for releases below OCP 4.5
            terraform_version = config.DEPLOYMENT["terraform_version"]
            terraform_installer = get_terraform(version=terraform_version)
            config.ENV_DATA["terraform_installer"] = terraform_installer

            # Download terraform ignition provider
            # ignition provider dependancy from OCP 4.6
            if Version.coerce(ocp_version) >= Version.coerce("4.6"):
                get_terraform_ignition_provider(
                    self.terraform_data_dir, version=get_ignition_provider_version()
                )

            # Initialize Terraform
            self.terraform_work_dir = constants.VSPHERE_DIR
            self.terraform = Terraform(self.terraform_work_dir)

            self.folder_structure = False
            if Version.coerce(ocp_version) >= Version.coerce("4.5"):
                self.folder_structure = True
                config.ENV_DATA["folder_structure"] = self.folder_structure

        def deploy_prereq(self):
            """
            Pre-Requisites for vSphere UPI Deployment
            """
            super(VSPHEREUPI.OCPDeployment, self).deploy_prereq()
            # generate manifests
            if not self.sno:
                self.generate_manifests()

                # create chrony resource
                self.configure_chrony()

            # create ignitions
            self.create_ignitions()
            self.kubeconfig = os.path.join(
                self.cluster_path, config.RUN.get("kubeconfig_location")
            )
            self.terraform_var = os.path.join(
                config.ENV_DATA["cluster_path"],
                constants.TERRAFORM_DATA_DIR,
                "terraform.tfvars",
            )

            # git clone repo from openshift installer
            clone_openshift_installer()

            # comment sensitive variable as current terraform version doesn't support
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_11:
                comment_sensitive_var()

            # generate terraform variable file
            generate_terraform_vars_and_update_machine_conf()

            # Add shutdown_wait_timeout to VM's
            add_shutdown_wait_timeout()

            # enable hardware virtualization
            if config.ENV_DATA.get("enable_hw_virtualization"):
                enable_hardware_virtualization()

            # enable efi secure boot
            if config.ENV_DATA.get("enable_efi_secure_boot"):
                enable_efi_secure_boot()

            # sync guest time with host
            vm_file = (
                constants.VM_MAIN
                if self.folder_structure
                else constants.INSTALLER_MACHINE_CONF
            )
            if config.ENV_DATA.get("sync_time_with_host"):
                sync_time_with_host(vm_file, True)

        def create_sno_iso_and_upload(self):
            """
            Creating iso file with values for SNO deployment

            """
            # Getting ip from ipam
            ipam = IPAM(
                "address", config.ENV_DATA["ipam"], config.ENV_DATA["ipam_token"]
            )
            subnet = config.ENV_DATA["machine_cidr"].split("/")[0]
            config.ENV_DATA["vm_ip_address"] = ipam.assign_ip(
                f"{constants.SNO_NODE_NAME}.{config.ENV_DATA['cluster_name']}", subnet
            )
            logger.info(f"IP from ipam: {config.ENV_DATA['vm_ip_address']}")
            self.change_ignition_ip_and_hostname(config.ENV_DATA["vm_ip_address"])
            os.chdir(self.cluster_path)
            iso_url_data = run_cmd(f"{self.installer} coreos print-stream-json")
            resp = json.loads(iso_url_data)
            iso_url = resp["architectures"]["x86_64"]["artifacts"]["metal"]["formats"][
                "iso"
            ]["disk"]["location"]
            sno_image_name = f"{self.cluster_name}.iso"
            logger.info(f"Downloading rh-cos is {iso_url}")
            run_cmd(f"curl -L -o {sno_image_name} {iso_url}")

            # Installing and compiling coreos-installer with prereq
            run_cmd(f"curl -o {self.cluster_path}/rustup.sh {constants.RUST_URL} -sSf")
            os.chmod(f"{self.cluster_path}/rustup.sh", 448)
            run_cmd(f"{self.cluster_path}/rustup.sh -y")
            os.environ["PATH"] += os.pathsep + f"{os.path.expanduser('~')}/.cargo/bin"
            os.chdir(f"{constants.EXTERNAL_DIR}")
            coreos_installer_repo_path = os.path.join(
                constants.EXTERNAL_DIR,
                "coreos-installer",
            )
            clone_repo(
                url=constants.COREOS_INSTALLER_REPO,
                location=coreos_installer_repo_path,
                branch="main",
            )
            if os.path.isdir(f"{constants.EXTERNAL_DIR}/coreos-install"):
                shutil.rmtree(f"{constants.EXTERNAL_DIR}/coreos-install")
            os.mkdir(f"{constants.EXTERNAL_DIR}/coreos-install")
            os.chdir(f"{constants.EXTERNAL_DIR}/coreos-installer/")
            run_cmd("git checkout tags/v0.14.0")
            run_cmd("make")
            run_cmd(f"make install DESTDIR={constants.EXTERNAL_DIR}/coreos-install/")
            os.chdir(f"{self.cluster_path}")
            coreos_installer_exec = (
                f"{constants.EXTERNAL_DIR}/coreos-install/usr/bin/coreos-installer"
            )
            logger.info("coreos-installler installed successfully")
            run_cmd(
                f"{coreos_installer_exec} iso ignition embed -fi iso.ign {sno_image_name}"
            )

            # connecteing to vsanDataStore and uploading iso file
            vsphere = VSPHERE(
                config.ENV_DATA["vsphere_server"],
                config.ENV_DATA["vsphere_user"],
                config.ENV_DATA["vsphere_password"],
            )

            vsphere_content = vsphere.get_content
            client_cookie = vsphere_content.propertyCollector._stub.soapStub.cookie
            logger.info(f"this is the client cookie {client_cookie}")
            remote_file = sno_image_name
            resource = "/folder/ISO/" + remote_file
            params = {
                "dsName": config.ENV_DATA["vsphere_datastore"],
                "dcPath": config.ENV_DATA["vsphere_datacenter"],
            }
            http_url = (
                "https://" + config.ENV_DATA["vsphere_server"] + ":443" + resource
            )
            cookie_name = client_cookie.split("=", 1)[0]
            cookie_value = client_cookie.split("=", 1)[1].split(";", 1)[0]
            cookie_path = (
                client_cookie.split("=", 1)[1]
                .split(";", 1)[1]
                .split(";", 1)[0]
                .lstrip()
            )
            cookie_text = " " + cookie_value + "; $" + cookie_path
            # # Make a cookie
            cookie = dict()
            cookie[cookie_name] = cookie_text
            logger.info(cookie)
            verify_cert = False
            headers = {"Content-Type": "application/octet-stream"}
            with open(f"{self.cluster_path}/{sno_image_name}", "rb") as file_data:
                requests.put(
                    http_url,
                    params=params,
                    data=file_data,
                    headers=headers,
                    cookies=cookie,
                    verify=verify_cert,
                )
            logger.info(f"{sno_image_name} uploaded successfully to the VsanDataStore")
            logger.info(f"Removing iso {sno_image_name} from {self.cluster_path}")
            full_sno_image_path = os.path.join(self.cluster_path, sno_image_name)
            os.remove(full_sno_image_path)

        def change_ignition_ip_and_hostname(self, ip_address):
            """
            Embed into iso.ign ip address and hostname (sno-edge-0)
            args:
                ip_address (str): ip address we got from IPAM to embed inside iso"

            """
            logger.info(f"Changing {constants.SNO_BOOTSTRAP_IGN}")
            with open(f"{self.cluster_path}/{constants.SNO_BOOTSTRAP_IGN}", "r") as fn:
                ign_data = json.load(fn)
            gw = config.ENV_DATA["gateway"]
            dns = config.ENV_DATA["dns"]
            logger.info(f"adding {ip_address} and hostname into bootkube.sh")
            bootkube_source = []
            new_files = []
            for file in ign_data["storage"]["files"]:
                if file["path"] == "/usr/local/bin/bootkube.sh":
                    bootkube_source.append(
                        f'nmcli connection modify "Wired connection 1" '
                        f"ifname ens192 ipv4.method manual ipv4.addresses"
                        f" {ip_address}/23 gw4 {gw} ipv4.dns {dns}"
                        f' ipv4.dns-search "{self.cluster_name}.qe.rh-ocs.com"'
                    )
                    bootkube_source.append(
                        'nmcli con up "Wired connection 1" ifname ens192'
                    )
                    bootkube_source.append(
                        f"hostnamectl set-hostname {constants.SNO_NODE_NAME}"
                    )
                    pattern = re.compile(".*base64,(.*)")
                    result = pattern.search(file["contents"]["source"])
                    bootkube_base64_enc = result.group(1)
                    bootkube_base64_enc_encode_ascii = bootkube_base64_enc.encode(
                        "ascii"
                    )
                    bootkube_base64_decode = base64.b64decode(
                        bootkube_base64_enc_encode_ascii
                    )
                    bootkube_base64_enc_encode_clean = bootkube_base64_decode.decode(
                        "ascii"
                    )
                    bootkube_base64_script_array = (
                        bootkube_base64_enc_encode_clean.split("\n")
                    )
                    final_script_array = []
                    for script_line in bootkube_base64_script_array:
                        if "#!/usr/bin/env bash" in script_line:
                            final_script_array.append(script_line)
                            for nmcli_line in bootkube_source:
                                final_script_array.append(nmcli_line)
                            continue
                        final_script_array.append(script_line)
                    final_script = "\n".join(final_script_array)
                    final_script_ascii_enc = final_script.encode("ascii")
                    final_script_base64_ascii_encode = base64.b64encode(
                        final_script_ascii_enc
                    )
                    final_script_ready = final_script_base64_ascii_encode.decode(
                        "ascii"
                    )
                    source_new_content = (
                        f"data:text/plain;charset=utf-8;base64,{final_script_ready}"
                    )
                    file["contents"]["source"] = source_new_content
                    new_files.append(file)
                    continue
                new_files.append(file)
            ign_data["storage"]["files"] = new_files
            logger.info(f"adding {ip_address} to system network-manager")
            all_lines = []
            ens_file = open(
                f"{constants.TEMPLATE_DIR}/ocp-deployment/ens192.nmconnection", "r"
            )
            for line in ens_file:
                line = line.strip()
                line = line.replace("address=", f"address={ip_address}/23,{gw}")
                line = line.replace("dns=", f"dns={dns}")
                all_lines.append(line)
            one_line_ens = "\n".join(all_lines)
            one_line_ens_bytes = one_line_ens.encode("utf-8")
            base64ens = base64.b64encode(one_line_ens_bytes).decode("utf-8")

            ens_json_to_add = (
                f'{{"overwrite": True, "path": "'
                f'/etc/NetworkManager/system-connections/Wired connection 1.nmconnection"'
                f', "user": {{"name": "root"}}, "contents": {{"source": "data:text/plain;'
                f'charset=utf-8;base64,{base64ens}"}}, "mode": 420}}'
            )
            ens_dict = eval(ens_json_to_add)
            ign_data["storage"]["files"].append(ens_dict)
            hostname = constants.SNO_NODE_NAME
            logger.info(f"Adding hostname {hostname} to /etc/hostname")
            encode_hostname = hostname.encode("utf-8")
            encode64_hostname = base64.b64encode(encode_hostname).decode("utf-8")
            hostname_json_to_add = (
                f'{{"overwrite": True, "path": "/etc/hostname",'
                f' "user": {{"name": "root"}}, "contents": {{"source": "data'
                f':text/plain;charset=utf-8;base64,{encode64_hostname}"}}, "mode": 420}}'
            )
            hostname_dict = eval(hostname_json_to_add)

            ign_data["storage"]["files"].append(hostname_dict)

            with open(f"{self.cluster_path}/iso.ign", "w") as ign_new_file:
                json.dump(ign_data, ign_new_file)

        def wait_for_sno_second_boot_change_ip_and_hostname(self, ip_address):
            """
            After second boot ocp is booting with the right ip address but after a while the ip is changed to dhcp.
            We monitor the ip address and when it changed we ssh to the node and change back the ip address and hostname
            args:
                ip_address (str): The ip address given from the IPAM server
            raises:
                ConnectivityFail: Incase after the change we ping the ip_address. If it doesn't reply we raise.

            """

            # Connect to Vcenter
            vsphere = VSPHERE(
                config.ENV_DATA["vsphere_server"],
                config.ENV_DATA["vsphere_user"],
                config.ENV_DATA["vsphere_password"],
            )
            # Get the VM object
            vm = vsphere.get_vm_in_pool_by_name(
                name=constants.SNO_NODE_NAME,
                dc=config.ENV_DATA["vsphere_datacenter"],
                cluster=config.ENV_DATA["vsphere_cluster"],
                pool=self.cluster_name,
            )
            gw = config.ENV_DATA["gateway"]
            dns = config.ENV_DATA["dns"]
            # Check the ip if it changes and when, there are few stages. first boot, None when server reboots,
            # then second boot starts with defined ip but can be changed and we monitor that.
            # If the ip is not changed after 20 retries we just change the hostname.
            boot_got_ip_address = 0
            got_none = 0
            destination_boot_counter = 0
            for i in range(0, 250):
                ips = vsphere.get_vms_ips([vm])
                ip = ips[0]
                logger.info(f"try num {i} the ip is {ip}")
                if ip == ip_address:
                    boot_got_ip_address = 1

                if ip is None and boot_got_ip_address == 1:
                    got_none = 1
                if got_none == 1 and ip == ip_address:
                    destination_boot_counter += 1
                if destination_boot_counter > 20:
                    logger.info(
                        f"{constants.SNO_NODE_NAME} stayed with same ip address {ip_address}- changing hostname"
                    )
                    node_ssh = Connection(
                        host=ip,
                        user="core",
                        private_key=f"{os.path.expanduser('~')}/.ssh/openshift-dev.pem",
                    )
                    node_ssh.exec_cmd('echo "sleep 3" > changenet.sh')
                    node_ssh.exec_cmd(
                        f'echo "hostnamectl set-hostname {constants.SNO_NODE_NAME}" >> changenet.sh'
                    )
                    node_ssh.exec_cmd("chmod 700 changenet.sh")
                    node_ssh.exec_cmd(
                        "sudo nohup ./changenet.sh </dev/null &>/dev/null &"
                    )
                    break
                if ip != ip_address and ip is not None and boot_got_ip_address == 1:
                    node_ssh = Connection(
                        host=ip,
                        user="core",
                        private_key=f"{os.path.expanduser('~')}/.ssh/openshift-dev.pem",
                    )
                    node_ssh.exec_cmd('echo "sleep 3" > changenet.sh')
                    node_ssh.exec_cmd(
                        f"echo \"nmcli connection modify 'Wired connection 1' "
                        f"ifname ens192 ipv4.method manual ipv4.addresses"
                        f" {ip_address}/23 gw4 {gw} ipv4.dns {dns}"
                        f" ipv4.dns-search '{self.cluster_name}.qe.rh-ocs.com'\" >> changenet.sh"
                    )
                    node_ssh.exec_cmd(
                        "echo \"nmcli con up 'Wired connection 1' ifname ens192\" >> changenet.sh"
                    )

                    node_ssh.exec_cmd(
                        f'echo "hostnamectl set-hostname {constants.SNO_NODE_NAME}" >> changenet.sh'
                    )
                    node_ssh.exec_cmd("chmod 700 changenet.sh")
                    node_ssh.exec_cmd(
                        "sudo nohup ./changenet.sh </dev/null &>/dev/null &"
                    )
                    break
                time.sleep(1)

            for i in range(0, 20):
                result = ping(ip_address)
                if result is not None:
                    logger.info(f"ip is changed to {ip_address}")
                    break
                time.sleep(1)
                if i == 20:
                    raise ConnectivityFail(f"ip {ip_address} is not reachable")

        def create_config(self):
            """
            Creates the OCP deploy config for the vSphere
            """
            # Generate install-config from template
            _templating = Templating()

            if self.sno:
                ocp_install_template = (
                    f"install-config-{self.deployment_platform}-"
                    f"{self.deployment_type}-sno.yaml.j2"
                )
            else:
                ocp_install_template = (
                    f"install-config-{self.deployment_platform}-"
                    f"{self.deployment_type}.yaml.j2"
                )
            ocp_install_template_path = os.path.join(
                "ocp-deployment", ocp_install_template
            )

            # Inject dual-stack flag into ENV_DATA so Jinja2 template can use it
            config.ENV_DATA["dual_stack"] = config.DEPLOYMENT.get("dual_stack", False)

            if config.DEPLOYMENT.get("dual_stack"):
                if config.DEPLOYMENT.get("ipv6"):
                    raise UnexpectedDeploymentConfiguration(
                        "Cannot set both 'dual_stack' and 'ipv6'. "
                        "Use 'dual_stack: true' with 'primary_stack: ipv6' "
                        "for IPv6-primary dual-stack."
                    )
                if not config.ENV_DATA.get("machine_cidr_ipv6"):
                    raise UnexpectedDeploymentConfiguration(
                        "Dual-stack deployment requires ENV_DATA.machine_cidr_ipv6"
                    )

            install_config_str = _templating.render_template(
                ocp_install_template_path, config.ENV_DATA
            )

            # Parse the rendered YAML so that we can manipulate the object directly
            install_config_obj = yaml.safe_load(install_config_str)
            if (
                version.get_semantic_ocp_version_from_config() >= version.VERSION_4_10
                and not self.sno
            ):
                install_config_obj["platform"]["vsphere"]["network"] = config.ENV_DATA[
                    "vm_network"
                ]

            # Reorder network lists for IPv6-primary dual-stack
            if (
                config.DEPLOYMENT.get("dual_stack")
                and config.DEPLOYMENT.get("primary_stack") == "ipv6"
            ):
                networking = install_config_obj["networking"]
                networking["clusterNetwork"].reverse()
                networking["machineNetwork"].reverse()
                networking["serviceNetwork"].reverse()

            install_config_obj["pullSecret"] = self.get_pull_secret()
            install_config_obj["sshKey"] = self.get_ssh_key()

            # Configure RHCOS 10 specific settings
            rhcos_version = config.ENV_DATA.get("rhcos_version")
            if rhcos_version and str(rhcos_version) == "10":
                ocp_version = version.get_semantic_ocp_version_from_config()
                if ocp_version < version.VERSION_5_0:
                    install_config_obj["featureSet"] = "TechPreviewNoUpgrade"
                    install_config_obj["osImageStream"] = "rhel-10"
                    logger.info(
                        "Configured install-config for RHEL 10 deployment with "
                        "TechPreviewNoUpgrade feature set"
                    )
                else:
                    logger.info(
                        "OCP 5.0+ detected - RHEL 10 is the default, skipping "
                        "TechPreviewNoUpgrade and osImageStream configuration"
                    )

            # prepare configuration for disconnected deployment (including deployment behind proxy)
            if config.DEPLOYMENT.get("disconnected") or config.DEPLOYMENT.get("proxy"):
                # set non-existing gateway, to make the cluster disconnected
                config.ENV_DATA["gateway"] = config.DEPLOYMENT.get(
                    "disconnected_false_gateway", "${cidrhost(var.machine_cidr, 1)}"
                )
                # set DNS server accessible from the disconnected/proxy env
                config.ENV_DATA["dns"] = config.DEPLOYMENT["disconnected_dns_server"]

                cluster_domain = (
                    f"{config.ENV_DATA.get('cluster_name')}."
                    f"{config.ENV_DATA.get('base_domain')}"
                )
                if config.DEPLOYMENT.get("proxy"):
                    install_config_obj["proxy"] = {
                        "httpProxy": config.DEPLOYMENT["proxy_http_proxy"],
                        "httpsProxy": config.DEPLOYMENT.get(
                            "proxy_https_proxy",
                            config.DEPLOYMENT["proxy_http_proxy"],
                        ),
                        "noProxy": ",".join(
                            [
                                cluster_domain,
                                config.DEPLOYMENT.get("disconnected_no_proxy", ""),
                            ]
                            + constants.NO_PROXY_LOCALHOST,
                        ),
                    }
                if config.DEPLOYMENT.get("disconnected"):
                    install_config_obj["proxy"] = {
                        "httpProxy": config.DEPLOYMENT["disconnected_http_proxy"],
                        "httpsProxy": config.DEPLOYMENT.get(
                            "disconnected_https_proxy",
                            config.DEPLOYMENT["disconnected_http_proxy"],
                        ),
                        "noProxy": ",".join(
                            [
                                cluster_domain,
                                config.DEPLOYMENT.get("disconnected_no_proxy", ""),
                            ]
                            + constants.NO_PROXY_LOCALHOST,
                        ),
                    }
                    install_config_obj.update(
                        yaml.safe_load(config.RUN["imageContentSources"])
                    )
                    with open(get_root_ca_cert(), "r") as fd:
                        install_config_obj["additionalTrustBundle"] = fd.read()
            install_config_str = yaml.safe_dump(install_config_obj)
            install_config = os.path.join(self.cluster_path, "install-config.yaml")
            with open(install_config, "w") as f:
                f.write(install_config_str)

        def generate_manifests(self):
            """
            Generates manifest files. Unlike IPI, the machine/machineset
            manifests are removed since UPI does not use the machine-API
            operator to provision nodes.
            """
            super(VSPHEREUPI.OCPDeployment, self).generate_manifests()

            # remove machines and machinesets
            # Some of the manifests produced are for creating machinesets
            # and machine objects. We should remove these, because we don't
            # want to involve the machine-API operator and
            # machine-api-operator during install.
            manifest_files_path = os.path.join(self.cluster_path, "openshift")
            files_to_remove = glob.glob(
                f"{manifest_files_path}/99_openshift-cluster-api_"
                f"master-machines-*.yaml"
            )
            files_to_remove.extend(
                glob.glob(
                    f"{manifest_files_path}/99_openshift-cluster-api_"
                    f"worker-machineset-*.yaml"
                )
            )
            files_to_remove.extend(
                glob.glob(
                    f"{manifest_files_path}/99_openshift-machine-api_master-control-plane-machine-set.yaml"
                )
            )
            logger.debug(f"Removing machines and machineset files: {files_to_remove}")
            for each_file in files_to_remove:
                os.remove(each_file)

            # configure spec.mastersSchedulable in cluster-scheduler-02-config.yml
            if config.ENV_DATA["worker_replicas"] == 0:
                cluster_scheduler_config = os.path.join(
                    self.cluster_path, "manifests", "cluster-scheduler-02-config.yml"
                )
                with open(cluster_scheduler_config, "r") as f:
                    cluster_scheduler_config_obj = yaml.safe_load(f.read())
                cluster_scheduler_config_obj["spec"]["mastersSchedulable"] = True
                with open(cluster_scheduler_config, "w") as f:
                    f.write(yaml.safe_dump(cluster_scheduler_config_obj))

        def create_ignitions(self):
            """
            Creates the ignition files
            """
            logger.info("creating ignition files for the cluster")
            if not self.sno:
                run_cmd(
                    f"{self.installer} create ignition-configs "
                    f"--dir {self.cluster_path} "
                )
                # Because ignition file for bootstrap in ipv6/dual-stack is too big to be passed by terraform
                # changing encoding to gzip+base64 instead of plain text.
                if config.DEPLOYMENT.get("ipv6") or config.DEPLOYMENT.get("dual_stack"):
                    bootstrap_ignition_path = os.path.join(
                        config.ENV_DATA["cluster_path"], constants.BOOTSTRAP_IGN
                    )
                    control_plane_ignition_path = os.path.join(
                        config.ENV_DATA["cluster_path"], constants.MASTER_IGN
                    )
                    compute_ignition_path = os.path.join(
                        config.ENV_DATA["cluster_path"], constants.WORKER_IGN
                    )
                    ignition_paths = [
                        bootstrap_ignition_path,
                        control_plane_ignition_path,
                        compute_ignition_path,
                    ]

                    for ignition_path in ignition_paths:
                        # Read the file and compress it + base64
                        with open(ignition_path, "rb") as f_in:
                            compressed_data = gzip.compress(
                                f_in.read(), compresslevel=9
                            )
                            base64_encoded_data = base64.b64encode(compressed_data)
                            base64_encoded_string = base64_encoded_data.decode("utf-8")
                            output_filename = f"{ignition_path}.txt"
                            with open(output_filename, "w") as f_out:
                                f_out.write(base64_encoded_string)

                            logger.info(
                                f"Base64 encoded and compressed output written to: {output_filename}"
                            )

            else:
                copyfile(
                    f"{self.cluster_path}/install-config.yaml",
                    f"{self.cluster_path}/install-config.yaml.bck",
                )
                run_cmd(
                    f"{self.installer} create single-node-ignition-config "
                    f"--dir {self.cluster_path} "
                )
                copyfile(
                    f"{self.cluster_path}/install-config.yaml.bck",
                    f"{self.cluster_path}/install-config.yaml",
                )
                self.create_sno_iso_and_upload()

        @retry(exceptions.CommandFailed, tries=10, delay=30, backoff=1)
        def configure_storage_for_image_registry(self, kubeconfig):
            """
            Configures storage for the image registry
            """
            logger.info("configuring storage for image registry")
            patch = ' \'{"spec":{"storage":{"emptyDir":{}}}}\' '
            run_cmd(
                f"oc --kubeconfig {kubeconfig} patch "
                f"configs.imageregistry.operator.openshift.io "
                f"cluster --type merge --patch {patch}"
            )

        def deploy(self, log_cli_level="DEBUG"):
            """
            Deployment specific to OCP cluster on this platform

            Args:
                log_cli_level (str): openshift installer's log level
                    (default: "DEBUG")

            """
            logger.info("Deploying OCP cluster for vSphere platform")
            logger.info(f"Openshift-installer will be using loglevel:{log_cli_level}")
            os.chdir(self.terraform_data_dir)
            self.terraform.initialize()
            self.terraform.apply(self.terraform_var)
            if config.ENV_DATA["sno"]:
                self.wait_for_sno_second_boot_change_ip_and_hostname(
                    config.ENV_DATA["vm_ip_address"]
                )
                run_cmd(
                    f"{self.installer} wait-for install-complete"
                    f" --dir {self.cluster_path} "
                    f"--log-level {log_cli_level}",
                    timeout=3600,
                )
                vsphere = VSPHERE(
                    config.ENV_DATA["vsphere_server"],
                    config.ENV_DATA["vsphere_user"],
                    config.ENV_DATA["vsphere_password"],
                )
                vm = vsphere.get_vm_in_pool_by_name(
                    name=constants.SNO_NODE_NAME,
                    dc=config.ENV_DATA["vsphere_datacenter"],
                    cluster=config.ENV_DATA["vsphere_cluster"],
                    pool=config.ENV_DATA["cluster_name"],
                )

                vsphere.add_disks_with_same_size(
                    config.DEPLOYMENT["lvmo_disks"],
                    vm,
                    config.DEPLOYMENT["lvmo_disks_size"],
                )

            os.chdir(self.previous_dir)
            if not self.sno:
                # Update kubeconfig with proxy-url (if client_http_proxy
                # configured) to redirect client access through proxy server.
                update_kubeconfig_with_proxy_url_for_client(self.kubeconfig)
                logger.info(
                    "Waiting 10 minutes to allow cluster infrastructure to stabilize "
                    "before checking bootstrap status"
                )
                time.sleep(600)
                logger.info("waiting for bootstrap to complete")
                try:
                    bootstrap_timeout = (
                        7200
                        if config.DEPLOYMENT.get("dual_stack")
                        else config.DEPLOYMENT.get("bootstrap_complete_timeout", 5400)
                    )
                    run_cmd(
                        f"{self.installer} wait-for bootstrap-complete "
                        f"--dir {self.cluster_path} "
                        f"--log-level {log_cli_level}",
                        timeout=bootstrap_timeout,
                    )
                except (CommandFailed, TimeoutExpired) as e:
                    err = str(e)
                    if constants.GATHER_BOOTSTRAP_PATTERN in err or "timed out" in err:
                        try:
                            gather_bootstrap()
                        except Exception as ex:
                            logger.error(ex)
                    raise e

                if self.folder_structure:
                    # comment bootstrap module
                    # comment_bootstrap_in_lb_module()

                    logger.debug(
                        "Remove bootstrap IP from load balancer and restart haproxy"
                    )
                    # remove bootstrap IP in load balancer and
                    # restart haproxy
                    lb = LoadBalancer()
                    lb.rename_haproxy_conf_and_reload()
                    lb.remove_boostrap_in_proxy()
                    if config.ENV_DATA["worker_replicas"] == 0:
                        # compact-mode deployment: add master nodes as backend servers for ingress
                        lb.compact_mode_route_ingress_trafic_to_control_plane_nodes()
                    lb.restart_haproxy()

                # remove bootstrap node
                if not config.DEPLOYMENT["preserve_bootstrap_node"]:
                    logger.info("removing bootstrap node")
                    bootstrap_module_to_remove = constants.BOOTSTRAP_MODULE_413
                    if (
                        version.get_semantic_ocp_version_from_config()
                        < version.VERSION_4_13
                    ):
                        bootstrap_module_to_remove = constants.BOOTSTRAP_MODULE
                    os.chdir(self.terraform_data_dir)
                    if self.folder_structure:
                        self.terraform.destroy_module(
                            self.terraform_var, bootstrap_module_to_remove
                        )
                    else:
                        self.terraform.apply(
                            self.terraform_var, bootstrap_complete=True
                        )
                    os.chdir(self.previous_dir)

            OCP.set_kubeconfig(self.kubeconfig)
            if not config.ENV_DATA["sno"]:
                # wait for all nodes to generate CSR
                # From OCP version 4.4 and above, we have to approve CSR manually
                # for all the nodes
                num_nodes = (
                    config.ENV_DATA["worker_replicas"]
                    + config.ENV_DATA["master_replicas"]
                    + config.ENV_DATA.get("infra_replicas", 0)
                )
                # multus deployment need more time to generate CSRs
                is_multus_enabled = config.ENV_DATA.get("is_multus_enabled")
                csr_timeout = (
                    4800 if is_multus_enabled else (2400 if num_nodes >= 6 else 1500)
                )
                wait_for_all_nodes_csr_and_approve(timeout=csr_timeout, sleep=10)

                # wait for image registry to show-up
                co = "image-registry"
                wait_for_co(co)

                # patch image registry to null
                self.configure_storage_for_image_registry(self.kubeconfig)

                # wait for install to complete
                logger.info("waiting for install to complete")
                install_timeout = 7200 if config.DEPLOYMENT.get("dual_stack") else 3600
                run_cmd(
                    f"{self.installer} wait-for install-complete "
                    f"--dir {self.cluster_path} "
                    f"--log-level {log_cli_level}",
                    timeout=install_timeout,
                )

                # Approving CSRs here in-case if any exists
                approve_pending_csr()
                if config.ENV_DATA.get("is_multus_enabled"):

                    vsphere = VSPHERE(
                        config.ENV_DATA["vsphere_server"],
                        config.ENV_DATA["vsphere_user"],
                        config.ENV_DATA["vsphere_password"],
                    )

                    vsphere.add_interface_to_compute_vms()
            self.test_cluster()

    def deploy_ocp(self, log_cli_level="DEBUG"):
        """
        Deployment specific to OCP cluster on vSphere platform

        Args:
            log_cli_level (str): openshift installer's log level
                (default: "DEBUG")

        """
        cluster_name_parts = config.ENV_DATA.get("cluster_name").split("-")
        prefix = cluster_name_parts[0]
        if not (
            prefix.startswith(tuple(constants.PRODUCTION_JOBS_PREFIX))
            or config.DEPLOYMENT.get("force_deploy_multiple_clusters")
        ):
            if self.check_cluster_existence(prefix):
                raise exceptions.SameNamePrefixClusterAlreadyExistsException(
                    f"Cluster with name prefix {prefix} already exists. "
                    f"Please destroy the existing cluster for a new cluster "
                    f"deployment"
                )
        super(VSPHEREUPI, self).deploy_ocp(log_cli_level)
        if config.ENV_DATA.get("scale_up"):
            logger.info("Adding extra nodes to cluster")
            self.add_nodes()

        # remove RHCOS compute nodes
        if config.ENV_DATA.get("scale_up") and not config.ENV_DATA.get("mixed_cluster"):
            rhcos_nodes = get_typed_worker_nodes()
            logger.info(
                f"RHCOS compute nodes to delete: "
                f"{[node.name for node in rhcos_nodes]}"
            )
            logger.info("Removing RHCOS compute nodes from a cluster")
            remove_nodes(rhcos_nodes)

            # remove ingress-router for RHCOS compute nodes on load balancer
            # set the tfstate file
            config.ENV_DATA["terraform_state_file"] = os.path.join(
                config.ENV_DATA["cluster_path"], "terraform_data", "terraform.tfstate"
            )
            lb = LoadBalancer()
            lb.remove_compute_node_in_proxy()
            lb.restart_haproxy()

            # sleep for few seconds after restarting haproxy
            time.sleep(self.wait_time)

        if config.DEPLOYMENT.get("thick_sc"):
            sc_data = templating.load_yaml(constants.VSPHERE_THICK_STORAGECLASS_YAML)
            sc_data_yaml = tempfile.NamedTemporaryFile(
                mode="w+", prefix="storageclass", delete=False
            )
            if config.DEPLOYMENT.get("eager_zeroed_thick_sc"):
                sc_data["parameters"]["diskformat"] = "eagerzeroedthick"
            else:
                sc_data["parameters"]["diskformat"] = "zeroedthick"
            templating.dump_data_to_temp_yaml(sc_data, sc_data_yaml.name)
            run_cmd(f"oc create -f {sc_data_yaml.name}")
            self.storage_class = "thick"

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Destroy OCP cluster specific to vSphere UPI

        Args:
            log_level (str): log level openshift-installer (default: DEBUG)

        """
        previous_dir = os.getcwd()

        # Get infra_id before destroy operations (metadata.json will be deleted)
        try:
            self.infra_id = get_infra_id(self.cluster_path)
            logger.info(f"Captured infra_id for cleanup: {self.infra_id}")
        except (FileNotFoundError, KeyError) as err:
            logger.warning(
                f"Failed to get infra_id from metadata.json: {err}. "
                f"Storage policy cleanup may not work."
            )
            self.infra_id = None

        # Download terraform binary based on terraform version
        # in terraform.log

        terraform_version = Terraform.get_terraform_version()

        terraform_installer = get_terraform(version=terraform_version)
        config.ENV_DATA["terraform_installer"] = terraform_installer

        # getting OCP version here since we run destroy job as
        # separate job in jenkins
        ocp_version = get_ocp_version()
        self.folder_structure = False
        if Version.coerce(ocp_version) >= Version.coerce("4.5"):
            set_aws_region()
            self.folder_structure = True
            config.ENV_DATA["folder_structure"] = self.folder_structure

        # removing mon and osd pods and also removing PVC's to avoid stale CNS volumes
        try:
            scale_down_pods_and_remove_pvcs(self.storage_class)
        except Exception as err:
            logger.warning(
                f"Failed to scale down mon/osd pods or failed to remove PVC's. Error: {err}"
            )

        # delete the extra disks
        self.delete_disks()

        # check whether cluster has scale-up nodes
        scale_up_terraform_data_dir = os.path.join(
            self.cluster_path,
            constants.TERRAFORM_DATA_DIR,
            constants.SCALEUP_TERRAFORM_DATA_DIR,
        )
        scale_up_terraform_var = os.path.join(
            scale_up_terraform_data_dir, "scale_up_terraform.tfvars"
        )
        if os.path.exists(scale_up_terraform_var):
            os.chdir(scale_up_terraform_data_dir)
            self.destroy_scaleup_nodes(
                scale_up_terraform_data_dir, scale_up_terraform_var
            )
            os.chdir(previous_dir)

        terraform_data_dir = os.path.join(
            self.cluster_path, constants.TERRAFORM_DATA_DIR
        )
        upi_repo_path = os.path.join(
            constants.EXTERNAL_DIR,
            "installer",
        )
        tfvars = os.path.join(
            config.ENV_DATA.get("cluster_path"),
            constants.TERRAFORM_DATA_DIR,
            constants.TERRAFORM_VARS,
        )

        clone_openshift_installer()
        if config.ENV_DATA["sno"]:
            add_var_folder()

        # comment sensitive variable as current terraform version doesn't support
        if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_11:
            comment_sensitive_var()

        rename_files = [constants.VSPHERE_MAIN, constants.VM_MAIN]
        for each_file in rename_files:
            if os.path.exists(f"{each_file}.backup") and os.path.exists(
                f"{each_file}.json"
            ):
                os.rename(
                    f"{each_file}.json",
                    f"{each_file}.json.backup",
                )

        # change the keep_on_remove state to false
        terraform_tfstate = os.path.join(terraform_data_dir, "terraform.tfstate")
        str_to_modify = '"keep_on_remove": true,'
        target_str = '"keep_on_remove": false,'
        logger.debug(f"changing state from {str_to_modify} to {target_str}")
        replace_content_in_file(terraform_tfstate, str_to_modify, target_str)

        # remove csi users in case of external deployment
        if config.DEPLOYMENT["external_mode"]:
            logger.debug("deleting csi users")
            # In some cases where deployment of external cluster is failed, external tool box doesn't exist
            try:
                # remove csi users
                remove_csi_users()

                # get all PV's
                pvs = get_all_pvs()
                pvs_to_delete = [
                    each_pv["spec"]["csi"]["volumeAttributes"]["imageName"]
                    for each_pv in pvs["items"]
                    if each_pv["spec"]["csi"]["volumeAttributes"]["pool"] == "rbd"
                ]

            except exceptions.CephToolBoxNotFoundException:
                logger.warning(
                    "Failed to setup the Ceph toolbox pod. Probably due to installation was not successful"
                )
            except CommandFailed:
                logger.warning(
                    "Failed to remove CSI users. Probably ceph toolbox is not in running state due to "
                    "installation was not successful or it is not configured correctly"
                )

        # terraform initialization and destroy cluster
        terraform = Terraform(os.path.join(upi_repo_path, "upi/vsphere/"))
        os.chdir(terraform_data_dir)
        if Version.coerce(ocp_version) >= Version.coerce("4.6"):
            # Download terraform ignition provider. For OCP upgrade clusters,
            # ignition provider doesn't exist, so downloading in destroy job
            # as well
            terraform_provider_ignition_version = None
            terraform_plugins_path = ".terraform/plugins/linux_amd64/"
            if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_11:
                terraform_provider_ignition_file = "terraform-provider-ignition_v2.1.2"
            else:
                terraform_provider_ignition_file = "terraform-provider-ignition"

            # check the upgrade history of cluster and checkout to the
            # original installer release. This is due to the issue of not
            # supporting terraform state of OCP 4.5 in installer
            # release of 4.6 branch. More details in
            # https://github.com/red-hat-storage/ocs-ci/issues/2941
            try:
                upgrade_history = get_ocp_upgrade_history()
                if len(upgrade_history) > 1:
                    original_installed_ocp_version = upgrade_history[-1]
                    original_installed_ocp_version_major_minor_obj = (
                        version.get_semantic_version(
                            original_installed_ocp_version, only_major_minor=True
                        )
                    )
                    original_installed_ocp_version_major_minor = str(
                        original_installed_ocp_version_major_minor_obj
                    )
                    installer_release_branch = (
                        f"release-{original_installed_ocp_version_major_minor}"
                    )
                    clone_repo(
                        url=constants.VSPHERE_INSTALLER_REPO,
                        location=upi_repo_path,
                        branch=installer_release_branch,
                        force_checkout=True,
                        sparse_checkout_dirs=["upi/vsphere"],
                    )

                    # comment sensitive variable as current terraform version doesn't support
                    if (
                        version.get_semantic_ocp_version_from_config()
                        >= version.VERSION_4_11
                    ):
                        comment_sensitive_var()

                    if (
                        original_installed_ocp_version_major_minor_obj
                        == version.VERSION_4_10
                    ):
                        config.ENV_DATA[
                            "original_installed_ocp_version_major_minor_obj"
                        ] = version.VERSION_4_10
                        terraform_provider_ignition_version = (
                            constants.TERRAFORM_IGNITION_PROVIDER_VERSION
                        )
                        terraform_provider_ignition_file = "terraform-provider-ignition"
            except Exception as ex:
                logger.error(ex)

            terraform_ignition_provider_path = os.path.join(
                terraform_data_dir,
                terraform_plugins_path,
                terraform_provider_ignition_file,
            )
            if not os.path.exists(terraform_ignition_provider_path):
                get_terraform_ignition_provider(
                    terraform_data_dir,
                    version=terraform_provider_ignition_version
                    or get_ignition_provider_version(),
                )
            terraform.initialize()
        else:
            terraform.initialize(upgrade=True)
        terraform.destroy(tfvars, refresh=(not self.folder_structure))
        os.chdir(previous_dir)

        if config.DEPLOYMENT["external_mode"]:
            try:
                rbd_name = config.ENV_DATA.get("rbd_name") or defaults.RBD_NAME
                # get external cluster details
                host, user, password, ssh_key = get_external_cluster_client()
                external_cluster = ExternalCluster(host, user, password, ssh_key)
                external_cluster.remove_rbd_images(pvs_to_delete, rbd_name)
            except Exception as ex:
                logger.warning(
                    f"Failed to remove rbd images, probably due to installation was not successful. Error: {ex}"
                )

        # release IPAM ip from sno
        if config.ENV_DATA["sno"]:
            ipam = IPAM(appiapp="address")
            hosts = [f"{constants.SNO_NODE_NAME}.{config.ENV_DATA['cluster_name']}"]
            ipam.release_ips(hosts)

        # Delete pgsql DB
        self.cleanup_pgsql_db()

        # post destroy checks
        self.post_destroy_checks()

    def destroy_scaleup_nodes(
        self, scale_up_terraform_data_dir, scale_up_terraform_var
    ):
        """
        Destroy the scale-up nodes

        Args:
            scale_up_terraform_data_dir (str): Path to scale-up terraform
                data directory
            scale_up_terraform_var (str): Path to scale-up
                terraform.tfvars file

        """
        clone_repo(constants.VSPHERE_SCALEUP_REPO, self.upi_scale_up_repo_path)
        # git clone repo from v4-scaleup
        clone_repo(constants.VSPHERE_CLUSTER_LAUNCHER, self.cluster_launcer_repo_path)

        # modify scale-up repo
        helpers = VSPHEREHELPERS()
        helpers.modify_scaleup_repo()

        vsphere_dir = os.path.join(
            constants.EXTERNAL_DIR,
            f"v4-scaleup/ocp4-rhel-scaleup/aos-{get_ocp_version(seperator='_')}/vsphere",
        )
        if Version.coerce(self.ocp_version) >= Version.coerce("4.5"):
            vsphere_dir = os.path.join(
                constants.CLUSTER_LAUNCHER_VSPHERE_DIR,
                f"aos-{get_ocp_version('_')}",
                "vsphere",
            )

        scaleup_terraform_tfstate = os.path.join(
            scale_up_terraform_data_dir, "terraform.tfstate"
        )
        terraform_scale_up = Terraform(
            vsphere_dir, state_file_path=scaleup_terraform_tfstate
        )
        os.chdir(scale_up_terraform_data_dir)
        terraform_scale_up.initialize(upgrade=True)
        terraform_scale_up.destroy(scale_up_terraform_var)


class VSPHEREIPI(VSPHEREBASE):
    """
    A class to handle vSphere IPI specific deployment
    """

    def __init__(self):
        super(VSPHEREIPI, self).__init__()

    class OCPDeployment(BaseOCPDeployment):
        def __init__(self):
            super(VSPHEREIPI.OCPDeployment, self).__init__()

        def deploy_prereq(self):
            """
            Overriding deploy_prereq from parent. Perform all necessary
            prerequisites for VSPHEREIPI here.
            """
            #  Assign IPs from IPAM server
            ips = assign_ips(constants.NUM_OF_VIPS)
            config.ENV_DATA["vips"] = ips

            super(VSPHEREIPI.OCPDeployment, self).deploy_prereq()

            # create DNS records
            create_dns_records(ips)

            # generate manifests so that the chrony MachineConfig can be
            # dropped in before 'create cluster' consumes them
            if not self.sno:
                self.generate_manifests()

                # create chrony resource
                self.configure_chrony()

        def create_config(self):
            """
            Creates the OCP deploy config for the vSphere
            """
            # Generate install-config from template
            _templating = Templating()
            ocp_install_template = (
                f"install-config-{self.deployment_platform}-"
                f"{self.deployment_type}.yaml.j2"
            )
            ocp_install_template_path = os.path.join(
                "ocp-deployment", ocp_install_template
            )
            install_config_str = _templating.render_template(
                ocp_install_template_path, config.ENV_DATA
            )
            install_config_obj = yaml.safe_load(install_config_str)
            install_config_obj["pullSecret"] = self.get_pull_secret()
            install_config_obj["sshKey"] = self.get_ssh_key()

            # Configure RHCOS 10 specific settings
            rhcos_version = config.ENV_DATA.get("rhcos_version")
            if rhcos_version and str(rhcos_version) == "10":
                ocp_version = version.get_semantic_ocp_version_from_config()
                if ocp_version < version.VERSION_5_0:
                    install_config_obj["featureSet"] = "TechPreviewNoUpgrade"
                    install_config_obj["osImageStream"] = "rhel-10"
                    logger.info(
                        "Configured install-config for RHEL 10 deployment with "
                        "TechPreviewNoUpgrade feature set"
                    )
                else:
                    logger.info(
                        "OCP 5.0+ detected - RHEL 10 is the default, skipping "
                        "TechPreviewNoUpgrade and osImageStream configuration"
                    )

            install_config_obj["platform"]["vsphere"]["apiVIP"] = config.ENV_DATA[
                "vips"
            ][0]
            install_config_obj["platform"]["vsphere"]["ingressVIP"] = config.ENV_DATA[
                "vips"
            ][1]
            install_config_obj["metadata"]["name"] = config.ENV_DATA.get("cluster_name")
            install_config_obj["baseDomain"] = config.ENV_DATA.get("base_domain")
            install_config_str = yaml.safe_dump(install_config_obj)
            install_config = os.path.join(self.cluster_path, "install-config.yaml")

            with open(install_config, "w") as f:
                f.write(install_config_str)

        def deploy(self, log_cli_level="DEBUG"):
            """
            Deployment specific to OCP cluster on this platform

            Args:
                log_cli_level (str): openshift installer's log level
                    (default: "DEBUG")
            """

            logger.info("Deploying OCP cluster")
            logger.info(f"Openshift-installer will be using loglevel:{log_cli_level}")
            try:
                run_cmd(
                    f"{self.installer} create cluster "
                    f"--dir {self.cluster_path} "
                    f"--log-level {log_cli_level}",
                    timeout=7200,
                )
            except (CommandFailed, TimeoutExpired) as e:
                if constants.GATHER_BOOTSTRAP_PATTERN in str(e):
                    try:
                        gather_bootstrap()
                    except Exception as ex:
                        logger.error(ex)
                    raise e
                if "Waiting up to" in str(e):
                    run_cmd(
                        f"{self.installer} wait-for install-complete "
                        f"--dir {self.cluster_path} "
                        f"--log-level {log_cli_level}",
                        timeout=3600,
                    )
            self.test_cluster()

    def deploy_ocp(self, log_cli_level="DEBUG"):
        """
        Deployment specific to OCP cluster on this platform

        Args:
            log_cli_level (str): openshift installer's log level
                (default: "DEBUG")
        """
        super(VSPHEREIPI, self).deploy_ocp(log_cli_level)

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Destroy OCP cluster specific to vSphere IPI

        Args:
            log_level (str): log level openshift-installer (default: DEBUG)
        """
        force_download = config.DEPLOYMENT["force_download_installer"]
        installer = get_openshift_installer(
            config.DEPLOYMENT["installer_version"], force_download=force_download
        )
        metadata_file = os.path.join(self.cluster_path, "metadata.json")
        template_folder = None
        if os.path.exists(metadata_file):
            template_folder = get_infra_id(self.cluster_path)
        else:
            logger.warning("metadata.json file doesn't exist.")
        vsphere = VSPHERE(
            config.ENV_DATA["vsphere_server"],
            config.ENV_DATA["vsphere_user"],
            config.ENV_DATA["vsphere_password"],
        )
        try:
            # removing mon and osd pods and also removing PVC's to avoid stale CNS volumes
            scale_down_pods_and_remove_pvcs(self.storage_class)
            # Fetch all VM's in cluster and stop
            infra_id = get_infra_id(self.cluster_path)
            all_vms = vsphere.get_vms_by_string(infra_id)
            vsphere.stop_vms(all_vms)
        except Exception as e:
            logger.error(
                f"Failed to fetch VM's or Failed to scale down pods. Exception: {e}. Continuing to destroy cluster"
            )
            all_vms = []

        for vm in all_vms:
            try:
                vsphere.remove_disks_with_main_disk(vm)
            except Exception as e:
                logger.error(
                    f"Removing disks for {vm.name} in destroy fail with the error {e}"
                )

        try:
            run_cmd(
                f"{installer} destroy cluster "
                f"--dir {self.cluster_path} "
                f"--log-level {log_level}",
                timeout=3600,
            )
        except CommandFailed as e:
            logger.error(e)

        # Delete DNS records
        delete_dns_records()

        # Delete pgsql DB
        self.cleanup_pgsql_db()

        # release the IP's
        ipam = IPAM(appiapp="address")
        hosts = [
            f"{config.ENV_DATA.get('cluster_name')}-{i}"
            for i in range(constants.NUM_OF_VIPS)
        ]
        ipam.release_ips(hosts)

        # post destroy checks
        if template_folder:
            self.post_destroy_checks(template_folder=template_folder)

    def post_destroy_checks(self, template_folder):
        """
        Post destroy checks on vSphere IPI cluster

        Args:
            template_folder (str): template folder for the cluster

        """
        logger.debug("post destroy checks for vSphere IPI ")
        # destroy the folder in templates
        self.vsphere.destroy_folder(template_folder, self.cluster, self.datacenter)

        # delete storage policy created by OCP installer
        storage_policy_name = f"openshift-storage-policy-{template_folder}"
        logger.info(f"Deleting storage policy: {storage_policy_name}")
        deleted = self.vsphere.delete_storage_policy_by_exact_name(storage_policy_name)
        if deleted:
            logger.info(f"Successfully deleted storage policy: {storage_policy_name}")
        else:
            logger.info(
                f"Storage policy not found or failed to delete: {storage_policy_name}"
            )

        # delete tag and tag category created by OCP installer
        tag_name = template_folder
        tag_category_name = f"openshift-{template_folder}"
        logger.info(f"Deleting tag '{tag_name}' from category '{tag_category_name}'")
        self.vsphere.delete_tag(tag_name, tag_category_name)
        logger.info(f"Deleting tag category '{tag_category_name}'")
        self.vsphere.delete_tag_category(tag_category_name)


class VSPHEREAI(VSPHEREBASE):
    """
    A class to handle vSphere Assisted Installer specific deployment
    """

    def __init__(self):
        self.cluster_name = config.ENV_DATA["cluster_name"]
        super(VSPHEREAI, self).__init__()

    class OCPDeployment(BaseOCPDeployment):
        def __init__(self):
            super(VSPHEREAI.OCPDeployment, self).__init__()

            # define local path for downloading discovery iso
            self.discovery_iso_image = f"/tmp/{self.cluster_name}-discovery.iso"
            # create terraform_data directory
            self.terraform_data_dir = os.path.join(
                self.cluster_path, constants.TERRAFORM_DATA_DIR
            )
            create_directory_path(self.terraform_data_dir)

            # Download terraform binary based on ocp version and
            # update the installer path in ENV_DATA
            terraform_version = config.DEPLOYMENT["terraform_version"]
            terraform_installer = get_terraform(version=terraform_version)
            config.ENV_DATA["terraform_installer"] = terraform_installer

            # Initialize Terraform
            self.terraform_work_dir = os.path.join(os.getcwd(), "terraform/ai/vsphere/")
            self.terraform = Terraform(self.terraform_work_dir)

        def deploy_prereq(self):
            """
            Pre-Requisites for vSphere Assisted installer deployment
            """
            super(VSPHEREAI.OCPDeployment, self).deploy_prereq()

            # create initial metadata.json file in cluster dir, to ensure, that
            # destroy job will be properly triggered even when the deployment fails
            # and metadata.json file will not be created
            with open(
                os.path.join(self.cluster_path, "metadata.json"), "w"
            ) as metadata_file:
                json.dump(
                    {"clusterName": self.cluster_name, "infraID": self.cluster_name},
                    metadata_file,
                )

            self.assign_api_ingress_ips()

            # generate terraform variable file
            self.generate_terraform_vars()

        def create_config(self):
            """
            Creates the OCP deploy config for the vSphere - not required for Assisted installer deployment
            """
            logger.debug(
                "create_config() is not required for Assisted installer deployment"
            )

        def deploy(self, log_cli_level="DEBUG"):
            """
            Deployment specific to OCP cluster on this platform

            Args:
                log_cli_level (str): not used for Assisted Installer deployment

            """
            logger.info(
                "Deploying OCP cluster on vSphere platform via Assisted Installer"
            )
            # initialize AssistedInstallerCluster object
            self.ai_cluster = assisted_installer.AssistedInstallerCluster(
                name=self.cluster_name,
                cluster_path=self.cluster_path,
                openshift_version=str(version.get_semantic_ocp_version_from_config()),
                base_dns_domain=config.ENV_DATA["base_domain"],
                api_vip=self.api_vip,
                ingress_vip=self.ingress_vip,
                ssh_public_key=self.get_ssh_key(),
                pull_secret=self.get_pull_secret(),
                platform="vsphere",
            )

            # create (register) cluster in Assisted Installer console
            self.ai_cluster.create_cluster()

            # create Infrastructure Environment in Assisted Installer console
            self.ai_cluster.create_infrastructure_environment()

            # download discovery iso
            self.ai_cluster.download_discovery_iso(self.discovery_iso_image)

            # create infrastructure in vSphere and configure DNS records for API and Ingress (via Terraform)
            logger.info(
                "Creating infrastructure in vSphere and DNS records for Assisted Installer deployment "
                "(via Terraform)"
            )
            previous_dir = os.getcwd()
            os.chdir(self.terraform_data_dir)
            self.terraform.initialize()
            self.terraform.apply(self.terraform_vars_file)
            os.chdir(previous_dir)

            # wait for discovering all nodes
            expected_node_num = (
                config.ENV_DATA["master_replicas"] + config.ENV_DATA["worker_replicas"]
            )
            self.ai_cluster.wait_for_discovered_nodes(expected_node_num)

            # verify validations info
            self.ai_cluster.verify_validations_info_for_discovered_nodes()

            # load terraform.tfstate file
            with open(self.terraform.state_file_path, "r") as tf_file:
                tfstate = json.load(tf_file)
            # prepare MAC addresses to node name mapping
            mac_name_mapping = {
                res["instances"][0]["attributes"]["network_interface"][0][
                    "mac_address"
                ]: res["instances"][0]["attributes"]["name"]
                for res in tfstate["resources"]
                if res["type"] == "vsphere_virtual_machine"
            }
            # prepare MAC addresses to node role mapping
            mac_role_mapping = {
                res["instances"][0]["attributes"]["network_interface"][0][
                    "mac_address"
                ]: (
                    "master" if "module.control_plane_vm" in res["module"] else "worker"
                )
                for res in tfstate["resources"]
                if res["type"] == "vsphere_virtual_machine"
            }
            # update discovered hosts (configure hostname and role)
            self.ai_cluster.update_hosts_config(
                mac_name_mapping=mac_name_mapping, mac_role_mapping=mac_role_mapping
            )

            # install the OCP cluster
            self.ai_cluster.install_cluster()

        def generate_terraform_vars(self):
            """
            Generates the terraform.tfvars.json file
            """
            self.terraform_vars_file = os.path.join(
                self.terraform_data_dir,
                "terraform.tfvars.json",
            )
            tfvars = {
                "cluster_id": self.cluster_name,
                "vsphere_server": config.ENV_DATA["vsphere_server"],
                "vsphere_user": config.ENV_DATA["vsphere_user"],
                "vsphere_password": config.ENV_DATA["vsphere_password"],
                "vsphere_cluster": config.ENV_DATA["vsphere_cluster"],
                "vsphere_datacenter": config.ENV_DATA["vsphere_datacenter"],
                "vsphere_datastore": config.ENV_DATA["vsphere_datastore"],
                "vm_network": config.ENV_DATA["vm_network"],
                "base_domain": config.ENV_DATA["base_domain"],
                "api_ip": self.api_vip,
                "ingress_ip": self.ingress_vip,
                "iso_image": self.discovery_iso_image,
                "control_plane_count": config.ENV_DATA["master_replicas"],
                "compute_count": config.ENV_DATA["worker_replicas"],
                "control_plane_memory": config.ENV_DATA["master_memory"],
                "compute_memory": config.ENV_DATA["compute_memory"],
                "control_plane_num_cpus": config.ENV_DATA["master_num_cpus"],
                "compute_num_cpus": config.ENV_DATA["worker_num_cpus"],
                "system_disk_size": constants.VM_ROOT_DISK_SIZE,
                "control_plane_data_disks_count": config.ENV_DATA.get(
                    "control_plane_extra_disks", 0
                ),
                "control_plane_data_disks_size": config.ENV_DATA.get(
                    "device_size", defaults.DEVICE_SIZE
                ),
                "compute_data_disks_count": config.ENV_DATA["extra_disks"],
                "compute_data_disks_size": config.ENV_DATA.get(
                    "device_size", defaults.DEVICE_SIZE
                ),
            }
            if config.ENV_DATA.get("vsphere_storage_policy"):
                tfvars["vsphere_storage_policy"] = config.ENV_DATA[
                    "vsphere_storage_policy"
                ]
            with open(self.terraform_vars_file, "w") as tf_var_file:
                json.dump(tfvars, tf_var_file, indent=4)

        def assign_api_ingress_ips(self):
            """
            Request API and Ingress IPs from IPAM server
            """
            ipam = IPAM(appiapp="address")
            subnet = config.ENV_DATA["machine_cidr"].split("/")[0]
            self.api_vip = ipam.assign_ip(f"api.{self.cluster_name}", subnet)
            self.ingress_vip = ipam.assign_ip(f"ingress.{self.cluster_name}", subnet)
            logger.info(
                f"Assigned (reserved) API ({self.api_vip}) and Ingress ({self.ingress_vip}) IPs"
            )

    def deploy_ocp(self, log_cli_level="DEBUG"):
        """
        Deployment specific to OCP cluster on vSphere platform

        Args:
            log_cli_level (str): openshift installer's log level
                (default: "DEBUG")

        """
        cluster_name_parts = config.ENV_DATA.get("cluster_name").split("-")
        prefix = cluster_name_parts[0]
        if not (
            prefix.startswith(tuple(constants.PRODUCTION_JOBS_PREFIX))
            or config.DEPLOYMENT.get("force_deploy_multiple_clusters")
        ):
            if self.check_cluster_existence(prefix):
                raise exceptions.SameNamePrefixClusterAlreadyExistsException(
                    f"Cluster with name prefix {prefix} already exists. "
                    f"Please destroy the existing cluster for a new cluster "
                    f"deployment"
                )
        super(VSPHEREAI, self).deploy_ocp(log_cli_level)

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Destroy OCP cluster specific to vSphere Assisted installer

        Args:
            log_level (str): this parameter is not used here

        """
        try:
            ai_cluster = assisted_installer.AssistedInstallerCluster(
                name=self.cluster_name,
                cluster_path=self.cluster_path,
                existing_cluster=True,
            )
            ai_cluster.delete_cluster()
            ai_cluster.delete_infrastructure_environment()
        except (
            exceptions.OpenShiftAPIResponseException,
            exceptions.ClusterNotFoundException,
        ) as err:
            logger.warning(
                f"Failed to delete cluster in Assisted Installer Console: {err}\n"
                "(ignoring the failure and continuing the destroy process to remove other resources)"
            )

        # Download terraform binary based on terraform version
        # in terraform.log
        terraform_version = Terraform.get_terraform_version()

        terraform_installer = get_terraform(version=terraform_version)
        config.ENV_DATA["terraform_installer"] = terraform_installer

        # removing mon and osd pods and also removing PVC's to avoid stale CNS volumes
        try:
            scale_down_pods_and_remove_pvcs(self.DEFAULT_STORAGECLASS)
        except Exception as err:
            logger.warning(
                f"Failed to scale down mon/osd pods or failed to remove PVC's. Error: {err}"
            )

        terraform_data_dir = os.path.join(
            self.cluster_path, constants.TERRAFORM_DATA_DIR
        )
        tfvars = os.path.join(
            config.ENV_DATA.get("cluster_path"),
            constants.TERRAFORM_DATA_DIR,
            "terraform.tfvars.json",
        )

        # terraform initialization and destroy cluster
        try:
            logger.info(
                "Destroying infrastructure in vSphere and DNS records from Assisted Installer deployment "
                "(via Terraform)"
            )
            terraform_work_dir = os.path.join(os.getcwd(), "terraform/ai/vsphere/")
            terraform = Terraform(os.path.join(terraform_work_dir))

            previous_dir = os.getcwd()
            os.chdir(terraform_data_dir)
            terraform.initialize()
            terraform.destroy(tfvars)
            os.chdir(previous_dir)
        except exceptions.CommandFailed as err:
            logger.warning(
                f"Failed to destroy cluster resources via Terraform: {err}\n"
                "(ignoring the failure and continuing the destroy process to remove other resources)"
            )

        # release IPs
        logger.info("Releasing reserved API and Ingress IPs")
        ipam = IPAM(appiapp="address")
        ipam.release_ips(
            [
                f"api.{self.cluster_name}",
                f"ingress.{self.cluster_name}",
            ]
        )

        # post destroy checks
        self.post_destroy_checks()


class VSPHEREAgentAI(VSPHEREBASE):
    """
    A class to handle vSphere specific deployment for HCP Agent clusters via Assisted Installer running on HCP cluster
    To use this class we need to switch to client context first
    """

    def __init__(self):
        self.cluster_name = config.ENV_DATA["cluster_name"]
        super(VSPHEREAgentAI, self).__init__()

    class OCPDeployment(BaseOCPDeployment):

        def __init__(self):

            super(VSPHEREAgentAI.OCPDeployment, self).__init__()

            self.api_vip = None
            self.ingress_vip = None

            from .hub_spoke import AgentWorkflow

            self.agent_workflow = AgentWorkflow(self.cluster_name)

            if not (
                config.DEPLOYMENT.get("hub_cluster_path")
                and config.DEPLOYMENT.get("hub_cluster_name")
            ):
                raise exceptions.ConfigurationError(
                    "HCP Agent deployment requires reference to the HUB cluster "
                    "in DEPLOYMENT section: hub_cluster_path, hub_cluster_name"
                )

            cluster_config = prepare_vsphere_agent_host_cluster_config()
            logger.info(
                "Inserting HUB cluster config to Multicluster Config "
                f"\n{json.dumps(vars(cluster_config), indent=4, cls=SetToListJSONEncoder)}"
            )
            self.hub_cluster_config_context = config.nclusters
            config.insert_cluster_config(
                self.hub_cluster_config_context, cluster_config
            )

            with config.RunWithConfigContext(self.hub_cluster_config_context):
                # check connection to the Hub cluster
                exec_cmd("oc version")

            # define local path for downloading discovery iso
            self.discovery_iso_image = f"/tmp/{self.cluster_name}-discovery.iso"
            # create terraform_data directory
            self.terraform_data_dir = os.path.join(
                self.cluster_path, constants.TERRAFORM_DATA_DIR
            )
            create_directory_path(self.terraform_data_dir)

            # Download terraform binary based on ocp version and
            # update the installer path in ENV_DATA
            terraform_version = config.DEPLOYMENT["terraform_version"]
            terraform_installer = get_terraform(version=terraform_version)
            config.ENV_DATA["terraform_installer"] = terraform_installer

            # Initialize Terraform. It will be used later for infrastructure creation
            self.terraform_work_dir = os.path.join(os.getcwd(), "terraform/ai/vsphere/")
            self.terraform = Terraform(self.terraform_work_dir)

        def deploy_prereq(self):
            """
            Pre-Requisites for vSphere Assisted installer deployment
            """
            # no general prereq for Agent Assisted installer deployment at this phase.
            # InfraEnv, agent configuration should be already prepared.

            # create initial metadata.json file in cluster dir, to ensure, that
            # destroy job will be properly triggered even when the deployment fails
            # and metadata.json file will not be created
            with open(
                os.path.join(self.cluster_path, "metadata.json"), "w"
            ) as metadata_file:
                json.dump(
                    {"clusterName": self.cluster_name, "infraID": self.cluster_name},
                    metadata_file,
                )

            # patch default sc. This is a prerequisite for assistant-service PVCs and pods to be scheduled properly
            with config.RunWithProviderConfigContextIfAvailable():
                change_default_storageclass(constants.CEPHBLOCKPOOL_SC)

            create_patch_provisioning()
            set_mirror_registry_configmap()
            create_agent_service_config()

            # wait for 3 minutes to let the assistant service to propagate correct values
            time.sleep(60 * 3)

            log_step("Create host inventory and wait for min image creation")
            self.agent_workflow.create_host_inventory()
            self.agent_workflow.wait_for_image_created_in_infraenv()

            self.assign_api_ingress_ips()

            # generate terraform variable file
            self.generate_terraform_vars()

        def create_config(self):
            """
            Creates the OCP deploy config for the vSphere - not required for Assisted installer deployment
            """
            logger.debug(
                "create_config() is not required for Assisted installer deployment"
            )

        def deploy(self, log_cli_level="DEBUG"):
            """
            Deployment specific to OCP cluster on this platform

            Args:
                log_cli_level (str): not used for Assisted Installer deployment

            """
            logger.info(
                "Deploying OCP cluster on vSphere platform with Assistant Installer "
                "service running on MCE cluster"
            )

            log_step("download discovery iso from the pre-created InfraEnv")
            if not self.download_discovery_iso():
                raise RuntimeError("Failed to download discovery ISO image")

            log_step("Creating infrastructure in vSphere and DNS records via Terraform")
            previous_dir = os.getcwd()
            os.chdir(self.terraform_data_dir)
            self.terraform.initialize()

            if not os.path.isfile(self.discovery_iso_image):
                raise FileNotFoundError(
                    f"Discovery ISO image not found at {self.discovery_iso_image}"
                )

            self.terraform.apply(self.terraform_vars_file)
            os.chdir(previous_dir)

            # we need to populate the container policy for all created VMs
            # this is a workaround for vSphere clusters with strict network policies
            # https://issues.redhat.com/browse/OCPBUGS-74272
            log_step("Populating container policy on created VMs")
            server = config.ENV_DATA["vsphere_server"]
            user = config.ENV_DATA["vsphere_user"]
            password = config.ENV_DATA["vsphere_password"]
            vsphere = VSPHERE(server, user, password)
            vm_list = vsphere.get_vms_by_string(self.cluster_name)
            vm_ip_list = vsphere.get_vms_ips(vm_list)
            populate_containers_policy(vm_ip_list)

            self.agent_workflow.wait_agents_available(
                config.ENV_DATA["worker_replicas"]
            )
            self.agent_workflow.approve_agents()
            log_step(
                "Modifying DNS records for API and Ingress, pointing to host (machines) IPs"
            )
            agent_ip_list = self.agent_workflow.get_agents_external_ip_list()

            with config.RunWithProviderConfigContextIfAvailable():
                master_node_ips = get_node_ips(constants.MASTER_MACHINE)
                if not master_node_ips:
                    logger.info(
                        "No ExternalIP found on master nodes, falling back to InternalIP"
                    )
                    master_node_ips = get_node_internal_ips(constants.MASTER_MACHINE)

            create_dns_records_api_int(master_node_ips)

            logger.info("Waiting 60 seconds for DNS records to propagate")
            time.sleep(60)
            modify_dns_records(api_ips=master_node_ips, ingress_ips=agent_ip_list)

            log_step("Create agent using available hosts")
            ocp_version = config.DEPLOYMENT["installer_version"]
            if (
                ocp_version
                and is_ocp_version_gaed(ocp_version)
                and len(ocp_version.split(".")) in [1, 2]
            ):
                ocp_version = get_ocp_ga_version(ocp_version)
                logger.info(
                    f"using OCP GA version for Agent cluster deployment {ocp_version}"
                )
            elif ocp_version and "nightly" in ocp_version.lower():
                ocp_version = expose_ocp_version_safe(ocp_version)
                logger.info(
                    f"using OCP Nightly version for Agent cluster deployment {ocp_version}"
                )
            else:
                raise UnexpectedDeploymentConfiguration(
                    f"OCP version for Agent cluster deployment invalid: "
                    f"{config.DEPLOYMENT['installer_version']}"
                )

            cp_availability_policy = config.ENV_DATA.get(
                "cp_availability_policy", constants.AVAILABILITY_POLICY_HA
            )
            infra_availability_policy = config.ENV_DATA.get(
                "infra_availability_policy", constants.AVAILABILITY_POLICY_HA
            )
            disable_default_sources = config.ENV_DATA.get(
                "disable_default_sources", constants.DISABLE_DEFAULT_SOURCES
            )
            auto_repair = config.ENV_DATA.get("auto_repair", constants.AUTO_REPAIR)
            nodepool_replicas = config.ENV_DATA["worker_replicas"]

            with config.RunWithProviderConfigContextIfAvailable():
                hypershift = HyperShiftBase()
                hypershift.update_hcp_binary()

            hypershift.create_agent_ocp_cluster(
                self.cluster_name,
                nodepool_replicas=nodepool_replicas,
                ocp_version=ocp_version,
                cp_availability_policy=cp_availability_policy,
                infra_availability_policy=infra_availability_policy,
                disable_default_sources=disable_default_sources,
                auto_repair=auto_repair,
            )

            log_step("Waiting for hosted cluster to become available")
            wait_for_hosted_cluster_available(self.cluster_name, timeout=1200, sleep=30)

            create_kubeconfig_file_hosted_cluster()
            create_kubeadmin_password_file_hosted_cluster()

            log_step(
                "Waiting for worker nodes to appear and become ready in inventory of the Agent cluster"
            )
            wait_for_worker_nodes_ready(
                timeout=1200, sleep=30, expected_nodes=nodepool_replicas
            )

        def generate_terraform_vars(self):
            """
            Generates the terraform.tfvars.json file
            """
            self.terraform_vars_file = os.path.join(
                self.terraform_data_dir,
                "terraform.tfvars.json",
            )
            # control plane specs removed by purpose. HCP spoke clusters can not have own control plane nodes
            tfvars = {
                "cluster_id": self.cluster_name,
                "vsphere_server": config.ENV_DATA["vsphere_server"],
                "vsphere_user": config.ENV_DATA["vsphere_user"],
                "vsphere_password": config.ENV_DATA["vsphere_password"],
                "vsphere_cluster": config.ENV_DATA["vsphere_cluster"],
                "vsphere_datacenter": config.ENV_DATA["vsphere_datacenter"],
                "vsphere_datastore": config.ENV_DATA["vsphere_datastore"],
                "vm_network": config.ENV_DATA["vm_network"],
                "base_domain": config.ENV_DATA["base_domain"],
                "api_ip": self.api_vip,
                "ingress_ip": self.ingress_vip,
                "iso_image": self.discovery_iso_image,
                "compute_count": config.ENV_DATA["worker_replicas"],
                "compute_memory": config.ENV_DATA["compute_memory"],
                "compute_num_cpus": config.ENV_DATA["worker_num_cpus"],
                "system_disk_size": constants.VM_ROOT_DISK_SIZE,
                "compute_data_disks_count": config.ENV_DATA.get("extra_disks", 1),
                "compute_data_disks_size": config.ENV_DATA.get(
                    "device_size", defaults.DEVICE_SIZE
                ),
                "control_plane_count": 0,
            }
            if config.ENV_DATA.get("vsphere_storage_policy"):
                tfvars["vsphere_storage_policy"] = config.ENV_DATA[
                    "vsphere_storage_policy"
                ]
            with open(self.terraform_vars_file, "w") as tf_var_file:
                json.dump(tfvars, tf_var_file, indent=4)

        def assign_api_ingress_ips(self):
            """
            Request API and Ingress IPs from IPAM server
            """
            ipam = IPAM(appiapp="address")
            subnet = config.ENV_DATA["machine_cidr"].split("/")[0]
            self.api_vip = ipam.assign_ip(f"api.{self.cluster_name}", subnet)
            self.ingress_vip = ipam.assign_ip(f"ingress.{self.cluster_name}", subnet)
            logger.info(
                f"Assigned (reserved) API ({self.api_vip}) and Ingress ({self.ingress_vip}) IPs"
            )

        @config.run_with_provider_context_if_available
        def download_discovery_iso(self):
            """
            Download the ISO image from the InfraEnv to cluster_path of the client cluster
            Assumption is that this method is called from the client context, and th InfraEnv is created on the
            management cluster (Provider context)

            Returns:
                str: Path to downloaded ISO image or None if download failed
            """
            from ocs_ci.ocs.ocp import OCP as OCPobj

            infraenv_obj = OCPobj(kind=constants.INFRA_ENV, namespace=self.cluster_name)
            infraenv_list = infraenv_obj.get().get("items", [])

            if not infraenv_list:
                logger.error(f"No InfraEnv found in namespace {self.cluster_name}")
                return None

            infraenv = infraenv_list[0]
            iso_url = infraenv.get("status", {}).get("isoDownloadURL")

            if not iso_url:
                logger.error(
                    f"No ISO download URL found in InfraEnv {self.cluster_name}"
                )
                return None

            logger.info(
                f"Downloading ISO image from {iso_url} to {self.discovery_iso_image}"
            )

            try:
                return download_with_retries(
                    iso_url, self.discovery_iso_image, max_retries=20
                )
            except Exception as e:
                self.discovery_iso_image = None
                logger.error(f"Failed to download ISO image: {e}")
                return None

    def deploy_ocp(self, log_cli_level="DEBUG"):
        """
        Deployment specific to OCP cluster on vSphere platform

        Args:
            log_cli_level (str): openshift installer's log level
                (default: "DEBUG")

        """
        cluster_name_parts = config.ENV_DATA.get("cluster_name").split("-")
        prefix = cluster_name_parts[0]
        if not (
            prefix.startswith(tuple(constants.PRODUCTION_JOBS_PREFIX))
            or config.DEPLOYMENT.get("force_deploy_multiple_clusters")
        ):
            if self.check_cluster_existence(prefix):
                raise exceptions.SameNamePrefixClusterAlreadyExistsException(
                    f"Cluster with name prefix {prefix} already exists. "
                    f"Please destroy the existing cluster for a new cluster "
                    f"deployment"
                )
        super(VSPHEREAgentAI, self).deploy_ocp(log_cli_level)

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Destroy OCP cluster specific to vSphere Assisted installer

        Args:
            log_level (str): this parameter is not used here

        """
        # Download terraform binary based on terraform version
        # in terraform.log
        terraform_version = Terraform.get_terraform_version()

        terraform_installer = get_terraform(version=terraform_version)
        config.ENV_DATA["terraform_installer"] = terraform_installer

        # removing mon and osd pods are skipped. ODF on Agent clusters is not supposed to have own ceph components.

        terraform_data_dir = os.path.join(
            self.cluster_path, constants.TERRAFORM_DATA_DIR
        )
        tfvars = os.path.join(
            config.ENV_DATA.get("cluster_path"),
            constants.TERRAFORM_DATA_DIR,
            "terraform.tfvars.json",
        )

        # terraform initialization and destroy cluster
        try:
            logger.info(
                "Destroying infrastructure in vSphere and DNS records from Assisted Installer deployment "
                "(via Terraform)"
            )
            terraform_work_dir = os.path.join(os.getcwd(), "terraform/ai/vsphere/")
            terraform = Terraform(os.path.join(terraform_work_dir))

            previous_dir = os.getcwd()
            os.chdir(terraform_data_dir)
            terraform.initialize()
            terraform.destroy(tfvars)
            os.chdir(previous_dir)
        except exceptions.CommandFailed as err:
            logger.warning(
                f"Failed to destroy cluster resources via Terraform: {err}\n"
                "(ignoring the failure and continuing the destroy process to remove other resources)"
            )

        # release IPs
        try:
            release_reserved_ips(self.cluster_name)
        except Exception as err:
            logger.warning(
                f"Failed to release reserved IPs: {err}\n"
                "Failure may happen due to already released IPs with modify_dns_records call. "
                "(ignoring the failure and continuing the destroy process to remove other resources)"
            )

        # post destroy checks
        self.post_destroy_checks()


class VSPHEREUPIFlexy(VSPHEREBASE):
    """
    A class to handle vSphere UPI Flexy deployment
    """

    def __init__(self):
        super().__init__()

    class OCPDeployment(BaseOCPDeployment):
        def __init__(self):
            self.flexy_deployment = True
            super().__init__()
            self.flexy_instance = FlexyVSPHEREUPI()

            # create terraform_data directory (used for compatibility with rest
            # of the ocs-ci)
            self.terraform_data_dir = os.path.join(
                self.cluster_path, constants.TERRAFORM_DATA_DIR
            )
            create_directory_path(self.terraform_data_dir)

        def deploy_prereq(self):
            """
            Instantiate proper flexy class here

            """
            super().deploy_prereq()
            self.flexy_instance.deploy_prereq()

        def deploy(self, log_level=""):
            """
            Deployment specific to OCP cluster on this platform

            Args:
                log_level (str): openshift installer's log level
                    (default: "DEBUG")

            """
            self.flexy_instance.deploy(log_level)
            self.test_cluster()

        def destroy(self, log_level=""):
            """
            Destroy cluster using Flexy
            """
            self.flexy_instance.destroy()

    def destroy_cluster(self, log_level="DEBUG"):
        """
        Destroy OCP cluster specific to vSphere UPI Flexy

        Args:
            log_level (str): log level openshift-installer (default: DEBUG)

        """
        super().destroy_cluster(log_level)


def change_vm_root_disk_size(machine_file):
    """
    Change the root disk size of VM from constants.CURRENT_VM_ROOT_DISK_SIZE
    to constants.VM_ROOT_DISK_SIZE

    Args:
         machine_file (str): machine file to change the disk size
    """
    disk_size_prefix = "size             = "
    current_vm_root_disk_size = (
        f"{disk_size_prefix}{constants.CURRENT_VM_ROOT_DISK_SIZE}"
    )
    vm_root_disk_size = f"{disk_size_prefix}{constants.VM_ROOT_DISK_SIZE}"
    replace_content_in_file(machine_file, current_vm_root_disk_size, vm_root_disk_size)


def sync_time_with_host(machine_file, enable=False):
    """
    Syncs the guest time with host

    Args:
         machine_file (str): machine file to sync the guest time with host
         enable (bool): True to sync guest time with host

    """
    # terraform will support only lowercase bool
    enable = str(enable).lower()
    to_change = 'enable_disk_uuid = "true"'
    sync_time = f'{to_change}\n sync_time_with_host = "{enable}"'

    replace_content_in_file(machine_file, to_change, sync_time)


def clone_openshift_installer():
    """
    Clone the openshift installer repo
    """
    # git clone repo from openshift installer
    # installer ( https://github.com/openshift/installer ) master and
    # other branches (greater than release-4.3) structure has been
    # changed. Use appropriate branch when ocs-ci is ready
    # with the changes.
    # Note: Currently use release-4.3 branch for the ocp versions
    # which is greater than 4.3
    upi_repo_path = os.path.join(constants.EXTERNAL_DIR, "installer")
    ocp_version = get_ocp_version()
    # supporting folder structure from ocp4.5
    if Version.coerce(ocp_version) >= Version.coerce("4.5"):
        if config.ENV_DATA["sno"]:
            constants.VSPHERE_INSTALLER_REPO = (
                "https://gitlab.cee.redhat.com/srozen/installer.git"
            )
            clone_repo(
                url=constants.VSPHERE_INSTALLER_REPO,
                location=upi_repo_path,
                branch="master",
                clone_type="normal",
                sparse_checkout_dirs=["upi/vsphere"],
            )
        else:
            # due to failure domain changes in 4.13, use 4.12 branch till
            # we incorporate changes
            # Once https://github.com/openshift/installer/issues/6810 issue is fixed,
            # we need to revert the changes
            if version.get_semantic_version(
                ocp_version
            ) == version.get_semantic_version("4.13"):
                clone_repo(
                    url=constants.VSPHERE_INSTALLER_REPO,
                    location=upi_repo_path,
                    branch="release-4.12",
                    sparse_checkout_dirs=["upi/vsphere"],
                )
            else:
                if config.DEPLOYMENT.get("dual_stack") or config.DEPLOYMENT.get("ipv6"):
                    constants.VSPHERE_INSTALLER_REPO = (
                        "https://gitlab.cee.redhat.com/srozen/installer_ipv6.git"
                    )
                    if config.DEPLOYMENT.get("dual_stack"):
                        branch = "dual-stack"
                    else:
                        branch = "master"
                else:
                    branch = f"release-{ocp_version}"
                clone_repo(
                    url=constants.VSPHERE_INSTALLER_REPO,
                    location=upi_repo_path,
                    branch=branch,
                    sparse_checkout_dirs=["upi/vsphere"],
                )
    elif Version.coerce(ocp_version) == Version.coerce("4.4"):
        clone_repo(
            url=constants.VSPHERE_INSTALLER_REPO,
            location=upi_repo_path,
            branch=constants.VSPHERE_INSTALLER_BRANCH,
            sparse_checkout_dirs=["upi/vsphere"],
        )
    else:
        clone_repo(
            url=constants.VSPHERE_INSTALLER_REPO,
            location=upi_repo_path,
            branch=f"release-{ocp_version}",
            sparse_checkout_dirs=["upi/vsphere"],
        )


def change_mem_and_cpu():
    """
    Increase CPUs and memory for nodes
    """
    worker_num_cpus = config.ENV_DATA.get("worker_num_cpus")
    master_num_cpus = config.ENV_DATA.get("master_num_cpus")
    worker_memory = config.ENV_DATA.get("compute_memory")
    master_memory = config.ENV_DATA.get("master_memory")
    if worker_num_cpus or master_num_cpus or master_memory or worker_memory:
        with open(constants.VSPHERE_MAIN, "r") as fd:
            obj = hcl2.load(fd)
            if worker_num_cpus:
                obj["module"]["compute"]["num_cpu"] = worker_num_cpus
            if master_num_cpus:
                obj["module"]["control_plane"]["num_cpu"] = master_num_cpus
            if worker_memory:
                obj["module"]["compute"]["memory"] = worker_memory
            if master_memory:
                obj["module"]["control_plane"]["memory"] = master_memory
        # Dump data to json file since hcl module
        # doesn't support dumping of data in HCL format
        dump_data_to_json(obj, f"{constants.VSPHERE_MAIN}.json")
        os.rename(constants.VSPHERE_MAIN, f"{constants.VSPHERE_MAIN}.backup")


def update_gw(str_to_replace, config_file):
    """
    Updates the gateway

    Args:
        str_to_replace (str): string to replace in config file
        config_file (str): file to replace the string

    """
    # update gateway
    if config.ENV_DATA.get("gateway"):
        if config.DEPLOYMENT.get("dual_stack"):
            gw = config.ENV_DATA.get("gateway_ipv6", config.ENV_DATA.get("gateway"))
        else:
            gw = config.ENV_DATA.get("gateway")
        replace_content_in_file(config_file, str_to_replace, f"{gw}")


def add_shutdown_wait_timeout():
    """
    Add shutdown_wait_timeout to VM's

    shutdown_wait_timeout is the amount of time, in minutes, to wait for a graceful guest shutdown
    when making necessary updates to the virtual machine. If force_power_off is set to true, the VM will be
    force powered-off after this timeout, otherwise an error is returned. Default: 3 minutes.

    """
    if config.DEPLOYMENT.get("dual_stack"):
        with open(constants.VM_MAIN, "r") as fd:
            content = fd.read()
        content = content.replace(
            '"stealclock.enable"',
            '"shutdown_wait_timeout" = 10\n' '    "stealclock.enable"',
        )
        with open(constants.VM_MAIN, "w") as fd:
            fd.write(content)
    else:
        with open(constants.VM_MAIN, "r") as fd:
            obj = hcl2.load(fd)
            obj["resource"][0]["vsphere_virtual_machine"]["vm"][
                "shutdown_wait_timeout"
            ] = 10
        dump_data_to_json(obj, f"{constants.VM_MAIN}.json")
        os.rename(constants.VM_MAIN, f"{constants.VM_MAIN}.backup")


def enable_efi_secure_boot():
    """
    Enable EFI secure boot mode in VMs.
    """
    used_tf_file = False
    if os.path.isfile(constants.VM_MAIN):
        used_tf_file = True
        with open(constants.VM_MAIN, "r") as fd:
            obj = hcl2.load(fd)
    else:
        with open(f"{constants.VM_MAIN}.json", "r") as fd:
            obj = json.load(fd)
    obj["resource"][0]["vsphere_virtual_machine"]["vm"]["firmware"] = "efi"
    obj["resource"][0]["vsphere_virtual_machine"]["vm"][
        "efi_secure_boot_enabled"
    ] = "true"
    dump_data_to_json(obj, f"{constants.VM_MAIN}.json")
    if used_tf_file:
        os.rename(constants.VM_MAIN, f"{constants.VM_MAIN}.backup")


def update_dns():
    """
    Updates the DNS
    """
    # update DNS
    if config.ENV_DATA.get("dns"):
        replace_content_in_file(
            constants.INSTALLER_IGNITION,
            constants.INSTALLER_DEFAULT_DNS,
            f"{config.ENV_DATA.get('dns')}",
        )


def update_zone():
    """
    Updates the zone in constants.INSTALLER_ROUTE53
    """
    # update the zone in route
    if config.ENV_DATA.get("region"):
        def_zone = 'provider "aws" { region = "%s" } \n' % config.ENV_DATA.get("region")
        replace_content_in_file(constants.INSTALLER_ROUTE53, "xyz", def_zone)


def update_path():
    """
    Updates Path to var.folder in resource vsphere_folder
    """
    logger.debug(f"Updating path to var.folder in {constants.VSPHERE_MAIN}")
    replace_str = "path          = var.cluster_id"
    replace_content_in_file(
        constants.VSPHERE_MAIN, replace_str, "path          = var.folder"
    )


def add_var_folder():
    """
    Add folder variable to vsphere variables.tf
    """
    # read the variables.tf data to var_data
    with open(constants.VSPHERE_VAR, "r") as fd:
        var_data = fd.read()

    # backup the variables.tf
    os.rename(constants.VSPHERE_VAR, f"{constants.VSPHERE_VAR}.backup")

    # write var_data along with folder variable at the end of file
    with open(constants.VSPHERE_VAR, "w+") as fd:
        fd.write(var_data)
        fd.write('\nvariable "folder" {\n')
        fd.write("  type    = string\n")
        fd.write("}\n")


def update_machine_conf(folder_structure=True):
    """
    Updates the machine configurations

    Args:
        folder_structure (bool): True if folder structure installations.
            Currently True for OCP release greater than 4.4 versions

    """
    cidr_var = "var.machine_cidr"

    if not folder_structure:
        gw_string = "${cidrhost(%s,1)}" % cidr_var
        gw_conf_file = constants.INSTALLER_IGNITION
        disk_size_conf_file = constants.INSTALLER_MACHINE_CONF
        # update dns
        update_dns()

        # update the zone in route
        update_zone()

        # increase CPUs and memory
        change_mem_and_cpu()

    else:
        if Version.coerce(get_ocp_version()) >= Version.coerce("4.6"):
            gw_string = "${cidrhost(%s, 1)}" % cidr_var
            gw_conf_file = constants.VM_MAIN
        else:
            cidr_ref = cidr_var.replace("var.", "")
            gw_string = "${cidrhost(%s, 1)}" % cidr_ref
            gw_conf_file = constants.VM_IFCFG

        disk_size_conf_file = constants.VM_MAIN

        # change cluster ID to folder
        update_path()

        # Add variable folder to variables.tf
        add_var_folder()

    # update gateway
    update_gw(gw_string, gw_conf_file)

    # change root disk size
    change_vm_root_disk_size(disk_size_conf_file)


def generate_terraform_vars_and_update_machine_conf():
    """
    Generates the terraform.tfvars file
    """
    ocp_version = get_ocp_version()
    folder_structure = False
    if Version.coerce(ocp_version) >= Version.coerce("4.5"):

        folder_structure = True
        # export AWS_REGION
        set_aws_region()

        # generate terraform variable file
        generate_terraform_vars_with_folder()

        # update the machine configurations
        update_machine_conf(folder_structure)

        if (
            Version.coerce(ocp_version) >= Version.coerce("4.5")
            and not config.ENV_DATA["sno"]
        ):
            modify_haproxyservice()
    else:
        # generate terraform variable file
        generate_terraform_vars_with_out_folder()

        # update the machine configurations
        update_machine_conf(folder_structure)


def resolve_vm_template():
    """
    Resolve the VM template to use based on configuration.

    Priority:
    1. vm_template_overwrite (for early testing)
    2. vm_templates[rhcos_version] (new multi-version support)
    3. vm_template (legacy fallback)

    Returns:
        str: The VM template name to use
    """
    # Check for override first (early testing)
    if config.ENV_DATA.get("vm_template_overwrite"):
        template = config.ENV_DATA["vm_template_overwrite"]
        logger.info(f"Using overridden VM template: {template}")
        return template

    # Check for multi-version templates
    vm_templates = config.ENV_DATA.get("vm_templates")
    rhcos_version = config.ENV_DATA.get("rhcos_version")

    if vm_templates:
        # Default to RHCOS 9 if no version specified
        if not rhcos_version:
            rhcos_version = "9"
            logger.info("No rhcos_version specified, defaulting to RHCOS 9")

        # Ensure rhcos_version is a string for dictionary lookup
        rhcos_version = str(rhcos_version)

        template = vm_templates.get(rhcos_version)
        if template:
            logger.info(f"Using RHCOS {rhcos_version} template: {template}")
            return template
        else:
            logger.warning(
                f"RHCOS version {rhcos_version} not found in vm_templates, "
                "falling back to vm_template"
            )

    # Fallback to legacy single template
    template = config.ENV_DATA.get("vm_template")
    logger.info(f"Using legacy vm_template: {template}")
    return template


def generate_terraform_vars_with_folder():
    """
    Generates the terraform.tfvars file which includes folder structure
    """
    # generate terraform variables from template
    logger.info("Generating terraform variables with folder structure")
    cluster_domain = (
        f"{config.ENV_DATA.get('cluster_name')}."
        f"{config.ENV_DATA.get('base_domain')}"
    )
    config.ENV_DATA["cluster_domain"] = cluster_domain

    if not config.ENV_DATA["sno"]:
        # Form the ignition paths
        bootstrap_ignition_path = os.path.join(
            config.ENV_DATA["cluster_path"], constants.BOOTSTRAP_IGN
        )
        control_plane_ignition_path = os.path.join(
            config.ENV_DATA["cluster_path"], constants.MASTER_IGN
        )
        compute_ignition_path = os.path.join(
            config.ENV_DATA["cluster_path"], constants.WORKER_IGN
        )

        # Update ignition paths to ENV_DATA
        config.ENV_DATA["bootstrap_ignition_path"] = bootstrap_ignition_path
        config.ENV_DATA["control_plane_ignition_path"] = control_plane_ignition_path
        config.ENV_DATA["compute_ignition_path"] = compute_ignition_path

    # Copy DNS address to vm_dns_addresses
    config.ENV_DATA["vm_dns_addresses"] = config.ENV_DATA["dns"]

    # Get the infra ID from metadata.json and update in ENV_DATA
    metadata_path = os.path.join(config.ENV_DATA["cluster_path"], "metadata.json")
    if os.path.exists(metadata_path):
        metadata_dct = json_to_dict(metadata_path)
        config.ENV_DATA["folder"] = metadata_dct["infraID"]

    # expand ssh_public_key_path and update in ENV_DATA
    ssh_public_key_path = os.path.expanduser(config.DEPLOYMENT["ssh_key"])
    config.ENV_DATA["ssh_public_key_path"] = ssh_public_key_path

    # Resolve RHCOS template to use
    # Supports: vm_template_overwrite (early testing), vm_templates (multi-version), vm_template (legacy)
    if config.ENV_DATA["sno"]:
        config.ENV_DATA["iso_file"] = f"ISO/{config.ENV_DATA['cluster_name']}.iso"
        config.ENV_DATA["vm_template"] = "sno_template1"
        create_terraform_var_file("terraform_4_5_sno.tfvars.j2")
    else:
        config.ENV_DATA["vm_template"] = resolve_vm_template()
        create_terraform_var_file("terraform_4_5.tfvars.j2")


def create_terraform_var_file(terraform_var_template):
    """
    Creates the terraform variable file from jinja template

    Args:
        terraform_var_template (str): terraform template in jinja format

    """
    _templating = Templating()
    terraform_var_template_path = os.path.join("ocp-deployment", terraform_var_template)
    if "\\" in config.ENV_DATA["vsphere_user"]:
        vsphere_user = config.ENV_DATA["vsphere_user"]
        config.ENV_DATA["vsphere_user"] = vsphere_user.replace("\\", "\\\\")
    terraform_config_str = _templating.render_template(
        terraform_var_template_path, config.ENV_DATA
    )

    terraform_var_yaml = os.path.join(
        config.ENV_DATA["cluster_path"],
        constants.TERRAFORM_DATA_DIR,
        "terraform.tfvars.yaml",
    )
    with open(terraform_var_yaml, "w") as f:
        f.write(terraform_config_str)

    convert_yaml2tfvars(terraform_var_yaml)


def generate_terraform_vars_with_out_folder():
    """
    Generates the normal ( old structure ) terraform.tfvars file
    """
    logger.info("Generating terraform variables without folder structure")

    # upload bootstrap ignition to public access server
    bootstrap_path = os.path.join(
        config.ENV_DATA.get("cluster_path"), constants.BOOTSTRAP_IGN
    )
    remote_path = os.path.join(
        config.ENV_DATA.get("path_to_upload"),
        f"{config.RUN.get('run_id')}_{constants.BOOTSTRAP_IGN}",
    )
    upload_file(
        config.ENV_DATA.get("httpd_server"),
        bootstrap_path,
        remote_path,
        config.ENV_DATA.get("httpd_server_user"),
        config.ENV_DATA.get("httpd_server_password"),
    )

    # generate bootstrap ignition url
    path_to_bootstrap_on_remote = remote_path.replace("/var/www/html/", "")
    bootstrap_ignition_url = (
        f"http://{config.ENV_DATA.get('httpd_server')}/"
        f"{path_to_bootstrap_on_remote}"
    )
    logger.info(f"bootstrap_ignition_url: {bootstrap_ignition_url}")
    config.ENV_DATA["bootstrap_ignition_url"] = bootstrap_ignition_url

    # load master and worker ignitions to variables
    master_ignition_path = os.path.join(
        config.ENV_DATA.get("cluster_path"), constants.MASTER_IGN
    )
    master_ignition = read_file_as_str(f"{master_ignition_path}")
    config.ENV_DATA["control_plane_ignition"] = master_ignition

    worker_ignition_path = os.path.join(
        config.ENV_DATA.get("cluster_path"), constants.WORKER_IGN
    )
    worker_ignition = read_file_as_str(f"{worker_ignition_path}")
    config.ENV_DATA["compute_ignition"] = worker_ignition

    cluster_domain = (
        f"{config.ENV_DATA.get('cluster_name')}."
        f"{config.ENV_DATA.get('base_domain')}"
    )
    config.ENV_DATA["cluster_domain"] = cluster_domain

    # generate terraform variables from template
    create_terraform_var_file("terraform.tfvars.j2")


def comment_bootstrap_in_lb_module():
    """
    Commenting the bootstrap module in vsphere main.tf
    """
    logger.debug(f"Commenting bootstrap module in {constants.VSPHERE_MAIN}")
    replace_str = "module.ipam_bootstrap.ip_addresses[0]"
    replace_content_in_file(constants.VSPHERE_MAIN, replace_str, f"//{replace_str}")


def modify_haproxyservice():
    """
    Add ExecStop in haproxy service
    """
    to_change = "TimeoutStartSec=0"
    execstop = f"{to_change}\nExecStop=/bin/podman rm -f haproxy"

    replace_content_in_file(constants.TERRAFORM_HAPROXY_SERVICE, to_change, execstop)

    if config.DEPLOYMENT.get("proxy"):
        http_proxy = config.DEPLOYMENT["proxy_http_proxy"]
        https_proxy = config.DEPLOYMENT.get(
            "proxy_https_proxy",
            config.DEPLOYMENT["proxy_http_proxy"],
        )
        replace_content_in_file(
            constants.TERRAFORM_HAPROXY_SERVICE,
            "[Service]",
            (
                "[Service]\n"
                f'Environment="http_proxy={http_proxy}"\n'
                f'Environment="https_proxy={https_proxy}"'
            ),
            fail_if_not_found=True,
        )

    if config.DEPLOYMENT.get("disconnected"):
        haproxy_service_content = read_file_as_str(constants.TERRAFORM_HAPROXY_SERVICE)
        if constants.HAPROXY_LB_IMAGE in haproxy_service_content:
            # OCP >= 4.18: standalone image, not part of the release payload,
            # has to be mirrored separately
            haproxy_image = constants.HAPROXY_LB_IMAGE
            mirrored_haproxy_image = mirror_image(haproxy_image)
        elif constants.HAPROXY_LB_IMAGE_LEGACY in haproxy_service_content:
            # OCP <= 4.17: part of the release payload, already mirrored by
            # mirror_ocp_release_images()
            haproxy_image = constants.HAPROXY_LB_IMAGE_LEGACY
            mirrored_haproxy_image = config.DEPLOYMENT.get("haproxy_router_image")
        else:
            raise UnexpectedDeploymentConfiguration(
                f"Unable to find a known haproxy image reference "
                f"('{constants.HAPROXY_LB_IMAGE_LEGACY}' or "
                f"'{constants.HAPROXY_LB_IMAGE}') in "
                f"{constants.TERRAFORM_HAPROXY_SERVICE}. The openshift-installer "
                f"haproxy.service template has likely changed again - update "
                f"modify_haproxyservice() to handle the new image reference."
            )
        if not mirrored_haproxy_image:
            raise UnexpectedDeploymentConfiguration(
                f"Disconnected deployment requires a mirrored haproxy image "
                f"for '{haproxy_image}', but none is available."
            )
        replace_content_in_file(
            constants.TERRAFORM_HAPROXY_SERVICE,
            haproxy_image,
            mirrored_haproxy_image,
            fail_if_not_found=True,
        )
        replace_content_in_file(
            constants.TERRAFORM_HAPROXY_SERVICE,
            "podman pull",
            (
                "podman pull --tls-verify=false "
                f"--creds {config.DEPLOYMENT['mirror_registry_user']}:"
                f"{config.DEPLOYMENT['mirror_registry_password']}"
            ),
            fail_if_not_found=True,
        )


def assign_ips(num_of_vips=None, hosts=None):
    """
    Assign IPs to hosts from IPAM server and return the IPs
    Takes either num_of_vips or hosts as input. If both are passed, num_of_vips will be considered
    and hosts will be ignored

    We have to pass similar config while deploying Provider/Client mode cluster

    #   ENV_DATA:
    #       # MS cluster on custom secondary-2 subnet
    #       subnet_type: 'secondary_mcidr2'
    #       machine_cidr: '10.206.16.0/23'

    Args:
        num_of_vips (int): Number of IPs to assign
        hosts (list): List of hosts to assign IPs

    Raises:
        ValueError: Either hosts or num_of_vips should be passed
    """
    ipam = IPAM(appiapp="address")
    subnet = config.ENV_DATA["machine_cidr"].split("/")[0]

    if num_of_vips:
        hosts = [
            f"{config.ENV_DATA.get('cluster_name')}-{i}" for i in range(num_of_vips)
        ]
        ips = ipam.assign_ips(hosts, subnet)
    elif hosts:
        hosts = [f"{host}" for host in hosts]
        ips = ipam.assign_ips(hosts, subnet)
    else:
        logger.error("Either hosts or num_of_vips should be passed")
        raise ValueError("Either hosts or num_of_vips should be passed")

    logger.debug(f"IPs reserved for hosts {hosts} are {ips}")
    return ips


def release_ips(hosts):
    """
    Release IPs

    Args:
        hosts (list): List of hosts to release IPs
    """
    if not hosts:
        logger.info("No hosts to release IPs")
        return
    ipam = IPAM(appiapp="address")
    ipam.release_ips(hosts)


def create_dns_records(ips):
    """
    Create DNS records

    Args:
        ips (list): List if IPs for creating DNS records

    """
    logger.info("creating DNS records")
    dns_record_names = [
        f"api.{config.ENV_DATA.get('cluster_name')}",
        f"*.apps.{config.ENV_DATA.get('cluster_name')}",
    ]
    _create_dns_records_helper(dns_record_names, ips)


def create_dns_records_api_int(ip_list):
    """
    Create DNS record for api-int prefix

    Args:
        ip_list list(str): IP addresses for the api-int DNS record

    Example:
        For cluster_name='<cluster_name>' and base_domain='qe.rh-ocs.com',
        creates: api-int.<cluster_name>.qe.rh-ocs.com -> ip
    """
    logger.info("Creating api-int DNS record")
    dns_record_name = f"api-int.{config.ENV_DATA.get('cluster_name')}"
    _create_dns_records_helper([dns_record_name], ip_list)


def _create_dns_records_helper(dns_record_names: list[str], ips: list):
    """
    Helper function to create DNS records. Not supposed to be called directly.
    """
    aws = AWS()
    responses = []
    dns_record_mapping = {}
    for index, record in enumerate(dns_record_names):
        dns_record_mapping[record] = ips[index]
    logger.debug(f"dns_record_mapping: {dns_record_mapping}")
    zone_id = aws.get_hosted_zone_id_for_domain(config.ENV_DATA["base_domain"])

    for record in dns_record_names:
        responses.append(
            aws.update_hosted_zone_record(
                zone_id=zone_id,
                record_name=record,
                data=dns_record_mapping[record],
                type="A",
                operation_type="Add",
            )
        )

    # wait for records to create
    logger.info("Waiting for record response")
    aws.wait_for_record_set(response_list=responses)
    logger.info("Records created successfully")


def delete_dns_records():
    """
    Deletes DNS records
    """
    logger.info("Deleting DNS records")
    aws = AWS()
    cluster_domain = (
        f"{config.ENV_DATA.get('cluster_name')}."
        f"{config.ENV_DATA.get('base_domain')}"
    )
    # get the record sets
    record_sets = aws.get_record_sets()

    # form the record sets to delete
    records_to_delete = [
        f"api.{cluster_domain}.",
        f"\\052.apps.{cluster_domain}.",
    ]

    # Only delete api-int for hosted cluster agent platform
    if config.ENV_DATA.get("hosted_cluster_platform") == "agent":
        records_to_delete.append(f"api-int.{cluster_domain}.")
        logger.info(
            "Including api-int DNS record for deletion (hosted cluster agent platform)"
        )

    # delete the records
    hosted_zone_id = aws.get_hosted_zone_id_for_domain()
    logger.info(f"hosted zone id: {hosted_zone_id}")
    for record in record_sets:
        if record["Name"] in records_to_delete:
            aws.delete_record(record, hosted_zone_id)


def modify_dns_records(api_ips, ingress_ips, ttl=60):
    """
    Update existing DNS records with multiple IP addresses.

    Args:
        api_ips (list(str)): IPs for api.<cluster>.
        ingress_ips (list(str)): IPs for *.apps.<cluster>.
        ttl (int, optional): TTL for the records (defaults to 60).
    """
    if not api_ips or not ingress_ips:
        raise ValueError("Both api_ips and apps_ips must be provided")

    cluster_domain = (
        f"{config.ENV_DATA.get('cluster_name')}."
        f"{config.ENV_DATA.get('base_domain')}"
    )
    record_map = {
        f"api.{cluster_domain}.": api_ips,
        f"*.apps.{cluster_domain}.": ingress_ips,
    }

    aws = AWS()
    zone_id = aws.get_hosted_zone_id_for_domain(config.ENV_DATA["base_domain"])
    change_batch = {
        "Changes": [
            {
                "Action": "UPSERT",
                "ResourceRecordSet": {
                    "Name": record_name,
                    "Type": "A",
                    "TTL": ttl,
                    "ResourceRecords": [{"Value": ip} for ip in dict.fromkeys(ips)],
                },
            }
            for record_name, ips in record_map.items()
        ]
    }

    logger.info(
        "Submitting DNS UPSERT for %s",
        ", ".join(
            f"{name} -> {', '.join(dict.fromkeys(ips))}"
            for name, ips in record_map.items()
        ),
    )
    route53_client = boto3.client("route53")
    try:
        response = route53_client.change_resource_record_sets(
            HostedZoneId=zone_id,
            ChangeBatch=change_batch,
        )
    except ClientError as e:
        logger.error("Failed to update DNS: %s", e)
        raise
    aws.wait_for_record_set(response_list=[response])
    logger.info("DNS records modified successfully")


def get_ignition_provider_version():
    """
    Gets the ignition provider version based on OCP version

    Returns:
        str: ignition provider version

    """
    if version.get_semantic_ocp_version_from_config() >= version.VERSION_4_11:
        return "v2.1.2"
    else:
        return "v2.1.0"


def comment_sensitive_var():
    """
    Comment out sensitive var in vm/variables.tf
    """
    str_to_modify = "sensitive = true"
    target_str = "//sensitive = true"
    logger.debug(
        f"commenting out {str_to_modify} in {constants.VM_VAR} as current terraform version doesn't support"
    )
    replace_content_in_file(constants.VM_VAR, str_to_modify, target_str)


def enable_hardware_virtualization():
    """
    Enables Hardware Virtualization
    """
    # backup the existing VM_MAIN_JSON
    ep_time = int(time.time())
    file_name, file_extension = os.path.splitext(
        os.path.basename(constants.VM_MAIN_JSON)
    )
    backup_file_name = f"{file_name}_{ep_time}{file_extension}"
    backup_file_path = os.path.join(
        os.path.dirname(constants.VM_MAIN_JSON), backup_file_name
    )

    copyfile(constants.VM_MAIN_JSON, backup_file_path)

    # convert json content to dictionary
    terraform_json_content = json_to_dict(constants.VM_MAIN_JSON)

    vm_resource = terraform_json_content["resource"][0]["vsphere_virtual_machine"]
    vm_resource["vm"].update(constants.hardware_virtualization_config)

    # write data t json file
    dump_data_to_json(terraform_json_content, constants.VM_MAIN_JSON)


def release_reserved_ips(name: str):
    """
    Release reserved API and Ingress IPs
    """
    logger.info("Releasing reserved API and Ingress IPs")
    ipam = IPAM(appiapp="address")
    ipam.release_ips(
        [
            f"api.{name}",
            f"ingress.{name}",
        ]
    )


def populate_containers_policy(vm_ip_list):
    """
    Populate /etc/containers/policy.json with relaxed defaults

    Args:
        vm_ip_list (list): List of VM IPs to configure
    """
    logger.info("Populating /etc/containers/policy.json on VMs")
    # Populate remote command to set containers policy with relaxed defaults
    cmd = """sudo tee /etc/containers/policy.json >/dev/null <<'EOF'
{
  \"default\": [
    {
      \"type\": \"insecureAcceptAnything\"
    }
  ],
  \"transports\": {
    \"docker\": {
      \"registry.redhat.io/multicluster-engine\": [
        {
          \"type\": \"insecureAcceptAnything\"
        }
      ]
    }
  }
}
EOF
"""

    for ip in vm_ip_list:
        ssh = Connection(
            host=ip,
            user=constants.VSPHERE_NODE_USER,
            password="",
            private_key=os.path.expanduser(config.DEPLOYMENT["ssh_key_private"]),
            stdout=True,
        )
        _, out, _ = ssh.exec_cmd(cmd)
        logger.info(f"Output for {ip}: {out}")
