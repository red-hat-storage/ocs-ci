"""
All multicluster specific utility functions and classes can be here

"""

import logging
import tempfile

from ocs_ci.framework import config as ocsci_config, config
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.catalog_source import CatalogSource
from ocs_ci.ocs.utils import (
    get_non_acm_cluster_indexes,
    get_passive_acm_index,
    get_primary_cluster_index,
    get_active_acm_index,
    get_all_acm_indexes,
)
from ocs_ci.ocs.constants import MDR_ROLES, RDR_ROLES, ACM_RANK, MANAGED_CLUSTER_RANK
from ocs_ci.utility import templating
from ocs_ci.utility.utils import (
    TimeoutSampler,
    run_cmd,
    exec_cmd,
    wait_for_machineconfigpool_status,
    get_acm_mce_build_tag,
    get_art_fbc_catsrc_image,
    is_acm_mce_art_fbc_flow,
)

log = logging.getLogger(__name__)


class MultiClusterUpgradeParametrize(object):
    """
    This base class abstracts upgrade parametrization for multicluster scenarios: MDR, RDR and Managed service

    """

    MULTICLUSTER_UPGRADE_MARKERS = [
        "pre_upgrade",
        "pre_ocp_upgrade",
        "ocp_upgrade",
        "post_ocp_upgrade",
        "mco_upgrade",
        "mce_upgrade",
        "kubevirt_cluster_upgrade",
        "dr_hub_upgrade",
        "dr_cluster_operator_upgrade",
        "acm_upgrade",
        "pre_ocs_upgrade",
        "ocs_upgrade",
        "post_ocs_upgrade",
        "post_upgrade",
    ]

    def __init__(self):
        self.roles = []
        # List of zones which are participating in this multicluster setup
        self.zones = self.get_zone_info()
        self.zones.sort()
        self.zone_base_rank = 100
        # Each zone will be assigned with a rank
        # This rank comes handy when we have to order the tests
        self.roles_to_param_tuples = dict()
        self.roles_to_config_index_map = dict()
        self.zone_role_map = dict()
        self.zone_ranks = {}

    def generate_zone_ranks(self):
        """
        For each zone we would be generating the ranks, we will add the zone's respective indexes
        to the base rank values which keeps the zone ranks apart and create spaces (for ranks)
        in between to accomodate other tests

        """
        for i in range(len(self.zones)):
            self.zone_ranks[f"{self.zones[i]}"] = (
                self.zone_base_rank + i * self.zone_base_rank
            )
        log.info(f"zone ranks = {self.zone_ranks}")

    def generate_config_index_map(self):
        """
        Generate config indexes for all the MDRs/RDR cluster roles
        ex: {"ActiveACM": 0, "PassiveACM": 2, "PrimaryODF": 1, "SecondaryODF": 3}

        """
        active_acm_index = get_active_acm_index()
        primary_index = get_primary_cluster_index()

        for cluster in ocsci_config.clusters:
            cluster_index = cluster.MULTICLUSTER["multicluster_index"]
            if cluster_index == active_acm_index:
                self.roles_to_config_index_map["ActiveACM"] = cluster_index
            elif cluster_index == primary_index:
                self.roles_to_config_index_map["PrimaryODF"] = cluster_index
            elif cluster_index == get_passive_acm_index():
                # We would have already ruled out the ActiveACM in the first 'if'
                self.roles_to_config_index_map["PassiveACM"] = cluster_index
            else:
                # Only option left is secondary odf
                self.roles_to_config_index_map["SecondaryODF"] = cluster_index

    def generate_role_ranks(self):
        """
        Based on current roles for MDR/RDR : ActiveACM:1, PassiveACM:1, PrimaryODF:2, SecondaryODF: 2
        In case of RDR few runs might consider only one ACM where as in MDR we might have 2 ACMs.
        We will be adjusting the roles for RDR dynamically in the child class based on what type of run (
        1 ACM OR 2 ACMs)the user triggers

        """
        # For now we will stick to this convention
        self.role_ranks = {
            "ActiveACM": ACM_RANK,
            "PassiveACM": ACM_RANK,
            "PrimaryODF": MANAGED_CLUSTER_RANK,
            "SecondaryODF": MANAGED_CLUSTER_RANK,
        }

    def get_zone_info(self):
        """
        Get the list of participating zones

        """
        zones = set()
        for c in ocsci_config.clusters:
            zones.add(c.ENV_DATA["zone"])
        return list(zones)

    def config_init(self):
        self.generate_zone_ranks()
        self.generate_role_ranks()
        self.generate_config_index_map()
        # Reverse mapping of cluster's index to its role
        self.index_to_role = {
            index: role for role, index in self.roles_to_config_index_map.items()
        }
        self.generate_zone_role_map()
        self.generate_role_to_param_tuple_map()

    def generate_zone_role_map(self):
        """
        Generate a map of Cluster's role vs zone in which clusters are located
        ex: {"ActiveACM": 'a', "PassiveACM": 'b', "PrimaryODF": 'a'}
        """
        for crole, cindex in self.roles_to_config_index_map.items():
            czone = ocsci_config.clusters[cindex].ENV_DATA.get("zone")
            if czone:
                self.zone_role_map[crole] = czone

    def generate_role_to_param_tuple_map(self):
        """
        For each of the MDRs applicable roles store a tuple (zone_rank, role_rank, config_index)
        ex: {"ActiveACM": (1, 1, 0), "PassiveACM": (2, 1, 2), "PrimaryODF": (1, 2, 1), "SecondarODF": (2, 2, 3)}

        """
        for role in self.all_roles:
            self.roles_to_param_tuples[role] = (
                self.zone_ranks[self.zone_role_map[role]],
                self.role_ranks[role],
                self.roles_to_config_index_map[role],
            )

    def get_pytest_params_tuple(self, role):
        """
        Get a tuple of parameters applicable to the given role
        For ex: if role is 'ActiveACM', then get a tuple which is applicable to
        that role. If the role is 'all' then we will get tuples of parameter
        for all the roles applicable
        Parmeter tuples looks like (zone_rank, role_rank, config_index) for a given role

        """
        param_list = None
        if role.startswith(f"{self.dr_type}-all"):
            param_list = self.get_dr_all_param_tuples(role)
        else:
            param_list = [self.roles_to_param_tuples[role]]
        return param_list

    def get_dr_all_param_tuples(self, role):
        if f"{self.dr_type}-all-ocp" in role:
            return self.get_all_roles_to_param_tuples()
        elif f"{self.dr_type}-all-odf" in role:
            return self.get_all_odf_roles_to_param_tuple()
        elif f"{self.dr_type}-all-acm" in role:
            return self.get_all_acm_roles_to_param_tuple()

    def get_all_acm_roles_to_param_tuple(self):
        params_list = list()
        for i in get_all_acm_indexes():
            params_list.append(self.roles_to_param_tuples[self.index_to_role[i]])
        return params_list

    def get_all_odf_roles_to_param_tuple(self):
        params_list = list()
        for i in get_non_acm_cluster_indexes():
            params_list.append(self.roles_to_param_tuples[self.index_to_role[i]])
        return params_list

    def get_all_roles_to_param_tuples(self):
        param_list = list()
        for t in self.roles_to_param_tuples.values():
            param_list.append(t)
        return param_list

    def get_roles(self, metafunc):
        # Return a list of roles applicable to the current test
        for marker in metafunc.definition.iter_markers():
            if marker.name == "multicluster_roles":
                return marker.args[0]

    def generate_pytest_parameters(self, metafunc, roles):
        """
        We will have to parametrize the test based on the MDR roles to which the test is applicable to,
        Parameters will be a tuple of (zone_rank, role_rank, config_index)

        """
        pytest_params = []
        for role in roles:
            # A role marker may have mdr, rdr etc markers, we need to pick
            # the role marker only if its applicable to the current DR scenario
            if role.startswith(f"{self.dr_type}"):
                pytest_params.extend(self.get_pytest_params_tuple(role))
        return pytest_params


class MDRClusterUpgradeParametrize(MultiClusterUpgradeParametrize):
    """
    This child class handles MDR upgrade scenario specific pytest parametrization

    """

    def __init__(self):
        self.dr_type = "mdr"
        super().__init__()
        self.all_roles = MDR_ROLES

    def config_init(self):
        super().config_init()


class RDRClusterUpgradeParametrize(MultiClusterUpgradeParametrize):
    """
    This child class handles RDR upgrade scenario specific pytest parametrization

    """

    # RDR upgrade specific order according to the doc
    UPGRADE_TEST_ORDER = {
        constants.ORDER_OCP_UPGRADE: 1,
        constants.ORDER_OCS_UPGRADE: 2,
        constants.ORDER_MCO_UPGRADE: 3,
        constants.ORDER_DR_HUB_UPGRADE: 4,
        constants.ORDER_ACM_UPGRADE: 5,
    }

    def __init__(self):
        self.dr_type = "rdr"
        super().__init__()
        self.all_roles = RDR_ROLES
        # If the current run includes PassiveACM then we need to add
        # it to the list as by default RDR Roles list will not have PassiveACM
        if get_passive_acm_index():
            self.all_roles.append("PassiveACM")

    def config_init(self):
        super().config_init()

    def reeval_upgrade_order(self, phase_order, zrank, role_rank):
        """
        Args:
            phase_order: The component order which is under upgrade for ex: ORDER_OCP_UPGRADE etc
            zrank: zone in which the cluster is present
            role_rank: Rank of the cluster based on role

        Returns:
            neworder (int): New value with which the test need to be order marked so that RDR specific
                upgrade test order is preserved

        """
        # We will take a simple approach of scaling the order number for the test
        # based on its ranking from UPGRADE_TEST_ORDER, higher the scale value
        # later the test gets scheduled
        # For example: consider the following tests with zonerank+role_rank+phase_order values
        # 1.[ACM ocp upgrade test] test_ocp_upgrade(100,1,30),
        # 2.[Primary managed cluster OCP upgrade] test_ocp_upgrade(200,2,30)
        # 3.[Secondary managed cluster OCP upgrade] test_ocp_upgrade(300,2,30)
        # 4.[primary mc ODF upgrade ] test_ocs_upgrade(200,2,60)
        # 5.[secondary mc ODF upgrade] test_ocs_upgrade(300,2,60)
        # 6.[ACM cluster's MCO upgrade] test_mco_upgrade(100,1,42)
        # if we run the tests with above values where order marker gets sum of the values mentioned in the
        # tuple then we can't follow the RDR upgrade sequence hence it needs resequencing.
        # RDR Upgrade tests order:
        # 1. ACM OCP upgrade
        # 2. Primary cluster OCP upgrade
        # 3. Secondary cluster OCP upgrade
        # 4. Primary ODF upgrade
        # 5. Secondary ODF upgrade
        # 6. ACM MCO operator upgrade
        # 7. ACM DR Hub operator upgrade
        # 8. Primary/Secondary DR cluster operator upgrade (automatic once hub is upgraded)
        # 9. ACM upgrade (if test is selected)
        neworder = phase_order + zrank + role_rank
        scaling = self.UPGRADE_TEST_ORDER.get(phase_order, 10)
        neworder = neworder * (10**scaling)
        return neworder


multicluster_upgrade_parametrizer = {
    "metro-dr": MDRClusterUpgradeParametrize,
    "regional-dr": RDRClusterUpgradeParametrize,
}


def get_multicluster_upgrade_parametrizer():
    return multicluster_upgrade_parametrizer[
        ocsci_config.MULTICLUSTER["multicluster_mode"]
    ]()


def wait_for_machineconfigpools_updated(timeout=1900):
    """
    Wait until the worker and master MachineConfigPools of the current cluster have
    rolled out their latest rendered config: Updated, not Updating, not Degraded and all
    machines updated and ready. Unlike counting only the ready machines, this verifies
    that the nodes run the latest rendered config, so it is safe to use on a retry after
    an interrupted run, when the IDMS objects already exist.

    Args:
        timeout (int): Time in seconds to wait for each MachineConfigPool

    Raises:
        TimeoutExpiredError: If a MachineConfigPool is not updated in time

    """
    for role in (constants.WORKER_MACHINE, constants.MASTER_MACHINE):
        pool_obj = OCP(kind=constants.MACHINECONFIGPOOL, resource_name=role)
        for pool in TimeoutSampler(timeout=timeout, sleep=10, func=pool_obj.get):
            status = pool.get("status", {})
            conditions = {
                condition["type"]: condition["status"]
                for condition in status.get("conditions", [])
            }
            machine_count = status.get("machineCount", 0)
            if (
                conditions.get("Updated") == "True"
                and conditions.get("Updating") == "False"
                and conditions.get("Degraded") == "False"
                and status.get("updatedMachineCount", 0) == machine_count
                and status.get("readyMachineCount", 0) == machine_count
            ):
                log.info(f"MachineConfigPool {role} is updated")
                break


def get_brew_catalog_consumers():
    """
    Get the CatalogSources of the current cluster that still use the Brew routing
    (acm-idms), i.e. catalogs with the quay.io:443/acm-d ACM/MCE dev catalog images
    or the Brew IIB images (for example the OADP catalog).

    Returns:
        list: names of the CatalogSources that still use the Brew images

    """
    brew_images = (
        constants.ACM_CATSRC_IMAGE,
        constants.MCE_CATSRC_IMAGE,
        constants.BREW_REPO,
    )
    catsrc_items = (
        OCP(kind=constants.CATSRC, namespace=constants.MARKETPLACE_NAMESPACE)
        .get()
        .get("items", [])
    )
    return [
        item["metadata"]["name"]
        for item in catsrc_items
        if any(image in item.get("spec", {}).get("image", "") for image in brew_images)
    ]


def apply_acm_art_fbc_idms():
    """
    Apply ART FBC ImageDigestMirrorSet (acm-art-mirror) on the current cluster
    and delete the ACM brew IDMS (acm-idms) if nothing on the cluster uses it anymore.

    The ART IDMS is applied first and the failure to apply it is not ignored,
    so the existing ACM brew IDMS is kept if the ART IDMS can not be applied.
    Creating or deleting an IDMS is skipped if it is already done, but the
    MachineConfigPools are always verified to be updated (also on a retry of an
    interrupted run) before the ACM brew IDMS is deleted and before returning.
    The ACM brew IDMS is kept if a CatalogSource on the cluster still uses the Brew
    images, since the ART IDMS does not contain all the Brew routes (for example OADP).

    """
    if OCP(
        kind=constants.IMAGEDIGESTMIRRORSET,
        resource_name=constants.ACM_ART_FBC_IDMS_NAME,
    ).is_exist():
        log.info(
            f"ImageDigestMirrorSet {constants.ACM_ART_FBC_IDMS_NAME} already exists"
        )
    else:
        exec_cmd(f"oc apply -f {constants.ACM_ART_FBC_IDMS_YAML}")
        wait_for_machineconfigpool_status(node_type="all")
        log.info(f"ImageDigestMirrorSet {constants.ACM_ART_FBC_IDMS_NAME} applied")
    # the nodes must run the ART mirror before the Brew one is retired
    wait_for_machineconfigpools_updated()
    if OCP(
        kind=constants.IMAGEDIGESTMIRRORSET,
        resource_name=constants.ACM_BREW_IDMS_NAME,
    ).is_exist():
        brew_consumers = get_brew_catalog_consumers()
        if brew_consumers:
            log.warning(
                f"Keeping ImageDigestMirrorSet {constants.ACM_BREW_IDMS_NAME}, "
                f"CatalogSources {brew_consumers} still use the Brew images"
            )
            return
        exec_cmd(
            f"oc delete {constants.IMAGEDIGESTMIRRORSET} {constants.ACM_BREW_IDMS_NAME}"
        )
        wait_for_machineconfigpool_status(node_type="all")
        log.info(f"ImageDigestMirrorSet {constants.ACM_BREW_IDMS_NAME} deleted")
    wait_for_machineconfigpools_updated()


def apply_acm_art_fbc_idms_to_acm_and_imported_clusters(
    cluster_names, include_acm_hubs=True
):
    """
    Apply ART FBC ImageDigestMirrorSet (acm-art-mirror) on all ACM clusters (active
    and passive) and on the clusters imported to ACM, if the active ACM hub is
    unreleased and ART FBC flow is used (OCP 5.1 and higher).

    Args:
        cluster_names (list): names of the clusters imported to ACM
        include_acm_hubs (bool): If True, apply also on all ACM clusters (active and
            passive). Use False when only the given clusters are needed, so a failure
            on another ACM hub does not block the caller (for example the import of
            the recovery cluster, which is done after the old primary is detached).

    """
    active_acm_index = config.get_active_acm_index()
    if active_acm_index is None:
        return
    with config.RunWithConfigContext(active_acm_index):
        if not (
            config.ENV_DATA.get("acm_hub_unreleased") and is_acm_mce_art_fbc_flow()
        ):
            return
    acm_indexes = get_all_acm_indexes()
    cluster_indexes = list(acm_indexes) if include_acm_hubs else []
    for cluster_name in cluster_names:
        cluster_index = config.get_cluster_index_by_name(cluster_name)
        if cluster_index not in cluster_indexes:
            cluster_indexes.append(cluster_index)
    for cluster_index in cluster_indexes:
        if config.clusters[cluster_index].DEPLOYMENT.get("disconnected", False):
            log.info(
                f"Skipping ART FBC ImageDigestMirrorSet on disconnected cluster "
                f"{config.get_cluster_name_by_index(cluster_index)}"
            )
            continue
        log.info(
            "Applying ART FBC ImageDigestMirrorSet on cluster "
            f"{config.get_cluster_name_by_index(cluster_index)}"
        )
        with config.RunWithConfigContext(cluster_index):
            apply_acm_art_fbc_idms()


def create_mce_catsrc():
    """
    Create MCE CatalogSource in the marketplace namespace
    1. Create ImageDigestMirrorSet for ACM Deployment if not present
    2. Create Konflux Catalogsource for MCE
    3. Wait for Catalogsource to be in READY state

    """
    art_fbc_flow = is_acm_mce_art_fbc_flow()
    if art_fbc_flow:
        log.info("Creating ART FBC ImageDigestMirrorSet for ACM/MCE Deployment")
        # Failure to apply the ART IDMS is not ignored, the catalogsource is not created
        apply_acm_art_fbc_idms()
    else:
        # if idms were not created during acm deployment, create it now
        log.info("Creating ImageDigestMirrorSet for ACM Deployment if not present")
        try:
            # attempt to apply the IDMS from the template. `oc apply` is idempotent so
            # if the resource already exists it will be updated/unchanged instead of erroring.
            exec_cmd(f"oc apply -f {constants.ACM_BREW_IDMS_YAML}")
            wait_for_machineconfigpool_status(node_type="all")
            log.info("ACM Brew ImageDigestMirrorSet applied (or already present)")
        except Exception as ex:
            # If application failed for any reason, log and continue to create catalogsource
            log.warning(f"Failed to apply ACM Brew ImageDigestMirrorSet: {ex}")

    log.info("Creating Konflux Catalogsource for MCE ")
    mce_konflux_catsrc_yaml_data = templating.load_yaml(
        constants.MCE_CATALOGSOURCE_YAML
    )
    if art_fbc_flow:
        mce_konflux_catsrc_yaml_data["spec"]["image"] = get_art_fbc_catsrc_image("mce")
    else:
        if not config.ENV_DATA.get("mce_unreleased_image"):
            mce_image_tag = get_acm_mce_build_tag(
                constants.MCE_CATSRC_IMAGE, config.ENV_DATA.get("mce_version")
            )
        else:
            mce_image_tag = config.ENV_DATA.get("mce_unreleased_image")

        mce_konflux_catsrc_yaml_data["spec"][
            "image"
        ] = f"{constants.MCE_CATSRC_IMAGE}:{mce_image_tag}"

    mce_konflux_catsrc_yaml_data_manifest = tempfile.NamedTemporaryFile(
        mode="w+", prefix="mce_konflux_catsrc_yaml_data_manifest", delete=False
    )
    templating.dump_data_to_temp_yaml(
        mce_konflux_catsrc_yaml_data, mce_konflux_catsrc_yaml_data_manifest.name
    )
    run_cmd(f"oc create -f {mce_konflux_catsrc_yaml_data_manifest.name}")
    mce_operator_catsrc = CatalogSource(
        resource_name=constants.MCE_DEV_CATALOG_SOURCE_NAME,
        namespace=constants.MARKETPLACE_NAMESPACE,
    )
    mce_operator_catsrc.wait_for_state("READY")
