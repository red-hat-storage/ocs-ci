"""
This module contains functions needed to install IBM Fusion Data Foundation.
"""

import json
import logging
import os
import re
import tempfile

import yaml

from ocs_ci.deployment.disconnected import (
    mirror_fdf_catalog_via_oc_mirror,
    tag_fdf_catalog_adjacent_versions,
)
from ocs_ci.deployment.helpers import storage_class
from ocs_ci.deployment.helpers.lso_helpers import (
    add_disks_lso,
    cleanup_nodes_for_lso_install,
)
from ocs_ci.framework import config

from ocs_ci.helpers.helpers import create_lvs_resource
from ocs_ci.ocs import constants, defaults, node
from ocs_ci.ocs.exceptions import (
    CephHealthException,
    CommandFailed,
    TimeoutExpiredError,
    UnexpectedDeploymentConfiguration,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility import templating, version
from ocs_ci.utility.retry import retry
from ocs_ci.utility.resource_debug import describe_on_failure
from ocs_ci.utility.status_logger import log_status_change
from ocs_ci.utility.utils import ceph_health_check, run_cmd

from ocs_ci.ocs.resources.storage_cluster import StorageCluster
from ocs_ci.utility.storage_cluster_setup import StorageClusterSetup
from ocs_ci.utility.operators import LocalStorageOperator
from ocs_ci.ocs.resources.install_plan import wait_for_install_plan_and_approve

import time
from ocs_ci.utility.utils import (
    wait_for_machineconfigpool_status,
    get_running_ocp_version,
    mute_mon_netsplit,
)
from ocs_ci.utility.vsphere_nodes import update_ntp_compute_nodes

logger = logging.getLogger(__name__)


class FusionDataFoundationDeployment:
    def __init__(self):
        self.pre_release = config.DEPLOYMENT.get("fdf_pre_release", False)
        self.live_deployment = config.DEPLOYMENT.get("live_deployment", False)
        self.kubeconfig = config.RUN["kubeconfig"]
        self.lso_enabled = config.DEPLOYMENT.get("local_storage", False)
        self.disconnected = config.DEPLOYMENT.get("disconnected", False)
        self.fdf_skip_storage_setup = config.DEPLOYMENT.get(
            "fdf_skip_storage_setup", False
        )
        storage_class.set_custom_storage_class_path()

    @property
    def storage_class(self):
        if not config.ENV_DATA.get("storage_class"):
            sc = storage_class.get_storageclass() or constants.DEFAULT_STORAGECLASS_LSO
            self.storage_class = sc
            return sc
        return config.ENV_DATA["storage_class"]

    @storage_class.setter
    def storage_class(self, value):
        config.ENV_DATA["storage_class"] = value

    @property
    def custom_storage_class_path(self):
        return config.ENV_DATA["custom_storage_class_path"]

    def deploy(self):
        """
        Installs IBM Fusion Data Foundation.
        """

        logger.info("Installing IBM Fusion Data Foundation")
        self.ensure_disconnected_mirroring()
        if config.ENV_DATA.get("odf_provider_mode_deployment", False):
            from ocs_ci.deployment.deployment import enable_wildcard_routes

            enable_wildcard_routes()

        if self.pre_release and not self.live_deployment:
            self.create_image_tag_mirror_set()
            self.create_image_digest_mirror_set()
            self.setup_fdf_pre_release_deployment()

        if self.live_deployment:
            self.align_fsd_image_tag_with_fdf_version()

        self.create_fdf_service_cr()
        self.verify_fdf_installation()
        self.ensure_install_plan_approval()
        if not self.fdf_skip_storage_setup:
            wait_for_storageclusters_crd()
            self.setup_storage()

    def ensure_lso_installed(self):
        """
        In the case of LSO is not available - bring catalog for unreleased version and install it
        """

        logger.info("Ensuring Local Storage Operator (LSO) is installed")
        lso_operator = LocalStorageOperator(create_catalog=True)
        lso_operator.deploy()

    def _is_mirror_already_configured(self):
        """
        Check whether mirroring has already been completed externally.

        Returns True when both ``DEPLOYMENT.disconnected`` and
        ``DEPLOYMENT.disconnected_mirror_completed`` are set to True, meaning
        the mirror registry is already configured and IDMS/ITMS resources must
        not be re-created.

        Returns:
            bool: True if mirroring is already done and should be skipped.

        """
        return config.DEPLOYMENT.get("disconnected") and config.DEPLOYMENT.get(
            "disconnected_mirror_completed"
        )

    @staticmethod
    def released_catalog_tag(version):
        """
        Normalise a configured version or image tag to the released (GA) FDF
        catalog tag.

        Released catalogs are published as ``vX.Y``, so any channel suffix and
        any z-stream / build part are dropped and the ``v`` prefix is enforced:

        * ``4.18``       -> ``v4.18``
        * ``4.18-ga``    -> ``v4.18``
        * ``v4.18``      -> ``v4.18``
        * ``4.18.31-1``  -> ``v4.18``

        Args:
            version (str): Configured version or image tag.

        Returns:
            str: Released catalog tag, or None when the value can't be parsed
                into a major.minor version.

        """
        if not version:
            return None
        value = re.sub(r"-(ga|GA)$", "", str(version).strip()).lstrip("vV")
        parts = value.split(".")
        if len(parts) < 2 or not (parts[0].isdigit() and parts[1].isdigit()):
            logger.warning(
                "Could not derive a released FDF catalog tag from version %s",
                version,
            )
            return None
        return f"v{parts[0]}.{parts[1]}"

    def get_catalog_image(self, upgrade=False):
        """
        Resolve the FDF catalog image to mirror.

        Uses ``DEPLOYMENT.fdf_catalog_image`` when set (equivalent of the
        ``--catalog-image`` argument of the ``fdf-mirror`` entrypoint),
        otherwise builds the reference from ``DEPLOYMENT.fdf_pre_release_registry``
        and ``DEPLOYMENT.fdf_image_tag``.

        Args:
            upgrade (bool): If True, resolve the catalog image of the version
                to upgrade to, using the upgrade specific config values
                (fdf_upgrade_catalog_image, fdf_upgrade_registry and
                fdf_upgrade_image_tag). Default is False.

        Returns:
            str: Full FDF catalog image reference.

        Raises:
            UnexpectedDeploymentConfiguration: If the catalog image can't be resolved.

        """
        if upgrade:
            catalog_image = config.DEPLOYMENT.get("fdf_upgrade_catalog_image")
            registry = config.DEPLOYMENT.get(
                "fdf_upgrade_registry"
            ) or config.DEPLOYMENT.get("fdf_pre_release_registry")
            tag = config.DEPLOYMENT.get(
                "fdf_upgrade_image_tag"
            ) or config.DEPLOYMENT.get("fdf_image_tag")
            config_keys = (
                "DEPLOYMENT.fdf_upgrade_catalog_image, or both "
                "DEPLOYMENT.fdf_upgrade_registry and DEPLOYMENT.fdf_upgrade_image_tag"
            )
        elif config.DEPLOYMENT.get("live_deployment"):
            # Released build: the catalog is always the released one, pulled
            # from the GA registry (DEPLOYMENT.fdf_upgrade_registry). Neither a
            # pre-release catalog image nor a pre-release image tag configured
            # for the pipeline is what we want to mirror here, so both are
            # ignored and the tag is normalised to the released 'vX.Y' form:
            # '4.18-ga', '4.18.31-1' and 'v4.18' all resolve to 'v4.18'.
            configured_image = config.DEPLOYMENT.get("fdf_catalog_image")
            if configured_image:
                logger.info(
                    "Live deployment, ignoring the configured catalog image %s "
                    "and using the released one",
                    configured_image,
                )
            catalog_image = None
            # No fallback to fdf_pre_release_registry: a live deployment must
            # never mirror from the pre-release registry.
            registry = config.DEPLOYMENT.get("fdf_upgrade_registry")
            configured_tag = config.DEPLOYMENT.get(
                "fdf_image_tag"
            ) or config.ENV_DATA.get("fdf_version")
            tag = self.released_catalog_tag(configured_tag)
            if configured_tag and tag != configured_tag:
                logger.info(
                    "Live deployment, using released catalog tag %s "
                    "(derived from the configured version %s)",
                    tag,
                    configured_tag,
                )
            config_keys = "DEPLOYMENT.fdf_upgrade_registry and DEPLOYMENT.fdf_image_tag"
        else:
            # fdf_pre_release_registry is only populated by conf/fdf_version/
            # fdf-X.Y.yaml (loaded when --fdf-version is passed). When it isn't
            # set, fall back to the released FDF registry (fdf_upgrade_registry,
            # defaulting to icr.io/cpopen) so a plain deployment with just a
            # catalog tag configured doesn't require --live-deploy/--fdf-version.
            catalog_image = config.DEPLOYMENT.get("fdf_catalog_image")
            registry = config.DEPLOYMENT.get(
                "fdf_pre_release_registry"
            ) or config.DEPLOYMENT.get("fdf_upgrade_registry")
            tag = config.DEPLOYMENT.get("fdf_image_tag") or config.ENV_DATA.get(
                "fdf_version"
            )
            config_keys = (
                "DEPLOYMENT.fdf_catalog_image, or both "
                "DEPLOYMENT.fdf_pre_release_registry (or fdf_upgrade_registry) "
                "and DEPLOYMENT.fdf_image_tag"
            )

        if catalog_image:
            return catalog_image
        if not registry or not tag:
            if upgrade:
                mode = "upgrade"
            elif config.DEPLOYMENT.get("live_deployment"):
                mode = "live"
            else:
                mode = "pre-release"
            raise UnexpectedDeploymentConfiguration(
                f"Unable to resolve the FDF catalog image for mirroring in {mode} "
                f"mode (resolved registry={registry!r}, tag={tag!r}). Set {config_keys}. "
                "Note that fdf_pre_release_registry is only set by "
                "conf/fdf_version/fdf-X.Y.yaml, which is loaded solely when "
                "--fdf-version is passed to the deploy-fdf entrypoint; a live "
                "deployment additionally requires --live-deploy."
            )
        return f"{registry}/{defaults.FUSION_CATALOG_NAME}:{tag}"

    def get_mirror_registry(self):
        """
        Resolve the target mirror registry, including the registry path when
        it is configured separately.

        The ``fdf-mirror`` entrypoint receives the already joined
        ``<mirror_registry>/<mirror_registry_path>`` value via
        ``--mirror-registry``.  When the registry and the path come from the
        mirror registry credentials file (``DEPLOYMENT.mirror_registry`` and
        ``DEPLOYMENT.mirror_registry_path``) they are joined here instead.

        Returns:
            str: Mirror registry to mirror the FDF catalog to.

        Raises:
            UnexpectedDeploymentConfiguration: If the mirror registry is not configured.

        """
        mirror_registry = config.DEPLOYMENT.get("mirror_registry")
        if not mirror_registry:
            raise UnexpectedDeploymentConfiguration(
                "Disconnected FDF deployment requires a mirror registry. Please "
                "provide --mirror-registry or configure it in your config file "
                "under DEPLOYMENT.mirror_registry."
            )
        mirror_registry = mirror_registry.rstrip("/")

        mirror_registry_path = config.DEPLOYMENT.get("mirror_registry_path", "")
        mirror_registry_path = mirror_registry_path.strip("/")
        if mirror_registry_path and not mirror_registry.endswith(mirror_registry_path):
            mirror_registry = f"{mirror_registry}/{mirror_registry_path}"

        return mirror_registry

    def ensure_disconnected_mirroring(self, upgrade=False):
        """
        Mirror the FDF catalog to the mirror registry when running disconnected
        and the mirroring wasn't done beforehand.

        Performs the same steps as the ``fdf-mirror`` entrypoint
        (:mod:`ocs_ci.framework.fdf_mirror.main`): mirror the catalog via
        ``oc-mirror`` and create the adjacent (N-1, N, N+1) version tag aliases
        on the mirror registry.  Once finished,
        ``DEPLOYMENT.disconnected_mirror_completed`` is set to True so the
        ITMS/IDMS resources created by ``oc-mirror`` are not overwritten later
        in the deployment.

        Mirroring of the deployed version and of the version to upgrade to are
        tracked separately, so that an upgrade on an already mirrored cluster
        still mirrors the catalog of the new version:

        * deployment: ``DEPLOYMENT.disconnected_mirror_completed``
        * upgrade: ``DEPLOYMENT.disconnected_upgrade_mirror_completed``

        No-op when the cluster is not disconnected or when the mirroring of the
        relevant version was already completed externally.

        Args:
            upgrade (bool): If True, mirror the catalog of the version to
                upgrade to instead of the deployed one. Default is False.

        Raises:
            UnexpectedDeploymentConfiguration: If the mirror registry or the
                catalog image is not configured, or if mirroring failed.

        """
        if not self.disconnected:
            return

        mirror_completed_key = (
            "disconnected_upgrade_mirror_completed"
            if upgrade
            else "disconnected_mirror_completed"
        )
        if config.DEPLOYMENT.get(mirror_completed_key):
            logger.info(
                "Skipping FDF catalog mirroring: %s is already set",
                mirror_completed_key,
            )
            return

        catalog_image = self.get_catalog_image(upgrade=upgrade)
        mirror_registry = self.get_mirror_registry()
        configure_registries = config.DEPLOYMENT.get("fdf_configure_registries", False)

        logger.info(f"Starting FDF catalog mirroring for: {catalog_image}")
        logger.info(f"Target mirror registry: {mirror_registry}")
        mirrored_image = mirror_fdf_catalog_via_oc_mirror(
            catalog_image=catalog_image,
            mirror_registry=mirror_registry,
            configure_registries=configure_registries,
        )
        if not mirrored_image:
            raise UnexpectedDeploymentConfiguration(
                f"Mirroring of the FDF catalog {catalog_image} failed"
            )

        # Create adjacent version tags on mirror registry (N-1, N, N+1)
        tag_fdf_catalog_adjacent_versions(
            catalog_image=catalog_image,
            mirror_registry=mirror_registry,
        )

        config.DEPLOYMENT[mirror_completed_key] = True
        # The IDMS created by oc-mirror is the authoritative one from now on,
        # the static ITMS/IDMS shipped with ocs-ci must not overwrite it
        config.DEPLOYMENT["disconnected_mirror_completed"] = True
        logger.info(f"FDF catalog successfully mirrored to: {mirrored_image}")

    def create_image_tag_mirror_set(self):
        """
        Create or update ImageTagMirrorSet.

        Skipped when ``DEPLOYMENT.disconnected`` and
        ``DEPLOYMENT.disconnected_mirror_completed`` are both True (mirroring
        was completed externally, e.g. via fdf-mirror entrypoint).
        """
        if self._is_mirror_already_configured():
            logger.info(
                "Skipping ImageTagMirrorSet creation: disconnected mirror already configured"
            )
            return

        logger.info("Creating or Updating FDF ImageTagMirrorSet")

        imagetag_file = constants.FDF_IMAGE_TAG_MIRROR_SET

        run_cmd(
            f"oc --kubeconfig {self.kubeconfig} apply -f {imagetag_file}", silent=True
        )

    def create_image_digest_mirror_set(self, upgrade=False):
        """
        Create or update ImageDigestMirrorSet.

        Skipped when ``DEPLOYMENT.disconnected`` and
        ``DEPLOYMENT.disconnected_mirror_completed`` are both True (mirroring
        was completed externally, e.g. via fdf-mirror entrypoint).

        Args:
            upgrade (bool): If True, use upgrade-specific config values for
                registry and image tag. Default is False.

        """
        if self._is_mirror_already_configured():
            logger.info(
                "Skipping ImageDigestMirrorSet creation: disconnected mirror already configured"
            )
            return

        logger.info("Creating FDF ImageDigestMirrorSet")
        image_digest_mirror_set = extract_image_digest_mirror_set(upgrade=upgrade)

        run_cmd(
            f"oc --kubeconfig {self.kubeconfig} apply -f {image_digest_mirror_set}",
            silent=True,
        )
        os.remove(image_digest_mirror_set)

    def create_fdf_service_cr(self):
        """
        Create Fusion Data Foundation Service CR.
        """
        logger.info("Creating FDF service CR")

        with open(constants.FDF_SERVICE_CR, "r") as f:
            fdf_service_data = yaml.safe_load(f.read())

        backing_storage_type = config.DEPLOYMENT.get("backing_storage_type")
        platform = config.ENV_DATA.get("platform", "").lower()

        if not backing_storage_type:
            local_platforms = [
                constants.VSPHERE_PLATFORM,
                constants.BAREMETAL_PLATFORM,
                constants.HCI_BAREMETAL,
                constants.IBM_HCI_PLATFORM,
            ]
            if platform in local_platforms:
                backing_storage_type = "Local"

        if backing_storage_type:
            logger.info(f"Setting backingStorageType to: {backing_storage_type}")
            for param in fdf_service_data["spec"]["parameters"]:
                if param["name"] == "backingStorageType":
                    param["value"] = backing_storage_type
                    break

        if platform == constants.IBM_HCI_PLATFORM:
            logger.info("IBM HCI platform detected: adding enableLVMStorage parameter")
            for param in fdf_service_data["spec"]["parameters"]:
                if param["name"] == "backingStorageType":
                    param["provided"] = False
                    break
            fdf_service_data["spec"]["parameters"].append(
                {"name": "enableLVMStorage", "provided": False, "value": "false"}
            )

        fdf_service_cr_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="fdf_service_cr", delete=False
        )
        templating.dump_data_to_temp_yaml(fdf_service_data, fdf_service_cr_yaml.name)

        run_cmd(
            f"oc --kubeconfig {self.kubeconfig} apply -f {fdf_service_cr_yaml.name}",
            silent=True,
        )

    def align_fsd_image_tag_with_fdf_version(self):
        """
        Align the FusionServiceDefinition image tag with the FDF version for
        live (GA) deployments.

        By default the FusionServiceDefinition ``data-foundation-service`` points
        at an image tag matching the running OCP version. When a lower FDF version
        is being installed on a higher OCP version (e.g. FDF 4.20 on OCP 4.21),
        the ``imageTag`` under the running OCP version key in
        ``multiVersionCatSrcDetails`` is patched to the FDF version tag
        (e.g. ``v4.20``). If the FDF version is not lower than the OCP version, no
        change is made.
        """
        fdf_image_tag = config.DEPLOYMENT.get("fdf_image_tag")
        if not fdf_image_tag:
            logger.warning(
                "fdf_image_tag is not set, skipping FusionServiceDefinition "
                "image tag alignment"
            )
            return

        fdf_version_str = fdf_image_tag.lstrip("v")
        ocp_version_str = get_running_ocp_version()
        fdf_version = version.get_semantic_version(
            fdf_version_str, only_major_minor=True
        )
        ocp_version = version.get_semantic_version(
            ocp_version_str, only_major_minor=True
        )
        logger.info(f"FDF version: {fdf_version}, OCP version: {ocp_version}")

        if fdf_version >= ocp_version:
            logger.info(
                "FDF version is not lower than OCP version, no "
                "FusionServiceDefinition image tag change needed"
            )
            return

        ocp_version_key = f"ocp{ocp_version_str.replace('.', '')}-t"
        new_image_tag = f"v{fdf_version_str}"
        logger.info(
            f"FDF version {fdf_version} is lower than OCP version {ocp_version}. "
            f"Patching FusionServiceDefinition data-foundation-service imageTag to "
            f"{new_image_tag} for key {ocp_version_key}"
        )
        params_dict = {
            "spec": {
                "onboarding": {
                    "serviceOperatorSubscription": {
                        "multiVersionCatSrcDetails": {
                            ocp_version_key: {
                                "imageTag": new_image_tag,
                            }
                        }
                    }
                }
            }
        }
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.FDF_NAMESPACE} patch "
            f"FusionServiceDefinition data-foundation-service -p '{params}' "
            f"--type merge"
        )
        run_patch_cmd(cmd)

    def setup_fdf_pre_release_deployment(self):
        """
        Perform steps to prepare for a Pre-release deployment of FDF.
        """
        time.sleep(60)
        wait_for_machineconfigpool_status(node_type="all")
        self.patch_fusion_service_definition()

    def patch_fusion_service_definition(self, upgrade=False):
        """
        Patch the FusionServiceDefinition with the imageDigest and registryPath of the build.

        Args:
            upgrade (bool): If True, use upgrade-specific config values
                (fdf_upgrade_registry and fdf_upgrade_image_tag). Default is False.

        """
        if config.ENV_DATA.get("platform").lower() == constants.IBM_HCI_PLATFORM:
            logger.info(
                "Skipping patching fusion service definition, no need as we'r already using ITMS and IDMS"
            )
            return
        if upgrade:
            fdf_registry = config.DEPLOYMENT.get(
                "fdf_upgrade_registry"
            ) or config.DEPLOYMENT.get("fdf_pre_release_registry")
            fdf_image_tag = config.DEPLOYMENT.get(
                "fdf_upgrade_image_tag"
            ) or config.DEPLOYMENT.get("fdf_image_tag")
            fdf_image_digest = config.DEPLOYMENT.get("fdf_upgrade_image_digest")
        else:
            fdf_registry = config.DEPLOYMENT.get("fdf_pre_release_registry")
            fdf_image_tag = config.DEPLOYMENT.get("fdf_image_tag")
            fdf_image_digest = config.DEPLOYMENT.get("fdf_pre_release_image_digest")

        fdf_catalog_name = defaults.FUSION_CATALOG_NAME
        pull_secret = os.path.join(constants.DATA_DIR, "pull-secret")

        if not fdf_image_digest:
            logger.info("Retrieving imageDigest")
            cmd = f"skopeo inspect docker://{fdf_registry}/{fdf_catalog_name}:{fdf_image_tag} --authfile {pull_secret}"
            catalog_data = run_cmd(cmd)
            fdf_image_digest = json.loads(catalog_data).get("Digest")
            logger.info(f"Retrieved image digest: {fdf_image_digest}")
            if upgrade:
                config.DEPLOYMENT["fdf_upgrade_image_digest"] = fdf_image_digest
            else:
                config.DEPLOYMENT["fdf_pre_release_image_digest"] = fdf_image_digest

        ocp_version = f"ocp{get_running_ocp_version().replace('.', '')}-t"
        logger.info(f"OCP version: {ocp_version}")
        logger.info("Updating FusionServiceDefinition")
        params_dict = {
            "spec": {
                "onboarding": {
                    "serviceOperatorSubscription": {
                        "multiVersionCatSrcDetails": {
                            ocp_version: {
                                "imageDigest": fdf_image_digest,
                                "registryPath": fdf_registry,
                            }
                        }
                    }
                }
            }
        }
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.FDF_NAMESPACE} patch FusionServiceDefinition "
            f"data-foundation-service -p '{params}' --type merge"
        )
        run_patch_cmd(cmd)

    def verify_fdf_installation(self):
        """
        Verify the FDF installation was successful.
        """
        logger.info("Verifying FDF installation")
        fusion_service_instance_health_check()
        self.get_installed_version()
        logger.info("FDF successfully installed")

    def ensure_install_plan_approval(self, timeout=300):
        """
        Wait for install plan and approve once available.

        Args:
            timeout (int): Timeout in seconds to wait for the install plan.

        """
        try:
            wait_for_install_plan_and_approve(
                constants.OPENSHIFT_STORAGE_NAMESPACE, timeout
            )
        except TimeoutExpiredError:
            logger.warning(
                "Timeout waiting for install plan approval. Continuing execution..."
            )

    def get_installed_version(self):
        """
        Retrieve the installed FDF version.

        Returns:
            str: Installed FDF version.

        """
        logger.info("Retrieving installed FDF version")
        results = run_cmd(
            f"oc get FusionServiceInstance {constants.FDF_SERVICE_NAME} "
            f"-n {constants.FDF_NAMESPACE} --kubeconfig {self.kubeconfig} -o yaml"
        )
        version = yaml.safe_load(results)["status"]["currentVersion"]
        config.ENV_DATA["fdf_version"] = version
        logger.info(f"Installed FDF version: {version}")
        return version

    def setup_storage(self):
        """
        Setup storage
        """
        logger.info("Configuring storage.")
        storage_namespace = config.ENV_DATA.get(
            "cluster_namespace", constants.OPENSHIFT_STORAGE_NAMESPACE
        )
        logger.info(f"Adding cluster-monitoring label to namespace {storage_namespace}")
        OCP(kind="namespace").add_label(
            resource_name=storage_namespace,
            label="openshift.io/cluster-monitoring=true",
        )
        lso_already_deployed = self.lso_enabled and OCP(
            kind=constants.STORAGECLASS
        ).is_exist(resource_name=constants.DEFAULT_STORAGECLASS_LSO)
        if self.lso_enabled and not lso_already_deployed:
            self.ensure_lso_installed()
            if config.ENV_DATA.get("skip_disks_cleanup", False):
                logger.info("Skipping disks cleanup")
            else:
                logger.info("Performing disk cleanup for LSO")
                cleanup_nodes_for_lso_install()
        elif lso_already_deployed:
            logger.info(
                "LSO already deployed (StorageClass %s exists), skipping installation",
                constants.DEFAULT_STORAGECLASS_LSO,
            )
        self.patch_catalogsource()

        fusion_version = config.ENV_DATA["fusion_version"].replace("v", "")
        fusion_version = version.get_semantic_version(fusion_version, True)

        # Storage configuration method changed in Fusion 2.11
        if (
            fusion_version < version.VERSION_2_11
            or config.ENV_DATA.get("platform").lower() == constants.IBM_HCI_PLATFORM
        ):
            self.create_odfcluster()
            # Mute MON_NETSPLIT for arbiter deployments to avoid:
            # https://issues.redhat.com/browse/DFBUGS-4521
            if config.DEPLOYMENT.get("arbiter_deployment"):
                mute_mon_netsplit(namespace="ibm-spectrum-fusion-ns")
            odfcluster_status_check()
        else:
            logger.info("Storage configuration for Fusion 2.11 or greater")
            if self.lso_enabled and not lso_already_deployed:
                add_disks_lso()
            # Ensure storage class is resolved and stored in config before
            # StorageCluster creation. The property setter populates
            # config.ENV_DATA["storage_class"] which StorageClusterSetup
            # reads to set storageClassName on the dataPVCTemplate.
            sc = self.storage_class
            logger.info(f"Resolved storage class for StorageCluster: {sc}")
            clustersetup = StorageClusterSetup()
            if self.lso_enabled and not lso_already_deployed:
                create_lvs_resource(self.storage_class, self.storage_class)
            if config.ENV_DATA.get("mark_masters_schedulable", False):
                node.mark_masters_schedulable()
            add_storage_label()
            clustersetup.setup_storage_cluster()
            # Mute MON_NETSPLIT for arbiter deployments to avoid:
            # https://issues.redhat.com/browse/DFBUGS-4521
            if config.DEPLOYMENT.get("arbiter_deployment"):
                logger.info(
                    "Arbiter deployment detected, muting MON_NETSPLIT health warning"
                )
                mute_mon_netsplit(namespace="ibm-spectrum-fusion-ns")
            self.ensure_ceph_health()
            storagecluster_health_check()

    def patch_catalogsource(self):
        """
        Patch the isf-data-foundation-catalog in order to ensure it is prioritized over redhat-operators.
        """
        logger.info(f"Patching catalogsource {defaults.FUSION_CATALOG_NAME}")
        # TODO: change label for GA versions to not cause issues with future upgrades
        params_dict = {"metadata": {"labels": {"ocs-operator-internal": "true"}}}
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.MARKETPLACE_NAMESPACE} patch CatalogSource "
            f"{defaults.FUSION_CATALOG_NAME} -p '{params}' --type merge"
        )
        run_patch_cmd(cmd)

    def ensure_ceph_health(self):
        """
        Verify the Ceph cluster is healthy, remediating clock skew if detected.

        Runs a Ceph health check and, if it fails due to a "clock skew detected"
        error, updates NTP on the cluster's compute nodes (vSphere only) and
        re-runs the health check, asserting it passes.
        """
        logger.info("Ensuring ceph health")
        try:
            namespace = constants.OPENSHIFT_STORAGE_NAMESPACE
            ceph_health_check(namespace=namespace, tries=30, delay=10)
        except CephHealthException as ex:
            err = str(ex)
            logger.warning(f"Ceph health check failed with {err}")
            if "clock skew detected" in err:
                logger.info("Changing NTP on cluster nodes")
                platform = config.ENV_DATA.get("platform", "").lower()
                if platform == constants.VSPHERE_PLATFORM:
                    update_ntp_compute_nodes()
                assert ceph_health_check(namespace=namespace, tries=60, delay=10)

    @staticmethod
    def create_odfcluster():
        """
        Create OdfCluster CR.

        The OdfCluster spec differs by platform:

        - **IBM HCI** (bare-metal): uses ``localVolumeSetSpec`` so LSO
          discovers the raw local disks already attached to each node and
          creates PVs from them.  ``deviceSets`` is removed from the spec.

        - **All other platforms** (e.g. AWS, vSphere with dynamic
          provisioning): uses ``deviceSets`` with a CSI StorageClass so OSD
          PVCs are fulfilled by the cloud/virtualised block-storage driver.
          No raw disks are required on the nodes.
        """

        logger.info("Creating OdfCluster CR")
        platform = config.ENV_DATA.get("platform", "").lower()
        worker_nodes = node.get_worker_nodes()
        with open(constants.FDF_ODFCLUSTER_CR, "r") as f:
            odfcluster_data = yaml.safe_load(f.read())

        odfcluster_data["spec"]["storageNodes"] = worker_nodes

        if platform == constants.IBM_HCI_PLATFORM:
            # IBM HCI bare-metal: replace deviceSets with localVolumeSetSpec
            # so LSO provisions PVs from the raw local disks on each node.
            logger.info(
                "IBM HCI platform: configuring OdfCluster with localVolumeSetSpec"
            )
            odfcluster_data["spec"].pop("deviceSets", None)
            odfcluster_data["spec"]["localVolumeSetSpec"] = {
                "deviceTypes": ["disk", "part"],
                "diskType": "SSD",
            }
            odfcluster_data["spec"]["autoScaleUp"] = True
            odfcluster_data["spec"]["allowRemoteStorageConsumers"] = True
            odfcluster_data["spec"]["storageClient"] = {"enable": True}
        else:
            # Dynamic-provisioning platforms (AWS, vSphere, …): keep deviceSets
            # and fill in the CSI StorageClass so OSD PVCs are provisioned from
            # cloud/virtualised block storage.  No raw disks needed on nodes.
            storageclass = storage_class.get_storageclass()
            logger.info(
                "Dynamic-provisioning platform: configuring OdfCluster "
                "deviceSets with StorageClass '%s'",
                storageclass,
            )
            odfcluster_data["spec"]["deviceSets"][0]["storageClass"] = storageclass

        if config.ENV_DATA.get("erasureCoding"):
            odfcluster_data["spec"]["erasureCoding"] = {
                "codingChunks": config.ENV_DATA.get("codingChunks", 2),
                "dataChunks": config.ENV_DATA.get("dataChunks", 4),
                "enable": True,
            }

        odfcluster_data_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="odfcluster", delete=False
        )
        templating.dump_data_to_temp_yaml(odfcluster_data, odfcluster_data_yaml.name)

        run_cmd(f"oc create -f {odfcluster_data_yaml.name}")


@describe_on_failure(
    kind="FusionServiceInstance",
    resource_name=constants.FDF_SERVICE_NAME,
    namespace=constants.FDF_NAMESPACE,
    logger=logger,
)
@retry((AssertionError, KeyError), 20, 60, backoff=1)
def fusion_service_instance_health_check():
    """
    Ensure the FusionServiceInstance is in the Healthy state.

    Raises:
        AssertionError: If the FusionServiceInstance is not in a completed state.
        KeyError: If the health status isn't present in the FusionServiceInstance data.

    """
    instance = FusionServiceInstance(
        resource_name=constants.FDF_SERVICE_NAME,
        namespace=constants.FDF_NAMESPACE,
    )
    instance_status = instance.data["status"]
    service_health = instance_status["health"]
    install_percent = instance_status["installStatus"]["progressPercentage"]
    log_status_change(
        key=f"FusionServiceInstance/{constants.FDF_SERVICE_NAME}",
        status=(service_health, install_percent),
        logger=logger,
        message=(
            f"FusionServiceInstance health: {service_health}, "
            f"install progress: {install_percent}%"
        ),
    )
    assert service_health == "Healthy"
    assert install_percent == 100


@describe_on_failure(
    kind="OdfCluster",
    resource_name="odfcluster",
    namespace="ibm-spectrum-fusion-ns",
    logger=logger,
)
@retry((AssertionError, KeyError), 20, 60, backoff=1)
def odfcluster_status_check():
    """
    Ensure the OdfCluster is in a Ready state.

    Raises:
        AssertionError: If the OdfCluster is not in a completed state.
        KeyError: If the status phase isn't present in the OdfCluster data.

    """
    odfcluster = OdfCluster(
        resource_name="odfcluster", namespace="ibm-spectrum-fusion-ns"
    )
    odfcluster_status = odfcluster.data["status"]
    odfcluster_phase = odfcluster_status["phase"]
    ceph_cluster_health = odfcluster_status["cephClusterHealth"]
    log_status_change(
        key="OdfCluster/odfcluster",
        status=(odfcluster_phase, ceph_cluster_health),
        logger=logger,
        message=(
            f"OdfCluster phase: {odfcluster_phase}, "
            f"Ceph cluster health: {ceph_cluster_health}"
        ),
    )
    assert odfcluster_phase == "Ready"
    assert ceph_cluster_health == "HEALTH_OK"
    logger.info("OdfCluster created successfully")


def extract_image_digest_mirror_set(upgrade=False):
    """
    Extract the ImageDigestMirrorSet from the FDF build.

    Args:
        upgrade (bool): If True, use upgrade-specific config values
            (fdf_upgrade_registry and fdf_upgrade_image_tag). Default is False.

    Returns:
        str: Name of the extracted ImageDigestMirrorSet

    """
    pull_secret = os.path.join(constants.DATA_DIR, "pull-secret")

    if upgrade:
        fdf_registry = config.DEPLOYMENT.get(
            "fdf_upgrade_registry"
        ) or config.DEPLOYMENT.get("fdf_pre_release_registry")
        fdf_image_tag = config.DEPLOYMENT.get(
            "fdf_upgrade_image_tag"
        ) or config.DEPLOYMENT.get("fdf_image_tag")
    else:
        fdf_registry = config.DEPLOYMENT.get("fdf_pre_release_registry")
        fdf_image_tag = config.DEPLOYMENT.get("fdf_image_tag")

    fdf_catalog_name = defaults.FUSION_CATALOG_NAME

    filename = constants.FDF_IMAGE_DIGEST_MIRROR_SET_FILENAME
    cmd = (
        f"oc image extract --filter-by-os linux/amd64 --registry-config "
        f"{pull_secret} {fdf_registry}/{fdf_catalog_name}:{fdf_image_tag} --confirm --path /{filename}:./"
    )
    run_cmd(cmd)
    return filename


def is_not_arbiter_node(node_obj):
    """
    Determines if a node contains the arbiter zone label.
    Used to filter arbiter node from node list.

    Args:
        node_obj (ocs_ci.ocs.ocp.OCP): OCP Node object

    Returns:
        bool: True if node doesn't contain the label, False if it does

    """
    arbiter_zone = config.DEPLOYMENT.get(
        "arbiter_zone", constants.ARBITER_ZONE_LABEL[0]
    )
    zone_key = "topology.kubernetes.io/zone"
    data = node_obj.data
    metadata = data.get("metadata")
    labels = metadata.get("labels")
    return not labels.get(zone_key) == arbiter_zone


def add_storage_label():
    """
    Add storage label on nodes.
    """
    if config.ENV_DATA.get("mark_masters_schedulable", False):
        all_nodes = node.get_all_nodes()
        nodes = node.get_node_objs(all_nodes)
        # Filter arbiter node if configured
        if config.DEPLOYMENT.get("arbiter_deployment"):
            nodes = list(filter(is_not_arbiter_node, nodes))
    else:
        nodes = node.get_nodes(node_type="worker")
    node.label_nodes(nodes)


@retry(CommandFailed, 12, 5, backoff=1)
def run_patch_cmd(cmd):
    """
    Wrapper for run_cmd so we can retry if an CommandFailed is encountered
    """
    out = run_cmd(cmd)
    assert "patched" in out


@describe_on_failure(
    kind="StorageCluster",
    resource_name="ocs-storagecluster",
    namespace="openshift-storage",
    logger=logger,
)
@retry((AssertionError, KeyError), 20, 60, backoff=1)
def storagecluster_health_check():
    """
    Ensure the StorageCluster (Ceph backend) is healthy and resilient.

    Raises:
        AssertionError: If the StorageCluster is not in a Ready state
                        or Ceph health is not HEALTH_OK.
        KeyError: If expected status keys are missing.

    """
    storagecluster = StorageCluster(
        resource_name="ocs-storagecluster",
        namespace="openshift-storage",
    )

    status = storagecluster.data.get("status", {})
    phase = status.get("phase")

    log_status_change(
        key="StorageCluster/ocs-storagecluster",
        status=phase,
        logger=logger,
        message=f"StorageCluster phase: {phase}",
    )

    assert phase == "Ready", f"StorageCluster phase is not Ready (found: {phase})"

    logger.info("StorageCluster is healthy and in Ready state.")


def wait_for_storageclusters_crd():
    """
    Wait for the storageclusters CRD to exist.
    On IBM HCI platform storage is managed via OdfCluster CR, not
    StorageCluster, so the storageclusters CRD is not expected to exist.
    """
    if config.ENV_DATA.get("platform", "").lower() == constants.IBM_HCI_PLATFORM:
        logger.info(
            "IBM HCI platform detected, storage managed by OdfCluster CR, "
            "skipping StorageClusters CRD wait"
        )
        return
    logger.info("Waiting for the StorageClusters CRD to exist")

    @describe_on_failure(
        kind="CustomResourceDefinition",
        resource_name="storageclusters.ocs.openshift.io",
        logger=logger,
    )
    @retry((CommandFailed, AssertionError, KeyError), 30, 30, backoff=1)
    def _wait_for_storageclusters_crd():
        storageclusters_crd = CustomResourceDefinition(
            resource_name="storageclusters.ocs.openshift.io",
        )
        status = storageclusters_crd.data.get("status", {})
        conditions = status.get("conditions")
        established_status_exists = False

        for condition in conditions:
            if condition.get("type") == "Established":
                established_status_exists = True
                assert condition.get("status") == "True"

        assert established_status_exists

    _wait_for_storageclusters_crd()


class FusionServiceInstance(OCP):
    def __init__(self, resource_name="", *args, **kwargs):
        super(FusionServiceInstance, self).__init__(
            resource_name=resource_name, kind="FusionServiceInstance", *args, **kwargs
        )


class OdfCluster(OCP):
    def __init__(self, resource_name="", *args, **kwargs):
        super(OdfCluster, self).__init__(
            resource_name=resource_name, kind="OdfCluster", *args, **kwargs
        )


class CustomResourceDefinition(OCP):
    def __init__(self, resource_name="", *args, **kwargs):
        super(CustomResourceDefinition, self).__init__(
            resource_name=resource_name,
            kind="CustomResourceDefinition",
            *args,
            **kwargs,
        )
