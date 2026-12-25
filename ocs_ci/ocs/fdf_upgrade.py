import json
import logging
import os
import time

import yaml
from packaging.version import parse as parse_version

from ocs_ci.deployment.fusion_data_foundation import (
    FusionDataFoundationDeployment,
    FusionServiceInstance,
    run_patch_cmd,
)
from ocs_ci.deployment.helpers.odf_deployment_helpers import get_required_csvs
from ocs_ci.framework import config
from ocs_ci.ocs import constants, defaults
from ocs_ci.ocs.cluster import (
    CephCluster,
    CephHealthMonitor,
    DummyCephHealthMonitor,
)
from ocs_ci.ocs.defaults import OCS_OPERATOR_NAME
from ocs_ci.ocs.exceptions import (
    ChannelNotFound,
    ConfigurationError,
    CSVNotFound,
    TimeoutExpiredError,
)
from ocs_ci.ocs.resources.csv import CSV, get_csvs_start_with_prefix
from ocs_ci.ocs.resources.packagemanifest import (
    get_packagemanifest_by_catalog_source,
)
from ocs_ci.ocs.upgrade import BaseUpgrade
from ocs_ci.utility.retry import retry
from ocs_ci.utility.utils import (
    exec_cmd,
    get_running_ocp_version,
    load_config_file,
    TimeoutSampler,
    wait_for_machineconfigpool_status,
)

logger = logging.getLogger(__name__)


class FDFUpgrade(BaseUpgrade):
    """
    FDF (Fusion Data Foundation) Upgrade helper class.

    This class handles the upgrade process for IBM Fusion Data Foundation,
    including pre-release catalog updates, subscription channel management,
    and upgrade execution via the fusionserviceinstance.

    """

    def __init__(self, namespace, version_before_upgrade):
        """
        Initialize FDF upgrade parameters.

        Args:
            namespace (str): Namespace where FDF is deployed
            version_before_upgrade (str): Current FDF version before upgrade

        """
        super().__init__(namespace, version_before_upgrade)
        self.fdf_deployment = FusionDataFoundationDeployment()
        self.kubeconfig = config.RUN.get("kubeconfig")
        self.disconnected = config.DEPLOYMENT.get("disconnected", False)
        self._fdf_upgrade_version = None

    @property
    def fdf_upgrade_version(self):
        """
        Get the FDF upgrade version.

        Returns:
            str: FDF upgrade version

        """
        if self._fdf_upgrade_version is None:
            self._fdf_upgrade_version = self.get_upgrade_version()
        return self._fdf_upgrade_version

    @fdf_upgrade_version.setter
    def fdf_upgrade_version(self, value):
        """
        Set the FDF upgrade version.

        Args:
            value (str): FDF upgrade version to set

        """
        self._fdf_upgrade_version = value

    def get_upgrade_version(self):
        """
        Get the target FDF upgrade version.

        Returns:
            str: Target FDF version for upgrade

        """
        upgrade_version = config.DEPLOYMENT.get("fdf_upgrade_image_tag")
        if not upgrade_version:
            upgrade_version = config.DEPLOYMENT.get("fdf_image_tag")
        if upgrade_version and upgrade_version.startswith("v"):
            upgrade_version = upgrade_version[1:]
        return upgrade_version or self.version_before_upgrade

    def validate_upgrade_versions(self):
        """
        Validate that the target upgrade version is valid.

        Normalizes both current and target versions to X.Y format and compares them.
        Logs whether this is a Z-stream or Y-stream upgrade.

        Raises:
            AssertionError: If target version is lower than current version

        """
        current_parts = self.version_before_upgrade.split(".")
        current_xy = f"{current_parts[0]}.{current_parts[1]}"
        target_parts = self.fdf_upgrade_version.split(".")
        target_xy = f"{target_parts[0]}.{target_parts[1]}"

        assert parse_version(target_xy) >= parse_version(current_xy), (
            f"Target upgrade version {target_xy} is lower than "
            f"current version {current_xy}"
        )

        if current_xy == target_xy:
            logger.info(
                f"Z-stream upgrade: upgrading within {target_xy} stream "
                f"from {self.version_before_upgrade}"
            )
        else:
            logger.info(f"Y-stream upgrade: upgrading from {current_xy} to {target_xy}")

    def load_version_config_file(self, upgrade_version):
        """
        Load FDF version-specific configuration file.

        Args:
            upgrade_version (str): FDF version to load config for (e.g., "4.18.8-2")

        """
        # Extract major.minor version from upgrade_version for config file lookup
        # e.g., "4.18.8-2" -> "4.18"
        version_parts = upgrade_version.split(".")
        if len(version_parts) < 2:
            logger.warning(
                f"Cannot parse major.minor from upgrade_version: {upgrade_version}, "
                "skipping version config load"
            )
            return

        major_minor = f"{version_parts[0]}.{version_parts[1]}"
        version_config_file = os.path.join(
            constants.FDF_VERSION_CONF_DIR, f"fdf-{major_minor}.yaml"
        )
        if os.path.exists(version_config_file):
            logger.info(
                f"Loading config file for FDF version {major_minor} "
                f"(from upgrade_version {upgrade_version})"
            )
            load_config_file(version_config_file)
        else:
            logger.info(
                f"FDF version config file not found: {version_config_file}, "
                "using current configuration"
            )

    def get_parsed_versions(self):
        """
        Get parsed version objects for current and upgrade versions.

        Overrides the base implementation to normalize FDF version strings
        (e.g., "4.20.999-1.stable") to X.Y format before parsing, since
        FDF versions are not PEP 440 compliant.

        Returns:
            tuple: (parsed_current_version, parsed_upgrade_version)

        """
        current_parts = self.version_before_upgrade.split(".")
        current_xy = f"{current_parts[0]}.{current_parts[1]}"

        upgrade_version = self.get_upgrade_version()
        upgrade_parts = upgrade_version.split(".")
        upgrade_xy = f"{upgrade_parts[0]}.{upgrade_parts[1]}"

        return parse_version(current_xy), parse_version(upgrade_xy)

    def get_csv_name_pre_upgrade(self, resource_name=OCS_OPERATOR_NAME):
        """
        Get pre-upgrade CSV name for FDF.

        Overrides the base implementation to use self.version_before_upgrade
        (sourced from the FusionServiceInstance on the cluster) instead of
        PREUPGRADE_CONFIG['ENV_DATA']['ocs_version'], which may not be set
        correctly for FDF deployments.

        Args:
            resource_name (str, optional): String the resource CSVs start with.
                Defaults to OCS_OPERATOR_NAME.

        Raises:
            CSVNotFound: If the CSV with the provided resource isn't found.

        Returns:
            str: Name of the resource CSV

        """
        version = self.version_before_upgrade
        csv_list = get_csvs_start_with_prefix(resource_name, namespace=self.namespace)
        for csv in csv_list:
            csv_name = csv.get("metadata").get("name")
            if resource_name in csv_name:
                logger.info(f"Searching for pre-upgrade CSV with version: {version}")
                if version in csv_name:
                    return csv_name
        raise CSVNotFound(f"No preupgrade CSV found for {resource_name}")

    def get_health_monitor(self):
        """
        Return the health monitor context manager for this upgrade.

        Fusion Access clusters have no CephCluster, so a no-op
        DummyCephHealthMonitor is used. Standard FDF clusters monitor
        Ceph health during the upgrade.

        Returns:
            CephHealthMonitor or DummyCephHealthMonitor: Context manager to
                wrap upgrade steps.

        """
        if config.DEPLOYMENT.get("fusion_access"):
            logger.info("Fusion Access cluster detected — using DummyCephHealthMonitor")
            return DummyCephHealthMonitor()
        return CephHealthMonitor(CephCluster())

    def post_upgrade_verification(self):
        """
        Run post-upgrade verification steps.

        Verifies required CSVs, then on standard FDF clusters also collects
        post-upgrade images and verifies image/pod versions. Fusion Access
        clusters skip Ceph-based image and pod verification.

        """
        self.verify_required_csvs()
        if config.DEPLOYMENT.get("fusion_access"):
            logger.info(
                "Skipping Ceph-based post-upgrade image/pod verification "
                "for Fusion Access cluster"
            )
            return

        old_images = self.get_images_post_upgrade(
            self.channel,
            self.pre_upgrade_image_data,
            self.fdf_upgrade_version,
        )
        parsed_versions = self.get_parsed_versions()
        self.verify_image_versions(old_images, parsed_versions[1], parsed_versions[0])

    def _get_installed_csv_name(self, resource_name):
        """
        Resolve the installed CSV name for an operator prefix.

        FDF PackageManifest currentCSV may advertise a rhodf build name
        (e.g. ``odf-csi-addons-operator.v5.0.2-rhodf``) that does not match
        the installed ``*.stable`` CSV on the cluster. Prefer matching the
        upgrade version when multiple CSVs share the same prefix.

        Args:
            resource_name (str): Operator / CSV name prefix

        Returns:
            str: Installed CSV name

        Raises:
            CSVNotFound: If no CSV with the given prefix exists

        """
        csv_list = get_csvs_start_with_prefix(resource_name, namespace=self.namespace)
        if not csv_list:
            raise CSVNotFound(
                f"No installed CSV found with prefix '{resource_name}' "
                f"in namespace '{self.namespace}'"
            )

        upgrade_version = self.fdf_upgrade_version
        for csv in csv_list:
            csv_name = csv["metadata"]["name"]
            if upgrade_version and upgrade_version in csv_name:
                return csv_name

        csv_name = csv_list[0]["metadata"]["name"]
        logger.warning(
            f"No CSV for '{resource_name}' matched upgrade version "
            f"'{upgrade_version}'; using '{csv_name}'"
        )
        return csv_name

    def verify_required_csvs(self):
        """
        Verify required CSVs after FDF upgrade.

        Resolves CSV names from what is installed on the cluster instead of
        PackageManifest currentCSV, which for FDF can point at a rhodf CSV
        name that is not present on the cluster.

        """
        ocs_operator_names = get_required_csvs()
        logger.info(f"Verifying required CSVs after FDF upgrade: {ocs_operator_names}")
        for ocs_operator_name in ocs_operator_names:
            csv_name = self._get_installed_csv_name(ocs_operator_name)
            logger.info(f"Waiting for CSV '{csv_name}' to reach Succeeded phase")
            csv = CSV(resource_name=csv_name, namespace=self.namespace)
            csv.wait_for_phase("Succeeded", timeout=720)

    def run_upgrade(self):
        """
        Execute the complete FDF upgrade workflow.

        This method orchestrates the FDF upgrade process including:
        1. Version validation - ensures target version is >= current version
        2. Version-specific configuration loading
        3. ITMS, IDMS, and FusionServiceDefinition creation / updates
        4. Subscription channel updates
        5. Upgrade triggering via FusionServiceInstance
        6. Install plan approval and monitoring
        7. Health monitoring during upgrade
        8. Post-upgrade verification

        Health monitoring and post-upgrade verification behavior for Fusion
        Access vs standard FDF is handled by get_health_monitor and
        post_upgrade_verification.

        Raises:
            AssertionError: If target version is lower than current version
            ConfigurationError: If required configuration is missing or invalid
            ChannelNotFound: If the upgrade subscription channel is not available
            TimeoutExpiredError: If upgrade does not complete within timeout
            CephHealthException: If Ceph health degrades during upgrade (FDF only)

        """
        logger.info("Starting FDF upgrade procedure")
        self.start_time = time.time()
        logger.info(
            f"Upgrading FDF from {self.version_before_upgrade} to {self.fdf_upgrade_version}"
        )

        self.validate_upgrade_versions()
        self.load_version_config_file(self.fdf_upgrade_version)
        if self.disconnected:
            # Mirroring the catalog of the version we upgrade to already
            # creates the ITMS/IDMS, so only the image tag in the
            # FusionServiceDefinition has to be updated. Everything that
            # follows is the same as in a regular upgrade.
            self.fdf_deployment.ensure_disconnected_mirroring(upgrade=True)
            self.patch_fusion_service_definition_disconnected()
        elif not self.upgrade_in_current_source:
            self.fdf_deployment.create_image_tag_mirror_set()
            self.fdf_deployment.create_image_digest_mirror_set(upgrade=True)
            wait_for_machineconfigpool_status(node_type="all")
            self.fdf_deployment.patch_fusion_service_definition(upgrade=True)

        self.pre_upgrade_csv_data = self.get_csv_name_pre_upgrade()
        self.pre_upgrade_image_data = self.get_pre_upgrade_image(
            self.pre_upgrade_csv_data
        )
        with self.get_health_monitor():
            self.update_subscription_channel()
            self.trigger_fdf_upgrade()
            self.fdf_deployment.ensure_install_plan_approval(600)
            self.monitor_fusion_service_instance()
            self.end_time = time.time()
            self.duration = self.end_time - self.start_time

        self.post_upgrade_verification()

        version = self.fdf_deployment.get_installed_version()
        logger.info(f"FDF upgraded to version {version} successfully")

    def patch_fusion_service_definition_disconnected(self):
        """
        Patch the FusionServiceDefinition with the image tag of the version we
        upgrade to.

        Unlike the deployment flow, which resolves the imageDigest of the build
        from the registry, the disconnected upgrade patches the definition with
        the configured tag as it is. The catalog is already mirrored at this
        point and the ITMS/IDMS created while mirroring take care of
        redirecting the pulls to the mirror registry, so there is no need (nor
        a reachable registry) to inspect the image digest.

        Only the image tag is patched. The registryPath already in the
        definition is the one the ImageTagMirrorSet created while mirroring
        redirects to the mirror registry — overwriting it with the registry
        the catalog was mirrored *from* would leave the catalog pod pulling
        by tag from a registry the cluster cannot reach.

        Raises:
            ConfigurationError: If the image tag of the version to upgrade to
                is not configured.

        """
        fdf_image_tag = config.DEPLOYMENT.get(
            "fdf_upgrade_image_tag"
        ) or config.DEPLOYMENT.get("fdf_image_tag")
        if not fdf_image_tag:
            raise ConfigurationError(
                "DEPLOYMENT.fdf_upgrade_image_tag is required to patch the "
                "FusionServiceDefinition for a disconnected upgrade."
            )

        ocp_version = f"ocp{get_running_ocp_version().replace('.', '')}-t"
        logger.info(
            f"Updating FusionServiceDefinition for {ocp_version} with image tag "
            f"{fdf_image_tag}"
        )
        params_dict = {
            "spec": {
                "onboarding": {
                    "serviceOperatorSubscription": {
                        "multiVersionCatSrcDetails": {
                            ocp_version: {"imageTag": fdf_image_tag}
                        }
                    }
                }
            }
        }
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.FDF_NAMESPACE} "
            f"patch FusionServiceDefinition data-foundation-service "
            f"-p '{params}' --type merge"
        )
        run_patch_cmd(cmd)

    def update_subscription_channel(self):
        """
        Update the ODF operator subscription channel based on fdf_upgrade_version.

        This method derives the channel from fdf_upgrade_version, waits for it to
        become available, and updates the odf-operator subscription channel.

        Raises:
            ConfigurationError: If fdf_upgrade_version cannot be parsed
            ChannelNotFound: If the upgrade channel does not become available within timeout

        """
        version_parts = self.fdf_upgrade_version.split(".")
        if len(version_parts) < 2:
            raise ConfigurationError(
                f"Could not parse version from fdf_upgrade_version: {self.fdf_upgrade_version}. "
                f"Expected format with at least major.minor version (e.g., '4.21', '4.18.8-2')"
            )

        self.channel = f"stable-{version_parts[0]}.{version_parts[1]}"
        logger.info(
            f"Derived upgrade channel '{self.channel}' from "
            f"fdf_upgrade_version '{self.fdf_upgrade_version}'"
        )

        logger.info(f"Waiting for upgrade channel '{self.channel}' to be available")
        timeout = 300
        if not self.wait_for_subscription_channel(self.channel, timeout=timeout):
            raise ChannelNotFound(
                f"Channel '{self.channel}' did not become available within {timeout} seconds. "
                f"Cannot proceed with subscription channel update."
            )

        logger.info(f"Updating odf-operator subscription channel to: {self.channel}")
        params_dict = {"spec": {"channel": self.channel}}
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.OPENSHIFT_STORAGE_NAMESPACE} patch Subscription "
            f"odf-operator -p '{params}' --type merge"
        )
        run_patch_cmd(cmd)
        logger.info("Subscription channel updated successfully")

    def trigger_fdf_upgrade(self):
        """
        Trigger FDF upgrade by patching fusionserviceinstance triggerUpdate to true.

        This initiates the FDF upgrade process by setting the triggerUpdate field
        in the fusionserviceinstance spec to true.

        """
        logger.test_step("Triggering FDF upgrade")
        params_dict = {"spec": {"triggerUpdate": True}}
        params = json.dumps(params_dict)
        cmd = (
            f"oc --kubeconfig {self.kubeconfig} -n {constants.FDF_NAMESPACE} patch FusionServiceInstance "
            f"{constants.FDF_SERVICE_NAME} -p '{params}' --type merge"
        )
        run_patch_cmd(cmd)
        logger.info("FDF upgrade triggered successfully")

    def monitor_fusion_service_instance(self, timeout=1800):
        """
        Monitor the FDF upgrade progress and verify completion.

        This method monitors the fusionserviceinstance status and waits for the
        upgrade to complete. It logs important information during the upgrade and
        in the event of failure.

        Args:
            timeout (int): Maximum time to wait for upgrade completion in seconds.
                Default is 1800 (30 minutes).

        Raises:
            TimeoutExpiredError: If upgrade does not complete within timeout
            AssertionError: If upgrade fails or encounters unhealthy state

        """
        logger.test_step("Monitoring FDF upgrade progress")

        expected_version = self.fdf_upgrade_version

        if expected_version and expected_version.startswith("v"):
            expected_version = expected_version[1:]

        # FusionServiceInstance.status.currentVersion never includes the
        # build/z-stream suffix (e.g. reports "4.18.35" for image tag
        # "v4.18.35-1"), so drop it here to avoid a permanent mismatch.
        if expected_version:
            expected_version = expected_version.split("-")[0]

        logger.info(f"Expected upgrade version: {expected_version}")

        last_state = {}
        last_logged_status = None

        try:

            @retry(AssertionError, tries=timeout // 60, delay=60, backoff=1)
            def _wait_for_upgrade_completion():
                nonlocal last_logged_status
                instance = FusionServiceInstance(
                    resource_name=constants.FDF_SERVICE_NAME,
                    namespace=constants.FDF_NAMESPACE,
                )
                instance_status = instance.data.get("status", {})
                upgrade_in_progress = instance_status.get("upgradeInProgress", False)
                health = instance_status.get("health", "Unknown")
                current_version = instance_status.get("currentVersion", "Unknown")

                current_state = {
                    "upgrade_in_progress": upgrade_in_progress,
                    "health": health,
                    "version": current_version,
                }

                if current_state != last_state:
                    logger.info(
                        f"Upgrade status - In Progress: {upgrade_in_progress}, "
                        f"Health: {health}, Version: {current_version}"
                    )
                    last_state.update(current_state)
                else:
                    logger.debug(
                        f"Upgrade status - In Progress: {upgrade_in_progress}, "
                        f"Health: {health}, Version: {current_version}"
                    )

                # Only log detailed status if health is not Healthy/Unknown AND it has changed
                if health not in ["Healthy", "Unknown"]:
                    # Convert status to string for comparison
                    status_str = yaml.dump(instance_status, default_flow_style=False)
                    if status_str != last_logged_status:
                        logger.warning(f"FusionServiceInstance health status: {health}")
                        logger.info("Status details:")
                        logger.info(status_str)
                        last_logged_status = status_str
                    else:
                        logger.debug(
                            f"FusionServiceInstance health status unchanged: {health}"
                        )

                assert not upgrade_in_progress, "Upgrade still in progress"
                assert (
                    health == "Healthy"
                ), f"Service health is {health}, expected Healthy"

                if expected_version:
                    version_to_check = current_version
                    if version_to_check.startswith("v"):
                        version_to_check = version_to_check[1:]
                    assert version_to_check.startswith(
                        expected_version
                    ), f"Current version {current_version} does not match expected version {expected_version}"

            _wait_for_upgrade_completion()
            logger.info("FDF upgrade monitoring completed successfully")

        except (TimeoutExpiredError, AssertionError) as e:
            logger.error(f"FDF upgrade monitoring failed: {e}")
            self._log_upgrade_failure_details()
            raise

    def _log_upgrade_failure_details(self):
        """
        Log detailed information about upgrade failure for debugging.

        This method collects and logs relevant information when an upgrade fails,
        including fusionserviceinstance status, operator CSVs, and install plans.

        """
        logger.error("Collecting upgrade failure details")

        try:
            logger.info("FusionServiceInstance status:")
            instance = FusionServiceInstance(
                resource_name=constants.FDF_SERVICE_NAME,
                namespace=constants.FDF_NAMESPACE,
            )
            logger.info(
                yaml.dump(instance.data.get("status", {}), default_flow_style=False)
            )
        except Exception as e:
            logger.error(f"Failed to get FusionServiceInstance status: {e}")

        try:
            logger.info("Operator CSV status:")
            csvs_cmd = f"oc --kubeconfig {self.kubeconfig} get csv -n {constants.OPENSHIFT_STORAGE_NAMESPACE} -o yaml"
            result = exec_cmd(csvs_cmd)
            csvs_output = (
                result.stdout.decode("utf-8")
                if isinstance(result.stdout, bytes)
                else result.stdout
            )
            csvs_data = yaml.safe_load(csvs_output)
            for csv in csvs_data.get("items", []):
                csv_name = csv["metadata"]["name"]
                phase = csv.get("status", {}).get("phase", "Unknown")
                logger.info(f"  {csv_name}: {phase}")
        except Exception as e:
            logger.error(f"Failed to get CSV status: {e}")

        try:
            logger.info("Pending install plans:")
            ip_cmd = (
                f"oc --kubeconfig {self.kubeconfig} "
                f"get installplan -n {constants.OPENSHIFT_STORAGE_NAMESPACE} "
                "-o yaml"
            )
            result = exec_cmd(ip_cmd)
            ip_output = (
                result.stdout.decode("utf-8")
                if isinstance(result.stdout, bytes)
                else result.stdout
            )
            ip_data = yaml.safe_load(ip_output)
            for ip in ip_data.get("items", []):
                ip_name = ip["metadata"]["name"]
                approved = ip["spec"].get("approved", False)
                phase = ip.get("status", {}).get("phase", "Unknown")
                logger.info(f"  {ip_name}: approved={approved}, phase={phase}")
        except Exception as e:
            logger.error(f"Failed to get install plan status: {e}")

    def wait_for_subscription_channel(self, channel_name, timeout=300):
        """
        Wait for a specific subscription channel to become available in the packagemanifest.

        This method uses the FDF catalog source to ensure we're checking the correct
        packagemanifest when multiple catalog sources are present.

        Args:
            channel_name (str): The channel name to wait for (e.g., "stable-4.21")
            timeout (int): Maximum time to wait in seconds. Default is 300 (5 minutes).

        Returns:
            bool: True if the channel becomes available, False if timeout is reached

        """
        catalog_source = defaults.FUSION_CATALOG_NAME
        package_name = defaults.ODF_OPERATOR_NAME
        logger.info(
            f"Waiting up to {timeout}s for channel '{channel_name}' to appear "
            f"in {package_name} packagemanifest from catalog source '{catalog_source}'"
        )

        last_channels = None

        try:
            for sample in TimeoutSampler(
                timeout=timeout,
                sleep=10,
                func=get_packagemanifest_by_catalog_source,
                package_name=package_name,
                catalog_source=catalog_source,
            ):
                channels = sample.get("status", {}).get("channels", [])
                channel_names = [ch["name"] for ch in channels]

                if channel_names != last_channels:
                    logger.info(f"Available channels: {channel_names}")
                    last_channels = channel_names
                else:
                    logger.debug(f"Available channels: {channel_names}")

                if channel_name in channel_names:
                    logger.info(f"Channel '{channel_name}' is now available")
                    return True

        except TimeoutExpiredError:
            logger.warning(
                f"Channel '{channel_name}' did not appear within {timeout}s timeout"
            )
            return False
        except Exception as e:
            logger.warning(f"Error while waiting for channel '{channel_name}': {e}")
            return False
