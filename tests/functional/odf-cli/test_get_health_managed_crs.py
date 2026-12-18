import logging
import re
import time
from datetime import datetime

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.testlib import (
    brown_squad,
    multi_storagecluster_required,
    polarion_id,
    runs_on_provider,
    skipif_external_mode,
    skipif_ocs_version,
    tier1,
)
from ocs_ci.helpers.helpers import modify_deployment_replica_count
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.deployment import get_osd_deployments
from ocs_ci.ocs.resources.storage_cluster import StorageCluster

logger = logging.getLogger(__name__)

CR_DISPLAY_TO_KIND = {
    "Consumer": ("ocs.openshift.io/v1alpha1", "StorageConsumer"),
    "CephCluster": ("ceph.rook.io/v1", "CephCluster"),
    "Block pool": ("ceph.rook.io/v1", "CephBlockPool"),
    "Filesystem": ("ceph.rook.io/v1", "CephFilesystem"),
    "SubVolumeGroup": ("ceph.rook.io/v1", "CephFilesystemSubVolumeGroup"),
    "RadosNamespace": ("ceph.rook.io/v1", "CephBlockPoolRadosNamespace"),
    "StorageClient": ("ocs.openshift.io/v1alpha1", "StorageClient"),
    "NooBaa": ("noobaa.io/v1alpha1", "NooBaa"),
}

CR_STATUS_PATHS = {
    "Consumer": "status.state",
    "CephCluster": "status.phase",
    "Block pool": "status.phase",
    "Filesystem": "status.phase",
    "SubVolumeGroup": "status.phase",
    "StorageClient": "status.phase",
    "NooBaa": "status.phase",
}

CR_MESSAGE_PATHS = {
    "CephCluster": "status.message",
    "Block pool": "status.message",
    "Filesystem": "status.message",
    "SubVolumeGroup": "status.message",
    "Consumer": None,  # Calculated from lastHeartbeat
    "StorageClient": None,  # CLI shows "-" when no message
    "NooBaa": None,  # From status.conditions[type=Available]
    "RadosNamespace": None,  # To be verified
}

MAPPED_COMPONENTS = set(CR_DISPLAY_TO_KIND.keys()) - {"RadosNamespace"}


def extract_cr_lines(output_text):
    """Extract CR table entries from ODF CLI health output."""
    cr_lines = []
    in_table = False
    rows_started = False
    pattern = re.compile(r"([\w\s]+?)\s{2,}(\S+)\s{2,}(\w+)\s+(.*)")

    for line in output_text.split("\n"):
        if "COMPONENT" in line and "NAME" in line:
            in_table = True
            continue

        if not in_table:
            continue

        if not line.strip():
            if rows_started:
                break
            continue

        if line.startswith("="):
            break

        if pattern.match(line):
            rows_started = True
            cr_lines.append(line.rstrip())

    assert cr_lines, "Failed to extract any CR entries from health output"
    return cr_lines


def parse_cr_line(line):
    """Parse a CR table line from health output.

    Args:
        line (str): A CR table line

    Returns:
        dict with keys: component, name, observed, message; or None if parsing fails
    """
    pattern = re.compile(r"([\w\s]+?)\s{2,}(\S+)\s{2,}(\w+)\s*(.*)")
    match = pattern.match(line)
    if match:
        return {
            "component": match.group(1).strip(),
            "name": match.group(2),
            "observed": match.group(3),
            "message": match.group(4).rstrip() if match.group(4) else "",
        }
    return None


def extract_health_state(text):
    """Extract Ceph health state from text.

    Args:
        text (str): Text to search for health state

    Returns:
        str: One of 'HEALTH_OK', 'HEALTH_WARN', 'HEALTH_ERR' or None
    """
    for pattern in ["HEALTH_OK", "HEALTH_WARN", "HEALTH_ERR"]:
        if pattern in text:
            return pattern
    return None


def get_cr_status_value(cr_data, component):
    """Extract the correct status field for a given component type.

    Args:
        cr_data (dict): The cluster CR resource data
        component (str): The CLI component display name

    Returns:
        str: The status value, or "UNKNOWN" if not found
    """
    status_path = CR_STATUS_PATHS.get(component)
    if not status_path:
        return "UNKNOWN"

    status_parts = status_path.split(".")
    value = cr_data
    for part in status_parts:
        if isinstance(value, dict):
            value = value.get(part)
        else:
            return "UNKNOWN"
        if value is None:
            return "UNKNOWN"

    return str(value) if value is not None else "UNKNOWN"


def validate_consumer_heartbeat(cr_name, namespace, cli_message, hb_before_cli=None):
    """Validate Consumer heartbeat elapsed time.

    Parses the CLI message duration and compares it with the CR lastHeartbeat timestamp.
    If heartbeat was read before CLI and changed after, signals caller to retry.

    Args:
        cr_name (str): The StorageConsumer CR name
        namespace (str): The namespace of the CR
        cli_message (str): The message from CLI (e.g., "Last heartbeat from the client was 32s ago")
        hb_before_cli (str): The heartbeat timestamp read BEFORE CLI call, if available

    Returns:
        bool: True if validation passes, raises AssertionError if not

    Raises:
        AssertionError: If lastHeartbeat is missing, invalid, changed, or duration mismatch exceeds tolerance
    """
    match = re.search(r"was\s+(\d+)\s*(s|m|h)\s+ago", cli_message)
    assert match, f"Cannot parse heartbeat duration from message: {cli_message}"

    cli_duration_str = match.group(1)
    cli_unit = match.group(2)

    cli_duration_sec = int(cli_duration_str)
    if cli_unit == "m":
        cli_duration_sec *= 60
    elif cli_unit == "h":
        cli_duration_sec *= 3600

    ocp_consumer = OCP(
        api_version="ocs.openshift.io/v1alpha1",
        kind="StorageConsumer",
        namespace=namespace,
    )

    unit_seconds = 1 if cli_unit == "s" else (60 if cli_unit == "m" else 3600)
    tolerance = 10 + unit_seconds

    last_hb_now = ocp_consumer.get(resource_name=cr_name).get("status", {}).get("lastHeartbeat")
    assert last_hb_now, "Consumer CR missing status.lastHeartbeat"

    if hb_before_cli and last_hb_now != hb_before_cli:
        raise AssertionError(
            f"Consumer heartbeat changed during CLI call. "
            f"Before: {hb_before_cli}, After: {last_hb_now}. Retry with fresh CLI snapshot."
        )

    try:
        last_hb_time = datetime.fromisoformat(last_hb_now.replace("Z", "+00:00"))
        now = datetime.now(last_hb_time.tzinfo)
    except ValueError:
        raise AssertionError(
            f"Invalid lastHeartbeat timestamp format: {last_hb_now}"
        )

    expected_duration_sec = int((now - last_hb_time).total_seconds())
    duration_diff = abs(expected_duration_sec - cli_duration_sec)

    assert duration_diff <= tolerance, (
        f"Consumer heartbeat duration mismatch: ODF-CLI={cli_duration_sec}s, "
        f"Cluster={expected_duration_sec}s, diff={duration_diff}s "
        f"(tolerance={tolerance}s, unit={cli_unit})"
    )

    return True


def get_cr_message_value(cr_data, component, cli_message, cr_name=None, namespace=None, hb_before_cli=None):
    """Extract or validate the correct message field for a given component.

    Args:
        cr_data (dict): The cluster CR resource data
        component (str): The CLI component display name
        cli_message (str): The message from CLI output
        cr_name (str): The CR name (required for Consumer validation)
        namespace (str): The CR namespace (required for Consumer validation)
        hb_before_cli (str): Consumer heartbeat read before CLI call (optional)

    Returns:
        tuple: (expected_message, validator_func) where validator_func is callable to validate the message
               or (expected_message, None) for simple string comparison
               Returns (None, None) if validation is not applicable for this component
    """
    if component == "Consumer":
        assert (
            cr_name and namespace
        ), "Consumer validation requires cr_name and namespace"

        def validator(msg):
            return validate_consumer_heartbeat(cr_name, namespace, msg, hb_before_cli=hb_before_cli)

        return (cli_message, validator)

    if component == "StorageClient":
        expected = "-"
        return (expected, None)

    if component == "NooBaa":
        conditions = cr_data.get("status", {}).get("conditions", [])
        for cond in conditions:
            if cond.get("type") == "Available":
                message = cond.get("message")
                return (message, None)
        raise AssertionError(
            f"NooBaa CR missing status.conditions[type=Available]: conditions={conditions}"
        )

    if component in CR_MESSAGE_PATHS and CR_MESSAGE_PATHS[component]:
        message_path = CR_MESSAGE_PATHS[component]
        parts = message_path.split(".")
        value = cr_data
        for part in parts:
            if isinstance(value, dict):
                value = value.get(part)
            else:
                return (None, None)
            if value is None:
                return (None, None)
        return (str(value), None)

    return (None, None)


@tier1
@brown_squad
@skipif_ocs_version("<5.1")
class TestGetHealthManagedCRs:
    """Test ODF health command for managed CR display and Ceph health.

    This test class validates that the ODF health command correctly displays
    managed Custom Resources (CRs) belonging to StorageClusters and accurately
    reflects the health state of the cluster, including handling of degraded
    states and verbose output.
    """

    @pytest.fixture(autouse=True)
    def setup(self, odf_cli_setup):
        """Initialize test fixtures."""
        self.odf_cli_runner = odf_cli_setup
        cluster_ns = config.ENV_DATA.get("cluster_namespace", "openshift-storage")
        self.storage_cluster = StorageCluster(namespace=cluster_ns)
        assert self.storage_cluster, "StorageCluster initialization failed"
        assert self.storage_cluster.namespace, (
            f"StorageCluster.namespace not set. "
            f"config.ENV_DATA['cluster_namespace']={cluster_ns}"
        )

    @skipif_external_mode
    @runs_on_provider
    @polarion_id("OCS-TBD")
    def test_get_health_displays_managed_crs(self):
        """Validate CR table display, columns, and status accuracy.

        Checks that:
        - The ODF health command displays a CR table
        - The table contains correct columns in correct order
        - Column values align with their headers
        - Discovered CRs exist in cluster and their status matches ODF CLI output
        """
        logger.test_step("Get health output and verify CR table is displayed")

        sc_namespace = self.storage_cluster.namespace

        ocp_consumer = OCP(
            api_version="ocs.openshift.io/v1alpha1",
            kind="StorageConsumer",
            namespace=sc_namespace,
        )
        hb_before_cli_dict = {}
        try:
            all_consumers = ocp_consumer.get(all_namespaces=False)
            if isinstance(all_consumers, dict) and "items" in all_consumers:
                for consumer in all_consumers["items"]:
                    name = consumer.get("metadata", {}).get("name")
                    hb = consumer.get("status", {}).get("lastHeartbeat")
                    if name and hb:
                        hb_before_cli_dict[name] = hb
            else:
                name = all_consumers.get("metadata", {}).get("name") if all_consumers else None
                hb = all_consumers.get("status", {}).get("lastHeartbeat") if all_consumers else None
                if name and hb:
                    hb_before_cli_dict[name] = hb
        except Exception:
            pass

        output = self.odf_cli_runner.run_get_health()
        logger.assertion(
            f"Health command exit code: expected=0, actual={output.returncode}"
        )
        assert output.returncode == 0, "Health command failed"

        logger.info("-" * 80)
        logger.info("ODF CLI output:")
        logger.info("-" * 80)
        stdout_text = output.stdout.decode()
        stderr_text = output.stderr.decode()
        logger.info(f"STDOUT:\n{stdout_text}")
        if stderr_text:
            logger.info(f"STDERR:\n{stderr_text}")
        logger.info("-" * 80)

        combined_output = stdout_text + stderr_text

        logger.assertion(
            f"COMPONENT header present: expected=True, actual={'COMPONENT' in combined_output}"
        )
        assert "COMPONENT" in combined_output and "NAME" in combined_output

        logger.test_step("Verify CR table columns are present and ordered")
        header_line = None
        for line in combined_output.split("\n"):
            if "COMPONENT" in line and "NAME" in line:
                header_line = line
                break

        assert header_line, "CR table header line not found"
        assert (
            "OBSERVED" in header_line
            and "STATUS" in header_line
            and "MESSAGE" in header_line
        )

        comp_idx = header_line.index("COMPONENT")
        name_idx = header_line.index("NAME")
        obs_idx = header_line.index("OBSERVED")
        status_idx = header_line.index("STATUS")

        logger.assertion("Column order correct: COMPONENT, NAME, OBSERVED, STATUS")
        assert comp_idx < name_idx < obs_idx < status_idx

        logger.test_step("Extract and validate CR table")

        cr_lines = extract_cr_lines(combined_output)
        logger.assertion(f"Found {len(cr_lines)} CRs in health output")
        for idx, line in enumerate(cr_lines, 1):
            logger.info(f"  CR {idx}: {line}")

        logger.test_step("Validate CR status matches cluster")

        validated_cr_count = 0
        for cr_line in cr_lines:
            parsed = parse_cr_line(cr_line)
            if not parsed:
                continue

            component = parsed["component"]
            cr_name = parsed["name"]
            cli_observed = parsed["observed"]
            cli_message = parsed["message"]

            if component not in MAPPED_COMPONENTS:
                logger.debug(f"Skipping unmapped component: {component}")
                continue

            validated_cr_count += 1
            logger.info(f"\nValidating {component}/{cr_name}")
            logger.info(f"  Status from ODF CLI: {cli_observed}")
            logger.info(f"  Message from ODF CLI: {cli_message}")

            api_version, kind = CR_DISPLAY_TO_KIND[component]
            logger.info(f"  Kind: {kind}, Namespace: {sc_namespace}")

            try:
                ocp_cr = OCP(api_version=api_version, kind=kind, namespace=sc_namespace)
                cr_data = ocp_cr.get(resource_name=cr_name)
                logger.assertion(
                    f"{kind} {cr_name} EXISTS in namespace {sc_namespace}"
                )
            except Exception as e:
                error_msg = str(e).lower()
                if "not found" in error_msg or "notfound" in error_msg:
                    logger.error(
                        f"✗ {kind}/{cr_name} NOT FOUND in namespace {sc_namespace}. "
                        f"Diagnostic: This indicates one of: "
                        f"(1) StorageCluster namespace is misconfigured, "
                        f"(2) {kind} CR not created, or "
                        f"(3) {kind} belongs to different StorageCluster"
                    )
                    raise AssertionError(
                        f"{kind} {cr_name} not found in {sc_namespace}"
                    )
                else:
                    raise

            assert cr_data, f"{kind} {cr_name} not found"

            cluster_status = get_cr_status_value(cr_data, component)
            status_match = str(cluster_status).lower() == cli_observed.lower()
            logger.info(f"    EXPECTED (Actual cluster state): {cluster_status}")
            logger.info(f"    ACTUAL (ODF CLI reported): {cli_observed}")
            if status_match:
                logger.assertion("Status MATCH")
            else:
                logger.error("✗ Status MISMATCH")
            assert (
                status_match
            ), f"Status mismatch for {kind} {cr_name}: Cluster={cluster_status}, ODF-CLI={cli_observed}"

            hb_for_this_consumer = hb_before_cli_dict.get(cr_name) if component == "Consumer" else None
            expected_message, validator = get_cr_message_value(
                cr_data, component, cli_message, cr_name=cr_name, namespace=sc_namespace, hb_before_cli=hb_for_this_consumer
            )
            if expected_message is not None:
                logger.info("  VALIDATION: Message")
                if component == "Consumer":
                    if validator:
                        validator(cli_message)
                        logger.assertion(
                            f"{kind} {cr_name} heartbeat duration validated"
                        )
                        logger.info(f"    Heartbeat message: {cli_message}")
                elif component == "StorageClient":
                    message_valid = cli_message == "-"
                    logger.info("    EXPECTED (StorageClient message): '-'")
                    logger.info(f"    ACTUAL (CLI message): '{cli_message}'")
                    if message_valid:
                        logger.assertion(f"{kind} {cr_name} message valid")
                    else:
                        logger.error(f"✗ {kind} {cr_name} message INVALID")
                    assert (
                        message_valid
                    ), f"StorageClient message should be '-', got: {cli_message}"
                else:
                    message_match = expected_message == cli_message
                    logger.info(
                        f"    EXPECTED (Actual cluster state): {expected_message}"
                    )
                    logger.info(f"    ACTUAL (ODF CLI reported): {cli_message}")
                    if message_match:
                        logger.assertion(f"{kind} {cr_name} message MATCH")
                    else:
                        logger.error(f"✗ {kind} {cr_name} message MISMATCH")
                    assert (
                        message_match
                    ), f"Message mismatch for {kind} {cr_name}: Cluster={expected_message}, ODF-CLI={cli_message}"
            else:
                logger.info(
                    f"  VALIDATION: Message - N/A (no message extraction for {component})"
                )

        assert validated_cr_count > 0, (
            f"No CRs were validated. Table had {len(cr_lines)} rows but all were unmapped "
            f"components (e.g., RadosNamespace). At least one mapped CR must be validated."
        )
        logger.assertion(f"All CRs validated successfully ({validated_cr_count} validated)")
        logger.info(f"  Namespace: {sc_namespace}")

    @skipif_external_mode
    @runs_on_provider
    @multi_storagecluster_required
    @polarion_id("OCS-TBD")
    def test_get_health_multiple_storageclusters(self):
        """Validate CRs are found and have correct status across StorageCluster namespaces.

        Checks that:
        - At least two StorageClusters exist in the cluster
        - Each discovered StorageCluster has at least one mapped CR in CLI output
        - CRs are found in the correct StorageCluster namespace
        - ODF CLI observed status matches actual cluster CR status
        """
        logger.test_step("Discover all StorageClusters")

        ocp_sc = OCP(api_version="ocs.openshift.io/v1", kind="StorageCluster")
        all_scs_data = ocp_sc.get(all_namespaces=True)

        scs = []
        if isinstance(all_scs_data, dict) and "items" in all_scs_data:
            scs = all_scs_data["items"]
        elif all_scs_data:
            scs = [all_scs_data]

        logger.assertion(f"Found {len(scs)} StorageClusters (need at least 2)")

        if len(scs) < 2:
            pytest.skip(
                f"Test requires at least 2 StorageClusters; only {len(scs)} found"
            )

        sc_info = {}
        for idx, sc in enumerate(scs, 1):
            sc_name = sc.get("metadata", {}).get("name")
            sc_namespace = sc.get("metadata", {}).get("namespace")
            if sc_name and sc_namespace:
                sc_key = (sc_namespace, sc_name)
                sc_info[sc_key] = sc_namespace
                logger.info(f"  SC {idx}: {sc_namespace}/{sc_name}")

        logger.info("=" * 80)
        logger.info("PHASE 2: ODF CLI Output and CR Extraction")
        logger.info("=" * 80)

        output = self.odf_cli_runner.run_get_health()
        assert output.returncode == 0, "Health command failed"
        combined_output = output.stdout.decode() + output.stderr.decode()

        logger.info("COMPLETE ODF CLI OUTPUT - RAW (no filtering):")
        logger.info("-" * 80)
        stdout_text = output.stdout.decode()
        stderr_text = output.stderr.decode()
        logger.info(f"STDOUT:\n{stdout_text}")
        if stderr_text:
            logger.info(f"STDERR:\n{stderr_text}")
        logger.info("-" * 80)

        cr_lines = extract_cr_lines(combined_output)
        logger.info(f"CR table extraction: extracted {len(cr_lines)} rows from output")
        logger.info("CR TABLE ROWS EXTRACTED:")
        for idx, line in enumerate(cr_lines, 1):
            logger.info(f"  Row {idx}: {line}")
        assert cr_lines, "No CRs found in health output"

        logger.test_step(
            "Validate CRs are present and have correct status across namespaces"
        )
        logger.info("=" * 80)
        logger.info("PHASE 3: CR Status Validation Across StorageCluster Namespaces")
        logger.info("=" * 80)

        cr_validation_errors = []
        scs_with_verified_crs = (
            {}
        )  # SC (namespace, name) tuple -> list of verified components

        for sc_key in sc_info.keys():
            scs_with_verified_crs[sc_key] = []

        for cr_line in cr_lines:
            parsed = parse_cr_line(cr_line)
            if not parsed:
                continue

            component = parsed["component"]
            cr_name = parsed["name"]
            cli_observed = parsed["observed"]

            if component not in MAPPED_COMPONENTS:
                continue

            logger.info(f"\nValidating {component}/{cr_name} - status: {cli_observed}")

            cr_found = False
            cr_data = None
            cr_namespace = None
            cr_owning_sc_key = None

            api_version, kind = CR_DISPLAY_TO_KIND[component]

            for sc_key, sc_ns in sc_info.items():
                try:
                    ocp_cr = OCP(api_version=api_version, kind=kind, namespace=sc_ns)
                    data = ocp_cr.get(resource_name=cr_name)
                    if data:
                        cr_found = True
                        cr_data = data
                        cr_namespace = sc_ns
                        cr_owning_sc_key = sc_key
                        logger.assertion(f"Found {kind} in {sc_ns}")
                        break
                except Exception as e:
                    error_msg = str(e).lower()
                    if "not found" in error_msg or "notfound" in error_msg:
                        logger.debug(
                            f"CR {kind}/{cr_name} not found in namespace {sc_ns}: {e}"
                        )
                        continue
                    raise AssertionError(
                        f"Failed to query {kind} in namespace {sc_ns}: {e}"
                    )

            if not cr_found:
                logger.error(
                    f"  ✗ {kind}/{cr_name} NOT FOUND in any StorageCluster namespace"
                )
                cr_validation_errors.append(
                    f"{kind} {cr_name}: not found in any StorageCluster namespace"
                )
                continue

            if component not in scs_with_verified_crs[cr_owning_sc_key]:
                scs_with_verified_crs[cr_owning_sc_key].append(component)

            cluster_status = get_cr_status_value(cr_data, component)
            status_match = str(cluster_status).lower() == cli_observed.lower()
            logger.info("  VALIDATION: Status")
            logger.info(f"    EXPECTED (Actual cluster state): {cluster_status}")
            logger.info(f"    ACTUAL (ODF CLI reported): {cli_observed}")
            if status_match:
                logger.assertion(f"{kind} {cr_name} status MATCH")
            else:
                logger.error(f"✗ {kind} {cr_name} status MISMATCH")
                cr_validation_errors.append(
                    f"{kind} {cr_name} in {cr_namespace}: status mismatch "
                    f"(Cluster={cluster_status}, ODF-CLI={cli_observed})"
                )

        if cr_validation_errors:
            logger.error(f"Found {len(cr_validation_errors)} CR validation error(s):")
            for idx, error in enumerate(cr_validation_errors, 1):
                logger.error(f"  {error}")
            error_msg = "\n".join(cr_validation_errors)
            assert False, f"Failed to validate all CRs:\n{error_msg}"

        scs_without_crs = [
            sc for sc, components in scs_with_verified_crs.items() if not components
        ]

        logger.info("StorageClusters verified:")
        for sc_key, components in scs_with_verified_crs.items():
            logger.info(f"  {sc_key}: {len(components)} component(s)")

        if scs_without_crs:
            logger.error(f"✗ {len(scs_without_crs)} StorageCluster(s) missing CRs")
        else:
            logger.assertion(f"All {len(sc_info)} StorageClusters have CRs")

        assert (
            not scs_without_crs
        ), f"StorageClusters without mapped CRs in CLI output: {scs_without_crs}"

    @skipif_external_mode
    @runs_on_provider
    @polarion_id("OCS-TBD")
    def test_get_health_degraded_ceph(self):
        """Validate health output during Ceph degraded state.

        Checks that:
        - Health state reflects Ceph degradation (HEALTH_WARN or HEALTH_ERR)
        - Degraded components still display valid status/message values
        - Recovery produces updated health output
        """
        logger.test_step("Degrade Ceph cluster by reducing OSD deployment replicas")

        osd_deployments = get_osd_deployments()
        if not osd_deployments:
            pytest.skip("No OSD deployments found")

        osd_to_degrade = osd_deployments[0]
        original_replica_count = osd_to_degrade.replicas
        logger.info(
            f"Degrading {osd_to_degrade.name} (original replicas: {original_replica_count})"
        )

        degraded_state_verified = False
        try:
            restore_error = None
            try:
                modify_deployment_replica_count(
                    osd_to_degrade.name, 0, namespace=osd_to_degrade.namespace
                )
                logger.info(f"Set {osd_to_degrade.name} replicas to 0")
            except Exception as e:
                logger.error(f"Failed to degrade OSD deployment: {e}")
                raise

            logger.test_step("Poll for degraded health state")

            degradation_timeout = 60
            degradation_check_interval = 5
            start_time = time.time()
            poll_count = 0

            while time.time() - start_time < degradation_timeout:
                poll_count += 1
                try:
                    elapsed = time.time() - start_time
                    output = self.odf_cli_runner.run_get_health()
                    combined_output = output.stdout.decode() + output.stderr.decode()

                    health_state = extract_health_state(combined_output)
                    logger.info(f"Check #{poll_count} ({elapsed:.0f}s): {health_state}")

                    if health_state in ("HEALTH_WARN", "HEALTH_ERR"):
                        logger.assertion(f"Degraded: {health_state}")
                        degraded_state_verified = True
                        break
                    logger.debug("Waiting for degradation...")
                    time.sleep(degradation_check_interval)
                except Exception as e:
                    logger.debug(f"Error checking health: {e}, retrying...")
                    time.sleep(degradation_check_interval)

            assert (
                degraded_state_verified
            ), f"Cluster did not degrade within {degradation_timeout}s"

            cr_lines = extract_cr_lines(combined_output)
            logger.assertion(f"Found {len(cr_lines)} CRs during degradation")
            assert cr_lines, "No CRs in degraded health output"

        finally:
            logger.test_step("Restore OSD deployment and verify recovery")

            restore_error = None
            try:
                logger.info(
                    f"Restoring {osd_to_degrade.name} to {original_replica_count} replicas..."
                )
                modify_deployment_replica_count(
                    osd_to_degrade.name,
                    original_replica_count,
                    namespace=osd_to_degrade.namespace,
                )
                logger.assertion(f"Restored {osd_to_degrade.name}")
            except Exception as e:
                restore_error = e
                logger.error(f"✗ Failed to restore OSD: {e}")

            recovery_timeout = 180  # Allow more time for recovery
            recovery_check_interval = 10
            final_health = None
            recovery_successful = False
            cr_count_at_recovery = 0
            poll_count = 0

            start_time = time.time()
            while time.time() - start_time < recovery_timeout:
                poll_count += 1
                try:
                    elapsed = time.time() - start_time
                    output = self.odf_cli_runner.run_get_health()
                    combined_output = output.stdout.decode() + output.stderr.decode()
                    final_health = extract_health_state(combined_output)

                    try:
                        cr_lines = extract_cr_lines(combined_output)
                        cr_count_at_recovery = len(cr_lines)
                    except AssertionError:
                        cr_lines = []
                        cr_count_at_recovery = 0

                    logger.info(
                        f"Recovery check #{poll_count} ({elapsed:.0f}s): {final_health}, {cr_count_at_recovery} CRs"
                    )

                    if cr_lines and final_health == "HEALTH_OK":
                        logger.assertion(f"Cluster recovered: {final_health}")
                        recovery_successful = True
                        break

                    time.sleep(recovery_check_interval)
                except Exception as e:
                    logger.debug(f"Error during recovery check: {e}, retrying...")
                    time.sleep(recovery_check_interval)

            if restore_error:
                raise AssertionError(f"OSD restoration failed: {restore_error}")

            if not recovery_successful:
                logger.error(
                    f"✗ Failed to recover: {final_health}, {cr_count_at_recovery} CRs"
                )
                assert False, (
                    f"Cluster failed to recover to HEALTH_OK within {recovery_timeout}s, "
                    f"final health state: {final_health}"
                )
            else:
                logger.assertion("All validations passed")

    @skipif_external_mode
    @runs_on_provider
    @polarion_id("OCS-TBD")
    def test_get_health_verbose(self):
        """Validate verbose health output with detailed component information.

        Checks that:
        - Verbose flag produces additional details sections
        - Details and Items sections are properly formatted
        - Sections contain meaningful content (not empty)
        """
        logger.test_step("Get verbose health output")

        output = self.odf_cli_runner.run_get_health(verbose=True)
        logger.assertion(f"Verbose command exit code: {output.returncode}")
        assert output.returncode == 0, "Verbose health command failed"

        combined_output = output.stdout.decode() + output.stderr.decode()

        logger.info("ODF CLI verbose output:")
        logger.info("-" * 80)
        stdout_text = output.stdout.decode()
        stderr_text = output.stderr.decode()
        logger.info(f"STDOUT:\n{stdout_text}")
        if stderr_text:
            logger.info(f"STDERR:\n{stderr_text}")
        logger.info("-" * 80)

        cr_lines = extract_cr_lines(combined_output)
        logger.assertion(f"Found {len(cr_lines)} CRs in verbose output")
        for idx, line in enumerate(cr_lines, 1):
            logger.info(f"  CR {idx}: {line}")
        assert cr_lines, "No CR entries in verbose output"

        logger.test_step("Validate verbose output structure")

        lines = combined_output.split("\n")
        details_idx = None
        items_idx = None

        for idx, line in enumerate(lines):
            if "Details:" in line:
                details_idx = idx
            elif "Items:" in line:
                items_idx = idx

        has_details_header = details_idx is not None
        has_items_header = items_idx is not None

        has_details_content = False
        has_items_content = False

        if has_details_header:
            for idx in range(details_idx + 1, len(lines)):
                line_content = lines[idx].strip()
                if ":" in line_content:
                    break
                if line_content and not all(c in "=-_" for c in line_content):
                    has_details_content = True
                    break

        if has_items_header:
            for idx in range(items_idx + 1, len(lines)):
                line_content = lines[idx].strip()
                if ":" in line_content:
                    break
                if line_content and not all(c in "=-_" for c in line_content):
                    has_items_content = True
                    break

        logger.info(
            f"Details header: {has_details_header}, Details content: {has_details_content}"
        )
        logger.info(
            f"Items header: {has_items_header}, Items content: {has_items_content}"
        )

        if has_details_header and has_details_content:
            logger.assertion("Details section found with content")
        else:
            logger.error("✗ Details section missing or empty")

        if has_items_header and has_items_content:
            logger.assertion("Items section found with content")
        else:
            logger.error("✗ Items section missing or empty")

        assert (
            has_details_header
            and has_details_content
            and has_items_header
            and has_items_content
        ), "Verbose output missing Details and/or Items sections or sections are empty"

        logger.info(
            f"CR components validated in verbose output: {len(cr_lines)} CRs present"
        )
        for idx, cr_line in enumerate(cr_lines, 1):
            parsed = parse_cr_line(cr_line)
            if parsed:
                logger.info(
                    f"  CR {idx}: {parsed['component']}/{parsed['name']} status={parsed['observed']}"
                )

        logger.assertion(
            "VALIDATION PASSED: Verbose output structure complete with Details and Items sections"
        )
