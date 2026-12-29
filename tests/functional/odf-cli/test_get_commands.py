import ipaddress
import logging
import re
import pytest

from ocs_ci.ocs.resources.pod import get_mon_pods
from ocs_ci.utility import version
from ocs_ci.framework.testlib import (
    tier1,
    brown_squad,
    polarion_id,
    skipif_ocs_version,
    skipif_external_mode,
    runs_on_provider,
)

log = logging.getLogger(__name__)


def validate_cr_table(output):
    """Validate CR table in odf get health output (normal or verbose).

    Validates:
    - Table presence: Header with COMPONENT, NAME, OBSERVED, STATUS MESSAGE columns
    - Column structure: Columns in correct order
    - Row validity: Every data row has non-empty component, name, and observed.

    Args:
        output: CompletedProcess object from run_get_health()

    Raises:
        AssertionError: If validation fails
    """
    stdout = output.stdout.decode()

    header_line = None
    for line in stdout.split("\n"):
        if "COMPONENT" in line and "NAME" in line and "OBSERVED" in line:
            header_line = line
            break

    assert header_line, "CR table header not found"

    assert "COMPONENT" in header_line, "COMPONENT column not found"
    assert "NAME" in header_line, "NAME column not found"
    assert "OBSERVED" in header_line, "OBSERVED column not found"
    assert (
        "STATUS" in header_line and "MESSAGE" in header_line
    ), "STATUS MESSAGE column not found"

    comp_idx = header_line.find("COMPONENT")
    name_idx = header_line.find("NAME")
    obs_idx = header_line.find("OBSERVED")
    status_idx = header_line.find("STATUS")
    message_idx = header_line.find("MESSAGE")

    assert (
        comp_idx >= 0
        and name_idx >= 0
        and obs_idx >= 0
        and status_idx >= 0
        and message_idx >= 0
    ), "Required columns not found at expected positions"
    assert comp_idx < name_idx < obs_idx < status_idx < message_idx, (
        f"Column order incorrect: COMPONENT@{comp_idx}, NAME@{name_idx}, "
        f"OBSERVED@{obs_idx}, STATUS@{status_idx}, MESSAGE@{message_idx}"
    )
    status_msg_idx = status_idx

    row_count = 0
    in_table = False

    # Parse CR table rows using column position extraction.
    # Find the header line, then extract each data row until end-of-table marker.
    for line in stdout.split("\n"):
        if line == header_line:
            in_table = True
            continue

        if not in_table:
            continue

        if not line.strip() or line.startswith("="):
            break

        # Extract columns by position: component, name, observed, status+message.
        component = line[comp_idx:name_idx].strip()
        name = line[name_idx:obs_idx].strip()
        observed = line[obs_idx:status_msg_idx].strip()

        assert component, f"Empty component in row: {line}"
        assert name, f"Empty name in row: {line}"
        assert observed, f"Empty observed in row: {line}"

        row_count += 1

    assert row_count > 0, "No valid CR rows found in table"


@tier1
@brown_squad
@skipif_ocs_version("<4.15")
class TestGetCommands:
    @pytest.fixture(autouse=True)
    def setup(self, odf_cli_setup):
        self.odf_cli_runner = odf_cli_setup

    @pytest.mark.parametrize(
        "verbose",
        [
            pytest.param(False, id="normal"),
            pytest.param(True, id="verbose", marks=skipif_ocs_version("<5.1")),
        ],
    )
    @skipif_external_mode
    @runs_on_provider
    @polarion_id("OCS-6237")
    def test_get_health(self, verbose):
        output = self.odf_cli_runner.run_get_health(verbose=verbose)
        log.info(f"=== ODF GET HEALTH OUTPUT (verbose={verbose}) ===")
        log.info(f"STDOUT:\n{output.stdout.decode()}")
        log.info(f"STDERR:\n{output.stderr.decode()}")
        if version.get_semantic_ocs_version_from_config() >= version.VERSION_4_23:
            self.validate_mon_pods(output)
            self.validate_mon_quorum_and_health(output)
            self.validate_osd_pods(output)
            self.validate_running_pods(output)
            self.validate_pg_status(output)
            self.validate_mgr_pods(output)
            self.validate_cluster_capacity(output)
            self.validate_node_pressure(output)
            self.validate_noobaa(output)
            validate_cr_table(output)
            if verbose:
                self.validate_verbose_health_details(output)
        else:
            self.validate_mon_pods_legacy(output)
            self.validate_mon_quorum_and_health_legacy(output)
            self.validate_osd_pods_legacy(output)
            self.validate_running_pods_legacy(output)
            self.validate_pg_status_legacy(output)
            self.validate_mgr_pods_legacy(output)

    @skipif_external_mode
    @runs_on_provider
    @polarion_id("OCS-6238")
    def test_get_mon_endpoint(self):
        result = self.odf_cli_runner.run_get_mon_endpoint()
        output = result.stdout.decode().strip()
        assert output, "Mon endpoint not found in output"
        # Validate the format of the mon endpoint output
        # Supports both IPv4 (ip:port) and IPv6 ([ip]:port) formats
        ipv4_ep = r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}:\d+"
        ipv6_ep = r"\[[0-9a-fA-F:]+\]:\d+"
        endpoint_pattern = rf"^(({ipv4_ep}|{ipv6_ep}),?)+$"
        assert re.match(
            endpoint_pattern, output
        ), f"Invalid mon endpoint format: {output}"

        # Get the number of monitor pods
        mon_pods = get_mon_pods()
        expected_mon_count = len(mon_pods)

        # Split endpoints — handle both IPv4 (a.b.c.d:port,) and
        # IPv6 ([addr]:port,) by splitting on the pattern "],"|","
        endpoints = re.split(r"(?<=\d),", output.strip())
        assert (
            len(endpoints) == expected_mon_count
        ), f"Expected {expected_mon_count} mon endpoints, but found {len(endpoints)}"

        # Validate each endpoint
        for endpoint in endpoints:
            if endpoint.startswith("["):
                # IPv6 format: [addr]:port
                addr_str, port_str = endpoint.rsplit(":", 1)
                addr_str = addr_str.strip("[]")
                ipaddress.IPv6Address(addr_str)
            else:
                # IPv4 format: addr:port
                addr_str, port_str = endpoint.rsplit(":", 1)
                ipaddress.IPv4Address(addr_str)
            assert (
                1 <= int(port_str) <= 65535
            ), f"Invalid port number in endpoint: {endpoint}"

    def validate_mon_pods(self, output):
        stdout = output.stdout.decode()
        mon_status = re.search(
            r"(\d+) mon pods running on (\d+) different nodes",
            stdout,
        )
        assert mon_status, "Mon distribution status not found in output"
        pod_count, node_count = int(mon_status.group(1)), int(mon_status.group(2))
        assert pod_count >= 3, f"Expected at least 3 mon pods, found {pod_count}"
        assert (
            node_count >= 3
        ), f"Mon pods should be on at least 3 different nodes, found {node_count}"

    def validate_mon_quorum_and_health(self, output):
        stdout = output.stdout.decode()
        health_ok = "HEALTH_OK" in stdout
        assert health_ok, "Ceph health is not OK"

    def validate_osd_pods(self, output):
        stdout = output.stdout.decode()
        osd_status = re.search(
            r"(\d+) osd pods running on (\d+) different nodes",
            stdout,
        )
        assert osd_status, "OSD distribution status not found in output"
        pod_count, node_count = int(osd_status.group(1)), int(osd_status.group(2))
        assert pod_count >= 3, f"Expected at least 3 OSD pods, found {pod_count}"
        assert (
            node_count >= 3
        ), f"OSD pods should be on at least 3 different nodes, found {node_count}"

    def validate_running_pods(self, output):
        stdout = output.stdout.decode()
        pods_status = re.search(
            r"All (\d+) pods are Running/Succeeded",
            stdout,
        )
        assert pods_status, "Running pods status not found in output"
        pod_count = int(pods_status.group(1))
        assert pod_count > 0, f"Expected positive pod count, found {pod_count}"
        log.info(f"Found {pod_count} running or succeeded pods")

    def validate_pg_status(self, output):
        stdout = output.stdout.decode()
        pg_status = re.search(
            r"(\d+) PGs in healthy state",
            stdout,
        )
        assert pg_status, "PG status not found in output"
        pg_count = int(pg_status.group(1))
        assert pg_count > 0, f"Expected positive PG count, found {pg_count}"

    def validate_mgr_pods(self, output):
        stdout = output.stdout.decode()
        mgr_status = re.search(
            r"(\d+) mgr pod\(s\) running",
            stdout,
        )
        assert mgr_status, "MGR status not found in output"
        mgr_count = int(mgr_status.group(1))
        assert mgr_count >= 1, f"Expected at least 1 MGR pod, found {mgr_count}"
        log.info(f"Found {mgr_count} running MGR pods")

    def validate_cluster_capacity(self, output):
        stdout = output.stdout.decode()
        capacity_match = re.search(
            r"Cluster capacity [\d.]+% used",
            stdout,
        )
        assert capacity_match, "Cluster capacity not found in output"

    def validate_node_pressure(self, output):
        stdout = output.stdout.decode()
        assert (
            "[OK] Node Resource Pressure [OK]" in stdout
        ), "Node resource pressure check did not pass"

    def validate_noobaa(self, output):
        stdout = output.stdout.decode()
        if "NooBaa Health" not in stdout:
            log.info("NooBaa not present in health output, skipping validation")
            return
        assert "[OK] NooBaa Health [OK]" in stdout, "NooBaa health check did not pass"

    # Legacy validators for odf-cli < 4.23
    def validate_mon_pods_legacy(self, output):
        mon_pods = [
            line
            for line in output.stdout.decode().split("\n")
            if "rook-ceph-mon-" in line
        ]
        assert (
            len(mon_pods) >= 3
        ), f"Expected at least 3 mon pods, found {len(mon_pods)}"
        nodes = set()
        for pod in mon_pods:
            assert "Running" in pod, f"Mon pod not in Running state: {pod}"
            node = pod.split()[-1]
            nodes.add(node)
        assert (
            len(nodes) >= 3
        ), f"Mon pods should be on at least 3 different nodes, found {len(nodes)}"

    def validate_mon_quorum_and_health_legacy(self, output):
        health_ok = "Info: HEALTH_OK" in output.stderr.decode()
        assert health_ok, "Ceph health is not OK"

    def validate_osd_pods_legacy(self, output):
        osd_pods = [
            line
            for line in output.stdout.decode().split("\n")
            if "rook-ceph-osd-" in line
            and "prepare" not in line
            and "key-rotation" not in line
        ]
        assert (
            len(osd_pods) >= 3
        ), f"Expected at least 3 OSD pods, found {len(osd_pods)}"
        nodes = set()
        for pod in osd_pods:
            assert "Running" in pod, f"OSD pod not in Running state: {pod}"
            node = pod.split()[-1]
            nodes.add(node)
        assert (
            len(nodes) >= 3
        ), f"OSD pods should be on at least 3 different nodes, found {len(nodes)}"

    def validate_running_pods_legacy(self, output):
        pod_lines = output.stdout.decode().strip().split("\n")
        running_pods = [
            line
            for line in pod_lines
            if "\tRunning\t" in line or "\tSucceeded\t" in line
        ]

        assert running_pods, "No running or succeeded pods found in output"

        for pod in running_pods:
            pod_name, status, namespace, node = pod.split("\t")
            assert status in [
                "Running",
                "Succeeded",
            ], f"Pod {pod_name} not in Running or Succeeded state: {status}"

        log.info(f"Found {len(running_pods)} running or succeeded pods")

    def validate_pg_status_legacy(self, output):
        pg_status = re.search(
            r"Info: Checking placement group status\nInfo:\s+PgState: (.*?), PgCount: (\d+)",
            output.stderr.decode(),
        )
        assert pg_status, "Placement group status not found in output"
        pg_state, pg_count = pg_status.groups()
        assert (
            pg_state == "active+clean"
        ), f"Expected PG state to be 'active+clean', found '{pg_state}'"
        assert int(pg_count) > 0, f"Expected positive PG count, found {pg_count}"

    def validate_mgr_pods_legacy(self, output):
        mgr_pods = [
            line
            for line in output.stdout.decode().split("\n")
            if "rook-ceph-mgr-" in line
        ]
        assert mgr_pods, "No MGR pods found in output"

        for pod in mgr_pods:
            assert "Running" in pod, f"MGR pod not in Running state: {pod}"
        nodes = set(pod.split()[-1] for pod in mgr_pods)

        log.info(f"Found {len(mgr_pods)} running MGR pods on {len(nodes)} nodes")

        mgr_section = re.search(
            r"Info: Checking if at least one mgr pod is running\n(.*?)$",
            output.stderr.decode(),
            re.DOTALL,
        )
        if mgr_section:
            log.info("MGR pod check found in stderr")
        else:
            log.warning("MGR pod check not found in stderr")

    def validate_verbose_health_details(self, output):
        """Validate verbose health output has expected sections with Status values.

        Checks that required health sections are present and each has a non-empty
        Status line. Optional sections are skipped if absent.

        Args:
            output: CompletedProcess object from run_get_health(verbose=True)

        Raises:
            AssertionError: If validation fails
        """
        stdout = output.stdout.decode()

        required_sections = [
            "Ceph Cluster Health",
            "PG Status",
            "Cluster Capacity",
            "Mon Distribution",
            "OSD Distribution",
            "Pods Status",
            "MGR Status",
            "Node Resource Pressure",
        ]

        optional_sections = [
            "Network MTU Config",
            "NooBaa Health",
        ]

        for section in required_sections:
            self._assert_section_has_status(stdout, section)

        for section in optional_sections:
            pattern = rf"^\[(?:OK|!!)\]\s+{re.escape(section)}"
            if re.search(pattern, stdout, re.MULTILINE):
                self._assert_section_has_status(stdout, section)

    def _assert_section_has_status(self, output_text, section_name):
        """Assert that a health section has a non-empty Status value."""
        pattern = rf"^\[(?:OK|!!)\]\s+{re.escape(section_name)}"
        match = re.search(pattern, output_text, re.MULTILINE)
        assert match, f"Health section '{section_name}' not found"

        search_from = match.end()
        next_match = re.search(
            r"^\[(?:OK|!!)\]\s+|^========", output_text[search_from:], re.MULTILINE
        )
        end = search_from + next_match.start() if next_match else len(output_text)

        section_text = output_text[match.start() : end]
        status_match = re.search(r"^\s*Status:\s*(\S.*)$", section_text, re.MULTILINE)
        assert status_match, f"Status line not found in '{section_name}'"

        status_value = status_match.group(1).strip()
        assert len(status_value) > 0, f"Empty status in '{section_name}'"

        if section_name in (
            "Cluster Capacity",
            "Mon Distribution",
            "OSD Distribution",
            "MGR Status",
            "Node Resource Pressure",
            "NooBaa Health",
        ):
            items_match = re.search(
                r"^[ \t]*Items:[ \t]*\n[ \t]*-[ \t]*\S.*$", section_text, re.MULTILINE
            )
            assert items_match, f"Verbose Items block missing in '{section_name}'"
