import logging
import shlex

from ocs_ci.framework import config
from ocs_ci.framework.testlib import (
    MCGTest,
    mcg,
    polarion_id,
    red_squad,
    tier2,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import Pod

logger = logging.getLogger(__name__)

# Substring that identifies the hardened MCG image across all of its pods
MCG_CORE_IMAGE_SUBSTRING = "mcg-core-rhel9"

# The vendored librdkafka tree whose build leftovers were dropped by the hardening
LIBRDKAFKA_DIR = (
    "/root/node_modules/noobaa-core/node_modules/node-rdkafka/deps/librdkafka"
)

# Non-essential tools the image hardening (RHSTOR-9530) removed from the image
FORBIDDEN_BINARIES = [
    "npm",
    "strace",
    "wget",
    "nc",
    "oc",
    "kubectl",
    "tar",
]
# librdkafka build leftovers (the C source and example programs used only to
# compile the native Kafka addon at build time)
FORBIDDEN_ARTIFACT_DIRS = [
    f"{LIBRDKAFKA_DIR}/src",
    f"{LIBRDKAFKA_DIR}/examples",
]
# The application-packaging archive left in /tmp after extraction
NVA_TAR_GLOB = "/tmp/noobaa-NVA.tar*"

# Essential tools and paths that must survive the hardening
REQUIRED_BINARIES = [
    "bash",
    "sh",
    "node",
    "cat",
    "grep",
    "awk",
    "sed",
    "date",
    "mv",
    "rm",
    "cp",
    "mkdir",
    "chmod",
    "touch",
    "ls",
    "find",
    "kill",
    "sleep",
    "base64",
    "openssl",
]
REQUIRED_PATHS = [
    "/usr/sbin/rsyslogd",
    "/usr/sbin/logrotate",
    "/usr/local/bin/node",
    "/root/node_modules/noobaa-core/build/Release",
]


def get_mcg_core_image_containers():
    """
    Discover every (pod, container) that runs the MCG core image, rather than
    relying on a hardcoded pod/container list, so the check stays correct as the
    deployment changes.

    Returns:
        list: List of (Pod, container_name) tuples

    """
    pod_ocp = OCP(kind=constants.POD, namespace=config.ENV_DATA["cluster_namespace"])
    containers = []
    for pod_data in pod_ocp.get()["items"]:
        # Skip pods we cannot exec into (e.g. completed or failed replicas)
        if pod_data.get("status", {}).get("phase") != constants.STATUS_RUNNING:
            continue
        pod_obj = Pod(**pod_data)
        for container in pod_data["spec"]["containers"]:
            if MCG_CORE_IMAGE_SUBSTRING in container["image"]:
                containers.append((pod_obj, container["name"]))
    return containers


def run_shell_script_on_container(pod, container, script):
    """
    Run a bash script inside a specific container and return its raw output

    Args:
        pod (Pod): The pod to run the script in
        container (str): The container name
        script (str): The bash script to run

    Returns:
        str: The raw stdout of the script

    """
    return pod.exec_cmd_on_pod(
        f"bash -c {shlex.quote(script)}",
        container_name=container,
        out_yaml_format=False,
    )


@red_squad
@mcg
class TestMCGImageHardening(MCGTest):
    """
    Verify the MCG core image security hardening (RHSTOR-9530)
    """

    @tier2
    @polarion_id("OCS-8472")
    def test_mcg_image_hardening(self):
        """
        Verify the mcg-core image hardening removed the non-essential tools
        while keeping the essential ones, on every running container that uses
        the image:

        1. Discover every (pod, container) running the mcg-core image
        2. Verify the forbidden binaries and build artifacts are absent in
           every container
        3. Verify the required binaries and paths are present in every container
        """
        # 1. Discover every (pod, container) running the mcg-core image
        mcg_core_containers = get_mcg_core_image_containers()
        assert (
            mcg_core_containers
        ), f"No container running the {MCG_CORE_IMAGE_SUBSTRING} image was found"
        checked = [f"{pod.name}/{container}" for pod, container in mcg_core_containers]
        logger.info(f"Verifying image hardening on containers: {checked}")

        # 2. Verify the forbidden binaries and build artifacts are absent
        forbidden_binaries = " ".join(FORBIDDEN_BINARIES)
        forbidden_dirs = " ".join(FORBIDDEN_ARTIFACT_DIRS)
        # A trailing "true" keeps the script's exit code 0 so a clean result
        # (nothing found) is not mistaken for a command failure
        forbidden_script = (
            f'for b in {forbidden_binaries}; do command -v "$b" >/dev/null 2>&1 '
            f'&& echo "binary:$b"; done; '
            f'for a in {forbidden_dirs}; do [ -e "$a" ] && echo "artifact:$a"; done; '
            f"if ls {NVA_TAR_GLOB} >/dev/null 2>&1; then "
            f'echo "artifact:{NVA_TAR_GLOB}"; fi; '
            f"true"
        )
        forbidden_findings = {}
        for pod, container in mcg_core_containers:
            output = run_shell_script_on_container(pod, container, forbidden_script)
            if output.strip():
                forbidden_findings[f"{pod.name}/{container}"] = output.split()
        assert (
            not forbidden_findings
        ), f"Found tools/artifacts that should have been removed: {forbidden_findings}"

        # 3. Verify the required binaries and paths are present in every container
        required_binaries = " ".join(REQUIRED_BINARIES)
        required_paths = " ".join(REQUIRED_PATHS)
        required_script = (
            f'for b in {required_binaries}; do command -v "$b" >/dev/null 2>&1 '
            f'|| echo "binary:$b"; done; '
            f'for p in {required_paths}; do [ -e "$p" ] || echo "path:$p"; done; '
            f"true"
        )
        missing_essentials = {}
        for pod, container in mcg_core_containers:
            output = run_shell_script_on_container(pod, container, required_script)
            if output.strip():
                missing_essentials[f"{pod.name}/{container}"] = output.split()
        assert (
            not missing_essentials
        ), f"Essential tools/paths are missing after hardening: {missing_essentials}"

        logger.info("MCG image hardening verified on all containers")
