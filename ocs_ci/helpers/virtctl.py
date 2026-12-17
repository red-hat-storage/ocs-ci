import logging
import os

import pexpect

from ocs_ci.framework import config

# from ocs_ci.ocs import constants
from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.helpers.github import get_asset_from_github
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed
from ocs_ci.ocs.ocp import OCP
from ocs_ci.utility.utils import TimeoutSampler, exec_cmd

logger = logging.getLogger(__name__)


def get_virtctl_tool():
    """
    Download and install virtctl tool.

    """
    try:
        virtctl_version = exec_cmd("virtctl version -c", silent=True)
    except (CommandFailed, FileNotFoundError):
        logger.info("virtctl tool is not available, installing it")
        try:
            cnv_obj = CNVInstaller()
            cnv_obj.download_and_extract_virtctl_binary()
            virtctl_version = exec_cmd("virtctl version -c", silent=True)
        except Exception as err:
            logger.info(
                f"Downloading or extracting virtctl binary from OCP Cluster failed: {err}. "
                "Falling back to download it from upstream github repo."
            )
            virtctl_release_tag = config.ENV_DATA.get("virtctl_release_tag", "latest")
            get_asset_from_github(
                name="virtctl",
                owner_repo=config.ENV_DATA.get("virtctl_owner_repo"),
                release_tag=virtctl_release_tag,
            )
            virtctl_version = exec_cmd("virtctl version -c", silent=True)
    logger.info(f"virtctl tool is available: {virtctl_version.stdout.decode('utf-8')}")


def login_to_vm_console(vm_name, namespace, vm_username, vm_password):
    """
    Spawn a virtctl console session and log in to the VM.

    Handles two cases:
    - Fresh session: console shows ``login:`` prompt → send username/password.
    - Already-logged-in session: console shows shell prompt directly.

    Args:
        vm_name (str): Name of the VirtualMachine.
        namespace (str): Namespace the VM lives in.
        vm_username (str): OS username.
        vm_password (str): OS password.

    Returns:
        pexpect.spawn: The open pexpect child process, already at a shell
        prompt and ready to receive commands.

    Raises:
        pexpect.exceptions.TIMEOUT: If login fails. The console session
        is automatically closed before the exception propagates.
    """
    virtctl_console_cmd = f"virtctl console {vm_name} --namespace {namespace}"
    logger.info(f"Launching: {virtctl_console_cmd}")

    env = os.environ.copy()
    kubeconfig = config.RUN.get("kubeconfig")
    if kubeconfig:
        env["KUBECONFIG"] = kubeconfig

    child = pexpect.spawn(
        virtctl_console_cmd,
        env=env,
        encoding="utf-8",
        timeout=120,
    )

    try:
        # Wait for the "Press Ctrl" banner confirming the console is connected
        child.expect(r"Press Ctrl", timeout=60)
        # Send a newline to nudge the console past any deprecation warnings or
        # buffered output before the login/shell prompt appears
        child.sendline("")

        # The console may already be at a shell prompt (prior session still
        # active) or at a login: prompt — handle both.
        index = child.expect([r"\]\$\s*", r"[Ll]ogin:\s*"], timeout=120)
        if index == 0:
            logger.info("Shell prompt detected directly — already logged in")
        else:
            logger.info("Login prompt detected — sending username")
            child.sendline(vm_username)

            child.expect(r"[Pp]assword:", timeout=60)
            logger.info("Password prompt detected — sending password")
            child.sendline(vm_password)

            child.expect(r"\]\$\s*", timeout=120)
            logger.info("Shell prompt detected — logged in successfully")

        return child

    except Exception:
        # Login failed - close the console session before propagating
        logger.warning(f"Login to VM '{vm_name}' failed - closing console session")
        child.close()
        raise


def calculate_vm_file_md5sum(child, test_file, test_data=None):
    """
    Write optional data into a file inside a VM console session, then return
    the md5 of that file.

    Args:
        child (pexpect.spawn): An open, logged-in pexpect console session.
        test_file (str): Absolute path of the file to checksum inside the VM.
        test_data (str | None): String content to write into the file before
            checksumming.  Pass ``None`` (default) to checksum without writing.

    Returns:
        str: The md5 hex digest of the file, or ``None`` if the output could
        not be parsed.
    """
    shell_prompt = r"\]\$\s"
    filename = test_file.split("/")[-1]

    if test_data is not None:
        child.sendline(f"echo '{test_data}' > {test_file}")
        child.expect(shell_prompt, timeout=30)
        logger.info(f"Test data written to '{test_file}' inside the VM")
    else:
        # Check the file is present on the cloned disk by listing the
        # parent directory and confirming the filename appears in the output.
        parent_dir = "/".join(test_file.split("/")[:-1]) or "/"
        logger.info(f"Checking for '{filename}' in '{parent_dir}' via ls...")
        child.sendline(f"ls {parent_dir}")
        child.expect(shell_prompt, timeout=30)
        ls_output = child.before
        logger.info(f"ls output: {ls_output.strip()}")
        assert filename in ls_output, (
            f"Expected file '{test_file}' not found on cloned VM — "
            f"'ls {parent_dir}' output:\n{ls_output.strip()}"
        )
        logger.info(f"Confirmed '{filename}' is present on the cloned disk")

    # Run md5sum
    child.sendline(f"md5sum {test_file}")
    child.expect(shell_prompt, timeout=30)

    md5sum_output = None
    for line in child.before.splitlines():
        line = line.strip()
        # A valid md5sum line: 32 hex chars followed by whitespace + filename
        if line and not line.startswith("md5sum") and len(line.split()) >= 2:
            candidate = line.split()[0]
            if len(candidate) == 32 and all(
                c in "0123456789abcdefABCDEF" for c in candidate
            ):
                md5sum_output = candidate
                break

    if md5sum_output is None:
        logger.warning(f"Could not parse md5sum from output:\n{child.before}")
    else:
        logger.info(f"Parsed md5sum checksum: {md5sum_output}")
    return md5sum_output


def wait_for_vmi_agent_connected(vm_name, namespace, timeout=1200):
    """
    Wait until the VMI exists in the cluster and its ``AgentConnected``
    condition is ``True``.

    Args:
        vm_name (str): Name of the VirtualMachineInstance (same as the VM).
        namespace (str): Namespace the VMI lives in.
        timeout (int): Maximum seconds to wait across both phases
            (default 1200 = 20 minutes).

    Raises:
        ocs_ci.ocs.exceptions.TimeoutExpiredError: If the VMI does not
            appear or AgentConnected does not become True within *timeout*.
    """
    vmi_ocp = OCP(kind=constants.VIRTUAL_MACHINE_INSTANCE, namespace=namespace)

    logger.info(
        f"Waiting for VMI '{vm_name}' to appear in cluster "
        f"(namespace '{namespace}', timeout {timeout}s)..."
    )
    for vmi_data in TimeoutSampler(
        timeout=timeout,
        sleep=10,
        func=vmi_ocp.get,
        resource_name=vm_name,
        dont_raise=True,
        silent=True,
    ):
        if vmi_data:
            logger.info(f"VMI '{vm_name}' found in cluster")
            break

    logger.info(
        f"Waiting for AgentConnected on VMI '{vm_name}' "
        f"(namespace '{namespace}')..."
    )
    for vmi_data in TimeoutSampler(
        timeout=timeout,
        sleep=30,
        func=vmi_ocp.get,
        resource_name=vm_name,
        dont_raise=True,
        silent=True,
    ):
        if vmi_data:
            conditions = vmi_data.get("status", {}).get("conditions") or []
            for cond in conditions:
                if (
                    cond.get("type") == "AgentConnected"
                    and cond.get("status") == "True"
                ):
                    logger.info(
                        f"AgentConnected=True on VMI '{vm_name}' — "
                        "guest OS is fully booted and ready"
                    )
                    return
