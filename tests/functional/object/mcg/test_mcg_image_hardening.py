import logging
import shlex
import subprocess

from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    polarion_id,
    red_squad,
    skipif_ocs_version,
    tier2,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.resources.mcg import MCG
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

# Let a transiently non-running replica (e.g. mid rolling update) settle
DISCOVERY_TIMEOUT = 180
DISCOVERY_SLEEP = 15


def run_shell_script_on_container(pod, container, script):
    """
    Run a bash script in a container and return its raw stdout.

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


def build_image_hardening_verification_script():
    """
    Build one bash script that runs every hardening check in a single exec.

    It prints one finding per line, prefixed by category (a clean container
    prints nothing): ``forbidden_binary`` / ``forbidden_artifact`` (should be
    gone), ``missing_binary`` / ``missing_path`` (must remain), ``layout`` (the
    librdkafka tree is missing, so the artifact-absence checks can't be trusted).

    Returns:
        str: the bash script

    """
    forbidden_binaries = " ".join(constants.MCG_CORE_HARDENING_FORBIDDEN_BINARIES)
    forbidden_dirs = " ".join(constants.MCG_CORE_HARDENING_FORBIDDEN_ARTIFACT_DIRS)
    required_binaries = " ".join(constants.MCG_CORE_HARDENING_REQUIRED_BINARIES)
    required_paths = " ".join(constants.MCG_CORE_HARDENING_REQUIRED_PATHS)
    librdkafka_dir = constants.MCG_CORE_IMAGE_LIBRDKAFKA_DIR
    nva_tar_glob = constants.MCG_CORE_HARDENING_NVA_TAR_GLOB
    # "type -P" (not "command -v") so a builtin like kill can't pass vacuously
    return (
        # positive control: without the tree, the artifact checks verify nothing
        f'[ -e {shlex.quote(librdkafka_dir)} ] || echo "layout:{librdkafka_dir}"; '
        f'for b in {forbidden_binaries}; do type -P "$b" >/dev/null 2>&1 '
        f'&& echo "forbidden_binary:$b"; done; '
        f'for a in {forbidden_dirs}; do [ -e "$a" ] && echo "forbidden_artifact:$a"; done; '
        # a renamed archive would also pass this - it only guards the exact name
        f"if ls {nva_tar_glob} >/dev/null 2>&1; then "
        f'echo "forbidden_artifact:{nva_tar_glob}"; fi; '
        f'for b in {required_binaries}; do type -P "$b" >/dev/null 2>&1 '
        f'|| echo "missing_binary:$b"; done; '
        f'for p in {required_paths}; do [ -e "$p" ] || echo "missing_path:$p"; done; '
        f"true"  # keep exit code 0 so a clean result isn't read as a failure
    )


@red_squad
@mcg
@skipif_ocs_version("<5.1")
class TestMCGImageHardening(MCGTest):
    """
    Verify the MCG core image security hardening (RHSTOR-9530)
    """

    @tier2
    @polarion_id("OCS-8472")
    def test_mcg_image_hardening(self):
        """
        Verify the mcg-core image hardening on every container running the image:

        1. Discover the running containers (including the not-ready standby
           core), failing if an active replica can't be inspected or a whole
           component is missing
        2. Run the forbidden/required checks in one exec per container
        3. Report all findings (and any uncheckable container) in one assertion
        """
        # 1. Discover running containers, retrying so a transient non-running
        #    replica settles; "excluded" holds active replicas that stay
        #    non-running (Pending / waiting / crash-looping) - i.e. partial coverage
        mcg_core_containers, excluded = [], []
        try:
            for mcg_core_containers, excluded in TimeoutSampler(
                timeout=DISCOVERY_TIMEOUT,
                sleep=DISCOVERY_SLEEP,
                func=MCG.get_mcg_core_image_containers,
            ):
                if mcg_core_containers and not excluded:
                    break
        except TimeoutExpiredError:
            pass

        assert mcg_core_containers, (
            "No running container on the "
            f"'{constants.MCG_CORE_IMAGE_NAME_SUBSTRING}' image was found"
        )
        # Every active replica must be inspectable, or coverage is partial
        assert (
            not excluded
        ), f"Active mcg-core containers that could not be inspected: {excluded}"
        # Guard against a whole expected component being absent
        discovered_pods = {pod.name for pod, _ in mcg_core_containers}
        missing_components = [
            component
            for component in constants.MCG_CORE_IMAGE_EXPECTED_POD_COMPONENTS
            if not any(component in pod_name for pod_name in discovered_pods)
        ]
        assert not missing_components, (
            f"Missing expected mcg-core components {missing_components}; "
            f"discovered pods: {sorted(discovered_pods)}"
        )

        # 2. Run the checks per container. Catch exec failure/timeout so one bad
        #    container is recorded as unchecked instead of aborting the loop.
        checked = [f"{pod.name}/{container}" for pod, container in mcg_core_containers]
        logger.info(f"Verifying image hardening on containers: {checked}")
        script = build_image_hardening_verification_script()
        problems = {}
        unchecked = {}
        for pod, container in mcg_core_containers:
            name = f"{pod.name}/{container}"
            try:
                output = run_shell_script_on_container(pod, container, script)
            except (CommandFailed, subprocess.TimeoutExpired) as ex:
                unchecked[name] = str(ex)
                continue
            findings = output.split()
            if findings:
                problems[name] = findings

        # 3. Report all findings and any uncheckable container in one assertion
        assert not problems and not unchecked, (
            "MCG image hardening verification failed.\n"
            f"Findings: {problems}\nUnchecked containers: {unchecked}"
        )

        logger.info("MCG image hardening verified on all containers")
