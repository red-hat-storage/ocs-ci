import logging
import shlex

from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    polarion_id,
    red_squad,
    skipif_ocs_version,
    tier2,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.exceptions import CommandFailed
from ocs_ci.ocs.resources.mcg import MCG

logger = logging.getLogger(__name__)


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


def build_image_hardening_verification_script():
    """
    Build a single bash script that verifies the image hardening, running every
    check in one exec per container to avoid multiple oc exec round-trips.

    The script prints one finding per line, each tagged with a category prefix
    so the caller can tell what went wrong (a clean container prints nothing):

    - ``layout:<dir>`` - the librdkafka tree is missing. This is a positive
      control: the tree must exist for "src/examples are gone" to mean the
      hardening pruned them rather than the whole subtree having moved, in which
      case the artifact-absence checks would pass while verifying nothing.
    - ``forbidden_binary:<bin>`` - a tool that should have been removed is still
      on PATH.
    - ``forbidden_artifact:<path>`` - a build leftover / archive that should have
      been removed is still present.
    - ``missing_binary:<bin>`` - an essential tool is missing.
    - ``missing_path:<path>`` - an essential path is missing.

    Returns:
        str: the bash script

    """
    forbidden_binaries = " ".join(constants.MCG_CORE_HARDENING_FORBIDDEN_BINARIES)
    forbidden_dirs = " ".join(constants.MCG_CORE_HARDENING_FORBIDDEN_ARTIFACT_DIRS)
    required_binaries = " ".join(constants.MCG_CORE_HARDENING_REQUIRED_BINARIES)
    required_paths = " ".join(constants.MCG_CORE_HARDENING_REQUIRED_PATHS)
    librdkafka_dir = constants.MCG_CORE_IMAGE_LIBRDKAFKA_DIR
    nva_tar_glob = constants.MCG_CORE_HARDENING_NVA_TAR_GLOB
    # "type -P" is used instead of "command -v" so shell builtins/functions/
    # aliases (e.g. kill) cannot satisfy the check vacuously - it only matches a
    # real executable on PATH. For the forbidden loop it also means a builtin
    # cannot mask a removed binary.
    # NVA_TAR_GLOB note: a missing archive is indistinguishable from the
    # packaging step having renamed it, so this only guards the exact name.
    return (
        # positive control: the librdkafka tree must exist, otherwise the
        # artifact-absence checks below would pass while verifying nothing
        f'[ -e {shlex.quote(librdkafka_dir)} ] || echo "layout:{librdkafka_dir}"; '
        f'for b in {forbidden_binaries}; do type -P "$b" >/dev/null 2>&1 '
        f'&& echo "forbidden_binary:$b"; done; '
        f'for a in {forbidden_dirs}; do [ -e "$a" ] && echo "forbidden_artifact:$a"; done; '
        f"if ls {nva_tar_glob} >/dev/null 2>&1; then "
        f'echo "forbidden_artifact:{nva_tar_glob}"; fi; '
        f'for b in {required_binaries}; do type -P "$b" >/dev/null 2>&1 '
        f'|| echo "missing_binary:$b"; done; '
        f'for p in {required_paths}; do [ -e "$p" ] || echo "missing_path:$p"; done; '
        # keep the exit code 0 so a clean result is not mistaken for a failure
        f"true"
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
        Verify the mcg-core image hardening removed the non-essential tools and
        build leftovers while keeping the essential ones, on every running
        container that uses the image:

        1. Discover every running (pod, container) on the mcg-core image -
           including the deliberately not-ready standby core - and confirm the
           discovered set covers every expected component
        2. In a single exec per container, check that the forbidden
           tools/artifacts are absent and the essential tools/paths are present
        3. Report every problem found across all containers in one assertion, so
           an essential tool that was removed is never masked by an unrelated
           leftover or by aborting early, and a container that was discovered but
           could not be checked is named rather than silently skipped
        """
        # 1. Discover every running (pod, container) on the mcg-core image. The
        #    discovery includes not-ready-but-running containers (e.g. the
        #    standby noobaa-core), so every replica on the image is inspected.
        mcg_core_containers = MCG.get_mcg_core_image_containers()
        assert mcg_core_containers, (
            "No running container on the "
            f"'{constants.MCG_CORE_IMAGE_NAME_SUBSTRING}' image was found"
        )

        # Fail loudly on partial coverage: if a restart leaves a whole component
        # down, we must not quietly verify a subset and pass
        discovered_pods = {pod.name for pod, _ in mcg_core_containers}
        missing_components = [
            component
            for component in constants.MCG_CORE_IMAGE_EXPECTED_POD_COMPONENTS
            if not any(component in pod_name for pod_name in discovered_pods)
        ]
        assert not missing_components, (
            "MCG core image containers were not found for all expected "
            f"components; missing {missing_components}. Discovered pods: "
            f"{sorted(discovered_pods)}. A whole component may be down "
            "(e.g. mid rolling update)."
        )

        checked = [f"{pod.name}/{container}" for pod, container in mcg_core_containers]
        logger.info(f"Verifying image hardening on containers: {checked}")

        # 2. Run every check in a single exec per container and collect findings.
        #    A container can die between discovery and exec; catch that so it is
        #    reported as unchecked rather than crashing the run with a traceback.
        script = build_image_hardening_verification_script()
        problems = {}
        unchecked = {}
        for pod, container in mcg_core_containers:
            name = f"{pod.name}/{container}"
            try:
                output = run_shell_script_on_container(pod, container, script)
            except CommandFailed as ex:
                unchecked[name] = str(ex)
                continue
            findings = output.split()
            if findings:
                problems[name] = findings

        # 3. Report everything in one assertion so no category is masked and no
        #    discovered container is skipped silently
        assert not problems and not unchecked, (
            "MCG image hardening verification failed.\n"
            "Findings per container (forbidden_binary/forbidden_artifact = "
            "should have been removed; missing_binary/missing_path = essential "
            "and must remain; layout = librdkafka tree missing, image layout "
            f"changed, update the test): {problems}\n"
            "Discovered containers that could not be checked (exec failed): "
            f"{unchecked}"
        )

        logger.info("MCG image hardening verified on all containers")
