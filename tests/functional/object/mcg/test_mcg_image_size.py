"""
Tests for the slimmed MCG core image shipped from ODF 5.1 (RHSTOR-9572).

The change is build-only, so the questions under test are whether the image
actually shrank and whether the cleanup removed anything the runtime needs.
"""

import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    red_squad,
    runs_on_provider,
    skipif_ocs_version,
    tier1,
)
from ocs_ci.helpers import mcg_image_helpers as image_helpers
from ocs_ci.ocs import constants
from ocs_ci.ocs.resources.mcg import MCG

logger = logging.getLogger(__name__)


@mcg
@red_squad
@runs_on_provider
@skipif_ocs_version("<5.1")
class TestMCGImageSize:
    """
    Verify the MCG core image is smaller than it was in ODF 5.0, that the
    artifacts RHSTOR-9572 removed are gone, and that nothing the runtime needs
    went with them.
    """

    @pytest.fixture(scope="class")
    def mcg_core_containers(self):
        """
        Returns:
            list: (Pod, container name) for every container on the MCG core image

        """
        containers, excluded = MCG.get_mcg_core_image_containers()
        assert containers, (
            "No running container uses an image whose name contains "
            f"'{constants.MCG_CORE_IMAGE_NAME_SUBSTRING}'; nothing to inspect"
        )
        assert (
            not excluded
        ), f"Active mcg-core containers that could not be inspected: {excluded}"
        return containers

    @tier1
    @pytest.mark.polarion_id("OCS-8476")
    def test_mcg_core_image_size_reduced(self):
        """
        Verify the MCG core image is at least MCG_CORE_MIN_SIZE_REDUCTION_PCT
        smaller than the ODF 5.0 baseline and within its absolute size limit.

        The size is read from node .status.images, which is what the container
        runtime unpacked onto the node. That needs no registry credentials, so
        this runs in any job.
        """
        image_size = image_helpers.get_mcg_core_image_size()
        assert image_size, (
            "No node reports an image whose name contains "
            f"'{constants.MCG_CORE_IMAGE_NAME}', so its size cannot be read"
        )

        baseline = constants.MCG_CORE_ODF50_IMAGE_SIZE_BYTES
        reduction_pct = (1 - image_size / baseline) * 100
        logger.info(
            "MCG core image %s is %d bytes (%.1f MiB); ODF 5.0 baseline %d bytes "
            "(%.1f MiB); reduction %.2f%%",
            image_helpers.get_mcg_core_image(),
            image_size,
            image_size / 1024**2,
            baseline,
            baseline / 1024**2,
            reduction_pct,
        )

        assert image_size <= constants.MCG_CORE_MAX_IMAGE_SIZE_BYTES, (
            f"MCG core image is {image_size} bytes "
            f"({image_size / 1024**3:.2f} GiB), over the limit of "
            f"{constants.MCG_CORE_MAX_IMAGE_SIZE_BYTES} bytes "
            f"({constants.MCG_CORE_MAX_IMAGE_SIZE_BYTES / 1024**3:.2f} GiB)"
        )
        assert reduction_pct >= constants.MCG_CORE_MIN_SIZE_REDUCTION_PCT, (
            f"MCG core image shrank by only {reduction_pct:.2f}% against the "
            f"ODF 5.0 baseline of {baseline} bytes, expected at least "
            f"{constants.MCG_CORE_MIN_SIZE_REDUCTION_PCT}%"
        )

    @tier1
    @pytest.mark.polarion_id("OCS-8477")
    def test_mcg_core_image_contents(self, mcg_core_containers):
        """
        Verify the slimming removed what it was meant to and kept what the
        runtime needs.

        Removed: the build leftovers and debug tools listed in RHSTOR-9572, plus
        an open search for build artifacts anywhere else.
        Kept: the required commands and native add-ons.

        Every check runs before the assertion so one run reports everything that
        is wrong, not just the first problem found.

        Paths in KNOWN_LEFTOVERS_DFBUGS_13253 are excluded while that bug is
        open.
        """
        checked_paths = [
            path
            for path in image_helpers.REMOVED_PATHS
            if path not in image_helpers.KNOWN_LEFTOVERS_DFBUGS_13253
        ]
        logger.info(
            "Checking %d removed paths, skipping %d tracked by DFBUGS-13253",
            len(checked_paths),
            len(image_helpers.KNOWN_LEFTOVERS_DFBUGS_13253),
        )

        problems = []
        for pod_obj, container_name in mcg_core_containers:
            name = f"{pod_obj.name}/{container_name}"

            still_present = image_helpers.probe_paths(
                pod_obj, container_name, checked_paths
            )
            if still_present:
                problems.append(f"{name}: removed paths still present {still_present}")

            artifacts = [
                path
                for path in image_helpers.find_build_artifacts(pod_obj, container_name)
                if not any(
                    known in path
                    for known in image_helpers.KNOWN_LEFTOVER_DIRS_DFBUGS_13253
                )
            ]
            if artifacts:
                problems.append(f"{name}: unexpected build artifacts {artifacts}")

            missing_binaries = image_helpers.get_missing_binaries(
                pod_obj, container_name
            )
            if missing_binaries:
                problems.append(f"{name}: missing commands {missing_binaries}")

            addons = pod_obj.exec_cmd_on_pod(
                command=f"sh -c 'ls {image_helpers.NATIVE_ADDON_DIR}/*.node | wc -l'",
                container_name=container_name,
                out_yaml_format=False,
            )
            if not addons.strip().isdigit() or int(addons.strip()) < 1:
                problems.append(
                    f"{name}: no compiled .node add-on in "
                    f"{image_helpers.NATIVE_ADDON_DIR}"
                )

            loaded = pod_obj.exec_cmd_on_pod(
                command=(
                    f'node -e \'require("{image_helpers.NODE_RDKAFKA_REQUIRE_PATH}"); '
                    'console.log("rdkafka-ok")\''
                ),
                container_name=container_name,
                out_yaml_format=False,
            )
            if "rdkafka-ok" not in loaded:
                problems.append(f"{name}: node-rdkafka failed to load: {loaded}")

        loader_errors = image_helpers.get_loader_errors_in_logs()
        if loader_errors:
            problems.append(f"loader errors in MCG pod logs: {loader_errors}")

        restarted = {
            name: count
            for name, count in image_helpers.get_mcg_container_restart_counts().items()
            if count
        }
        if restarted:
            problems.append(f"MCG containers on the core image restarted: {restarted}")

        assert not problems, f"MCG core image content checks failed: {problems}"
