"""
Tests for CephFS MDS export pinning applied through a VolumeAttributesClass.

RHSTOR-9488 - Enable CephFS subvolume pinning to specific MDS ranks.

The pin is verified from a "direct-mount" pod that runs libcephfs with admin
credentials, reading the ``ceph.dir.pin`` virtual xattr on the subvolume base
path (``/volumes/<group>/csi-vol-<uuid>``). The mounted ``<uuid>`` child does not
carry the pin.
"""

import logging
import os
import re
import time
import uuid
import pytest
import yaml

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    green_squad,
    polarion_id,
    skipif_cephfs_disabled,
    skipif_hci_client,
    skipif_managed_service,
    skipif_ocp_version,
    skipif_ocs_version,
    ui,
)
from ocs_ci.framework.testlib import ManageTest
from ocs_ci.helpers import helpers
from ocs_ci.ocs import constants
from ocs_ci.ocs.cluster import (
    adjust_active_mds_count_storagecluster,
    get_active_mds_count_cephfilesystem,
    get_mds_counts,
)
from ocs_ci.ocs.ocp import OCP, get_ocp_url
from ocs_ci.ocs.resources.pod import (
    get_ceph_tools_pod,
    get_cephfsplugin_provisioner_pods,
    get_pod_logs,
)
from ocs_ci.ocs.resources.pvc import PVC
from ocs_ci.ocs.ui.base_ui import BaseUI
from ocs_ci.utility import templating
from ocs_ci.utility.utils import TimeoutSampler, ceph_health_check, exec_cmd

logger = logging.getLogger(__name__)

VAC_CREATE_PATH = "/k8s/cluster/storage.k8s.io~v1~VolumeAttributesClass/~new"
SET_EDITOR_TEXT_JS = "window.monaco.editor.getModels()[0].setValue(arguments[0]);"


class VolumeAttributesClassUI(BaseUI):
    """
    Page object to create a VolumeAttributesClass from the OCP console
    YAML editor.
    """

    def create_vac(self, manifest):
        """
        Create a VolumeAttributesClass through the console "Create" YAML page.

        Args:
            manifest (dict): VolumeAttributesClass manifest to submit
        """
        name = manifest["metadata"]["name"]
        logger.info(f"Create VolumeAttributesClass {name} via the console YAML editor")
        self.driver.get(f"{get_ocp_url().strip()}{VAC_CREATE_PATH}")
        self.page_has_loaded()
        self.wait_for_element_to_be_present(self.vac_loc["vac_yaml_editor"], timeout=60)
        self.driver.execute_script(SET_EDITOR_TEXT_JS, yaml.safe_dump(manifest))
        self.take_screenshot("vac_yaml_filled")
        self.do_click(self.vac_loc["vac_create_button"])
        # a successful create redirects to the details page of the new resource
        self.wait_for_endswith_url(f".*{re.escape(name)}$")
        self.take_screenshot("vac_created")


def get_dir_pin(dm_pod, path):
    """Returns ceph.dir.pin (-1 when unset) for a CephFS-relative path."""
    return helpers.get_xattr(dm_pod, path, "ceph.dir.pin")


def wait_for_dir_pin(dm_pod, path, expected, timeout=180):
    """Waits until ceph.dir.pin of path equals expected."""
    TimeoutSampler(timeout, 10, get_dir_pin, dm_pod, path).wait_for_func_value(expected)


def assert_vac(name, parameters, driver=constants.CEPHFS_PROVISIONER):
    """Asserts that the VAC exists on the cluster with the expected content."""
    vac = OCP(kind=constants.VAC_KIND, api_version=constants.VAC_API_VERSION).get(
        resource_name=name
    )
    assert vac["driverName"] == driver, f"VAC {name} has driver {vac['driverName']}"
    assert vac["parameters"] == parameters, f"VAC {name} has {vac['parameters']}"


def wait_for_provisioner_log(pattern, identifiers, start_time, timeout=300):
    """Waits for a provisioner log line of this modification.

    A line counts only if it matches the regex pattern, was logged since
    start_time and mentions one of the identifiers (PVC name, PV name or volume
    uuid), so lines of earlier parametrized cases or other PVCs are ignored.

    Args:
        pattern (str): Regex the log line must match
        identifiers (list): Strings of which at least one must be in the line
        start_time (float): time.time() taken right before the modification
        timeout (int): Seconds to wait
    """

    def found():
        since = f"{int(time.time() - start_time) + 10}s"
        for prov_pod in get_cephfsplugin_provisioner_pods():
            output = get_pod_logs(
                prov_pod.name,
                namespace=config.ENV_DATA["cluster_namespace"],
                all_containers=True,
                since=since,
                grep=pattern,
                regex=True,
                case_senitive=True,
                first_match_only=False,
            )
            for line in (output or "").splitlines():
                if any(identifier in line for identifier in identifiers):
                    return True
        return False

    TimeoutSampler(timeout, 10, found).wait_for_func_value(True)


def get_pod_identity(pod_obj):
    """Returns (uid, total restart count) to prove a pod was not restarted."""
    data = pod_obj.get()
    restarts = sum(
        cs.get("restartCount", 0) for cs in data["status"].get("containerStatuses", [])
    )
    return data["metadata"]["uid"], restarts


@pytest.fixture(scope="class")
def two_active_mds(request):
    """Ensures two active MDS daemons and restores the original count."""
    original = get_active_mds_count_cephfilesystem()

    def active_count():
        return get_mds_counts()[0]

    def restore():
        if original < 2:
            adjust_active_mds_count_storagecluster(original)
            TimeoutSampler(300, 10, active_count).wait_for_func_value(original)
        ceph_health_check()

    request.addfinalizer(restore)
    if original < 2:
        logger.info(f"Scaling active MDS count from {original} to 2")
        adjust_active_mds_count_storagecluster(2)
        TimeoutSampler(300, 10, active_count).wait_for_func_value(2)
    return get_active_mds_count_cephfilesystem()


@pytest.fixture(scope="class")
def direct_mount_pod(request, two_active_mds):
    """Deploys the direct-mount pod used to read ceph.dir.pin."""
    dm_pod = helpers.create_direct_mount_pod()

    def teardown():
        dm_pod.delete()
        dm_pod.ocp.wait_for_delete(dm_pod.name)

    request.addfinalizer(teardown)
    helpers.wait_for_resource_state(dm_pod, constants.STATUS_RUNNING, timeout=420)
    helpers.wait_for_ceph_conf(dm_pod)
    return dm_pod


@pytest.fixture
def vac_factory(request):
    """Creates VolumeAttributesClasses (CLI or UI) and deletes them in teardown.

    Deletion does not wait, because a VAC stays protected until the PVCs that
    use it are removed by their own fixtures.
    """
    created = []

    def factory(
        parameters,
        tag="pin",
        driver=constants.CEPHFS_PROVISIONER,
        via_ui=False,
    ):
        """
        Args:
            parameters (dict): VAC parameters
            tag (str): Short label used in the generated name
            driver (str): CSI driver name of the VAC
            via_ui (bool): Create the VAC from the console instead of oc apply

        Returns:
            str: Name of the VAC
        """
        tag = "".join(c if c.isalnum() else "x" for c in str(tag).lower())
        name = f"{constants.VAC_NAME_PREFIX}-{tag}-{uuid.uuid4().hex[:6]}"
        manifest = helpers.build_vac_manifest(name, parameters, driver)
        created.append(name)
        if via_ui:
            VolumeAttributesClassUI().create_vac(manifest)
        else:
            helpers.apply_manifest(manifest)
        assert_vac(name, parameters, driver)
        return name

    def rank_vac(rank, via_ui=False):
        """Creates a VAC with mds-pin-export set to rank."""
        return factory(
            {constants.PIN_EXPORT_KEY: str(rank)}, tag=f"r{rank}", via_ui=via_ui
        )

    def finalizer():
        for name in created:
            exec_cmd(
                f"oc delete {constants.VAC_KIND.lower()} {name} --ignore-not-found --wait=false",
                ignore_error=True,
            )

    request.addfinalizer(finalizer)
    factory.rank_vac = rank_vac
    return factory


@pytest.fixture
def vac_pvc_factory(request, project_factory, teardown_factory):
    """Creates CephFS PVCs with an optional VAC set at creation time."""
    state = {"project": None, "unbound": []}

    def wait_bound(pvc_obj, timeout=180):
        """Waits for a PVC created with wait_bound=False and registers it."""
        helpers.wait_for_resource_state(
            pvc_obj, constants.STATUS_BOUND, timeout=timeout
        )
        pvc_obj.reload()
        state["unbound"].remove(pvc_obj)
        teardown_factory(pvc_obj)

    def factory(
        vac_name=None,
        access_mode=constants.ACCESS_MODE_RWX,
        size="5Gi",
        project=None,
        source=None,
        wait=True,
    ):
        """
        Args:
            vac_name (str): VAC to set in spec.volumeAttributesClassName
            access_mode (str): PVC access mode
            size (str): Requested size
            project (OCS): Project of the PVC (default: one shared per test)
            source (tuple): ("clone", pvc_name) or ("restore", snapshot_name)
            wait (bool): Wait for Bound. When False the caller must use
                factory.wait_bound() once the PVC is expected to bind.

        Returns:
            PVC: The created PVC
        """
        if project is None:
            state["project"] = state["project"] or project_factory()
            project = state["project"]
        sc_name = helpers.default_storage_class(constants.CEPHFILESYSTEM).name
        if source and source[0] == "clone":
            data = templating.load_yaml(constants.CSI_CEPHFS_PVC_CLONE_YAML)
            data["metadata"]["name"] = helpers.create_unique_resource_name(
                source[1], "clone"
            )
            data["spec"]["dataSource"]["name"] = source[1]
        elif source and source[0] == "restore":
            data = templating.load_yaml(constants.CSI_CEPHFS_PVC_RESTORE_YAML)
            data["metadata"]["name"] = helpers.create_unique_resource_name(
                source[1], "restore"
            )
            data["spec"]["dataSource"]["name"] = source[1]
        else:
            data = templating.load_yaml(constants.CSI_PVC_YAML)
            data["metadata"]["name"] = helpers.create_unique_resource_name(
                "vac-pin", "pvc"
            )
        data["metadata"]["namespace"] = project.namespace
        data["spec"]["storageClassName"] = sc_name
        data["spec"]["accessModes"] = [access_mode]
        data["spec"]["resources"]["requests"]["storage"] = size
        if vac_name:
            data["spec"]["volumeAttributesClassName"] = vac_name
        pvc_obj = PVC(**data)
        pvc_obj.create(do_reload=False)
        pvc_obj.interface = constants.CEPHFILESYSTEM
        pvc_obj.project = project
        pvc_obj.access_mode = access_mode
        state["unbound"].append(pvc_obj)
        if wait:
            wait_bound(pvc_obj)
        return pvc_obj

    def finalizer():
        # PVCs that never bound are not handled by teardown_factory
        for pvc_obj in state["unbound"]:
            exec_cmd(
                f"oc delete pvc {pvc_obj.name} -n {pvc_obj.namespace} "
                "--ignore-not-found --wait=false",
                ignore_error=True,
            )

    request.addfinalizer(finalizer)
    factory.wait_bound = wait_bound
    return factory


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------
@green_squad
@skipif_ocp_version("<4.21")
@skipif_ocs_version("<4.21")
@skipif_hci_client
@skipif_managed_service
@skipif_cephfs_disabled
class TestCephFSVACMDSPin(ManageTest):
    """Tests CephFS MDS export pinning through a VolumeAttributesClass."""

    def _verify_add_and_change_vac(
        self, dm_pod, vac_factory, vac_pvc_factory, pod_factory, via_ui
    ):
        """TS-02 flow shared by the CLI and the UI variants."""
        toolbox = get_ceph_tools_pod()
        method = "console UI" if via_ui else "oc apply"

        logger.test_step(f"Create VACs exporting rank 0 and rank 1 via {method}")
        vac_zero = vac_factory.rank_vac(0, via_ui=via_ui)
        vac_one = vac_factory.rank_vac(1, via_ui=via_ui)

        logger.test_step("Create a CephFS PVC with no VAC and attach a pod")
        pvc_obj = vac_pvc_factory()
        pod_obj = pod_factory(
            interface=constants.CEPHFILESYSTEM,
            pvc=pvc_obj,
            status=constants.STATUS_RUNNING,
        )
        base_path = helpers.get_subvolume_base_path(pvc_obj, toolbox)
        assert get_dir_pin(dm_pod, base_path) == -1, f"Unexpected pin on {base_path}"
        pod_identity = get_pod_identity(pod_obj)

        for index, (vac_name, rank) in enumerate(((vac_one, 1), (vac_zero, 0))):
            logger.test_step(f"Set VAC {vac_name} (rank {rank}) on PVC {pvc_obj.name}")
            helpers.patch_pvc_vac(pvc_obj, vac_name)
            helpers.wait_for_vac_applied(pvc_obj, vac_name)
            if index == 0:
                helpers.wait_for_pvc_event(pvc_obj, "VolumeModifySuccessful")
            wait_for_dir_pin(dm_pod, base_path, rank)
            assert (
                get_pod_identity(pod_obj) == pod_identity
            ), "Pod was restarted by the VAC change"

    @polarion_id("OCS-8491")
    def test_ts01_direct_mount_baseline_no_vac(self, direct_mount_pod, vac_pvc_factory):
        """TS-01: the direct-mount pod reads xattrs and an unpinned volume is -1."""
        toolbox = get_ceph_tools_pod()

        logger.test_step(
            "Read ceph.dir.pin of the CephFS root from the direct-mount pod"
        )
        logger.info(f"CephFS root ceph.dir.pin: {get_dir_pin(direct_mount_pod, '/')}")

        logger.test_step("Create a PVC with no VAC")
        pvc_obj = vac_pvc_factory()

        logger.test_step("Read ceph.dir.pin on the volume base path")
        base_path = helpers.get_subvolume_base_path(pvc_obj, toolbox)
        assert (
            get_dir_pin(direct_mount_pod, base_path) == -1
        ), f"Unpinned volume {base_path} is not -1"
        svg_path = os.path.dirname(base_path)
        assert (
            helpers.get_xattr(direct_mount_pod, svg_path, "ceph.dir.pin.distributed")
            == 1
        ), f"Subvolume group {svg_path} lacks the default distributed pin"

    @polarion_id("OCS-8492")
    def test_ts02_add_and_change_vac_cli(
        self, direct_mount_pod, vac_factory, vac_pvc_factory, pod_factory
    ):
        """TS-02 (CLI): add VAC rank 1 to an existing PVC, then change to rank 0."""
        self._verify_add_and_change_vac(
            direct_mount_pod, vac_factory, vac_pvc_factory, pod_factory, via_ui=False
        )

    @ui
    @polarion_id("OCS-8493")
    def test_ts02_add_and_change_vac_ui(
        self,
        setup_ui,
        direct_mount_pod,
        vac_factory,
        vac_pvc_factory,
        pod_factory,
    ):
        """TS-02 (UI): same flow as the CLI variant with VACs created in the console."""
        self._verify_add_and_change_vac(
            direct_mount_pod, vac_factory, vac_pvc_factory, pod_factory, via_ui=True
        )

    @polarion_id("OCS-8494")
    def test_ts03_pin_at_pvc_creation(
        self, direct_mount_pod, two_active_mds, vac_factory, vac_pvc_factory
    ):
        """TS-03: pin at PVC creation for RWX and RWO PVCs and several ranks."""
        toolbox = get_ceph_tools_pod()
        highest_rank = two_active_mds - 1
        ranks = sorted({0, 1, highest_rank})

        logger.test_step(f"Create VACs exporting ranks {ranks}")
        vacs = {rank: vac_factory.rank_vac(rank) for rank in ranks}

        for rank, vac_name in vacs.items():
            for access_mode in (constants.ACCESS_MODE_RWX, constants.ACCESS_MODE_RWO):
                logger.test_step(f"Create {access_mode} PVC with VAC for rank {rank}")
                pvc_obj = vac_pvc_factory(vac_name=vac_name, access_mode=access_mode)
                base_path, data_path = helpers.get_subvolume_paths(pvc_obj, toolbox)

                wait_for_dir_pin(direct_mount_pod, base_path, rank)
                assert get_dir_pin(direct_mount_pod, data_path) == -1, (
                    f"The pin must be on {base_path}, not on the mounted "
                    f"child {data_path}"
                )

    @polarion_id("OCS-8495")
    def test_ts04_runtime_repin_and_unpin(
        self, direct_mount_pod, vac_factory, vac_pvc_factory
    ):
        """TS-04: re-pin, unpin with -1, re-apply and share a VAC across PVCs."""
        toolbox = get_ceph_tools_pod()
        vac_zero = vac_factory.rank_vac(0)
        vac_one = vac_factory.rank_vac(1)
        vac_unpin = vac_factory.rank_vac(-1)

        logger.test_step("Create PVCs sharing one VAC (rank 1)")
        pvcs = [vac_pvc_factory(vac_name=vac_one) for _ in range(3)]
        paths = [helpers.get_subvolume_base_path(pvc, toolbox) for pvc in pvcs]
        for path in paths:
            wait_for_dir_pin(direct_mount_pod, path, 1)

        pvc_obj, base_path = pvcs[0], paths[0]
        for vac_name, expected in ((vac_one, 1), (vac_zero, 0), (vac_unpin, -1)):
            logger.test_step(f"Patch PVC {pvc_obj.name} to VAC {vac_name}")
            helpers.patch_pvc_vac(pvc_obj, vac_name)
            helpers.wait_for_vac_applied(pvc_obj, vac_name)
            wait_for_dir_pin(direct_mount_pod, base_path, expected)

        logger.test_step("Re-apply the same VAC and verify it is a no-op")
        helpers.patch_pvc_vac(pvc_obj, vac_unpin)
        time.sleep(30)
        status = helpers.get_pvc_status(pvc_obj)
        assert status.get("currentVolumeAttributesClassName") == vac_unpin
        assert not status.get("modifyVolumeStatus"), "Re-apply triggered a modify"
        assert get_dir_pin(direct_mount_pod, base_path) == -1

        logger.test_step("Change only one PVC of the shared VAC and verify the others")
        helpers.patch_pvc_vac(pvcs[1], vac_zero)
        helpers.wait_for_vac_applied(pvcs[1], vac_zero)
        wait_for_dir_pin(direct_mount_pod, paths[1], 0)
        assert get_dir_pin(direct_mount_pod, paths[2]) == 1, "Unrelated PVC changed"
        assert get_dir_pin(direct_mount_pod, paths[0]) == -1, "Unrelated PVC changed"

    @pytest.mark.parametrize(
        "parameters",
        [
            pytest.param(
                {constants.PIN_EXPORT_KEY: "-2"},
                id="negative-rank",
                marks=polarion_id("OCS-8502"),
            ),
            pytest.param(
                {constants.PIN_EXPORT_KEY: "abc"},
                id="non-integer",
                marks=polarion_id("OCS-8503"),
            ),
            pytest.param(
                {"mds-pin-unknown": "1"},
                id="unknown-key",
                marks=polarion_id("OCS-8504"),
            ),
            pytest.param(
                {constants.PIN_EXPORT_KEY: "1", constants.PIN_DISTRIBUTED_KEY: "true"},
                id="two-pin-keys",
                marks=polarion_id("OCS-8505"),
            ),
        ],
    )
    def test_ts05_invalid_parameters(
        self, direct_mount_pod, vac_factory, vac_pvc_factory, parameters
    ):
        """TS-05: invalid VAC parameters make the PVC Infeasible and change nothing."""
        toolbox = get_ceph_tools_pod()
        vac_valid = vac_factory.rank_vac(1)
        vac_recover = vac_factory.rank_vac(0)
        vac_invalid = vac_factory(parameters, tag="invalid")

        pvc_obj = vac_pvc_factory(vac_name=vac_valid)
        base_path = helpers.get_subvolume_base_path(pvc_obj, toolbox)
        wait_for_dir_pin(direct_mount_pod, base_path, 1)

        logger.test_step(f"Point the PVC to the invalid VAC {parameters}")
        modify_start = time.time()
        helpers.patch_pvc_vac(pvc_obj, vac_invalid)

        logger.test_step("Verify the PVC is Infeasible and the provisioner logs it")
        helpers.wait_for_modify_status(pvc_obj, "Infeasible", vac_invalid)
        wait_for_provisioner_log(
            "InvalidArgument",
            identifiers=[
                pvc_obj.name,
                pvc_obj.backed_pv,
                pvc_obj.get_cephfs_subvolume_name.replace("csi-vol-", ""),
            ],
            start_time=modify_start,
        )
        time.sleep(30)
        modify = helpers.get_pvc_status(pvc_obj).get("modifyVolumeStatus", {})
        assert modify.get("status") == "Infeasible", "Infeasible PVC was retried"
        assert (
            helpers.get_pvc_status(pvc_obj).get("currentVolumeAttributesClassName")
            == vac_valid
        )
        assert get_dir_pin(direct_mount_pod, base_path) == 1, "Pin changed on error"

        logger.test_step("Point the PVC to a valid VAC and verify recovery")
        helpers.patch_pvc_vac(pvc_obj, vac_recover)
        helpers.wait_for_vac_applied(pvc_obj, vac_recover)
        wait_for_dir_pin(direct_mount_pod, base_path, 0)
