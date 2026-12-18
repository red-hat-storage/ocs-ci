import logging

import pytest
import yaml

from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.resources.ocs import OCS
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.framework.pytest_customization.marks import green_squad, polarion_id
from ocs_ci.framework.testlib import (
    skipif_ocs_version,
    skipif_ocp_version,
    ManageTest,
    tier3,
)
from ocs_ci.helpers import helpers
from ocs_ci.utility import templating
from ocs_ci.utility.utils import TimeoutSampler

log = logging.getLogger(__name__)

PVC_COUNT = 3
PVC_SIZE = 5
VGS_LABEL_KEY = "app"
VGS_LABEL_VALUE = "vgs-test"

# Short timeout: we expect the VGS to never become ready (its class does not
# exist), so there is no point waiting the full happy-path duration before the
# negative assertion succeeds.
NOT_READY_TIMEOUT = 60


@green_squad
@tier3
@skipif_ocs_version("<4.23")
@skipif_ocp_version("<4.23")
@polarion_id("OCS-8466")
class TestVolumeGroupSnapshotNonexistentClass(ManageTest):
    """
    Negative test to verify VolumeGroupSnapshot behavior when it references a
    non-existent (dummy) VolumeGroupSnapshotClass.

    The source PVCs exist and are correctly labeled, so the missing
    VolumeGroupSnapshotClass is the only reason the snapshot cannot succeed.
    """

    @pytest.fixture(autouse=True)
    def setup(
        self,
        project_factory,
        teardown_factory,
    ):
        """
        Set up resources for the negative VolumeGroupSnapshot test.

        Creates a project with multiple labeled, bound PVCs that the VGS
        selector matches, so that the only failure cause is the non-existent
        VolumeGroupSnapshotClass.
        """
        self.teardown_factory = teardown_factory

        self.project_obj = project_factory()
        self.namespace = self.project_obj.namespace

        sc_name = constants.CEPHFILESYSTEM_SC

        self.pvc_objs = []
        for _ in range(PVC_COUNT):
            pvc_obj = helpers.create_pvc(
                sc_name=sc_name,
                namespace=self.namespace,
                size=f"{PVC_SIZE}Gi",
                access_mode=constants.ACCESS_MODE_RWO,
            )
            helpers.wait_for_resource_state(pvc_obj, constants.STATUS_BOUND, timeout=90)
            pvc_obj.reload()
            teardown_factory(pvc_obj)
            self.pvc_objs.append(pvc_obj)

        pvc_ocp = ocp.OCP(kind=constants.PVC, namespace=self.namespace)
        for pvc_obj in self.pvc_objs:
            pvc_ocp.exec_oc_cmd(
                f"label pvc {pvc_obj.name} {VGS_LABEL_KEY}={VGS_LABEL_VALUE}"
            )

        yield

    def test_vgs_nonexistent_class(self, teardown_factory):
        """
        Test VolumeGroupSnapshot referencing a non-existent (dummy)
        VolumeGroupSnapshotClass:

        1. Build a dummy VolumeGroupSnapshotClass name and confirm it does not
           exist
        2. Create a VolumeGroupSnapshot that references the dummy class
        3. Verify the VGS object is created (admitted by the API)
        4. Verify the VGS never becomes ready (READYTOUSE is false, never true)
        5. Verify no individual VolumeSnapshots are created
        6. Verify no VolumeGroupSnapshotContent is created for the VGS

        """
        dummy_class = helpers.create_unique_resource_name("nonexistent", "vgsclass")

        log.info(
            f"Verifying dummy VolumeGroupSnapshotClass {dummy_class} does not exist"
        )
        vgsc_ocp = ocp.OCP(kind=constants.VOLUMEGROUPSNAPSHOTCLASS)
        assert not vgsc_ocp.is_exist(
            resource_name=dummy_class
        ), f"VolumeGroupSnapshotClass {dummy_class} unexpectedly exists"

        log.info(
            f"Creating VolumeGroupSnapshot referencing non-existent "
            f"VolumeGroupSnapshotClass {dummy_class}"
        )
        vgs_data = templating.load_yaml(constants.CSI_VOLUMEGROUPSNAPSHOT_YAML)
        vgs_name = helpers.create_unique_resource_name("test", "vgs")
        vgs_data["metadata"]["name"] = vgs_name
        vgs_data["metadata"]["namespace"] = self.namespace
        vgs_data["spec"]["volumeGroupSnapshotClassName"] = dummy_class
        vgs_data["spec"]["source"]["selector"]["matchLabels"] = {
            VGS_LABEL_KEY: VGS_LABEL_VALUE,
        }
        vgs_obj = OCS(**vgs_data)
        vgs_obj.create(do_reload=True)
        teardown_factory(vgs_obj)

        vgs_ocp = ocp.OCP(kind=constants.VOLUMEGROUPSNAPSHOT, namespace=self.namespace)

        log.info(f"Verifying VolumeGroupSnapshot {vgs_name} was created")
        assert vgs_ocp.is_exist(
            resource_name=vgs_name
        ), f"VolumeGroupSnapshot {vgs_name} was not created"

        log.info(
            f"Verifying VolumeGroupSnapshot {vgs_name} never becomes ready "
            f"(references non-existent class {dummy_class})"
        )
        with pytest.raises(TimeoutExpiredError):
            vgs_ocp.wait_for_resource(
                condition="true",
                resource_name=vgs_name,
                column=constants.STATUS_READYTOUSE,
                timeout=NOT_READY_TIMEOUT,
                sleep=5,
            )

        ready_to_use = vgs_ocp.get_resource(vgs_name, constants.STATUS_READYTOUSE)
        log.info(
            f"VolumeGroupSnapshot {vgs_name} {constants.STATUS_READYTOUSE}="
            f"{ready_to_use!r}"
        )
        assert (
            ready_to_use != "true"
        ), f"VolumeGroupSnapshot {vgs_name} unexpectedly became ready"

        vgs_yaml = vgs_obj.get()
        log.info(
            f"VolumeGroupSnapshot {vgs_name} YAML:\n"
            f"{yaml.safe_dump(vgs_yaml, default_flow_style=False)}"
        )
        log.info(f"VolumeGroupSnapshot status: {vgs_yaml.get('status')}")

        log.info(
            f"Verifying VolumeGroupSnapshot {vgs_name} reports the expected "
            f"missing-class error referencing {dummy_class}"
        )
        expected_substrings = [
            "failed to get group snapshot class",
            dummy_class,
            "not found",
        ]
        last_message = ""
        try:
            for status in TimeoutSampler(
                timeout=NOT_READY_TIMEOUT,
                sleep=5,
                func=lambda: vgs_obj.get().get("status") or {},
            ):
                last_message = (status.get("error") or {}).get("message", "")
                if all(sub in last_message for sub in expected_substrings):
                    log.info(
                        f"VolumeGroupSnapshot {vgs_name} reported expected error: "
                        f"{last_message!r}"
                    )
                    break
        except TimeoutExpiredError:
            pytest.fail(
                f"VolumeGroupSnapshot {vgs_name} did not report the expected "
                f"missing-class error for {dummy_class}. "
                f"Last status.error.message: {last_message!r}"
            )

        log.info("Verifying no individual VolumeSnapshots were created")
        snap_ocp = ocp.OCP(kind=constants.VOLUMESNAPSHOT, namespace=self.namespace)
        snapshots = snap_ocp.get().get("items", [])
        snap_names = [snap.get("metadata", {}).get("name") for snap in snapshots]
        assert (
            len(snapshots) == 0
        ), f"Expected 0 VolumeSnapshots, found {len(snapshots)}: {snap_names}"

        log.info("Verifying no VolumeGroupSnapshotContent was created for the VGS")
        vgsc_content_ocp = ocp.OCP(kind=constants.VOLUMEGROUPSNAPSHOTCONTENT)
        vgs_contents = [
            item
            for item in vgsc_content_ocp.get().get("items", [])
            if (
                item.get("spec", {}).get("volumeGroupSnapshotRef", {}).get("name")
                == vgs_name
            )
        ]
        assert len(vgs_contents) == 0, (
            "VolumeGroupSnapshotContent should not be created when the "
            "VolumeGroupSnapshotClass does not exist"
        )

        log.info(
            "VolumeGroupSnapshot non-existent class negative test completed "
            "successfully"
        )
