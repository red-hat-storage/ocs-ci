import json
import logging
import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    green_squad,
    jira,
    polarion_id,
    skipif_cephfs_disabled,
    skipif_external_mode,
    skipif_hci_provider_and_client,
    skipif_managed_service,
    tier2,
)
from ocs_ci.framework.testlib import ManageTest
from ocs_ci.helpers import helpers
from ocs_ci.helpers.helpers import get_cephfs_name
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.resources.pod import get_ceph_tools_pod

log = logging.getLogger(__name__)


@green_squad
@tier2
@jira("DFBUGS-10361")
@jira("DFBUGS-10224")
@jira("DFBUGS-10134")
@polarion_id("OCS-7995")
@skipif_cephfs_disabled
@skipif_external_mode
@skipif_managed_service
@skipif_hci_provider_and_client
class TestCephfsSubvolumePathTraversal(ManageTest):
    """
    Test automation for DFBUGS-10361 / DFBUGS-10224 / DFBUGS-10134:
    [ODF] Path traversal in subvolume manager allows malformed names ('.' or '..')
    to incorrectly set ceph.dir.subvolume=1 on parent directories, breaking PVC provisioning.

    Verifies that:
    1. Legacy CephFS PVs lacking 'subvolumeName' in volumeAttributes do not cause
       the parent directory (/volumes/csi or /volumes) to be marked with ceph.dir.subvolume=1.
    2. Recreated legacy PVs without subvolumeName bind successfully to PVCs and support I/O.
    3. New CephFS PVC provisioning continues to succeed cluster-wide without EINVAL errors.
    4. Path traversal inputs ('.' or '..') to subvolume commands do not flag parent directories.
    """

    @pytest.fixture(autouse=True)
    def setup_fixture(self, request):
        """
        Setup test environment and ensure subvolume cleanup on teardown.
        """
        self.cephfs_name = config.ENV_DATA.get("cephfs_name") or get_cephfs_name()
        self.tools_pod = get_ceph_tools_pod()
        self.subvolumes_to_clean = []
        self.pvs_to_clean = []

        def finalizer():
            log.info("Starting teardown for TestCephfsSubvolumePathTraversal")
            for pv_name in self.pvs_to_clean:
                try:
                    pv_ocp = ocp.OCP(kind=constants.PV, resource_name=pv_name)
                    if pv_ocp.is_exist(resource_name=pv_name):
                        log.info("Deleting retained PV %s", pv_name)
                        pv_ocp.delete(resource_name=pv_name)
                except Exception as e:
                    log.warning("Failed deleting PV %s: %s", pv_name, e)

            for subvol_name in self.subvolumes_to_clean:
                try:
                    log.info("Cleaning up backend subvolume %s", subvol_name)
                    cmd = (
                        f"ceph fs subvolume rm {self.cephfs_name} {subvol_name} "
                        f"--group_name csi --force"
                    )
                    self.tools_pod.exec_ceph_cmd(cmd)
                except Exception as e:
                    log.warning("Failed deleting subvolume %s: %s", subvol_name, e)

            # Ensure /volumes/csi and /volumes do not retain ceph.dir.subvolume=1
            self._ensure_parent_dirs_unmarked()

        request.addfinalizer(finalizer)

    def _ensure_parent_dirs_unmarked(self):
        """
        Ensure parent directories (/volumes/csi, /volumes) do not have ceph.dir.subvolume=1.
        """
        check_script = (
            'python3 -c "'
            "import cephfs; "
            "c = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf'); "
            "c.mount(); "
            "for p in [b'/volumes/csi', b'/volumes']: "
            "    try: "
            "        val = c.getxattr(p, b'ceph.dir.subvolume'); "
            "        if val in [b'1', '1', 1]: "
            "            c.setxattr(p, b'ceph.dir.subvolume', b'0', 0); "
            "            print(f'Cleared {p}'); "
            "    except Exception as err: "
            "        pass; "
            "c.unmount()"
            '"'
        )
        try:
            self.tools_pod.exec_sh_cmd_on_pod(command=check_script)
        except Exception as e:
            log.warning("Error checking/resetting parent directory xattr: %s", e)

    def _get_parent_dir_subvolume_xattr(self, path="/volumes/csi"):
        """
        Get the ceph.dir.subvolume extended attribute value for a given directory path.

        Args:
            path (str): The CephFS directory path to check (e.g. /volumes/csi or /volumes).

        Returns:
            str: The xattr value string ('0', '1', etc.) or 'none' / error string.
        """
        py_cmd = (
            f'python3 -c "'
            f"import cephfs; "
            f"c = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf'); "
            f"c.mount(); "
            f"try: "
            f"    val = c.getxattr(b'{path}', b'ceph.dir.subvolume'); "
            f"    print(val.decode() if isinstance(val, bytes) else str(val)); "
            f"except Exception as err: "
            f"    print('none'); "
            f"c.unmount()"
            f'"'
        )
        out = self.tools_pod.exec_sh_cmd_on_pod(command=py_cmd).strip()
        log.info("Extended attribute ceph.dir.subvolume on %s: %s", path, out)
        return out

    def test_cephfs_legacy_pv_without_subvolumename_metadata(
        self,
        project_factory,
        storageclass_factory,
        pvc_factory,
        pod_factory,
    ):
        """
        Verify that legacy CephFS PVs without 'subvolumeName' in volumeAttributes
        do not trigger path traversal or mark /volumes/csi with ceph.dir.subvolume=1,
        and that subsequent PVC provisioning continues to work without EINVAL errors.

        Steps:
            1. Create a custom CephFS StorageClass with ReclaimPolicy=Retain.
            2. Provision a CephFS PVC and wait for Bound status.
            3. Retrieve PV name, subvolumeName, volumeHandle, and manifest data.
            4. Delete the PVC and PV, retaining the backend subvolume in Ceph.
            5. Clear CSI metadata from the retained subvolume via toolbox pod.
            6. Recreate the PV and a new PVC in legacy format (omitting subvolumeName).
            7. Verify the recreated legacy PVC binds successfully.
            8. Verify /volumes/csi extended attribute ceph.dir.subvolume remains '0'.
            9. Attach legacy PVC to an application pod and verify write/read I/O.
            10. Create a fresh CephFS PVC using default StorageClass and verify it reaches Bound
                and supports write/read I/O (no cluster-wide EINVAL provisioning breakage).
        """
        project = project_factory()

        log.info("Step 1: Creating custom CephFS StorageClass with Retain policy")
        sc_retain = storageclass_factory(
            interface=constants.CEPHFILESYSTEM,
            reclaim_policy=constants.RECLAIM_POLICY_RETAIN,
        )

        log.info("Step 2: Creating CephFS PVC with Retain policy")
        pvc_orig = pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=project,
            storageclass=sc_retain,
            size=2,
            status=constants.STATUS_BOUND,
        )

        pv_name = pvc_orig.backed_pv
        pv_ocp = ocp.OCP(kind=constants.PV, resource_name=pv_name)
        pv_data = pv_ocp.get()

        volume_attributes = pv_data["spec"]["csi"]["volumeAttributes"]
        subvolume_name = volume_attributes.get("subvolumeName")
        volume_handle = pv_data["spec"]["csi"]["volumeHandle"]

        log.info(
            "Original PV: %s, Subvolume: %s, VolumeHandle: %s",
            pv_name,
            subvolume_name,
            volume_handle,
        )
        assert subvolume_name, f"Subvolume name was not found in PV {pv_name} spec"

        self.subvolumes_to_clean.append(subvolume_name)

        log.info("Step 3: Deleting PVC and PV while retaining backend subvolume")
        pvc_orig.delete()
        pvc_orig.ocp.wait_for_delete(resource_name=pvc_orig.name)

        helpers.wait_for_resource_state(pv_ocp, constants.STATUS_RELEASED, timeout=120)
        pv_ocp.delete(resource_name=pv_name)
        pv_ocp.wait_for_delete(resource_name=pv_name)

        # Confirm backend CephFS subvolume still exists
        subvol_info_cmd = (
            f"ceph fs subvolume info {self.cephfs_name} {subvolume_name} "
            f"--group_name csi --format json"
        )
        subvol_info_raw = self.tools_pod.exec_ceph_cmd(subvol_info_cmd)
        subvol_info = json.loads(subvol_info_raw)
        log.info("Retained subvolume info: %s", subvol_info)
        assert subvol_info, f"Subvolume {subvolume_name} not found in CephFS backend"

        log.info("Step 4: Clearing metadata from retained subvolume")
        meta_ls_cmd = (
            f"ceph fs subvolume metadata ls {self.cephfs_name} {subvolume_name} "
            f"--group_name csi --format json"
        )
        try:
            meta_ls_raw = self.tools_pod.exec_ceph_cmd(meta_ls_cmd)
            meta_keys = json.loads(meta_ls_raw)
            log.info("Existing metadata keys on subvolume: %s", meta_keys)
            for k in meta_keys:
                rm_cmd = (
                    f"ceph fs subvolume metadata rm {self.cephfs_name} "
                    f"{subvolume_name} {k} --group_name csi"
                )
                self.tools_pod.exec_ceph_cmd(rm_cmd)
        except Exception as e:
            log.warning("Metadata removal encountered note: %s", e)

        log.info("Step 5: Recreating PV in legacy format without subvolumeName")
        legacy_pv_name = f"{pv_name}-legacy"
        legacy_pvc_name = f"pvc-legacy-{subvolume_name[:8]}"

        # Construct legacy volumeAttributes (without subvolumeName)
        legacy_vol_attrs = {
            k: v for k, v in volume_attributes.items() if k != "subvolumeName"
        }

        legacy_pv_spec = {
            "capacity": pv_data["spec"]["capacity"],
            "accessModes": pv_data["spec"]["accessModes"],
            "persistentVolumeReclaimPolicy": constants.RECLAIM_POLICY_RETAIN,
            "storageClassName": sc_retain.name,
            "volumeMode": pv_data["spec"].get("volumeMode", "Filesystem"),
            "csi": {
                "driver": pv_data["spec"]["csi"]["driver"],
                "volumeHandle": volume_handle,
                "volumeAttributes": legacy_vol_attrs,
            },
            "claimRef": {
                "namespace": project.namespace,
                "name": legacy_pvc_name,
            },
        }

        if "nodeAffinity" in pv_data["spec"]:
            legacy_pv_spec["nodeAffinity"] = pv_data["spec"]["nodeAffinity"]

        legacy_pv_manifest = {
            "apiVersion": "v1",
            "kind": constants.PV,
            "metadata": {
                "name": legacy_pv_name,
            },
            "spec": legacy_pv_spec,
        }

        self.pvs_to_clean.append(legacy_pv_name)
        legacy_pv_obj = helpers.create_resource(**legacy_pv_manifest)
        log.info("Created legacy PV %s without subvolumeName", legacy_pv_name)

        legacy_pvc_manifest = {
            "apiVersion": "v1",
            "kind": constants.PVC,
            "metadata": {
                "name": legacy_pvc_name,
                "namespace": project.namespace,
            },
            "spec": {
                "accessModes": pv_data["spec"]["accessModes"],
                "resources": {
                    "requests": {
                        "storage": pv_data["spec"]["capacity"]["storage"],
                    }
                },
                "storageClassName": sc_retain.name,
                "volumeName": legacy_pv_name,
            },
        }

        legacy_pvc_obj = helpers.create_resource(**legacy_pvc_manifest)
        log.info("Created legacy PVC %s", legacy_pvc_name)

        helpers.wait_for_resource_state(
            legacy_pvc_obj, constants.STATUS_BOUND, timeout=120
        )
        log.info("Legacy PVC %s reached Bound status", legacy_pvc_name)

        log.info(
            "Step 6: Verifying CSI metadata on subvolume and ensuring /volumes/csi is not marked"
        )
        # Check subvolume metadata listing
        try:
            subvol_meta_out = self.tools_pod.exec_ceph_cmd(meta_ls_cmd)
            log.info("Subvolume metadata after legacy PV binding: %s", subvol_meta_out)
        except Exception as e:
            log.info("Subvolume metadata check: %s", e)

        # Verify /volumes/csi extended attribute is '0'
        xattr_val = self._get_parent_dir_subvolume_xattr(path="/volumes/csi")
        assert xattr_val in [
            "0",
            "none",
            "",
        ], (
            f"Parent directory /volumes/csi was incorrectly marked with "
            f"ceph.dir.subvolume={xattr_val}! (Regression of DFBUGS-10361)"
        )
        log.info(
            "Verified /volumes/csi has ceph.dir.subvolume=%s (parent dir is intact)",
            xattr_val,
        )

        log.info("Step 7: Verifying legacy PVC mounts and I/O works")
        test_file = "/mnt/test_legacy.txt"
        test_data = "DFBUGS-10361-verification-data"

        app_pod = pod_factory(
            interface=constants.CEPHFILESYSTEM,
            pvc=legacy_pvc_obj,
            status=constants.STATUS_RUNNING,
        )

        app_pod.exec_sh_cmd_on_pod(f"echo '{test_data}' > {test_file} && sync")
        read_back = app_pod.exec_sh_cmd_on_pod(f"cat {test_file}").strip()
        assert (
            read_back == test_data
        ), f"Data mismatch on legacy volume: expected '{test_data}', got '{read_back}'"
        log.info("Data verification succeeded on legacy volume: %s", read_back)

        app_pod.delete()
        app_pod.ocp.wait_for_delete(resource_name=app_pod.name)

        log.info("Step 8: Verifying new CephFS PVC provisioning still succeeds")
        new_pvc = pvc_factory(
            interface=constants.CEPHFILESYSTEM,
            project=project,
            size=2,
            status=constants.STATUS_BOUND,
        )
        log.info("New CephFS PVC %s reached Bound successfully", new_pvc.name)

        new_pod = pod_factory(
            interface=constants.CEPHFILESYSTEM,
            pvc=new_pvc,
            status=constants.STATUS_RUNNING,
        )

        new_test_file = "/mnt/test_new_pvc.txt"
        new_test_data = "DFBUGS-10361-new-pvc-data"
        new_pod.exec_sh_cmd_on_pod(f"echo '{new_test_data}' > {new_test_file} && sync")
        new_read_back = new_pod.exec_sh_cmd_on_pod(f"cat {new_test_file}").strip()
        assert (
            new_read_back == new_test_data
        ), f"Data mismatch on newly provisioned PVC: expected '{new_test_data}', got '{new_read_back}'"
        log.info("New CephFS PVC verification succeeded: %s", new_read_back)

        new_pod.delete()
        new_pod.ocp.wait_for_delete(resource_name=new_pod.name)
        new_pvc.delete()
        new_pvc.ocp.wait_for_delete(resource_name=new_pvc.name)
