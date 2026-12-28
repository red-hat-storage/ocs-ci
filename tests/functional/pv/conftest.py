import json
import logging
import uuid

import pytest

from ocs_ci.ocs import constants
from ocs_ci.framework import config
from ocs_ci.helpers import helpers
from ocs_ci.ocs.cluster import (
    adjust_active_mds_count_storagecluster,
    get_active_mds_count_cephfilesystem,
    get_mds_counts,
)
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources import storage_cluster
from ocs_ci.ocs.resources.pvc import PVC
from ocs_ci.ocs.ui.page_objects.volume_attributes_class import (
    VolumeAttributesClassPage,
)
from ocs_ci.utility import templating, version
from ocs_ci.utility.utils import TimeoutSampler, ceph_health_check, exec_cmd

log = logging.getLogger(__name__)


@pytest.fixture
def test_resources_cleanup(request):
    """
    Track dynamically created pods, PVCs, and snapshots and delete them during
    teardown. If any resource fails to delete (leaving leftovers on the cluster),
    the teardown fails loudly instead of silently passing.

    Returns:
        dict: buckets ``{"pods": [], "pvcs": [], "snapshots": []}`` for the test
            to append the resource objects it creates.

    """
    resources = {"pods": [], "pvcs": [], "snapshots": []}

    def resource_teardown():
        log.info("Cleaning up test pods, PVCs, and snapshots")
        cleanup_errors = (CommandFailed, TimeoutError, TimeoutExpiredError)
        leftovers = []

        # Delete in dependency order: pods first (they hold the PVCs), then PVCs,
        # then snapshots.
        for kind in ("pods", "pvcs", "snapshots"):
            for obj in resources[kind]:
                name = getattr(obj, "name", "unknown")
                try:
                    obj.delete()
                except cleanup_errors as ex:
                    log.error(f"Failed to delete {kind[:-1]} {name}: {ex}")
                    leftovers.append(f"{kind[:-1]}/{name}")
                except Exception as ex:
                    log.exception(f"Unexpected error deleting {kind[:-1]} {name}: {ex}")
                    leftovers.append(f"{kind[:-1]}/{name}")

        assert not leftovers, (
            "Teardown failed to delete resources; cluster may have leftovers: "
            f"{', '.join(leftovers)}"
        )

    request.addfinalizer(resource_teardown)
    return resources


@pytest.fixture(scope="class")
def two_active_mds(request):
    """Ensures two active MDS daemons and restores the original count."""
    original = get_active_mds_count_cephfilesystem()

    def active_count():
        return get_mds_counts()[0]

    def restore():
        if original < 2:
            # Patch the StorageCluster spec directly. The adjust helper skips
            # the patch when CephFilesystem still reports the original count,
            # which leaves a persisted request of 2 after a failed scale-up.
            sc = storage_cluster.get_storage_cluster(
                namespace=config.ENV_DATA["cluster_namespace"]
            )
            sc.patch(
                resource_name=sc.get()["items"][0]["metadata"]["name"],
                params=json.dumps(
                    {
                        "spec": {
                            "managedResources": {
                                "cephFilesystems": {"activeMetadataServers": original}
                            }
                        }
                    }
                ),
                format_type="merge",
            )
            TimeoutSampler(300, 10, active_count).wait_for_func_value(original)
        ceph_health_check()

    request.addfinalizer(restore)
    if original < 2:
        log.info(f"Scaling active MDS count from {original} to 2")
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
            VolumeAttributesClassPage().create_vac(manifest)
        else:
            helpers.apply_manifest(manifest)
        helpers.assert_vac(name, parameters, driver)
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


@pytest.fixture
def rbd_storageclass_with_image_features_factory(request):
    """
    Factory that creates a copy of the default RBD StorageClass with the given
    ``imageFeatures``. The default StorageClass is not changed.

    Returns:
        function: ``factory(image_features)`` that returns the created
            StorageClass OCS object, deleted on teardown.

    """

    def factory(image_features):
        """
        Args:
            image_features (str): Comma separated RBD image features, for
                example ``layering,deep-flatten``

        Returns:
            OCS: The created StorageClass

        """
        sc_name = helpers.create_unique_resource_name("features", "sc")

        def delete_storageclass():
            # The StorageClass may not exist if its creation failed
            OCP(kind=constants.STORAGECLASS).exec_oc_cmd(
                f"delete {constants.STORAGECLASS} {sc_name} --ignore-not-found",
                out_yaml_format=False,
            )

        request.addfinalizer(delete_storageclass)
        default_sc = helpers.default_storage_class(constants.CEPHBLOCKPOOL)
        default_sc_data = OCP(kind=constants.STORAGECLASS).get(
            resource_name=default_sc.name
        )
        sc_data = {
            "apiVersion": "storage.k8s.io/v1",
            "kind": constants.STORAGECLASS,
            "metadata": {"name": sc_name},
            "provisioner": default_sc_data["provisioner"],
            "parameters": {
                **default_sc_data["parameters"],
                "imageFeatures": image_features,
            },
            "reclaimPolicy": default_sc_data["reclaimPolicy"],
            "allowVolumeExpansion": default_sc_data.get("allowVolumeExpansion", True),
            "volumeBindingMode": default_sc_data["volumeBindingMode"],
        }
        return helpers.create_resource(**sc_data)

    return factory


def pytest_collection_modifyitems(items):
    """
    Skip tests in a directory based on conditions

    Args:
        items: list of collected tests

    """
    ocs_version = version.get_semantic_ocs_version_from_config()

    if config.ENV_DATA["platform"].lower() in constants.MANAGED_SERVICE_PLATFORMS:
        for item in items.copy():
            if "functional/pv/pvc_snapshot" in str(item.fspath) and (
                ocs_version < version.VERSION_4_11
            ):
                log.debug(
                    f"Test {item} is removed from the collected items. PVC snapshot is not supported on"
                    f" {config.ENV_DATA['platform'].lower()} with ODF < 4.11 due to the bug 2069367"
                )
                items.remove(item)
