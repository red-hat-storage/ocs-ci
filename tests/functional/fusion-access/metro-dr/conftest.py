import logging

import pytest

from ocs_ci.framework import config
from ocs_ci.helpers.fusionaccess_dr_helpers import (
    APP_TYPE_APPSET_VM,
    APP_TYPE_BUSYBOX_SUBSCRIPTION,
    APP_TYPE_DISCOVERED_RECIPE,
    APP_TYPE_DISCOVERED_VM,
    FusionAccessDRApp,
    cleanup_released_pvs,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.utils import get_non_acm_cluster_config
from ocs_ci.utility.utils import run_cmd

logger = logging.getLogger(__name__)


@pytest.fixture(autouse=True)
def cnv_hyperconverged_installed_on_fusionaccess_dr_clusters():
    """
    Skip Fusion Access Metro-DR tests if the HyperConverged CR
    (hyperconvergeds.hco.kubevirt.io) is not present on every Fusion Access
    managed cluster, since every test in this directory deploys CNV VM
    workloads.

    """
    missing = []
    restore_index = config.cur_index
    try:
        for cluster_config in get_non_acm_cluster_config():
            cluster_name = cluster_config.ENV_DATA.get("cluster_name")
            config.switch_ctx(cluster_config.MULTICLUSTER["multicluster_index"])
            hco_obj = OCP(
                kind=constants.HYPERCONVERGED,
                namespace=constants.CNV_NAMESPACE,
            )
            if not hco_obj.is_exist(resource_name=constants.KUBEVIRT_HYPERCONVERGED):
                logger.info(
                    f"HyperConverged resource '{constants.KUBEVIRT_HYPERCONVERGED}' "
                    f"not found on cluster '{cluster_name}'"
                )
                missing.append(cluster_name)
            else:
                logger.info(
                    f"HyperConverged resource '{constants.KUBEVIRT_HYPERCONVERGED}' "
                    f"found on cluster '{cluster_name}'"
                )
    finally:
        config.switch_ctx(restore_index)

    if missing:
        pytest.skip(
            f"HyperConverged resource '{constants.KUBEVIRT_HYPERCONVERGED}' "
            f"(hyperconvergeds.hco.kubevirt.io) is not present on managed "
            f"cluster(s): {', '.join(missing)}"
        )


def is_fusion_access_run():
    """
    Check whether any cluster in this run declares the Fusion Access backend.

    Every cluster in the run is inspected rather than the current context,
    because ``fusion_access`` may be set per cluster. Collection happens before
    any context switch, and in a multicluster run the current context at that
    point is whichever cluster the framework started on - the ACM hub, in a
    Metro-DR run, which carries no SAN storage and so would not have the flag.
    Reading the flag from the current context alone would therefore answer for
    the wrong cluster.

    Returns:
        bool: True if at least one cluster config sets DEPLOYMENT.fusion_access

    """
    return any(cluster.DEPLOYMENT.get("fusion_access") for cluster in config.clusters)


def pytest_collection_modifyitems(session, items):
    """
    A pytest hook to filter out the Fusion Access Metro-DR tests when the
    cluster under test is not a Fusion Access Metro-DR cluster.

    Both conditions have to hold. Fusion Access Metro-DR reuses
    multicluster_mode "metro-dr", so the run mode alone does not separate these
    tests from the ODF ones, and the storage backend is the only thing that
    does. Checking the mode on its own left them collected on an ODF Metro-DR
    cluster, where ``fusion_access_required`` on the test class then reported
    each one as a skip. Deselecting them here keeps an ODF run's report free of
    skips for tests that were never meant to run on it. The marker stays as the
    backstop for anything added outside this directory.

    Removed items are reported through ``pytest_deselected`` so they are
    counted as deselected rather than silently vanishing from the collected
    total.

    Args:
        session: the pytest session, used to reach the deselected hook
        items: list of collected tests

    """
    if (
        config.MULTICLUSTER.get("multicluster_mode") == constants.MDR_MODE
        and is_fusion_access_run()
    ):
        return

    deselected = []
    for item in items.copy():
        if "fusion-access/metro-dr" in str(item.fspath):
            logger.debug(
                f"Test {item} is removed from the collected items. "
                f"Test runs only on Fusion Access Metro-DR clusters"
            )
            items.remove(item)
            deselected.append(item)

    if deselected:
        session.config.hook.pytest_deselected(items=deselected)


@pytest.fixture()
def fusionaccess_dr_workloads(
    request,
    cnv_dr_workload,
    discovered_apps_dr_workload_cnv,
    discovered_apps_dr_workload,
    dr_workload,
):
    """
    Deploy every application type used by the Fusion Access Metro-DR tests.

    A Fusion Access Metro-DR test case has to exercise ApplicationSet based CNV
    VMs, Discovered Apps based CNV VMs, Recipe protected Discovered Apps and a
    plain busybox Deployment application at the same time. This fixture wraps
    the four workload fixtures that deploy them and returns the deployed
    workloads as a single list of :class:`FusionAccessDRApp` objects, so test
    cases can drive all of them through one uniform interface.

    Teardown of the deployed workloads is handled by the wrapped fixtures.
    Every Fusion Access Metro-DR application is protected by a single, global,
    externally managed VolumeGroupReplication (see fusionaccess_dr_helpers),
    which has no functioning controller to confirm a PVC is safe to garbage
    collect. Because of that, a PVC that was (re)created on a managed cluster
    by a DR relocation - rather than by the application's own ACM Subscription
    - is never picked up by ACM's Subscription garbage collection, so the
    wrapped fixtures' teardown can wait forever for a PVC deletion that was
    never actually requested. Separately, CnvWorkload.delete_workload() does
    not reliably delete the VM itself for ApplicationSet based apps, leaving
    the wrapped teardown waiting on its pod indefinitely. An extra finalizer
    is registered here that explicitly requests deletion (without waiting -
    the wrapped fixtures' teardown already waits) of every VM and PVC of
    every deployed application, on every managed cluster, as a Fusion Access
    specific safety net. It also runs the same known-bug workaround for PVs
    stuck Released that :func:`relocate_dr_apps` applies after every
    relocation cycle - see :func:`cleanup_released_pvs`. Every step is best
    effort: one step failing is logged and does not stop the rest from
    running.

    """
    apps = []

    def _patch_stuck_pvs_and_delete_pvcs(namespace):
        """
        Strip the finalizers off any PV stuck Terminating/Released whose PVC
        in ``namespace`` is itself stuck Terminating, then re-delete the PVC.

        Left over from a previous run whose owning VRG/controller is gone and
        will never confirm the PV is safe to release - same root cause as the
        docstring above.

        """
        pvc_ocp = OCP(kind=constants.PVC, namespace=namespace)
        pv_ocp = OCP(kind=constants.PV)
        pvcs = pvc_ocp.get(dont_raise=True, silent=True) or {}
        for pvc in pvcs.get("items", []):
            pvc_name = pvc["metadata"]["name"]
            if not pvc["metadata"].get("deletionTimestamp"):
                continue
            pv_name = pvc.get("spec", {}).get("volumeName")
            if not pv_name:
                continue
            pv = pv_ocp.get(resource_name=pv_name, dont_raise=True, silent=True)
            if not pv:
                continue
            pv_phase = pv.get("status", {}).get("phase")
            pv_terminating = bool(pv["metadata"].get("deletionTimestamp"))
            if pv_phase != constants.STATUS_RELEASED and not pv_terminating:
                continue
            logger.info(
                f"PVC {pvc_name} in {namespace} is stuck Terminating and its "
                f"PV {pv_name} is stuck {pv_phase or 'Terminating'}; stripping "
                f"the PV's finalizers and re-deleting the PVC"
            )
            run_cmd(  # IgnoreDeprecation
                f"oc patch pv {pv_name} --type=merge "
                f'-p \'{{"metadata":{{"finalizers":null}}}}\''
            )
            run_cmd(  # IgnoreDeprecation
                f"oc delete pvc {pvc_name} -n {namespace} --wait=false "
                f"--ignore-not-found"
            )

    def _force_delete_app_resources():
        namespaces = {app.namespace for app in apps}
        vm_namespaces = {app.namespace for app in apps if app.is_vm}
        if not namespaces:
            return
        restore_index = config.cur_index
        errors = []
        try:
            for cluster in get_non_acm_cluster_config():
                config.switch_ctx(cluster.MULTICLUSTER["multicluster_index"])
                cluster_name = cluster.ENV_DATA.get("cluster_name")
                for namespace in vm_namespaces:
                    # The wrapped fixtures' CnvWorkload.delete_workload() does
                    # not reliably delete the VM itself for ApplicationSet
                    # based apps, leaving it running forever and the wrapped
                    # teardown waiting on its pod indefinitely. Every step
                    # below is independent and best effort, so one failing
                    # must not skip the rest of this namespace, this cluster,
                    # or the other cluster.
                    try:
                        run_cmd(  # IgnoreDeprecation
                            f"oc delete {constants.VIRTUAL_MACHINE} --all "
                            f"-n {namespace} --wait=false --ignore-not-found"
                        )
                    except Exception as ex:
                        errors.append(
                            f"Deleting VMs in {namespace} on {cluster_name}: {ex}"
                        )
                for namespace in namespaces:
                    try:
                        run_cmd(  # IgnoreDeprecation
                            f"oc delete pvc --all -n {namespace} --wait=false "
                            f"--ignore-not-found"
                        )
                    except Exception as ex:
                        errors.append(
                            f"Deleting PVCs in {namespace} on {cluster_name}: {ex}"
                        )
                    try:
                        _patch_stuck_pvs_and_delete_pvcs(namespace)
                    except Exception as ex:
                        errors.append(
                            f"Patching stuck PVs/PVCs in {namespace} on "
                            f"{cluster_name}: {ex}"
                        )
                # Best effort cleanup of the known CSI driver bug that leaves
                # a PV stuck Released after its PVC is deleted (see
                # cleanup_released_pvs) - the PVC deletions above are
                # non-blocking, so a PV may not have reached Released by the
                # time this runs, leaving it for a later run to clean up.
                try:
                    cleanup_released_pvs(apps)
                except Exception as ex:
                    errors.append(f"Cleaning up Released PVs on {cluster_name}: {ex}")
        finally:
            config.switch_ctx(restore_index)
        if errors:
            logger.warning(
                "Fusion Access forced cleanup finalizer hit "
                f"{len(errors)} error(s), continuing best effort: {errors}"
            )

    request.addfinalizer(_force_delete_app_resources)

    def factory(
        num_of_appset_push_vm=0,
        num_of_appset_pull_vm=1,
        num_of_discovered_vm=1,
        num_of_recipe_apps=1,
        num_of_busybox_apps=1,
        vm_type=constants.VM_VOLUME_PVC,
        pvc_interface=constants.CEPHBLOCKPOOL,
    ):
        """
        Args:
            num_of_appset_push_vm (int): Number of CNV VMs deployed as push
                model ApplicationSet applications
            num_of_appset_pull_vm (int): Number of CNV VMs deployed as pull
                model ApplicationSet applications
            num_of_discovered_vm (int): Number of CNV VMs deployed as
                Discovered Apps
            num_of_recipe_apps (int): Number of Recipe protected Discovered
                Apps workloads
            num_of_busybox_apps (int): Number of busybox Deployment
                (Subscription based) applications
            vm_type (str): CNV VM volume type, one of the ``VM_VOLUME_*``
                constants
            pvc_interface (str): 'CephBlockPool' or 'CephFileSystem', decides
                whether RBD or CephFS backed resources are created

        Returns:
            list: FusionAccessDRApp objects, one per deployed application

        """
        num_of_appset_vm = num_of_appset_push_vm + num_of_appset_pull_vm
        if num_of_appset_vm:
            logger.info(
                f"Deploying {num_of_appset_vm} ApplicationSet based CNV VM "
                f"workloads of type {vm_type}"
            )
            appset_vm_workloads = cnv_dr_workload(
                num_of_vm_subscription=0,
                num_of_vm_appset_push=num_of_appset_push_vm,
                num_of_vm_appset_pull=num_of_appset_pull_vm,
                vm_type=vm_type,
                workload_key_suffix="_fusion_access",
            )
            apps.extend(
                FusionAccessDRApp(workload, APP_TYPE_APPSET_VM)
                for workload in appset_vm_workloads
            )

        if num_of_discovered_vm:
            logger.info(
                f"Deploying {num_of_discovered_vm} Discovered Apps based CNV VM "
                f"workloads of type {vm_type}"
            )
            discovered_vm_workloads = discovered_apps_dr_workload_cnv(
                pvc_vm=num_of_discovered_vm,
                vm_type=vm_type,
                workload_key_suffix="_fusion_access",
            )
            apps.extend(
                FusionAccessDRApp(workload, APP_TYPE_DISCOVERED_VM)
                for workload in discovered_vm_workloads
            )

        if num_of_recipe_apps:
            logger.info(
                f"Deploying {num_of_recipe_apps} Recipe protected Discovered Apps "
                f"workloads"
            )
            recipe_workloads = discovered_apps_dr_workload(
                kubeobject=0,
                recipe=num_of_recipe_apps,
                pvc_interface=pvc_interface,
                workload_key_suffix="_fusion_access",
            )
            apps.extend(
                FusionAccessDRApp(workload, APP_TYPE_DISCOVERED_RECIPE)
                for workload in recipe_workloads
            )

        if num_of_busybox_apps:
            logger.info(
                f"Deploying {num_of_busybox_apps} busybox Deployment applications"
            )
            busybox_workloads = dr_workload(
                num_of_subscription=num_of_busybox_apps,
                num_of_appset=0,
                pvc_interface=pvc_interface,
                workload_key_suffix="_fusion_access",
            )
            apps.extend(
                FusionAccessDRApp(workload, APP_TYPE_BUSYBOX_SUBSCRIPTION)
                for workload in busybox_workloads
            )

        logger.info(f"Deployed Fusion Access DR applications: {apps}")
        return apps

    return factory
