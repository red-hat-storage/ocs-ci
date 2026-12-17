import logging
from time import sleep

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import rdr, turquoise_squad
from ocs_ci.framework.testlib import skipif_ocs_version, tier1
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers.dr_helpers import get_cluster_set_name
from ocs_ci.helpers.dr_helpers_ui import (
    batch_failover_relocate_protected_applications,
    create_appset_pull_model_via_ui,
    delete_application_ui,
    navigate_to_protected_applications_page,
    select_all_protected_applications,
)
from ocs_ci.helpers.helpers import create_unique_resource_name
from ocs_ci.ocs import constants
from ocs_ci.ocs.acm.acm import AcmAddClusters
from ocs_ci.ocs.dr.dr_workload import BusyBox_AppSet
from ocs_ci.ocs.resources.drpc import DRPC

logger = logging.getLogger(__name__)


def _build_workload_entry(workload, is_discovered, pvc_interface):
    """
    Build metadata dict for a protected application under test.

    AppSet UI name is the full workload namespace (includes appset- prefix).
    Discovered UI name is discovered_apps_placement_name.
    """
    if is_discovered:
        ui_name = workload.discovered_apps_placement_name
        drpc_obj = DRPC(
            namespace=constants.DR_OPS_NAMESPACE,
            resource_name=ui_name,
        )
    else:
        ui_name = workload.workload_namespace
        drpc_obj = DRPC(
            namespace=constants.GITOPS_CLUSTER_NAMESPACE,
            resource_name=f"{workload.appset_placement_name}-drpc",
        )
    return {
        "workload": workload,
        "ui_name": ui_name,
        "namespace": workload.workload_namespace,
        "pvc_count": workload.workload_pvc_count,
        "pod_count": workload.workload_pod_count,
        "is_discovered": is_discovered,
        "pvc_interface": pvc_interface,
        "drpc": drpc_obj,
        "vrg_name": ui_name if is_discovered else "",
    }


def _wait_for_drpc_phase(workload_entries, phase, timeout=600):
    for entry in workload_entries:
        logger.info(
            f"Waiting for DRPC {entry['drpc'].resource_name} to reach phase {phase}"
        )
        entry["drpc"].wait_for_phase(phase, timeout=timeout)


def _record_discovered_source_clusters(workload_entries):
    """
    Record each discovered app's primary and secondary from its own DRPC.

    AppSet can honor ENV_DATA preferred_primary_cluster while Discovered does not,
    so these can differ from the AppSet primary/secondary used for FO/Relocate
    targets. Cleanup must use the discovered app's own source cluster.
    """
    for entry in workload_entries:
        if not entry["is_discovered"]:
            continue
        entry["primary_cluster"] = dr_helpers.get_current_primary_cluster_name(
            entry["namespace"],
            discovered_apps=True,
            resource_name=entry["ui_name"],
        )
        entry["secondary_cluster"] = dr_helpers.get_current_secondary_cluster_name(
            entry["namespace"],
            discovered_apps=True,
            resource_name=entry["ui_name"],
        )
        logger.info(
            f"Discovered app {entry['ui_name']} - "
            f"Primary: {entry['primary_cluster']}, "
            f"Secondary: {entry['secondary_cluster']}"
        )


def _cleanup_discovered_apps_on_source(
    workload_entries, source_key, progression_timeout=1200
):
    """
    Manually clean up discovered apps on each app's source cluster after
    Failover/Relocate.

    AppSet workloads are cleaned automatically by GitOps; discovered apps require
    explicit cleanup once DRPC reaches WaitOnUserToCleanUp.

    Args:
        workload_entries (list): Workload metadata dicts
        source_key (str): Entry key for the cluster to clean —
            "primary_cluster" after Failover, "secondary_cluster" after Relocate
        progression_timeout (int): Seconds to wait for DRPC progression
            WaitOnUserToCleanUp / Completed. Higher than the helper default
            (300s) to allow batch Relocate time to reach cleanup.
    """
    for entry in workload_entries:
        if not entry["is_discovered"]:
            continue
        old_primary = entry[source_key]
        workload = entry["workload"]
        logger.info(
            f"Manual cleanup for discovered app {entry['ui_name']} "
            f"on source cluster {old_primary}"
        )
        dr_helpers.do_discovered_apps_cleanup(
            drpc_name=entry["ui_name"],
            old_primary=old_primary,
            workload_namespace=entry["namespace"],
            workload_dir=workload.workload_dir,
            vrg_name=entry["vrg_name"],
            progression_timeout=progression_timeout,
        )


def _appset_env_details(pvc_interface):
    """Return ENV_DATA AppSet workload details for the given PVC interface."""
    interface = (
        constants.RBD_INTERFACE
        if pvc_interface == constants.CEPHBLOCKPOOL
        else constants.CEPHFS_INTERFACE
    )
    return config.ENV_DATA[f"dr_workload_appset_{interface}"][0]


def _deploy_appset_via_ui(acm_obj, pvc_interface, ui_appsets=None):
    """
    Create AppSet via ACM Pull-model wizard, then CLI-protect with DRPC.

    Appends the workload to ui_appsets right after UI create (before protect)
    so a finalizer can clean up if protect or later steps fail.

    Args:
        acm_obj (AcmAddClusters): ACM page navigator
        pvc_interface (str): CEPHBLOCKPOOL or CEPHFILESYSTEM
        ui_appsets (list): Optional list to register the workload for teardown

    Returns:
        BusyBox_AppSet: Protected workload instance
    """
    details = _appset_env_details(pvc_interface)
    interface = (
        constants.RBD_INTERFACE
        if pvc_interface == constants.CEPHBLOCKPOOL
        else constants.CEPHFS_INTERFACE
    )
    app_name = create_unique_resource_name("workload", "appset")[:25] + "-" + interface
    placement_name = f"{app_name}-placement"
    cluster_set = config.ENV_DATA.get("cluster_set") or get_cluster_set_name()[0]

    workload = BusyBox_AppSet(
        workload_dir=details["workload_dir"],
        workload_pod_count=details["pod_count"],
        workload_pvc_count=details["pvc_count"],
        workload_pvc_selector=details["dr_workload_app_pvc_selector"],
        appset_model="pull",
        pvc_interface=pvc_interface,
        workload_path=details.get("workload_path", details["workload_dir"]),
        workload_namespace=app_name,
        appset_placement_name=placement_name,
        ui_deployed=True,
    )

    logger.info(
        f"UI deploy AppSet ({interface}): name={app_name}, "
        f"placement={placement_name}, path={details.get('workload_path')}"
    )
    create_appset_pull_model_via_ui(
        acm_obj,
        name=app_name,
        repo_url=config.ENV_DATA["dr_workload_repo_url"],
        revision=config.ENV_DATA["dr_workload_repo_branch"],
        path=details.get("workload_path", details["workload_dir"]),
        remote_namespace=app_name,
        cluster_set=cluster_set,
        primary_cluster=workload.preferred_primary_cluster,
    )
    if ui_appsets is not None:
        ui_appsets.append(workload)
        logger.info(f"Registered UI AppSet '{app_name}' for teardown")
    workload.protect_workload()
    return workload


@rdr
@tier1
@turquoise_squad
@skipif_ocs_version("<4.23")
class TestBatchFailoverRelocateProtectedApps:
    """
    Batch Failover and Relocate for a group of protected applications (OCS 4.23+).

    Deploys 2 AppSet (RBD + CephFS) via UI Pull-model wizard (CLI DR protect) and
    2 Discovered (RBD + CephFS) via CLI, then batch Failover/Relocate from the
    Protected Applications page. AppSets are deleted via UI in the test body.
    """

    @pytest.mark.parametrize("via_ui", [True])
    def test_batch_failover_relocate_protected_apps(
        self,
        via_ui,
        request,
        setup_acm_ui,
        discovered_apps_dr_workload,
    ):
        """
        Verify batch Failover and Relocate from Protected Applications page for
        AppSet and Discovered applications with mixed RBD and CephFS storage.

        via_ui=True ensures session-scoped setup_acm_ui performs ACM login.

        AppSet: deploy via ACM Pull-model wizard, CLI DR protect, delete via UI
        (test body). Discovered: CLI deploy/protect/delete via fixture.
        On failure, a finalizer CLI-deletes any registered UI AppSets by name.
        """
        acm_obj = AcmAddClusters()
        ui_appsets = []
        deleted_via_ui = False

        def _teardown_ui_appsets():
            nonlocal deleted_via_ui
            if deleted_via_ui:
                logger.info(
                    "UI AppSets already deleted in test body; skipping finalizer"
                )
                return
            if not ui_appsets:
                return
            logger.info(
                f"Finalizer cleaning up {len(ui_appsets)} UI-deployed AppSet(s)"
            )
            for wl in ui_appsets:
                try:
                    logger.info(
                        f"Finalizer delete AppSet namespace={wl.workload_namespace}"
                    )
                    wl.delete_workload()
                except Exception:
                    logger.exception(
                        f"Finalizer failed to delete AppSet "
                        f"{wl.workload_namespace}; continuing"
                    )

        request.addfinalizer(_teardown_ui_appsets)

        logger.test_step(
            "Deploy AppSet workloads via UI (RBD and CephFS) + CLI protect"
        )
        appset_rbd = _deploy_appset_via_ui(
            acm_obj, constants.CEPHBLOCKPOOL, ui_appsets=ui_appsets
        )
        appset_cephfs = _deploy_appset_via_ui(
            acm_obj, constants.CEPHFILESYSTEM, ui_appsets=ui_appsets
        )

        logger.test_step("Deploy Discovered workloads (RBD and CephFS)")
        discovered_rbd = discovered_apps_dr_workload(
            kubeobject=1,
            recipe=0,
            pvc_interface=constants.CEPHBLOCKPOOL,
        )[-1]
        discovered_cephfs = discovered_apps_dr_workload(
            kubeobject=1,
            recipe=0,
            pvc_interface=constants.CEPHFILESYSTEM,
        )[-1]

        workload_entries = [
            _build_workload_entry(
                appset_rbd,
                is_discovered=False,
                pvc_interface=constants.CEPHBLOCKPOOL,
            ),
            _build_workload_entry(
                appset_cephfs,
                is_discovered=False,
                pvc_interface=constants.CEPHFILESYSTEM,
            ),
            _build_workload_entry(
                discovered_rbd,
                is_discovered=True,
                pvc_interface=constants.CEPHBLOCKPOOL,
            ),
            _build_workload_entry(
                discovered_cephfs,
                is_discovered=True,
                pvc_interface=constants.CEPHFILESYSTEM,
            ),
        ]

        scheduling_interval = dr_helpers.get_scheduling_interval(
            appset_rbd.workload_namespace,
            workload_type=constants.APPLICATION_SET,
        )
        wait_time = 2 * scheduling_interval
        sync_timeout = 3 * scheduling_interval * 60

        for entry in workload_entries:
            entry["drpc"].wait_for_progression_status(
                constants.STATUS_COMPLETED,
                timeout=sync_timeout,
            )
            entry["last_group_sync_time"] = dr_helpers.verify_last_group_sync_time(
                entry["drpc"], scheduling_interval
            )

        primary_cluster = dr_helpers.get_current_primary_cluster_name(
            appset_rbd.workload_namespace,
            workload_type=constants.APPLICATION_SET,
        )
        secondary_cluster = dr_helpers.get_current_secondary_cluster_name(
            appset_rbd.workload_namespace,
            workload_type=constants.APPLICATION_SET,
        )
        for entry in workload_entries:
            if entry["is_discovered"]:
                continue
            entry["primary_cluster"] = primary_cluster
            entry["secondary_cluster"] = secondary_cluster
        logger.info(
            f"AppSet DR clusters - Primary: {primary_cluster}, "
            f"Secondary: {secondary_cluster}"
        )
        # Per-app clusters for discovered cleanup/verify (may differ from AppSet
        # when ENV_DATA preferred_primary_cluster override is set)
        _record_discovered_source_clusters(workload_entries)

        logger.test_step("Batch Failover: select all apps and initiate Failover")
        navigate_to_protected_applications_page(acm_obj)
        select_all_protected_applications(acm_obj, expected_count=len(workload_entries))
        batch_failover_relocate_protected_applications(
            acm_obj,
            action=constants.ACTION_FAILOVER,
            timeout=120,
        )
        _wait_for_drpc_phase(workload_entries, constants.STATUS_FAILEDOVER)
        _cleanup_discovered_apps_on_source(workload_entries, "primary_cluster")
        # Allow time for sync/protection to become healthy after FO + cleanup
        logger.info(f"Waiting {wait_time} minutes for post-failover sync to stabilize")
        sleep(wait_time * 60)
        dr_helpers.verify_post_dr_action(
            workload_entries,
            scheduling_interval,
            action_label="failover",
            source_key="primary_cluster",
            target_key="secondary_cluster",
        )
        logger.info("Batch Failover completed and verified for all applications")

        logger.test_step("Batch Relocate: select all apps and initiate Relocate")
        navigate_to_protected_applications_page(acm_obj)
        select_all_protected_applications(acm_obj, expected_count=len(workload_entries))
        batch_failover_relocate_protected_applications(
            acm_obj,
            action=constants.ACTION_RELOCATE,
            timeout=120,
        )
        _cleanup_discovered_apps_on_source(workload_entries, "secondary_cluster")
        _wait_for_drpc_phase(workload_entries, constants.STATUS_RELOCATED)
        logger.info(f"Waiting {wait_time} minutes for post-relocate sync to stabilize")
        sleep(wait_time * 60)
        dr_helpers.verify_post_dr_action(
            workload_entries,
            scheduling_interval,
            action_label="relocate",
            source_key="secondary_cluster",
            target_key="primary_cluster",
        )
        logger.info("Batch Relocate completed and verified for all applications")

        logger.test_step("Remove DR protection from AppSet workloads via CLI")
        for appset_wl in (appset_rbd, appset_cephfs):
            dr_helpers.remove_dr_protection_from_appset(appset_wl)

        logger.test_step("Delete AppSet workloads via UI")
        deleted = delete_application_ui(
            acm_obj,
            workloads_to_delete=[
                appset_rbd.workload_namespace,
                appset_cephfs.workload_namespace,
            ],
        )
        assert deleted, "Failed to delete AppSet applications from UI"
        deleted_via_ui = True
