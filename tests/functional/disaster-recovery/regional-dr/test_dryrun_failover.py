import logging
from concurrent.futures import ThreadPoolExecutor
from time import sleep
from typing import Any, Dict

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import rdr, turquoise_squad
from ocs_ci.framework.testlib import skipif_ocs_version
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers.dr_helpers_ui import (
    abort_test_failover_ui,
    promote_test_failover_ui,
    start_test_failover_ui,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.acm.acm import AcmAddClusters
from ocs_ci.ocs.node import get_node_objs, wait_for_nodes_status
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs.resources.pod import wait_for_pods_to_be_running
from ocs_ci.utility.utils import TimeoutSampler, ceph_health_check

logger = logging.getLogger(__name__)

via_ui_params = [
    pytest.param(False, id="cli"),
    pytest.param(True, marks=[skipif_ocs_version("<5.1")], id="ui"),
]


@rdr
@turquoise_squad
@skipif_ocs_version("<4.22")
@pytest.mark.skip_rdr_health_check
class TestDryRunFailover:
    """
    Test dryRun Failover followed by Abort or Promote actions for both
    ApplicationSet and DiscoveredApps workloads over RBD and CephFS PVC interfaces.

    Pre-states covered per test run (3 AppSet + 3 DiscoveredApps):
      - Deployed   ([0] AppSet / [3] DiscoveredApps) — workload on cluster_a, no prior DR action
      - FailedOver ([1] AppSet / [4] DiscoveredApps) — workload on cluster_b via failover
      - Relocated  ([2] AppSet / [5] DiscoveredApps) — workload on cluster_b via relocate
    """

    params = [
        pytest.param(
            constants.CEPHBLOCKPOOL,
            marks=[pytest.mark.tier1, pytest.mark.polarion_id("OCS-XXXX")],
            id="rbd",
        ),
        pytest.param(
            constants.CEPHFILESYSTEM,
            marks=[pytest.mark.tier1, pytest.mark.polarion_id("OCS-XXXX")],
            id="cephfs",
        ),
    ]

    def _build_workload_info(self, wl) -> Dict[str, Any]:
        """
        Build and return a dict of derived metadata for a single workload object.
        Centralises DRPC namespace, resource name, VRG name, and workload type
        resolution so the rest of the test can reference info["key"] uniformly.
        """
        is_discovered = wl.workload_type == constants.DISCOVERED_APPS
        if is_discovered:
            placement_name = wl.discovered_apps_placement_name
            drpc_namespace = constants.DR_OPS_NAMESPACE
            drpc_resource_name = placement_name
            vrg_name = placement_name
        else:
            placement_name = wl.appset_placement_name
            drpc_namespace = constants.GITOPS_CLUSTER_NAMESPACE
            drpc_resource_name = f"{placement_name}-drpc"
            vrg_name = drpc_resource_name
        drpc_obj = DRPC(
            namespace=drpc_namespace,
            resource_name=drpc_resource_name,
        )
        return dict(
            workload=wl,
            placement_name=placement_name,
            vrg_name=vrg_name,
            drpc_namespace=drpc_namespace,
            drpc_resource_name=drpc_resource_name,
            workload_namespace=wl.workload_namespace,
            workload_pvc_count=wl.workload_pvc_count,
            workload_pod_count=wl.workload_pod_count,
            is_discovered=is_discovered,
            vrg_namespace=(
                constants.DR_OPS_NAMESPACE if is_discovered else wl.workload_namespace
            ),
            drpc_obj=drpc_obj,
            last_group_sync_time=None,
            last_kubeobj_time=None,
        )

    def _ui_app_name(self, info):
        """
        Protected Applications list uses workload namespace for AppSet/managed apps
        and discovered_apps_placement_name for discovered apps.
        """
        if info["is_discovered"]:
            return info["placement_name"]
        return info["workload_namespace"]

    def _check_sync_times(self, workload_info, scheduling_interval):
        """
        Verify lastGroupSyncTime (all workloads) and lastKubeObjectProtectionTime
        (DiscoveredApps only) have advanced since the previously recorded value,
        confirming data protection is active on the current primary.

        Each helper switches to ACM context internally and restores context on
        return or exception via try/finally guards within the helper functions.
        """
        logger.info(f"Verifying sync times for {len(workload_info)} workloads")
        for idx, info in enumerate(workload_info, 1):
            logger.info(
                f"[{idx}/{len(workload_info)}] Checking lastGroupSyncTime for DRPC "
                f"{info['drpc_resource_name']} in namespace {info['drpc_namespace']}"
            )
            info["last_group_sync_time"] = dr_helpers.verify_last_group_sync_time(
                info["drpc_obj"],
                scheduling_interval,
                info["last_group_sync_time"],
            )
            logger.info(
                f"[{idx}/{len(workload_info)}] DRPC {info['drpc_resource_name']} "
                f"lastGroupSyncTime verified successfully"
            )
            if info["is_discovered"]:
                logger.info(
                    f"[{idx}/{len(workload_info)}] Checking lastKubeObjectProtectionTime "
                    f"for DRPC {info['drpc_resource_name']} in namespace {info['drpc_namespace']}"
                )
                info["last_kubeobj_time"] = (
                    dr_helpers.verify_last_kubeobject_protection_time(
                        info["drpc_obj"],
                        info["workload"].kubeobject_capture_interval_int,
                        info["last_kubeobj_time"],
                    )
                )
                logger.info(
                    f"[{idx}/{len(workload_info)}] DRPC {info['drpc_resource_name']} "
                    f"lastKubeObjectProtectionTime verified successfully"
                )

    def _setup_workload_states(
        self, workload_info, cluster_a, cluster_b, scheduling_interval
    ):
        """
        Set up the three DR pre-states required before triggering dryRun:
          - [0] AppSet   / [3] DiscoveredApps → Deployed   (running on cluster_a, no DR action)
          - [1] AppSet   / [4] DiscoveredApps → FailedOver (moved to cluster_b via failover)
          - [2] AppSet   / [5] DiscoveredApps → Relocated  (moved to cluster_b via relocate)
        """
        logger.info("Setting up pre-dryRun DR states for test workloads")

        for info in [workload_info[i] for i in [0, 3]]:
            info["current_cluster"] = cluster_a

        # Failover workloads [1] (AppSet) and [4] (DiscoveredApps) to cluster_b in parallel
        logger.info(
            f"Pre-state setup: performing failover for workloads "
            f"[{workload_info[1]['drpc_resource_name']}, "
            f"{workload_info[4]['drpc_resource_name']}] to {cluster_b}"
        )
        failover_infos = [workload_info[i] for i in [1, 4]]
        # Ensure main thread is in ACM context before parallel failover to avoid race conditions
        config.switch_acm_ctx()
        futures = []
        with ThreadPoolExecutor() as executor:
            for info in failover_infos:
                is_discovered = info["is_discovered"]
                futures.append(
                    executor.submit(
                        dr_helpers.failover,
                        failover_cluster=cluster_b,
                        namespace=info["workload_namespace"],
                        workload_type=info["workload"].workload_type,
                        workload_placement_name=info["placement_name"],
                        discovered_apps=is_discovered,
                        old_primary=cluster_a if is_discovered else None,
                        skip_odf_cli_validation=True,
                    )
                )
        for f in futures:
            f.result()

        discovered_failover_infos = [
            info for info in failover_infos if info["is_discovered"]
        ]
        for info in discovered_failover_infos:
            logger.info(
                f"Doing discovered apps cleanup for {info['placement_name']} on {cluster_a}"
            )
            dr_helpers.do_discovered_apps_cleanup(
                drpc_name=info["placement_name"],
                old_primary=cluster_a,
                workload_namespace=info["workload"].workload_namespace,
                workload_dir=info["workload"].workload_dir,
                vrg_name=info["placement_name"],
            )

        config.switch_to_cluster_by_name(cluster_b)
        for info in failover_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        config.switch_to_cluster_by_name(cluster_a)
        for info in failover_infos:
            if not info["is_discovered"]:
                dr_helpers.wait_for_all_resources_deletion(info["workload_namespace"])

        for info in failover_infos:
            info["current_cluster"] = cluster_b

        # Verify data is protected before issuing Relocate (required precondition)
        self._check_sync_times([workload_info[i] for i in [2, 5]], scheduling_interval)

        # Relocate workloads [2] (AppSet) and [5] (DiscoveredApps) to cluster_b sequentially
        logger.info(
            f"Pre-state setup: performing relocate for workloads "
            f"[{workload_info[2]['drpc_resource_name']}, "
            f"{workload_info[5]['drpc_resource_name']}] to {cluster_b}"
        )
        relocate_infos = [workload_info[i] for i in [2, 5]]
        for info in relocate_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.relocate(
                preferred_cluster=cluster_b,
                namespace=info["workload_namespace"],
                workload_type=info["workload"].workload_type,
                workload_placement_name=info["placement_name"],
                discovered_apps=is_discovered,
                old_primary=cluster_a if is_discovered else None,
                workload_instance=(info["workload"] if is_discovered else None),
                skip_odf_cli_validation=True,
            )

        config.switch_to_cluster_by_name(cluster_a)
        for info in relocate_infos:
            if not info["is_discovered"]:
                dr_helpers.wait_for_all_resources_deletion(info["workload_namespace"])

        config.switch_to_cluster_by_name(cluster_b)
        for info in relocate_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        for info in relocate_infos:
            info["current_cluster"] = cluster_b

        logger.info("Pre-dryRun DR states setup completed successfully")

    def _abort_dryrun_if_active(self, workload_info):
        """Best-effort abort of any active dryRun on all DRPCs."""
        config.switch_acm_ctx()
        for info in workload_info:
            try:
                drpc_obj: DRPC = info["drpc_obj"]
                vrg_namespace = info["vrg_namespace"]
                vrg_name = info["vrg_name"]
                is_discovered = info.get("is_discovered", False)
                # Use .get() so a pre-trigger failure in the finalizer doesn't KeyError.
                failover_cluster = info.get("failover_cluster")
                if (
                    drpc_obj.get_progression_status()
                    == constants.STATUS_TESTING_FAILOVER
                ):
                    logger.info(
                        f"Aborting active dryRun on DRPC {info['drpc_resource_name']}"
                    )
                    drpc_obj.patch(
                        params=drpc_obj.get_abort_dryrun_patch(), format_type="merge"
                    )

                    # For discovered apps, DRPC waits at STATUS_WAITFORUSERTOCLEANUP
                    # until user cleanup completes; AppSet goes directly to Completed
                    if is_discovered:
                        drpc_obj.wait_for_progression_status(
                            constants.STATUS_WAITFORUSERTOCLEANUP, timeout=300
                        )
                        logger.info(
                            f"Doing discovered apps cleanup for {info['drpc_resource_name']} "
                            f"on {failover_cluster}"
                        )
                        dr_helpers.do_discovered_apps_cleanup(
                            drpc_name=info["placement_name"],
                            old_primary=failover_cluster,
                            workload_namespace=info["workload_namespace"],
                            workload_dir=info["workload"].workload_dir,
                            vrg_name=vrg_name,
                        )

                    drpc_obj.wait_for_progression_status(
                        constants.STATUS_COMPLETED, timeout=900
                    )
                    if failover_cluster:
                        config.switch_to_cluster_by_name(failover_cluster)
                        dr_helpers.wait_for_resource_state(
                            kind=constants.VOLUME_REPLICATION_GROUP,
                            state="secondary",
                            namespace=vrg_namespace,
                            resource_name=vrg_name,
                            timeout=300,
                        )
                        config.switch_acm_ctx()
            except Exception:
                logger.warning(
                    f"Could not abort dryRun on DRPC {info['drpc_resource_name']} during finalizer run",
                    exc_info=True,
                )

    def _trigger_dryrun(
        self, workload_info, cluster_a, cluster_b, via_ui=False, acm_obj=None
    ):
        """
        Start dryRun failover via CLI patch or Protected Applications UI, then wait
        for every DRPC to reach progression status TestingFailover before returning.
        failover_cluster is set to the cluster opposite to current_cluster for
        each workload and stored back into the info dict for later use.
        """
        logger.info("=" * 80)
        logger.info(
            f"DRYRUN: Triggering dryRun failover on {len(workload_info)} DRPCs "
            f"via {'UI' if via_ui else 'CLI'}"
        )
        logger.info("=" * 80)
        config.switch_acm_ctx()
        for info in workload_info:
            drpc_obj: DRPC = info["drpc_obj"]
            failover_cluster = (
                cluster_b if info["current_cluster"] == cluster_a else cluster_a
            )
            info["failover_cluster"] = failover_cluster
            logger.info(
                f"Triggering dryRun failover for DRPC {info['drpc_resource_name']} "
                f"in namespace {info['drpc_namespace']}: "
                f"current={info['current_cluster']}, failoverCluster={failover_cluster}"
            )
            if via_ui:
                assert acm_obj is not None, "acm_obj is required when via_ui=True"
                start_test_failover_ui(
                    acm_obj,
                    app_name=self._ui_app_name(info),
                    expected_target_cluster=failover_cluster,
                )
            elif info["is_discovered"]:
                params = (
                    f'{{"spec":{{"action":"{constants.ACTION_FAILOVER}",'
                    f'"failoverCluster":"{failover_cluster}",'
                    f'"preferredCluster":"{info["current_cluster"]}",'
                    f'"dryRun":true}}}}'
                )
                assert drpc_obj.patch(
                    params=params, format_type="merge"
                ), f"Failed to patch DRPC {info['drpc_resource_name']} for dryRun"
            else:
                params = (
                    f'{{"spec":{{"action":"{constants.ACTION_FAILOVER}",'
                    f'"failoverCluster":"{failover_cluster}",'
                    f'"dryRun":true}}}}'
                )
                assert drpc_obj.patch(
                    params=params, format_type="merge"
                ), f"Failed to patch DRPC {info['drpc_resource_name']} for dryRun"

        logger.info(
            f"Waiting for all {len(workload_info)} DRPCs to reach "
            f"progression '{constants.STATUS_TESTING_FAILOVER}'"
        )
        for info in workload_info:
            drpc_obj = info["drpc_obj"]
            logger.info(
                f"Waiting for DRPC {info['drpc_resource_name']} "
                f"in namespace {info['drpc_namespace']} to reach {constants.STATUS_TESTING_FAILOVER}"
            )
            drpc_obj.wait_for_progression_status(constants.STATUS_TESTING_FAILOVER)
            logger.info(
                f"DRPC {info['drpc_resource_name']} in namespace {info['drpc_namespace']} "
                f"reached {constants.STATUS_TESTING_FAILOVER}"
            )

    def _abort_dryrun(self, workload_info, via_ui=False, acm_obj=None):
        """Abort dryRun via Protected Applications UI or CLI DRPC patch."""
        config.switch_acm_ctx()
        for info in workload_info:
            if via_ui:
                assert acm_obj is not None, "acm_obj is required when via_ui=True"
                abort_test_failover_ui(acm_obj, app_name=self._ui_app_name(info))
            else:
                drpc_obj: DRPC = info["drpc_obj"]
                abort_params = drpc_obj.get_abort_dryrun_patch()
                logger.info(
                    f"Patching DRPC {info['drpc_resource_name']} for abort: {abort_params}"
                )
                assert drpc_obj.patch(
                    params=abort_params, format_type="merge"
                ), f"Failed to patch DRPC {info['drpc_resource_name']} for abort"

    def _promote_dryrun(self, workload_info, via_ui=False, acm_obj=None):
        """Promote dryRun via Protected Applications UI or CLI DRPC patch."""
        config.switch_acm_ctx()
        promote_params = '{"spec":{"dryRun":false}}'
        for info in workload_info:
            if via_ui:
                assert acm_obj is not None, "acm_obj is required when via_ui=True"
                promote_test_failover_ui(acm_obj, app_name=self._ui_app_name(info))
            else:
                logger.info(
                    f"Patching DRPC {info['drpc_resource_name']} for promote"
                )
                assert info["drpc_obj"].patch(
                    params=promote_params, format_type="merge"
                ), f"Failed to patch DRPC {info['drpc_resource_name']} for promote"

    def _verify_dryrun_active(self, workload_info, pvc_interface):
        """
        Verify that dryRun is fully active for every workload in workload_info.
        For each workload, in order:
          1. Hub: DRPC annotation test-failover-dryrun = "true"
          2. failover_cluster: VRG annotation test-failover-dryrun = "true" (300s)
          3. current_cluster: pods Running, PVCs Bound (900s)
          4. current_cluster: VRG explicitly primary (900s) — direct state assertion
          5. failover_cluster: pods Running, PVCs Bound (900s)
          6. failover_cluster: VRG explicitly primary (900s) — core dryRun guarantee:
             both VRGs are primary simultaneously
          7. failover_cluster: dryRun VolumeSnapshots present and readyToUse (RBD only)
        """
        logger.info("=" * 80)
        logger.info(
            f"DRYRUN: Verifying dryRun failover is active for {len(workload_info)} workloads"
        )
        logger.info("=" * 80)
        for info in workload_info:
            drpc_obj: DRPC = info["drpc_obj"]
            vrg_name = info["vrg_name"]
            vrg_namespace = info["vrg_namespace"]
            failover_cluster = info["failover_cluster"]
            is_discovered = info["is_discovered"]

            # Verify dryRun annotation on the DRPC (hub)
            logger.info(
                f"Verifying dryRun annotation for DRPC {info['drpc_resource_name']} "
                f"in namespace {info['drpc_namespace']}"
            )
            config.switch_acm_ctx()
            drpc_annotation = drpc_obj.get_dryrun_annotation()
            assert drpc_annotation == "true", (
                f"Expected dryRun annotation 'true' on DRPC {info['drpc_resource_name']}, "
                f"got: {drpc_annotation!r}"
            )

            # Verify dryRun annotation on the VRG of the failover cluster —
            # during dryRun both VRGs are primary; only the failover cluster VRG
            # carries the test-failover-dryrun annotation.
            logger.info(
                f"Verifying VRG {vrg_name} in namespace {vrg_namespace} has dryRun annotation "
                f"on failover cluster {failover_cluster}"
            )
            config.switch_to_cluster_by_name(failover_cluster)
            dr_helpers.get_vrg_annotation(
                vrg_name=vrg_name,
                vrg_namespace=vrg_namespace,
                annotation_key=constants.DRPC_TEST_FAILOVER_DRYRUN_ANNOTATION,
                expected_value="true",
                timeout=300,
            )

            # Verify pods and PVCs on the current cluster (real primary)
            logger.info(
                f"Verifying workload {info['drpc_resource_name']} remains active "
                f"on current cluster {info['current_cluster']}"
            )
            config.switch_to_cluster_by_name(info["current_cluster"])
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                discovered_apps=is_discovered,
                vrg_name=vrg_name if is_discovered else "",
                performed_dr_action=True,
            )
            # Explicit VRG primary assertion — both VRGs must be primary simultaneously.
            logger.info(
                f"[{info['drpc_resource_name']}] Asserting VRG {vrg_name!r} is primary "
                f"on current cluster {info['current_cluster']!r}"
            )
            dr_helpers.wait_for_resource_state(
                kind=constants.VOLUME_REPLICATION_GROUP,
                state="primary",
                namespace=vrg_namespace,
                resource_name=vrg_name,
                timeout=900,
            )

            # Verify pods, PVCs, and VRG primary on the failover cluster (dryRun primary).
            # Together with the check above, this confirms both VRGs are primary simultaneously.
            logger.info(
                f"Verifying workload {info['drpc_resource_name']} resources created "
                f"on failover cluster {failover_cluster}"
            )
            config.switch_to_cluster_by_name(failover_cluster)
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=900,
                discovered_apps=is_discovered,
                vrg_name=vrg_name if is_discovered else "",
                performed_dr_action=True,
            )
            logger.info(
                f"[{info['drpc_resource_name']}] Asserting VRG {vrg_name!r} is primary "
                f"on failover cluster {failover_cluster!r}"
            )
            dr_helpers.wait_for_resource_state(
                kind=constants.VOLUME_REPLICATION_GROUP,
                state="primary",
                namespace=vrg_namespace,
                resource_name=vrg_name,
                timeout=900,
            )

            # Verify dryRun snapshots on the failover cluster (RBD only)
            if pvc_interface == constants.CEPHBLOCKPOOL:
                dr_helpers.verify_dryrun_snapshots(
                    namespace=info["workload_namespace"],
                    vrg_name=vrg_name,
                    expected_count=info["workload_pvc_count"],
                )

    def _setup_dryrun(self, pvc_interface, dr_workload, discovered_apps_dr_workload):
        """
        Deploy all workloads, resolve cluster identities and scheduling interval,
        set up the three DR pre-states (Deployed / FailedOver / Relocated), and
        confirm data protection is active before returning to the test.

        Returns:
            tuple: (workload_info, cluster_a, cluster_b, scheduling_interval, wait_time)
        """
        appset_workloads = dr_workload(
            num_of_subscription=0, num_of_appset=3, pvc_interface=pvc_interface
        )
        rdr_workloads = discovered_apps_dr_workload(
            pvc_interface=pvc_interface, kubeobject=3
        )
        all_workloads = appset_workloads + rdr_workloads

        workload_info = [self._build_workload_info(wl) for wl in all_workloads]

        cluster_a = dr_helpers.get_current_primary_cluster_name(
            workload_info[0]["workload_namespace"],
            workload_type=constants.APPLICATION_SET,
        )
        cluster_b = dr_helpers.get_current_secondary_cluster_name(
            workload_info[0]["workload_namespace"],
            workload_type=constants.APPLICATION_SET,
        )
        logger.info(f"cluster_a={cluster_a}, cluster_b={cluster_b}")

        scheduling_interval = dr_helpers.get_scheduling_interval(
            workload_info[0]["workload_namespace"],
            workload_type=constants.APPLICATION_SET,
        )
        wait_time = 1.5 * scheduling_interval  # Time in minutes

        logger.info(
            f"Waiting for {wait_time} minutes to run IOs before initial sync check"
        )
        sleep(wait_time * 60)
        self._check_sync_times(workload_info, scheduling_interval)

        self._setup_workload_states(
            workload_info, cluster_a, cluster_b, scheduling_interval
        )

        logger.info(f"Waiting for {wait_time} minutes to run IOs after pre-state setup")
        sleep(wait_time * 60)
        self._check_sync_times(workload_info, scheduling_interval)

        return workload_info, cluster_a, cluster_b, scheduling_interval, wait_time

    def _verify_cleanup_after_dryrun_abort_or_promote(
        self, workload_info, is_promote=False
    ):
        """
        Verify the full cleanup sequence on the old primary after a dryRun is
        either aborted or promoted.

        Args:
            workload_info: List of workload info dicts
            is_promote (bool): True for promote (cleanup current_cluster),
                              False for abort (cleanup failover_cluster)

        Cleanup target:
          - Abort: failover_cluster (delete the dryRun test copy)
          - Promote: current_cluster (delete the old production primary)

        Two passes over workload_info:

        Pass 1 — Step 1 for all DRPCs before proceeding:
          All DRPCs are patched simultaneously before this function is called, so Ramen
          processes them in parallel. The intermediate progression state (Cleaning Up /
          WaitOnUserToCleanUp) is transient — by the time a sequential loop finishes
          Steps 2–5 for workload N, workload N+1 may have already advanced past it.
          Checking Step 1 for all DRPCs upfront guarantees no intermediate state is missed.

          Hub: wait for Cleaning Up (AppSet) or WaitOnUserToCleanUp (DiscoveredApps).
          DiscoveredApps additionally: poll for 60 s to confirm the hold — Ramen must
          not auto-advance to Completed without user-driven workload cleanup.

        Pass 2 — Steps 2–5 per workload:
          2. cleanup_cluster: wait_for_all_resources_deletion — pods deleted first, then
             Ramen transitions VRG to secondary (which triggers dryRun snapshot cleanup
             and releases PVCs), then PVCs and PVs are confirmed gone. VRG secondary is
             asserted internally before PVC deletion, matching Ramen's actual sequence.
          3. cleanup_cluster: VRG annotation "false" confirmed (120s).
          4. Hub: wait for Completed (120s — expected immediately after cleanup finishes).
          5. Hub: assert DRPC annotation test-failover-dryrun is absent — Ramen deletes
             it (not sets to false) on the DRPC upon successful cleanup.
        """
        # Pass 1: verify intermediate progression state for all DRPCs before
        # any long per-workload waits can cause later DRPCs to miss their transient state.
        action = "promote" if is_promote else "abort"
        logger.info("=" * 80)
        logger.info(
            f"DRYRUN: Verifying cleanup after dryRun {action} for {len(workload_info)} workloads"
        )
        logger.info("=" * 80)

        # Log all workloads being processed
        discovered_count = sum(1 for info in workload_info if info["is_discovered"])
        appset_count = len(workload_info) - discovered_count
        logger.info(
            f"Pass 1: Checking progression status for {appset_count} AppSet workloads "
            f"and {discovered_count} DiscoveredApps workloads"
        )
        for idx, info in enumerate(workload_info, 1):
            wl_type = "DiscoveredApps" if info["is_discovered"] else "AppSet"
            logger.info(
                f"  [{idx}/{len(workload_info)}] {info['drpc_resource_name']} ({wl_type})"
            )

        config.switch_acm_ctx()
        for info in workload_info:
            drpc_obj: DRPC = info["drpc_obj"]
            name = info["drpc_resource_name"]
            is_discovered = info["is_discovered"]

            # Step 1: Hub — intermediate progression state confirms cleanup has started.
            if is_discovered:
                logger.info(
                    f"Waiting for DRPC {name} in namespace {info['drpc_namespace']} "
                    f"to reach progression status: {constants.STATUS_WAITFORUSERTOCLEANUP}"
                )
                drpc_obj.wait_for_progression_status(
                    constants.STATUS_WAITFORUSERTOCLEANUP, timeout=300
                )
                # Continuously poll for 60 s to confirm the hold — a single re-read is
                # not enough because Ramen could auto-advance to Completed between polls.
                # Every sample must equal WaitOnUserToCleanUp; the first deviation fails.
                # TimeoutExpiredError after 60s means the status held (success condition).
                logger.info(
                    f"DRPC {name} in namespace {info['drpc_namespace']} "
                    f"reached {constants.STATUS_WAITFORUSERTOCLEANUP} — "
                    f"polling for 60 s to confirm it does not auto-advance"
                )
                sampler = TimeoutSampler(
                    timeout=60, sleep=5, func=drpc_obj.get_progression_status
                )
                try:
                    for actual in sampler:
                        assert actual == constants.STATUS_WAITFORUSERTOCLEANUP, (
                            f"DRPC {name} advanced past "
                            f"{constants.STATUS_WAITFORUSERTOCLEANUP} to {actual!r} "
                            f"without workload cleanup — Ramen must not auto-complete "
                            f"this state"
                        )
                except sampler.timeout_exc_cls:
                    # Re-raise if sampler never ran or func call failed
                    if sampler.attempt == 0 or sampler.last_exception is not None:
                        raise
                    # Timeout with successful iterations = status held for 60s
                    logger.info(
                        f"DRPC {name} in namespace {info['drpc_namespace']} "
                        f"confirmed {constants.STATUS_WAITFORUSERTOCLEANUP} "
                        f"held for 60 s without auto-advancing"
                    )
            else:
                logger.info(
                    f"Waiting for DRPC {name} in namespace {info['drpc_namespace']} "
                    f"to reach progression status: {constants.STATUS_CLEANING_UP}"
                )
                drpc_obj.wait_for_progression_status(
                    constants.STATUS_CLEANING_UP, timeout=300
                )
                logger.info(
                    f"DRPC {name} in namespace {info['drpc_namespace']} "
                    f"reached {constants.STATUS_CLEANING_UP}"
                )

        # Delete DiscoveredApps workload manifests on cleanup cluster using existing helper
        discovered_apps_to_cleanup = [
            info for info in workload_info if info["is_discovered"]
        ]
        logger.info(
            f"Pass 1.5: Performing cleanup for {len(discovered_apps_to_cleanup)} DiscoveredApps workloads"
        )
        for idx, info in enumerate(discovered_apps_to_cleanup, 1):
            cleanup_cluster = (
                info["current_cluster"] if is_promote else info["failover_cluster"]
            )
            logger.info(
                f"  [{idx}/{len(discovered_apps_to_cleanup)}] Doing discovered apps cleanup "
                f"for DRPC {info['drpc_resource_name']} on {cleanup_cluster}"
            )
            dr_helpers.do_discovered_apps_cleanup(
                drpc_name=info["placement_name"],
                old_primary=cleanup_cluster,
                workload_namespace=info["workload_namespace"],
                workload_dir=info["workload"].workload_dir,
                vrg_name=info["vrg_name"],
            )

        # Pass 2: per-workload cleanup verification (Steps 2–5).
        logger.info(
            f"Pass 2: Verifying resource deletion and VRG state for all {len(workload_info)} workloads"
        )
        config.switch_acm_ctx()
        for idx, info in enumerate(workload_info, 1):
            logger.info(
                f"  [{idx}/{len(workload_info)}] Verifying cleanup for DRPC {info['drpc_resource_name']}"
            )
            vrg_name = info["vrg_name"]
            vrg_namespace = info["vrg_namespace"]
            is_discovered = info["is_discovered"]
            drpc_obj: DRPC = info["drpc_obj"]
            name = info["drpc_resource_name"]

            # Determine cleanup cluster based on action type
            cleanup_cluster = (
                info["current_cluster"] if is_promote else info["failover_cluster"]
            )

            # Step 2: cleanup_cluster — workload deletion, VRG → secondary, PVCs/PVs gone.
            # vrg_name is required for DiscoveredApps: all workloads share openshift-dr-ops,
            # so omitting it would match any VRG in the namespace instead of this workload's.
            config.switch_to_cluster_by_name(cleanup_cluster)
            logger.info(
                f"Waiting for workload + replication resource deletion for DRPC {name} "
                f"in namespace {info['drpc_namespace']} on {cleanup_cluster}"
            )

            # Log VRG state and DRPC progression before waiting for deletion
            config.switch_acm_ctx()
            progression_status = drpc_obj.get_progression_status()
            logger.info(
                f"Before deletion wait - DRPC {name} progression status: {progression_status}"
            )
            config.switch_to_cluster_by_name(cleanup_cluster)
            try:
                vrg_state = dr_helpers.get_vrg_state(
                    vrg_name=vrg_name, namespace=vrg_namespace
                )
                logger.info(
                    f"Before deletion wait - VRG {vrg_name} in namespace {vrg_namespace} "
                    f"on {cleanup_cluster} state: {vrg_state}"
                )
            except Exception as e:
                logger.warning(
                    f"Could not get VRG state for {vrg_name} in {vrg_namespace}: {e}"
                )

            # Log existing resources before deletion wait
            from ocs_ci.ocs.resources.pod import get_all_pods
            from ocs_ci.ocs.resources.pvc import get_all_pvcs

            try:
                pods = get_all_pods(namespace=info["workload_namespace"])
                pvcs = get_all_pvcs(namespace=info["workload_namespace"])
                logger.info(
                    f"Before deletion wait - namespace {info['workload_namespace']} "
                    f"on {cleanup_cluster} has {len(pods)} pods, {len(pvcs)} PVCs"
                )
                if pods:
                    pod_names = [p.name for p in pods[:5]]  # Log first 5
                    logger.info(f"Sample pods: {pod_names}")
            except Exception as e:
                logger.warning(f"Could not get pod/PVC count: {e}")

            dr_helpers.wait_for_all_resources_deletion(
                info["workload_namespace"],
                discovered_apps=is_discovered,
                vrg_name=vrg_name,
            )

            # Step 3: cleanup_cluster — VRG annotation must be "false", not deleted.
            # ManifestWork cannot propagate key deletions to the spoke, so Ramen sets
            # the annotation to "false" rather than removing it.
            logger.info(
                f"Verifying VRG {vrg_name} in namespace {vrg_namespace} has "
                f"annotation {constants.DRPC_TEST_FAILOVER_DRYRUN_ANNOTATION!r} = 'false' "
                f"on {cleanup_cluster} for DRPC {name}"
            )
            dr_helpers.get_vrg_annotation(
                vrg_name=vrg_name,
                vrg_namespace=vrg_namespace,
                annotation_key=constants.DRPC_TEST_FAILOVER_DRYRUN_ANNOTATION,
                expected_value="false",
                timeout=120,
            )

            # Step 4: Hub — Completed is set after cleanupTestFailoverAnnotation() runs,
            # so 120s is sufficient once VRG secondary and annotation are confirmed.
            config.switch_acm_ctx()
            logger.info(
                f"Waiting for DRPC {name} in namespace {info['drpc_namespace']} "
                f"to reach progression status: {constants.STATUS_COMPLETED}"
            )
            drpc_obj.wait_for_progression_status(
                constants.STATUS_COMPLETED, timeout=120
            )
            logger.info(
                f"DRPC {name} in namespace {info['drpc_namespace']} "
                f"reached {constants.STATUS_COMPLETED}"
            )

            # Step 5: Hub — DRPC annotation must be absent (deleted, not set to "false",
            # unlike the VRG annotation). Completed progression is a post-condition of
            # cleanupTestFailoverAnnotation(), so a single read is sufficient here.
            drpc_annotation = drpc_obj.get_dryrun_annotation()
            assert drpc_annotation is None, (
                f"DRPC {name} still carries annotation "
                f"{constants.DRPC_TEST_FAILOVER_DRYRUN_ANNOTATION!r} = {drpc_annotation!r} "
                f"after progression reached {constants.STATUS_COMPLETED} — "
                f"Ramen must delete this annotation on cleanup completion"
            )
            logger.info(
                f"DRPC {name} in namespace {info['drpc_namespace']} "
                f"annotation {constants.DRPC_TEST_FAILOVER_DRYRUN_ANNOTATION!r} "
                f"confirmed absent after cleanup"
            )

    @pytest.mark.parametrize(argnames=["via_ui"], argvalues=via_ui_params)
    @pytest.mark.parametrize(argnames=["pvc_interface"], argvalues=params)
    def test_dryrun_failover_abort(
        self,
        request,
        pvc_interface,
        via_ui,
        setup_acm_ui,
        dr_workload,
        discovered_apps_dr_workload,
    ):
        """
        Verify dryRun failover abort across Deployed, FailedOver, and Relocated pre-states
        for both AppSet and DiscoveredApps workloads. Runs in two stages.
        No node shutdown in either stage — abort never requires a cluster to be down.
        Runs via CLI by default; via_ui=True uses Protected Applications UI (ODF >= 5.1).

        Stage 1 — Abort Deployed pre-state ([0] AppSet / [3] DiscoveredApps, on cluster_a):
          1. dryRun [0, 3] (running on cluster_a) → cluster_b
          2. Verify dryRun active on both cluster_a (current) and cluster_b (failover)
          3. Abort: roll back [0, 3] to Deployed state — action:null, failoverCluster:null
          4. Verify cleanup on cluster_b (dryRun copy): workload deletion, VRG secondary,
             VRG annotation "false", DRPC Completed
          5. Verify [0, 3] intact on cluster_a (unchanged — abort never moves workloads)
          6. Sync check for [0, 3]

        Stage 2 — Abort FailedOver + Relocated pre-states ([1, 2, 4, 5], on cluster_b):
          1. dryRun [1, 2, 4, 5] (running on cluster_b) → cluster_a
          2. Verify dryRun active on both cluster_b (current) and cluster_a (failover)
          3. Abort: roll back each DRPC to its pre-dryRun state —
             [1][4] FailedOver: action:Failover · [2][5] Relocated: action:Relocate
          4. Verify cleanup on cluster_a (dryRun copy): workload deletion, VRG secondary,
             VRG annotation "false", DRPC Completed
          5. Verify [1, 2, 4, 5] intact on cluster_b (unchanged)
          6. Final sync check for all 6
        """
        acm_obj = AcmAddClusters() if via_ui else None
        workload_info, cluster_a, cluster_b, scheduling_interval, wait_time = (
            self._setup_dryrun(pvc_interface, dr_workload, discovered_apps_dr_workload)
        )

        # Abort any active dryRun before the workload fixtures clean up
        request.addfinalizer(lambda: self._abort_dryrun_if_active(workload_info))

        # ── Stage 1: dryRun [0, 3] (Deployed on cluster_a) → cluster_b, abort ──────────

        stage1_infos = [workload_info[i] for i in [0, 3]]
        logger.info(
            f"Stage 1: triggering dryRun failover for "
            f"[{stage1_infos[0]['drpc_resource_name']}, "
            f"{stage1_infos[1]['drpc_resource_name']}] to {cluster_b}"
        )
        self._trigger_dryrun(
            stage1_infos, cluster_a, cluster_b, via_ui=via_ui, acm_obj=acm_obj
        )
        self._verify_dryrun_active(stage1_infos, pvc_interface)

        # Abort [0, 3] — Deployed pre-state: clear action and failoverCluster entirely
        logger.info("=" * 80)
        logger.info(
            f"ABORT: Stage 1 - aborting dryRun for [0, 3] — "
            f"rolling back to Deployed state on {cluster_a} via "
            f"{'UI' if via_ui else 'CLI'}"
        )
        logger.info("=" * 80)
        self._abort_dryrun(stage1_infos, via_ui=via_ui, acm_obj=acm_obj)

        self._verify_cleanup_after_dryrun_abort_or_promote(stage1_infos)

        # Abort never moves workloads — verify [0, 3] remain on cluster_a unchanged.
        config.switch_to_cluster_by_name(cluster_a)
        for info in stage1_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        logger.info(f"Waiting for {wait_time} minutes to run IOs after stage 1 abort")
        sleep(wait_time * 60)
        self._check_sync_times(stage1_infos, scheduling_interval)

        # ── Stage 2: dryRun [1, 2, 4, 5] (FailedOver + Relocated on cluster_b) → cluster_a ──

        stage2_infos = [workload_info[i] for i in [1, 2, 4, 5]]
        logger.info(
            f"Stage 2: triggering dryRun failover for "
            f"[{', '.join(i['drpc_resource_name'] for i in stage2_infos)}] to {cluster_a}"
        )
        self._trigger_dryrun(
            stage2_infos, cluster_a, cluster_b, via_ui=via_ui, acm_obj=acm_obj
        )
        self._verify_dryrun_active(stage2_infos, pvc_interface)

        # Abort [1, 2, 4, 5] — FailedOver gets action:Failover, Relocated gets action:Relocate
        logger.info("=" * 80)
        logger.info(
            "ABORT: Stage 2 - aborting dryRun for [1, 2, 4, 5] — "
            f"rolling back to pre-dryRun state via {'UI' if via_ui else 'CLI'}"
        )
        logger.info("=" * 80)
        self._abort_dryrun(stage2_infos, via_ui=via_ui, acm_obj=acm_obj)

        self._verify_cleanup_after_dryrun_abort_or_promote(stage2_infos)

        # Abort never moves workloads — verify [1, 2, 4, 5] remain on cluster_b unchanged.
        config.switch_to_cluster_by_name(cluster_b)
        for info in stage2_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        logger.info(
            f"Waiting for {wait_time} minutes to run IOs and verify final sync times"
        )
        sleep(wait_time * 60)
        self._check_sync_times(workload_info, scheduling_interval)

    @pytest.mark.parametrize(argnames=["via_ui"], argvalues=via_ui_params)
    @pytest.mark.parametrize(argnames=["pvc_interface"], argvalues=params)
    def test_dryrun_failover_promote(
        self,
        request,
        pvc_interface,
        via_ui,
        setup_acm_ui,
        dr_workload,
        discovered_apps_dr_workload,
        nodes_multicluster,
        node_restart_teardown,
    ):
        """
        Verify dryRun failover promote across Deployed, FailedOver, and Relocated
        pre-states for both AppSet and DiscoveredApps workloads. Runs in two stages.
        Runs via CLI by default; via_ui=True uses Protected Applications UI (ODF >= 5.1).

        Stage 1 — Promote without node shutdown ([0] AppSet / [3] DiscoveredApps only):
          1. dryRun [0, 3] (running on cluster_a) → cluster_b
          2. Verify dryRun active on both cluster_a (current) and cluster_b (failover)
          3. Promote: commit as real failover to cluster_b — cluster_a stays up
          4. Verify cleanup on cluster_a (old primary): workload deletion, VRG secondary,
             VRG annotation "false", DRPC Completed
          5. Verify workloads running on cluster_b (new primary)
          6. Sync and backup check for [0, 3]

        Stage 2 — Promote with cluster_b shutdown (all 6 workloads now on cluster_b):
          1. dryRun all 6 → cluster_a
          2. Verify dryRun active on both cluster_b (current) and cluster_a (failover)
          3. Shut down cluster_b (current primary for all 6)
          4. Promote: commit as real failover to cluster_a
          5. Recover cluster_b: start nodes, wait for pods, verify Ceph health
          6. Verify cleanup on cluster_b (old primary): workload deletion, VRG secondary,
             VRG annotation "false", DRPC Completed
          7. Verify all 6 workloads running on cluster_a (new primary)
          8. Final sync and backup check
        """
        acm_obj = AcmAddClusters() if via_ui else None
        workload_info, cluster_a, cluster_b, scheduling_interval, wait_time = (
            self._setup_dryrun(pvc_interface, dr_workload, discovered_apps_dr_workload)
        )

        # Abort any still-active dryRun before the workload fixtures clean up
        request.addfinalizer(lambda: self._abort_dryrun_if_active(workload_info))

        # ── Stage 1: dryRun [0, 3] (Deployed on cluster_a) → cluster_b, promote without shutdown ──

        stage1_infos = [workload_info[i] for i in [0, 3]]
        logger.info(
            f"Stage 1: triggering dryRun failover for "
            f"[{stage1_infos[0]['drpc_resource_name']}, "
            f"{stage1_infos[1]['drpc_resource_name']}] to {cluster_b}"
        )
        self._trigger_dryrun(
            stage1_infos, cluster_a, cluster_b, via_ui=via_ui, acm_obj=acm_obj
        )
        self._verify_dryrun_active(stage1_infos, pvc_interface)

        # Promote [0, 3] to cluster_b — no node shutdown, cluster_a stays up
        logger.info("=" * 80)
        logger.info(
            f"PROMOTE: Stage 1 - promoting dryRun for [0, 3] — committing as real "
            f"failover to {cluster_b} via {'UI' if via_ui else 'CLI'}"
        )
        logger.info("=" * 80)
        self._promote_dryrun(stage1_infos, via_ui=via_ui, acm_obj=acm_obj)

        self._verify_cleanup_after_dryrun_abort_or_promote(
            stage1_infos, is_promote=True
        )

        config.switch_to_cluster_by_name(cluster_b)
        for info in stage1_infos:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        for info in stage1_infos:
            info["current_cluster"] = cluster_b

        # Verify data protection resumed for [0, 3] after promote
        logger.info(f"Waiting for {wait_time} minutes to run IOs after stage 1 promote")
        sleep(wait_time * 60)
        self._check_sync_times(stage1_infos, scheduling_interval)

        # ── Stage 2: dryRun all 6 → cluster_a, shut down cluster_b, promote ──

        logger.info(
            f"Stage 2: all 6 workloads are now on {cluster_b} — "
            f"triggering dryRun failover for all 6 to {cluster_a}"
        )
        self._trigger_dryrun(
            workload_info, cluster_a, cluster_b, via_ui=via_ui, acm_obj=acm_obj
        )
        self._verify_dryrun_active(workload_info, pvc_interface)

        # Shut down cluster_b — current primary for all 6 workloads
        config.switch_to_cluster_by_name(cluster_b)
        cluster_b_index = config.cur_index
        cluster_b_nodes = get_node_objs()
        logger.info(f"Stage 2: stopping nodes of {cluster_b} before promote")
        nodes_multicluster[cluster_b_index].stop_nodes(cluster_b_nodes)

        # Promote all 6 to cluster_a
        logger.info("=" * 80)
        logger.info(
            f"PROMOTE: Stage 2 - promoting dryRun for all 6 — committing as real "
            f"failover to {cluster_a} via {'UI' if via_ui else 'CLI'}"
        )
        logger.info("=" * 80)
        self._promote_dryrun(workload_info, via_ui=via_ui, acm_obj=acm_obj)

        # Recover cluster_b — must be up before verifying cleanup since
        # workload deletion and VRG state are checked on cluster_b (old primary)
        logger.info(
            f"Waiting for {wait_time} minutes before starting nodes of {cluster_b}"
        )
        sleep(wait_time * 60)
        nodes_multicluster[cluster_b_index].start_nodes(cluster_b_nodes)
        config.switch_to_cluster_by_name(cluster_b)
        wait_for_nodes_status([node.name for node in cluster_b_nodes])
        sleep(180)
        assert wait_for_pods_to_be_running(
            timeout=720
        ), "Not all pods reached Running state after cluster_b recovery"
        ceph_health_check()

        self._verify_cleanup_after_dryrun_abort_or_promote(
            workload_info, is_promote=True
        )

        config.switch_to_cluster_by_name(cluster_a)
        for info in workload_info:
            is_discovered = info["is_discovered"]
            dr_helpers.wait_for_all_resources_creation(
                info["workload_pvc_count"],
                info["workload_pod_count"],
                info["workload_namespace"],
                timeout=1200 if is_discovered else 900,
                discovered_apps=is_discovered,
                vrg_name=info["placement_name"] if is_discovered else "",
                performed_dr_action=True,
            )

        logger.info(
            f"Waiting for {wait_time} minutes to run IOs and verify final sync times"
        )
        sleep(wait_time * 60)
        self._check_sync_times(workload_info, scheduling_interval)
