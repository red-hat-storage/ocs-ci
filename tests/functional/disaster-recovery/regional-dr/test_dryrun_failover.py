import logging
from concurrent.futures import ThreadPoolExecutor
from time import sleep
from typing import Any, Dict

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import rdr, turquoise_squad
from ocs_ci.framework.testlib import skipif_ocs_version
from ocs_ci.helpers import dr_helpers
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.node import get_node_objs, wait_for_nodes_status
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs.resources.pod import get_all_pods, wait_for_pods_to_be_running
from ocs_ci.ocs.resources.pvc import get_all_pvcs
from ocs_ci.utility.utils import TimeoutSampler, ceph_health_check

logger = logging.getLogger(__name__)


@rdr
@turquoise_squad
@skipif_ocs_version("<4.22")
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
        # pytest.param(
        #     constants.CEPHFILESYSTEM,
        #     marks=[pytest.mark.tier1, pytest.mark.polarion_id("OCS-XXXX")],
        #     id="cephfs",
        # ),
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
            # DR state annotations captured in _trigger_dryrun, before dryRun
            # starts. Ramen reports them as empty while a dryRun is active.
            last_action=None,
            last_app_deployment_cluster=None,
            # True once a real failover/relocate has landed this workload on its
            # current cluster. For CG-CephFS that cluster then holds two snapshot
            # sets (restored + newly replicated), so wait_for_all_resources_creation
            # must expect 2x the PVC count. Deployed workloads hold only one set.
            performed_dr_action=False,
        )

    def _check_sync_times(self, workload_info, scheduling_interval):
        """
        Verify lastGroupSyncTime (all workloads) and lastKubeObjectProtectionTime
        (DiscoveredApps only) have advanced since the previously recorded value,
        confirming data protection is active on the current primary.

        Each helper switches to ACM context internally and restores context on
        return or exception via try/finally guards within the helper functions.
        """
        for info in workload_info:
            logger.info(f"Checking lastGroupSyncTime for {info['drpc_resource_name']}")
            info["last_group_sync_time"] = dr_helpers.verify_last_group_sync_time(
                info["drpc_obj"],
                scheduling_interval,
                info["last_group_sync_time"],
            )
            if info["is_discovered"]:
                logger.info(
                    f"Checking lastKubeObjectProtectionTime for {info['drpc_resource_name']}"
                )
                info["last_kubeobj_time"] = (
                    dr_helpers.verify_last_kubeobject_protection_time(
                        info["drpc_obj"],
                        info["workload"].kubeobject_capture_interval_int,
                        info["last_kubeobj_time"],
                    )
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
        # Safe to parallelise only because dr_helpers.failover does hub-only work here
        # (skip_odf_cli_validation=True); ocs-ci's cluster context is global, not thread-local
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
            info["performed_dr_action"] = True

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
            info["performed_dr_action"] = True

        logger.info("Pre-dryRun DR states setup completed successfully")

    def _abort_dryrun_if_active(self, workload_info):
        """
        Best-effort abort of any dryRun still set on the DRPCs, so the
        workload fixtures can tear down against a clean DR state.

        Triggers on spec.dryRun rather than on progression TestingFailover: a
        test that fails between the dryRun patch and that progression leaves
        the flag set without ever reaching it, and such a DRPC still has to be
        rolled back.

        Args:
            workload_info (list): Workload info dicts

        """
        config.switch_acm_ctx()
        for info in workload_info:
            try:
                drpc_obj: DRPC = info["drpc_obj"]
                vrg_namespace = info["vrg_namespace"]
                vrg_name = info["vrg_name"]
                is_discovered = info.get("is_discovered", False)
                # Use .get() so a pre-trigger failure in the finalizer doesn't KeyError.
                failover_cluster = info.get("failover_cluster")
                if not drpc_obj.log_drpc_spec_fields(context="at finalizer entry")[
                    "dryRun"
                ]:
                    continue

                logger.info(
                    f"Aborting active dryRun on DRPC {info['drpc_resource_name']}"
                )
                drpc_obj.patch(
                    params=drpc_obj.get_abort_dryrun_patch(
                        last_action=info.get("last_action"),
                        last_app_deployment_cluster=info.get(
                            "last_app_deployment_cluster"
                        ),
                    ),
                    format_type="merge",
                )
                drpc_obj.log_drpc_spec_fields(context="after finalizer dryRun abort")

                # Abort deletes the dryRun copy from the failover cluster.
                # DiscoveredApps park at WaitOnUserToCleanUp until that is done
                # by hand; AppSet is handled by Ramen and goes to Completed.
                if is_discovered:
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

    def _promote_dryrun_if_active(
        self, workload_info, shutdown_state, nodes_multicluster
    ):
        """
        Best-effort recovery for the promote test: bring back any cluster the
        test powered off, then commit any dryRun still in progress by patching
        dryRun:false.

        Promote is used here rather than abort because an abort would roll the
        DRPC back to its pre-dryRun state, undoing a failover this test may
        have already committed.

        Nodes are restarted here rather than left to node_restart_teardown:
        finalizers added with request.addfinalizer run before fixture
        teardown, so without this the DRPC would be patched while its cluster
        is still down. If the cluster does not come back, returns immediately
        rather than running work that cannot succeed without it.

        Args:
            workload_info (list): Workload info dicts
            shutdown_state (dict): Populated by the test before powering a
                cluster off, with keys "cluster", "index" and "nodes". Empty
                when no cluster was shut down.
            nodes_multicluster (list): Per-cluster Nodes objects

        """
        if shutdown_state:
            cluster = shutdown_state["cluster"]
            try:
                logger.info(f"Finalizer: starting nodes of {cluster}")
                # Switch first: start_nodes waits for NODE_READY internally and
                # resolves node names against the current cluster context.
                config.switch_to_cluster_by_name(cluster)
                nodes_multicluster[shutdown_state["index"]].start_nodes(
                    shutdown_state["nodes"]
                )
                wait_for_nodes_status([node.name for node in shutdown_state["nodes"]])
            except Exception:
                # Everything below needs this cluster reachable: a promoted
                # DiscoveredApps DRPC parks until its workload is deleted
                # there, and oc delete against a dead API hangs rather than
                # failing fast. Give up now instead of spending the teardown
                # budget on calls that cannot succeed.
                logger.error(
                    f"Finalizer: {cluster} did not come back online — skipping "
                    f"dryRun promote and cleanup for all workloads",
                    exc_info=True,
                )
                return
            if not wait_for_pods_to_be_running(timeout=720):
                # Nodes are Ready so the API is usable; the DRPC work below can
                # still run even if storage pods are lagging.
                logger.warning(
                    f"Finalizer: not all pods on {cluster} reached Running — "
                    f"continuing with dryRun promote anyway"
                )

        config.switch_acm_ctx()
        for info in workload_info:
            try:
                drpc_obj: DRPC = info["drpc_obj"]
                if not drpc_obj.log_drpc_spec_fields(context="at finalizer entry")[
                    "dryRun"
                ]:
                    continue

                logger.info(
                    f"Promoting active dryRun on DRPC {info['drpc_resource_name']}"
                )
                drpc_obj.patch(params='{"spec":{"dryRun":false}}', format_type="merge")
                drpc_obj.log_drpc_spec_fields(context="after finalizer dryRun promote")

                # Promote commits a real failover, so the workload has to go
                # from the cluster it came from. DiscoveredApps park at
                # WaitOnUserToCleanUp until that is done by hand; without this
                # the wait for Completed below could never be satisfied.
                # current_cluster is only updated once a stage finishes, so it
                # still names the old primary when a stage failed part way.
                if info["is_discovered"]:
                    old_primary = info.get("current_cluster")
                    logger.info(
                        f"Doing discovered apps cleanup for {info['drpc_resource_name']} "
                        f"on {old_primary}"
                    )
                    dr_helpers.do_discovered_apps_cleanup(
                        drpc_name=info["placement_name"],
                        old_primary=old_primary,
                        workload_namespace=info["workload_namespace"],
                        workload_dir=info["workload"].workload_dir,
                        vrg_name=info["vrg_name"],
                    )

                drpc_obj.wait_for_progression_status(
                    constants.STATUS_COMPLETED, timeout=900
                )
            except Exception:
                logger.warning(
                    f"Could not promote dryRun on DRPC {info['drpc_resource_name']} during finalizer run",
                    exc_info=True,
                )

    def _wait_for_deletion_to_begin(self, kind, fetch, namespace, cluster, timeout):
        """
        Poll until every resource returned by `fetch` is gone or carries a
        deletionTimestamp, i.e. deletion has actually begun.

        volsync resources are skipped. For CephFS workloads volsync owns the
        replication pods and PVCs in the workload namespace; they are not part
        of the dryRun copy and are not torn down on this schedule, so counting
        them would fail every CephFS run. Same name prefixes the rest of
        dr_helpers uses (see dr_helpers.wait_for_all_resources_deletion and
        get_backend_volumes_for_pvcs).

        Args:
            kind (str): Resource kind, for log and failure messages
            fetch (callable): Returns the current list of resource dicts
            namespace (str): Namespace being checked, for messages
            cluster (str): Cluster being checked, for messages
            timeout (int): Seconds to wait for deletion to begin

        Raises:
            AssertionError: If any resource is still alive and not terminating

        """
        logger.info(
            f"Verifying {kind} deletion started in namespace {namespace} on "
            f"{cluster} within {timeout}s"
        )
        sampler = TimeoutSampler(timeout=timeout, sleep=5, func=fetch)
        alive = []
        try:
            for resources in sampler:
                owned = [
                    res
                    for res in resources
                    if not res["metadata"]["name"].startswith(("volsync", "vs-"))
                ]
                alive = [
                    f"{res['metadata']['name']}"
                    f"(phase={res.get('status', {}).get('phase')})"
                    for res in owned
                    if not res["metadata"].get("deletionTimestamp")
                ]
                if not alive:
                    logger.info(
                        f"{kind} deletion started in namespace {namespace} on "
                        f"{cluster}: all {len(owned)} workload resource(s) are "
                        f"deleted or terminating"
                    )
                    return
                logger.info(
                    f"{kind} deletion not started yet in namespace {namespace} "
                    f"on {cluster}, still alive: {alive}"
                )
        except sampler.timeout_exc_cls:
            pass
        # TimeoutSampler swallows exceptions raised by fetch, so a namespace
        # that cannot be read at all would otherwise surface as a misleading
        # "nothing is terminating" with an empty list. Surface the real cause.
        if sampler.last_exception is not None:
            raise AssertionError(
                f"Could not read {kind} in namespace {namespace} on {cluster} "
                f"within {timeout}s: {sampler.last_exception!r}"
            ) from sampler.last_exception
        raise AssertionError(
            f"{kind} deletion did not start in namespace {namespace} on "
            f"{cluster} within {timeout}s. These are neither deleted nor "
            f"terminating: {alive}. The workload on this cluster is not being "
            f"cleaned up"
        )

    def _verify_cleanup_started(
        self,
        namespace,
        cleanup_cluster,
        pod_timeout=180,
        pvc_timeout=180,
        pvc_gone_timeout=1800,
    ):
        """
        Confirm cleanup actually started on the cleanup cluster: pods, then
        PVCs, must be gone or terminating within their respective timeouts.

        Ramen tears the dryRun copy down as soon as the abort or promote is
        processed, so resources still alive well after that are not being
        cleaned up at all. Failing here names the offending resources
        immediately instead of timing out much later in
        wait_for_all_resources_deletion.

        The first two steps get 180s each and return the moment deletion has
        begun, so the budget costs nothing on a healthy run and only buys
        tolerance for a slow Ramen reconcile.

        The third step then waits for the PVCs to actually be gone. Ramen marks
        the VRG secondary only once the pods and PVCs are deleted, so a PVC
        held by a finalizer leaves the VRG at Unknown forever. Checking here
        means that failure is reported as the stuck PVCs it really is, with
        their finalizers named, instead of surfacing later as an unexplained
        "VRG did not reach secondary" inside wait_for_all_resources_deletion.

        It is given the same 1800s budget that wait_for_all_resources_deletion
        already applies to its own PVC wait, so it cannot reject a cleanup that
        the existing checks would have accepted — it only reaches the same
        verdict sooner and with a usable message.

        Both PVC steps are skipped for CephFS, where workload PVCs exist on
        both clusters and are not deleted on cleanup. This mirrors
        wait_for_all_resources_deletion, which gates its own PVC and PV waits
        on the same 'cephfs' not in namespace condition.

        Switches to cleanup_cluster itself and leaves the context there, which
        is what the deletion wait that follows expects.

        Args:
            namespace (str): Workload namespace on the cleanup cluster
            cleanup_cluster (str): Cluster the workload must be removed from
            pod_timeout (int): Seconds to wait for pod deletion to begin
            pvc_timeout (int): Seconds to wait for PVC deletion to begin
            pvc_gone_timeout (int): Seconds to wait for the PVCs to actually be
                deleted, once their deletion has begun

        Raises:
            AssertionError: If pods or PVCs are still alive and not terminating,
                or if the PVCs never finish deleting

        """
        config.switch_to_cluster_by_name(cleanup_cluster)
        self._wait_for_deletion_to_begin(
            kind=constants.POD,
            fetch=lambda: [pod.data for pod in get_all_pods(namespace=namespace)],
            namespace=namespace,
            cluster=cleanup_cluster,
            timeout=pod_timeout,
        )
        if "cephfs" in namespace:
            logger.info(
                f"Skipping PVC deletion check in namespace {namespace}: CephFS "
                f"workload PVCs are retained on both clusters"
            )
            return
        self._wait_for_deletion_to_begin(
            kind=constants.PVC,
            fetch=lambda: get_all_pvcs(namespace=namespace).get("items", []),
            namespace=namespace,
            cluster=cleanup_cluster,
            timeout=pvc_timeout,
        )
        self._wait_for_pvcs_deleted(
            namespace=namespace,
            cluster=cleanup_cluster,
            timeout=pvc_gone_timeout,
        )

    def _wait_for_pvcs_deleted(self, namespace, cluster, timeout):
        """
        Wait until no workload PVC is left in the namespace.

        Ramen transitions the VRG to secondary only after the pods and PVCs of
        the dryRun copy are gone. A PVC held by a finalizer therefore stalls
        the VRG at Unknown indefinitely, and the VRG wait that follows reports
        that stall without saying why. Failing here instead names the PVCs
        still present and the finalizers holding them.

        volsync resources are skipped for the same reason as in
        _wait_for_deletion_to_begin: they are not part of the dryRun copy.

        Args:
            namespace (str): Namespace being checked
            cluster (str): Cluster being checked, for messages
            timeout (int): Seconds to wait for the PVCs to be deleted

        Raises:
            AssertionError: If any workload PVC is still present

        """
        logger.info(
            f"Waiting for all PVCs in namespace {namespace} on {cluster} to be "
            f"deleted within {timeout}s"
        )
        sampler = TimeoutSampler(
            timeout=timeout,
            sleep=10,
            func=lambda: get_all_pvcs(namespace=namespace).get("items", []),
        )
        remaining = []
        try:
            for pvcs in sampler:
                remaining = [
                    pvc["metadata"]
                    for pvc in pvcs
                    if not pvc["metadata"]["name"].startswith(("volsync", "vs-"))
                ]
                if not remaining:
                    logger.info(
                        f"All PVCs in namespace {namespace} on {cluster} are deleted"
                    )
                    return
                # Names only while polling. This runs every 10s for up to the
                # full timeout, so the per-PVC detail is kept for the failure
                # message rather than repeated hundreds of times.
                logger.info(
                    f"{len(remaining)} PVC(s) still present in namespace "
                    f"{namespace} on {cluster}: "
                    f"{[meta['name'] for meta in remaining]}"
                )
        except sampler.timeout_exc_cls:
            pass
        if sampler.last_exception is not None:
            raise AssertionError(
                f"Could not read PVCs in namespace {namespace} on {cluster} "
                f"within {timeout}s: {sampler.last_exception!r}"
            ) from sampler.last_exception
        detail = ", ".join(
            f"{meta['name']}(deletionTimestamp={meta.get('deletionTimestamp')}, "
            f"finalizers={meta.get('finalizers')})"
            for meta in remaining
        )
        # Log the detail as well as raising it. The AssertionError text only
        # reaches the pytest report; the finalizers are the first thing wanted
        # when reading the console log, so put them there too.
        logger.error(
            f"PVCs not deleted in namespace {namespace} on {cluster} after "
            f"{timeout}s: {detail}"
        )
        self._log_pvc_events(namespace, cluster, {m.get("uid") for m in remaining})
        raise AssertionError(
            f"PVCs in namespace {namespace} on {cluster} were not deleted within "
            f"{timeout}s. Ramen marks the VRG secondary only once the pods and "
            f"PVCs are gone, so the VRG will stay Unknown while these remain. "
            f"Still present: {detail}"
        )

    def _log_pvc_events(self, namespace, cluster, pvc_uids):
        """
        Log the events of the PVCs with the given UIDs.

        Called only from the failure path of _wait_for_pvcs_deleted, to record
        what the storage stack said about the PVCs that would not go away
        (detach errors, provisioner messages) before the test aborts. Best
        effort: any failure to read events is logged and ignored so it cannot
        mask the assertion that follows.

        Matched on UID rather than name. These workloads are deployed, moved
        and redeployed in the same namespace during a run, so a PVC name is
        reused by several incarnations and events outlive the object they
        describe. Filtering by name mixes in provisioning events from PVCs
        that were deleted an hour earlier.

        Args:
            namespace (str): Namespace whose PVC events to log
            cluster (str): Cluster being checked, for messages
            pvc_uids (set): UIDs of the PVCs that are still present

        """
        try:
            events = (
                ocp.OCP(kind=constants.EVENT, namespace=namespace)
                .get()
                .get("items", [])
            )
            pvc_events = [
                event
                for event in events
                if event.get("involvedObject", {}).get("kind") == constants.PVC
                and event.get("involvedObject", {}).get("uid") in pvc_uids
            ]
            if not pvc_events:
                logger.warning(
                    f"No events found for the PVCs still present in namespace "
                    f"{namespace} on {cluster}. Kubernetes emits no event while "
                    f"an object waits on a finalizer, so this is expected when "
                    f"the finalizers alone are holding them"
                )
                return
            # Oldest first, so the originating failure reads before its repeats.
            pvc_events.sort(key=lambda event: event.get("lastTimestamp") or "")
            logger.info(
                f"Events for the {len(pvc_uids)} PVC(s) still present in "
                f"namespace {namespace} on {cluster} ({len(pvc_events)} events):"
            )
            for event in pvc_events:
                logger.info(
                    f"  {event.get('lastTimestamp')} "
                    f"{event['involvedObject'].get('name')} "
                    f"[{event.get('type')}/{event.get('reason')}] "
                    f"x{event.get('count')}: {event.get('message')}"
                )
        except Exception as e:
            logger.warning(
                f"Could not read PVC events in namespace {namespace} on "
                f"{cluster}: {e}"
            )

    def _verify_cephfs_replication_restored(
        self, workload_info, pvc_interface, primary_cluster, secondary_cluster
    ):
        """
        Confirm the volsync replication pair is healthy again once a dryRun
        has ended and the workloads have had time to settle.

        During a dryRun both VRGs are primary, so volsync runs a
        ReplicationSource on the dryRun cluster and that cluster has no
        ReplicationDestination for the real primary to replicate into — no
        sync can complete while the dryRun is active. Afterwards the pair must
        settle back to exactly one source and one destination, which is the
        precondition for lastGroupSyncTime advancing. Call this after the
        post-action wait, so replication has had the same settling time the
        sync check gets, and just before the sync check, so a pair that never
        re-formed is named here instead of surfacing as a sync-time timeout.

        Mirrors the checks the normal CephFS failover test makes after a DR
        action (see test_failover_and_relocate.py).

        Returns immediately for RBD, which replicates through
        VolumeReplication and has no ReplicationSource/Destination resources.

        Args:
            workload_info (list): Workload info dicts
            pvc_interface (str): CEPHBLOCKPOOL or CEPHFILESYSTEM
            primary_cluster (str): Cluster expected to be sending
            secondary_cluster (str): Cluster expected to be receiving

        Raises:
            TimeoutExpiredError: If either side does not reach the expected
                replication resource counts

        """
        if pvc_interface != constants.CEPHFILESYSTEM:
            return

        logger.info("=" * 80)
        logger.info(
            f"Verifying CephFS replication topology restored for "
            f"{len(workload_info)} workloads"
        )
        logger.info("=" * 80)
        for info in workload_info:
            namespace = info["workload_namespace"]
            count = info["workload_pvc_count"]
            primary = primary_cluster
            secondary = secondary_cluster

            logger.info(
                f"[{info['drpc_resource_name']}] Expecting {count} "
                f"{constants.REPLICATION_SOURCE} on {primary} and {count} "
                f"{constants.REPLICATIONDESTINATION} on {secondary}"
            )

            # Primary: sync resumed — one ReplicationSource per PVC and no
            # ReplicationDestination left over from any earlier role.
            config.switch_to_cluster_by_name(primary)
            cg_enabled = dr_helpers.is_cg_cephfs_enabled()
            dr_helpers.wait_for_resource_count(
                kind=constants.REPLICATION_SOURCE,
                namespace=namespace,
                expected_count=count,
                timeout=900,
            )
            if cg_enabled:
                dr_helpers.wait_for_resource_existence(
                    kind=constants.REPLICATION_GROUP_SOURCE,
                    namespace=namespace,
                    should_exist=True,
                    timeout=900,
                )
            dr_helpers.wait_for_replication_destinations_deletion(
                namespace, timeout=900
            )

            # Secondary: receiving again — one ReplicationDestination per PVC
            # and the ReplicationSource the dryRun created is gone.
            config.switch_to_cluster_by_name(secondary)
            cg_enabled = dr_helpers.is_cg_cephfs_enabled()
            dr_helpers.wait_for_replication_destinations_creation(
                count, namespace, timeout=900
            )
            if cg_enabled:
                dr_helpers.wait_for_resource_existence(
                    kind=constants.REPLICATION_GROUP_DESTINATION,
                    namespace=namespace,
                    should_exist=True,
                    timeout=900,
                )
            dr_helpers.wait_for_resource_count(
                kind=constants.REPLICATION_SOURCE,
                namespace=namespace,
                expected_count=0,
                timeout=900,
            )
            logger.info(
                f"[{info['drpc_resource_name']}] CephFS replication topology "
                f"restored: source on {primary}, destination on {secondary}"
            )

    def _trigger_dryrun(self, workload_info, cluster_a, cluster_b):
        """
        Patch the given DRPCs to start dryRun failover, then wait for every
        DRPC to reach progression status TestingFailover before returning.
        failover_cluster is set to the cluster opposite to current_cluster for
        each workload and stored back into the info dict for later use.

        The last-action and last-app-deployment-cluster annotations are
        captured here, before the dryRun patch is applied. Ramen reports both
        as empty while a dryRun is in progress, so reading them at abort time
        produces a "Deployed" rollback patch (action:null, failoverCluster:null)
        for every workload — which makes Ramen move a FailedOver or Relocated
        workload back to its preferred cluster instead of aborting.
        """
        logger.info("=" * 80)
        logger.info(f"DRYRUN: Triggering dryRun failover on {len(workload_info)} DRPCs")
        logger.info("=" * 80)
        config.switch_acm_ctx()
        for info in workload_info:
            drpc_obj: DRPC = info["drpc_obj"]
            failover_cluster = (
                cluster_b if info["current_cluster"] == cluster_a else cluster_a
            )
            info["failover_cluster"] = failover_cluster
            # Capture the pre-dryRun DR state used to build the abort patch.
            (
                info["last_action"],
                info["last_app_deployment_cluster"],
            ) = drpc_obj.get_pre_dryrun_state()
            logger.info(
                f"Triggering dryRun failover for DRPC {info['drpc_resource_name']} "
                f"in namespace {info['drpc_namespace']}: "
                f"current={info['current_cluster']}, failoverCluster={failover_cluster}"
            )
            if info["is_discovered"]:
                params = (
                    f'{{"spec":{{"action":"{constants.ACTION_FAILOVER}",'
                    f'"failoverCluster":"{failover_cluster}",'
                    f'"preferredCluster":"{info["current_cluster"]}",'
                    f'"dryRun":true}}}}'
                )
            else:
                params = (
                    f'{{"spec":{{"action":"{constants.ACTION_FAILOVER}",'
                    f'"failoverCluster":"{failover_cluster}",'
                    f'"dryRun":true}}}}'
                )
            assert drpc_obj.patch(
                params=params, format_type="merge"
            ), f"Failed to patch DRPC {info['drpc_resource_name']} for dryRun"
            drpc_obj.log_drpc_spec_fields(context="after dryRun trigger")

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
            drpc_obj.wait_for_progression_status(
                constants.STATUS_TESTING_FAILOVER, timeout=900
            )
            logger.info(
                f"DRPC {info['drpc_resource_name']} in namespace {info['drpc_namespace']} "
                f"reached {constants.STATUS_TESTING_FAILOVER}"
            )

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
                # The real primary is already running, so nothing here should
                # take long. Without this the helper default of 3600s applies
                # and a mismatch costs a full hour before it is reported.
                timeout=900,
                discovered_apps=is_discovered,
                vrg_name=vrg_name if is_discovered else "",
                # The real primary is untouched by the dryRun, so its resource
                # counts reflect its own DR history, not the dryRun.
                performed_dr_action=info["performed_dr_action"],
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
                # The dryRun copy is restored from the replicated snapshots, so
                # this cluster looks like a post-failover primary.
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

    def _wait_for_cleanup_progression(self, workload_info):
        """
        Wait for every DRPC to report that cleanup has started.

        Hub-only: reads DRPC progression, so it works while a managed cluster
        is still down. AppSet DRPCs must reach Cleaning Up; DiscoveredApps
        DRPCs must reach WaitOnUserToCleanUp and then hold there for 60 s,
        proving Ramen does not auto-advance without user-driven cleanup.

        Done for all DRPCs up front rather than per workload. They are all
        patched together, so Ramen processes them in parallel: Cleaning Up is
        a passing state for AppSet, and a sequential per-workload loop would
        let later DRPCs move past it unobserved.

        Leaves the context on the hub.

        Args:
            workload_info (list): Workload info dicts

        Raises:
            AssertionError: If a DRPC does not reach its expected progression,
                or a DiscoveredApps DRPC advances during the 60 s hold

        """
        discovered_count = sum(1 for info in workload_info if info["is_discovered"])
        appset_count = len(workload_info) - discovered_count
        logger.info(
            f"Checking cleanup progression for {appset_count} AppSet workloads "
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

            if info["is_discovered"]:
                logger.info(
                    f"Waiting for DRPC {name} in namespace {info['drpc_namespace']} "
                    f"to reach progression status: {constants.STATUS_WAITFORUSERTOCLEANUP}"
                )
                drpc_obj.wait_for_progression_status(
                    constants.STATUS_WAITFORUSERTOCLEANUP, timeout=600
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
                    constants.STATUS_CLEANING_UP, timeout=600
                )
                logger.info(
                    f"DRPC {name} in namespace {info['drpc_namespace']} "
                    f"reached {constants.STATUS_CLEANING_UP}"
                )

    def _verify_cleanup_after_dryrun_abort_or_promote(
        self, workload_info, is_promote=False, skip_progression_check=False
    ):
        """
        Verify the full cleanup sequence on the old primary after a dryRun is
        either aborted or promoted.

        Args:
            workload_info: List of workload info dicts
            is_promote (bool): True for promote (cleanup current_cluster),
                              False for abort (cleanup failover_cluster)
            skip_progression_check (bool): True when the caller already ran
                _wait_for_cleanup_progression. Used where the cleanup cluster
                is recovering from a shutdown and progression has to be read
                earlier, before the long pod and Ceph waits.

        Cleanup target:
          - Abort: failover_cluster (delete the dryRun test copy)
          - Promote: current_cluster (delete the old production primary)

        Two passes over workload_info:

        Pass 1 — _wait_for_cleanup_progression for all DRPCs before proceeding.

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
        action = "promote" if is_promote else "abort"
        logger.info("=" * 80)
        logger.info(
            f"DRYRUN: Verifying cleanup after dryRun {action} for {len(workload_info)} workloads"
        )
        logger.info("=" * 80)

        # Pass 1: confirm cleanup started on every DRPC before any long
        # per-workload wait can let a later DRPC pass its transient state
        # unobserved. Skipped when the caller already did this.
        if skip_progression_check:
            logger.info(
                "Pass 1: skipped — cleanup progression was already confirmed "
                "by the caller"
            )
            config.switch_acm_ctx()
        else:
            logger.info("Pass 1: Checking progression status")
            self._wait_for_cleanup_progression(workload_info)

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
                # Only trigger the delete here. The helper's own verification
                # uses the wait_for_all_resources_deletion default of 1000s and
                # cannot be tuned, and Pass 2 below repeats the exact same
                # checks with our 1800s timeout plus the _verify_cleanup_started
                # fail-fast gate and the VRG annotation check. Verifying twice
                # only means the shorter, less informative wait is the one that
                # reports the failure.
                skip_resource_deletion_verification=True,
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
            # check_replication_resource_state logs the VRG's desired and
            # current state as a side effect. Called here purely to record
            # them before the pod deletion wait, which is where a stalled
            # cleanup blocks and would otherwise hide the VRG state entirely.
            try:
                dr_helpers.check_replication_resource_state(
                    kind=constants.VOLUME_REPLICATION_GROUP,
                    state="secondary",
                    namespace=vrg_namespace,
                    resource_name=vrg_name,
                )
            except Exception as e:
                logger.warning(
                    f"Could not get VRG state for {vrg_name} in {vrg_namespace}: {e}"
                )

            # Log existing resources before deletion wait. Pod phase and age
            # distinguish a stalled teardown from a workload that was newly
            # (re)deployed on this cluster by a misrouted DR action.
            try:
                pods = get_all_pods(namespace=info["workload_namespace"])
                pvcs = get_all_pvcs(namespace=info["workload_namespace"])
                logger.info(
                    f"Before deletion wait - namespace {info['workload_namespace']} "
                    f"on {cleanup_cluster} has {len(pods)} pods, "
                    f"{len(pvcs.get('items', []))} PVCs"
                )
                for pod_obj in pods[:5]:  # Log first 5
                    pod_data = pod_obj.data
                    logger.info(
                        f"Sample pod: {pod_obj.name}, "
                        f"phase={pod_data.get('status', {}).get('phase')}, "
                        f"created={pod_data['metadata'].get('creationTimestamp')}, "
                        f"deletionTimestamp="
                        f"{pod_data['metadata'].get('deletionTimestamp')}"
                    )
            except Exception as e:
                logger.warning(f"Could not get pod/PVC details: {e}")

            # Fail fast if nothing is being torn down, rather than spending the
            # full deletion timeout on a workload nobody is deleting.
            self._verify_cleanup_started(
                namespace=info["workload_namespace"],
                cleanup_cluster=cleanup_cluster,
            )

            dr_helpers.wait_for_all_resources_deletion(
                info["workload_namespace"],
                timeout=1800,
                discovered_apps=is_discovered,
                vrg_name=vrg_name,
            )

            # Step 2b: failover_cluster — the dryRun VolumeSnapshots must be gone.
            #
            # Deleting them is the point of flipping dryRun to false. Ramen's
            # own note on setVRGAction reads "VRG controller needs
            # VRG.Spec.DryRun=false to trigger snapshot cleanup", so leaving
            # them behind means the flip never reached the VRG, even if every
            # other check passes. wait_for_all_resources_deletion does not
            # cover VolumeSnapshots unless workload_cleanup is set, so this is
            # not checked anywhere else.
            #
            # Always failover_cluster, which is where the dryRun copy was
            # restored. For abort that is the cleanup cluster; for promote it
            # is the surviving primary, so the context has to be switched
            # explicitly either way. Skipped for CephFS, where Ramen takes no
            # dryRun snapshots (non-CephFS PVCs only).
            if "cephfs" not in info["workload_namespace"]:
                config.switch_to_cluster_by_name(info["failover_cluster"])
                logger.info(
                    f"Verifying dryRun VolumeSnapshots for VRG {vrg_name} are "
                    f"deleted in namespace {info['workload_namespace']} on "
                    f"{info['failover_cluster']} after {action}"
                )
                dr_helpers.verify_dryrun_snapshots(
                    namespace=info["workload_namespace"],
                    vrg_name=vrg_name,
                    expected_count=0,
                )
            config.switch_to_cluster_by_name(cleanup_cluster)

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
                timeout=300,
            )

            # Step 4: Hub — Completed is set after cleanupTestFailoverAnnotation() runs,
            # so 120s is sufficient once VRG secondary and annotation are confirmed.
            config.switch_acm_ctx()
            logger.info(
                f"Waiting for DRPC {name} in namespace {info['drpc_namespace']} "
                f"to reach progression status: {constants.STATUS_COMPLETED}"
            )
            drpc_obj.wait_for_progression_status(
                constants.STATUS_COMPLETED, timeout=600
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

    @pytest.mark.parametrize(argnames=["pvc_interface"], argvalues=params)
    def test_dryrun_failover_abort(
        self,
        request,
        pvc_interface,
        dr_workload,
        discovered_apps_dr_workload,
    ):
        """
        Verify dryRun failover abort across Deployed, FailedOver, and Relocated pre-states
        for both AppSet and DiscoveredApps workloads. Runs in two stages.
        No node shutdown in either stage — abort never requires a cluster to be down.

        Stage 1 — Abort Deployed pre-state ([0] AppSet / [3] DiscoveredApps, on cluster_a):
          1. dryRun [0, 3] (running on cluster_a) → cluster_b
          2. Verify dryRun active on both cluster_a (current) and cluster_b (failover)
          3. Abort: roll back [0, 3] to Deployed state — action:null, failoverCluster:null
          4. Verify cleanup on cluster_b (dryRun copy): workload deletion, VRG secondary,
             VRG annotation "false", DRPC Completed
          5. Verify [0, 3] intact on cluster_a (unchanged — abort never moves workloads)
          6. Sync check for all 6 — [0, 3] after their abort, and [1, 2, 4, 5]
             because stage 2 is about to dryRun them to cluster_a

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
        self._trigger_dryrun(stage1_infos, cluster_a, cluster_b)
        self._verify_dryrun_active(stage1_infos, pvc_interface)

        # Abort [0, 3] — Deployed pre-state: clear action and failoverCluster entirely
        logger.info("=" * 80)
        logger.info(
            f"ABORT: Stage 1 - aborting dryRun for [0, 3] — "
            f"rolling back to Deployed state on {cluster_a}"
        )
        logger.info("=" * 80)
        config.switch_acm_ctx()
        for info in stage1_infos:
            drpc_obj: DRPC = info["drpc_obj"]
            abort_params = drpc_obj.get_abort_dryrun_patch(
                last_action=info["last_action"],
                last_app_deployment_cluster=info["last_app_deployment_cluster"],
            )
            logger.info(
                f"Patching DRPC {info['drpc_resource_name']} for stage 1 abort: {abort_params}"
            )
            assert drpc_obj.patch(
                params=abort_params, format_type="merge"
            ), f"Failed to patch DRPC {info['drpc_resource_name']} for stage 1 abort"
            drpc_obj.log_drpc_spec_fields(context="after stage 1 abort")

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
                performed_dr_action=info["performed_dr_action"],
            )

        logger.info(f"Waiting for {wait_time} minutes to run IOs after stage 1 abort")
        sleep(wait_time * 60)
        # Abort does not move the workload: cluster_a keeps sending and
        # cluster_b goes back to receiving.
        self._verify_cephfs_replication_restored(
            stage1_infos,
            pvc_interface,
            primary_cluster=cluster_a,
            secondary_cluster=cluster_b,
        )
        if pvc_interface == constants.CEPHBLOCKPOOL:
            dr_helpers.wait_for_mirroring_status_ok(
                replaying_images=sum(i["workload_pvc_count"] for i in workload_info)
            )
        # All six, not just the two this stage touched. Stage 2 dry-runs
        # [1, 2, 4, 5] to cluster_a, and the last time their replication was
        # confirmed was before stage 1 started. Checking here proves their data
        # is still reaching cluster_a before a dryRun failover is aimed at it.
        self._check_sync_times(workload_info, scheduling_interval)

        # ── Stage 2: dryRun [1, 2, 4, 5] (FailedOver + Relocated on cluster_b) → cluster_a ──

        stage2_infos = [workload_info[i] for i in [1, 2, 4, 5]]
        logger.info(
            f"Stage 2: triggering dryRun failover for "
            f"[{', '.join(i['drpc_resource_name'] for i in stage2_infos)}] to {cluster_a}"
        )
        self._trigger_dryrun(stage2_infos, cluster_a, cluster_b)
        self._verify_dryrun_active(stage2_infos, pvc_interface)

        # Abort [1, 2, 4, 5] — FailedOver gets action:Failover, Relocated gets action:Relocate
        logger.info("=" * 80)
        logger.info(
            "ABORT: Stage 2 - aborting dryRun for [1, 2, 4, 5] — "
            "rolling back to pre-dryRun state"
        )
        logger.info("=" * 80)
        config.switch_acm_ctx()
        for info in stage2_infos:
            drpc_obj: DRPC = info["drpc_obj"]
            abort_params = drpc_obj.get_abort_dryrun_patch(
                last_action=info["last_action"],
                last_app_deployment_cluster=info["last_app_deployment_cluster"],
            )
            logger.info(
                f"Patching DRPC {info['drpc_resource_name']} for stage 2 abort: {abort_params}"
            )
            assert drpc_obj.patch(
                params=abort_params, format_type="merge"
            ), f"Failed to patch DRPC {info['drpc_resource_name']} for stage 2 abort"
            drpc_obj.log_drpc_spec_fields(context="after stage 2 abort")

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
                performed_dr_action=info["performed_dr_action"],
            )

        logger.info(
            f"Waiting for {wait_time} minutes to run IOs and verify final sync times"
        )
        sleep(wait_time * 60)
        # Abort does not move the workload: cluster_b keeps sending and
        # cluster_a goes back to receiving.
        self._verify_cephfs_replication_restored(
            stage2_infos,
            pvc_interface,
            primary_cluster=cluster_b,
            secondary_cluster=cluster_a,
        )
        if pvc_interface == constants.CEPHBLOCKPOOL:
            dr_helpers.wait_for_mirroring_status_ok(
                replaying_images=sum(i["workload_pvc_count"] for i in workload_info)
            )
        self._check_sync_times(workload_info, scheduling_interval)

    # @pytest.mark.parametrize(argnames=["pvc_interface"], argvalues=params)
    # def test_dryrun_failover_promote(
    #     self,
    #     request,
    #     pvc_interface,
    #     dr_workload,
    #     discovered_apps_dr_workload,
    #     nodes_multicluster,
    #     node_restart_teardown,
    # ):
    #     """
    #     Verify dryRun failover promote across Deployed, FailedOver, and Relocated
    #     pre-states for both AppSet and DiscoveredApps workloads. Runs in two stages.

    #     Stage 1 — Promote without node shutdown ([0] AppSet / [3] DiscoveredApps only):
    #       1. dryRun [0, 3] (running on cluster_a) → cluster_b
    #       2. Verify dryRun active on both cluster_a (current) and cluster_b (failover)
    #       3. Promote: commit as real failover to cluster_b — cluster_a stays up
    #       4. Verify cleanup on cluster_a (old primary): workload deletion, VRG secondary,
    #          VRG annotation "false", DRPC Completed
    #       5. Verify workloads running on cluster_b (new primary)
    #       6. Sync and backup check for [0, 3]

    #     Stage 2 — Promote with cluster_b shutdown (all 6 workloads now on cluster_b):
    #       1. dryRun all 6 → cluster_a
    #       2. Verify dryRun active on both cluster_b (current) and cluster_a (failover)
    #       3. Shut down cluster_b (current primary for all 6)
    #       4. Promote: commit as real failover to cluster_a
    #       5. Recover cluster_b: start nodes, wait for pods, verify Ceph health
    #       6. Verify cleanup on cluster_b (old primary): workload deletion, VRG secondary,
    #          VRG annotation "false", DRPC Completed
    #       7. Verify all 6 workloads running on cluster_a (new primary)
    #       8. Final sync and backup check
    #     """
    #     workload_info, cluster_a, cluster_b, scheduling_interval, wait_time = (
    #         self._setup_dryrun(pvc_interface, dr_workload, discovered_apps_dr_workload)
    #     )

    #     # Recover any powered-off cluster and commit (not abort) a leftover
    #     # dryRun before the workload fixtures clean up. Aborting would roll the
    #     # DRPC back to its pre-dryRun state and undo a failover this test may
    #     # already have committed. Populated by stage 2 before it powers a
    #     # cluster off; stays empty if the test never gets that far.
    #     shutdown_state = {}
    #     request.addfinalizer(
    #         lambda: self._promote_dryrun_if_active(
    #             workload_info, shutdown_state, nodes_multicluster
    #         )
    #     )

    #     # Promote keeps the action and failoverCluster the dryRun was started
    #     # with and only clears the dryRun flag, which commits the test copy as
    #     # a real failover. Used by both stages.
    #     promote_params = '{"spec":{"dryRun":false}}'

    #     # ── Stage 1: dryRun [0, 3] (Deployed on cluster_a) → cluster_b, promote without shutdown ──

    #     stage1_infos = [workload_info[i] for i in [0, 3]]
    #     logger.info(
    #         f"Stage 1: triggering dryRun failover for "
    #         f"[{stage1_infos[0]['drpc_resource_name']}, "
    #         f"{stage1_infos[1]['drpc_resource_name']}] to {cluster_b}"
    #     )
    #     self._trigger_dryrun(stage1_infos, cluster_a, cluster_b)
    #     self._verify_dryrun_active(stage1_infos, pvc_interface)

    #     # Promote [0, 3] to cluster_b — no node shutdown, cluster_a stays up
    #     logger.info("=" * 80)
    #     logger.info(
    #         f"PROMOTE: Stage 1 - promoting dryRun for [0, 3] — committing as real failover to {cluster_b}"
    #     )
    #     logger.info("=" * 80)
    #     config.switch_acm_ctx()
    #     for info in stage1_infos:
    #         drpc_obj: DRPC = info["drpc_obj"]
    #         logger.info(
    #             f"Patching DRPC {info['drpc_resource_name']} for stage 1 promote"
    #         )
    #         assert drpc_obj.patch(
    #             params=promote_params, format_type="merge"
    #         ), f"Failed to patch DRPC {info['drpc_resource_name']} for stage 1 promote"
    #         drpc_obj.log_drpc_spec_fields(context="after stage 1 promote")

    #     self._verify_cleanup_after_dryrun_abort_or_promote(
    #         stage1_infos, is_promote=True
    #     )

    #     config.switch_to_cluster_by_name(cluster_b)
    #     for info in stage1_infos:
    #         is_discovered = info["is_discovered"]
    #         dr_helpers.wait_for_all_resources_creation(
    #             info["workload_pvc_count"],
    #             info["workload_pod_count"],
    #             info["workload_namespace"],
    #             timeout=1200 if is_discovered else 900,
    #             discovered_apps=is_discovered,
    #             vrg_name=info["placement_name"] if is_discovered else "",
    #             performed_dr_action=True,
    #         )

    #     for info in stage1_infos:
    #         info["current_cluster"] = cluster_b
    #         # Promote commits the dryRun as a real failover.
    #         info["performed_dr_action"] = True

    #     # Verify data protection resumed for [0, 3] after promote
    #     logger.info(f"Waiting for {wait_time} minutes to run IOs after stage 1 promote")
    #     sleep(wait_time * 60)
    #     # Promote moved the workload: cluster_b now sends, cluster_a receives.
    #     self._verify_cephfs_replication_restored(
    #         stage1_infos,
    #         pvc_interface,
    #         primary_cluster=cluster_b,
    #         secondary_cluster=cluster_a,
    #     )
    #     if pvc_interface == constants.CEPHBLOCKPOOL:
    #         dr_helpers.wait_for_mirroring_status_ok(
    #             replaying_images=sum(i["workload_pvc_count"] for i in workload_info)
    #         )
    #     # All six, not just the two this stage promoted. Stage 2 dry-runs all
    #     # 6 to cluster_a, so every workload's data must be confirmed to be
    #     # reaching cluster_a — including after its node recovery — before a
    #     # dryRun failover is aimed at it. Covers lastKubeObjectProtectionTime
    #     # for the DiscoveredApps workloads too.
    #     self._check_sync_times(workload_info, scheduling_interval)

    #     # ── Stage 2: dryRun all 6 → cluster_a, shut down cluster_b, promote ──

    #     logger.info(
    #         f"Stage 2: all 6 workloads are now on {cluster_b} — "
    #         f"triggering dryRun failover for all 6 to {cluster_a}"
    #     )
    #     self._trigger_dryrun(workload_info, cluster_a, cluster_b)
    #     self._verify_dryrun_active(workload_info, pvc_interface)

    #     # Shut down cluster_b — current primary for all 6 workloads
    #     config.switch_to_cluster_by_name(cluster_b)
    #     cluster_b_index = config.cur_index
    #     cluster_b_nodes = get_node_objs()
    #     # Record before powering off so the finalizer can bring the cluster
    #     # back if anything below fails.
    #     shutdown_state.update(
    #         cluster=cluster_b, index=cluster_b_index, nodes=cluster_b_nodes
    #     )
    #     logger.info(f"Stage 2: stopping nodes of {cluster_b} before promote")
    #     nodes_multicluster[cluster_b_index].stop_nodes(cluster_b_nodes)

    #     # Promote all 6 to cluster_a
    #     logger.info("=" * 80)
    #     logger.info(
    #         f"PROMOTE: Stage 2 - promoting dryRun for all 6 — committing as real failover to {cluster_a}"
    #     )
    #     logger.info("=" * 80)
    #     config.switch_acm_ctx()
    #     for info in workload_info:
    #         drpc_obj: DRPC = info["drpc_obj"]
    #         logger.info(
    #             f"Patching DRPC {info['drpc_resource_name']} for stage 2 promote"
    #         )
    #         assert drpc_obj.patch(
    #             params=promote_params, format_type="merge"
    #         ), f"Failed to patch DRPC {info['drpc_resource_name']} for stage 2 promote"
    #         drpc_obj.log_drpc_spec_fields(context="after stage 2 promote")

    #     # Recover cluster_b straight away. The promote is already issued and
    #     # Ramen drives it from the hub, so there is nothing to wait for here —
    #     # but cluster_b must be up before cleanup can be verified on it, since
    #     # workload deletion and VRG state are read from the old primary.
    #     # Switch before starting the nodes, not after: start_nodes waits for
    #     # NODE_READY internally and resolves the node names against whatever
    #     # cluster the context points at — still the hub here, because the
    #     # promote patches above ran in ACM context.
    #     config.switch_to_cluster_by_name(cluster_b)
    #     logger.info(f"Stage 2: starting nodes of {cluster_b} after promote")
    #     nodes_multicluster[cluster_b_index].start_nodes(cluster_b_nodes)
    #     wait_for_nodes_status([node.name for node in cluster_b_nodes])
    #     # Nodes are back: clear the record so a later failure does not make the
    #     # finalizer try to start a cluster that is already running.
    #     shutdown_state.clear()

    #     # Read cleanup progression now, before the pod and Ceph waits below.
    #     # Cleaning Up is a passing state for AppSet: once cluster_b is
    #     # reachable Ramen can finish cleanup and move to Completed, and those
    #     # waits are long enough for that to happen unobserved. This is a hub
    #     # read, so it does not depend on cluster_b being settled.
    #     self._wait_for_cleanup_progression(workload_info)

    #     config.switch_to_cluster_by_name(cluster_b)
    #     # Nodes Ready only means the kubelets are back; give the storage pods
    #     # on the recovered cluster longer than the 200s default to resettle.
    #     assert wait_for_pods_to_be_running(
    #         timeout=420
    #     ), f"Not all pods reached Running state after {cluster_b} recovery"
    #     ceph_health_check()

    #     self._verify_cleanup_after_dryrun_abort_or_promote(
    #         workload_info, is_promote=True, skip_progression_check=True
    #     )

    #     config.switch_to_cluster_by_name(cluster_a)
    #     for info in workload_info:
    #         is_discovered = info["is_discovered"]
    #         dr_helpers.wait_for_all_resources_creation(
    #             info["workload_pvc_count"],
    #             info["workload_pod_count"],
    #             info["workload_namespace"],
    #             timeout=1200 if is_discovered else 900,
    #             discovered_apps=is_discovered,
    #             vrg_name=info["placement_name"] if is_discovered else "",
    #             performed_dr_action=True,
    #         )

    #     for info in workload_info:
    #         info["current_cluster"] = cluster_a
    #         # Promote commits the dryRun as a real failover.
    #         info["performed_dr_action"] = True

    #     logger.info(
    #         f"Waiting for {wait_time} minutes to run IOs and verify final sync times"
    #     )
    #     sleep(wait_time * 60)
    #     # Promote moved the workloads: cluster_a now sends, cluster_b receives.
    #     self._verify_cephfs_replication_restored(
    #         workload_info,
    #         pvc_interface,
    #         primary_cluster=cluster_a,
    #         secondary_cluster=cluster_b,
    #     )
    #     if pvc_interface == constants.CEPHBLOCKPOOL:
    #         dr_helpers.wait_for_mirroring_status_ok(
    #             replaying_images=sum(i["workload_pvc_count"] for i in workload_info)
    #         )
    #     self._check_sync_times(workload_info, scheduling_interval)
