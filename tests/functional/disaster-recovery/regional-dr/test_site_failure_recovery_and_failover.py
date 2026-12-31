import logging

import tempfile
import time

from concurrent.futures import ThreadPoolExecutor

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    tier4a,
    turquoise_squad,
    dr_hub_recovery,
)
from ocs_ci.framework import config
from ocs_ci.helpers import dr_helpers
from ocs_ci.ocs.acm.acm import (
    validate_cluster_import,
    get_clusters_env,
    copy_kubeconfig,
)
from ocs_ci.ocs import constants, ocp
from ocs_ci.ocs.node import get_node_objs, wait_for_nodes_status
from ocs_ci.helpers.dr_helpers import (
    failover,
    restore_backup,
    get_current_primary_cluster_name,
    get_current_secondary_cluster_name,
    get_passive_acm_index,
    wait_for_all_resources_creation,
    verify_drpolicy_cli,
    verify_restore_is_completed,
    wait_for_all_resources_deletion,
    relocate,
    get_scheduling_interval,
    create_klusterlet_config,
    wait_for_klusterlet_config,
    remove_parameter_klusterlet_config,
    configure_rdr_hub_recovery,
)
from ocs_ci.ocs.exceptions import UnexpectedBehaviour
from ocs_ci.ocs.resources.drpc import DRPC
from ocs_ci.ocs.resources.pod import wait_for_pods_to_be_running
from ocs_ci.ocs.utils import (
    get_active_acm_index,
    get_non_acm_cluster_config,
    get_primary_cluster_config,
)

from ocs_ci.utility import templating, version
from ocs_ci.utility.utils import TimeoutSampler, run_cmd

logger = logging.getLogger(__name__)


@tier4a
@turquoise_squad
@dr_hub_recovery
@pytest.mark.order("last")
class TestSiteFailureRecoveryAndFailover:
    """
    Perform site-failure by bringing down the active hub and the primary managed cluster, then perform hub recovery
    by moving to passive hub using backup and restore, and then failover all the DR protected workloads
    running on the down managed cluster to the secondary managed cluster.
    """

    def test_site_failure_and_failover(
        self, dr_workload, nodes_multicluster, node_restart_teardown
    ):
        """
        Test to verify failover of all workloads after site-failure where the active hub along with
        the primary managed cluster is down
        """
        # Deploy Subscription and Appset based application of both RBD and CephFS SC
        rdr_workload = dr_workload(
            num_of_subscription=1,
            num_of_appset=1,
            pvc_interface=constants.CEPHBLOCKPOOL,
            switch_ctx=get_passive_acm_index(),
        )
        dr_workload(
            num_of_subscription=1,
            num_of_appset=1,
            pvc_interface=constants.CEPHFILESYSTEM,
            switch_ctx=get_passive_acm_index(),
        )
        drpc_objs = []
        for wl in rdr_workload:
            if wl.workload_type == constants.SUBSCRIPTION:
                drpc_objs.append(DRPC(namespace=wl.workload_namespace))
            else:
                drpc_objs.append(
                    DRPC(
                        namespace=constants.GITOPS_CLUSTER_NAMESPACE,
                        resource_name=f"{wl.appset_placement_name}-drpc",
                    )
                )

        primary_cluster_name = get_current_primary_cluster_name(
            rdr_workload[0].workload_namespace
        )
        secondary_cluster_name = get_current_secondary_cluster_name(
            rdr_workload[0].workload_namespace
        )

        # Verify the creation of ReplicationDestination resources on secondary cluster in case of CephFS
        config.switch_to_cluster_by_name(secondary_cluster_name)
        for wl in rdr_workload:
            if wl.pvc_interface == constants.CEPHFILESYSTEM:
                dr_helpers.wait_for_replication_destinations_creation(
                    wl.workload_pvc_count, wl.workload_namespace
                )

        scheduling_interval = get_scheduling_interval(
            rdr_workload[0].workload_namespace, rdr_workload[0].workload_type
        )

        two_times_scheduling_interval = 2 * scheduling_interval  # Time in minutes
        wait_time = 420

        assert configure_rdr_hub_recovery()

        # Get the primary managed cluster nodes
        logger.info("Getting Primary managed cluster node details")
        config.switch_to_cluster_by_name(primary_cluster_name)
        active_primary_index = config.cur_index
        active_primary_cluster_node_objs = get_node_objs()

        # Get the active hub cluster nodes
        logger.info("Getting Active Hub cluster node details")
        config.switch_ctx(get_active_acm_index())
        active_hub_index = config.cur_index
        active_hub_cluster_node_objs = get_node_objs()

        drpc_cmd = run_cmd("oc get drpc -o wide -A")
        logger.info("DRPC output from current active hub cluster before site-failure")
        logger.info(drpc_cmd)

        # Shutdown active hub and primary managed cluster nodes
        logger.info(
            "Shutting down all the nodes of primary managed cluster and active hub one after another"
        )
        nodes_multicluster[active_primary_index].stop_nodes(
            active_primary_cluster_node_objs
        )
        logger.info("All nodes of primary managed cluster are powered off")
        time.sleep(300)
        nodes_multicluster[active_hub_index].stop_nodes(active_hub_cluster_node_objs)
        logger.info(
            "All nodes of active hub cluster are powered off, "
            f"wait {wait_time} seconds before restoring backups on the passive hub"
        )
        time.sleep(wait_time)

        config.switch_ctx(get_passive_acm_index())
        ocs_ver = version.get_semantic_ocs_version_from_config()
        # From OCS 5.1, the global KlusterletConfig is auto-created on the
        # passive hub after the restore CR is applied, so manual creation is
        # only needed on older versions.
        if ocs_ver < version.VERSION_5_1:
            logger.info("Create klusterletconfig on passive hub")
            create_klusterlet_config()

        # Restore new hub
        logger.info("Restore backups on the passive hub cluster")
        restore_backup()
        logger.info(f"Wait {wait_time} until restores are taken ")
        time.sleep(wait_time)

        # Verify the restore is completed
        logger.info("Verify if backup restore is successful or not")
        verify_restore_is_completed()

        config.switch_ctx(get_passive_acm_index())
        if ocs_ver >= version.VERSION_5_1:
            wait_for_klusterlet_config()

        # On OCS >= 4.19: verify DRCluster statuses reflect the site-failure state.
        # The secondary (surviving) DRCluster should reach Validated=True; the
        # primary (down) DRCluster should report Validated=False with reason
        # s3BucketNotFound because ramen cannot reach its S3 bucket.
        if ocs_ver >= version.VERSION_4_19:
            logger.info(
                "OCS >= 4.19: verifying DRCluster statuses on passive hub post restore"
            )
            logger.info(
                f"Verifying secondary DRCluster '{secondary_cluster_name}' "
                "is in 'Validated' status"
            )
            secondary_drcluster_ocp = ocp.OCP(
                kind=constants.DRCLUSTER,
                resource_name=secondary_cluster_name,
            )
            for dc_data in TimeoutSampler(
                timeout=600,
                sleep=15,
                func=secondary_drcluster_ocp.get,
            ):
                conditions = (dc_data.get("status") or {}).get("conditions") or []
                validated_cond = next(
                    (
                        c
                        for c in conditions
                        if c.get("type") == "Validated" and c.get("status") == "True"
                    ),
                    None,
                )
                if validated_cond:
                    logger.info(
                        f"Secondary DRCluster '{secondary_cluster_name}' "
                        "is in 'Validated' status"
                    )
                    break
                logger.debug(
                    f"Secondary DRCluster '{secondary_cluster_name}' conditions: "
                    f"{conditions}, waiting for Validated=True..."
                )

            logger.info(
                f"Verifying primary DRCluster '{primary_cluster_name}' has "
                "Validated=False with s3BucketNotFound reason"
            )
            primary_drcluster_ocp = ocp.OCP(
                kind=constants.DRCLUSTER,
                resource_name=primary_cluster_name,
            )
            for dc_data in TimeoutSampler(
                timeout=600,
                sleep=15,
                func=primary_drcluster_ocp.get,
            ):
                conditions = (dc_data.get("status") or {}).get("conditions") or []
                validated_cond = next(
                    (
                        c
                        for c in conditions
                        if c.get("type") == "Validated"
                        and c.get("status") == "False"
                        and c.get("reason") == "s3BucketNotFound"
                    ),
                    None,
                )
                if validated_cond:
                    logger.info(
                        f"Primary DRCluster '{primary_cluster_name}' has expected "
                        f"Validated=False/s3BucketNotFound condition: "
                        f"{validated_cond.get('message', '')}"
                    )
                    break
                logger.debug(
                    f"Primary DRCluster '{primary_cluster_name}' conditions: "
                    f"{conditions}, waiting for s3BucketNotFound..."
                )

        # Verify MirrorPeer status on the passive hub post restore.
        # On OCS < 4.19 the tokenexchange ManagedClusterAddon is still functional
        # even with the primary cluster down, so MirrorPeer should reach a healthy
        # phase: 'Ready' on OCP >= 4.22, 'ExchangedSecret' on older OCP.
        # From OCS 4.19 the addon requires both managed clusters to be reachable;
        # with the primary cluster down MirrorPeer is expected to remain stuck in
        # 'Configuring' with a 'ManagedClusterAddon configuration failed' message —
        # this is correct behaviour, not a regression.
        logger.info("Verifying MirrorPeer status on passive hub post restore")
        config.switch_ctx(get_passive_acm_index())
        ocp_ver = version.get_semantic_ocp_version_from_config()
        mirror_peers = (
            ocp.OCP(kind="MirrorPeer").get(all_namespaces=True).get("items", [])
        )
        assert (
            mirror_peers
        ), "No MirrorPeer resources found on the passive hub after restore"
        for mp in mirror_peers:
            mp_name = mp["metadata"]["name"]
            mp_ocp = ocp.OCP(
                kind="MirrorPeer",
                resource_name=mp_name,
                namespace=constants.DR_DEFAULT_NAMESPACE,
            )
            if ocs_ver >= version.VERSION_4_19:
                logger.info(
                    f"OCS >= 4.19: MirrorPeer '{mp_name}' should be stuck in "
                    "'Configuring' with tokenexchange addon failure"
                )
                for mp_data in TimeoutSampler(
                    timeout=600,
                    sleep=15,
                    func=mp_ocp.get,
                ):
                    mp_phase = mp_data.get("status", {}).get("phase", "")
                    mp_message = mp_data.get("status", {}).get("message", "")
                    if (
                        mp_phase == "Configuring"
                        and "ManagedClusterAddon configuration failed" in mp_message
                    ):
                        logger.info(
                            f"MirrorPeer '{mp_name}' is in expected 'Configuring' phase "
                            f"with failure message: {mp_message}"
                        )
                        break
                    logger.debug(
                        f"MirrorPeer '{mp_name}' phase='{mp_phase}' message='{mp_message}', "
                        "waiting for expected Configuring state"
                    )
            else:
                expected_phase = (
                    "Ready" if ocp_ver >= version.VERSION_4_22 else "ExchangedSecret"
                )
                logger.info(
                    f"OCS < 4.19: MirrorPeer '{mp_name}' should reach "
                    f"'{expected_phase}' phase"
                )
                mp_ocp._has_phase = True
                mp_ocp.wait_for_phase(phase=expected_phase, timeout=600)
                logger.info(
                    f"MirrorPeer '{mp_name}' reached '{expected_phase}' phase as expected"
                )

        # Verify that MCO-managed peer secrets are synced to the passive hub.
        # Each managed cluster has a namespace named after it on the hub where
        # MCO places secrets of type 'multicluster.odf.openshift.io/secret-type'.
        # After restore, both secrets (one per managed cluster) must already be
        # present — their absence would mean ramen cannot reach the S3 store.
        logger.info(
            "Verifying MCO-managed peer secrets are synced to managedcluster "
            "namespaces on the passive hub"
        )
        config.switch_ctx(get_passive_acm_index())
        _PEER_SECRET_TYPE = "multicluster.odf.openshift.io/secret-type"
        for cluster_config in get_non_acm_cluster_config():
            cluster_name = cluster_config.ENV_DATA["cluster_name"]
            secret_ocp_hub = ocp.OCP(
                kind=constants.SECRET,
                namespace=cluster_name,
            )
            all_secrets = secret_ocp_hub.get().get("items", [])
            peer_secrets = [
                s for s in all_secrets if s.get("type") == _PEER_SECRET_TYPE
            ]
            assert peer_secrets, (
                f"No MCO-managed peer secret of type {_PEER_SECRET_TYPE!r} found "
                f"in namespace {cluster_name!r} on the passive hub after restore"
            )
            logger.info(
                f"Found {len(peer_secrets)} MCO-managed peer secret(s) in namespace "
                f"'{cluster_name}' on the passive hub"
            )

        # Validate the surviving managed cluster is successfully imported on the new hub
        for sample in TimeoutSampler(
            timeout=1800,
            sleep=15,
            func=validate_cluster_import,
            cluster_name=secondary_cluster_name,
            switch_ctx=get_passive_acm_index(),
        ):
            if sample:
                logger.info(
                    f"Cluster: {secondary_cluster_name} successfully imported post hub recovery"
                )
                # Validate klusterlet addons are running on managed cluster
                config.switch_to_cluster_by_name(secondary_cluster_name)
                wait_for_pods_to_be_running(
                    namespace=constants.ACM_ADDONS_NAMESPACE, timeout=300, sleep=15
                )
                break
            else:
                logger.error(
                    f"import of cluster: {secondary_cluster_name} failed post hub recovery"
                )
                raise UnexpectedBehaviour(
                    f"import of cluster: {secondary_cluster_name} failed post hub recovery"
                )
        # Wait for drpolicy to be in validated state
        logger.info("Verify status of DR Policy on the new hub")
        verify_drpolicy_cli(switch_ctx=get_passive_acm_index())

        logger.info(f"Wait for {wait_time} for drpc status to be restored")
        time.sleep(wait_time)

        config.switch_ctx(get_passive_acm_index())
        drpc_cmd = run_cmd("oc get drpc -o wide -A")
        logger.info("DRPC output from new hub cluster before failover")
        logger.info(drpc_cmd)

        # Failover action via CLI
        logger.info("Failover workloads after hub recovery")
        failover_results = []
        with ThreadPoolExecutor() as executor:
            for wl in rdr_workload:
                failover_results.append(
                    executor.submit(
                        failover,
                        failover_cluster=secondary_cluster_name,
                        namespace=(
                            constants.GITOPS_CLUSTER_NAMESPACE
                            if wl.workload_type != constants.SUBSCRIPTION
                            else wl.workload_namespace
                        ),
                        workload_type=wl.workload_type,
                        workload_placement_name=(
                            wl.appset_placement_name
                            if wl.workload_type != constants.SUBSCRIPTION
                            else None
                        ),
                        switch_ctx=get_passive_acm_index(),
                    )
                )
                time.sleep(5)

        # Wait for failover results
        for fl in failover_results:
            fl.result()

        # Verify resources creation on secondary cluster (failoverCluster)
        config.switch_to_cluster_by_name(secondary_cluster_name)
        for wl in rdr_workload:
            wait_for_all_resources_creation(
                wl.workload_pvc_count,
                wl.workload_pod_count,
                wl.workload_namespace,
            )

        # Verify lastGroupSyncTime is populated on the passive hub after failover.
        # With the primary cluster down, ramen must retrieve lastGroupSyncTime from
        # the S3 store of the surviving secondary cluster instead of the primary's VRG.
        # A non-null value confirms the S3-based recovery path is working; a null value
        # would indicate the information was lost due to the cluster's unavailability.
        logger.info(
            "Verifying lastGroupSyncTime is fetched from S3 store of "
            "surviving cluster (not from primary VRG) after failover"
        )
        config.switch_ctx(get_passive_acm_index())
        for wl in rdr_workload:
            drpc_obj = DRPC(
                namespace=(
                    constants.GITOPS_CLUSTER_NAMESPACE
                    if wl.workload_type != constants.SUBSCRIPTION
                    else wl.workload_namespace
                ),
                resource_name=(
                    f"{wl.appset_placement_name}-drpc"
                    if wl.workload_type != constants.SUBSCRIPTION
                    else None
                ),
                switch_ctx=get_passive_acm_index(),
            )
            for last_sync_time in TimeoutSampler(
                timeout=600,
                sleep=15,
                func=drpc_obj.get_last_group_sync_time,
            ):
                if last_sync_time:
                    logger.info(
                        f"DRPC '{drpc_obj.resource_name}': lastGroupSyncTime is "
                        f"populated from S3 store: {last_sync_time}"
                    )
                    break
                logger.debug(
                    f"DRPC '{drpc_obj.resource_name}': lastGroupSyncTime is not yet "
                    "set, waiting..."
                )

        config.switch_ctx(get_passive_acm_index())
        drpc_cmd = run_cmd("oc get drpc -o wide -A")
        logger.info("DRPC output from new hub cluster after successful failover")
        logger.info(drpc_cmd)

        config.switch_to_cluster_by_name(primary_cluster_name)
        logger.info("Recover managed cluster which went down during site-failure")
        nodes_multicluster[active_primary_index].start_nodes(
            active_primary_cluster_node_objs
        )
        wait_for_nodes_status([node.name for node in active_primary_cluster_node_objs])
        config.switch_ctx(get_passive_acm_index())
        logger.info(
            "Check if recovered managed cluster is successfully imported on the new hub"
        )
        logger.info("Create and apply the auto-import-secret.yaml")
        clusters_env = get_clusters_env()
        primary_index = get_primary_cluster_config().MULTICLUSTER["multicluster_index"]
        down_cluster_name = clusters_env.get(f"cluster_name_{primary_index}")
        down_cluster_kubeconfig = copy_kubeconfig(
            file=clusters_env.get(f"kubeconfig_location_c{primary_index}"),
            return_str=True,
        )
        auto_import_secret = templating.load_yaml(
            "ocs_ci/templates/acm-deployment/auto-import-secret.yaml"
        )
        auto_import_secret["metadata"]["namespace"] = down_cluster_name
        auto_import_secret["stringData"]["autoImportRetry"] = "50"
        auto_import_secret["stringData"]["kubeconfig"] = down_cluster_kubeconfig
        auto_import_secret_yaml = tempfile.NamedTemporaryFile(
            mode="w+", prefix="auto-import", delete=False
        )
        templating.dump_data_to_temp_yaml(
            auto_import_secret, auto_import_secret_yaml.name
        )
        config.switch_ctx(get_passive_acm_index())
        run_cmd(f"oc apply -f {auto_import_secret_yaml.name}")

        for sample in TimeoutSampler(
            timeout=900,
            sleep=15,
            func=validate_cluster_import,
            cluster_name=primary_cluster_name,
            switch_ctx=get_passive_acm_index(),
        ):
            if sample:
                logger.info(
                    f"Cluster: {primary_cluster_name} successfully imported post hub recovery"
                )
                # Validate klusterlet addons are running on managed cluster
                config.switch_to_cluster_by_name(primary_cluster_name)
                wait_for_pods_to_be_running(
                    namespace=constants.ACM_ADDONS_NAMESPACE, timeout=300, sleep=15
                )
                break
            else:
                logger.error(
                    f"Import of cluster: {primary_cluster_name} failed post hub recovery"
                )
                raise UnexpectedBehaviour(
                    f"Import of cluster: {primary_cluster_name} failed post hub recovery"
                )

        # Edit the global KlusterletConfig on the new hub and remove
        # the parameter appliedManifestWorkEvictionGracePeriod and its value.
        # appliedManifestWorkEvictionGracePeriod should only be removed if
        # no DRPCs are in the Paused `PROGRESSION` or if `PROGRESSION` is in Cleaning Up state in case workloads are
        # successfully FailedOver or Relocated after hub recovery was performed`
        # From OCS 5.1 the global KlusterletConfig is auto-created, so it is not edited
        if ocs_ver < version.VERSION_5_1:
            logger.info(
                "Edit the global KlusterletConfig on the new hub and "
                "remove the parameter appliedManifestWorkEvictionGracePeriod and its value."
            )
            remove_parameter_klusterlet_config()

        logger.info(
            "Wait for approx. an hour to surpass 1hr of default eviction period timeout"
        )
        time.sleep(3600)

        config.switch_to_cluster_by_name(primary_cluster_name)

        # Verify application are deleted from old cluster
        for wl in rdr_workload:
            wait_for_all_resources_deletion(wl.workload_namespace, timeout=1800)

        for wl in rdr_workload:
            if wl.pvc_interface == constants.CEPHFILESYSTEM:
                # Verify the deletion of ReplicationDestination resources on secondary cluster
                config.switch_to_cluster_by_name(secondary_cluster_name)
                dr_helpers.wait_for_replication_destinations_deletion(
                    wl.workload_namespace
                )
                # Verify the creation of ReplicationDestination resources on primary cluster
                config.switch_to_cluster_by_name(primary_cluster_name)
                dr_helpers.wait_for_replication_destinations_creation(
                    wl.workload_pvc_count, wl.workload_namespace
                )

        dr_helpers.wait_for_mirroring_status_ok(
            replaying_images=sum(
                [
                    wl.workload_pvc_count
                    for wl in rdr_workload
                    if wl.pvc_interface == constants.CEPHBLOCKPOOL
                ]
            )
        )

        logger.info(f"Waiting for {two_times_scheduling_interval} minutes to run IOs")
        time.sleep(two_times_scheduling_interval * 60)

        config.switch_ctx(get_passive_acm_index())
        logger.info(
            "DRPC output from new hub cluster after successful failover and cleanup"
        )
        drpc_cmd = run_cmd("oc get drpc -o wide -A")
        logger.info(drpc_cmd)

        relocate_results = []
        with ThreadPoolExecutor() as executor:
            for wl in rdr_workload:
                relocate_results.append(
                    executor.submit(
                        relocate,
                        preferred_cluster=primary_cluster_name,
                        namespace=wl.workload_namespace,
                        workload_type=wl.workload_type,
                        workload_placement_name=(
                            wl.appset_placement_name
                            if wl.workload_type != constants.SUBSCRIPTION
                            else None
                        ),
                        switch_ctx=get_passive_acm_index(),
                    )
                )
                time.sleep(5)

        # Wait for relocate results
        for rl in relocate_results:
            rl.result()

        config.switch_ctx(get_passive_acm_index())
        drpc_cmd = run_cmd("oc get drpc -o wide -A")
        logger.info("DRPC output from new hub cluster after relocate")
        logger.info(drpc_cmd)

        # Verify resources creation on preferredCluster
        config.switch_to_cluster_by_name(primary_cluster_name)
        for wl in rdr_workload:
            wait_for_all_resources_creation(
                wl.workload_pvc_count,
                wl.workload_pod_count,
                wl.workload_namespace,
            )

        for wl in rdr_workload:
            if wl.pvc_interface == constants.CEPHFILESYSTEM:
                # Verify the deletion of ReplicationDestination resources on primary cluster
                config.switch_to_cluster_by_name(primary_cluster_name)
                dr_helpers.wait_for_replication_destinations_deletion(
                    wl.workload_namespace
                )
                # Verify the creation of ReplicationDestination resources on secondary cluster
                config.switch_to_cluster_by_name(secondary_cluster_name)
                dr_helpers.wait_for_replication_destinations_creation(
                    wl.workload_pvc_count, wl.workload_namespace
                )

        dr_helpers.wait_for_mirroring_status_ok(
            replaying_images=sum(
                [
                    wl.workload_pvc_count
                    for wl in rdr_workload
                    if wl.pvc_interface == constants.CEPHBLOCKPOOL
                ]
            )
        )

        # Verify resources deletion from previous primary or current secondary cluster
        config.switch_to_cluster_by_name(secondary_cluster_name)
        for wl in rdr_workload:
            wait_for_all_resources_deletion(wl.workload_namespace)

        logger.info("Relocate successful")
