import logging

import pytest

from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    fusion_access_required,
    mdr,
    tier4a,
    turquoise_squad,
)
from ocs_ci.helpers import fusionaccess_dr_helpers as fa_dr_helpers
from ocs_ci.helpers import fusionaccess_san_helpers as fa_san_helpers
from ocs_ci.helpers.fusion_access_helper import discover_iscsi_luns
from ocs_ci.ocs import constants, node

logger = logging.getLogger(__name__)

polarion_id_c1_down_failover = "OCS-XXXX"


@mdr
@tier4a
@turquoise_squad
@fusion_access_required
class TestFusionAccessC1DownFailoverAndRelocate:
    """
    Verify failover of all Fusion Access Metro-DR application types to the
    secondary cluster when the primary cluster (c1) is shut down, followed by
    recovery of c1 and relocation back to c1.

    """

    @pytest.mark.parametrize(
        argnames=["vm_type"],
        argvalues=[
            pytest.param(
                constants.VM_VOLUME_PVC,
                marks=pytest.mark.polarion_id(polarion_id_c1_down_failover),
                id="vm-pvc",
            ),
            pytest.param(
                constants.VM_VOLUME_DVT,
                marks=pytest.mark.polarion_id(polarion_id_c1_down_failover),
                id="vm-dvt",
            ),
        ],
    )
    def test_c1_down_failover_and_relocate(
        self,
        request,
        vm_type,
        fusionaccess_dr_workloads,
        nodes_multicluster,
    ):
        """
        Test failover when primary cluster (c1) goes down, followed by c1
        power up and relocate back.

        Test steps:
            1. Deploy an ApplicationSet based CNV VM, a Discovered Apps based
               CNV VM, a Recipe protected Discovered App and a busybox
               Deployment application.
            2. Start a continuously running FIO workload inside every VM.
            3. Capture the initial data baseline and its checksums.
            4. Shut down the primary cluster (c1) and take its SAN disk(s)
               down, so c1 cannot silently remount the filesystem once it is
               back up before the DR roles have settled.
            5. Perform a failover for all applications to the secondary
               cluster (c2) and confirm they are actively running there: the
               global VGR(s) on c2 reach Primary (both spec and status, set by
               CNSA automatically) and the filesystem is mounted.
            6. Power back up the primary cluster (c1) and wait for its nodes
               to be Ready.
            7. Trigger the Discovered Apps cleanup on c1.
            8. Verify RamenDR/CNSA demote the global VGR(s) on c1 to
               Secondary, manually set their status.state to Secondary (the
               csi-addons-controller-manager is scaled to 0 in this
               environment, see update_vgr_status_state) and confirm the
               filesystem unmounts.
            9. Verify that the applications have been deleted from c1 and that
               every DRPC completes its cleanup and reaches PeerReady.
            10. Bring the SAN disk(s) of c1 back up.
            11. Relocate all applications back to the primary cluster (c1).
            12. Validate data integrity, that every application is healthy,
                that RPO=0 was preserved throughout and that no resources were
                leaked.

        """
        logger.test_step("Download the virtctl binary used to reach the VMs")
        CNVInstaller().download_and_extract_virtctl_binary()

        logger.test_step(
            "Deploy ApplicationSet VM, Discovered Apps VM, Recipe protected "
            "Discovered App and busybox Deployment applications"
        )
        apps = fusionaccess_dr_workloads(vm_type=vm_type)
        source_site = fa_dr_helpers.get_app_primary_cluster(apps[0])
        recovery_site = fa_dr_helpers.get_app_secondary_cluster(apps[0])
        managed_clusters = [source_site, recovery_site]
        source_site_index = config.get_cluster_index_by_name(source_site)
        logger.info(
            f"Fusion Access Metro-DR sites: source={source_site}, "
            f"recovery={recovery_site}"
        )

        logger.test_step("Start the continuously running IO workload on every VM")
        fa_dr_helpers.start_continuous_vm_io(apps)

        logger.test_step(
            "Verify the prerequisites: VGR/VRG healthy on the source site "
            "before the failover"
        )
        fa_dr_helpers.verify_relocation_prerequisites(apps, source_site, recovery_site)

        logger.test_step("Verify RPO=0 is in place before the failover")
        fa_dr_helpers.verify_rpo_zero(apps, stage="workload deployment")

        logger.test_step("Capture the initial data baseline and its checksums")
        data_baseline = fa_dr_helpers.DataBaseline()
        data_baseline.add_data(apps, file_path="/dd_file_baseline.txt")

        logger.test_step(
            "Record the baseline resource counts used for the resource leak check"
        )
        baseline_resource_snapshot = fa_dr_helpers.collect_resource_snapshot(
            apps, managed_clusters
        )

        config.switch_to_cluster_by_name(source_site)
        source_site_nodes = node.get_node_objs()

        def rediscover_source_site_luns():
            # A failure earlier in teardown (e.g. recover_source_site below
            # raising out of start_nodes) can leave the current cluster
            # context on recovery_site, since failover_apps() switches to it
            # and nothing switches back except recover_source_site's own
            # success path - so this is bound to source_site explicitly
            # rather than relying on whatever context happens to be active.
            with config.RunWithConfigContext(source_site_index):
                discover_iscsi_luns()

        # Rediscovering the LUNs needs both the nodes and the SAN disk(s)
        # back - registered first (and so run last, see the other two
        # finalizers below) so it never runs before either of those have had
        # a chance to finish, even when the test fails partway through.
        request.addfinalizer(rediscover_source_site_luns)

        source_site_powered_on = False
        source_site_recovered = False

        def recover_source_site():
            # Called inline below once the test reaches that point, and
            # registered as a finalizer so it still runs if the test fails
            # before then - but not both: if it already succeeded inline,
            # the finalizer must not start the nodes again, since vSphere
            # rejects powering on a VM that is already on.
            nonlocal source_site_powered_on, source_site_recovered
            if source_site_recovered:
                return
            if not source_site_powered_on:
                logger.info(f"Ensuring nodes on {source_site} are started")
                nodes_multicluster[source_site_index].start_nodes(
                    nodes=source_site_nodes
                )
                # Set as soon as the power-on itself succeeds, decoupled from
                # the Ready-wait below - otherwise a Ready-wait failure would
                # leave source_site_recovered False and a retry would call
                # start_nodes() again on VMs that are already on, instead of
                # just retrying the wait.
                source_site_powered_on = True
            config.switch_to_cluster_by_name(source_site)
            # Passing the already known node names skips
            # wait_for_nodes_status()'s own node discovery, which only
            # gives it a hardcoded 60s to list any node at all - too short
            # right after a full cluster power-on, when the API server
            # itself can take a while to come back up.
            node.wait_for_nodes_status(
                node_names=[n.name for n in source_site_nodes], timeout=360
            )
            source_site_recovered = True

        request.addfinalizer(recover_source_site)

        logger.test_step(f"Get the SAN storage/disk topology of {source_site}")
        san_disks = fa_san_helpers.get_san_disks()
        san_outage = fa_san_helpers.SanDiskOutage()
        # The SAN disk(s) must never stay detached from c1 when the test ends
        request.addfinalizer(san_outage.bring_up)

        logger.test_step(f"Shut down the primary cluster ({source_site})")
        logger.info(f"Stopping all nodes of primary cluster {source_site}")
        nodes_multicluster[source_site_index].stop_nodes(nodes=source_site_nodes)

        logger.test_step(f"Take the SAN disk(s) of {source_site} down")
        san_outage.bring_down(sorted(san_disks.values()))

        logger.test_step(
            f"Perform a failover for all applications to the secondary cluster ({recovery_site}): "
            f"every DRPC is patched to Failover first, then the global VGR(s) there are "
            f"confirmed Primary and mounted, and the applications confirmed running"
        )
        fa_dr_helpers.failover_apps(apps)

        logger.test_step(
            "Restart the continuous IO workload on every VM, since failover "
            "recreates the VM and does not preserve the previous loop's process"
        )
        fa_dr_helpers.start_continuous_vm_io(apps)

        logger.info(f"Verifying continuous IO is running on {recovery_site}")
        fa_dr_helpers.verify_continuous_vm_io(
            apps, stage="failover to secondary cluster"
        )

        logger.info(f"Validating data integrity on {recovery_site}")
        data_baseline.verify(apps, stage="failover to secondary cluster")

        logger.test_step(
            f"Generate additional data and record the new checksums on {recovery_site} "
            f"after failover"
        )
        data_baseline.add_data(apps, file_path="/dd_file_after_failover.txt")

        logger.test_step(f"Power back up the primary cluster ({source_site})")
        recover_source_site()

        logger.test_step(
            f"Clean up {source_site} after the failover: trigger the Discovered "
            f"Apps cleanup, verify the global VGR(s) demote to Secondary and the "
            f"filesystem unmounts, and confirm the applications' resources are "
            f"removed"
        )
        fa_dr_helpers.cleanup_old_primary_after_failover(apps, source_site)

        logger.test_step(
            "Verify every DRPC completes its cleanup and reaches PeerReady"
        )
        fa_dr_helpers.verify_drpc_progression_completed(apps, stage="c1 recovery")
        fa_dr_helpers.verify_rpo_zero(
            apps, stage="c1 recovery", verify_policy_interval=False
        )

        logger.test_step(f"Bring the SAN disk(s) of {source_site} back up")
        san_outage.bring_up()

        logger.test_step(f"Rediscover the SAN LUNs of {source_site}")
        discover_iscsi_luns()

        logger.test_step(
            f"Relocate all applications back to the primary cluster ({source_site})"
        )
        fa_dr_helpers.relocate_dr_apps(apps, cycle=1)

        logger.test_step(
            "Restart the continuous IO workload on every VM, since relocation "
            "recreates the VM and does not preserve the previous loop's process"
        )
        fa_dr_helpers.start_continuous_vm_io(apps)

        logger.test_step(
            f"Verify continuous IO is running on primary cluster ({source_site})"
        )
        fa_dr_helpers.verify_continuous_vm_io(
            apps, stage="relocate back to primary cluster"
        )

        logger.test_step(
            f"Final validation: verify the integrity of all "
            f"{len(data_baseline.tracked_files)} files written during the test"
        )
        data_baseline.verify(apps, stage="relocate back to primary cluster")

        logger.test_step("Final validation: verify every application is healthy")
        fa_dr_helpers.verify_workloads_healthy(
            apps, stage="relocate back to primary cluster"
        )

        logger.test_step(
            "Final validation: verify RPO=0 survived the failover and relocation"
        )
        fa_dr_helpers.verify_rpo_zero(
            apps, stage="relocate back to primary cluster", verify_policy_interval=False
        )

        logger.test_step("Final validation: verify no resources were leaked")
        final_resource_snapshot = fa_dr_helpers.collect_resource_snapshot(
            apps, managed_clusters
        )
        fa_dr_helpers.verify_no_resource_leaks(
            baseline_resource_snapshot,
            final_resource_snapshot,
            stage="failover and relocate back to primary cluster",
        )
