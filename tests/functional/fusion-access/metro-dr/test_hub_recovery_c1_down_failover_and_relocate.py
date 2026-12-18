import logging

import pytest

from ocs_ci.deployment.cnv import CNVInstaller
from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    dr_hub_recovery,
    fusion_access_required,
    mdr,
    tier4a,
    turquoise_squad,
)
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers import fusionaccess_dr_helpers as fa_dr_helpers
from ocs_ci.helpers import fusionaccess_hub_recovery_helpers as fa_hub_helpers
from ocs_ci.ocs import constants, node

logger = logging.getLogger(__name__)

polarion_id_hub_recovery_c1_down = "OCS-XXXX"


@mdr
@tier4a
@turquoise_squad
@dr_hub_recovery
@fusion_access_required
@pytest.mark.order("last")
class TestFusionAccessHubRecoveryC1DownFailoverAndRelocate:
    """
    Verify a Fusion Access Metro-DR site disaster: the primary managed cluster
    (c1), its SAN storage and the active hub all go down at once.

    The hub role is moved to the passive hub with the ACM backup and restore
    mechanism, the applications are failed over to the secondary managed
    cluster from there, and once c1 and its LUN are back the applications are
    relocated onto it again.

    """

    @pytest.mark.parametrize(
        argnames=["vm_type"],
        argvalues=[
            pytest.param(
                constants.VM_VOLUME_PVC,
                marks=pytest.mark.polarion_id(polarion_id_hub_recovery_c1_down),
                id="vm-pvc",
            ),
            pytest.param(
                constants.VM_VOLUME_DVT,
                marks=pytest.mark.polarion_id(polarion_id_hub_recovery_c1_down),
                id="vm-dvt",
            ),
        ],
    )
    def test_hub_recovery_c1_down_failover_and_relocate(
        self,
        request,
        vm_type,
        fusionaccess_dr_workloads,
        nodes_multicluster,
    ):
        """
        Test steps:
            1. Confirm the run has an active and a passive hub, and configure
               both of them for hub recovery when that has not been done yet.
            2. Deploy an ApplicationSet based CNV VM, a Discovered Apps based
               CNV VM, a Recipe protected Discovered App and a busybox
               Deployment application, and start a continuously running FIO
               workload inside every VM.
            3. Capture the initial data baseline and its checksums.
            4. Shut down the primary managed cluster (c1) and the active hub,
               and detach one of c1's SAN LUNs at the array.
            5. Restore the ACM backup on the passive hub and make it the
               active one.
            6. Fail all applications over to the secondary managed cluster from
               the recovered hub and confirm they are actively running there.
            7. Power the primary managed cluster back up, let it rejoin the
               recovered hub and wait for its filesystem to unmount, now that
               one of its LUNs is gone.
            8. Verify the applications have been deleted from c1.
            9. Attach the SAN LUN back and relocate all applications to c1.
            10. Validate data integrity and verify system stability.

        """
        logger.test_step(
            "Confirm the run has an active and a passive hub to recover onto"
        )
        active_hub_index, passive_hub_index = fa_hub_helpers.skip_if_no_passive_hub()
        active_hub_name = config.get_cluster_name_by_index(active_hub_index)
        passive_hub_name = config.get_cluster_name_by_index(passive_hub_index)

        logger.test_step("Configure both hubs for hub recovery if they are not already")
        fa_hub_helpers.configure_hub_recovery()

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
            f"recovery={recovery_site}, active hub={active_hub_name}, "
            f"passive hub={passive_hub_name}"
        )

        logger.test_step("Start the continuously running IO workload on every VM")
        fa_dr_helpers.start_continuous_vm_io(apps)

        logger.test_step("Verify RPO=0 is in place before the disaster")
        fa_dr_helpers.verify_rpo_zero(apps, stage="workload deployment")

        logger.test_step("Capture the initial data baseline and its checksums")
        data_baseline = fa_dr_helpers.DataBaseline()
        data_baseline.add_data(apps, file_path="/dd_file_baseline.txt")

        logger.test_step(
            f"Choose the SAN LUN that goes down with the primary cluster "
            f"({source_site})"
        )
        config.switch_to_cluster_by_name(source_site)
        source_site_nodes = node.get_node_objs()
        failover_lun_wwn, failover_fs_name = fa_hub_helpers.pick_failover_lun()

        config.switch_ctx(active_hub_index)
        active_hub_nodes = node.get_node_objs()

        def start_nodes_teardown():
            for index, nodes, name in (
                (source_site_index, source_site_nodes, source_site),
                (active_hub_index, active_hub_nodes, active_hub_name),
            ):
                logger.info(f"Ensuring the nodes of {name} are started in teardown")
                try:
                    nodes_multicluster[index].start_nodes(nodes=nodes)
                except Exception as ex:
                    logger.warning(f"Failed to start the nodes of {name}: {ex}")

        request.addfinalizer(start_nodes_teardown)

        logger.test_step(f"Shut down the primary managed cluster ({source_site})")
        nodes_multicluster[source_site_index].stop_nodes(nodes=source_site_nodes)

        logger.test_step(f"Shut down the active hub ({active_hub_name})")
        nodes_multicluster[active_hub_index].stop_nodes(nodes=active_hub_nodes)

        logger.test_step(
            f"Detach the SAN LUN {failover_lun_wwn} of filesystem "
            f"{failover_fs_name} from {source_site}"
        )
        with fa_hub_helpers.detached_cluster_lun(failover_lun_wwn, source_site):
            logger.test_step(
                f"Restore the ACM backup on the passive hub ({passive_hub_name}) "
                f"and make it the active one"
            )
            fa_hub_helpers.recover_to_passive_hub([recovery_site])

            logger.test_step(
                f"Fail all applications over to the secondary managed cluster "
                f"({recovery_site}) from the recovered hub"
            )
            for app in apps:
                logger.info(f"Failing over application {app} to {recovery_site}")
                failover_kwargs = dict(
                    failover_cluster=recovery_site,
                    namespace=app.namespace,
                    workload_type=app.workload_type,
                    workload_placement_name=app.placement_name,
                    skip_odf_cli_validation=True,
                )
                if app.is_discovered_app:
                    failover_kwargs.update(
                        discovered_apps=True,
                        old_primary=source_site,
                    )
                dr_helpers.failover(**failover_kwargs)

            logger.test_step(
                "Workaround DFBUGS-10666: replace the placeholder storage ids "
                "the recovered hub handed the VolumeReplicationGroups. Remove "
                "this step once the bug is fixed."
            )
            fa_hub_helpers.fix_vrg_manifestwork_storage_ids(recovery_site)

            logger.test_step(
                f"Verify all application resources are running on {recovery_site}"
            )
            config.switch_to_cluster_by_name(recovery_site)
            for app in apps:
                fa_dr_helpers.verify_app_resources_created(app)

            logger.test_step(f"Verify the continuous IO is running on {recovery_site}")
            fa_dr_helpers.verify_continuous_vm_io(
                apps, stage="failover to secondary cluster post hub recovery"
            )

            logger.test_step(f"Validate the data integrity on {recovery_site}")
            data_baseline.verify(
                apps, stage="failover to secondary cluster post hub recovery"
            )

            logger.test_step(
                f"Generate additional data and record the new checksums on "
                f"{recovery_site} after the failover"
            )
            data_baseline.add_data(apps, file_path="/dd_file_after_failover.txt")

            logger.test_step(
                f"Power the primary managed cluster ({source_site}) back up"
            )
            nodes_multicluster[source_site_index].start_nodes(nodes=source_site_nodes)
            config.switch_to_cluster_by_name(source_site)
            node.wait_for_nodes_status(timeout=600)

            logger.test_step(
                f"Let {source_site} rejoin the recovered hub ({passive_hub_name})"
            )
            fa_hub_helpers.refresh_managed_cluster_import(source_site)
            fa_hub_helpers.wait_for_managed_cluster_import(source_site)

            logger.test_step(
                f"Wait for filesystem {failover_fs_name} to unmount on "
                f"{source_site}, which has come back without its LUN"
            )
            config.switch_to_cluster_by_name(source_site)
            fa_hub_helpers.wait_for_filesystem_unmounted(failover_fs_name)

            logger.test_step(
                "Drop the AppliedManifestWork eviction grace period so the "
                "resources of the old primary are evicted"
            )
            fa_hub_helpers.remove_klusterlet_config_eviction_grace_period()

            logger.test_step(
                f"Verify the applications have been deleted from the primary "
                f"managed cluster ({source_site})"
            )
            config.switch_to_cluster_by_name(source_site)
            for app in apps:
                fa_dr_helpers.verify_app_resources_deleted(app)

        logger.test_step(
            f"Verify filesystem {failover_fs_name} mounts again on {source_site} "
            f"now that its LUN is back"
        )
        config.switch_to_cluster_by_name(source_site)
        fa_hub_helpers.wait_for_filesystem_mounted(failover_fs_name)

        logger.test_step(
            f"Relocate all applications back to the primary managed cluster "
            f"({source_site})"
        )
        fa_dr_helpers.relocate_dr_apps(apps, cycle=1)

        logger.test_step(
            f"Verify the continuous IO is running on the primary managed "
            f"cluster ({source_site})"
        )
        fa_dr_helpers.verify_continuous_vm_io(
            apps, stage="relocate back to primary cluster post hub recovery"
        )

        logger.test_step(
            f"Final validation: verify the integrity of all "
            f"{len(data_baseline.tracked_files)} files written during the test"
        )
        data_baseline.verify(
            apps, stage="relocate back to primary cluster post hub recovery"
        )

        logger.test_step("Final validation: verify every application is healthy")
        fa_dr_helpers.verify_workloads_healthy(
            apps, stage="relocate back to primary cluster post hub recovery"
        )

        logger.test_step(
            "Final validation: verify RPO=0 survived the hub recovery, the "
            "failover and the relocation"
        )
        fa_dr_helpers.verify_rpo_zero(
            apps, stage="relocate back to primary cluster post hub recovery"
        )

        logger.test_step("Final validation: verify both managed clusters are stable")
        fa_dr_helpers.verify_system_stability(
            managed_clusters, stage="relocate back to primary cluster post hub recovery"
        )
