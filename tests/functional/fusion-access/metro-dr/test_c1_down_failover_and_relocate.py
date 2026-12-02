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
from ocs_ci.helpers import dr_helpers
from ocs_ci.helpers import fusionaccess_dr_helpers as fa_dr_helpers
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
            4. Shut down the primary cluster (c1).
            5. Perform a failover for all applications to the secondary cluster
               and confirm they are actively running there.
            6. Add inline comment: TODO: Bring down the connected SAN storage disk in c1.
            7. Power back up the primary cluster (c1).
            8. Add inline comment: TODO: Wait for the filesystem (FS) to unmount.
            9. Verify that the applications have been deleted from c1.
            10. Add inline comment: TODO: Bring the SAN disk back up.
            11. Relocate all applications back to the primary cluster (c1).
            12. Validate data integrity and verify system stability.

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

        logger.test_step("Verify RPO=0 is in place before the failover")
        fa_dr_helpers.verify_rpo_zero(apps, stage="workload deployment")

        logger.test_step("Capture the initial data baseline and its checksums")
        data_baseline = fa_dr_helpers.DataBaseline()
        data_baseline.add_data(apps, file_path="/dd_file_baseline.txt")

        config.switch_to_cluster_by_name(source_site)
        source_site_nodes = node.get_node_objs()

        def start_nodes_teardown():
            logger.info(f"Ensuring nodes on {source_site} are started in teardown")
            try:
                nodes_multicluster[source_site_index].start_nodes(
                    nodes=source_site_nodes
                )
            except Exception as ex:
                logger.warning(f"Failed to start nodes in teardown: {ex}")

        request.addfinalizer(start_nodes_teardown)

        logger.test_step(f"Shut down the primary cluster ({source_site})")
        logger.info(f"Stopping all nodes of primary cluster {source_site}")
        nodes_multicluster[source_site_index].stop_nodes(nodes=source_site_nodes)

        logger.test_step(
            f"Perform a failover for all applications to the secondary cluster ({recovery_site}) "
            f"and confirm they are actively running there"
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

        logger.info(
            f"Verifying all application resources are running on {recovery_site}"
        )
        config.switch_to_cluster_by_name(recovery_site)
        for app in apps:
            fa_dr_helpers.verify_app_resources_created(app)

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

        # TODO: Bring down the connected SAN storage disk in c1.

        logger.test_step(f"Power back up the primary cluster ({source_site})")
        nodes_multicluster[source_site_index].start_nodes(nodes=source_site_nodes)
        config.switch_to_cluster_by_name(source_site)
        node.wait_for_nodes_status(timeout=600)

        # TODO: Wait for the filesystem (FS) to unmount.

        logger.test_step(
            f"Verify that the applications have been deleted from primary cluster ({source_site})"
        )
        config.switch_to_cluster_by_name(source_site)
        for app in apps:
            fa_dr_helpers.verify_app_resources_deleted(app)

        # TODO: Bring the SAN disk back up.

        logger.test_step(
            f"Relocate all applications back to the primary cluster ({source_site})"
        )
        fa_dr_helpers.relocate_dr_apps(apps, cycle=1)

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
        fa_dr_helpers.verify_rpo_zero(apps, stage="relocate back to primary cluster")

        logger.test_step("Final validation: verify both managed clusters are stable")
        fa_dr_helpers.verify_system_stability(
            managed_clusters, stage="relocate back to primary cluster"
        )
