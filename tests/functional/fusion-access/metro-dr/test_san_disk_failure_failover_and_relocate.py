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
from ocs_ci.helpers import fusionaccess_san_helpers as fa_san_helpers

logger = logging.getLogger(__name__)

polarion_id_san_disk_failure = "OCS-XXXX"


@mdr
@tier4a
@turquoise_squad
@fusion_access_required
class TestFusionAccessSanDiskFailureFailoverAndRelocate:
    """
    Verify failover of all Fusion Access Metro-DR application types to the
    secondary cluster when the SAN storage of the primary cluster (c1) goes
    down, followed by bringing the SAN disk back online and relocation back
    to c1.

    """

    @pytest.mark.parametrize(
        argnames=["whole_disk"],
        argvalues=[
            pytest.param(
                True,
                marks=pytest.mark.polarion_id(polarion_id_san_disk_failure),
                id="all-san-disks",
            ),
            pytest.param(
                False,
                marks=pytest.mark.polarion_id(polarion_id_san_disk_failure),
                id="active-io-san-disk",
            ),
        ],
    )
    def test_san_disk_failure_failover_and_relocate(
        self,
        request,
        whole_disk,
        fusionaccess_dr_workloads,
    ):
        """
        Test failover when the SAN storage of the primary cluster (c1) is
        down, followed by bringing the SAN disk back up and relocate back.

        Args:
            whole_disk (bool): True to take every SAN disk connected to c1
                offline, False to take offline only the SAN disk that is
                actively serving IO.

        Test steps:
            1. Deploy an ApplicationSet based CNV VM, a Discovered Apps based
               CNV VM, a Recipe protected Discovered App and a busybox
               Deployment application.
            2. Start a continuously running FIO workload inside every VM.
            3. Capture the initial data baseline and its checksums.
            4. Get the current SAN storage/disk topology list.
            5. If whole_disk is True take all the SAN disks connected to c1
               offline, otherwise take offline only the SAN disk that is
               actively serving IO.
            6. Verify that the filesystems report IO errors and that the IO
               of the applications has halted.
            7. Perform a failover for all applications to the secondary
               cluster and confirm they are actively running there.
            8. Verify that the applications have been deleted from c1.
            9. Bring the SAN disk(s) back up.
            10. Relocate all applications back to the primary cluster (c1).
            11. Validate data integrity and verify system stability.

        """
        logger.test_step("Download the virtctl binary used to reach the VMs")
        CNVInstaller().download_and_extract_virtctl_binary()

        logger.test_step(
            "Deploy ApplicationSet VM, Discovered Apps VM, Recipe protected "
            "Discovered App and busybox Deployment applications"
        )
        apps = fusionaccess_dr_workloads()
        source_site = fa_dr_helpers.get_app_primary_cluster(apps[0])
        recovery_site = fa_dr_helpers.get_app_secondary_cluster(apps[0])
        managed_clusters = [source_site, recovery_site]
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

        logger.test_step(f"Get the SAN storage/disk topology of {source_site}")
        config.switch_to_cluster_by_name(source_site)
        san_disks = fa_san_helpers.get_san_disks()
        san_outage = fa_san_helpers.SanDiskOutage()
        # The SAN disks must never stay detached from c1 when the test ends
        request.addfinalizer(san_outage.bring_up)

        if whole_disk:
            disks_to_fail = sorted(san_disks.values())
            logger.info(f"Taking all {len(disks_to_fail)} SAN disks of c1 offline")
        else:
            disk_name, disk_wwn = fa_san_helpers.get_active_io_san_disk()
            disks_to_fail = [disk_wwn]
            logger.info(f"Taking only the SAN disk serving IO ({disk_name}) offline")

        logger.test_step(f"Take the SAN disk(s) {disks_to_fail} of {source_site} down")
        san_outage.bring_down(disks_to_fail)

        logger.test_step(
            f"Verify the filesystems of {source_site} report IO errors and the "
            f"application IO has halted"
        )
        fa_san_helpers.verify_filesystems_report_io_errors()
        fa_san_helpers.verify_vm_io_halted(apps)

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

        logger.test_step(
            f"Verify that the applications have been deleted from primary cluster ({source_site})"
        )
        config.switch_to_cluster_by_name(source_site)
        for app in apps:
            fa_dr_helpers.verify_app_resources_deleted(app)

        logger.test_step(f"Bring the SAN disk(s) of {source_site} back up")
        config.switch_to_cluster_by_name(source_site)
        san_outage.bring_up()

        # TODO: Wait for the filesystem (FS) to unmount.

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
