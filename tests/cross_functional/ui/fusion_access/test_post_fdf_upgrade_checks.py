"""
Post-FDF-upgrade checks for Fusion Access resources created before upgrade.

Verifies existence and healthy/Running state only for:
  - SAN LUN group / filesystem from test_create_filesystem.py
  - VirtualMachine from test_virtualmachine_lifecycle.py

Pre-upgrade tests must have recorded names in pytest cache.
"""

import logging
import pytest

from ocs_ci.framework.pytest_customization.marks import (
    fa_functional,
    fusion_access_required,
    ignore_leftovers,
    post_fdf_upgrade,
    yellow_squad,
)
from ocs_ci.framework.testlib import ManageTest, ui
from ocs_ci.helpers.fusion_access_helpers import (
    discover_and_login_san_iscsi_on_workers,
)
from ocs_ci.ocs.cnv.virtual_machine import VirtualMachine
from ocs_ci.ocs.ui.page_objects.fusion_access_ui import FusionAccessUI

logger = logging.getLogger(__name__)

# Must match keys used by the @pre_fdf_upgrade tests
CACHE_KEY_LUN_GROUP = "fusion_access/pre_upgrade_lun_group"
CACHE_KEY_VM_NAME = "fusion_access/pre_upgrade_vm_name"
CACHE_KEY_VM_NAMESPACE = "fusion_access/pre_upgrade_vm_namespace"


@ui
@yellow_squad
@fusion_access_required
@ignore_leftovers
class TestFilesystemPostFDFUpgrade(ManageTest):
    """
    Post-FDF-upgrade UI verification for the pre-upgrade SAN filesystem.
    """

    @pytest.fixture(autouse=True)
    def setup_ui(self, setup_ui_class_factory):
        """
        Setup UI session for filesystem verification.

        Args:
            setup_ui_class_factory: Factory fixture to setup UI session
        """
        self.setup_ui_class_factory = setup_ui_class_factory

    @fa_functional
    @post_fdf_upgrade
    def test_filesystem_healthy_after_fdf_upgrade(self, request):
        """
        Verify the pre-upgrade SAN LUN group / filesystem still exists and is healthy.

        After upgrade, worker reboots can drop iSCSI initiator sessions, so this
        test rediscovers/logs in to the SAN target before UI verification.

        Steps:
        1. Load LUN group name from pytest cache (set by pre-upgrade test).
        2. Rediscover and login iSCSI targets on all worker nodes; wait for LUNs.
        3. Navigate to Storage > External systems > SAN Storage.
        4. Assert Scale connection is green and the LUN group row is Healthy/OK.
        """
        # Pre-upgrade clears this key before fallible prep and sets it only after
        # successful verification, so a failed prep cannot leave a stale identity.
        lun_group_name = request.config.cache.get(CACHE_KEY_LUN_GROUP, None)
        assert lun_group_name, (
            "No pre-upgrade LUN group name in pytest cache; "
            "test_connect_san_storage_and_create_filesystem must run with "
            "@pre_fdf_upgrade before FDF upgrade"
        )
        logger.info(
            f"Post-FDF-upgrade: verifying LUN group / filesystem '{lun_group_name}'"
        )

        logger.info(
            "Post-FDF-upgrade: rediscovering iSCSI sessions on workers "
            "(sessions may have dropped after upgrade reboot)"
        )
        discover_and_login_san_iscsi_on_workers(wait_for_luns_seconds=120)

        self.setup_ui_class_factory()
        fusion_access = FusionAccessUI()
        fusion_access.nav_external_systems_page()
        fusion_access.navigate_to_san_storage_tab()
        fusion_access.take_screenshot("post_upgrade_san_storage_tab")
        fusion_access.wait_for_filesystem_and_verify_connection(
            lun_group_name=lun_group_name,
        )
        logger.info(
            f"Post-FDF-upgrade: LUN group '{lun_group_name}' exists and is healthy"
        )


@yellow_squad
@fusion_access_required
@ignore_leftovers
class TestVirtualMachinePostFDFUpgrade(ManageTest):
    """
    Post-FDF-upgrade CLI verification for the pre-upgrade VirtualMachine.
    """

    @fa_functional
    @post_fdf_upgrade
    def test_vm_running_after_fdf_upgrade(self, request):
        """
        Verify the pre-upgrade VirtualMachine still exists and is Running.

        Steps:
        1. Load VM name and namespace from pytest cache (set by pre-upgrade test).
        2. Construct VirtualMachine and assert the CR exists via get().
        3. Wait until the VM reaches Running via wait_for_vm_status().
        """
        # Pre-upgrade clears these keys before fallible prep and sets them only
        # after the VM is Running, so a failed prep cannot leave a stale identity.
        vm_name = request.config.cache.get(CACHE_KEY_VM_NAME, None)
        namespace = request.config.cache.get(CACHE_KEY_VM_NAMESPACE, None)
        assert vm_name and namespace, (
            "No pre-upgrade VM identity in pytest cache; "
            "test_create_virtualmachine_from_instancetype must run with "
            "@pre_fdf_upgrade before FDF upgrade"
        )
        logger.info(
            f"Post-FDF-upgrade: verifying VM '{vm_name}' in namespace '{namespace}'"
        )

        vm = VirtualMachine(vm_name=vm_name, namespace=namespace)
        assert vm.get(), (
            f"VirtualMachine '{vm_name}' not found in namespace '{namespace}' "
            "after FDF upgrade"
        )
        logger.info(f"Post-FDF-upgrade: waiting for VM '{vm_name}' to reach Running")
        vm.wait_for_vm_status(timeout=600)
        logger.info(
            f"Post-FDF-upgrade: VM '{vm_name}' exists and is Running in '{namespace}'"
        )
