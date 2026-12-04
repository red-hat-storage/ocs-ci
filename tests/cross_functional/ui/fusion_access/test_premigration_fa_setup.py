"""
Premigration Fusion Access for SAN UI setup tests.

These cover storage-cluster and file-system claim creation that previously ran
during deployment. Operator install remains in deployment; SC / FS are tests.
"""

import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    fusion_access_required,
    ignore_leftovers,
    yellow_squad,
)
from ocs_ci.framework.testlib import ManageTest, tier1, ui
from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator

logger = logging.getLogger(__name__)


@ui
@tier1
@yellow_squad
@fusion_access_required
@ignore_leftovers
class TestPremigrationFusionAccessSetup(ManageTest):
    """
    Premigration Fusion Access for SAN UI setup.

    Prerequisites:
      - Fusion Access operator already deployed
      - ``DEPLOYMENT.fusion_access`` set (e.g. fusion_access.yaml)

    Order:
      1. ``test_premigration_fa_sc_creation``
      2. ``test_premigration_fa_filesystem_creation`` (requires SC from step 1)
    """

    @pytest.fixture(autouse=True)
    def setup_ui(self, setup_ui_class):
        """
        Setup UI session for the test class.

        Args:
            setup_ui_class: Fixture that logs in and closes the browser on teardown
        """
        self.page_nav = PageNavigator()

    @pytest.mark.order(1)
    def test_premigration_fa_sc_creation(self):
        """
        Create the Fusion Access for SAN storage cluster via UI.

        Test Steps:
        1. Navigate to Storage → Fusion Access for SAN.
        2. Click "Create storage cluster" and select all worker nodes.
        3. Submit the storage cluster creation form.
        """
        logger.info("Starting premigration Fusion Access storage cluster creation")
        (
            self.page_nav.nav_fusion_access_for_san_page().create_fusion_access_storage_cluster()
        )
        logger.info("Premigration Fusion Access storage cluster creation completed")

    @pytest.mark.order(2)
    def test_premigration_fa_filesystem_creation(self):
        """
        Create a Fusion Access for SAN file system claim via UI.

        Requires a storage cluster from ``test_premigration_fa_sc_creation``.

        Test Steps:
        1. Navigate to Storage → Fusion Access for SAN.
        2. Click "Create file system claim".
        3. Enter a unique claim name, select 2 LUNs, and submit.
        4. Wait for the claim to become ready.
        """
        logger.info("Starting premigration Fusion Access file system claim creation")
        fs_claim_name = self.page_nav.nav_fusion_access_for_san_page().create_fusion_access_filesystem(
            num_luns=2
        )
        logger.info(
            f"Premigration Fusion Access file system claim '{fs_claim_name}' "
            "creation completed"
        )
