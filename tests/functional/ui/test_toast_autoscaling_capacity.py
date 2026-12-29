"""UI tests for Automatic Capacity Scaling (StorageAutoScaler) via the console."""

import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    ui,
    tier2,
    black_squad,
    polarion_id,
    skipif_mcg_only,
    skipif_external_mode,
    skipif_lso,
    skipif_bm,
    skipif_managed_service,
    skipif_hci_client,
    skipif_ocs_version,
)
from ocs_ci.ocs.ui.page_objects.page_navigator import PageNavigator
from ocs_ci.helpers import storage_auto_scaler as sas

logger = logging.getLogger(__name__)

EXPANSION_LIMIT = "3Ti"
UPDATED_EXPANSION_LIMIT = "6Ti"


@pytest.fixture
def no_autoscaler(request):
    """Ensure no StorageAutoScaler exists before the test; clean up after."""
    sas.safe_teardown_delete_all_autoscalers()
    request.addfinalizer(sas.safe_teardown_delete_all_autoscalers)


class TestToastAutoscaling:
    """Automatic Capacity Scaling via the StorageCluster Actions modal."""

    @ui
    @tier2
    @black_squad
    @polarion_id("OCS-8486")
    @skipif_mcg_only
    @skipif_external_mode
    @skipif_lso
    @skipif_bm
    @skipif_managed_service
    @skipif_hci_client
    @skipif_ocs_version("<5.1")
    def test_autoscaling_toast(self, setup_ui_class, no_autoscaler):
        """
        Full lifecycle of Automatic Capacity Scaling via the UI:
        enable -> update expansion limit -> disable, verifying the info toast
        and the StorageAutoScaler CR at each step.
        """
        logger.test_step("Navigate to StorageCluster page")
        page = PageNavigator().nav_storage_cluster_default_page()

        # --- Enable ---
        logger.test_step(f"Enable autoscaling with expansion limit {EXPANSION_LIMIT}")

        toast_enabled = page.TOAST_AUTOSCALING_ENABLED
        title, _ = page.enable_capacity_scaling(
            expansion_limit=EXPANSION_LIMIT, expected_toast=toast_enabled
        )
        page.take_screenshot("autoscaling_enabled")
        assert toast_enabled in title, f"Expected '{toast_enabled}' in toast '{title}'"
        assert (
            sas.get_all_storage_autoscaler_names()
        ), "No StorageAutoScaler CR found after enabling autoscaling"
        spec = sas.get_storage_autoscaler_spec()
        assert spec.get("storageCapacityLimit") == EXPANSION_LIMIT, (
            f"storageCapacityLimit after enable: expected {EXPANSION_LIMIT}, "
            f"got {spec.get('storageCapacityLimit')}"
        )

        # --- Update capacity limit ---
        logger.test_step(f"Update expansion limit to {UPDATED_EXPANSION_LIMIT}")
        toast_limit_updated = page.TOAST_AUTOSCALING_LIMIT_UPDATED
        title, _ = page.set_capacity_scaling_limit(
            UPDATED_EXPANSION_LIMIT, expected_toast=toast_limit_updated
        )
        page.take_screenshot("capacity_updated")
        assert (
            toast_limit_updated in title
        ), f"Expected '{toast_limit_updated}' in toast '{title}'"
        spec = sas.get_storage_autoscaler_spec()
        assert spec.get("storageCapacityLimit") == UPDATED_EXPANSION_LIMIT, (
            f"storageCapacityLimit after update: expected {UPDATED_EXPANSION_LIMIT}, "
            f"got {spec.get('storageCapacityLimit')}"
        )

        # --- Disable ---
        logger.test_step("Disable autoscaling")
        toast_disabled = page.TOAST_AUTOSCALING_DISABLED
        title, _ = page.disable_capacity_scaling(expected_toast=toast_disabled)
        page.take_screenshot("autoscaling_disabled")
        assert (
            toast_disabled in title
        ), f"Expected '{toast_disabled}' in toast '{title}'"
        assert (
            not sas.get_all_storage_autoscaler_names()
        ), "StorageAutoScaler CR still present after disabling autoscaling"
