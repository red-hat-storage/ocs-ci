"""
Day-2 Object Lock enablement testing for MCG/NooBaa via the ODF Console UI.

A single comprehensive test that enables Object Lock day-2 through the UI and
verifies, across both UI and the S3 API, old-vs-new object behavior, default
retention inheritance, COMPLIANCE immutability, legal hold independence, default
retention updates, and the OBC variants.

Object uploads are done via the S3 API (reliable version-id capture) while the UI
drives day-2 enablement, per-object retention/legal-hold actions, and read-back
verification, matching each scenario's CLI/UI split.
"""

import logging
from datetime import datetime, timedelta

import botocore.exceptions
import pytest

from ocs_ci.framework.pytest_customization.marks import (
    black_squad,
    mcg,
    polarion_id,
    runs_on_provider,
    skipif_external_mode,
    skipif_ibm_cloud_managed,
    skipif_ocs_version,
    tier2,
    ui,
)
from ocs_ci.framework import config
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs.bucket_utils import (
    remove_object_lock_from_objects_in_bucket,
    s3_delete_bucket,
    s3_delete_object,
    s3_get_object_lock_configuration,
    s3_get_object_legal_hold,
    s3_get_object_retention,
    s3_list_object_versions,
    s3_put_object,
    s3_put_object_retention,
    verify_object_lock_protection,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.objectbucket import OBC
from ocs_ci.ocs.ui.page_objects.buckets_tab import BucketsTab
from ocs_ci.ocs.ui.page_objects.object_lock_tab import ObjectLockTab

logger = logging.getLogger(__name__)

UI_GOVERNANCE = "Governance mode"
UI_COMPLIANCE = "Compliance mode"
UI_UNIT_DAYS = "Days"


@ui
@black_squad
@mcg
@runs_on_provider
@tier2
@skipif_external_mode
@skipif_ibm_cloud_managed
@skipif_ocs_version("<5.1")
class TestObjectLockDay2UI(MCGTest):
    """
    End-to-end day-2 Object Lock enablement via the ODF Console UI.
    """

    def _upload_and_get_version(self, mcg_obj, bucket_name, key, data="object-data"):
        """
        Upload an object via the S3 API and return its version id.

        The boto3 ``put_object`` response already carries the new object's
        ``VersionId`` on a versioned bucket, so no follow-up list call is needed.

        Args:
            mcg_obj: MCG object with S3 credentials.
            bucket_name (str): Bucket to upload into.
            key (str): Object key.
            data (str): Object body.

        Returns:
            str: Version id of the uploaded object, or None if the bucket is
            unversioned.
        """
        return s3_put_object(mcg_obj, bucket_name, key, data).get("VersionId")

    @pytest.fixture(scope="function")
    def object_lock_cleanup(self, request, mcg_obj):
        """
        Register buckets (and OBCs) for Object-Lock-safe teardown.

        For every registered resource the finalizer first strips lock settings from
        the NooBaa DB (the only way to free COMPLIANCE objects), then empties the
        bucket version by version, then deletes the resource itself -- the S3 bucket
        via ``s3_delete_bucket``, or the OBC via its ObjectBucketClaim (which removes
        the backing bucket). Every step is guarded and idempotent, so a mid-test
        failure still cleans up.

        Returns:
            function: Call with (bucket_name, obc_name=None) to register a resource.
                Pass obc_name for OBC-backed buckets so the claim is deleted.
        """
        resources_to_cleanup = []

        def _register(bucket_name, obc_name=None):
            if bucket_name and not any(
                b == bucket_name for b, _ in resources_to_cleanup
            ):
                resources_to_cleanup.append((bucket_name, obc_name))

        def _cleanup():
            for bucket_name, obc_name in resources_to_cleanup:
                logger.info(f"Cleaning up Object Lock bucket '{bucket_name}'")
                try:
                    remove_object_lock_from_objects_in_bucket(bucket_name)
                except Exception as e:
                    logger.warning(f"DB lock-scrub failed for '{bucket_name}': {e}")

                try:
                    all_versions = s3_list_object_versions(mcg_obj, bucket_name)
                    for version in all_versions.get("Versions", []) + all_versions.get(
                        "DeleteMarkers", []
                    ):
                        s3_delete_object(
                            mcg_obj,
                            bucket_name,
                            version["Key"],
                            versionid=version["VersionId"],
                        )
                except Exception as e:
                    logger.warning(f"Emptying '{bucket_name}' failed: {e}")

                # Delete the resource itself: an OBC via its claim (cascades to the
                # backing bucket), otherwise the standalone S3 bucket.
                try:
                    if obc_name:
                        OCP(
                            kind="ObjectBucketClaim",
                            namespace=config.ENV_DATA["cluster_namespace"],
                        ).delete(resource_name=obc_name)
                    else:
                        s3_delete_bucket(mcg_obj, bucket_name)
                except Exception as e:
                    logger.warning(f"Deleting resource for '{bucket_name}' failed: {e}")

        request.addfinalizer(_cleanup)
        return _register

    @polarion_id("OCS-8490")
    def test_object_lock_day2_comprehensive(
        self,
        setup_ui_class_factory,
        mcg_obj,
        object_lock_cleanup,
    ):
        """
        Object Lock enablement - comprehensive UI + CLI flow.

        Scope note: this covers only the UI / day-2 behavior not exercised by the
        CLI suite (tests/functional/object/mcg/test_object_lock.py). Retention
        immutability internals, legal-hold-after-retention-expiry, multipart,
        lifecycle and pod-restart resilience are already covered there via the S3 API.

        Phases:
        1. Setup: regular S3 bucket (no Object Lock), upload 2 legacy objects.
        2. Day-2 enablement (UI): enable Object Lock with default GOVERNANCE 30d.
        3. Old vs new: legacy objects unprotected/deletable; new object inherits 30d.
        4. Mixed retention: COMPLIANCE 365d object, attempt shorten via UI (blocked).
        5. Legal hold: apply then remove via UI, verify status via S3.
        6. Update default retention (UI): COMPLIANCE 180d applies to new objects only.
        7. OBC variant (UI): create OBC via UI, enable COMPLIANCE 90d via UI,
           verify inheritance and that its COMPLIANCE object is protected from
           deletion without bypass (lock-specific; Phase 3 is the unlocked control).
        """
        setup_ui_class_factory()
        object_lock_tab = ObjectLockTab()

        logger.test_step("Phase 1: Create regular S3 bucket and upload legacy objects")
        BucketsTab().nav_object_storage_page()
        _, bucket_name = BucketsTab().create_bucket_ui("s3", return_name=True)
        object_lock_cleanup(bucket_name)
        logger.info(f"Created bucket without Object Lock: {bucket_name}")

        for legacy_key in ["legacy-1", "legacy-2"]:
            s3_put_object(mcg_obj, bucket_name, legacy_key, "legacy-data")
        logger.info("Uploaded 2 legacy objects before Object Lock enablement")

        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            s3_get_object_lock_configuration(mcg_obj, bucket_name)
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"Object Lock not configured yet, as expected: {error_code}")
        assert (
            error_code == "ObjectLockConfigurationNotFoundError"
        ), f"Expected ObjectLockConfigurationNotFoundError, got {error_code}"

        logger.test_step("Phase 2: Enable Object Lock (UI) with default GOVERNANCE 30d")
        object_lock_tab.enable_object_lock(bucket_name)
        object_lock_tab.set_default_retention(UI_GOVERNANCE, 30, UI_UNIT_DAYS)

        ui_status = object_lock_tab.get_object_lock_status()
        logger.assertion(f"UI Object Lock status: {ui_status}")
        assert (
            "Enabled" in ui_status
        ), f"UI should show Object Lock Enabled, got {ui_status}"

        lock_config = s3_get_object_lock_configuration(mcg_obj, bucket_name)
        default_retention = lock_config["ObjectLockConfiguration"]["Rule"][
            "DefaultRetention"
        ]
        logger.assertion(f"Default retention via S3: {default_retention}")
        assert lock_config["ObjectLockConfiguration"]["ObjectLockEnabled"] == "Enabled"
        assert default_retention["Mode"] == "GOVERNANCE"
        assert default_retention["Days"] == 30

        versioning = mcg_obj.s3_client.get_bucket_versioning(Bucket=bucket_name)
        logger.assertion(f"Versioning auto-enabled: {versioning.get('Status')}")
        assert versioning.get("Status") == "Enabled"

        logger.test_step("Phase 3: Old objects unprotected, new object inherits 30d")
        for legacy_key in ["legacy-1", "legacy-2"]:
            verify_object_lock_protection(
                mcg_obj, bucket_name, legacy_key, expect_protected=False
            )
        logger.info(
            "Legacy versions were deletable without bypass (enablement not retroactive)"
        )

        new_version = self._upload_and_get_version(mcg_obj, bucket_name, "new-object")
        retention = s3_get_object_retention(mcg_obj, bucket_name, "new-object")
        logger.assertion(f"new-object retention: {retention['Retention']}")
        assert retention["Retention"]["Mode"] == "GOVERNANCE"
        verify_object_lock_protection(
            mcg_obj,
            bucket_name,
            "new-object",
            version_id=new_version,
            expect_protected=True,
        )

        logger.info("Verifying the per-object Set Retention modal is reachable")
        object_lock_tab.open_object_retention("new-object", bucket_name=bucket_name)
        assert (
            object_lock_tab.is_set_retention_modal_open()
        ), "Set Retention modal should open for new-object"
        object_lock_tab.close_modal()

        logger.test_step("Phase 4: COMPLIANCE object - shorten/downgrade blocked")
        comp_version = self._upload_and_get_version(mcg_obj, bucket_name, "comp-object")
        retain_365d = datetime.utcnow() + timedelta(days=365)
        s3_put_object_retention(
            mcg_obj,
            bucket_name,
            "comp-object",
            "COMPLIANCE",
            retain_365d,
            version_id=comp_version,
        )
        retention = s3_get_object_retention(
            mcg_obj, bucket_name, "comp-object", version_id=comp_version
        )
        logger.assertion(
            f"comp-object retention mode: {retention['Retention']['Mode']}"
        )
        assert retention["Retention"]["Mode"] == "COMPLIANCE"

        logger.info(
            "Attempting to shorten COMPLIANCE retention via UI (should be blocked)"
        )
        object_lock_tab.open_object_retention("comp-object", bucket_name=bucket_name)
        object_lock_tab.edit_object_retention(
            UI_COMPLIANCE, 7, UI_UNIT_DAYS, submit=False
        )
        save_enabled = object_lock_tab.is_object_retention_save_enabled()
        logger.assertion(
            f"Set button enabled after COMPLIANCE shorten attempt: {save_enabled}"
        )
        if save_enabled:
            logger.info("UI did not disable Set; submitting so S3 can prove rejection")
            object_lock_tab.submit_object_retention()
        object_lock_tab.close_modal()
        retention_after = s3_get_object_retention(
            mcg_obj, bucket_name, "comp-object", version_id=comp_version
        )
        logger.assertion(
            f"COMPLIANCE retention unchanged after UI shorten attempt: "
            f"{retention_after['Retention']['Mode']}"
        )
        assert retention_after["Retention"]["Mode"] == "COMPLIANCE"
        assert (
            retention_after["Retention"]["RetainUntilDate"]
            == retention["Retention"]["RetainUntilDate"]
        ), "COMPLIANCE retention must not be shortened via UI"

        logger.test_step("Phase 5: Apply and remove legal hold via UI")
        lh_version = self._upload_and_get_version(mcg_obj, bucket_name, "lh-object")

        logger.info("Applying legal hold via UI")
        object_lock_tab.open_object_legal_hold("lh-object", bucket_name=bucket_name)
        object_lock_tab.apply_object_legal_hold()

        legal_hold = s3_get_object_legal_hold(mcg_obj, bucket_name, "lh-object")
        logger.assertion(
            f"Legal hold status after UI apply: {legal_hold['LegalHold']['Status']}"
        )
        assert legal_hold["LegalHold"]["Status"] == "ON"

        logger.info("Verifying the object is protected while legal hold is on")
        verify_object_lock_protection(
            mcg_obj,
            bucket_name,
            "lh-object",
            version_id=lh_version,
            expect_protected=True,
        )

        logger.info("Removing legal hold via UI")
        object_lock_tab.open_object_legal_hold("lh-object", bucket_name=bucket_name)
        object_lock_tab.remove_object_legal_hold()
        legal_hold = s3_get_object_legal_hold(mcg_obj, bucket_name, "lh-object")
        logger.assertion(
            f"Legal hold status after UI remove: {legal_hold['LegalHold']['Status']}"
        )
        assert legal_hold["LegalHold"]["Status"] == "OFF"
        logger.test_step(
            "Phase 6: Update default retention (UI) affects new objects only"
        )
        before_version = self._upload_and_get_version(
            mcg_obj, bucket_name, "before-update"
        )
        before_retention = s3_get_object_retention(
            mcg_obj, bucket_name, "before-update", version_id=before_version
        )
        assert before_retention["Retention"]["Mode"] == "GOVERNANCE"

        logger.info("Changing default retention to COMPLIANCE 180d via UI")
        object_lock_tab.navigate_to_properties_tab(bucket_name)
        object_lock_tab.update_default_retention(UI_COMPLIANCE, 180, UI_UNIT_DAYS)

        lock_config = s3_get_object_lock_configuration(mcg_obj, bucket_name)
        default_retention = lock_config["ObjectLockConfiguration"]["Rule"][
            "DefaultRetention"
        ]
        logger.assertion(f"Updated default retention: {default_retention}")
        assert default_retention["Mode"] == "COMPLIANCE"
        assert default_retention["Days"] == 180

        s3_put_object(mcg_obj, bucket_name, "after-update", "object-data")
        after_retention = s3_get_object_retention(mcg_obj, bucket_name, "after-update")
        logger.assertion(
            f"after-update inherits: {after_retention['Retention']['Mode']}"
        )
        assert after_retention["Retention"]["Mode"] == "COMPLIANCE"

        before_retention_now = s3_get_object_retention(
            mcg_obj, bucket_name, "before-update", version_id=before_version
        )
        logger.assertion(
            f"before-update unchanged: {before_retention_now['Retention']['Mode']}"
        )
        assert (
            before_retention_now["Retention"]["Mode"] == "GOVERNANCE"
        ), "Default-retention change must not affect existing objects"

        logger.test_step(
            "Phase 7: OBC variant - create via UI, enable COMPLIANCE 90d via UI"
        )
        BucketsTab().nav_object_storage_page()
        _, obc_ui_claim = BucketsTab().create_bucket_ui("obc", return_name=True)
        obc_ui_bucket = OBC(obc_ui_claim).bucket_name
        object_lock_cleanup(obc_ui_bucket, obc_name=obc_ui_claim)
        logger.info(f"UI OBC claim '{obc_ui_claim}' -> bucket '{obc_ui_bucket}'")

        object_lock_tab.enable_object_lock(obc_ui_bucket)
        object_lock_tab.set_default_retention(UI_COMPLIANCE, 90, UI_UNIT_DAYS)

        lock_config = s3_get_object_lock_configuration(mcg_obj, obc_ui_bucket)
        default_retention = lock_config["ObjectLockConfiguration"]["Rule"][
            "DefaultRetention"
        ]
        logger.assertion(f"OBC (UI) default retention: {default_retention}")
        assert lock_config["ObjectLockConfiguration"]["ObjectLockEnabled"] == "Enabled"
        assert default_retention["Mode"] == "COMPLIANCE"
        assert default_retention["Days"] == 90

        s3_put_object(mcg_obj, obc_ui_bucket, "obc-ui-object", "object-data")
        logger.info(
            "Verifying the OBC's COMPLIANCE object is protected from deletion "
            "without bypass (lock-specific)"
        )
        verify_object_lock_protection(
            mcg_obj, obc_ui_bucket, "obc-ui-object", expect_protected=True
        )
