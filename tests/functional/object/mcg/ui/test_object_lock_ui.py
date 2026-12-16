"""
Object Lock enablement testing for MCG/NooBaa via the ODF Console UI.

"""

import logging
from datetime import datetime, timedelta, timezone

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
from ocs_ci.ocs import constants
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
from ocs_ci.ocs.resources.objectbucket import OBC, wait_for_obc_phase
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

    @staticmethod
    def _assert_retention_window(retention, upload_start, upload_end, expected_days):
        """
        Assert the object's RetainUntilDate matches upload time plus expected_days.

        Guards against an implementation that stamps every object with a fixed (e.g.
        one-day) deadline while still reporting the correct Mode / Days: the deadline
        must fall roughly in ``[upload_start, upload_end] + expected_days``.

        Args:
            retention (dict): ``s3_get_object_retention`` response.
            upload_start (datetime): Tz-aware time captured just before the upload.
            upload_end (datetime): Tz-aware time captured just after the upload.
            expected_days (int): Expected retention period in days.
        """
        retain_until = retention["Retention"]["RetainUntilDate"]
        tolerance = timedelta(minutes=10)
        lower = upload_start + timedelta(days=expected_days) - tolerance
        upper = upload_end + timedelta(days=expected_days) + tolerance
        assert lower <= retain_until <= upper, (
            f"RetainUntilDate {retain_until} outside expected window "
            f"[{lower}, {upper}] for a {expected_days}-day retention"
        )

    @pytest.fixture(scope="function")
    def object_lock_cleanup(self, request, mcg_obj):
        """
        Register buckets (and OBCs) for Object-Lock-safe teardown.

        Returns:
            function: Call with (bucket_name=None, obc_name=None) to register a
                resource. For an OBC, register the claim immediately after creation
                (before waiting for Bound) with ``obc_name`` only; call again with the
                resolved ``bucket_name`` once available -- the entry is matched by
                ``obc_name`` and updated in place. The backing bucket is resolved from
                the claim at teardown when a bucket name was never captured.
        """
        resources_to_cleanup = []

        def _register(bucket_name=None, obc_name=None):
            for i, (b, o) in enumerate(resources_to_cleanup):
                if obc_name and o == obc_name:
                    resources_to_cleanup[i] = (bucket_name or b, obc_name)
                    return
                if bucket_name and b == bucket_name and o is None:
                    return
            resources_to_cleanup.append((bucket_name, obc_name))

        def _cleanup():
            for bucket_name, obc_name in resources_to_cleanup:
                # A claim registered before it reached Bound has no bucket name yet;
                # resolve it from the claim now so the backing bucket can be scrubbed.
                if not bucket_name and obc_name:
                    try:
                        bucket_name = OBC(obc_name).bucket_name
                    except Exception as e:
                        logger.warning(
                            f"Could not resolve bucket for OBC '{obc_name}': {e}"
                        )

                if bucket_name:
                    logger.info(f"Cleaning up Object Lock bucket '{bucket_name}'")
                    try:
                        remove_object_lock_from_objects_in_bucket(bucket_name)
                    except Exception as e:
                        logger.warning(f"DB lock-scrub failed for '{bucket_name}': {e}")

                    try:
                        all_versions = s3_list_object_versions(mcg_obj, bucket_name)
                    except Exception as e:
                        logger.warning(
                            f"Listing versions for '{bucket_name}' failed: {e}"
                        )
                        all_versions = {}

                    for version in all_versions.get("Versions", []) + all_versions.get(
                        "DeleteMarkers", []
                    ):
                        try:
                            s3_delete_object(
                                mcg_obj,
                                bucket_name,
                                version["Key"],
                                versionid=version["VersionId"],
                            )
                        except Exception as e:
                            logger.warning(
                                f"Deleting version '{version['VersionId']}' of "
                                f"'{version['Key']}' in '{bucket_name}' failed: {e}"
                            )

                try:
                    if obc_name:
                        OCP(
                            kind="ObjectBucketClaim",
                            namespace=config.ENV_DATA["cluster_namespace"],
                        ).delete(resource_name=obc_name)
                    elif bucket_name:
                        s3_delete_bucket(mcg_obj, bucket_name)
                except Exception as e:
                    logger.warning(
                        f"Deleting resource (bucket='{bucket_name}', "
                        f"obc='{obc_name}') failed: {e}"
                    )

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

        upload_start = datetime.now(timezone.utc)
        new_version = self._upload_and_get_version(mcg_obj, bucket_name, "new-object")
        upload_end = datetime.now(timezone.utc)
        retention = s3_get_object_retention(mcg_obj, bucket_name, "new-object")
        logger.assertion(f"new-object retention: {retention['Retention']}")
        assert retention["Retention"]["Mode"] == "GOVERNANCE"
        self._assert_retention_window(retention, upload_start, upload_end, 30)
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
        retain_365d = datetime.now(timezone.utc) + timedelta(days=365)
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
        assert (
            not save_enabled
        ), "Console must keep 'Set' disabled for a COMPLIANCE shorten/downgrade"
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
        upload_start = datetime.now(timezone.utc)
        before_version = self._upload_and_get_version(
            mcg_obj, bucket_name, "before-update"
        )
        upload_end = datetime.now(timezone.utc)
        before_retention = s3_get_object_retention(
            mcg_obj, bucket_name, "before-update", version_id=before_version
        )
        assert before_retention["Retention"]["Mode"] == "GOVERNANCE"
        self._assert_retention_window(before_retention, upload_start, upload_end, 30)
        before_retain_until = before_retention["Retention"]["RetainUntilDate"]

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

        upload_start = datetime.now(timezone.utc)
        s3_put_object(mcg_obj, bucket_name, "after-update", "object-data")
        upload_end = datetime.now(timezone.utc)
        after_retention = s3_get_object_retention(mcg_obj, bucket_name, "after-update")
        logger.assertion(
            f"after-update inherits: {after_retention['Retention']['Mode']}"
        )
        assert after_retention["Retention"]["Mode"] == "COMPLIANCE"
        self._assert_retention_window(after_retention, upload_start, upload_end, 180)

        before_retention_now = s3_get_object_retention(
            mcg_obj, bucket_name, "before-update", version_id=before_version
        )
        logger.assertion(
            f"before-update unchanged: {before_retention_now['Retention']['Mode']}"
        )
        assert (
            before_retention_now["Retention"]["Mode"] == "GOVERNANCE"
        ), "Default-retention change must not affect existing objects"
        assert (
            before_retention_now["Retention"]["RetainUntilDate"] == before_retain_until
        ), "Default-retention change must not alter an existing object's deadline"

        logger.test_step(
            "Phase 7: OBC variant - create via UI, enable COMPLIANCE 90d via UI"
        )
        BucketsTab().nav_object_storage_page()
        _, obc_ui_claim = BucketsTab().create_bucket_ui("obc", return_name=True)
        # Register the claim for cleanup before waiting for Bound: if the claim never
        # binds, the wait raises and the finalizer must still delete the claim.
        object_lock_cleanup(obc_name=obc_ui_claim)
        wait_for_obc_phase(
            obc_ui_claim,
            config.ENV_DATA["cluster_namespace"],
            constants.STATUS_BOUND,
        )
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

        upload_start = datetime.now(timezone.utc)
        s3_put_object(mcg_obj, obc_ui_bucket, "obc-ui-object", "object-data")
        upload_end = datetime.now(timezone.utc)
        obc_retention = s3_get_object_retention(mcg_obj, obc_ui_bucket, "obc-ui-object")
        logger.assertion(f"obc-ui-object retention: {obc_retention['Retention']}")
        assert obc_retention["Retention"]["Mode"] == "COMPLIANCE"
        self._assert_retention_window(obc_retention, upload_start, upload_end, 90)
        logger.info(
            "Verifying the OBC's COMPLIANCE object is protected from deletion "
            "without bypass (lock-specific)"
        )
        verify_object_lock_protection(
            mcg_obj, obc_ui_bucket, "obc-ui-object", expect_protected=True
        )
