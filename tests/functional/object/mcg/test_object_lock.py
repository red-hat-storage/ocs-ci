"""
End-to-end Object Lock testing for MCG/NooBaa.
Tests GOVERNANCE and COMPLIANCE modes with comprehensive coverage.
"""

import json
import logging
import pytest
import time
from datetime import datetime, timedelta, timezone
from functools import partial

import botocore.exceptions

from ocs_ci.framework.pytest_customization.marks import (
    tier2,
    red_squad,
    runs_on_provider,
    mcg,
    jira,
    polarion_id,
    pre_upgrade,
    post_upgrade,
    skipif_external_mode,
    skipif_ibm_cloud_managed,
)
from ocs_ci.ocs.bucket_utils import (
    bulk_s3_put_bucket_lifecycle_config,
    put_bucket_policy,
    run_s3_ops_in_parallel,
    s3_get_bucket_versioning,
    s3_get_object,
    s3_get_object_version_ids,
    s3_put_object_lock_configuration,
    s3_get_object_lock_configuration,
    s3_put_object,
    s3_put_object_retention,
    s3_get_object_retention,
    s3_put_object_legal_hold,
    s3_get_object_legal_hold,
    verify_object_lock_protection,
    upload_object_via_multipart,
    s3_delete_object,
    s3_list_object_versions,
    s3_put_bucket_versioning,
)
from ocs_ci.ocs.resources.mcg_lifecycle_policies import (
    LifecyclePolicy,
    ExpirationRule,
)
from ocs_ci.ocs.resources.bucket_policy import gen_bucket_policy
from ocs_ci.ocs.resources.objectbucket import OBC
from ocs_ci.ocs.resources.pod import restart_pods_having_label
from ocs_ci.ocs import constants
from ocs_ci.framework import config
from ocs_ci.framework.testlib import MCGTest

logger = logging.getLogger(__name__)

ACCESS_DENIED_CODES = ("AccessDenied", "Forbidden")
CONCURRENCY = 5
# Allowed drift when comparing RetainUntilDate values, in seconds
RETENTION_DATE_TOLERANCE = 2
SHORT_RETENTION_SECONDS = 5
POLICY_PROP_SLEEP = 120
USERS = ("admin", "user_a", "user_b")
# Retention must outlast the upgrade, which can take hours
UPGRADE_DEFAULT_RETENTION_DAYS = 7
# Explicit retention is longer than the bucket default, because a retention
# date shorter than the default is denied
UPGRADE_RETENTION_DAYS = UPGRADE_DEFAULT_RETENTION_DAYS + 7
UPGRADE_LIFECYCLE_DAYS = 365
# Expiration rule applied to the Object Lock buckets
LIFECYCLE_EXPIRATION_DAYS = 1
# The pytest cache survives between the pre and post upgrade runs
CACHE_KEY_DATA_SURVIVES = "object_lock_upgrade/data_survives"
CACHE_KEY_DAY2 = "object_lock_upgrade/day2"


def get_retain_until(days=0, seconds=0):
    """
    Get a timezone aware retention date relative to now

    Args:
        days (int): Number of days from now
        seconds (int): Number of seconds from now

    Returns:
        datetime: The retention date, in UTC

    """
    return datetime.now(timezone.utc) + timedelta(days=days, seconds=seconds)


def put_object_with_retention(s3_obj, bucket_name, key, data, mode, retain_until):
    """
    Upload an object and set retention on the exact version that was created.
    The version ID is taken from the upload response, so another principal
    writing the same key in the meantime does not affect it

    Args:
        s3_obj (obj): MCG or OBC object
        bucket_name (str): Name of the bucket
        key (str): Object key
        data (str): Content of the object
        mode (str): 'GOVERNANCE' or 'COMPLIANCE'
        retain_until (datetime): Retention expiration date

    Returns:
        str: The ID of the version that was created

    """
    version_id = s3_put_object(s3_obj, bucket_name, key, data)["VersionId"]
    s3_put_object_retention(
        s3_obj, bucket_name, key, mode, retain_until, version_id=version_id
    )
    return version_id


def get_error_code(error):
    """
    Get the S3 error code of a ClientError, or the exception class name for
    any other exception

    Args:
        error (Exception): The exception to describe

    Returns:
        str: The S3 error code or the exception class name

    """
    if isinstance(error, botocore.exceptions.ClientError):
        return error.response["Error"]["Code"]
    return type(error).__name__


def assert_no_errors(outcomes, description):
    """
    Assert that none of the operations run by run_s3_ops_in_parallel failed

    Args:
        outcomes (list): (result, exception) tuples
        description (str): What the operations did, used in the messages

    """
    errors = [error for _, error in outcomes if error]
    logger.assertion(f"Failed {description}: {errors}")
    assert not errors, f"Concurrent {description} failed: {errors}"


def assert_s3_error(exc_info, expected_codes, description):
    """
    Assert that a request failed with one of the expected S3 error codes

    Args:
        exc_info (ExceptionInfo): The pytest.raises(ClientError) context
        expected_codes (tuple): The acceptable S3 error codes
        description (str): What was blocked, used in the messages

    """
    code = get_error_code(exc_info.value)
    logger.assertion(f"{description}: expected one of {expected_codes}, actual={code}")
    assert code in expected_codes, f"{description}: unexpected error {code}"


def assert_version_deleted(s3_obj, bucket_name, object_key, version_id):
    """
    Assert that a version of an object is not listed anymore

    Args:
        s3_obj (obj): MCG or OBC object
        bucket_name (str): Name of the bucket
        object_key (str): Object key
        version_id (str): The version that is expected to be gone

    """
    remaining = s3_get_object_version_ids(s3_obj, bucket_name, object_key)
    logger.assertion(f"Versions of {object_key}: {remaining}, deleted={version_id}")
    assert version_id not in remaining, f"Version {version_id} was not deleted"


def put_object_and_verify_default_retention(s3_obj, bucket_name, key, mode, days):
    """
    Upload an object and verify it got the default retention of the bucket

    Args:
        s3_obj (obj): MCG or OBC object
        bucket_name (str): Name of the bucket
        key (str): Object key
        mode (str): Expected retention mode, 'GOVERNANCE' or 'COMPLIANCE'
        days (int): Number of days of the default retention of the bucket

    Returns:
        str: The ID of the version that was created

    """
    before_upload = get_retain_until(days=days)
    version_id = s3_put_object(s3_obj, bucket_name, key, "data")["VersionId"]
    after_upload = get_retain_until(days=days)
    retention = s3_get_object_retention(
        s3_obj, bucket_name, key, version_id=version_id
    )["Retention"]
    tolerance = timedelta(seconds=RETENTION_DATE_TOLERANCE)
    logger.assertion(
        f"Default retention of {key}: {retention}, expected {mode} "
        f"between {before_upload} and {after_upload}"
    )
    assert retention["Mode"] == mode
    assert (
        before_upload - tolerance
        <= retention["RetainUntilDate"]
        <= after_upload + tolerance
    )
    return version_id


def object_entry(
    bucket, key, version_id, mode=None, retain_until=None, legal_hold=False
):
    """
    Build the JSON serializable record of a locked object version, which is
    saved in the pytest cache for the post upgrade test

    Args:
        bucket (str): Name of the bucket
        key (str): Object key
        version_id (str): The locked version
        mode (str): Retention mode, None if the version has no retention
        retain_until (datetime): Retention expiration date
        legal_hold (bool): Whether a legal hold is applied

    Returns:
        dict: The record of the object version

    """
    return {
        "bucket": bucket,
        "key": key,
        "version_id": version_id,
        "mode": mode,
        "retain_until": retain_until.isoformat() if retain_until else None,
        "legal_hold": legal_hold,
    }


@mcg
@red_squad
@runs_on_provider
class TestObjectLockGovernance(MCGTest):
    """
    End-to-end comprehensive Object Lock testing with GOVERNANCE mode.
    Single test method covering all scenarios: setup, uploads, bypass permissions,
    retention modification, delete protection, legal hold, lifecycle, and cleanup.
    """

    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    @polarion_id("OCS-8473")
    def test_object_lock_governance_mode(
        self, bucket_factory, mcg_obj_session, awscli_pod
    ):
        """
        Comprehensive Object Lock Governance Test

        Steps:
        1. Setup: Create bucket with Object Lock, verify versioning, set GOVERNANCE 30d
        2. Upload Testing: Regular objects + multipart with varying retention
        3. Bypass Testing: Multi-user permissions (regular vs admin)
        4. Retention Modification: Extend/shorten retention tests
        5. Delete Protection: Multipart objects GOVERNANCE vs COMPLIANCE
        6. Legal Hold Integration: Apply legal hold, remove retention, verify independence
        7. Lifecycle Integration: Verify Object Lock overrides lifecycle
        8. Bucket Deletion: Verify blocked by locked objects, cleanup with bypass
        """
        logger.test_step("Creating bucket with Object Lock")
        bucket = bucket_factory(amount=1, interface="S3", object_lock=True)[0]
        bucket_name = bucket.name

        logger.info("Enabling versioning explicitly (required for Object Lock)")
        s3_put_bucket_versioning(mcg_obj_session, bucket_name, status="Enabled")

        logger.info(
            f"Setting default retention GOVERNANCE 30 days on bucket {bucket_name}"
        )
        s3_put_object_lock_configuration(
            mcg_obj_session, bucket_name, mode="GOVERNANCE", days=30
        )

        logger.info("Verifying Object Lock configuration")
        lock_config = s3_get_object_lock_configuration(mcg_obj_session, bucket_name)
        logger.assertion(
            f"Object Lock enabled status: {lock_config['ObjectLockConfiguration']['ObjectLockEnabled']}"
        )
        assert lock_config["ObjectLockConfiguration"]["ObjectLockEnabled"] == "Enabled"
        logger.assertion(
            f"Default retention mode: {lock_config['ObjectLockConfiguration']['Rule']['DefaultRetention']['Mode']}"
        )
        assert (
            lock_config["ObjectLockConfiguration"]["Rule"]["DefaultRetention"]["Mode"]
            == "GOVERNANCE"
        )
        logger.assertion(
            f"Default retention days: {lock_config['ObjectLockConfiguration']['Rule']['DefaultRetention']['Days']}"
        )
        assert (
            lock_config["ObjectLockConfiguration"]["Rule"]["DefaultRetention"]["Days"]
            == 30
        )

        logger.info("Verifying versioning enabled")
        versioning = mcg_obj_session.s3_client.get_bucket_versioning(Bucket=bucket_name)
        logger.assertion(f"Versioning status: {versioning.get('Status')}")
        assert versioning["Status"] == "Enabled"

        logger.test_step("Upload testing - Regular and multipart objects")

        logger.info("Uploading object A (inherits 30d GOVERNANCE)")
        s3_put_object(mcg_obj_session, bucket_name, "object-a", "data-a")
        retention_a = s3_get_object_retention(mcg_obj_session, bucket_name, "object-a")
        logger.assertion(f"Object A retention mode: {retention_a['Retention']['Mode']}")
        assert retention_a["Retention"]["Mode"] == "GOVERNANCE"

        logger.info("Uploading object B (explicit 7d GOVERNANCE with bypass)")
        s3_put_object(mcg_obj_session, bucket_name, "object-b", "data-b")
        retain_7d = datetime.utcnow() + timedelta(days=7)
        versions_b = s3_list_object_versions(mcg_obj_session, bucket_name, "object-b")
        version_b_id = versions_b["Versions"][0]["VersionId"]
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "object-b",
            "GOVERNANCE",
            retain_7d,
            version_id=version_b_id,
            bypass_governance_retention=True,
        )

        logger.info("Uploading multipart object C (inherits 30d GOVERNANCE)")
        retain_30d = datetime.utcnow() + timedelta(days=30)
        response_c, version_c, _ = upload_object_via_multipart(
            mcg_obj_session,
            awscli_pod,
            bucket_name,
            "multipart-c",
            size_mb=10,
            retention_mode="GOVERNANCE",
            retain_until_date=retain_30d,
        )

        logger.info("Uploading multipart object D (explicit 1d COMPLIANCE)")
        retain_1d = datetime.utcnow() + timedelta(days=1)
        response_d, version_d, _ = upload_object_via_multipart(
            mcg_obj_session,
            awscli_pod,
            bucket_name,
            "multipart-d",
            size_mb=10,
            retention_mode="COMPLIANCE",
            retain_until_date=retain_1d,
        )

        logger.test_step("Bypass testing - Verifying bypass with admin credentials")

        logger.info("Uploading test object for bypass testing")
        s3_put_object(mcg_obj_session, bucket_name, "bypass-test", "data")
        versions = s3_list_object_versions(mcg_obj_session, bucket_name, "bypass-test")
        bypass_version_id = versions["Versions"][0]["VersionId"]

        logger.info("Verifying object is protected without bypass flag")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "bypass-test",
            version_id=bypass_version_id,
            expect_protected=True,
        )

        logger.info("Verifying admin can delete with bypass flag")
        mcg_obj_session.s3_client.delete_object(
            Bucket=bucket_name,
            Key="bypass-test",
            VersionId=bypass_version_id,
            BypassGovernanceRetention=True,
        )

        logger.test_step("Retention modification - Extend/shorten tests")

        logger.info("Extending object B retention from 7d to 30d")
        retain_30d_new = datetime.utcnow() + timedelta(days=30)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "object-b",
            "GOVERNANCE",
            retain_30d_new,
            version_id=version_b_id,
        )

        logger.info("Attempting to shorten retention (should fail without bypass)")
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            retain_7d_new = datetime.utcnow() + timedelta(days=7)
            s3_put_object_retention(
                mcg_obj_session,
                bucket_name,
                "object-b",
                "GOVERNANCE",
                retain_7d_new,
                version_id=version_b_id,
            )
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"Shorten without bypass blocked: {error_code}")
        assert error_code == "AccessDenied", f"Expected AccessDenied, got {error_code}"

        logger.test_step("Delete protection - Multipart GOVERNANCE vs COMPLIANCE")

        logger.info("Verifying multipart C (GOVERNANCE) delete blocked without bypass")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "multipart-c",
            version_id=version_c,
            expect_protected=True,
        )

        logger.info("Deleting multipart C with bypass (should succeed)")
        mcg_obj_session.s3_client.delete_object(
            Bucket=bucket_name,
            Key="multipart-c",
            VersionId=version_c,
            BypassGovernanceRetention=True,
        )

        logger.info(
            "Verifying multipart D (COMPLIANCE 1d) cannot be deleted even with bypass"
        )
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            mcg_obj_session.s3_client.delete_object(
                Bucket=bucket_name,
                Key="multipart-d",
                VersionId=version_d,
                BypassGovernanceRetention=True,
            )
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"COMPLIANCE bypass attempt blocked: {error_code}")
        assert error_code == "AccessDenied", f"Expected AccessDenied, got {error_code}"

        logger.test_step("Legal Hold integration")

        logger.info("Applying legal hold to object A")
        s3_put_object_legal_hold(mcg_obj_session, bucket_name, "object-a", "ON")

        logger.info("Shortening GOVERNANCE retention to 5 seconds with bypass")
        versions_a = s3_list_object_versions(mcg_obj_session, bucket_name, "object-a")
        version_a_id = versions_a["Versions"][0]["VersionId"]

        # Calculate retention date immediately before API call to avoid race condition
        short_retention = datetime.utcnow() + timedelta(seconds=5)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "object-a",
            "GOVERNANCE",
            short_retention,
            version_id=version_a_id,
            bypass_governance_retention=True,
        )

        logger.info("Waiting 6 seconds for retention to expire")
        time.sleep(6)

        logger.info(
            "Verifying legal hold still protects object after retention expired"
        )
        legal_hold = s3_get_object_legal_hold(mcg_obj_session, bucket_name, "object-a")
        logger.assertion(f"Legal hold status: {legal_hold['LegalHold']['Status']}")
        assert legal_hold["LegalHold"]["Status"] == "ON"

        logger.info("Verifying object is still protected by legal hold alone")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "object-a",
            version_id=version_a_id,
            expect_protected=True,
        )

        logger.info("Removing legal hold")
        s3_put_object_legal_hold(mcg_obj_session, bucket_name, "object-a", "OFF")

        logger.info("Deleting object (should succeed after legal hold removal)")
        s3_delete_object(
            mcg_obj_session, bucket_name, "object-a", versionid=version_a_id
        )

        logger.test_step("Lifecycle configuration compatibility")

        logger.info("Setting lifecycle configuration on Object Lock bucket")
        lifecycle_policy = LifecyclePolicy(ExpirationRule(days=1))
        mcg_obj_session.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket_name, LifecycleConfiguration=lifecycle_policy.as_dict()
        )

        logger.info("Verifying lifecycle configuration was set successfully")
        lifecycle_config = mcg_obj_session.s3_client.get_bucket_lifecycle_configuration(
            Bucket=bucket_name
        )
        logger.assertion(f"Lifecycle rules count: {len(lifecycle_config['Rules'])}")
        assert len(lifecycle_config["Rules"]) == 1, "Expected 1 lifecycle rule"

        rule = lifecycle_config["Rules"][0]
        logger.assertion(f"Lifecycle rule status: {rule['Status']}")
        assert rule["Status"] == "Enabled", "Lifecycle rule should be enabled"

        logger.assertion(f"Lifecycle expiration days: {rule['Expiration']['Days']}")
        assert rule["Expiration"]["Days"] == 1, "Lifecycle expiration should be 1 day"

        logger.info(
            "Lifecycle and Object Lock coexist: configuration successfully applied to bucket"
        )

        logger.test_step("Bucket deletion protection and cleanup")

        logger.info("Attempting to delete bucket (should be blocked by locked objects)")
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            mcg_obj_session.s3_client.delete_bucket(Bucket=bucket_name)
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"Bucket deletion blocked: {error_code}")

        logger.info(
            "COMPLIANCE objects (multipart-d) will remain protected - "
            "bucket teardown will handle via delete-by-key strategy"
        )

        logger.info("Cleaning up all objects with bypass")
        all_versions = s3_list_object_versions(mcg_obj_session, bucket_name)

        logger.info("Deleting object versions")
        for version in all_versions.get("Versions", []):
            try:
                mcg_obj_session.s3_client.delete_object(
                    Bucket=bucket_name,
                    Key=version["Key"],
                    VersionId=version["VersionId"],
                    BypassGovernanceRetention=True,
                )
            except Exception as e:
                logger.warning(
                    f"Cannot delete {version['Key']}: {e} (may be COMPLIANCE object)"
                )

        logger.info("Deleting delete markers")
        for marker in all_versions.get("DeleteMarkers", []):
            try:
                mcg_obj_session.s3_client.delete_object(
                    Bucket=bucket_name,
                    Key=marker["Key"],
                    VersionId=marker["VersionId"],
                )
            except Exception as e:
                logger.warning(f"Cannot delete marker for {marker['Key']}: {e}")


@mcg
@red_squad
@runs_on_provider
class TestObjectLockCompliance(MCGTest):
    """
    End-to-end COMPLIANCE mode Object Lock testing.
    Single test method covering all scenarios: multi-day retention, versioning,
    immutability, pod resilience, and dual protections.

    Note: This test creates objects with COMPLIANCE retention (1-7 days).
    COMPLIANCE objects cannot be deleted until retention expires.
    Test deletes by key (creates delete markers) for cleanup.
    Object versions remain locked until retention expires (auto-cleanup after 1-7 days).
    """

    @pytest.fixture(scope="function")
    def legal_hold_cleanup(self, request, mcg_obj_session):
        """
        Ensure legal holds are removed even if test fails.

        Returns:
            function: Call with (bucket_name, object_key) to register for cleanup
        """
        holds_to_cleanup = []

        def add_hold(bucket_name, object_key):
            """Register an object for legal hold cleanup"""
            holds_to_cleanup.append((bucket_name, object_key))

        def cleanup():
            """Remove all legal holds"""
            for bucket_name, object_key in holds_to_cleanup:
                try:
                    s3_put_object_legal_hold(
                        mcg_obj_session, bucket_name, object_key, "OFF"
                    )
                    logger.info(f"Cleaned up legal hold on {bucket_name}/{object_key}")
                except botocore.exceptions.ClientError as e:
                    if e.response["Error"]["Code"] == "NoSuchKey":
                        # Object was already removed or delete-marked by the
                        # test, so there is no active legal hold to clear
                        logger.info(
                            f"No legal hold to clean up on "
                            f"{bucket_name}/{object_key} (key no longer current)"
                        )
                    else:
                        logger.warning(
                            f"Failed to remove legal hold from "
                            f"{bucket_name}/{object_key}: {e}"
                        )

        request.addfinalizer(cleanup)
        return add_hold

    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    @polarion_id("OCS-8474")
    def test_object_lock_compliance_mode(
        self, bucket_factory, mcg_obj_session, legal_hold_cleanup
    ):
        """
        Compliance Mode Deep Testing End-to-End

        Steps:
        1. Setup: Create bucket with COMPLIANCE 1d default
        2. Document Upload: Multiple retention periods (7d, 3d, inherit)
        3. Versioning Test: Multiple versions with independent retention
        4. Version Deletion: Delete markers, verify version protection
        5. Immutability Testing: Cannot delete/shorten/downgrade COMPLIANCE
        6. NooBaa-Core Restart Resilience: Retention survives pod restart
        7. Legal Hold: Both COMPLIANCE + Legal Hold active
        8. Bucket Operations: Deletion/reclaim blocked
        """
        logger.test_step("Creating COMPLIANCE bucket")
        bucket = bucket_factory(amount=1, interface="S3", object_lock=True)[0]
        bucket_name = bucket.name

        logger.info("Enabling versioning explicitly (required for Object Lock)")
        s3_put_bucket_versioning(mcg_obj_session, bucket_name, status="Enabled")

        # Set default retention using PutObjectLockConfiguration API
        s3_put_object_lock_configuration(
            mcg_obj_session, bucket_name, mode="COMPLIANCE", days=1
        )

        logger.info("Verifying Object Lock configuration")
        lock_config = s3_get_object_lock_configuration(mcg_obj_session, bucket_name)
        logger.assertion(
            f"Object Lock enabled: {lock_config['ObjectLockConfiguration']['ObjectLockEnabled']}"
        )
        assert lock_config["ObjectLockConfiguration"]["ObjectLockEnabled"] == "Enabled"
        logger.assertion(
            f"Default retention mode: {lock_config['ObjectLockConfiguration']['Rule']['DefaultRetention']['Mode']}"
        )
        assert (
            lock_config["ObjectLockConfiguration"]["Rule"]["DefaultRetention"]["Mode"]
            == "COMPLIANCE"
        )

        logger.test_step("Document upload - Multiple retention periods")

        logger.info("Uploading invoice with COMPLIANCE 7 days retention")
        s3_put_object(mcg_obj_session, bucket_name, "invoice", "invoice-data")
        retain_7d = datetime.utcnow() + timedelta(days=7)
        versions_invoice = s3_list_object_versions(
            mcg_obj_session, bucket_name, "invoice"
        )
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "invoice",
            "COMPLIANCE",
            retain_7d,
            version_id=versions_invoice["Versions"][0]["VersionId"],
        )

        logger.info("Uploading tax return with COMPLIANCE 3 days retention")
        s3_put_object(mcg_obj_session, bucket_name, "tax-return", "tax-data")
        retain_3d = datetime.utcnow() + timedelta(days=3)
        versions_tax = s3_list_object_versions(
            mcg_obj_session, bucket_name, "tax-return"
        )
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "tax-return",
            "COMPLIANCE",
            retain_3d,
            version_id=versions_tax["Versions"][0]["VersionId"],
        )

        logger.info("Uploading receipt (inherits default 1 day retention)")
        s3_put_object(mcg_obj_session, bucket_name, "receipt", "receipt-data")

        logger.info("Verifying all documents are protected")
        for key in ["invoice", "tax-return", "receipt"]:
            verify_object_lock_protection(
                mcg_obj_session, bucket_name, key, expect_protected=True
            )

        logger.test_step(
            "Versioning test - Multiple versions with independent retention"
        )

        logger.info("Uploading version 1 with COMPLIANCE 7 days")
        s3_put_object(mcg_obj_session, bucket_name, "versioned-doc", "version-1")
        versions = s3_list_object_versions(
            mcg_obj_session, bucket_name, "versioned-doc"
        )
        v1_id = versions["Versions"][0]["VersionId"]
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "versioned-doc",
            "COMPLIANCE",
            retain_7d,
            version_id=v1_id,
        )

        logger.info("Uploading version 2 with COMPLIANCE 3 days")
        s3_put_object(mcg_obj_session, bucket_name, "versioned-doc", "version-2")
        versions = s3_list_object_versions(
            mcg_obj_session, bucket_name, "versioned-doc"
        )
        v2_id = [v["VersionId"] for v in versions["Versions"] if v["IsLatest"]][0]
        retain_3d = datetime.utcnow() + timedelta(days=3)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "versioned-doc",
            "COMPLIANCE",
            retain_3d,
            version_id=v2_id,
        )

        logger.info("Uploading version 3 (inherits default 1 day)")
        s3_put_object(mcg_obj_session, bucket_name, "versioned-doc", "version-3")

        logger.info("Verifying all 3 versions exist")
        all_versions = s3_list_object_versions(
            mcg_obj_session, bucket_name, "versioned-doc"
        )
        logger.assertion(f"Version count: {len(all_versions['Versions'])}")
        assert len(all_versions["Versions"]) == 3

        logger.test_step("Version deletion - Delete markers and version protection")

        logger.info("Getting version 3 ID (latest)")
        v3_id = [v["VersionId"] for v in all_versions["Versions"] if v["IsLatest"]][0]

        logger.info("Attempting to delete version 3 (should be blocked)")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "versioned-doc",
            version_id=v3_id,
            expect_protected=True,
        )

        logger.info("Deleting by key (creates delete marker)")
        s3_delete_object(mcg_obj_session, bucket_name, "versioned-doc")

        logger.info("Verifying delete marker created")
        versions_after = s3_list_object_versions(
            mcg_obj_session, bucket_name, "versioned-doc"
        )
        logger.assertion(f"DeleteMarkers present: {'DeleteMarkers' in versions_after}")
        assert "DeleteMarkers" in versions_after
        logger.assertion(f"Delete marker count: {len(versions_after['DeleteMarkers'])}")
        assert len(versions_after["DeleteMarkers"]) == 1

        logger.info("Verifying all versions still intact")
        logger.assertion(f"Version count: {len(versions_after['Versions'])}")
        assert len(versions_after["Versions"]) == 3

        logger.info("Attempting to delete version 1 (should be blocked)")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "versioned-doc",
            version_id=v1_id,
            expect_protected=True,
        )

        logger.test_step(
            "Immutability testing - Cannot delete/shorten/downgrade COMPLIANCE"
        )

        logger.info("Uploading test object for immutability testing")
        s3_put_object(mcg_obj_session, bucket_name, "immutable", "data")
        versions_imm = s3_list_object_versions(
            mcg_obj_session, bucket_name, "immutable"
        )
        imm_version_id = versions_imm["Versions"][0]["VersionId"]

        logger.info("Setting COMPLIANCE retention (3 days)")
        retain_3d_imm = datetime.utcnow() + timedelta(days=3)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "immutable",
            "COMPLIANCE",
            retain_3d_imm,
            version_id=imm_version_id,
        )

        logger.info("Attempting delete (should fail)")
        verify_object_lock_protection(
            mcg_obj_session,
            bucket_name,
            "immutable",
            version_id=imm_version_id,
            expect_protected=True,
        )

        logger.info("Attempting to shorten retention from 3d to 1d (should fail)")
        retain_1d = datetime.utcnow() + timedelta(days=1)
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            s3_put_object_retention(
                mcg_obj_session,
                bucket_name,
                "immutable",
                "COMPLIANCE",
                retain_1d,
                version_id=imm_version_id,
            )
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"COMPLIANCE shorten blocked: {error_code}")

        logger.info("Extending retention to 6 days (should succeed)")
        retain_6d = datetime.utcnow() + timedelta(days=6)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "immutable",
            "COMPLIANCE",
            retain_6d,
            version_id=imm_version_id,
        )

        retention_extended = s3_get_object_retention(
            mcg_obj_session, bucket_name, "immutable", version_id=imm_version_id
        )
        logger.assertion(
            f"Retention mode after extension: {retention_extended['Retention']['Mode']}"
        )
        assert retention_extended["Retention"]["Mode"] == "COMPLIANCE"

        logger.test_step("NooBaa-Core restart resilience - Retention persistence")

        logger.info("Recording retention configuration before pod restart")
        retention_before = s3_get_object_retention(
            mcg_obj_session, bucket_name, "invoice"
        )
        date_before = retention_before["Retention"]["RetainUntilDate"]
        mode_before = retention_before["Retention"]["Mode"]

        from ocs_ci.ocs.resources.pod import wait_for_pods_by_label_count

        logger.info("Restarting noobaa-core pod")
        restart_pods_having_label(
            label=constants.NOOBAA_CORE_POD_LABEL,
            namespace=config.ENV_DATA["cluster_namespace"],
        )

        logger.info("Waiting for noobaa-core pod to be ready")
        wait_for_pods_by_label_count(
            label=constants.NOOBAA_CORE_POD_LABEL,
            expected_count=1,
            namespace=config.ENV_DATA["cluster_namespace"],
            timeout=120,
        )
        logger.info("NooBaa core pod is ready")

        logger.info("Waiting for NooBaa service to stabilize")
        time.sleep(10)

        logger.info("Verifying retention unchanged after restart")
        retention_after = s3_get_object_retention(
            mcg_obj_session, bucket_name, "invoice"
        )
        date_after = retention_after["Retention"]["RetainUntilDate"]
        mode_after = retention_after["Retention"]["Mode"]

        logger.assertion(f"Retention date unchanged: {date_before == date_after}")
        assert date_before == date_after
        logger.assertion(f"Retention mode: before={mode_before}, after={mode_after}")
        assert mode_before == mode_after == "COMPLIANCE"

        logger.info("Verifying object still protected after restart")
        verify_object_lock_protection(
            mcg_obj_session, bucket_name, "invoice", expect_protected=True
        )

        logger.test_step("Legal Hold - Both COMPLIANCE + Legal Hold active")

        logger.info("Applying legal hold to invoice")
        s3_put_object_legal_hold(mcg_obj_session, bucket_name, "invoice", "ON")
        legal_hold_cleanup(bucket_name, "invoice")

        logger.info("Verifying both protections are active")
        legal_hold = s3_get_object_legal_hold(mcg_obj_session, bucket_name, "invoice")
        logger.assertion(f"Legal hold status: {legal_hold['LegalHold']['Status']}")
        assert legal_hold["LegalHold"]["Status"] == "ON"

        retention = s3_get_object_retention(mcg_obj_session, bucket_name, "invoice")
        logger.assertion(f"Retention mode: {retention['Retention']['Mode']}")
        assert retention["Retention"]["Mode"] == "COMPLIANCE"

        logger.info("Verifying object protected by both COMPLIANCE and legal hold")
        verify_object_lock_protection(
            mcg_obj_session, bucket_name, "invoice", expect_protected=True
        )

        logger.test_step("Bucket operations - Deletion/reclaim blocked")

        logger.info("Attempting to delete bucket (should be blocked)")
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            mcg_obj_session.s3_client.delete_bucket(Bucket=bucket_name)
        error_code = exc_info.value.response["Error"]["Code"]
        logger.assertion(f"COMPLIANCE bucket deletion blocked: {error_code}")

        logger.test_step("Cleanup - Delete by key (creates delete markers)")

        logger.info("Removing legal hold from invoice BEFORE deleting by key")
        try:
            s3_put_object_legal_hold(mcg_obj_session, bucket_name, "invoice", "OFF")
            logger.info("Legal hold removed from invoice")
        except Exception as e:
            logger.warning(f"Failed to remove legal hold from invoice: {e}")

        logger.info(
            "Deleting objects by key (creates delete markers, versions remain locked)"
        )
        for key in ["invoice", "tax-return", "receipt", "versioned-doc", "immutable"]:
            try:
                s3_delete_object(mcg_obj_session, bucket_name, key)
                logger.info(f"Created delete marker for {key}")
            except Exception as e:
                logger.warning(f"Cannot delete {key}: {e}")

        logger.info(
            "COMPLIANCE bucket cleanup complete - delete markers created, "
            "versions remain until retention expires (1-7 days)"
        )


@mcg
@red_squad
@runs_on_provider
class TestObjectLockMultiUserConcurrency(MCGTest):
    """
    Object Lock testing with several principals (admin-user,
    user-a and user-b) working on the same bucket, followed by concurrency
    (race condition) scenarios.
    """

    @pytest.fixture()
    def principals(self, mcg_obj_session, bucket_factory):
        """
        Get the NooBaa admin account together with two regular accounts.

        The regular accounts are the accounts of two OBCs, as these are the
        accounts whose bucket policy principal (an ARN on ODF 4.21 and above)
        is exposed by the OBC class.

        Returns:
            dict: S3 objects of the principals, with the keys admin, user_a
                and user_b. Each of them can be passed to the s3_* helpers
                of bucket_utils. user_a and user_b are OBC objects, so their
                bucket policy principal is id_for_policy_principal

        """
        principals = {"admin": mcg_obj_session}
        for key in ("user_a", "user_b"):
            obc_name = bucket_factory(amount=1, interface="OC")[0].name
            principals[key] = OBC(obc_name)
        return principals

    @pytest.fixture()
    def object_lock_bucket(self, bucket_factory, principals):
        """
        Create a versioned Object Lock bucket owned by the admin account,
        that user-a has full access to and user-b has no access to. The
        bucket has no default retention. The bucket_factory teardown takes
        care of removing the locks and deleting the bucket.

        Returns:
            str: The name of the bucket

        """
        admin, user_a = principals["admin"], principals["user_a"]
        bucket_name = bucket_factory(amount=1, interface="S3", object_lock=True)[0].name
        s3_put_bucket_versioning(admin, bucket_name, status="Enabled")
        policy = gen_bucket_policy(
            user_list=[user_a.id_for_policy_principal],
            actions_list=["*"],
            resources_list=[bucket_name, f"{bucket_name}/*"],
            sid="UserAFullAccess",
        )
        put_bucket_policy(admin, bucket_name, json.dumps(policy))

        logger.info(f"Waiting {POLICY_PROP_SLEEP}s for the policy to take effect")
        time.sleep(POLICY_PROP_SLEEP)
        return bucket_name

    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    @jira("DFBUGS-13728")
    @polarion_id("OCS-8511")
    def test_object_lock_multiuser_concurrency(self, principals, object_lock_bucket):
        """
        Object Lock with multiple users, and under concurrent requests

        Steps:
        1. Setup: Object Lock bucket owned by admin-user with versioning
           enabled, shared with user-a only. user-a and user-b are the
           accounts of two OBCs
        2. User isolation and bypass: user-a uploads report.pdf (GOVERNANCE
           30d). user-a delete is blocked, user-b delete is denied, and
           admin-user deletes it with the bypass header
        3. Legal hold across users: user-a uploads invoice.pdf (GOVERNANCE
           15d). admin-user applies a legal hold and shortens the GOVERNANCE
           retention to a few seconds with bypass. Once it expired, user-a
           delete is blocked by the legal hold alone. admin-user removes the
           legal hold and user-a deletes the object
        4. Concurrent writes to the same object (versioning race)
        5. Concurrent deletes of the same version: without the bypass header
           they are all denied, then with and without it racing
        6. Concurrent retention extensions
        7. Concurrent legal hold apply/remove
        8. Concurrent upload and retention modification
        """
        bucket = object_lock_bucket
        admin, user_a, user_b = (principals[k] for k in USERS)

        logger.test_step("Verifying the Object Lock bucket setup")
        lock_config = s3_get_object_lock_configuration(admin, bucket)
        logger.assertion(f"Object Lock configuration: {lock_config}")
        assert lock_config["ObjectLockConfiguration"]["ObjectLockEnabled"] == "Enabled"
        versioning = s3_get_bucket_versioning(admin, bucket)
        logger.assertion(f"Versioning status: {versioning.get('Status')}")
        assert versioning["Status"] == "Enabled"

        key = "report.pdf"

        logger.test_step("User isolation - user-a uploads a GOVERNANCE 30d object")
        version_id = put_object_with_retention(
            user_a, bucket, key, "report", "GOVERNANCE", get_retain_until(days=30)
        )
        logger.info("Verifying user-a cannot delete its protected object")
        verify_object_lock_protection(
            user_a, bucket, key, version_id=version_id, expect_protected=True
        )
        logger.info("Verifying user-b is isolated from the object")
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            s3_delete_object(user_b, bucket, key, versionid=version_id)
        assert_s3_error(exc_info, ACCESS_DENIED_CODES, "user-b delete")
        logger.info("Verifying admin-user deletes the object with bypass")
        s3_delete_object(
            admin, bucket, key, versionid=version_id, BypassGovernanceRetention=True
        )
        assert_version_deleted(user_a, bucket, key, version_id)

        key = "invoice.pdf"

        logger.test_step("Legal hold - user-a uploads a GOVERNANCE 15d object")
        version_id = put_object_with_retention(
            user_a, bucket, key, "invoice", "GOVERNANCE", get_retain_until(days=15)
        )
        logger.info("admin-user applies a legal hold")
        s3_put_object_legal_hold(admin, bucket, key, "ON", version_id=version_id)
        logger.info(
            f"admin-user shortens the retention to {SHORT_RETENTION_SECONDS}s "
            "with bypass (NooBaa rejects a retention date in the past)"
        )
        s3_put_object_retention(
            admin,
            bucket,
            key,
            "GOVERNANCE",
            get_retain_until(seconds=SHORT_RETENTION_SECONDS),
            version_id=version_id,
            bypass_governance_retention=True,
        )
        logger.info("Waiting for the retention to expire")
        time.sleep(SHORT_RETENTION_SECONDS + 1)
        logger.info("Verifying user-a delete is blocked by the legal hold alone")
        verify_object_lock_protection(
            user_a, bucket, key, version_id=version_id, expect_protected=True
        )
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            s3_delete_object(
                admin,
                bucket,
                key,
                versionid=version_id,
                BypassGovernanceRetention=True,
            )
        assert_s3_error(exc_info, ("AccessDenied",), "bypass delete of a held object")
        logger.info("admin-user removes the legal hold, user-a deletes the object")
        s3_put_object_legal_hold(admin, bucket, key, "OFF", version_id=version_id)
        s3_delete_object(user_a, bucket, key, versionid=version_id)
        assert_version_deleted(user_a, bucket, key, version_id)

        key = "race-writes"

        logger.test_step(f"Concurrent writes - {CONCURRENCY} threads, same key")
        outcomes = run_s3_ops_in_parallel(
            [
                partial(s3_put_object, (admin, user_a)[i % 2], bucket, key, f"data-{i}")
                for i in range(CONCURRENCY)
            ]
        )
        assert_no_errors(outcomes, "writes")
        returned_ids = {result["VersionId"] for result, _ in outcomes}
        listed_ids = s3_get_object_version_ids(admin, bucket, key)
        logger.assertion(
            f"Distinct versions: returned={len(returned_ids)}, "
            f"listed={len(listed_ids)}, expected={CONCURRENCY}"
        )
        assert len(returned_ids) == CONCURRENCY
        assert set(listed_ids) == returned_ids

        key = "race-deletes"

        logger.test_step(f"Concurrent deletes - {CONCURRENCY} threads, same version")
        version_id = put_object_with_retention(
            user_a, bucket, key, "data", "GOVERNANCE", get_retain_until(days=1)
        )
        logger.info("Deletes without the bypass header are all denied")
        outcomes = run_s3_ops_in_parallel(
            [
                partial(
                    s3_delete_object,
                    (admin, user_a)[i % 2],
                    bucket,
                    key,
                    versionid=version_id,
                )
                for i in range(CONCURRENCY)
            ]
        )
        error_codes = [get_error_code(error) for _, error in outcomes if error]
        logger.assertion(f"Error codes of the deletes without bypass: {error_codes}")
        assert error_codes == ["AccessDenied"] * CONCURRENCY, error_codes
        remaining = s3_get_object_version_ids(admin, bucket, key)
        logger.assertion(f"Versions of {key}: {remaining}, protected={version_id}")
        assert version_id in remaining, "Protected version was deleted"

        logger.info("Deletes with and without the bypass header, racing")
        with_bypass = [i % 2 == 0 for i in range(CONCURRENCY)]
        outcomes = run_s3_ops_in_parallel(
            [
                (
                    partial(
                        s3_delete_object,
                        admin,
                        bucket,
                        key,
                        versionid=version_id,
                        BypassGovernanceRetention=True,
                    )
                    if bypass
                    else partial(
                        s3_delete_object,
                        admin,
                        bucket,
                        key,
                        versionid=version_id,
                    )
                )
                for bypass in with_bypass
            ]
        )
        bypass_outcomes = [o for o, bypass in zip(outcomes, with_bypass) if bypass]
        plain_outcomes = [o for o, bypass in zip(outcomes, with_bypass) if not bypass]
        bypass_codes = [get_error_code(err) for _, err in bypass_outcomes if err]
        plain_codes = [get_error_code(err) for _, err in plain_outcomes if err]
        logger.assertion(
            f"Error codes with bypass: {bypass_codes}, without bypass: "
            f"{plain_codes}, bypass deletes succeeded="
            f"{len(bypass_outcomes) - len(bypass_codes)}"
        )
        assert len(bypass_codes) < len(bypass_outcomes), "No bypass delete succeeded"
        assert all(code == "NoSuchKey" for code in bypass_codes), bypass_codes
        assert all(
            code in ("AccessDenied", "NoSuchKey") for code in plain_codes
        ), plain_codes
        assert_version_deleted(admin, bucket, key, version_id)

        key = "race-retention"

        logger.test_step(f"Concurrent retention extensions - {CONCURRENCY} threads")
        version_id = s3_put_object(user_a, bucket, key, "data")["VersionId"]
        dates = [get_retain_until(days=i + 1) for i in range(CONCURRENCY)]
        outcomes = run_s3_ops_in_parallel(
            [
                partial(
                    s3_put_object_retention,
                    user_a,
                    bucket,
                    key,
                    "GOVERNANCE",
                    retain_until,
                    version_id=version_id,
                )
                for retain_until in dates
            ]
        )
        results = [get_error_code(error) if error else "ok" for _, error in outcomes]
        logger.assertion(f"Latest date update succeeded: error={outcomes[-1][1]}")
        assert outcomes[-1][1] is None, "Extending to the latest date failed"
        error_codes = [get_error_code(error) for _, error in outcomes if error]
        logger.assertion(f"Error codes of the lost updates: {error_codes}")
        assert all(code == "AccessDenied" for code in error_codes)
        final = s3_get_object_retention(user_a, bucket, key, version_id=version_id)[
            "Retention"
        ]["RetainUntilDate"]
        drift = abs((final - dates[-1]).total_seconds())
        logger.assertion(
            f"Final retention date {final}, latest requested {dates[-1]}, "
            f"drift={drift}s"
        )
        assert drift <= RETENTION_DATE_TOLERANCE, (
            f"Final retention {final} differs from the latest requested "
            f"{dates[-1]} by {drift}s. Results per request (1 to "
            f"{CONCURRENCY} days): {results}"
        )

        key = "race-legal-hold"

        logger.test_step(f"Concurrent legal hold toggle - {2 * CONCURRENCY} threads")
        version_id = s3_put_object(user_a, bucket, key, "data")["VersionId"]
        outcomes = run_s3_ops_in_parallel(
            [
                partial(
                    s3_put_object_legal_hold,
                    admin,
                    bucket,
                    key,
                    status,
                    version_id=version_id,
                )
                for _ in range(CONCURRENCY)
                for status in ("ON", "OFF")
            ]
        )
        assert_no_errors(outcomes, "legal hold updates")
        statuses = [
            s3_get_object_legal_hold(user_a, bucket, key, version_id=version_id)[
                "LegalHold"
            ]["Status"]
            for _ in range(3)
        ]
        logger.assertion(f"Legal hold status over 3 reads: {statuses}")
        assert statuses[0] in ("ON", "OFF")
        assert len(set(statuses)) == 1, f"Legal hold state flipped: {statuses}"
        logger.info("Verifying the object is not stuck")
        s3_put_object_legal_hold(admin, bucket, key, "OFF", version_id=version_id)
        s3_delete_object(user_a, bucket, key, versionid=version_id)
        assert_version_deleted(admin, bucket, key, version_id)

        base_key = "race-base"
        new_keys = [f"race-new-{i}" for i in range(CONCURRENCY)]

        logger.test_step("Concurrent upload and retention modification")
        base_version = s3_put_object(user_a, bucket, base_key, "data")["VersionId"]
        operations = [
            partial(s3_put_object, user_a, bucket, key, "data") for key in new_keys
        ]
        operations.append(
            partial(
                s3_put_object_retention,
                admin,
                bucket,
                base_key,
                "GOVERNANCE",
                get_retain_until(days=1),
                version_id=base_version,
            )
        )
        assert_no_errors(run_s3_ops_in_parallel(operations), "uploads and retention")
        logger.info("Verifying the lock state of every object")
        verify_object_lock_protection(
            admin, bucket, base_key, version_id=base_version, expect_protected=True
        )
        for key in new_keys:
            versions = s3_get_object_version_ids(admin, bucket, key)
            logger.assertion(f"Versions of {key}: {versions}")
            assert len(versions) == 1
            verify_object_lock_protection(
                admin, bucket, key, version_id=versions[0], expect_protected=False
            )


@mcg
@red_squad
@runs_on_provider
@polarion_id("OCS-8517")
class TestObjectLockDataSurvivesUpgrade(MCGTest):
    """
    Pre-existing Object Lock data must survive an ODF upgrade and stay
    enforced. The pre upgrade test records a baseline in the pytest cache,
    the post upgrade test compares the cluster against it.
    """

    @pre_upgrade
    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    def test_setup_object_lock_data(
        self, request, mcg_obj_session, bucket_factory_session
    ):
        """
        Create the Object Lock data that has to survive the upgrade

        Steps:
        1. Create a GOVERNANCE bucket (with a default retention) and a
           COMPLIANCE bucket, both with versioning enabled
        2. Apply a lifecycle expiration policy to both buckets
        3. Upload objects with explicit GOVERNANCE and COMPLIANCE retention,
           with a legal hold, and with the bucket default retention
        4. Save the baseline (buckets, versions, retention dates, lifecycle
           rules) in the pytest cache
        """
        logger.test_step("Creating the Object Lock buckets")
        buckets = bucket_factory_session(amount=2, interface="S3", object_lock=True)
        gov_bucket, comp_bucket = (bucket.name for bucket in buckets)
        for bucket in (gov_bucket, comp_bucket):
            s3_put_bucket_versioning(mcg_obj_session, bucket, status="Enabled")
        s3_put_object_lock_configuration(
            mcg_obj_session,
            gov_bucket,
            mode="GOVERNANCE",
            days=UPGRADE_DEFAULT_RETENTION_DAYS,
        )

        logger.test_step("Applying the lifecycle expiration policy")
        lifecycle_policy = LifecyclePolicy(
            ExpirationRule(days=LIFECYCLE_EXPIRATION_DAYS)
        )
        bulk_s3_put_bucket_lifecycle_config(
            mcg_obj_session, buckets, lifecycle_policy.as_dict()
        )
        lifecycle_rules = {
            bucket: mcg_obj_session.s3_client.get_bucket_lifecycle_configuration(
                Bucket=bucket
            )["Rules"]
            for bucket in (gov_bucket, comp_bucket)
        }

        logger.test_step("Uploading and locking the objects")
        objects = []
        for bucket, key, mode in (
            (gov_bucket, "gov-retained", "GOVERNANCE"),
            (comp_bucket, "comp-retained", "COMPLIANCE"),
        ):
            retain_until = get_retain_until(days=UPGRADE_RETENTION_DAYS)
            version_id = put_object_with_retention(
                mcg_obj_session, bucket, key, f"data-{key}", mode, retain_until
            )
            objects.append(object_entry(bucket, key, version_id, mode, retain_until))

        key = "comp-legal-hold"
        version_id = s3_put_object(mcg_obj_session, comp_bucket, key, f"data-{key}")[
            "VersionId"
        ]
        s3_put_object_legal_hold(
            mcg_obj_session, comp_bucket, key, "ON", version_id=version_id
        )
        objects.append(object_entry(comp_bucket, key, version_id, legal_hold=True))

        key = "gov-default-retention"
        version_id = s3_put_object(mcg_obj_session, gov_bucket, key, f"data-{key}")[
            "VersionId"
        ]
        retention = s3_get_object_retention(
            mcg_obj_session, gov_bucket, key, version_id=version_id
        )["Retention"]
        logger.assertion(f"Default retention of {key}: {retention}")
        assert retention["Mode"] == "GOVERNANCE"
        objects.append(
            object_entry(
                gov_bucket,
                key,
                version_id,
                retention["Mode"],
                retention["RetainUntilDate"],
            )
        )

        logger.test_step("Saving the baseline in the pytest cache")
        request.config.cache.set(
            CACHE_KEY_DATA_SURVIVES,
            {
                "gov_bucket": gov_bucket,
                "comp_bucket": comp_bucket,
                "objects": objects,
                "lifecycle_rules": lifecycle_rules,
            },
        )

    @post_upgrade
    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    def test_object_lock_after_upgrade(self, request, mcg_obj_session):
        """
        Verify the Object Lock data survived the upgrade and is enforced

        Steps:
        1. Load the baseline saved before the upgrade
        2. Verify versioning and the lock configuration of the buckets
        3. Verify the lifecycle expiration rules are unchanged
        4. Verify retention, legal hold and content of every object
        5. Verify the objects are still protected from deletion
        6. Verify GOVERNANCE bypass deletes, COMPLIANCE bypass is denied
        7. Verify a new object can be locked in an existing bucket
        8. Remove the legal hold and delete the object
        """
        baseline = request.config.cache.get(CACHE_KEY_DATA_SURVIVES, None)
        logger.assertion(f"Baseline found in the cache: {bool(baseline)}")
        assert baseline, "No pre upgrade Object Lock state found in the cache"
        gov_bucket = baseline["gov_bucket"]
        comp_bucket = baseline["comp_bucket"]
        objects = {entry["key"]: entry for entry in baseline["objects"]}

        logger.test_step("Verifying versioning and lock configuration")
        lock_configs = {}
        for bucket in (gov_bucket, comp_bucket):
            versioning = s3_get_bucket_versioning(mcg_obj_session, bucket)
            logger.assertion(f"Versioning of {bucket}: {versioning.get('Status')}")
            assert versioning["Status"] == "Enabled"
            lock_config = s3_get_object_lock_configuration(mcg_obj_session, bucket)
            lock_configs[bucket] = lock_config["ObjectLockConfiguration"]
            logger.assertion(f"Lock configuration of {bucket}: {lock_config}")
            assert lock_configs[bucket]["ObjectLockEnabled"] == "Enabled"
        default_retention = lock_configs[gov_bucket]["Rule"]["DefaultRetention"]
        logger.assertion(f"Default retention of {gov_bucket}: {default_retention}")
        assert default_retention == {
            "Mode": "GOVERNANCE",
            "Days": UPGRADE_DEFAULT_RETENTION_DAYS,
        }

        logger.test_step("Verifying the lifecycle expiration rules")
        for bucket in (gov_bucket, comp_bucket):
            rules = mcg_obj_session.s3_client.get_bucket_lifecycle_configuration(
                Bucket=bucket
            )["Rules"]
            expected_rules = baseline["lifecycle_rules"][bucket]
            logger.assertion(
                f"Lifecycle rules of {bucket}: {rules}, expected {expected_rules}"
            )
            assert rules == expected_rules

        logger.test_step("Verifying retention, legal hold and content")
        for entry in objects.values():
            bucket, key = entry["bucket"], entry["key"]
            version_id = entry["version_id"]
            if entry["mode"]:
                retention = s3_get_object_retention(
                    mcg_obj_session, bucket, key, version_id=version_id
                )["Retention"]
                expected = datetime.fromisoformat(entry["retain_until"])
                drift = abs((retention["RetainUntilDate"] - expected).total_seconds())
                logger.assertion(
                    f"Retention of {key}: {retention}, expected "
                    f"{entry['mode']} until {expected}, drift={drift}s"
                )
                assert retention["Mode"] == entry["mode"]
                assert drift <= RETENTION_DATE_TOLERANCE
            if entry["legal_hold"]:
                hold = s3_get_object_legal_hold(
                    mcg_obj_session, bucket, key, version_id=version_id
                )["LegalHold"]["Status"]
                logger.assertion(f"Legal hold of {key}: {hold}")
                assert hold == "ON"
            body = s3_get_object(mcg_obj_session, bucket, key, versionid=version_id)[
                "Body"
            ].read()
            logger.assertion(f"Content of {key}: {body}")
            assert body.decode() == f"data-{key}"

        logger.test_step("Verifying the objects are still protected")
        for entry in objects.values():
            verify_object_lock_protection(
                mcg_obj_session,
                entry["bucket"],
                entry["key"],
                version_id=entry["version_id"],
                expect_protected=True,
            )

        logger.test_step("Verifying the bypass behavior of the modes")
        entry = objects["comp-retained"]
        with pytest.raises(botocore.exceptions.ClientError) as exc_info:
            s3_delete_object(
                mcg_obj_session,
                entry["bucket"],
                entry["key"],
                versionid=entry["version_id"],
                BypassGovernanceRetention=True,
            )
        assert_s3_error(exc_info, ("AccessDenied",), "COMPLIANCE bypass delete")
        entry = objects["gov-retained"]
        s3_delete_object(
            mcg_obj_session,
            entry["bucket"],
            entry["key"],
            versionid=entry["version_id"],
            BypassGovernanceRetention=True,
        )
        assert_version_deleted(
            mcg_obj_session, entry["bucket"], entry["key"], entry["version_id"]
        )

        logger.test_step("Locking a new object in the existing bucket")
        key = "gov-new-after-upgrade"
        version_id = put_object_with_retention(
            mcg_obj_session,
            gov_bucket,
            key,
            "data",
            "GOVERNANCE",
            get_retain_until(days=UPGRADE_DEFAULT_RETENTION_DAYS + 1),
        )
        verify_object_lock_protection(
            mcg_obj_session, gov_bucket, key, version_id=version_id
        )

        logger.test_step("Removing the legal hold and deleting the object")
        entry = objects["comp-legal-hold"]
        s3_put_object_legal_hold(
            mcg_obj_session,
            entry["bucket"],
            entry["key"],
            "OFF",
            version_id=entry["version_id"],
        )
        s3_delete_object(
            mcg_obj_session,
            entry["bucket"],
            entry["key"],
            versionid=entry["version_id"],
        )
        assert_version_deleted(
            mcg_obj_session, entry["bucket"], entry["key"], entry["version_id"]
        )


@mcg
@red_squad
@runs_on_provider
@polarion_id("OCS-8518")
class TestObjectLockAfterUpgrade(MCGTest):
    """
    Object Lock can be enabled  after an upgrade, on buckets that were
    created without it before the upgrade, and on new buckets.
    """

    @pre_upgrade
    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    def test_setup_plain_buckets(
        self, request, mcg_obj_session, bucket_factory_session
    ):
        """
        Create buckets without Object Lock that are enabled after the upgrade

        Steps:
        1. Create a versioned and an unversioned bucket, without Object Lock
        2. Apply a lifecycle expiration policy and upload an object
        3. Save the baseline in the pytest cache
        """
        logger.test_step("Creating the plain buckets")
        buckets = bucket_factory_session(amount=2, interface="S3")
        versioned, unversioned = (bucket.name for bucket in buckets)
        s3_put_bucket_versioning(mcg_obj_session, versioned, status="Enabled")

        logger.test_step("Applying the lifecycle policy and uploading objects")
        lifecycle_policy = LifecyclePolicy(ExpirationRule(days=UPGRADE_LIFECYCLE_DAYS))
        bulk_s3_put_bucket_lifecycle_config(
            mcg_obj_session, buckets, lifecycle_policy.as_dict()
        )
        lifecycle_rules = {
            bucket: mcg_obj_session.s3_client.get_bucket_lifecycle_configuration(
                Bucket=bucket
            )["Rules"]
            for bucket in (versioned, unversioned)
        }
        key = "pre-upgrade-object"
        for bucket in (versioned, unversioned):
            s3_put_object(mcg_obj_session, bucket, key, f"data-{bucket}")

        logger.test_step("Saving the baseline in the pytest cache")
        request.config.cache.set(
            CACHE_KEY_DAY2,
            {
                "versioned": versioned,
                "unversioned": unversioned,
                "key": key,
                "lifecycle_rules": lifecycle_rules,
            },
        )

    @post_upgrade
    @tier2
    @skipif_external_mode
    @skipif_ibm_cloud_managed
    def test_enable_after_upgrade(
        self, request, mcg_obj_session, bucket_factory_session
    ):
        """
        Enable Object Lock on the existing buckets after the upgrade

        Steps:
        1. Load the baseline and verify the buckets did not have Object Lock
           and kept their lifecycle policy and data
        2. Create a new bucket with Object Lock
        3. Enable Object Lock day-2 on the existing buckets and on the new
           bucket, with a default retention, and verify the lock configuration
        4. Lock the object that existed before the upgrade, and verify it is
           protected
        5. Upload a new object to every bucket and verify it gets the default
           retention and is protected
        """
        baseline = request.config.cache.get(CACHE_KEY_DAY2, None)
        logger.assertion(f"Baseline found in the cache: {bool(baseline)}")
        assert baseline, "No pre upgrade day-2 state found in the cache"
        key = baseline["key"]
        buckets = (baseline["versioned"], baseline["unversioned"])

        logger.test_step("Verifying the buckets survived the upgrade")
        for bucket in buckets:
            with pytest.raises(botocore.exceptions.ClientError) as exc_info:
                s3_get_object_lock_configuration(mcg_obj_session, bucket)
            assert_s3_error(
                exc_info,
                ("ObjectLockConfigurationNotFoundError",),
                f"lock configuration of {bucket}",
            )
            rules = mcg_obj_session.s3_client.get_bucket_lifecycle_configuration(
                Bucket=bucket
            )["Rules"]
            expected_rules = baseline["lifecycle_rules"][bucket]
            logger.assertion(
                f"Lifecycle rules of {bucket}: {rules}, expected {expected_rules}"
            )
            assert rules == expected_rules
            body = s3_get_object(mcg_obj_session, bucket, key)["Body"].read()
            logger.assertion(f"Content of {key} in {bucket}: {body}")
            assert body.decode() == f"data-{bucket}"

        logger.test_step("Creating a new bucket with Object Lock")
        new_bucket = bucket_factory_session(amount=1, interface="S3", object_lock=True)[
            0
        ].name

        logger.test_step("Enabling Object Lock day-2")
        for bucket in (*buckets, new_bucket):
            # Object Lock requires versioning on the bucket
            s3_put_bucket_versioning(mcg_obj_session, bucket, status="Enabled")
            s3_put_object_lock_configuration(
                mcg_obj_session, bucket, mode="GOVERNANCE", days=1
            )
            lock_config = s3_get_object_lock_configuration(mcg_obj_session, bucket)[
                "ObjectLockConfiguration"
            ]
            logger.assertion(f"Lock configuration of {bucket}: {lock_config}")
            assert lock_config["ObjectLockEnabled"] == "Enabled"
            assert lock_config["Rule"]["DefaultRetention"] == {
                "Mode": "GOVERNANCE",
                "Days": 1,
            }

        logger.test_step("Locking the pre-upgrade object")
        for bucket in buckets:
            version_id = s3_get_object_version_ids(mcg_obj_session, bucket, key)[0]
            s3_put_object_retention(
                mcg_obj_session,
                bucket,
                key,
                "GOVERNANCE",
                get_retain_until(days=1),
                version_id=version_id,
            )
            verify_object_lock_protection(
                mcg_obj_session, bucket, key, version_id=version_id
            )

        logger.test_step("Uploading a new object to every bucket")
        new_key = "post-upgrade-object"
        for bucket in (*buckets, new_bucket):
            version_id = put_object_and_verify_default_retention(
                mcg_obj_session, bucket, new_key, "GOVERNANCE", days=1
            )
            verify_object_lock_protection(
                mcg_obj_session, bucket, new_key, version_id=version_id
            )
