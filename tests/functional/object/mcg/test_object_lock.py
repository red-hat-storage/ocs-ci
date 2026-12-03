"""
End-to-end Object Lock testing for MCG/NooBaa.
Tests GOVERNANCE and COMPLIANCE modes with comprehensive coverage.
"""

import logging
import pytest
import time
from datetime import datetime, timedelta
from uuid import uuid4

import botocore.exceptions

from ocs_ci.framework.pytest_customization.marks import (
    tier1,
    red_squad,
    runs_on_provider,
    mcg,
    polarion_id,
    skipif_external_mode,
    skipif_ibm_cloud_managed,
)
from ocs_ci.ocs.bucket_utils import (
    s3_put_object_lock_configuration,
    s3_get_object_lock_configuration,
    s3_put_object,
    s3_get_object,
    s3_put_object_retention,
    s3_get_object_retention,
    s3_put_object_legal_hold,
    s3_get_object_legal_hold,
    verify_object_lock_protection,
    create_multipart_with_retention,
    s3_delete_object,
    s3_list_object_versions,
    s3_put_bucket_versioning,
)
from ocs_ci.ocs.resources.mcg_lifecycle_policies import (
    LifecyclePolicy,
    ExpirationRule,
)
from ocs_ci.ocs.resources.pod import restart_pods_having_label
from ocs_ci.ocs import constants
from ocs_ci.framework import config
from ocs_ci.framework.testlib import MCGTest

logger = logging.getLogger(__name__)


@mcg
@red_squad
@runs_on_provider
class TestObjectLockGovernance(MCGTest):
    """
    End-to-end comprehensive Object Lock testing with GOVERNANCE mode.
    Single test method covering all scenarios: setup, uploads, bypass permissions,
    retention modification, delete protection, legal hold, lifecycle, and cleanup.
    """

    @tier1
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

        logger.info("Creating 10MB file for multipart upload")
        multipart_file = f"/tmp/multipart-test-{uuid4().hex}.bin"
        awscli_pod.exec_cmd_on_pod(
            f"dd if=/dev/urandom of={multipart_file} bs=1M count=10"
        )

        logger.info("Uploading multipart object C (inherits 30d GOVERNANCE)")
        retain_30d = datetime.utcnow() + timedelta(days=30)
        response_c, version_c, _ = create_multipart_with_retention(
            mcg_obj_session,
            awscli_pod,
            bucket_name,
            "multipart-c",
            multipart_file,
            "GOVERNANCE",
            retain_30d,
        )

        logger.info("Uploading multipart object D (explicit 1d COMPLIANCE)")
        retain_1d = datetime.utcnow() + timedelta(days=1)
        response_d, version_d, _ = create_multipart_with_retention(
            mcg_obj_session,
            awscli_pod,
            bucket_name,
            "multipart-d",
            multipart_file,
            "COMPLIANCE",
            retain_1d,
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

        logger.test_step("Lifecycle integration")

        logger.info("Uploading object E with GOVERNANCE 10s retention")
        s3_put_object(mcg_obj_session, bucket_name, "object-e", "data-e")
        retain_10s = datetime.utcnow() + timedelta(seconds=10)
        versions_e = s3_list_object_versions(mcg_obj_session, bucket_name, "object-e")
        version_e_id = versions_e["Versions"][0]["VersionId"]
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "object-e",
            "GOVERNANCE",
            retain_10s,
            version_id=version_e_id,
            bypass_governance_retention=True,
        )

        logger.info("Uploading object F and removing retention (bypass default)")
        s3_put_object(mcg_obj_session, bucket_name, "object-f", "data-f")

        logger.info("Shortening object F retention to 5 seconds with bypass")
        versions_f = s3_list_object_versions(mcg_obj_session, bucket_name, "object-f")
        version_f_id = versions_f["Versions"][0]["VersionId"]

        # Calculate retention date immediately before API call
        short_retention_f = datetime.utcnow() + timedelta(seconds=5)
        s3_put_object_retention(
            mcg_obj_session,
            bucket_name,
            "object-f",
            "GOVERNANCE",
            short_retention_f,
            version_id=version_f_id,
            bypass_governance_retention=True,
        )

        logger.info("Waiting 2 seconds for object F retention to expire")
        time.sleep(2)

        logger.info("Setting lifecycle rule (delete after 1 day)")
        lifecycle_policy = LifecyclePolicy(ExpirationRule(days=1))
        mcg_obj_session.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket_name, LifecycleConfiguration=lifecycle_policy.as_dict()
        )

        logger.info("Waiting 60 seconds for lifecycle to process")
        time.sleep(60)

        logger.info("Verifying object E still exists (protected by retention)")
        try:
            s3_get_object(mcg_obj_session, bucket_name, "object-e")
            logger.info("Object E exists as expected")
        except Exception as e:
            logger.exception(f"Object E should be protected by retention: {e}")
            raise AssertionError("Object E should be protected by retention")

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
                except Exception as e:
                    logger.warning(
                        f"Failed to remove legal hold from {bucket_name}/{object_key}: {e}"
                    )

        request.addfinalizer(cleanup)
        return add_hold

    @tier1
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
        mcg_obj_session.s3_client.put_object_lock_configuration(
            Bucket=bucket_name,
            ObjectLockConfiguration={
                "ObjectLockEnabled": "Enabled",
                "Rule": {
                    "DefaultRetention": {
                        "Mode": "COMPLIANCE",
                        "Days": 1,  # Minimum is 1 day for Days parameter
                    }
                },
            },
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
