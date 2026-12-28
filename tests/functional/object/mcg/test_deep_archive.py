import logging
import re
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import botocore.exceptions as boto3exception
import pytest

from ocs_ci.framework.pytest_customization.marks import (
    tier1,
    tier2,
    red_squad,
    runs_on_provider,
    mcg,
    skipif_mcg_only,
    skipif_noobaa_external_pgsql,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    expire_objects_restore,
    restore_archived_object,
    s3_put_object,
    s3_get_object,
    s3_head_object,
    s3_delete_object,
    s3_delete_objects,
    s3_list_objects_v2,
    nsfs_list_archive_files,
    trigger_storage_class_transition,
    wait_for_mcg_namespacestore_not_in_use,
    wait_for_nsfs_archive_file_count,
    wait_for_storage_class_transition,
)
from ocs_ci.ocs.resources.mcg_lifecycle_policies import (
    LifecyclePolicy,
    StorageClassTransitionRule,
)
from ocs_ci.ocs.resources.mcg_params import NSFS
from ocs_ci.ocs.resources.objectbucket import OBC
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

# Timeout (s) to wait for a lifecycle policy to propagate and be readable back
PROP_TIMEOUT = 60


@mcg
@red_squad
@runs_on_provider
@skipif_mcg_only  # Cold storage simulation is using CephFS
@skipif_noobaa_external_pgsql
class TestDeepArchive(MCGTest):
    """
    Tests for the MCG S3 Deep Archive feature (RHSTOR-8823)

    """

    @pytest.fixture(scope="class", autouse=True)
    def enable_archive_config(
        self, add_env_vars_to_noobaa_config_class, add_env_vars_to_noobaa_endpoint_class
    ):
        """
        Configure NooBaa for archive testing via the noobaa-config configmap and endpoint deployment

        NSFS_GLACIER_ENABLED - enables Glacier storage class on S3 data path in noobaa-endpoint
            and in RestoreWorker / LifecycleWorker via noobaa-config
        ARCHIVE_TARGET_BUCKET_CHECK_ENABLED - bypasses IBM Deep Archive validation on the archive NSS
        RESTORE_WORKER_EMPTY_DELAY - reduces the RestoreWorker polling interval from 15min to 30s
            (used once archive buckets exist but no restore is ongoing)
        RESTORE_WORKER_INACTIVE_DELAY - reduces the RestoreWorker idle interval from 1h to 30s
            (used while no archive-policy bucket exists yet; without this the worker can stay
            asleep for up to an hour and the first restore never completes in time)
        LIFECYCLE_INTERVAL - reduces the lifecycle background worker wake interval from 8h to 2min
        LIFECYCLE_SCHEDULE_MIN - reduces the per-rule lifecycle schedule guard from 5min to 2min
        BUCKET_RECLAIMER_EMPTY_DELAY, OBJECT_RECLAIMER_EMPTY_DELAY - reduce the idle sleep of the
            bucket and object reclaimers from 30s to 5s, which speeds up the archive bucket
            teardown (archive copies are reclaimed by these workers after the OBC is deleted)
        RECLAIM_GRACE - reduces the time a deleted object is left alone by the object reclaimer
            from 5min to 10s, so that the archive copies of deleted objects are removed promptly

        """
        lifecycle_interval_in_ms = 2 * 60 * 1000
        lifecycle_schedule_minutes = 2
        add_env_vars_to_noobaa_endpoint_class(
            [
                (constants.NSFS_GLACIER_ENABLED, "true"),
            ]
        )
        add_env_vars_to_noobaa_config_class(
            [
                (constants.NSFS_GLACIER_ENABLED, "true"),
                (constants.ARCHIVE_TARGET_BUCKET_CHECK_ENABLED, "false"),
                (constants.RESTORE_WORKER_EMPTY_DELAY, 30 * 1000),
                (constants.RESTORE_WORKER_INACTIVE_DELAY, 30 * 1000),
                (constants.LIFECYCLE_INTERVAL_PARAM, lifecycle_interval_in_ms),
                (constants.LIFECYCLE_SCHED_MINUTES, lifecycle_schedule_minutes),
                (constants.BUCKET_RECLAIMER_INTERVAL, 5 * 1000),
                (constants.OBJECT_RECLAIMER_INTERVAL, 5 * 1000),
                (constants.RECLAIM_GRACE, 10 * 1000),
            ]
        )

    @pytest.fixture(autouse=True)
    def archive_teardown(self, mcg_obj_session, nsfs_bucket_factory):
        """
        Delete and fully reclaim the archive buckets created by a test, instead
        of leaving them to bucket_factory, so that it completes while the archive
        account still exists; otherwise deep-archive reclaim deadlocks once the
        account is gone and leaves the archive NamespaceStore stuck IN_USE.

        Tests and fixtures register what they create in:
            self.created_archive_buckets: the buckets that have (or had) an archive policy
            self.created_nss: the names of the archive NamespaceStores

        Depending on nsfs_bucket_factory (and, through it, bucket_factory and
        mcg_account_factory) makes this fixture set up after them, so it is torn
        down before them.

        """
        self.created_archive_buckets = []
        self.created_nss = []

        yield

        for bucket in self.created_archive_buckets:
            obc = OBC(bucket.name)
            for obj in s3_list_objects_v2(obc, obc.bucket_name).get("Contents", []):
                s3_delete_object(obc, obc.bucket_name, obj["Key"])
            bucket.delete()
        for nss_name in self.created_nss:
            wait_for_mcg_namespacestore_not_in_use(mcg_obj_session, nss_name)

    @pytest.fixture()
    def archive_bucket(self, request, nsfs_bucket_factory, bucket_factory):
        """
        Create an archive OBC backed by an NSFS archive target.

        The archive NamespaceStore, the BucketClass and the OBC are all created
        using the interface passed via indirect parametrization (OC | CLI),
        defaulting to OC.

        The bucket and the archive NamespaceStore are registered for the
        archive_teardown fixture.

        Returns:
            tuple: (OBC, NSFS) - the archive bucket and its NSFS backend

        """
        interface = getattr(
            request, "param", "OC"
        )  # passed via optional indirect param
        nsfs_obj = NSFS()
        nsfs_bucket_factory(nsfs_obj)
        logger.info(
            f"NSFS archive target: bucket={nsfs_obj.bucket_name}, "
            f"path={nsfs_obj.mounted_bucket_path}"
        )

        bucket = bucket_factory(
            1,
            interface,
            bucketclass={
                "interface": interface,
                "archive_nss_dict": {
                    constants.ARCHIVE_PLATFORM: [
                        (1, nsfs_obj.bucket_name, nsfs_obj.account_name)
                    ],
                },
            },
        )[0]
        logger.info(f"Archive OBC bound: {bucket.name}")
        self.created_archive_buckets.append(bucket)
        self.created_nss.append(bucket.bucketclass.archive_policy)

        return OBC(bucket.name), nsfs_obj

    @pytest.mark.parametrize(
        argnames="archive_bucket",
        argvalues=[
            pytest.param("OC", marks=[tier1, pytest.mark.polarion_id("OCS-8226")]),
            pytest.param("CLI", marks=[tier2, pytest.mark.polarion_id("OCS-8512")]),
        ],
        indirect=True,
    )
    def test_deep_archive_write_restore_delete(self, archive_bucket):
        """
        Test direct archive write, restore, and delete

        Runs with the archive NamespaceStore, BucketClass and OBC created via
        either OC (YAML) or the NooBaa CLI.

        1. Put object with DEEP_ARCHIVE storage class
        2. Put a standard object to the bucket
        3. Head the archived object - verify StorageClass is DEEP_ARCHIVE
        4. Head the standard object - verify no archive storage class
        5. List the bucket - verify both objects with correct storage classes
        6. Get the non-restored archived object - expect InvalidObjectState
        7. Get the standard object - expect success with matching data
        8. Restore the archived object and wait for the restore to complete
        9. Head the restored object - verify restored status with expiry date
        10. Get the restored object - verify data matches original
        11. Delete the archived object
        12. List the bucket - verify archived object is gone

        """
        archive_key = "test-archive-object"
        archive_data = "deep archive write restore delete test data"
        standard_key = "test-standard-object"
        standard_data = "standard object test data"
        deep_archive = "DEEP_ARCHIVE"
        restore_days = 1

        obc, nsfs_obj = archive_bucket

        # 1. Put object with DEEP_ARCHIVE storage class
        logger.test_step("Put object with DEEP_ARCHIVE storage class")
        s3_put_object(
            obc,
            obc.bucket_name,
            archive_key,
            archive_data,
            StorageClass=deep_archive,
        )

        # 2. Put a standard object to the bucket
        logger.test_step("Put a standard object to the bucket")
        s3_put_object(obc, obc.bucket_name, standard_key, standard_data)

        # 3. Head the archived object - verify StorageClass
        logger.test_step("Verify archived object StorageClass is DEEP_ARCHIVE")
        head_resp = s3_head_object(obc, obc.bucket_name, archive_key)
        logger.assertion(
            f"StorageClass: expected={deep_archive}, "
            f"actual={head_resp.get('StorageClass')}"
        )
        assert (
            head_resp.get("StorageClass") == deep_archive
        ), f"Expected StorageClass={deep_archive}, got {head_resp.get('StorageClass')}"

        # 4. Head the standard object - verify no archive storage class
        logger.test_step("Verify standard object has no archive storage class")
        head_resp = s3_head_object(obc, obc.bucket_name, standard_key)
        std_storage_class = head_resp.get("StorageClass")
        logger.assertion(f"Standard object StorageClass: {std_storage_class!r}")
        assert (
            std_storage_class != deep_archive
        ), f"Standard object should not have {deep_archive} storage class"

        # 5. List the bucket - verify both objects with correct storage classes
        logger.test_step("Verify both objects listed with correct storage classes")
        list_resp = s3_list_objects_v2(obc, obc.bucket_name)
        contents = {obj["Key"]: obj for obj in list_resp.get("Contents", [])}
        logger.assertion(
            f"Listed keys: {list(contents.keys())}, "
            f"archive class={contents.get(archive_key, {}).get('StorageClass')}, "
            f"standard class={contents.get(standard_key, {}).get('StorageClass')}"
        )
        assert (
            archive_key in contents
        ), f"{archive_key} not found in listing: {list(contents.keys())}"
        assert (
            standard_key in contents
        ), f"{standard_key} not found in listing: {list(contents.keys())}"
        assert contents[archive_key].get("StorageClass") == deep_archive, (
            f"Expected {deep_archive} for archived object, "
            f"got {contents[archive_key].get('StorageClass')}"
        )

        # 6. Get the non-restored archived object - expect InvalidObjectState
        logger.test_step(
            "Verify GetObject on archived object raises InvalidObjectState"
        )
        with pytest.raises(boto3exception.ClientError, match="InvalidObjectState"):
            s3_get_object(obc, obc.bucket_name, archive_key)

        # 7. Get the standard object - expect success with matching data
        logger.test_step("Verify GetObject on standard object succeeds")
        get_resp = s3_get_object(obc, obc.bucket_name, standard_key)
        body = get_resp["Body"].read().decode()
        logger.assertion(
            f"Standard object data: expected={standard_data!r}, actual={body!r}"
        )
        assert (
            body == standard_data
        ), f"Standard object data mismatch: expected {standard_data!r}, got {body!r}"

        # 8. Restore the archived object and wait for the restore to complete
        logger.test_step("Restore the archived object and wait for completion")
        restore_header = restore_archived_object(
            obc, nsfs_obj, obc.bucket_name, archive_key, days=restore_days
        )

        # 9. Head the restored object - verify restored status with expiry date
        logger.test_step("Verify restored object has expiry date")
        logger.assertion(f"Restore header after completion: {restore_header!r}")
        assert (
            'ongoing-request="false"' in restore_header
        ), f"Expected completed restore, got: {restore_header!r}"
        expiry_match = re.search(r'expiry-date="([^"]+)"', restore_header)
        assert (
            expiry_match
        ), f"Expected expiry-date in restore header, got: {restore_header!r}"
        expiry_dt = parsedate_to_datetime(expiry_match.group(1))
        now = datetime.now(timezone.utc)
        logger.assertion(f"Expiry date: {expiry_dt.isoformat()}")
        assert now < expiry_dt <= now + timedelta(days=restore_days + 1), (
            f"Expected expiry within {restore_days}+1 days, "
            f"got {expiry_dt.isoformat()}"
        )

        # 10. Get the restored object - verify data matches original
        logger.test_step("Verify restored object data via GetObject")
        get_resp = s3_get_object(obc, obc.bucket_name, archive_key)
        body = get_resp["Body"].read().decode()
        logger.assertion(f"Restored data: expected={archive_data!r}, actual={body!r}")
        assert (
            body == archive_data
        ), f"Restored data mismatch: expected {archive_data!r}, got {body!r}"

        # 11. Delete the archived object
        logger.test_step("Delete the archived object")
        s3_delete_object(obc, obc.bucket_name, archive_key)

        # 12. List the bucket - verify archived object is gone
        logger.test_step("Verify archived object is gone from listing")
        list_resp = s3_list_objects_v2(obc, obc.bucket_name)
        listed_keys = [obj["Key"] for obj in list_resp.get("Contents", [])]
        logger.assertion(
            f"Listing after delete: keys={listed_keys}, "
            f"archive_present={archive_key in listed_keys}, "
            f"standard_present={standard_key in listed_keys}"
        )
        assert (
            archive_key not in listed_keys
        ), f"{archive_key} still present after deletion: {listed_keys}"
        assert (
            standard_key in listed_keys
        ), f"{standard_key} should still be present: {listed_keys}"

    @tier1
    @pytest.mark.polarion_id("OCS-8229")
    def test_lifecycle_transition_standard_to_archive(self, archive_bucket):
        """
        Test lifecycle transition of a standard object to DEEP_ARCHIVE

        1. Put a standard object to an archive-enabled bucket
        2. Set a lifecycle rule to transition objects to DEEP_ARCHIVE
        3. Read back the lifecycle configuration - verify the transition rule
        4. Wait for the lifecycle transition to complete
        5. Head the transitioned object - verify StorageClass is DEEP_ARCHIVE
        6. Get the transitioned object - expect InvalidObjectState
        7. Restore the transitioned object and wait for completion
        8. Get the restored object - verify data and a restore expiry date
        9. Expire the restore window by backdating the restore expiry
        10. Verify the object reverts to archive-only (restore is time-limited)

        """
        object_key = "test-transition-object"
        object_data = "lifecycle transition test data"
        deep_archive = "DEEP_ARCHIVE"
        transition_days = 1
        restore_days = 1

        obc, nsfs_obj = archive_bucket

        # 1. Put a standard object to the archive-enabled bucket
        logger.test_step("Put a standard object to the archive-enabled bucket")
        s3_put_object(obc, obc.bucket_name, object_key, object_data)
        # Confirm the object starts outside the archive storage class so that the
        # transition asserted later is genuine and not a spurious pass
        initial_storage_class = s3_head_object(obc, obc.bucket_name, object_key).get(
            "StorageClass"
        )
        logger.assertion(f"Initial StorageClass: {initial_storage_class!r}")
        assert (
            initial_storage_class != deep_archive
        ), f"Object should not start as {deep_archive}, got {initial_storage_class!r}"

        # 2. Set a lifecycle rule to transition objects to DEEP_ARCHIVE
        logger.test_step("Set a lifecycle rule to transition objects to DEEP_ARCHIVE")
        lifecycle_policy = LifecyclePolicy(
            StorageClassTransitionRule(storage_class=deep_archive, days=transition_days)
        )
        obc.s3_client.put_bucket_lifecycle_configuration(
            Bucket=obc.bucket_name,
            LifecycleConfiguration=lifecycle_policy.as_dict(),
        )

        # 3. Read back the lifecycle configuration - verify the transition rule
        logger.test_step(
            "Verify the lifecycle configuration returns the transition rule"
        )
        # Poll the read-back until the rule propagates instead of a fixed sleep
        rules = []
        for lifecycle_config in TimeoutSampler(
            timeout=PROP_TIMEOUT,
            sleep=5,
            func=obc.s3_client.get_bucket_lifecycle_configuration,
            Bucket=obc.bucket_name,
        ):
            rules = lifecycle_config.get("Rules", [])
            if rules:
                break
        transitions = rules[0].get("Transitions", []) if rules else []
        logger.assertion(f"Returned lifecycle rules: {rules}")
        assert len(rules) == 1, f"Expected a single rule, got: {rules}"
        assert (
            len(transitions) == 1
        ), f"Expected a single transition, got: {transitions}"
        assert (
            transitions[0].get("StorageClass") == deep_archive
        ), f"Expected StorageClass={deep_archive}, got {transitions[0].get('StorageClass')}"
        assert (
            transitions[0].get("Days") == transition_days
        ), f"Expected Days={transition_days}, got {transitions[0].get('Days')}"
        assert (
            rules[0].get("Status") == "Enabled"
        ), f"Expected rule Status=Enabled, got {rules[0].get('Status')}"

        # 4. Wait for the lifecycle transition to complete
        logger.test_step("Trigger the transition and wait for it to complete")
        trigger_storage_class_transition(
            obc.bucket_name, [object_key], days=transition_days
        )
        wait_for_storage_class_transition(
            obc, obc.bucket_name, [object_key], deep_archive
        )

        # 5. Head the transitioned object - verify StorageClass is DEEP_ARCHIVE
        logger.test_step("Verify the transitioned object StorageClass is DEEP_ARCHIVE")
        head_resp = s3_head_object(obc, obc.bucket_name, object_key)
        logger.assertion(
            f"StorageClass after transition: expected={deep_archive}, "
            f"actual={head_resp.get('StorageClass')}"
        )
        assert (
            head_resp.get("StorageClass") == deep_archive
        ), f"Expected StorageClass={deep_archive}, got {head_resp.get('StorageClass')}"

        # 6. Get the transitioned object - expect InvalidObjectState
        logger.test_step(
            "Verify GetObject on the transitioned object raises InvalidObjectState"
        )
        with pytest.raises(boto3exception.ClientError, match="InvalidObjectState"):
            s3_get_object(obc, obc.bucket_name, object_key)

        # 7. Restore the transitioned object and wait for the restore to complete
        logger.test_step("Restore the transitioned object and wait for completion")
        restore_header = restore_archived_object(
            obc, nsfs_obj, obc.bucket_name, object_key, days=restore_days
        )

        # 8. Get the restored object - verify data and a restore expiry date
        logger.test_step("Verify the restored object is readable with an expiry date")
        body = s3_get_object(obc, obc.bucket_name, object_key)["Body"].read().decode()
        logger.assertion(f"Restored data: expected={object_data!r}, actual={body!r}")
        assert (
            body == object_data
        ), f"Restored data mismatch: expected {object_data!r}, got {body!r}"
        logger.assertion(f"Restore header while restored: {restore_header!r}")
        assert re.search(
            r'expiry-date="[^"]+"', restore_header
        ), f"Expected an expiry-date in the Restore header, got {restore_header!r}"

        # 9. Expire the restore window by backdating the restore expiry
        logger.test_step("Expire the restore window by backdating the restore expiry")
        expire_objects_restore(obc.bucket_name, [object_key])

        # 10. Verify the object reverts to archive-only (restore is time-limited)
        logger.test_step(
            "Verify the object reverts to archive-only after restore expiry"
        )
        for head_resp in TimeoutSampler(
            timeout=300,
            sleep=15,
            func=s3_head_object,
            s3_obj=obc,
            bucketname=obc.bucket_name,
            object_key=object_key,
        ):
            # The reclaimer clears restore_status, so the Restore header disappears
            if not head_resp.get("Restore"):
                logger.info("Restore window expired; object reverted to archive-only")
                break
        head_resp = s3_head_object(obc, obc.bucket_name, object_key)
        logger.assertion(
            f"After restore expiry: StorageClass={head_resp.get('StorageClass')!r}, "
            f"Restore={head_resp.get('Restore')!r}"
        )
        assert head_resp.get("StorageClass") == deep_archive, (
            f"Expected StorageClass={deep_archive} after restore expiry, "
            f"got {head_resp.get('StorageClass')!r}"
        )
        assert not head_resp.get(
            "Restore"
        ), f"Restore header should be gone after expiry, got {head_resp.get('Restore')!r}"
        with pytest.raises(boto3exception.ClientError, match="InvalidObjectState"):
            s3_get_object(obc, obc.bucket_name, object_key)

    @tier2
    @pytest.mark.polarion_id("OCS-8513")
    def test_deep_archive_update_remove_archive_policy(
        self,
        mcg_obj_session,
        nsfs_bucket_factory,
        namespace_store_factory,
        bucket_factory,
    ):
        """
        Test adding and removing an archive policy on an existing bucket

        1. Create an archive NamespaceStore
        2. Create a standard BucketClass without archive policy
        3. Create an OBC on the standard BucketClass
        4. Put a standard object and read it back - expect success
        5. Add an archive policy to the bucket via the NooBaa CLI, referencing the archive NSS
        6. Put an object directly to the archive
        7. Head the archived object - expect archive storage class
        8. Attempt to remove the archive policy while archived objects exist - expect
           BUCKET_HAS_ARCHIVED_OBJECTS, then delete all archived objects from the bucket
        9. Remove the archive policy via the NooBaa CLI
        10. Verify bucket status no longer shows an Archive Resource
        11. Attempt to put an object to the archive - expect rejection
        12. On a separate bucket that never had an archive policy, attempt to put an
            object to the archive - expect rejection

        """
        standard_key = "test-standard-object"
        standard_data = "standard object test data"
        archive_key = "test-archive-object"
        archive_data = "archive policy update test data"
        deep_archive = "DEEP_ARCHIVE"

        # 1. Create an archive NamespaceStore
        logger.test_step("Create an archive NamespaceStore")
        nsfs_obj = NSFS()
        nsfs_bucket_factory(nsfs_obj)
        archive_nss = namespace_store_factory(
            "OC",
            {
                constants.ARCHIVE_PLATFORM: [
                    (1, nsfs_obj.bucket_name, nsfs_obj.account_name)
                ]
            },
        )[0]
        self.created_nss.append(archive_nss.name)

        # 2-3. Create a standard BucketClass without archive policy and an OBC on it
        logger.test_step("Create a standard BucketClass and an OBC on it")
        bucket = bucket_factory(1, "OC", bucketclass={"interface": "OC"})[0]
        self.created_archive_buckets.append(bucket)
        obc = OBC(bucket.name)
        # A separate bucket that never has an archive policy (step 12)
        never_archived_bucket = bucket_factory(1, "OC")[0]
        never_archived_obc = OBC(never_archived_bucket.name)

        # 4. Put a standard object and read it back - expect success
        logger.test_step("Put a standard object and read it back")
        s3_put_object(obc, obc.bucket_name, standard_key, standard_data)
        get_resp = s3_get_object(obc, obc.bucket_name, standard_key)
        status_code = get_resp["ResponseMetadata"]["HTTPStatusCode"]
        body = get_resp["Body"].read().decode()
        logger.assertion(
            f"Standard object get: status={status_code}, "
            f"data expected={standard_data!r}, actual={body!r}"
        )
        assert status_code == 200, f"Expected 200 OK, got {status_code}"
        assert (
            body == standard_data
        ), f"Standard object data mismatch: expected {standard_data!r}, got {body!r}"

        # 5. Add an archive policy to the bucket via the NooBaa CLI
        logger.test_step(
            f"Add archive policy to {obc.bucket_name} via the NooBaa CLI "
            f"(archive NSS: {archive_nss.name})"
        )
        mcg_obj_session.exec_mcg_cmd(
            f"bucket update {obc.bucket_name} --deep-archive-resource {archive_nss.name}"
        )

        # 6. Put an object directly to the archive
        logger.test_step("Put an object with DEEP_ARCHIVE storage class")
        s3_put_object(
            obc,
            obc.bucket_name,
            archive_key,
            archive_data,
            StorageClass=deep_archive,
        )

        # 7. Head the archived object - expect archive storage class
        logger.test_step("Verify archived object StorageClass is DEEP_ARCHIVE")
        head_resp = s3_head_object(obc, obc.bucket_name, archive_key)
        logger.assertion(
            f"StorageClass: expected={deep_archive}, "
            f"actual={head_resp.get('StorageClass')}"
        )
        assert (
            head_resp.get("StorageClass") == deep_archive
        ), f"Expected StorageClass={deep_archive}, got {head_resp.get('StorageClass')}"

        # 8. Removal is rejected while archived objects exist; then delete them
        logger.test_step(
            "Verify archive policy removal is rejected while archived objects exist"
        )
        result = mcg_obj_session.exec_mcg_cmd(
            f"bucket update {obc.bucket_name} --remove-archive-policy",
            ignore_error=True,
        )
        output = f"{result.stdout}{result.stderr}"
        logger.assertion(
            f"BUCKET_HAS_ARCHIVED_OBJECTS in removal output: "
            f"{'BUCKET_HAS_ARCHIVED_OBJECTS' in output}"
        )
        assert (
            "BUCKET_HAS_ARCHIVED_OBJECTS" in output
        ), f"Expected BUCKET_HAS_ARCHIVED_OBJECTS rejection, got: {output}"

        logger.test_step("Delete all archived objects from the bucket")
        s3_delete_object(obc, obc.bucket_name, archive_key)

        # 9. Remove the archive policy via the NooBaa CLI
        logger.test_step("Remove the archive policy via the NooBaa CLI")
        mcg_obj_session.exec_mcg_cmd(
            f"bucket update {obc.bucket_name} --remove-archive-policy"
        )

        # 10. Verify bucket status no longer shows an Archive Resource
        logger.test_step("Verify bucket status no longer shows an Archive Resource")
        bucket_status = mcg_obj_session.exec_mcg_cmd(
            f"bucket status {obc.bucket_name}"
        ).stdout
        logger.assertion(
            f"'Archive Resource' in bucket status: {'Archive Resource' in bucket_status}"
        )
        assert (
            "Archive Resource" not in bucket_status
        ), f"Archive Resource still shown after policy removal:\n{bucket_status}"

        # 11. Attempt to put an object to the archive - expect rejection
        logger.test_step("Verify DEEP_ARCHIVE write is rejected after policy removal")
        with pytest.raises(boto3exception.ClientError, match="InvalidStorageClass"):
            s3_put_object(
                obc,
                obc.bucket_name,
                "rejected-after-removal",
                archive_data,
                StorageClass=deep_archive,
            )

        # 12. On a bucket that never had an archive policy - expect rejection
        logger.test_step(
            "Verify DEEP_ARCHIVE write is rejected on a bucket that never had an "
            "archive policy"
        )
        with pytest.raises(boto3exception.ClientError, match="InvalidStorageClass"):
            s3_put_object(
                never_archived_obc,
                never_archived_obc.bucket_name,
                "rejected-never-archived",
                archive_data,
                StorageClass=deep_archive,
            )

    @tier2
    @pytest.mark.polarion_id("OCS-8514")
    def test_deep_archive_batch_delete_and_obc_reclaim(self, archive_bucket):
        """
        Test batch deletion of mixed objects and reclaim of archived data on OBC deletion

        1. On an archive-enabled bucket, put several standard objects and several
           archived objects
        2. Delete a mix of standard and archived objects in a single batch
           DeleteObjects call
        3. List the bucket - expect only the non-deleted objects remain
        4. Check the archive storage - expect reclaimed data for the deleted
           archived objects
        5. Delete the OBC
        6. Check the archive storage - expect all remaining archived data is reclaimed

        """
        obc, nsfs_obj = archive_bucket
        # The bucket object is needed to delete the OBC; archive_bucket registers it
        bucket = self.created_archive_buckets[0]
        standard_keys = [f"standard-object-{i}" for i in range(3)]
        archive_keys = [f"archive-object-{i}" for i in range(3)]
        deleted_keys = standard_keys[:2] + archive_keys[:2]
        remaining_keys = standard_keys[2:] + archive_keys[2:]
        deep_archive = "DEEP_ARCHIVE"

        # 1. Put several standard objects and several archived objects
        logger.test_step("Put standard and archived objects to the bucket")
        for key in standard_keys:
            s3_put_object(obc, obc.bucket_name, key, f"standard data of {key}")
        # Each archived put must add exactly one data file to the archive target;
        # record which file belongs to which key to verify the reclaim by identity
        archive_files_by_key = {}
        known_files = set()
        for key in archive_keys:
            s3_put_object(
                obc,
                obc.bucket_name,
                key,
                f"archived data of {key}",
                StorageClass=deep_archive,
            )
            current_files = set(nsfs_list_archive_files(nsfs_obj))
            new_files = current_files - known_files
            logger.assertion(f"New archive data files after put of {key}: {new_files}")
            assert (
                len(new_files) == 1 and known_files <= current_files
            ), f"Expected exactly one new archive data file for {key}, got: {new_files}"
            archive_files_by_key[key] = new_files.pop()
            known_files = current_files

        # 2. Delete a mix of standard and archived objects in a single batch call
        logger.test_step(f"Batch delete {deleted_keys} in a single DeleteObjects call")
        delete_resp = s3_delete_objects(
            obc, obc.bucket_name, [{"Key": key} for key in deleted_keys]
        )
        deleted_resp_keys = [obj["Key"] for obj in delete_resp.get("Deleted", [])]
        logger.assertion(
            f"Deleted: expected={sorted(deleted_keys)}, "
            f"actual={sorted(deleted_resp_keys)}, errors={delete_resp.get('Errors')}"
        )
        assert not delete_resp.get(
            "Errors"
        ), f"Batch delete returned errors: {delete_resp['Errors']}"
        assert sorted(deleted_resp_keys) == sorted(
            deleted_keys
        ), f"Expected {sorted(deleted_keys)} deleted, got {sorted(deleted_resp_keys)}"

        # 3. List the bucket - expect only the non-deleted objects remain
        logger.test_step("Verify only the non-deleted objects remain in the listing")
        list_resp = s3_list_objects_v2(obc, obc.bucket_name)
        listed_keys = [obj["Key"] for obj in list_resp.get("Contents", [])]
        logger.assertion(
            f"Listed keys: expected={sorted(remaining_keys)}, actual={sorted(listed_keys)}"
        )
        assert sorted(listed_keys) == sorted(
            remaining_keys
        ), f"Expected {sorted(remaining_keys)} in listing, got {sorted(listed_keys)}"

        # 4. Check the archive storage - expect reclaimed data for deleted archived objects
        logger.test_step(
            "Verify archive data of the deleted archived objects is reclaimed"
        )
        expected_files = sorted(archive_files_by_key[key] for key in archive_keys[2:])
        remaining_files = wait_for_nsfs_archive_file_count(
            nsfs_obj, len(expected_files)
        )
        logger.assertion(
            f"Remaining archive data files: expected={expected_files}, "
            f"actual={sorted(remaining_files)}"
        )
        assert (
            sorted(remaining_files) == expected_files
        ), f"Expected only {expected_files} to remain, found: {sorted(remaining_files)}"

        # 5. Delete the OBC
        logger.test_step("Delete the OBC")
        bucket.delete(verify=True)
        # The OBC is already gone, so the archive_teardown fixture must skip it
        self.created_archive_buckets.remove(bucket)

        # 6. Check the archive storage - expect all remaining archived data is reclaimed
        logger.test_step("Verify all archive data is reclaimed after OBC deletion")
        wait_for_nsfs_archive_file_count(nsfs_obj, 0)
