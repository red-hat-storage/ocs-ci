import logging

from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.pytest_customization.marks import (
    ignore_leftover_label,
    mcg,
    polarion_id,
    red_squad,
    runs_on_provider,
    skipif_external_mode,
    tier1,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    compare_bucket_object_list,
    s3_delete_object,
    s3_delete_objects,
    write_random_test_objects_to_bucket,
)

logger = logging.getLogger(__name__)


@mcg
@red_squad
@runs_on_provider
@skipif_external_mode
@ignore_leftover_label(constants.CUSTOM_MCG_LABEL)
class TestNbToNbLogBasedReplication(MCGTest):
    """
    Test NooBaa-to-NooBaa log-based replication (RHSTOR-9615), where the replication
    is driven by NooBaa's own guaranteed bucket logs rather than by AWS/Azure logs.

    The replication source is a NooBaa bucket that "wraps" a NooBaa data bucket via an
    S3-compatible namespacestore that targets NooBaa's own S3 endpoint (self-ref-mcg).
    Bucket logging is enabled on the underlying data bucket, which is the one that
    actually receives the writes, and the replication policy is set on the wrapping bucket.

    """

    DEFAULT_TIMEOUT = 15 * 60

    # TODO: Enable once https://github.com/noobaa/noobaa-core/pull/10163 is merged
    # and included in the tested build.
    # Log-based deletion-sync of batch (multi-object) deletes depends on NooBaa
    # emitting a per-key DELETE/204 bucket-log record for each object in an S3
    # DeleteObjects request. Until that PR lands, DeleteObjects produces no such
    # per-key log entries, so batch deletions are never synced to the target and
    # the batch-delete coverage below is skipped.
    TEST_BATCH_DELETIONS = False

    @tier1
    @polarion_id("OCS-8489")
    def test_replication_and_deletion_sync(
        self,
        mcg_obj_session,
        awscli_pod_session,
        nb_log_based_replication_setup,
        test_directory_setup,
    ):
        """
        Test regular replication and deletion-sync with the bucket logs optimization:

        1. Set up log-optimized replication with deletion-sync between a source bucket
           and a target bucket
        2. Upload objects to the source bucket and wait for them to replicate
        3. Delete some of the objects individually and some via a single batch delete
        4. Wait for the deletion-sync to complete

        Note: the batch-delete part of step 3 is currently skipped - see the
        TEST_BATCH_DELETIONS attribute.

        """
        objs_amount = 10
        individual_deletes_amount = 3
        batch_deletes_amount = 3 if self.TEST_BATCH_DELETIONS else 0

        # 1. Set up log-optimized replication with deletion-sync
        setup = nb_log_based_replication_setup()
        source = setup.source_ns_bucket.name
        target = setup.target_bucket.name

        # 2. Upload objects to the source bucket and wait for them to replicate
        obj_keys = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=source,
            file_dir=test_directory_setup.origin_dir,
            amount=objs_amount,
            mcg_obj=mcg_obj_session,
        )
        assert compare_bucket_object_list(
            mcg_obj_session, source, target, timeout=self.DEFAULT_TIMEOUT
        ), f"Replication failed to complete in {self.DEFAULT_TIMEOUT} seconds"

        # 3. Delete some objects individually and some via a single batch delete
        individually_deleted = obj_keys[:individual_deletes_amount]
        batch_deleted = obj_keys[
            individual_deletes_amount : individual_deletes_amount + batch_deletes_amount
        ]
        remaining = set(obj_keys) - set(individually_deleted) - set(batch_deleted)

        logger.info(f"Deleting individually: {individually_deleted}")
        for obj_key in individually_deleted:
            s3_delete_object(mcg_obj_session, source, obj_key)

        # A single DeleteObjects (multi-object delete) request.
        # TODO: Gated on TEST_BATCH_DELETIONS until
        # https://github.com/noobaa/noobaa-core/pull/10163 is merged - see the
        # TEST_BATCH_DELETIONS attribute for the full explanation.
        if self.TEST_BATCH_DELETIONS:
            logger.info(f"Deleting in a single batch: {batch_deleted}")
            response = s3_delete_objects(
                mcg_obj_session,
                source,
                [{"Key": obj_key} for obj_key in batch_deleted],
            )
            assert not response.get(
                "Errors"
            ), f"The batch delete returned errors: {response.get('Errors')}"

        # 4. Wait for the deletion-sync to complete
        assert compare_bucket_object_list(
            mcg_obj_session, source, target, timeout=self.DEFAULT_TIMEOUT
        ), f"Deletion sync failed to complete in {self.DEFAULT_TIMEOUT} seconds"

        target_objs = {
            obj.key for obj in mcg_obj_session.s3_list_all_objects_in_bucket(target)
        }
        assert target_objs == remaining, (
            "The target bucket does not contain exactly the objects that were not deleted. "
            f"Expected: {remaining}, found: {target_objs}"
        )
