import logging
from dataclasses import dataclass

import pytest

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
from ocs_ci.ocs.resources.bucket_logging_manager import BucketLoggingManager
from ocs_ci.ocs.resources.mcg_replication_policy import (
    NoobaaLogBasedReplicationPolicy,
)
from ocs_ci.ocs.resources.objectbucket import ObjectBucket

logger = logging.getLogger(__name__)


@dataclass
class NbToNbLogReplicationSetup:
    """
    The buckets of a NooBaa-to-NooBaa log-optimized replication setup.

    Attributes:
        source_bucket_name (str): The underlying data bucket. Bucket logging is enabled
            on it, as it's the bucket that receives the writes.
        source_ns_bucket (ObjectBucket): The bucket that wraps the data bucket via a
            self-ref-mcg namespacestore. It's the replication source and takes all the I/O.
        logs_bucket (ObjectBucket): The bucket the bucket logs are written to.
        target_bucket (ObjectBucket): The replication destination bucket.

    """

    source_bucket_name: str
    source_ns_bucket: ObjectBucket
    logs_bucket: ObjectBucket
    target_bucket: ObjectBucket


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
    DEFAULT_LOGS_PREFIX = "src-logs/"

    @pytest.fixture(scope="class", autouse=True)
    def enable_bucket_logging_on_cluster(self, enable_guaranteed_bucket_logging):
        """
        Enable guaranteed bucket logging on the cluster for the duration of the class.

        """
        enable_guaranteed_bucket_logging()

    @pytest.fixture(scope="class", autouse=True)
    def reduce_replication_and_log_upload_delay(
        self, add_env_vars_to_noobaa_core_class
    ):
        """
        Reduce the bucket log uploader and the (log-based) replicators delays to one minute.

        """
        new_delay_in_milliseconds = 60 * 1000
        add_env_vars_to_noobaa_core_class(
            [
                (constants.BUCKET_LOG_UPLOADER_DELAY_PARAM, new_delay_in_milliseconds),
                (constants.BUCKET_REPLICATOR_DELAY_PARAM, new_delay_in_milliseconds),
                (
                    constants.BUCKET_LOG_REPLICATOR_DELAY_PARAM,
                    new_delay_in_milliseconds,
                ),
            ]
        )

    @pytest.fixture()
    def log_replication_setup_factory(
        self,
        request,
        mcg_obj_session,
        awscli_pod_session,
        bucket_factory,
        bucket_class_factory,
        namespace_store_factory,
    ):
        """
        A factory fixture for setting up a NooBaa-to-NooBaa log-optimized replication.

        This is function-scoped because it builds on the function-scoped bucket and
        bucketclass factories, which handle the deletion of everything the setup creates.
        The fixture's own finalizer runs before theirs, and removes bucket logging from the
        data buckets, so they aren't deleted while they still point at the logs bucket.

        Returns:
            Callable: A factory function that creates any number of independent setups
                per call, and can be called more than once per test.

        """
        blm = BucketLoggingManager(mcg_obj_session, awscli_pod_session)
        logged_source_buckets = []

        def create_source_bucketclass(data_bucket_bucketclass_dict):
            """
            Create the bucketclass of a wrapping source bucket, i.e. a bucketclass over a
            self-ref-mcg namespacestore, and find the name of its underlying data bucket.

            Args:
                data_bucket_bucketclass_dict (dict|None): A bucketclass dict describing how to
                    create the underlying data bucket. When None, the self-ref-mcg namespacestore
                    creates its own data bucket on the default backingstore.

            Returns:
                tuple: The bucketclass of the wrapping bucket, and the name of the data bucket

            """
            if data_bucket_bucketclass_dict is None:
                bucketclass = bucket_class_factory(
                    {
                        "interface": "OC",
                        "namespace_policy_dict": {
                            "type": "Single",
                            "namespacestore_dict": {
                                constants.SELF_REF_MCG_PLATFORM: [(1, None)]
                            },
                        },
                    }
                )
                return bucketclass, bucketclass.namespacestores[0].uls_name

            data_bucket = bucket_factory(1, bucketclass=data_bucket_bucketclass_dict)[0]
            namespacestore = namespace_store_factory(
                "oc", {constants.SELF_REF_MCG_PLATFORM: [(1, data_bucket.name)]}
            )[0]
            bucketclass = bucket_class_factory(
                {
                    "interface": "OC",
                    "namespace_policy_dict": {
                        "type": "Single",
                        "namespacestores": [namespacestore],
                    },
                }
            )
            return bucketclass, data_bucket.name

        def factory(
            source_bucketclass_dicts=None,
            target_bucketclass_dicts=None,
            logs_backingstore_dicts=None,
            sync_deletions=True,
            logs_prefix=self.DEFAULT_LOGS_PREFIX,
        ):
            """
            Create independent log-optimized replication setups, one per entry in the
            *_dicts lists. Each setup has a source data bucket, a bucket that wraps it,
            a logs bucket and a target bucket, with bucket logging on the data bucket
            and a NooBaa log-based replication policy on the wrapping bucket.

            The three *_dicts lists are matched by position and must be the same length.
            A whole argument of None defaults to all-None; the overall default is a
            single default setup.

            Args:
                source_bucketclass_dicts (list[dict|None]|None): Per setup, a bucketclass
                    dict (as accepted by bucket_factory) for the source data bucket, or None
                    to let the self-ref-mcg namespacestore create its own data bucket on the
                    default backingstore. Its length sets the number of setups (e.g. [None] * 3).
                target_bucketclass_dicts (list[dict|None]|None): Per setup, a bucketclass dict
                    for the target bucket, or None for an OC bucket on the default bucketclass.
                logs_backingstore_dicts (list[dict|None]|None): Per setup, a backingstore dict
                    (e.g. {"aws": [(1, "us-east-2")]}) for the logs bucket, or None for an S3
                    bucket on the default backingstore. The logs bucket must be a data bucket,
                    so only backingstores are supported.
                sync_deletions (bool): Whether to enable deletion-sync on the replication rules.
                logs_prefix (str): Prefix of the log objects, used both in the bucket logging
                    config and the replication policy. Shared by all setups, as each has its
                    own logs bucket.

            Returns:
                list[NbToNbLogReplicationSetup]: The setups, in input order.

            """
            if source_bucketclass_dicts is None:
                source_bucketclass_dicts = [None]
            amount = len(source_bucketclass_dicts)
            if target_bucketclass_dicts is None:
                target_bucketclass_dicts = [None] * amount
            if logs_backingstore_dicts is None:
                logs_backingstore_dicts = [None] * amount
            assert len(target_bucketclass_dicts) == amount, (
                "source_bucketclass_dicts and target_bucketclass_dicts must have the same "
                f"length, got {amount} and {len(target_bucketclass_dicts)}"
            )
            assert len(logs_backingstore_dicts) == amount, (
                "source_bucketclass_dicts and logs_backingstore_dicts must have the same "
                f"length, got {amount} and {len(logs_backingstore_dicts)}"
            )
            logger.info(
                f"Setting up {amount} NooBaa-to-NooBaa log-optimized replication(s)"
            )

            bucketclasses = []
            source_bucket_names = []
            for data_bucket_bucketclass_dict in source_bucketclass_dicts:
                bucketclass, source_bucket_name = create_source_bucketclass(
                    data_bucket_bucketclass_dict
                )
                bucketclasses.append(bucketclass)
                source_bucket_names.append(source_bucket_name)

            # The logs buckets have to be data buckets. By default they are created via S3,
            # like the default source data buckets, so they have the same owner as them
            logs_buckets = [
                (
                    bucket_factory(1, "S3")[0]
                    if logs_backingstore_dict is None
                    else bucket_factory(
                        1,
                        bucketclass={
                            "interface": "OC",
                            "backingstore_dict": logs_backingstore_dict,
                        },
                    )[0]
                )
                for logs_backingstore_dict in logs_backingstore_dicts
            ]
            target_buckets = [
                (
                    bucket_factory(1, "OC")[0]
                    if target_bucketclass_dict is None
                    else bucket_factory(1, bucketclass=target_bucketclass_dict)[0]
                )
                for target_bucketclass_dict in target_bucketclass_dicts
            ]

            # put_bucket_logging with verify=True ends with a fixed propagation wait. Waiting
            # once, after the last bucket, covers all of the earlier ones as well.
            for i, (source_bucket_name, logs_bucket) in enumerate(
                zip(source_bucket_names, logs_buckets)
            ):
                blm.put_bucket_logging(
                    source_bucket_name,
                    logs_bucket.name,
                    prefix=logs_prefix,
                    verify=(i == amount - 1),
                )
                logged_source_buckets.append(source_bucket_name)

            setups = []
            for bucketclass, source_bucket_name, logs_bucket, target_bucket in zip(
                bucketclasses, source_bucket_names, logs_buckets, target_buckets
            ):
                # The policy is set on creation of the wrapping bucket
                replication_policy = NoobaaLogBasedReplicationPolicy(
                    destination_bucket=target_bucket.name,
                    sync_deletions=sync_deletions,
                    logs_bucket=logs_bucket.name,
                    logs_location_prefix=logs_prefix,
                )
                source_ns_bucket = bucket_factory(
                    1,
                    "OC",
                    bucketclass=bucketclass,
                    replication_policy=replication_policy,
                )[0]
                logger.info(
                    "Log-optimized replication setup complete: "
                    f"source data bucket {source_bucket_name}, "
                    f"source wrapping bucket {source_ns_bucket.name}, "
                    f"logs bucket {logs_bucket.name}, target bucket {target_bucket.name}"
                )
                setups.append(
                    NbToNbLogReplicationSetup(
                        source_bucket_name, source_ns_bucket, logs_bucket, target_bucket
                    )
                )

            return setups

        def finalizer():
            for source_bucket_name in logged_source_buckets:
                blm.remove_bucket_logging(source_bucket_name)

        request.addfinalizer(finalizer)

        return factory

    @tier1
    @polarion_id("OCS-8489")
    def test_replication_and_deletion_sync(
        self,
        mcg_obj_session,
        awscli_pod_session,
        log_replication_setup_factory,
        test_directory_setup,
    ):
        """
        Test regular replication and deletion-sync with the bucket logs optimization:

        1. Set up log-optimized replication with deletion-sync between a source bucket
           and a target bucket
        2. Upload objects to the source bucket and wait for them to replicate
        3. Delete some of the objects individually and some via a single batch delete
        4. Wait for the deletion-sync to complete

        """
        objs_amount = 10
        individual_deletes_amount = 3
        batch_deletes_amount = 3

        # 1. Set up log-optimized replication with deletion-sync
        setup = log_replication_setup_factory()[0]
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

        # A single DeleteObjects (multi-object delete) request
        logger.info(f"Deleting in a single batch: {batch_deleted}")
        response = s3_delete_objects(
            mcg_obj_session, source, [{"Key": obj_key} for obj_key in batch_deleted]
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
