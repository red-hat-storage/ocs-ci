import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    polarion_id,
    red_squad,
    runs_on_provider,
    skipif_disconnected_cluster,
    tier1,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    compare_bucket_object_list,
    s3_delete_object,
    write_random_test_objects_to_bucket,
)
from ocs_ci.ocs.resources.mcg_replication_policy import AzureLogBasedReplicationPolicy

logger = logging.getLogger(__name__)


@mcg
@red_squad
@runs_on_provider
@skipif_disconnected_cluster
class TestAzureLogBasedReplication(MCGTest):
    """
    Test log-based replication of an Azure namespace bucket.

    The source bucket is a namespace bucket over an Azure storage account that has
    Azure Storage analytics logs enabled (the azure-with-logs platform), which the
    replicator parses in order to detect changes in the source bucket.

    """

    # Azure logs take a while to become available for the replicator to read
    DEFAULT_TIMEOUT = 30 * 60

    @pytest.fixture(scope="class", autouse=True)
    def reduce_replication_delay_setup(self, add_env_vars_to_noobaa_config_class):
        """
        Reduce the replicators' delays to one minute.

        """
        new_delay_in_milliseconds = 60 * 1000
        add_env_vars_to_noobaa_config_class(
            [
                (constants.BUCKET_REPLICATOR_DELAY_PARAM, new_delay_in_milliseconds),
                (
                    constants.BUCKET_LOG_REPLICATOR_DELAY_PARAM,
                    new_delay_in_milliseconds,
                ),
            ]
        )

    @tier1
    @polarion_id("OCS-8508")
    def test_azure_log_based_replication_and_deletion_sync(
        self,
        mcg_obj_session,
        awscli_pod_session,
        bucket_factory,
        test_directory_setup,
    ):
        """
        Test Azure log-based replication with deletion sync:

        1. Set up log-based replication with deletion sync from an Azure
           namespace bucket to a target bucket
        2. Upload objects to the source bucket
        3. Wait for the objects to be replicated to the target bucket
        4. Delete all objects from the source bucket
        5. Wait for the objects to be deleted from the target bucket

        """
        objs_amount = 10

        logger.test_step(
            "Set up log-based replication with deletion sync from an Azure "
            "namespace bucket to a target bucket"
        )
        source_bucketclass_dict = {
            "interface": "OC",
            "namespace_policy_dict": {
                "type": "Single",
                "namespacestore_dict": {
                    constants.AZURE_WITH_LOGS_PLATFORM: [(1, None)]
                },
            },
        }
        target_bucket = bucket_factory()[0]
        replication_policy = AzureLogBasedReplicationPolicy(
            destination_bucket=target_bucket.name,
            sync_deletions=True,
        )
        source_bucket = bucket_factory(
            bucketclass=source_bucketclass_dict, replication_policy=replication_policy
        )[0]

        logger.test_step(f"Upload {objs_amount} objects to {source_bucket.name}")
        obj_keys = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=source_bucket.name,
            file_dir=test_directory_setup.origin_dir,
            amount=objs_amount,
            mcg_obj=mcg_obj_session,
        )

        logger.test_step(
            f"Wait for the objects to be replicated to {target_bucket.name} "
            f"(timeout: {self.DEFAULT_TIMEOUT}s)"
        )
        assert compare_bucket_object_list(
            mcg_obj_session,
            source_bucket.name,
            target_bucket.name,
            timeout=self.DEFAULT_TIMEOUT,
        ), f"Replication failed to complete in {self.DEFAULT_TIMEOUT} seconds"
        target_objs = {
            obj.key
            for obj in mcg_obj_session.s3_list_all_objects_in_bucket(target_bucket.name)
        }
        logger.assertion(
            f"Target bucket objects: expected={len(obj_keys)}, "
            f"actual={len(target_objs)}, match={target_objs == set(obj_keys)}"
        )
        assert target_objs == set(obj_keys), (
            "The target bucket does not contain exactly the uploaded objects. "
            f"Expected: {set(obj_keys)}, found: {target_objs}"
        )

        logger.test_step(f"Delete all objects from {source_bucket.name}")
        for obj_key in obj_keys:
            s3_delete_object(mcg_obj_session, source_bucket.name, obj_key)

        logger.test_step(
            f"Wait for the deletions to be synced to {target_bucket.name} "
            f"(timeout: {self.DEFAULT_TIMEOUT}s)"
        )
        assert compare_bucket_object_list(
            mcg_obj_session,
            source_bucket.name,
            target_bucket.name,
            timeout=self.DEFAULT_TIMEOUT,
        ), f"Deletion sync failed to complete in {self.DEFAULT_TIMEOUT} seconds"
        target_objs = {
            obj.key
            for obj in mcg_obj_session.s3_list_all_objects_in_bucket(target_bucket.name)
        }
        logger.assertion(
            "Target bucket objects after deletion sync: expected=0, "
            f"actual={len(target_objs)}"
        )
        assert (
            not target_objs
        ), f"The target bucket still contains deleted objects: {target_objs}"
