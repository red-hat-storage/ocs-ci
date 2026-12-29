import logging

from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    red_squad,
    skipif_aws_creds_are_missing,
    skipif_disconnected_cluster,
    skipif_proxy_cluster,
    tier2,
    polarion_id,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs.bucket_utils import (
    compare_directory,
    get_nb_bucket_stores,
    sync_object_directory,
    write_random_test_objects_to_bucket,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

OBJ_AMOUNT = 5
AWS_BLOCKS_PATH_MARKER = "/blocks_tree/"


@mcg
@red_squad
@skipif_disconnected_cluster
@skipif_proxy_cluster
@skipif_aws_creds_are_missing
class TestBucketUpdatePlacement(MCGTest):
    """
    Test replacing the backingstore of a bucket that was created via S3, i.e. not
    through an OBC, so its placement is not controlled by a BucketClass

    """

    @tier2
    @polarion_id("OCS-8487")
    def test_replace_backingstore_of_s3_bucket(
        self,
        mcg_obj,
        cld_mgr,
        awscli_pod_session,
        test_directory_setup,
        s3_bucket_on_store_factory,
        backingstore_factory,
    ):
        """
        1. Create an S3 bucket on top of an AWS backingstore (bs1), using a dedicated
           account whose default resource is bs1
        2. Create another AWS backingstore (bs2)
        3. Upload objects to the bucket
        4. Update the bucket's placement from Spread over bs1 to Mirror over bs1 and bs2,
           wait for the mirroring and verify the objects exist in bs2's AWS target bucket
        5. Update the bucket's placement to Spread over bs2 only, and move the dedicated
           account's default resource to bs2
        6. Delete bs1 and verify that the deletion succeeds
        7. Verify the objects' integrity after the mirroring, after the placement change
           and after bs1 was deleted

        """
        origin_dir = test_directory_setup.origin_dir
        result_dir = test_directory_setup.result_dir

        # 1. Create an S3 bucket on top of an AWS backingstore
        res = s3_bucket_on_store_factory(uls_dict={"aws": [(1, None)]})
        bs1 = res["store"]
        bucket = res["bucket"]
        account_name = res["account_name"]
        assert get_nb_bucket_stores(mcg_obj, bucket.name) == [
            bs1.name
        ], f"Bucket {bucket.name} is not placed on {bs1.name}"

        # 2. Create another AWS backingstore
        bs2 = backingstore_factory("oc", {"aws": [(1, None)]})[0]

        # 3. Upload objects to the bucket
        write_random_test_objects_to_bucket(
            awscli_pod_session,
            bucket.name,
            origin_dir,
            amount=OBJ_AMOUNT,
            mcg_obj=mcg_obj,
        )
        self._wait_for_blocks_in_aws_target(cld_mgr, bs1)

        # 4. Update the placement to Mirror over bs1 and bs2 and wait for the mirroring
        mcg_obj.update_bucket_placement(bucket.name, "Mirror", [bs1.name, bs2.name])
        assert sorted(get_nb_bucket_stores(mcg_obj, bucket.name)) == sorted(
            [bs1.name, bs2.name]
        ), f"Bucket {bucket.name} is not placed on both {bs1.name} and {bs2.name}"
        mcg_obj.check_if_mirroring_is_done(bucket.name)
        self._wait_for_blocks_in_aws_target(cld_mgr, bs2)
        sync_object_directory(
            awscli_pod_session, f"s3://{bucket.name}", result_dir, mcg_obj
        )
        assert compare_directory(
            awscli_pod_session, origin_dir, result_dir, amount=OBJ_AMOUNT
        ), f"The objects in {bucket.name} do not match the original objects"

        # 5. Update the placement to Spread over bs2 only
        mcg_obj.update_bucket_placement(bucket.name, "Spread", [bs2.name])
        assert get_nb_bucket_stores(mcg_obj, bucket.name) == [
            bs2.name
        ], f"Bucket {bucket.name} is not placed only on {bs2.name}"
        # Move the account's default resource off bs1 as well - while bs1 is still an
        # account's default_resource, NooBaa refuses to delete it
        mcg_obj.exec_mcg_cmd(
            f"account update {account_name} --new_default_resource={bs2.name}"
        )
        # sync skips files that already exist locally - clear them to really download
        awscli_pod_session.exec_cmd_on_pod(f'sh -c "rm -rf {result_dir}/*"')
        sync_object_directory(
            awscli_pod_session, f"s3://{bucket.name}", result_dir, mcg_obj
        )
        assert compare_directory(
            awscli_pod_session, origin_dir, result_dir, amount=OBJ_AMOUNT
        ), f"The objects in {bucket.name} do not match the original objects"

        # 6. Delete bs1 - a single attempt, since the deletion is expected to succeed
        bs1.delete(retry=False)

        # 7. Verify the objects are still intact now that bs1 is gone
        # sync skips files that already exist locally - clear them to really download
        awscli_pod_session.exec_cmd_on_pod(f'sh -c "rm -rf {result_dir}/*"')
        sync_object_directory(
            awscli_pod_session, f"s3://{bucket.name}", result_dir, mcg_obj
        )
        assert compare_directory(
            awscli_pod_session, origin_dir, result_dir, amount=OBJ_AMOUNT
        ), f"The objects in {bucket.name} do not match the original objects"

    @staticmethod
    def _wait_for_blocks_in_aws_target(cld_mgr, backingstore, timeout=180, sleep=10):
        """
        Wait for the objects' NooBaa data blocks to appear in a backingstore's AWS
        target bucket, by reading the target bucket directly

        Args:
            cld_mgr (CloudManager): Cloud manager object
            backingstore (BackingStore): The backingstore whose target bucket is read
            timeout (int): Time in seconds to wait for the blocks
            sleep (int): Time in seconds to wait between reads of the target bucket

        """
        bucket = cld_mgr.aws_client.client.Bucket(backingstore.uls_name)

        def _has_enough_blocks():
            blocks = [
                obj.key
                for obj in bucket.objects.all()
                if AWS_BLOCKS_PATH_MARKER in obj.key
            ]
            logger.info(f"{backingstore.uls_name} holds {len(blocks)} data blocks")
            return len(blocks) >= OBJ_AMOUNT

        sampler = TimeoutSampler(timeout=timeout, sleep=sleep, func=_has_enough_blocks)
        assert sampler.wait_for_func_status(
            result=True
        ), f"The objects' data blocks did not reach {backingstore.uls_name}'s target bucket"
