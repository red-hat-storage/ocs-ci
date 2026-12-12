import logging

from ocs_ci.framework.pytest_customization.marks import (
    jira,
    mcg,
    red_squad,
    skipif_aws_creds_are_missing,
    skipif_disconnected_cluster,
    skipif_ocs_version,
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
from ocs_ci.ocs.exceptions import CommandFailed
from ocs_ci.utility.retry import retry

logger = logging.getLogger(__name__)

OBJ_AMOUNT = 5
AWS_BLOCKS_PATH_MARKER = "/blocks_tree/"


@mcg
@red_squad
@skipif_ocs_version("<5.1")
@skipif_disconnected_cluster
@skipif_proxy_cluster
@skipif_aws_creds_are_missing
class TestBucketUpdatePlacement(MCGTest):
    """
    Test replacing the backingstore of a bucket that was created via S3, i.e. not
    through an OBC, so its placement is not controlled by a BucketClass

    """

    @tier2
    @jira("DFBUGS-6233")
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
        assert not self._count_blocks_in_aws_target(
            cld_mgr, bs2
        ), f"The target bucket of {bs2.name} is not empty before any placement change"

        # 3. Upload objects to the bucket
        write_random_test_objects_to_bucket(
            awscli_pod_session,
            bucket.name,
            origin_dir,
            amount=OBJ_AMOUNT,
            mcg_obj=mcg_obj,
        )
        assert (
            self._count_blocks_in_aws_target(cld_mgr, bs1) >= OBJ_AMOUNT
        ), f"The objects were not written to the target bucket of {bs1.name}"

        # 4. Update the placement to Mirror over bs1 and bs2 and wait for the mirroring
        mcg_obj.update_bucket_placement(bucket.name, "Mirror", [bs1.name, bs2.name])
        assert sorted(get_nb_bucket_stores(mcg_obj, bucket.name)) == sorted(
            [bs1.name, bs2.name]
        ), f"Bucket {bucket.name} is not placed on both {bs1.name} and {bs2.name}"
        mcg_obj.check_if_mirroring_is_done(bucket.name)
        assert (
            self._count_blocks_in_aws_target(cld_mgr, bs2) >= OBJ_AMOUNT
        ), f"The objects were not mirrored to the target bucket of {bs2.name}"
        self._verify_objects_integrity(
            mcg_obj, awscli_pod_session, bucket.name, origin_dir, result_dir
        )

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
        self._verify_objects_integrity(
            mcg_obj, awscli_pod_session, bucket.name, origin_dir, result_dir
        )

        # 6. Delete bs1 - a single attempt, since the deletion is expected to succeed
        bs1.delete(retry=False)

        # 7. Verify the objects are still intact now that bs1 is gone
        self._verify_objects_integrity(
            mcg_obj, awscli_pod_session, bucket.name, origin_dir, result_dir
        )

    @staticmethod
    def _count_blocks_in_aws_target(cld_mgr, backingstore):
        """
        Count the NooBaa data blocks stored in a backingstore's AWS target bucket,
        by reading the target bucket directly

        Args:
            cld_mgr (CloudManager): Cloud manager object
            backingstore (BackingStore): The backingstore whose target bucket is read

        Returns:
            int: The number of data blocks in the target bucket

        """
        bucket = cld_mgr.aws_client.client.Bucket(backingstore.uls_name)
        blocks = [
            obj.key for obj in bucket.objects.all() if AWS_BLOCKS_PATH_MARKER in obj.key
        ]
        logger.info(f"{backingstore.uls_name} holds {len(blocks)} data blocks")
        return len(blocks)

    @staticmethod
    def _verify_objects_integrity(
        mcg_obj, awscli_pod, bucket_name, origin_dir, result_dir
    ):
        """
        Download all of the bucket's objects and compare their checksums to the originals

        Args:
            mcg_obj (MCG): MCG object
            awscli_pod (Pod): A pod running the AWS CLI tools
            bucket_name (str): Name of the bucket to download from
            origin_dir (str): Directory in the pod that holds the original objects
            result_dir (str): Directory in the pod to download the objects to

        """
        awscli_pod.exec_cmd_on_pod(f'sh -c "rm -rf {result_dir}/*"')
        retry(CommandFailed, tries=3, delay=10)(sync_object_directory)(
            awscli_pod, f"s3://{bucket_name}", result_dir, mcg_obj
        )
        assert compare_directory(
            awscli_pod, origin_dir, result_dir, amount=OBJ_AMOUNT
        ), f"The objects in {bucket_name} do not match the original objects"
