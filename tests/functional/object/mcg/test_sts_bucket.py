import logging

import pytest

from ocs_ci.framework.pytest_customization.marks import (
    tier1,
    tier2,
    tier3,
    sts_deployment_required,
    aws_platform_required,
    azure_platform_required,
    gcp_platform_required,
    red_squad,
    mcg,
    polarion_id,
)
from ocs_ci.ocs.bucket_utils import (
    write_random_test_objects_to_bucket,
    s3_delete_objects,
    s3_list_objects_v2,
    sync_object_directory,
    compare_directory,
    check_if_objects_expired,
)

logger = logging.getLogger(__name__)


@mcg
@red_squad
@sts_deployment_required
class TestSTSBucket:
    @pytest.mark.parametrize(
        argnames=["bucketclass"],
        argvalues=[
            pytest.param(
                *[
                    {
                        "interface": "CLI",
                        "backingstore_dict": {"aws-sts": [(1, "eu-central-1")]},
                    },
                ],
                marks=[tier2, aws_platform_required, polarion_id("OCS-5610")],
            ),
            pytest.param(
                *[
                    {
                        "interface": "CLI",
                        "backingstore_dict": {"azure-sts": [(1, None)]},
                    },
                ],
                marks=[tier1, azure_platform_required, polarion_id("OCS-7949")],
            ),
            pytest.param(
                *[
                    {
                        "interface": "OC",
                        "backingstore_dict": {"gcp-sts": [(1, None)]},
                    },
                ],
                marks=[tier1, gcp_platform_required, polarion_id("OCS-8216")],
            ),
            pytest.param(
                *[
                    {
                        "interface": "CLI",
                        "backingstore_dict": {"gcp-sts": [(1, None)]},
                    },
                ],
                marks=[tier1, gcp_platform_required, polarion_id("OCS-8416")],
            ),
            pytest.param(
                *[
                    {
                        "interface": "CLI",
                        "namespace_policy_dict": {
                            "type": "Single",
                            "namespacestore_dict": {"azure-sts": [(1, None)]},
                        },
                    },
                ],
                marks=[tier1, azure_platform_required, polarion_id("OCS-7950")],
            ),
            pytest.param(
                *[None],
                marks=[tier1, polarion_id("OCS-5609")],
            ),
        ],
        ids=[
            "AWS-STS-BS-CLI",
            "AZURE-STS-BS-CLI",
            "GCP-STS-BS-OC",
            "GCP-STS-BS-CLI",
            "AZURE-STS-NSS-CLI",
            "STS-DEFAULT",
        ],
    )
    def test_sts_bucket_ops(
        self,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
        mcg_obj_session,
        bucketclass,
    ):
        """
        Test full object round trip verification
        on an STS-backed bucket (AWS STS, Azure STS, or GCP STS)

        1. Create a backingstore, bucketclass, and OBC
        2. Upload 5 randomly generated objects to the bucket
        3. Download all objects from the bucket to a separate directory
        4. Compare the downloaded objects against the originals
        5. Delete all objects from the bucket
        6. Verify the bucket is empty
        """

        # 1. Create a backingstore, bucketclass, and OBC
        bucketname = bucket_factory(bucketclass=bucketclass)[0].name

        # 2. Upload 5 randomly generated objects to the bucket
        obj_list = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucketname,
            file_dir=test_directory_setup.origin_dir,
            amount=5,
            pattern="Random-Obj",
            mcg_obj=mcg_obj_session,
        )
        logger.info(f"Uploaded {obj_list} to bucket {bucketname}")

        # 3. Download all objects from the bucket
        sync_object_directory(
            podobj=awscli_pod_session,
            src=f"s3://{bucketname}",
            target=test_directory_setup.result_dir,
            s3_obj=mcg_obj_session,
        )
        logger.info(
            f"Objects are downloaded to the dir {test_directory_setup.result_dir}"
        )

        # 4. Compare downloaded objects against originals
        compare_directory(
            awscli_pod=awscli_pod_session,
            original_dir=test_directory_setup.origin_dir,
            result_dir=test_directory_setup.result_dir,
            amount=5,
            pattern="Random-Obj",
        )

        # 5. Delete all objects from the bucket
        s3_delete_objects(
            mcg_obj_session,
            bucketname=bucketname,
            object_keys=[{"Key": f"{obj}"} for obj in obj_list],
        )

        # 6. Verify the bucket is empty
        assert check_if_objects_expired(
            mcg_obj=mcg_obj_session,
            bucket_name=bucketname,
        ), "Objects are not deleted"
        logger.info("Objects are deleted successfully from the bucket")

    @pytest.mark.parametrize(
        argnames=["platform", "region"],
        argvalues=[
            pytest.param(
                "aws-sts",
                "eu-central-1",
                marks=[tier3, aws_platform_required, polarion_id("OCS-8039")],
            ),
            pytest.param(
                "azure-sts",
                None,
                marks=[tier3, azure_platform_required, polarion_id("OCS-8038")],
            ),
        ],
        ids=["AWS-STS", "AZURE-STS"],
    )
    def test_scale_sts_stores(
        self,
        backingstore_factory,
        namespace_store_factory,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
        mcg_obj_session,
        platform,
        region,
    ):
        """
        1. Create 3 STS backingstores via CLI
        2. Create 3 STS namespacestores via CLI
        3. Create a bucketclass and OBC for each backingstore and namespacestore
        4. Upload objects to all buckets, download, and verify data integrity
        """
        # 1. Create 3 STS backingstores via CLI
        logger.test_step(f"Create 3 {platform} backingstores via CLI")
        backingstores = backingstore_factory("cli", {platform: [(3, region)]})

        # 2. Create 3 STS namespacestores via CLI
        logger.test_step(f"Create 3 {platform} namespacestores via CLI")
        namespacestores = namespace_store_factory("cli", {platform: [(3, region)]})

        # 3. Create a bucketclass and OBC for each store
        logger.test_step(
            "Create a bucketclass and OBC for each backingstore and namespacestore"
        )
        bucketclass_dicts = [
            {
                "interface": "CLI",
                "backingstores": [bs],
            }
            for bs in backingstores
        ] + [
            {
                "interface": "CLI",
                "namespace_policy_dict": {
                    "type": "Single",
                    "namespacestores": [nss],
                },
            }
            for nss in namespacestores
        ]
        bucketnames = [
            bucket_factory(bucketclass=bc)[0].name for bc in bucketclass_dicts
        ]
        logger.info(f"Created buckets: {bucketnames}")

        # 4. Upload, download, and verify data integrity on each bucket
        logger.test_step("Upload, download, and verify data integrity on each bucket")
        for bucketname in bucketnames:
            awscli_pod_session.exec_cmd_on_pod(
                f"rm -rf '{test_directory_setup.origin_dir}'"
                f" '{test_directory_setup.result_dir}'"
            )

            obj_list = write_random_test_objects_to_bucket(
                io_pod=awscli_pod_session,
                bucket_to_write=bucketname,
                file_dir=test_directory_setup.origin_dir,
                amount=5,
                pattern="Random-Obj",
                mcg_obj=mcg_obj_session,
            )

            sync_object_directory(
                podobj=awscli_pod_session,
                src=f"s3://{bucketname}",
                target=test_directory_setup.result_dir,
                s3_obj=mcg_obj_session,
            )

            assert compare_directory(
                awscli_pod=awscli_pod_session,
                original_dir=test_directory_setup.origin_dir,
                result_dir=test_directory_setup.result_dir,
                amount=5,
                pattern="Random-Obj",
            ), f"Data integrity check failed for bucket {bucketname}"

            s3_delete_objects(
                mcg_obj_session,
                bucketname=bucketname,
                object_keys=[{"Key": f"{obj}"} for obj in obj_list],
            )

            remaining = s3_list_objects_v2(
                s3_obj=mcg_obj_session, bucketname=bucketname
            )
            logger.assertion(
                f"Bucket emptied after delete: bucket='{bucketname}', "
                f"remaining_objects={remaining.get('KeyCount', 0)}"
            )
            assert (
                remaining.get("KeyCount", 0) == 0
            ), f"Bucket {bucketname} still has objects after deletion"
            logger.info(f"IO round-trip verified for bucket {bucketname}")

    @pytest.mark.parametrize(
        argnames=["sts_platform", "std_platform", "region", "interface"],
        argvalues=[
            pytest.param(
                "aws-sts",
                "aws",
                None,
                "CLI",
                marks=[tier2, aws_platform_required, polarion_id("OCS-8213")],
            ),
            pytest.param(
                "azure-sts",
                "azure",
                None,
                "CLI",
                marks=[
                    tier2,
                    azure_platform_required,
                    polarion_id("OCS-8214"),
                ],
            ),
            pytest.param(
                "gcp-sts",
                "gcp",
                None,
                "OC",
                marks=[tier2, gcp_platform_required, polarion_id("OCS-8215")],
            ),
        ],
        ids=["AWS", "AZURE", "GCP"],
    )
    def test_multiple_sts_and_standard_backingstores(
        self,
        backingstore_factory,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
        mcg_obj_session,
        sts_platform,
        std_platform,
        region,
        interface,
    ):
        """
        Test that multiple STS backingstores and a mixed combination
        of standard + STS backingstores can coexist on the same cluster.

        1. Create 3 STS backingstores
        2. Create 1 standard (non-STS) backingstore
        3. Create a bucketclass and OBC for each backingstore
        4. Upload, download, and verify data integrity on each bucket
        """

        # 1. Create 3 STS backingstores
        logger.test_step(f"Create 3 {sts_platform} backingstores via {interface}")
        sts_backingstores = backingstore_factory(
            interface, {sts_platform: [(3, region)]}
        )

        # 2. Create 1 standard (non-STS) backingstore
        logger.test_step(
            f"Create 1 standard {std_platform} backingstore via {interface}"
        )
        std_backingstores = backingstore_factory(
            interface, {std_platform: [(1, region)]}
        )

        all_backingstores = sts_backingstores + std_backingstores

        # 3. Create a bucketclass and OBC for each backingstore
        logger.test_step("Create a bucketclass and OBC for each backingstore")
        bucketclass_dicts = [
            {"interface": interface, "backingstores": [bs]} for bs in all_backingstores
        ]
        bucketnames = [
            bucket_factory(bucketclass=bc)[0].name for bc in bucketclass_dicts
        ]
        logger.info(f"Created buckets: {bucketnames}")

        # 4. Upload, download, and verify data integrity on each bucket
        logger.test_step("Upload, download, and verify data integrity on each bucket")
        for bucketname in bucketnames:
            awscli_pod_session.exec_cmd_on_pod(
                f"rm -rf '{test_directory_setup.origin_dir}'"
                f" '{test_directory_setup.result_dir}'"
            )

            obj_list = write_random_test_objects_to_bucket(
                io_pod=awscli_pod_session,
                bucket_to_write=bucketname,
                file_dir=test_directory_setup.origin_dir,
                amount=5,
                pattern="Random-Obj",
                mcg_obj=mcg_obj_session,
            )

            sync_object_directory(
                podobj=awscli_pod_session,
                src=f"s3://{bucketname}",
                target=test_directory_setup.result_dir,
                s3_obj=mcg_obj_session,
            )

            assert compare_directory(
                awscli_pod=awscli_pod_session,
                original_dir=test_directory_setup.origin_dir,
                result_dir=test_directory_setup.result_dir,
                amount=5,
                pattern="Random-Obj",
            ), f"Data integrity check failed for bucket {bucketname}"

            s3_delete_objects(
                mcg_obj_session,
                bucketname=bucketname,
                object_keys=[{"Key": f"{obj}"} for obj in obj_list],
            )

            remaining = s3_list_objects_v2(
                s3_obj=mcg_obj_session, bucketname=bucketname
            )
            logger.assertion(
                f"Bucket emptied after delete: bucket='{bucketname}', "
                f"remaining_objects={remaining.get('KeyCount', 0)}"
            )
            assert (
                remaining.get("KeyCount", 0) == 0
            ), f"Bucket {bucketname} still has objects after deletion"
            logger.info(f"IO round-trip verified for bucket {bucketname}")
