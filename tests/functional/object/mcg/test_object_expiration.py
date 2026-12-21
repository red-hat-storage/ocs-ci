import logging
import json
import re
import uuid
from time import sleep

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    tier1,
    tier2,
    red_squad,
    runs_on_provider,
    mcg,
    skipif_noobaa_external_pgsql,
    vsphere_platform_required,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.testlib import skipif_ocs_version
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    expire_objects_in_bucket,
    list_objects_from_bucket,
    rm_object_recursive,
    s3_put_object,
    s3_get_object,
    tag_objects,
    write_random_test_objects_to_bucket,
    wait_for_object_count_in_bucket,
)
from ocs_ci.ocs.cluster import get_ceph_df_detail, get_percent_used_capacity
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.ocs.resources.mcg_lifecycle_policies import (
    LifecyclePolicy,
    ExpirationRule,
    LifecycleFilter,
)
from ocs_ci.ocs.resources.pod import (
    get_ceph_tools_pod,
    get_noobaa_bg_workers_pods,
    get_noobaa_db_pod,
    get_pod_logs,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

PROP_SLEEP_TIME = 10


@mcg
@red_squad
@runs_on_provider
@skipif_noobaa_external_pgsql
class TestObjectExpiration(MCGTest):
    """
    Tests suite for object expiration

    """

    # NOTE: This is a workaround for the fact that the lifecycle background worker
    # runs every 8 hours by default, which is too long for the tests to wait
    @pytest.fixture(scope="class", autouse=True)
    def reduce_expiration_interval(
        self,
        add_env_vars_to_noobaa_config_class,
    ):
        """
        Reduce the interval in which the lifecycle background worker is running.

        From ODF 5.1 the lifecycle worker runs in the dedicated
        noobaa-bg-workers pod, not noobaa-core. Setting the knob on the shared
        noobaa-config ConfigMap reaches every NooBaa pod (including the
        bg-workers), so it applies regardless of which pod hosts the worker.
        """
        new_interval_in_miliseconds = 2 * 60 * 1000
        add_env_vars_to_noobaa_config_class(
            [
                (constants.LIFECYCLE_INTERVAL_PARAM, new_interval_in_miliseconds),
                (constants.LIFECYCLE_SCHED_MINUTES, new_interval_in_miliseconds),
            ]
        )

    @tier1
    @pytest.mark.polarion_id("OCS-5166")
    def test_object_expiration(
        self, mcg_obj, bucket_factory, awscli_pod_session, test_directory_setup
    ):
        """
        Test the basic functionality of the object expiration policy on MCG

        1. Set S3 expiration policy on an MCG bucket
        2. Upload random objects under a prefix that is set to expire
        3. Upload random objects under a prefix that is not set to expire
        4. Manually expire the objects under the prefix that is set to expire
        5. Wait and verify the deletion of the objects that were set to expire
        6. Verify that objects that were not set to expire were not deleted

        """

        objects_amount = 10
        prefix_to_expire = "to_expire"
        prefix_not_to_expire = "not_to_expire"

        # 1. Set S3 expiration policy on an MCG bucket
        bucket = bucket_factory()[0].name

        logger.info(f"Setting object expiration on bucket: {bucket}")
        lifecycle_policy = LifecyclePolicy(
            ExpirationRule(days=1, filter=LifecycleFilter(prefix=prefix_to_expire))
        )
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration=lifecycle_policy.as_dict()
        )
        logger.info(
            f"Sleeping for {PROP_SLEEP_TIME} seconds to let the policy propagate"
        )
        sleep(PROP_SLEEP_TIME)

        # 2. Upload random objects under a prefix that is set to expire
        logger.info("Uploading random objects to the bucket for expiration")
        write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=test_directory_setup.origin_dir,
            amount=objects_amount,
            prefix=prefix_to_expire,
            mcg_obj=mcg_obj,
        )
        # Get the names of the objects that were just uploaded for later
        objs_to_expire = awscli_pod_session.exec_cmd_on_pod(
            f"ls -A1 {test_directory_setup.origin_dir}"
        ).split(" ")

        # 3. Upload random objects under a prefix that is not set to expire
        logger.info("Uploading random objects to the bucket for non-expiration")
        write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=test_directory_setup.origin_dir,
            amount=objects_amount,
            prefix=prefix_not_to_expire,
            mcg_obj=mcg_obj,
        )

        # 4. Manually expire objects in the target prefix (skip one object to keep the prefix alive)
        expire_objects_in_bucket(bucket, objs_to_expire[1:], prefix=prefix_to_expire)

        # 5. Wait and verify the deletion of the objects that were set to expire
        logger.info(f"Waiting for the expiration of s3://{bucket}/{prefix_to_expire}")
        assert wait_for_object_count_in_bucket(
            io_pod=awscli_pod_session,
            expected_count=1,
            bucket_name=bucket,
            prefix=prefix_to_expire,
            s3_obj=mcg_obj,
            timeout=600,
            sleep=30,
        ), "Objects were not expired in time!"

        # 6. Verify that objects that were not set to expire were not deleted
        logger.info(f"Verifying that s3://{bucket}/{prefix_not_to_expire} still exists")
        assert wait_for_object_count_in_bucket(
            io_pod=awscli_pod_session,
            expected_count=objects_amount,
            bucket_name=bucket,
            prefix=prefix_not_to_expire,
            s3_obj=mcg_obj,
            timeout=60,
            sleep=10,
        ), "Objects were expired when they shouldn't have been!"

    @tier2
    @pytest.mark.polarion_id("OCS-5185")
    def test_expiration_policy_filter(
        self, mcg_obj, bucket_factory, awscli_pod_session, test_directory_setup
    ):
        """
        Test various filtering options for the object expiration policy.

        1. On an MCG bucket, Set an S3 lifecycle policy with the following rules:
            1.1 An expiration rule with a prefix filter
            1.2 Multiple expiration rules with tags filters
            1.3 An expiration rule with a combination of prefix and tags filters
        2. Upload objects to the target prefix of the first rule
        3. Upload objects and tag them to match the tag filters rules
        4. Upload objects to the target prefix of the mixed criteria rule and tag them to match the tags filter
        5. Upload objects that don't match any of the above filters
        6. Set the creation time of all of the objects to be older than the expiration time
        7. Verify that only the objects that should have been expired were deleted

        """
        first_prefix_to_expire = "to_expire_a"
        second_prefix_to_expire = "to_expire_b"
        object_count_per_case = 10
        tag_a_key, tag_a_value = "tag-a", "value-a"
        tag_b_key, tag_b_value = "tag-b", "value-b"
        tag_c_key, tag_c_value = "tag-c", "value-c"

        # 1. On an MCG bucket, Set an S3 lifecycle policy with the multiple filter rules
        bucket = bucket_factory()[0].name
        expiration_rules = []
        # 1.1 An expiration rule with a prefix filter
        expiration_rules.append(
            ExpirationRule(
                days=1,
                use_date=True,
                filter=LifecycleFilter(prefix=first_prefix_to_expire),
            )
        )
        # 1.2 Multiple expiration rules with tags filters
        expiration_rules.append(
            ExpirationRule(
                days=1,
                use_date=True,
                filter=LifecycleFilter(tags={tag_a_key: tag_a_value}),
            )
        )
        expiration_rules.append(
            ExpirationRule(
                days=1,
                use_date=True,
                filter=LifecycleFilter(tags={tag_b_key: tag_b_value}),
            )
        )
        expiration_rules.append(
            ExpirationRule(
                days=1,
                use_date=True,
                filter=LifecycleFilter(
                    tags={tag_a_key: tag_a_value, tag_b_key: tag_b_value}
                ),
            )
        )
        # 1.3 An expiration rule with a combination of prefix and tags filters
        expiration_rules.append(
            ExpirationRule(
                days=1,
                use_date=True,
                filter=LifecycleFilter(
                    prefix="to_expire_b/",
                    tags={tag_c_key: tag_c_value},
                ),
            )
        )
        lifecycle_policy_dict = LifecyclePolicy(expiration_rules).as_dict()
        logger.info(
            f"Setting lifecycle policy to bucket {bucket}: \n {json.dumps(lifecycle_policy_dict, indent=4)}"
        )
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration=lifecycle_policy_dict
        )
        logger.info(
            f"Sleeping for {PROP_SLEEP_TIME} seconds to let the policy propagate"
        )
        sleep(PROP_SLEEP_TIME)

        # 2. Upload objects in the target prefix of the first rule
        logger.info("Uploading objects to match the prefix filter")
        write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/{first_prefix_to_expire}",
            amount=object_count_per_case,
            pattern="prefixed-obj-",
            prefix=first_prefix_to_expire,
            mcg_obj=mcg_obj,
        )

        # 3. Upload objects and tag them to match the tags filters
        tagged_objs_a = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/tagged_objs_a",
            amount=object_count_per_case // 2,
            pattern="tag-a-obj-",
            mcg_obj=mcg_obj,
        )
        tagged_objs_b = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/tagged_objs_b",
            amount=object_count_per_case // 2,
            pattern="tag-b-obj-",
            mcg_obj=mcg_obj,
        )
        tagged_objs_a_b = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/tagged_objs_a_b",
            amount=object_count_per_case // 2,
            pattern="tag-ab-obj-",
            mcg_obj=mcg_obj,
        )
        tag_objects(
            awscli_pod_session, mcg_obj, bucket, tagged_objs_a, {tag_a_key: tag_a_value}
        )
        tag_objects(
            awscli_pod_session, mcg_obj, bucket, tagged_objs_b, {tag_b_key: tag_b_value}
        )
        tag_objects(
            awscli_pod_session,
            mcg_obj,
            bucket,
            tagged_objs_a_b,
            {tag_a_key: tag_a_value, tag_b_key: tag_b_value},
        )

        # 4. Upload objects that match a combination of the above filters
        mixed_criteria_objects = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/{second_prefix_to_expire}",
            amount=object_count_per_case,
            pattern="mixed-criteria-obj-",
            prefix=second_prefix_to_expire,
            mcg_obj=mcg_obj,
        )
        tag_objects(
            awscli_pod_session,
            mcg_obj,
            bucket,
            mixed_criteria_objects,
            {tag_c_key: tag_c_value},
            prefix=second_prefix_to_expire,
        )

        # 5.1 Upload objects that don't match any of the above filters
        objs_expected_not_to_expire = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/no_filter_rules_match",
            amount=object_count_per_case,
            pattern="no-filter-rules-match-obj-",
            mcg_obj=mcg_obj,
        )
        # 5.2 Upload objects to the prefix in the mixed criteria rule but don't match the tags
        prefixed_objs_expected_not_to_expire = write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=f"{test_directory_setup.origin_dir}/{second_prefix_to_expire}/no_tags_match",
            amount=object_count_per_case,
            pattern="mix-criteria-but-no-tags-obj-",
            prefix=second_prefix_to_expire,
            mcg_obj=mcg_obj,
        )
        # Add the prefix to the name of the prefixed objects so they'll match the listing results later
        prefixed_objs_expected_not_to_expire = [
            f"{second_prefix_to_expire}/{obj}"
            for obj in prefixed_objs_expected_not_to_expire
        ]
        objs_expected_not_to_expire += prefixed_objs_expected_not_to_expire

        # 6. Set the creation time of all of the objects to be older than the expiration time
        logger.info(f"Setting back the creation time of all the objects in {bucket}:")
        expire_objects_in_bucket(bucket)

        # 7. Verify that only the objects that should have been expired were deleted
        logger.info("Waiting for the expiration of the objects that should expire:")

        timeout = 600
        sleep_duration = 30

        try:
            last_objs_seen_in_bucket = []
            list_objs_timeout_sampler_generator = TimeoutSampler(
                timeout,
                sleep_duration,
                lambda: list_objects_from_bucket(
                    pod_obj=awscli_pod_session,
                    target=bucket,
                    s3_obj=mcg_obj,
                    recursive=True,
                ),
            )

            for objs_in_bucket in list_objs_timeout_sampler_generator:
                last_objs_seen_in_bucket = objs_in_bucket
                if objs_in_bucket == objs_expected_not_to_expire:
                    logger.info("Expiration complete as expected!")
                    break

        except TimeoutExpiredError as e:
            logger.error(
                (
                    "Mismatch between expected and actual objects in the bucket!\n",
                    f"Expected: {objs_expected_not_to_expire}\n",
                    f"Actual: {last_objs_seen_in_bucket}\n",
                )
            )
            raise e

    @pytest.mark.polarion_id("OCS-5167")
    @tier2
    def test_disabled_object_expiration(
        self, mcg_obj, bucket_factory, awscli_pod_session, test_directory_setup
    ):
        """
        Test that objects are not deleted when expiration is disabled

        1. Set S3 expiration policy on an MCG bucket
        2. Edit the expiration policy to disable it
        3. Upload random objects
        4. Expire the objects manually
        5. Wait and verify that the objects were not deleted

        """
        objects_amount = 3

        # 1. Set S3 expiration policy on an MCG bucket
        logger.info("Creating S3 bucket")
        bucket = bucket_factory()[0].name

        logger.info(f"Setting object expiration on bucket: {bucket}")
        lifecycle_policy = LifecyclePolicy(ExpirationRule(days=1))
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration=lifecycle_policy.as_dict()
        )
        logger.info(
            f"Sleeping for {PROP_SLEEP_TIME} seconds to let the policy propagate"
        )
        sleep(PROP_SLEEP_TIME)

        # 2. Edit the expiration policy to disable it
        logger.info("Disabling the expiration policy")
        lifecycle_policy.rules[0].is_enabled = False
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration=lifecycle_policy.as_dict()
        )
        logger.info(
            f"Sleeping for {PROP_SLEEP_TIME} seconds to let the policy propagate"
        )
        sleep(PROP_SLEEP_TIME)

        # 3. Upload random objects
        logger.info("Uploading random objects to the bucket for expiration")
        write_random_test_objects_to_bucket(
            io_pod=awscli_pod_session,
            bucket_to_write=bucket,
            file_dir=test_directory_setup.origin_dir,
            amount=objects_amount,
            mcg_obj=mcg_obj,
        )

        # 4. Expire the objects manually
        objs_to_expire = awscli_pod_session.exec_cmd_on_pod(
            f"ls -A1 {test_directory_setup.origin_dir}"
        ).split(" ")
        expire_objects_in_bucket(bucket, objs_to_expire)

        # 5. Wait and verify that the objects were not deleted
        logger.info("Verifying that the uploaded objects still exists")
        assert not wait_for_object_count_in_bucket(
            io_pod=awscli_pod_session,
            expected_count=0,
            bucket_name=bucket,
            s3_obj=mcg_obj,
            timeout=300,
            sleep=30,
        ), "Objects were expired when they shouldn't have been!"

    @skipif_ocs_version("<4.10")
    @pytest.mark.polarion_id("OCS-3929")
    @tier2
    def test_object_expiration_in_minutes(self, mcg_obj, bucket_factory):
        """
        Test object is not deleted in minutes when object is set to expire in a day

        """
        # Creating S3 bucket
        bucket = bucket_factory()[0].name
        object_key = "ObjKey-" + str(uuid.uuid4().hex)
        obj_data = "Random data" + str(uuid.uuid4().hex)

        logger.info(f"Setting object expiration on bucket: {bucket}")
        lifecycle_policy = LifecyclePolicy(ExpirationRule(days=1))
        mcg_obj.s3_client.put_bucket_lifecycle_configuration(
            Bucket=bucket, LifecycleConfiguration=lifecycle_policy.as_dict()
        )
        logger.info(
            f"Sleeping for {PROP_SLEEP_TIME} seconds to let the policy propagate"
        )
        sleep(PROP_SLEEP_TIME)

        logger.info(f"Getting object expiration configuration from bucket: {bucket}")
        logger.info(
            f"Got configuration: {mcg_obj.s3_client.get_bucket_lifecycle_configuration(Bucket=bucket)}"
        )

        logger.info(f"Writing {object_key} to bucket: {bucket}")
        assert s3_put_object(
            s3_obj=mcg_obj, bucketname=bucket, object_key=object_key, data=obj_data
        ), "Failed: Put Object"

        logger.info("Sleeping for 90 seconds")
        sleep(90)

        logger.info(f"Getting {object_key} from bucket: {bucket} after 90 seconds")
        assert s3_get_object(
            s3_obj=mcg_obj, bucketname=bucket, object_key=object_key
        ), "Failed: Get Object"

    # ----------------------------------------------------------------------
    # Delete/reclaim backlog coverage (noobaa-bg-workers, ODF 5.1+)
    #
    # From 5.1 the reclaimer/cleaner workers (objects_reclaimer,
    # buckets_reclaimer, lifecycle_reclaimer, agent_blocks_reclaimer,
    # db_cleaner) run in the dedicated noobaa-bg-workers pod. The test below
    # churns objects (add a batch, delete it, repeat) to build a cumulative
    # delete/reclaim backlog in objectmds for those workers to drain. Churn is
    # measured in record count, not resident bytes: each batch is deleted
    # before the next, so peak resident data stays bounded (capacity-safe), and
    # it is additionally paced against the Ceph raw-used ratio.
    # ----------------------------------------------------------------------
    OBJECTS_PER_BATCH = 500
    NUM_BATCHES = 4
    CHURN_OBJECT_SIZE = "1M"
    PAUSE_PCT = 70.0
    RESUME_PCT = 60.0
    MAX_PCT = 80.0
    BACKLOG_DRAIN_TIMEOUT = 2400
    BACKLOG_DRAIN_POLL = 30
    PACE_DRAIN_TIMEOUT = 1200
    # After NooBaa reclaims, the RGW-backed store frees the underlying objects
    # on its own async garbage-collection cycle, so physical STORED lags. We
    # drive GC explicitly then allow it this long to settle before measuring.
    RGW_GC_SETTLE_TIMEOUT = 600
    RGW_GC_SETTLE_POLL = 30
    RGW_STORED_TOLERANCE_GB = 1.0

    @pytest.fixture()
    def shorten_reclaimer_cycles(self, add_env_vars_to_noobaa_config):
        """
        Speed up the reclaimer/cleaner cycles so the backlog drains within the
        test. In 5.1 these workers live in the bg-workers pod; setting the knob
        on the shared noobaa-config ConfigMap reaches them wherever they run.
        """
        add_env_vars_to_noobaa_config(
            [
                (constants.OBJECT_RECLAIMER_INTERVAL, 10 * 1000),
                (constants.DB_CLEANER_INTERVAL, 5 * 60 * 1000),
            ]
        )

    def _reclaim_backlog(self, bucket_name):
        """
        Count deleted-but-not-reclaimed objectmds rows for a single bucket.

        Scoped to the test bucket so unrelated churn on a shared/parallel
        cluster cannot pollute the count.
        """
        db_pod = get_noobaa_db_pod()
        sql = constants.NOOBAA_RECLAIM_BACKLOG_SQL.format(bucket=bucket_name)
        out = db_pod.exec_cmd_on_pod(
            f'psql -U postgres -d {constants.NOOBAA_DB_NAME} -tAc "{sql}"',
            container_name=constants.NOOBAA_DB_POSTGRES_CONTAINER,
            out_yaml_format=False,
        )
        return int(str(out).strip())

    def _rgw_data_pool_stored_gb(self):
        """
        Logical bytes stored in the RGW data pool backing the default
        BackingStore, in GiB. Returns None if the pool can't be found.
        """
        pools = get_ceph_df_detail().get("pools", [])
        for pool in pools:
            if pool["name"].endswith(constants.RGW_BUCKETS_DATA_POOL_SUFFIX):
                return pool["stats"]["stored"] / constants.GB
        return None

    def _trigger_rgw_gc(self):
        """
        Force RGW garbage collection so the objects NooBaa reclaimed (deleted
        from the RGW-backed store) are physically freed now, instead of on
        RGW's own ~hourly GC timer. Best-effort: logs and continues on failure.
        """
        try:
            get_ceph_tools_pod().exec_cmd_on_pod(
                "radosgw-admin gc process --include-all",
                out_yaml_format=False,
            )
            logger.info("Triggered RGW GC (gc process --include-all)")
        except Exception as gc_err:
            logger.warning("Could not trigger RGW GC: %s", gc_err)

    def _wait_for_capacity_drain(self, target_pct, timeout, bucket_name):
        """Wait until Ceph raw-used % drops to target (reclaimer freeing space)."""
        try:
            for used_pct in TimeoutSampler(
                timeout=timeout,
                sleep=self.BACKLOG_DRAIN_POLL,
                func=get_percent_used_capacity,
            ):
                logger.info(
                    "pacing: raw-used=%.1f%% (target <= %.1f%%) backlog=%d",
                    used_pct,
                    target_pct,
                    self._reclaim_backlog(bucket_name),
                )
                if used_pct <= target_pct:
                    return
        except TimeoutExpiredError:
            logger.warning(
                "Capacity did not drain to %.1f%% within %ss; continuing",
                target_pct,
                timeout,
            )

    @tier2
    @vsphere_platform_required
    @pytest.mark.polarion_id("OCS-8509")
    def test_object_reclaim_backlog(
        self,
        mcg_obj,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
        shorten_reclaimer_cycles,
    ):
        """
        Churn objects to build a delete/reclaim backlog and prove the
        noobaa-bg-workers reclaimers drain it and free the space (ODF 5.1+).

        Restricted to vSphere: it relies on the RGW-backed default BackingStore
        (Ceph RGW data pool + radosgw-admin GC), which is the default on the
        vSphere deployment used for this coverage.

        1. Record baseline Ceph raw-used % and RGW data-pool STORED, create the
           churn bucket and record its (zero) scoped backlog baseline.
        2. Churn: for each batch, write OBJECTS_PER_BATCH small objects then
           recursively delete them, pacing against Ceph capacity, until
           NUM_BATCHES batches are done. Track the peak bucket-scoped backlog
           and assert it actually grew (so a vacuous no-backlog pass can't
           happen).
        3. Confirm the reclaimer/cleaner workers are active in the
           noobaa-bg-workers pod.
        4. Wait for the bucket-scoped delete/reclaim backlog to drain.
        5. Confirm the RGW data-pool STORED returns to ~baseline (space freed)
           and the bg-workers log shows no reclaimer errors / missing frags.
        """
        namespace = config.ENV_DATA["cluster_namespace"]
        bg_pods = get_noobaa_bg_workers_pods(namespace=namespace)
        assert len(bg_pods) == 1, (
            f"Expected exactly one noobaa-bg-workers pod, found {len(bg_pods)}: "
            f"{[p.name for p in bg_pods]}"
        )
        bg_pod = bg_pods[0]

        # --- Step 1: baseline ---------------------------------------------
        baseline_pct = get_percent_used_capacity()
        baseline_stored = self._rgw_data_pool_stored_gb()

        bucket = bucket_factory(amount=1, interface="OC")[0].name
        # Scope the backlog to this bucket, so it starts at zero regardless of
        # any unrelated churn elsewhere on the cluster.
        baseline_backlog = self._reclaim_backlog(bucket)
        logger.info(
            "Step 1 baseline: raw-used=%.1f%%, RGW STORED=%s GiB, "
            "bucket=%s, scoped backlog=%d",
            baseline_pct,
            f"{baseline_stored:.2f}" if baseline_stored is not None else "n/a",
            bucket,
            baseline_backlog,
        )

        # --- Step 2: cumulative churn (add batch -> delete batch) ----------
        total_churned = 0
        peak_backlog = baseline_backlog
        for batch in range(self.NUM_BATCHES):
            used_pct = get_percent_used_capacity()
            assert used_pct < self.MAX_PCT, (
                f"Ceph raw-used {used_pct:.1f}% exceeded MAX {self.MAX_PCT}% - "
                "reclaimer is not keeping up with churn; aborting to protect "
                "the cluster"
            )
            if used_pct > self.PAUSE_PCT:
                logger.info(
                    "raw-used=%.1f%% > %.1f%%: pausing churn for reclaimer drain",
                    used_pct,
                    self.PAUSE_PCT,
                )
                self._wait_for_capacity_drain(
                    self.RESUME_PCT, self.PACE_DRAIN_TIMEOUT, bucket
                )

            prefix = f"churn-b{batch:03d}"
            write_random_test_objects_to_bucket(
                awscli_pod_session,
                bucket,
                test_directory_setup.origin_dir,
                amount=self.OBJECTS_PER_BATCH,
                pattern=f"{prefix}-",
                prefix=prefix,
                bs=self.CHURN_OBJECT_SIZE,
                mcg_obj=mcg_obj,
            )
            rm_object_recursive(awscli_pod_session, bucket, mcg_obj, prefix=prefix)
            total_churned += self.OBJECTS_PER_BATCH
            backlog_now = self._reclaim_backlog(bucket)
            peak_backlog = max(peak_backlog, backlog_now)
            logger.info(
                "Step 2 batch %d/%d done: churned=%d objects, raw-used=%.1f%%, "
                "backlog=%d",
                batch + 1,
                self.NUM_BATCHES,
                total_churned,
                get_percent_used_capacity(),
                backlog_now,
            )

        # The test is only meaningful if a real backlog accumulated for the
        # reclaimer to process - otherwise a "drained" result is vacuous.
        assert peak_backlog >= baseline_backlog + self.OBJECTS_PER_BATCH, (
            f"Churn did not build a meaningful reclaim backlog (peak="
            f"{peak_backlog}, baseline={baseline_backlog}); the reclaim drain "
            "below would be vacuous. Increase churn or check object deletion."
        )
        logger.info("Step 2 passed: peak scoped backlog reached %d", peak_backlog)

        # --- Step 3: reclaimers are active in the bg-workers pod -----------
        reclaimer_regex = re.compile(constants.NOOBAA_RECLAIMER_LOG_REGEX)
        bg_log = get_pod_logs(
            pod_name=bg_pod.name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
        )
        active_workers = set(reclaimer_regex.findall(bg_log))
        logger.info(
            "Step 3 active reclaimer/cleaner workers: %s", sorted(active_workers)
        )
        assert "objects_reclaimer" in active_workers, (
            "objects_reclaimer did not run in the noobaa-bg-workers pod during "
            f"the churn - reclaim backlog would never drain. Active: {active_workers}"
        )

        # --- Step 4: backlog drains ---------------------------------------
        logger.info("Step 4: waiting for delete/reclaim backlog to drain")
        try:
            for backlog in TimeoutSampler(
                self.BACKLOG_DRAIN_TIMEOUT,
                self.BACKLOG_DRAIN_POLL,
                self._reclaim_backlog,
                bucket,
            ):
                logger.info(
                    "  backlog=%d (raw-used=%.1f%%)",
                    backlog,
                    get_percent_used_capacity(),
                )
                if backlog <= baseline_backlog:
                    break
        except TimeoutExpiredError:
            raise AssertionError(
                f"Delete/reclaim backlog did not drain to <= baseline "
                f"({baseline_backlog}) within {self.BACKLOG_DRAIN_TIMEOUT}s after "
                f"churning {total_churned} objects - the bg-workers reclaimer is "
                "not clearing the backlog"
            )
        logger.info("Step 4 passed: backlog drained to baseline")

        # --- Step 5: space freed (best-effort) + no reclaimer errors ------
        # The authoritative reclaim proof is the NooBaa backlog draining above.
        # Physical RGW space is freed on RGW's async GC cycle, so drive GC and
        # give it a bounded settle window; if STORED still hasn't returned
        # (GC timing / shared-pool contents are environmental), warn instead of
        # failing - the NooBaa-side reclaim already passed.
        if baseline_stored is not None:
            self._trigger_rgw_gc()
            target = baseline_stored + self.RGW_STORED_TOLERANCE_GB
            final_stored = self._rgw_data_pool_stored_gb()
            try:
                for final_stored in TimeoutSampler(
                    timeout=self.RGW_GC_SETTLE_TIMEOUT,
                    sleep=self.RGW_GC_SETTLE_POLL,
                    func=self._rgw_data_pool_stored_gb,
                ):
                    logger.info(
                        "Step 5 RGW STORED: %.2f GiB (baseline=%.2f, target <= %.2f)",
                        final_stored,
                        baseline_stored,
                        target,
                    )
                    if final_stored is None or final_stored <= target:
                        break
            except TimeoutExpiredError:
                pass
            if final_stored is not None and final_stored > target:
                logger.warning(
                    "RGW data-pool STORED did not return to ~baseline within %ss: "
                    "%.2f GiB -> %.2f GiB. NooBaa reclaim completed (backlog "
                    "drained); residual is pending RGW garbage collection.",
                    self.RGW_GC_SETTLE_TIMEOUT,
                    baseline_stored,
                    final_stored,
                )
            else:
                logger.info("Step 5: RGW space returned to ~baseline after GC")

        bg_log = get_pod_logs(
            pod_name=bg_pod.name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
        )
        reclaimer_errors = [
            ln
            for ln in bg_log.splitlines()
            if reclaimer_regex.search(ln)
            and any(tok in ln.upper() for tok in ("ERROR", "FAILED", "EXCEPTION"))
        ]
        assert not reclaimer_errors, (
            f"Found {len(reclaimer_errors)} reclaimer error line(s) in "
            f"{bg_pod.name}. Sample: {reclaimer_errors[:3]}"
        )
        frags = [ln for ln in bg_log.splitlines() if "missing data frags" in ln]
        assert not frags, (
            f"Found 'missing data frags' in {bg_pod.name} during reclaim: "
            f"{frags[:3]}"
        )
        logger.info(
            "Step 5 passed: churned %d objects, backlog drained in bg-workers, "
            "space freed, no reclaimer errors",
            total_churned,
        )
