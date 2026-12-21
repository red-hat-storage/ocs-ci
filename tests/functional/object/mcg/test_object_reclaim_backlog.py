import logging
import re

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    tier2,
    red_squad,
    runs_on_provider,
    mcg,
    skipif_noobaa_external_pgsql,
    vsphere_platform_required,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    rm_object_recursive,
    write_random_test_objects_to_bucket,
)
from ocs_ci.ocs.cluster import get_percent_used_capacity
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.ocs.resources.pod import (
    get_noobaa_bg_workers_pods,
    get_noobaa_db_pod,
    get_pod_logs,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)

# Runtime log module names for the reclaimer/cleaner background workers. From
# ODF 5.1 these run in the noobaa-bg-workers pod, not noobaa-core.
NOOBAA_RECLAIMER_RUNTIME_WORKERS = (
    "objects_reclaimer",
    "buckets_reclaimer",
    "lifecycle_reclaimer",
    "agent_blocks_reclaimer",
    "db_cleaner",
)
NOOBAA_RECLAIMER_LOG_REGEX = (
    r"core\.server\.bg_services\.("
    + "|".join(NOOBAA_RECLAIMER_RUNTIME_WORKERS)
    + r")::"
)
# Counts deleted-but-not-reclaimed objectmds rows for a single bucket.
NOOBAA_RECLAIM_BACKLOG_SQL = (
    "SELECT count(*) FROM objectmds "
    "WHERE data ? 'deleted' AND NOT (data ? 'reclaimed') "
    "AND data->>'bucket' = "
    "(SELECT _id FROM buckets WHERE data->>'name' = '{bucket}' LIMIT 1);"
)


@mcg
@red_squad
@runs_on_provider
@skipif_noobaa_external_pgsql
class TestObjectReclaimBacklog(MCGTest):
    """
    Delete/reclaim backlog coverage for the noobaa-bg-workers reclaimers
    (ODF 5.1+).

    From 5.1 the reclaimer/cleaner workers (objects_reclaimer, buckets_reclaimer,
    lifecycle_reclaimer, agent_blocks_reclaimer, db_cleaner) run in the dedicated
    noobaa-bg-workers pod. The test below churns objects (add a batch, delete it,
    repeat) to build a cumulative delete/reclaim backlog in objectmds for those
    workers to drain. Churn is measured in record count, not resident bytes: each
    batch is deleted before the next, so peak resident data stays bounded
    (capacity-safe), and it is additionally paced against the Ceph raw-used ratio.
    """

    OBJECTS_PER_BATCH = 500
    NUM_BATCHES = 4
    CHURN_OBJECT_SIZE = "1M"
    PAUSE_PCT = 70.0
    RESUME_PCT = 60.0
    MAX_PCT = 80.0
    BACKLOG_DRAIN_TIMEOUT = 2400
    BACKLOG_DRAIN_POLL = 30
    PACE_DRAIN_TIMEOUT = 1200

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
        sql = NOOBAA_RECLAIM_BACKLOG_SQL.format(bucket=bucket_name)
        out = db_pod.exec_cmd_on_pod(
            f'psql -U postgres -d {constants.NOOBAA_DB_NAME} -tAc "{sql}"',
            container_name=constants.NOOBAA_DB_POSTGRES_CONTAINER,
            out_yaml_format=False,
        )
        return int(str(out).strip())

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
        noobaa-bg-workers reclaimers drain it (ODF 5.1+).

        Restricted to vSphere: the churn is paced against the Ceph raw-used
        ratio (``get_percent_used_capacity``), which assumes an internal-mode
        Ceph-backed deployment.

        1. Create the churn bucket and record its (zero) scoped backlog baseline.
        2. Churn: for each batch, write OBJECTS_PER_BATCH small objects then
           recursively delete them, pacing against Ceph capacity, until
           NUM_BATCHES batches are done. Track the peak bucket-scoped backlog
           and assert it actually grew (so a vacuous no-backlog pass can't
           happen).
        3. Confirm the reclaimer/cleaner workers are active in the
           noobaa-bg-workers pod.
        4. Wait for the bucket-scoped delete/reclaim backlog to drain.
        5. Confirm the bg-workers log shows no reclaimer errors / missing frags.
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
        bucket = bucket_factory(amount=1, interface="OC")[0].name
        # Scope the backlog to this bucket, so it starts at zero regardless of
        # any unrelated churn elsewhere on the cluster.
        baseline_backlog = self._reclaim_backlog(bucket)
        logger.info(
            "Step 1 baseline: raw-used=%.1f%%, bucket=%s, scoped backlog=%d",
            baseline_pct,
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
        reclaimer_regex = re.compile(NOOBAA_RECLAIMER_LOG_REGEX)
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

        # --- Step 5: no reclaimer errors in the bg-workers pod ------------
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
            "no reclaimer errors",
            total_churned,
        )
