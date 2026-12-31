import base64
import logging
import re
import time
from datetime import datetime, timezone

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    jira,
    mcg,
    red_squad,
    runs_on_provider,
    skipif_noobaa_external_pgsql,
    tier2,
    polarion_id,
    vsphere_platform_required,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.bucket_utils import (
    rm_object_recursive,
    write_random_test_objects_to_bucket,
)
from ocs_ci.ocs.cluster import get_percent_used_capacity
from ocs_ci.ocs.exceptions import (
    CommandFailed,
    ResourceNotFoundError,
    TimeoutExpiredError,
)
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import (
    get_noobaa_bg_workers_pods,
    get_noobaa_core_pods,
    get_noobaa_db_pod,
    get_pod_ip,
    get_pod_logs,
)
from ocs_ci.utility.utils import (
    TimeoutSampler,
    exec_nb_db_query,
    get_primary_nb_db_pod,
)

logger = logging.getLogger(__name__)

# Runtime log module names for the reclaimer/cleaner background workers. From
# ODF 5.1 these run in the dedicated noobaa-bg-workers pod, not noobaa-core.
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
# Reclaimers that must demonstrably resume after a CNPG failover. Kept narrow
# (and excluding the slow db_cleaner cycle) so the DB-HA resume assertion is
# meaningful in a short window; agent_blocks_reclaimer is the direct
# DFBUGS-13730 signal (it was the worker that hung on the in-flight query).
DFBUGS_13730_REQUIRED_RECLAIMERS = (
    "objects_reclaimer",
    "agent_blocks_reclaimer",
)
# Counts deleted-but-not-reclaimed objectmds rows for a single bucket.
NOOBAA_RECLAIM_BACKLOG_SQL = (
    "SELECT count(*) FROM objectmds "
    "WHERE data ? 'deleted' AND NOT (data ? 'reclaimed') "
    "AND data->>'bucket' = "
    "(SELECT _id FROM buckets WHERE data->>'name' = '{bucket}' LIMIT 1);"
)
# Counts connections on the current primary coming from a given client IP.
PG_STAT_ACTIVITY_FROM_IP_SQL = (
    "SELECT count(*) FROM pg_stat_activity WHERE client_addr = '{ip}';"
)


@mcg
@red_squad
@runs_on_provider
class TestNoobaaBgWorkersPod(MCGTest):
    """
    Validate the NooBaa background-workers split.

    NooBaa moved its background workers out of the noobaa-core pod into a
    dedicated ``noobaa-bg-workers`` statefulset (ODF 5.1+). This test proves
    the split is correct end to end.
    """

    # Bounded recent window for scanning the (not-respun) core pods. A worker
    # wrongly left in core runs continuously, so it would appear in any window;
    # bounding it just keeps the log download small.
    CORE_LOG_SCAN_SINCE = "1h"
    # How long to wait for a live metadata write after inducing a change.
    LIVE_WRITE_TIMEOUT = 300
    LIVE_WRITE_POLL = 15

    @pytest.fixture()
    def respun_bg_workers_pod(self):
        """
        Respin the noobaa-bg-workers pod so its log starts fresh.

        ``oc logs`` only returns the current rotated log file, so on a
        long-lived pod the startup worker-registration lines are gone and
        infrequent workers (db_cleaner, restore_worker) may not have fired
        yet. Deleting the pod lets the statefulset recreate it, giving a
        deterministic log that contains every worker's registration line.

        Yields:
            Pod: the fresh, Running bg-workers pod.
        """
        existing = get_noobaa_bg_workers_pods()
        assert existing, (
            "No noobaa-bg-workers pod found - the background-worker split is "
            "not deployed on this cluster"
        )
        old_pod = existing[0]
        old_uid = old_pod.get()["metadata"]["uid"]
        logger.info("Respinning %s for a deterministic log window", old_pod.name)
        # wait=False: the statefulset recreates the pod under the same name, so
        # waiting on name-deletion can race; instead poll for a new UID below.
        old_pod.delete(wait=False)

        fresh_pod = None
        for pods in TimeoutSampler(
            timeout=600, sleep=10, func=get_noobaa_bg_workers_pods
        ):
            if not pods:
                continue
            candidate = pods[0]
            try:
                data = candidate.get()
            except Exception:
                continue
            statuses = data["status"].get("containerStatuses", [])
            if (
                data["metadata"]["uid"] != old_uid
                and data["status"]["phase"] == constants.STATUS_RUNNING
                and statuses
                and all(cs["ready"] for cs in statuses)
            ):
                fresh_pod = candidate
                break
        assert fresh_pod, "bg-workers pod did not come back Running after respin"
        logger.info("Fresh bg-workers pod is Running: %s", fresh_pod.name)
        return fresh_pod

    @tier2
    @pytest.mark.polarion_id("OCS-8485")
    def test_noobaa_bg_workers_pod(self, respun_bg_workers_pod, bucket_factory):
        """
        Validate the NooBaa background-workers split end to end.

        Steps:
        1. The noobaa-bg-workers pod is up and Running - exactly one pod with
           every container Ready and the bg-workers container present.
        2. Every authoritative background worker is registered inside the
           bg-workers pod, read from the startup registration lines and
           compared against NooBaa dev's bg_workers.js worker list.
        3. Zero background workers of any kind run or register in any
           noobaa-core pod.
        4. The bg-workers pod is wired to the real CNPG metadata DB: it uses
           DB_TYPE=postgres, mounts and shares the CNPG DB secret with core,
           the secret points at the CNPG rw service and the nbcore metadata
           DB, the pod carries no local DB container, the CNPG cluster is
           healthy, the metadata DB is populated, and the pod writes metadata
           to the DB after a change is induced (live wiring).
        """
        namespace = config.ENV_DATA["cluster_namespace"]
        bg_pod = respun_bg_workers_pod

        # -----------------------------------------------------------------
        # Step 1: bg-workers pod is up and Running
        # -----------------------------------------------------------------
        logger.info("Step 1: verifying the noobaa-bg-workers pod is Running")
        bg_pods = get_noobaa_bg_workers_pods()
        assert len(bg_pods) == 1, (
            f"Expected exactly one noobaa-bg-workers pod, found {len(bg_pods)}: "
            f"{[p.name for p in bg_pods]}"
        )
        bg_pod_data = bg_pod.get()
        container_statuses = bg_pod_data["status"].get("containerStatuses", [])
        assert any(
            cs["name"] == constants.NOOBAA_BG_WORKERS_CONTAINER
            for cs in container_statuses
        ), (
            f"{bg_pod.name} has no '{constants.NOOBAA_BG_WORKERS_CONTAINER}' "
            f"container: {[cs['name'] for cs in container_statuses]}"
        )
        logger.info(
            "Step 1 passed: %s is Running with all containers Ready", bg_pod.name
        )

        # -----------------------------------------------------------------
        # Step 2: every authoritative worker is registered in the bg pod
        # -----------------------------------------------------------------
        logger.info(
            "Step 2: verifying registered background workers in %s", bg_pod.name
        )
        bg_log = get_pod_logs(
            pod_name=bg_pod.name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
        )
        assert bg_log, f"Could not read logs from {bg_pod.name}"

        registered = {
            name.strip()
            for name in re.findall(constants.NOOBAA_WORKER_REGISTRATION_REGEX, bg_log)
        }
        registered_lower = {name.lower() for name in registered}
        logger.info(
            "Registered bg workers (%d): %s", len(registered), sorted(registered)
        )

        missing_workers = [
            worker
            for worker in constants.NOOBAA_BG_WORKERS_REGISTERED_EXPECTED
            if worker.lower() not in registered_lower
        ]
        assert not missing_workers, (
            "Authoritative NooBaa background worker(s) not registered in "
            f"{bg_pod.name}: {missing_workers}. Registered workers seen: "
            f"{sorted(registered)}"
        )

        # Coverage reporting for workload-conditional workers (not asserted)
        for worker in constants.NOOBAA_BG_WORKERS_REGISTERED_CONDITIONAL:
            state = "registered" if worker.lower() in registered_lower else "absent"
            logger.info("  [INFO] conditional worker %s: %s", worker, state)

        # Drift detection: a registered worker we do not recognise (new/renamed
        # in bg_workers.js) is surfaced as a warning.
        known = {
            worker.lower()
            for worker in (
                constants.NOOBAA_BG_WORKERS_REGISTERED_EXPECTED
                | constants.NOOBAA_BG_WORKERS_REGISTERED_CONDITIONAL
            )
        }
        drift = sorted(name for name in registered if name.lower() not in known)
        if drift:
            logger.warning(
                "Unrecognised registered bg worker(s) (drift vs bg_workers.js?): %s",
                drift,
            )
        logger.info(
            "Step 2 passed: all %d authoritative workers are registered in %s",
            len(constants.NOOBAA_BG_WORKERS_REGISTERED_EXPECTED),
            bg_pod.name,
        )

        # -----------------------------------------------------------------
        # Step 3: zero workers run or register in any noobaa-core pod
        # -----------------------------------------------------------------
        logger.info("Step 3: verifying ZERO workers run/register inside noobaa-core")
        core_pods = get_noobaa_core_pods(namespace=namespace)
        assert core_pods, "No noobaa-core pods found"
        worker_regex = re.compile(constants.NOOBAA_ANY_WORKER_LOG_REGEX)
        for core_pod in core_pods:
            # Fetch without grep so an oc-logs failure raises instead of being
            # turned into empty (falsely passing) output; match locally.
            core_log = get_pod_logs(
                pod_name=core_pod.name,
                container=constants.NOOBAA_CORE_CONTAINER,
                namespace=namespace,
                since=self.CORE_LOG_SCAN_SINCE,
            )
            worker_lines = [
                ln for ln in core_log.splitlines() if worker_regex.search(ln)
            ]
            assert not worker_lines, (
                f"Found {len(worker_lines)} worker log line(s) inside core pod "
                f"{core_pod.name} - workers must only run in bg-workers. "
                f"Sample: {worker_lines[:3]}"
            )
            logger.info("  [OK] %s: 0 worker lines", core_pod.name)
        logger.info("Step 3 passed: no workers running in any noobaa-core pod")

        # -----------------------------------------------------------------
        # Step 4: bg pod is wired to the real CNPG DB (metadata only)
        # -----------------------------------------------------------------
        logger.info("Step 4: verifying bg-workers DB wiring to CNPG (metadata)")

        bg_worker_container = next(
            c
            for c in bg_pod_data["spec"]["containers"]
            if c["name"] == constants.NOOBAA_BG_WORKERS_CONTAINER
        )

        # 4a: Postgres DB type
        env = {e["name"]: e.get("value") for e in bg_worker_container.get("env", [])}
        assert (
            env.get("DB_TYPE") == "postgres"
        ), f"bg-workers DB_TYPE is {env.get('DB_TYPE')!r}, expected 'postgres'"

        # 4b/4c: bg-workers and core both mount the same CNPG app secret, so
        # they share the one metadata DB (checked from pod specs, no exec).
        def _mounts_db_secret(pod_data):
            return constants.NOOBAA_DB_SECRET in {
                vol["secret"]["secretName"]
                for vol in pod_data["spec"].get("volumes", [])
                if vol.get("secret")
            }

        assert _mounts_db_secret(bg_pod_data), (
            f"bg-workers does not mount the CNPG DB secret "
            f"{constants.NOOBAA_DB_SECRET}"
        )
        assert _mounts_db_secret(core_pods[0].get()), (
            f"noobaa-core does not mount the CNPG DB secret "
            f"{constants.NOOBAA_DB_SECRET} - bg-workers and core must share "
            "the same metadata DB"
        )

        # 4d: Read host/dbname straight from the shared secret (API, no exec)
        # and confirm they point at the CNPG rw service and the nbcore DB.
        secret_data = OCP(
            kind=constants.SECRET,
            namespace=namespace,
            resource_name=constants.NOOBAA_DB_SECRET,
        ).get()["data"]
        host = base64.b64decode(secret_data["host"]).decode().strip()
        dbname = base64.b64decode(secret_data["dbname"]).decode().strip()
        assert host == constants.NOOBAA_DB_RW_SERVICE, (
            f"DB host is {host!r}, expected the CNPG rw service "
            f"{constants.NOOBAA_DB_RW_SERVICE!r}"
        )
        assert dbname == constants.NOOBAA_DB_NAME, (
            f"DB name is {dbname!r}, expected the metadata DB "
            f"{constants.NOOBAA_DB_NAME!r}"
        )

        # 4e: Metadata only - no local/embedded DB container inside bg-workers
        bg_container_names = [c["name"] for c in bg_pod_data["spec"]["containers"]]
        assert not any(
            "db" in name or "postgres" in name for name in bg_container_names
        ), (
            f"bg-workers pod unexpectedly runs a local DB container "
            f"{bg_container_names} - it must use the external CNPG DB only"
        )

        # 4f: CNPG cluster is healthy
        cnpg_status = OCP(
            kind=constants.CNPG_CLUSTER_KIND,
            namespace=namespace,
            resource_name=constants.NB_DB_CNPG_CLUSTER_NAME,
        ).get()["status"]
        ready = cnpg_status.get("readyInstances")
        instances = cnpg_status.get("instances")
        phase = cnpg_status.get("phase")
        assert phase == constants.NB_DB_CNPG_HEALTHY_STATUS and ready == instances, (
            f"CNPG cluster {constants.NB_DB_CNPG_CLUSTER_NAME} not healthy: "
            f"phase={phase!r}, {ready}/{instances} instances ready"
        )

        # 4g: The metadata DB is actually populated (NooBaa 'systems' metadata)
        db_pod = get_noobaa_db_pod()
        assert db_pod, "No CNPG (noobaa-db) pod found"
        system_rows = db_pod.exec_cmd_on_pod(
            f"psql -U postgres -d {constants.NOOBAA_DB_NAME} -tAc "
            '"SELECT count(*) FROM systems;"',
            container_name=constants.NOOBAA_DB_POSTGRES_CONTAINER,
            out_yaml_format=False,
        )
        assert int(str(system_rows).strip()) > 0, (
            f"Metadata DB {constants.NOOBAA_DB_NAME} has no 'systems' rows - "
            "bg-workers is not wired to a populated NooBaa metadata DB"
        )

        # 4h: Live wiring - induce a metadata change, then confirm the
        # bg-workers pod writes a *new* record to the DB. make_changes fires
        # only on an actual change and on its own cadence, so a write from
        # before the induced change must not count. Snapshot the current
        # make_changes occurrence count immediately before inducing the
        # change, then wait for the count to strictly increase. The full log
        # (no grep) is fetched so that a log-read error surfaces instead of
        # being masked as zero matches.
        def make_changes_count():
            bg_log_now = get_pod_logs(
                pod_name=bg_pod.name,
                container=constants.NOOBAA_BG_WORKERS_CONTAINER,
                namespace=namespace,
            )
            return bg_log_now.count("SystemStore.make_changes")

        baseline_writes = make_changes_count()
        logger.info(
            "Inducing a metadata change (bucket creation) for live-wiring check; "
            "baseline SystemStore.make_changes count=%d",
            baseline_writes,
        )
        bucket_factory(amount=1, interface="OC")
        try:
            for current_writes in TimeoutSampler(
                timeout=self.LIVE_WRITE_TIMEOUT,
                sleep=self.LIVE_WRITE_POLL,
                func=make_changes_count,
            ):
                if current_writes > baseline_writes:
                    break
        except TimeoutExpiredError:
            raise AssertionError(
                f"No new metadata write (SystemStore.make_changes) from "
                f"{bg_pod.name} within {self.LIVE_WRITE_TIMEOUT}s after inducing "
                f"a change (count stayed at {baseline_writes}) - DB wiring may "
                "be broken"
            )
        logger.info(
            "Step 4 passed: bg-workers is wired to the healthy CNPG metadata DB "
            "'%s' on %s (shared with core), with %d 'systems' metadata row(s) "
            "and a confirmed live metadata write",
            dbname,
            host,
            int(str(system_rows).strip()),
        )


@mcg
@red_squad
@runs_on_provider
@skipif_noobaa_external_pgsql
class TestNoobaaBgWorkersReclaim(MCGTest):
    """
    Delete/reclaim coverage for the noobaa-bg-workers reclaim pipeline (ODF 5.1+).

    From ODF 5.1 the reclaimer/cleaner workers (objects_reclaimer,
    buckets_reclaimer, lifecycle_reclaimer, agent_blocks_reclaimer, db_cleaner)
    run in the dedicated noobaa-bg-workers statefulset instead of noobaa-core.
    This suite builds a delete/reclaim backlog by churning objects and proves the
    workers drain it - both under steady state and across a CNPG DB failover.
    """

    @pytest.fixture(scope="class", autouse=True)
    def shorten_reclaimer_cycles(self, add_env_vars_to_noobaa_config_class):
        """
        Speed up the reclaimer/cleaner cycles so a backlog builds and drains
        within the test (and so a post-failover stall is observable quickly).
        The knob lives on the shared noobaa-config ConfigMap, which reaches the
        workers wherever they run (bg-workers pod in 5.1+).

        Class-scoped and autoused so it applies to every test in the suite
        without being wired in explicitly, consistent with other MCG suites
        (e.g. test_object_expiration.py).
        """
        add_env_vars_to_noobaa_config_class(
            [
                (constants.OBJECT_RECLAIMER_INTERVAL, 10 * 1000),
                (constants.DB_CLEANER_INTERVAL, 5 * 60 * 1000),
            ]
        )

    # ------------------------------------------------------------------ #
    # Shared helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _bg_workers_pod(namespace=None):
        """Return the single noobaa-bg-workers pod (asserting there is one)."""
        namespace = namespace or config.ENV_DATA["cluster_namespace"]
        bg_pods = get_noobaa_bg_workers_pods(namespace=namespace)
        assert len(bg_pods) == 1, (
            f"Expected exactly one noobaa-bg-workers pod, found {len(bg_pods)}: "
            f"{[p.name for p in bg_pods]}"
        )
        return bg_pods[0]

    @staticmethod
    def _primary_scalar_sql(sql):
        """
        Run a scalar (single-count) SQL query on the current CNPG primary DB.

        Args:
            sql (str): A query that returns exactly one row with one value,
                e.g. a ``SELECT count(*) ...``.

        Returns:
            int: The single integer value returned by the query (0 if the
                query yields no rows).

        This reuses ``exec_nb_db_query`` (rather than a bespoke psql invocation)
        so there is a single place that resolves the primary dynamically - which
        keeps it working across a failover - and talks to the DB. The only
        reason for the thin wrapper is that ``exec_nb_db_query`` returns a list
        of row strings, while every caller here wants one integer count.
        """
        rows = exec_nb_db_query(sql)
        return int(rows[0].strip()) if rows else 0

    def _reclaim_backlog(self, bucket_name):
        """
        Count deleted-but-not-reclaimed objectmds rows for a single bucket.

        Scoped to the test bucket so unrelated churn on a shared/parallel
        cluster cannot pollute the count. Resolves the primary dynamically, so
        it keeps working across a failover.
        """
        return self._primary_scalar_sql(
            NOOBAA_RECLAIM_BACKLOG_SQL.format(bucket=bucket_name)
        )

    @staticmethod
    def _churn_batch(io_pod, bucket, origin_dir, prefix, amount, bs, mcg_obj):
        """Write a batch of objects then recursively delete them (one churn cycle)."""
        # Write each batch to its own local sub-directory. sync_object_directory
        # syncs the whole file_dir, so a shared origin_dir would re-upload every
        # previous batch under the new prefix - inflating the real churn/capacity
        # pressure far beyond what the test reports.
        write_random_test_objects_to_bucket(
            io_pod,
            bucket,
            f"{origin_dir}/{prefix}",
            amount=amount,
            pattern=f"{prefix}-",
            prefix=prefix,
            bs=bs,
            mcg_obj=mcg_obj,
        )
        rm_object_recursive(io_pod, bucket, mcg_obj, prefix=prefix)

    @staticmethod
    def _reclaimers_active_since(bg_pod_name, namespace, since=None, since_time=None):
        """Set of reclaimer workers that logged activity within the window.

        ``since`` is a relative duration (e.g. "120s"); ``since_time`` is a fixed
        RFC3339 boundary. Prefer ``since_time`` around a failover so the window
        does not reach back before the kill.
        """
        regex = re.compile(NOOBAA_RECLAIMER_LOG_REGEX)
        bg_log = get_pod_logs(
            pod_name=bg_pod_name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
            since=since,
            since_time=since_time,
        )
        return set(regex.findall(bg_log))

    @staticmethod
    def _assert_no_reclaimer_errors(
        bg_pod_name, namespace, since=None, since_time=None
    ):
        """Fail if the bg-workers log shows reclaimer errors or missing frags."""
        regex = re.compile(NOOBAA_RECLAIMER_LOG_REGEX)
        bg_log = get_pod_logs(
            pod_name=bg_pod_name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
            since=since,
            since_time=since_time,
        )
        reclaimer_errors = [
            ln
            for ln in bg_log.splitlines()
            if regex.search(ln)
            and any(tok in ln.upper() for tok in ("ERROR", "FAILED", "EXCEPTION"))
        ]
        assert not reclaimer_errors, (
            f"Found {len(reclaimer_errors)} reclaimer error line(s) in "
            f"{bg_pod_name}. Sample: {reclaimer_errors[:3]}"
        )
        frags = [ln for ln in bg_log.splitlines() if "missing data frags" in ln]
        assert not frags, (
            f"Found 'missing data frags' in {bg_pod_name} during reclaim: "
            f"{frags[:3]}"
        )

    def _wait_for_capacity_drain(self, target_pct, timeout, poll, bucket_name):
        """Wait until Ceph raw-used % drops to target (reclaimer freeing space)."""
        try:
            for used_pct in TimeoutSampler(
                timeout=timeout, sleep=poll, func=get_percent_used_capacity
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

    def _wait_for_backlog_drain(self, bucket, baseline, timeout, poll, err_msg):
        """Wait until the bucket-scoped reclaim backlog drains to <= baseline."""
        try:
            for backlog in TimeoutSampler(timeout, poll, self._reclaim_backlog, bucket):
                logger.info("  backlog=%d (baseline=%d)", backlog, baseline)
                if backlog <= baseline:
                    return
        except TimeoutExpiredError:
            raise AssertionError(err_msg)

    # ------------------------------------------------------------------ #
    # Tests
    # ------------------------------------------------------------------ #
    @tier2
    @vsphere_platform_required
    @polarion_id("OCS-8509")
    def test_object_reclaim_backlog(
        self,
        mcg_obj,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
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
        OBJECTS_PER_BATCH = 500
        NUM_BATCHES = 4
        CHURN_OBJECT_SIZE = "1M"
        PAUSE_PCT = 70.0
        RESUME_PCT = 60.0
        MAX_PCT = 80.0
        DRAIN_TIMEOUT = 2400
        DRAIN_POLL = 30
        PACE_DRAIN_TIMEOUT = 1200

        namespace = config.ENV_DATA["cluster_namespace"]
        bg_pod = self._bg_workers_pod(namespace)

        # --- Step 1: baseline ---------------------------------------------
        baseline_pct = get_percent_used_capacity()
        bucket = bucket_factory(amount=1, interface="OC")[0].name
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
        for batch in range(NUM_BATCHES):
            used_pct = get_percent_used_capacity()
            assert used_pct < MAX_PCT, (
                f"Ceph raw-used {used_pct:.1f}% exceeded MAX {MAX_PCT}% - "
                "reclaimer is not keeping up with churn; aborting to protect "
                "the cluster"
            )
            if used_pct > PAUSE_PCT:
                logger.info(
                    "raw-used=%.1f%% > %.1f%%: pausing churn for reclaimer drain",
                    used_pct,
                    PAUSE_PCT,
                )
                self._wait_for_capacity_drain(
                    RESUME_PCT, PACE_DRAIN_TIMEOUT, DRAIN_POLL, bucket
                )

            self._churn_batch(
                awscli_pod_session,
                bucket,
                test_directory_setup.origin_dir,
                prefix=f"churn-b{batch:03d}",
                amount=OBJECTS_PER_BATCH,
                bs=CHURN_OBJECT_SIZE,
                mcg_obj=mcg_obj,
            )
            total_churned += OBJECTS_PER_BATCH
            backlog_now = self._reclaim_backlog(bucket)
            peak_backlog = max(peak_backlog, backlog_now)
            logger.info(
                "Step 2 batch %d/%d done: churned=%d objects, raw-used=%.1f%%, "
                "backlog=%d",
                batch + 1,
                NUM_BATCHES,
                total_churned,
                get_percent_used_capacity(),
                backlog_now,
            )

        # The test is only meaningful if a real backlog accumulated for the
        # reclaimer to process - otherwise a "drained" result is vacuous.
        assert peak_backlog >= baseline_backlog + OBJECTS_PER_BATCH, (
            f"Churn did not build a meaningful reclaim backlog (peak="
            f"{peak_backlog}, baseline={baseline_backlog}); the reclaim drain "
            "below would be vacuous. Increase churn or check object deletion."
        )
        logger.info("Step 2 passed: peak scoped backlog reached %d", peak_backlog)

        # --- Step 3: reclaimers are active in the bg-workers pod -----------
        active_workers = self._reclaimers_active_since(bg_pod.name, namespace)
        logger.info(
            "Step 3 active reclaimer/cleaner workers: %s", sorted(active_workers)
        )
        assert "objects_reclaimer" in active_workers, (
            "objects_reclaimer did not run in the noobaa-bg-workers pod during "
            f"the churn - reclaim backlog would never drain. Active: {active_workers}"
        )

        # --- Step 4: backlog drains ---------------------------------------
        logger.info("Step 4: waiting for delete/reclaim backlog to drain")
        self._wait_for_backlog_drain(
            bucket,
            baseline_backlog,
            DRAIN_TIMEOUT,
            DRAIN_POLL,
            err_msg=(
                f"Delete/reclaim backlog did not drain to <= baseline "
                f"({baseline_backlog}) within {DRAIN_TIMEOUT}s after churning "
                f"{total_churned} objects - the bg-workers reclaimer is not "
                "clearing the backlog"
            ),
        )
        logger.info("Step 4 passed: backlog drained to baseline")

        # --- Step 5: no reclaimer errors in the bg-workers pod ------------
        self._assert_no_reclaimer_errors(bg_pod.name, namespace)
        logger.info(
            "Step 5 passed: churned %d objects, backlog drained in bg-workers, "
            "no reclaimer errors",
            total_churned,
        )

    @tier2
    @jira("DFBUGS-13730")
    @polarion_id("OCS-8515")
    def test_bg_worker_reclaim_survives_db_failover(
        self,
        mcg_obj,
        bucket_factory,
        awscli_pod_session,
        test_directory_setup,
    ):
        """
        Fail the CNPG primary while a delete/reclaim backlog is draining and
        prove the bg-workers reclaim pipeline survives the failover (DFBUGS-13730).

        Regression test for DFBUGS-13730: when the CNPG primary of
        noobaa-db-pg-cluster fails over while the reclaim pipeline has a DB query
        in flight, agent_blocks_reclaimer could hang on that query (no
        application-level statement timeout) and stall for ~16 min, freezing
        datablock reclaim with no crash and no alert.

        1. Build a steady delete/reclaim backlog by churning objects; confirm the
           reclaimers are active and that reclaim work is still pending at the
           failure boundary (so the failover actually hits in-flight reclaim).
        2. Record pre-failover state (primary pod, bg-workers restartCount,
           bg-workers pod IP) and force-delete the CNPG primary pod.
        3. Wait for CNPG to promote a new primary.
        4. Assert the bg-workers pod resumes:
           - pg_stat_activity re-establishes from the bg-workers pod IP on the
             new primary,
           - the required reclaimer workers (incl. agent_blocks_reclaimer) resume
             logging within RECONNECT_TIMEOUT (catches the DFBUGS-13730 stall).
        5. Assert reclaim totals stay consistent and the worker survived in place:
           the backlog drains to baseline (nothing lost) with no reclaimer errors
           / missing frags (nothing reclaimed twice), and the bg-workers pod never
           restarted/was recreated at any point during recovery.
        """
        OBJECTS_PER_BATCH = 400
        NUM_BATCHES = 3
        CHURN_OBJECT_SIZE = "256K"
        # New primary must be promoted within this window after the kill.
        PROMOTION_TIMEOUT = 300
        # bg-workers must reconnect + resume all reclaimers within this window.
        # Deliberately far below the ~16 min DFBUGS-13730 stall so a regression
        # fails here instead of silently self-healing via a kernel TCP timeout.
        RECONNECT_TIMEOUT = 360
        RECONNECT_POLL = 20
        DRAIN_TIMEOUT = 1200
        DRAIN_POLL = 30

        namespace = config.ENV_DATA["cluster_namespace"]
        bg_pod = self._bg_workers_pod(namespace)
        bg_ip = get_pod_ip(bg_pod)
        logger.info("bg-workers pod=%s ip=%s", bg_pod.name, bg_ip)

        # --- Step 1: build a steady delete/reclaim backlog -----------------
        bucket = bucket_factory(amount=1, interface="OC")[0].name
        baseline_backlog = self._reclaim_backlog(bucket)
        for batch in range(NUM_BATCHES):
            self._churn_batch(
                awscli_pod_session,
                bucket,
                test_directory_setup.origin_dir,
                prefix=f"churn-b{batch:03d}",
                amount=OBJECTS_PER_BATCH,
                bs=CHURN_OBJECT_SIZE,
                mcg_obj=mcg_obj,
            )
        active = self._reclaimers_active_since(bg_pod.name, namespace, since="120s")
        assert "objects_reclaimer" in active, (
            "Reclaimers were not active in the bg-workers pod before the "
            f"failover; backlog would never drain. Active: {sorted(active)}"
        )
        # DFBUGS-13730 only triggers if reclaim work is in flight when the
        # primary dies. A historical peak isn't enough - the backlog may have
        # drained again by kill time, making the failover check vacuous. Sample
        # the live backlog at the failure boundary and require pending work.
        pending_backlog = self._reclaim_backlog(bucket)
        assert pending_backlog > baseline_backlog, (
            f"No reclaim work was pending at the failure boundary (backlog="
            f"{pending_backlog}, baseline={baseline_backlog}); the failover "
            "check would be vacuous. The churn drained before the kill - "
            "increase churn volume (OBJECTS_PER_BATCH/NUM_BATCHES)."
        )
        logger.info(
            "Step 1: %d reclaim rows pending at failure boundary, "
            "active reclaimers=%s",
            pending_backlog,
            sorted(active),
        )

        # --- Step 2: fail the CNPG primary --------------------------------
        old_primary = get_primary_nb_db_pod()
        pre_restarts = self._bg_restart_count()
        logger.info(
            "Step 2: failing primary=%s (bg restarts=%d)",
            old_primary.name,
            pre_restarts,
        )
        # Fixed RFC3339 boundary so post-failover log scans start exactly at the
        # kill and never reach back to pre-kill reclaimer activity/errors.
        failover_since_time = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        failover_t0 = time.time()
        OCP(kind=constants.POD, namespace=namespace).delete(
            resource_name=old_primary.name, wait=False, force=True
        )

        # --- Step 3: wait for a new primary to be promoted ----------------
        new_primary = None
        try:
            for primary in TimeoutSampler(PROMOTION_TIMEOUT, 10, get_primary_nb_db_pod):
                if primary is not None and primary.name != old_primary.name:
                    new_primary = primary
                    logger.info(
                        "Step 3: promoted new primary=%s in %.0fs",
                        new_primary.name,
                        time.time() - failover_t0,
                    )
                    break
        except (TimeoutExpiredError, ResourceNotFoundError, CommandFailed):
            raise AssertionError(
                f"CNPG did not promote a new primary (was {old_primary.name}) "
                f"within {PROMOTION_TIMEOUT}s after the failover"
            )

        # --- Step 4: bg-workers reconnects and resumes --------------------
        # Within RECONNECT_TIMEOUT: pg_stat_activity re-establishes from the
        # worker IP AND the required reclaimers resume logging.
        # agent_blocks_reclaimer resuming here is the direct DFBUGS-13730 signal.
        # (The no-crash-loop / restartCount check is deferred to the end of
        # recovery - see Step 5 - so a restart at any point during reconnect or
        # drain is caught, not just one that happened before this probe.)
        expected_workers = set(DFBUGS_13730_REQUIRED_RECLAIMERS)
        reconnected = False
        resumed = set()
        try:
            for _ in TimeoutSampler(RECONNECT_TIMEOUT, RECONNECT_POLL, lambda: True):
                # The DB is briefly unavailable right after the kill; treat
                # transient query failures as "not yet reconnected" and keep
                # retrying within RECONNECT_TIMEOUT rather than aborting.
                try:
                    if not reconnected:
                        conns = self._primary_scalar_sql(
                            PG_STAT_ACTIVITY_FROM_IP_SQL.format(ip=bg_ip)
                        )
                        reconnected = conns > 0
                    resumed = self._reclaimers_active_since(
                        bg_pod.name, namespace, since_time=failover_since_time
                    )
                except (CommandFailed, ResourceNotFoundError) as ex:
                    logger.info("reconnect poll: transient failure, retrying: %s", ex)
                    continue
                logger.info(
                    "reconnect poll: pg_stat_activity_from_worker=%s resumed=%s",
                    reconnected,
                    sorted(resumed),
                )
                if reconnected and expected_workers.issubset(resumed):
                    break
        except TimeoutExpiredError:
            pass
        assert reconnected, (
            "pg_stat_activity shows no connection from the bg-workers pod IP "
            f"{bg_ip} on the new primary {new_primary.name} within "
            f"{RECONNECT_TIMEOUT}s - worker did not reconnect"
        )
        missing = expected_workers - resumed
        assert not missing, (
            f"Reclaimer worker(s) did not resume within {RECONNECT_TIMEOUT}s "
            f"after the failover: {sorted(missing)} (DFBUGS-13730). "
            f"Resumed: {sorted(resumed)}"
        )
        logger.info("Step 4: bg-workers reconnected and required reclaimers resumed")

        # --- Step 5: reclaim totals consistent (nothing lost / doubled) ---
        self._wait_for_backlog_drain(
            bucket,
            baseline_backlog,
            DRAIN_TIMEOUT,
            DRAIN_POLL,
            err_msg=(
                f"Reclaim backlog did not drain to <= baseline ({baseline_backlog}) "
                f"within {DRAIN_TIMEOUT}s after the failover - reclaim did not fully "
                "resume"
            ),
        )
        self._assert_no_reclaimer_errors(
            bg_pod.name, namespace, since_time=failover_since_time
        )

        # No crash loop - checked only now, after reconnect and drain, so a
        # restart at any point during recovery is caught. restartCount is
        # cumulative, and asserting against the pre-failover pod identity means a
        # recreated pod (whose counter resets to 0) can't masquerade as "never
        # restarted".
        post_restarts = self._bg_restart_count(expected_pod_name=bg_pod.name)
        assert post_restarts == pre_restarts, (
            "noobaa-bg-workers restarted during the DB failover "
            f"(restartCount {pre_restarts} -> {post_restarts}); it must reconnect "
            "in place, not crash-loop"
        )
        logger.info(
            "Step 5: backlog drained to baseline with no reclaimer errors and no "
            "worker restart - reclaim totals consistent across the DB failover"
        )

    def _bg_restart_count(self, expected_pod_name=None):
        """
        Current restartCount of the (single) noobaa-bg-workers pod.

        Args:
            expected_pod_name (str, optional): If given, assert the current pod
                still has this identity before reading the counter. A pod that
                was recreated (rather than reconnecting in place) gets a fresh
                restartCount of 0, which would otherwise mask a crash during a
                failover.

        Returns:
            int: The container's restartCount.
        """
        bg_pod = self._bg_workers_pod()
        if expected_pod_name is not None:
            assert bg_pod.name == expected_pod_name, (
                "noobaa-bg-workers pod identity changed during the failover "
                f"({expected_pod_name} -> {bg_pod.name}); it must reconnect in "
                "place, not be recreated"
            )
        for cs in bg_pod.get().get("status", {}).get("containerStatuses", []):
            if cs["name"] == constants.NOOBAA_BG_WORKERS_CONTAINER:
                return cs["restartCount"]
        raise AssertionError(
            f"{constants.NOOBAA_BG_WORKERS_CONTAINER} container not found in "
            f"{bg_pod.name}"
        )
