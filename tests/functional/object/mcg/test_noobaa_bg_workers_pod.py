import logging
import re

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    red_squad,
    runs_on_provider,
    tier2,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs import constants
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import (
    get_noobaa_bg_workers_pods,
    get_noobaa_core_pods,
    get_noobaa_db_pod,
    get_pod_logs,
)

logger = logging.getLogger(__name__)


@mcg
@red_squad
@runs_on_provider
class TestNoobaaBgWorkersPod(MCGTest):
    """
    Validate the NooBaa background-workers split.
    NooBaa moved its background workers out of the noobaa-core pod into a
    dedicated ``noobaa-bg-workers`` statefulset. This test proves that the
    split is correct end to end
    """

    # How far back to scan logs. Some workers (db_cleaner, restore_worker) fire
    # infrequently, so the full container history is scanned by default.
    LOG_SCAN_SINCE = None
    # Window used to prove the bg-workers pod is talking to the DB *now*.
    LIVE_WRITE_SINCE = "10m"

    @tier2
    @pytest.mark.polarion_id("OCS-8485")
    def test_noobaa_bg_workers_pod(self):
        """
        1. The noobaa-bg-workers pod is up and running.
        2. There is exactly one bg-workers pod, with every container Ready
            and no crash-loop.
        3. Every authoritative background worker runs inside the bg-workers
            pod (compared against NooBaa dev's bg_workers.js worker list).
        4. Zero background workers of any kind remain in the noobaa-core pods.
        5. The bg-workers pod is wired to the real CNPG (metadata) DB.
        6. bg-workers shares the exact same DB secret/host as noobaa-core, so
            it is the same metadata DB and not a stray/empty one.
        7. bg-workers carries no local/embedded DB container (metadata only).
        8. The CNPG cluster is healthy and the metadata DB is populated.
        9. bg-workers is actively writing metadata to the DB right now
            (live wiring).
        """
        namespace = config.ENV_DATA["cluster_namespace"]

        # -----------------------------------------------------------------
        # Step 1: Confirm the new background-worker pod is up and running
        # -----------------------------------------------------------------
        logger.info("Step 1: verifying the noobaa-bg-workers pod is Running")
        bg_pods = get_noobaa_bg_workers_pods()
        assert bg_pods, (
            "No noobaa-bg-workers pod found - the background-worker split is "
            "not deployed on this cluster"
        )
        assert len(bg_pods) == 1, (
            f"Expected exactly one noobaa-bg-workers pod, found {len(bg_pods)}: "
            f"{[p.name for p in bg_pods]}"
        )
        bg_pod = bg_pods[0]
        bg_pod_data = bg_pod.get()

        # Pod phase Running + every container Ready + no crash-loop
        phase = bg_pod_data["status"]["phase"]
        assert phase == constants.STATUS_RUNNING, (
            f"{bg_pod.name} is in phase {phase}, expected "
            f"{constants.STATUS_RUNNING}"
        )
        container_statuses = bg_pod_data["status"].get("containerStatuses", [])
        assert container_statuses, f"{bg_pod.name} reports no container statuses"
        for cs in container_statuses:
            assert cs[
                "ready"
            ], f"Container {cs['name']} in {bg_pod.name} is not Ready: {cs}"
            assert cs["restartCount"] == 0, (
                f"Container {cs['name']} in {bg_pod.name} restarted "
                f"{cs['restartCount']} time(s) - possible crash-loop"
            )
        assert any(
            cs["name"] == constants.NOOBAA_BG_WORKERS_CONTAINER
            for cs in container_statuses
        ), (
            f"{bg_pod.name} has no '{constants.NOOBAA_BG_WORKERS_CONTAINER}' "
            f"container: {[cs['name'] for cs in container_statuses]}"
        )
        logger.info(
            "Step 1 passed: %s is Running with all containers Ready and no " "restarts",
            bg_pod.name,
        )

        # -----------------------------------------------------------------
        # Step 2: Confirm every expected worker runs inside the bg pod and
        #         compare against dev's authoritative worker list
        # -----------------------------------------------------------------
        logger.info("Step 2: verifying background workers inside %s", bg_pod.name)
        bg_log = get_pod_logs(
            pod_name=bg_pod.name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
            since=self.LOG_SCAN_SINCE,
        )
        assert bg_log, f"Could not read logs from {bg_pod.name}"

        missing_workers = []
        for worker, pattern in constants.NOOBAA_BG_WORKERS_EXPECTED.items():
            if re.search(pattern, bg_log):
                logger.info("  [OK]      worker running in bg-workers: %s", worker)
            else:
                missing_workers.append(worker)
                logger.error("  [MISSING] authoritative worker not seen: %s", worker)

        # Coverage reporting for workload-conditional workers (not asserted)
        for worker, pattern in constants.NOOBAA_BG_WORKERS_CONDITIONAL.items():
            state = "present" if re.search(pattern, bg_log) else "absent (conditional)"
            logger.info("  [INFO]    conditional worker %s: %s", worker, state)

        # Drift detection: any bg_services worker token in the log that we do
        # not recognise is surfaced (new/renamed worker from dev) as a warning.
        known_tokens = {
            "md_aggregator",
            "mirror_writer",
            "scrubber",
            "buckets_reclaimer",
            "objects_reclaimer",
            "lifecycle_reclaimer",
            "agent_blocks_reclaimer",
            "agent_blocks_verifier",
            "tier_ttf_worker",
            "replication_scanner",
            "log_replication_scanner",
            "bucket_logs_upload",
            "restore_worker",
            "db_cleaner",
            "cluster_hb",
            "server_monitor",
            "usage_aggregator",
            "dedup_indexer",
            "namespace_monitor",
            "message_queue_cleaner",
        }
        observed_tokens = set(
            re.findall(r"core\.server\.bg_services\.([a-z_]+)::", bg_log)
        )
        unknown_tokens = observed_tokens - known_tokens
        if unknown_tokens:
            logger.warning(
                "Unrecognised bg_services worker(s) in %s (worker-list drift vs "
                "bg_workers.js?): %s",
                bg_pod.name,
                sorted(unknown_tokens),
            )

        assert not missing_workers, (
            "Authoritative NooBaa background worker(s) not running inside "
            f"{bg_pod.name}: {missing_workers}"
        )
        logger.info(
            "Step 2 passed: all %d authoritative workers are running in %s",
            len(constants.NOOBAA_BG_WORKERS_EXPECTED),
            bg_pod.name,
        )

        # -----------------------------------------------------------------
        # Step 3: Confirm no worker of any kind is still running in core
        #         (grep count == 0)
        # -----------------------------------------------------------------
        logger.info("Step 3: verifying ZERO workers run inside noobaa-core")
        core_pods = get_noobaa_core_pods(namespace=namespace)
        assert core_pods, "No noobaa-core pods found"
        for core_pod in core_pods:
            worker_lines = get_pod_logs(
                pod_name=core_pod.name,
                container="core",
                namespace=namespace,
                since=self.LOG_SCAN_SINCE,
                grep=constants.NOOBAA_ANY_WORKER_LOG_REGEX,
                regex=True,
                return_empty_string=True,
                first_match_only=False,
            )
            count = len([ln for ln in worker_lines.splitlines() if ln.strip()])
            assert count == 0, (
                f"Found {count} worker log line(s) inside core pod "
                f"{core_pod.name} - workers must only run in bg-workers. "
                f"Sample: {worker_lines.splitlines()[:3]}"
            )
            logger.info("  [OK] %s: 0 worker lines", core_pod.name)
        logger.info("Step 3 passed: no workers running in any noobaa-core pod")

        # -----------------------------------------------------------------
        # Step 4: Confirm the bg pod is wired to the real CNPG DB (metadata)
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

        # 4b: Mounts the shared CNPG app secret (same DB as everyone else)
        secret_volumes = {
            v["name"]: v["secret"]["secretName"]
            for v in bg_pod_data["spec"].get("volumes", [])
            if v.get("secret")
        }
        assert constants.NOOBAA_DB_SECRET in secret_volumes.values(), (
            f"bg-workers does not mount the CNPG DB secret "
            f"{constants.NOOBAA_DB_SECRET}: {secret_volumes}"
        )

        # 4c: Host/db resolved from the secret point at the CNPG rw service and
        #     the metadata database (nbcore)
        host = bg_pod.exec_cmd_on_pod(
            "cat /etc/postgres-secret/host",
            container_name=constants.NOOBAA_BG_WORKERS_CONTAINER,
            out_yaml_format=False,
        ).strip()
        dbname = bg_pod.exec_cmd_on_pod(
            "cat /etc/postgres-secret/dbname",
            container_name=constants.NOOBAA_BG_WORKERS_CONTAINER,
            out_yaml_format=False,
        ).strip()
        assert host == constants.NOOBAA_DB_RW_SERVICE, (
            f"bg-workers DB host is {host!r}, expected the CNPG rw service "
            f"{constants.NOOBAA_DB_RW_SERVICE!r}"
        )
        assert dbname == constants.NOOBAA_DB_NAME, (
            f"bg-workers DB name is {dbname!r}, expected the metadata DB "
            f"{constants.NOOBAA_DB_NAME!r}"
        )

        # 4d: Same DB secret and host as noobaa-core -> same metadata DB.
        # Pick a core pod whose 'core' container is Ready (a core pod can be
        # mid-restart / not Ready on an otherwise healthy cluster).
        ready_core_pods = [
            p
            for p in core_pods
            if any(
                cs["name"] == "core" and cs["ready"]
                for cs in p.get()["status"].get("containerStatuses", [])
            )
        ]
        core_pod = (ready_core_pods or core_pods)[0]
        core_host = core_pod.exec_cmd_on_pod(
            "cat /etc/postgres-secret/host",
            container_name="core",
            out_yaml_format=False,
        ).strip()
        assert core_host == host, (
            f"bg-workers DB host {host!r} differs from noobaa-core DB host "
            f"{core_host!r} - they must share the same metadata DB"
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
        cnpg = OCP(
            kind=constants.NOOBAA_CNPG_CLUSTER_KIND,
            namespace=namespace,
            resource_name=constants.NOOBAA_CNPG_CLUSTER_NAME,
        )
        cnpg_status = cnpg.get()["status"]
        ready = cnpg_status.get("readyInstances")
        instances = cnpg_status.get("instances")
        assert ready == instances and instances, (
            f"CNPG cluster {constants.NOOBAA_CNPG_CLUSTER_NAME} is not healthy: "
            f"{ready}/{instances} instances ready, phase={cnpg_status.get('phase')}"
        )

        # 4g: The metadata DB is actually populated (NooBaa 'systems' metadata)
        db_pod = get_noobaa_db_pod()
        assert db_pod, "No CNPG (noobaa-db) pod found"
        system_rows = db_pod.exec_cmd_on_pod(
            f"psql -U postgres -d {constants.NOOBAA_DB_NAME} -tAc "
            '"SELECT count(*) FROM systems;"',
            container_name="postgres",
            out_yaml_format=False,
        )
        assert int(str(system_rows).strip()) > 0, (
            f"Metadata DB {constants.NOOBAA_DB_NAME} has no 'systems' rows - "
            "bg-workers is not wired to a populated NooBaa metadata DB"
        )

        # 4h: bg-workers is writing metadata to the DB *right now* (live wiring)
        live_writes = get_pod_logs(
            pod_name=bg_pod.name,
            container=constants.NOOBAA_BG_WORKERS_CONTAINER,
            namespace=namespace,
            since=self.LIVE_WRITE_SINCE,
            grep="SystemStore.make_changes",
            return_empty_string=True,
            first_match_only=False,
        )
        assert live_writes.strip(), (
            f"No metadata writes (SystemStore.make_changes) from {bg_pod.name} "
            f"in the last {self.LIVE_WRITE_SINCE} - DB wiring may be broken"
        )
        logger.info(
            "Step 4 passed: bg-workers is wired to the healthy CNPG metadata DB "
            "'%s' on %s (shared with core), with %d 'systems' metadata row(s) "
            "and live metadata writes",
            dbname,
            host,
            int(str(system_rows).strip()),
        )
