import base64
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
from ocs_ci.ocs.exceptions import TimeoutExpiredError
from ocs_ci.ocs.ocp import OCP
from ocs_ci.ocs.resources.pod import (
    get_noobaa_bg_workers_pods,
    get_noobaa_core_pods,
    get_noobaa_db_pod,
    get_pod_logs,
)
from ocs_ci.utility.utils import TimeoutSampler

logger = logging.getLogger(__name__)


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
