"""
Tests for the NooBaa agent_blocks_reclaimer handling of orphaned blocks.

Bug: DFBUGS-7358 (and its z-stream backports, e.g. the odf-4.22.z clone).

The agent_blocks_reclaimer background service used to crash-loop with
``AGENT_BLOCKS_RECLAIMER: ERROR TypeError: Cannot read properties of undefined
(reading 'frags')`` whenever it processed an *orphaned* block - a deleted
``datablocks`` row whose referenced ``datachunks`` row no longer exists (e.g.
after a premature db_cleaner chunk deletion). While the reclaimer crashed,
deleted blocks were never reclaimed from the backingstore, inflating the
underlying Ceph-RGW / pool usage far beyond the logical bucket usage.

Fix (noobaa-core PR #9981): ``prepare_blocks_from_db`` filters out blocks whose
chunk is missing and the reclaimer invokes it with ``include_empty_blocks=true``,
while ``map_db_types`` guards the frag digest lookup with optional chaining
(``this.chunk?.chunk_coder_config?.frag_digest_type``). The reclaimer now
reclaims the orphaned block instead of crashing.
"""

import logging
import time

from ocs_ci.framework.pytest_customization.marks import (
    tier2,
    red_squad,
    mcg,
    runs_on_provider,
    skipif_ocs_version,
    skipif_managed_service,
)
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.ocs.bucket_utils import (
    write_random_objects_in_pod,
    sync_object_directory,
)
from ocs_ci.ocs.exceptions import CommandFailed, TimeoutExpiredError
from ocs_ci.ocs.resources.pod import get_active_noobaa_core_pod, get_pod_logs
from ocs_ci.utility.utils import exec_nb_db_query, TimeoutSampler

logger = logging.getLogger(__name__)

# Log signatures of the crash this bug is about
RECLAIMER_ERROR_SIGNATURE = "AGENT_BLOCKS_RECLAIMER: ERROR"
FRAGS_TYPEERROR_SIGNATURE = "reading 'frags'"

# NooBaa core source location inside the pod + its container name
NB_CORE_SRC = "/root/node_modules/noobaa-core/src"
NB_CORE_CONTAINER = "core"

# Fixed-string markers that are only present once the fix is applied, keyed by
# the source file they must appear in.
FIX_MARKERS = [
    (
        f"{NB_CORE_SRC}/server/object_services/map_server.js",
        "skipping invalid block with no matching chunk",
    ),
    (
        f"{NB_CORE_SRC}/server/bg_services/agent_blocks_reclaimer.js",
        "include_empty_blocks",
    ),
    (
        f"{NB_CORE_SRC}/server/object_services/map_db_types.js",
        "chunk_coder_config?.frag_digest_type",
    ),
]

# A clearly-past deletion timestamp so the reclaimer treats the block as eligible
ORPHAN_DELETED_TS = "2020-01-01T00:00:00.000Z"


def _grep_count_in_core(core_pod, pattern, path):
    """
    Count fixed-string ``pattern`` occurrences in ``path`` inside the core pod.

    Args:
        core_pod (Pod): The active NooBaa core pod object
        pattern (str): Fixed string to search for
        path (str): Absolute file path inside the core container

    Returns:
        int: Number of matching lines (0 if the file has no match)

    """
    try:
        out = core_pod.exec_cmd_on_pod(
            command=f'grep -Fc -- "{pattern}" {path}',
            container_name=NB_CORE_CONTAINER,
            out_yaml_format=False,
        )
        return int(str(out).strip().splitlines()[-1])
    except CommandFailed:
        # grep exits non-zero when there are no matches
        return 0


def _count_reclaimer_errors(core_pod_name, since):
    """
    Count ``AGENT_BLOCKS_RECLAIMER: ERROR`` lines in the core log.

    Args:
        core_pod_name (str): Name of the core pod
        since (str): Relative duration passed to ``oc logs --since`` (e.g. "40s")

    Returns:
        int: Number of reclaimer error lines in the window

    """
    logs = get_pod_logs(
        pod_name=core_pod_name, container=NB_CORE_CONTAINER, since=since
    )
    return sum(1 for line in logs.splitlines() if RECLAIMER_ERROR_SIGNATURE in line)


@mcg
@red_squad
@runs_on_provider
@skipif_managed_service
# Fix shipped in ODF 5.0 and was backported to 4.22.z; older streams (<=4.21)
# never received it, so gate on the lowest fixed stream to avoid false failures.
@skipif_ocs_version("<4.22")
class TestAgentBlocksReclaimerOrphanedBlock(MCGTest):
    """
    Verify the agent_blocks_reclaimer handles orphaned blocks gracefully
    (DFBUGS-7358 and backports).
    """

    @tier2
    def test_frags_fix_present_in_noobaa_core_image(self):
        """
        Static check: the orphaned-block fix markers are present in the shipped
        noobaa-core image. This is a fast guard that fails clearly on a build
        that predates the fix, before running the behavioral repro.
        """
        core_pod = get_active_noobaa_core_pod()
        missing = [
            (path, marker)
            for path, marker in FIX_MARKERS
            if _grep_count_in_core(core_pod, marker, path) < 1
        ]
        assert not missing, (
            "AgentBlocksReclaimer orphaned-block fix markers are missing from "
            f"the noobaa-core image (build predates the fix?): {missing}"
        )

    @tier2
    def test_agent_blocks_reclaimer_handles_orphaned_block(
        self, mcg_obj, awscli_pod_session, bucket_factory, test_directory_setup
    ):
        """
        Behavioral check: orphan a block (delete its chunk first, then mark the
        block deleted) and verify the reclaimer reclaims it without emitting the
        ``AGENT_BLOCKS_RECLAIMER: ERROR ... reading 'frags'`` crash.
        """
        # 1. Upload objects to create chunks + datablocks on the default pool
        bucket_name = bucket_factory(amount=1, interface="OC")[0].name
        origin_dir = test_directory_setup.origin_dir
        write_random_objects_in_pod(awscli_pod_session, origin_dir, amount=3, bs="2M")
        sync_object_directory(
            awscli_pod_session, origin_dir, f"s3://{bucket_name}", mcg_obj
        )
        # give NooBaa a moment to persist the chunk/block rows
        time.sleep(15)

        core_pod = get_active_noobaa_core_pod()
        logger.info(f"Active NooBaa core pod (runs the reclaimer): {core_pod.name}")

        # 2. Pick the newest active block that has a chunk (our just-uploaded data)
        rows = exec_nb_db_query(
            "SELECT _id, data->>'chunk' FROM datablocks "
            "WHERE data->>'deleted' IS NULL AND data->>'chunk' IS NOT NULL "
            "ORDER BY _id DESC LIMIT 1;"
        )
        assert (
            rows and rows[0].strip()
        ), "No active datablock with a chunk was found to orphan"
        block_id, chunk_id = (part.strip() for part in rows[0].split("|"))
        logger.info(f"Chosen block={block_id} referencing chunk={chunk_id}")

        # 3. Orphan the block: delete the chunk FIRST, then mark the block deleted.
        #    Deleting the chunk first is essential - otherwise the reclaimer would
        #    reclaim the block normally before it ever becomes orphaned.
        orphan_ts = time.time()
        exec_nb_db_query(f"DELETE FROM datachunks WHERE _id = '{chunk_id}';")
        update_query = (
            "UPDATE datablocks SET data = jsonb_set(data, '{deleted}', "
            f"to_jsonb('{ORPHAN_DELETED_TS}'::text)) WHERE _id = '{block_id}';"
        )
        exec_nb_db_query(update_query)

        # sanity: the chunk is gone, so the block is now orphaned
        chunk_exists = exec_nb_db_query(
            f"SELECT count(*) FROM datachunks WHERE _id = '{chunk_id}';"
        )
        assert (
            chunk_exists[0].strip() == "0"
        ), f"Chunk {chunk_id} still exists - orphan condition was not set up"

        # 4. Poll: the reclaimer must reclaim the block with zero frags errors.
        def _reclaim_state():
            since = f"{int(time.time() - orphan_ts) + 10}s"
            errors = _count_reclaimer_errors(core_pod.name, since=since)
            reclaimed_rows = exec_nb_db_query(
                f"SELECT data->>'reclaimed' FROM datablocks WHERE _id = '{block_id}';"
            )
            reclaimed = reclaimed_rows[0].strip() if reclaimed_rows else ""
            logger.info(
                f"reclaimer errors since orphan={errors}, "
                f"block reclaimed={reclaimed or 'not yet'}"
            )
            return errors, reclaimed

        reclaimer_errors, reclaimed_value = 0, ""
        try:
            for reclaimer_errors, reclaimed_value in TimeoutSampler(
                timeout=300, sleep=15, func=_reclaim_state
            ):
                if reclaimer_errors > 0 or reclaimed_value:
                    break
        except TimeoutExpiredError:
            logger.warning("Timed out waiting for the orphaned block to be reclaimed")

        # 5. Verdict
        assert reclaimer_errors == 0, (
            f"Regression: '{RECLAIMER_ERROR_SIGNATURE}' appeared "
            f"{reclaimer_errors} time(s) after orphaning block {block_id} - the "
            f"'{FRAGS_TYPEERROR_SIGNATURE}' crash fix is not working on this build"
        )
        assert reclaimed_value, (
            f"The orphaned block {block_id} was not reclaimed within the timeout "
            "(expected a 'reclaimed' timestamp); the reclaimer may be stuck"
        )
        logger.info(
            f"PASS: orphaned block {block_id} reclaimed at {reclaimed_value} "
            "with no agent_blocks_reclaimer frags errors"
        )
