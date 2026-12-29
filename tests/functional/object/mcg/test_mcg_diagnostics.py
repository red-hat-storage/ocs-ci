import logging
import re
import tarfile
from pathlib import Path

import pytest

from ocs_ci.framework import config
from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    polarion_id,
    red_squad,
    skipif_ocs_version,
    tier2,
)
from ocs_ci.ocs import constants
from ocs_ci.ocs.must_gather import const_must_gather
from ocs_ci.ocs.must_gather.must_gather import MustGather
from ocs_ci.ocs.resources.mcg import MCG
from ocs_ci.utility.utils import get_primary_nb_db_pod

logger = logging.getLogger(__name__)

# CR list files that every NooBaa diagnostics archive contains. Only their presence
# is asserted: the NamespaceStore and NooBaaAccount lists are ~72 bytes when empty.
EXPECTED_CR_FILES = (
    "BackingStoreList_crs.yaml",
    "BucketClassList_crs.yaml",
    "NamespaceStoreList_crs.yaml",
    "NooBaaAccountList_crs.yaml",
    "NooBaaList_crs.yaml",
)
DIAGNOSTICS_ARCHIVE_GLOB = "noobaa_diagnostics_*.tar.gz"
DB_DUMP_ARCHIVE_GLOB = "noobaa_db_dump_*.tar.gz"
# The NooBaa CLI logs everything to stderr, including its success lines
DIAGNOSTICS_SAVED_MARKER = "Diagnostics logs were saved in"
CLI_ERROR_PATTERNS = ("level=error", "level=fatal")
DB_DUMP_SAVED_MARKER = "Generated db dump was saved in"
# The CLI logs these when the dump fails, yet it still exits with code 0
DB_DUMP_FAILURE_PATTERNS = (
    "cannot generate db dump",
    "DB dump command failed",
    "failed to tar",
    "cannot find db pod",
    "Could not find db pod",
)
PG_DUMPALL_HEADER = "-- PostgreSQL database cluster dump"
# Lines of the must-gather debug log that mean a tool is missing or the run aborted
GATHER_DEBUG_ERROR_PATTERNS = ("FATAL", "command not found", "no such file")


def find_single_file(directory, pattern):
    """
    Find the one file matching a glob pattern in a directory.

    Args:
        directory (str or Path): The directory to search
        pattern (str): The glob pattern, e.g. "noobaa_diagnostics_*.tar.gz".
            Use "**/" to search the subdirectories as well

    Returns:
        Path: The matching file

    Raises:
        AssertionError: If there is not exactly one match

    """
    matches = sorted(Path(directory).glob(pattern))
    assert len(matches) == 1, (
        f"Expected exactly one file matching {pattern} in {directory}, "
        f"found: {[match.name for match in matches]}"
    )
    return matches[0]


def get_archive_members(archive_path):
    """
    List the regular files in a .tar.gz archive.

    macOS "._*" AppleDouble metadata entries are skipped: the NooBaa CLI builds its
    archives with the local tar, which adds them when the tests run from a Mac.

    Args:
        archive_path (str or Path): The path of the archive

    Returns:
        dict: The member name (as stored in the archive) to its size in bytes

    """
    with tarfile.open(archive_path, "r:gz") as archive:
        return {
            member.name: member.size
            for member in archive.getmembers()
            if member.isfile() and not Path(member.name).name.startswith("._")
        }


def verify_diagnostics_archive(archive_path):
    """
    Verify that a NooBaa diagnostics archive has the NooBaa CR list files.

    Args:
        archive_path (Path): The noobaa_diagnostics_*.tar.gz archive

    Returns:
        dict: The member name to its size in bytes, as in get_archive_members

    Raises:
        AssertionError: If any of the CR list files is missing

    """
    members = get_archive_members(archive_path)
    missing_crs = [name for name in EXPECTED_CR_FILES if name not in members]
    assert not missing_crs, f"{archive_path.name} lacks the CR files: {missing_crs}"
    return members


def assert_no_matching_lines(text, patterns, description):
    """
    Assert that no line of a text matches any of the regular expressions.

    Args:
        text (str): The text to scan, e.g. a log
        patterns (iterable): Regular expressions, matched case-insensitively
        description (str): What is being scanned, used in the failure message

    Raises:
        AssertionError: If any line matches, listing all the matching lines

    """
    regexes = [re.compile(pattern, re.IGNORECASE) for pattern in patterns]
    found = [
        line
        for line in text.splitlines()
        if any(regex.search(line) for regex in regexes)
    ]
    matching_lines = "\n".join(found)
    assert (
        not found
    ), f"{description} has unexpected lines matching {list(patterns)}:\n{matching_lines}"


def read_db_dump_sql(archive_path):
    """
    Read the SQL file of a NooBaa DB dump archive without extracting it.

    Args:
        archive_path (Path): The noobaa_db_dump_*.tar.gz archive

    Returns:
        str: The content of the single .sql file in the archive

    Raises:
        AssertionError: If the archive does not have exactly one .sql file

    """
    with tarfile.open(archive_path, "r:gz") as archive:
        sql_members = [
            member
            for member in archive.getmembers()
            if member.isfile()
            and member.name.endswith(".sql")
            and not Path(member.name).name.startswith("._")
        ]
        assert (
            len(sql_members) == 1
        ), f"Expected one .sql file in {archive_path.name}, found: {sql_members}"
        return archive.extractfile(sql_members[0]).read().decode(errors="replace")


def _is_noobaa_must_gather_file(member):
    """
    Check whether a must-gather tarball member is a NooBaa file or the debug log.

    Args:
        member (tarfile.TarInfo): The tarball member

    Returns:
        bool: True for a regular file, with a safe relative path, that is under a
            "noobaa" directory or is the gather debug log

    """
    path = Path(member.name)
    return (
        member.isfile()
        and not path.is_absolute()
        and ".." not in path.parts
        and (
            "noobaa" in path.parts or path.name == const_must_gather.GATHER_COMMANDS_LOG
        )
    )


def extract_packed_must_gather(root):
    """
    Unpack the NooBaa files of a must-gather that ocs-ci packed into a tarball.

    By default ocs-ci packs the collected must-gather directory into
    "ocs_must_gather.tar.gz" and deletes the directory
    (REPORTING["tarball_mg_logs"] and REPORTING["delete_packed_mg_logs"]).
    MustGather.get_all_paths only lists the names inside that tarball, and the test
    needs to read the content of the files, so the NooBaa ones are extracted.
    Nothing is done when the directory is still on disk.

    Args:
        root (str): The root directory of the collected must-gather logs

    """
    for tarball in Path(root).glob("**/ocs_must_gather.tar.gz"):
        if (tarball.parent / "ocs_must_gather").exists():
            continue
        logger.info(f"Extracting the NooBaa files of {tarball}")
        with tarfile.open(tarball, "r:gz") as archive:
            members = [
                member
                for member in archive.getmembers()
                if _is_noobaa_must_gather_file(member)
            ]
            archive.extractall(path=tarball.parent, members=members)


@red_squad
@mcg
@skipif_ocs_version("<5.1")
class TestMCGDiagnostics(MCGTest):
    """
    Verify the NooBaa diagnostic collection tools still produce complete bundles
    on the hardened MCG image (RHSTOR-9530, TC-3): the NooBaa must-gather, the
    CLI diagnostics archive and the CLI DB dump
    """

    @pytest.fixture()
    def noobaa_must_gather(self, request):
        """
        Collect a NooBaa-only must-gather ("gather -n") and remove it on teardown

        Returns:
            MustGather: The object holding the root of the collected logs

        """
        must_gather = MustGather()
        must_gather.collect_must_gather(ocs_flags="/usr/bin/gather -n")
        request.addfinalizer(must_gather.cleanup)
        extract_packed_must_gather(must_gather.root)
        return must_gather

    @tier2
    @polarion_id("OCS-XXXX")
    def test_noobaa_must_gather(self, noobaa_must_gather):
        """
        Verify that a NooBaa must-gather on the hardened image is complete

        The ODF must-gather image runs the NooBaa CLI and "oc" itself, so this
        catches a collection that silently lost a tool. run_must_gather swallows
        a failed run, which is why the collected content is asserted.

        1. Verify the NooBaa tree (raw_output, namespaces, logs) was collected
        2. Verify raw_output/status is not empty
        3. Verify the NooBaa diagnostics archive in raw_output has the CR files
        4. Verify gather-debug.log has no FATAL or missing-tool lines

        """
        # 1. Verify the NooBaa tree (raw_output, namespaces, logs) was collected
        noobaa_must_gather.get_all_paths()
        missing_paths = noobaa_must_gather.verify_paths_in_dir(
            [
                "/noobaa/raw_output",
                "/noobaa/namespaces",
                f"/noobaa/logs/{config.ENV_DATA['cluster_namespace']}",
            ]
        )
        assert not missing_paths, f"The must-gather lacks the paths: {missing_paths}"

        # 2. Verify raw_output/status is not empty
        raw_output = find_single_file(noobaa_must_gather.root, "**/noobaa/raw_output")
        status = raw_output / "status"
        assert (
            status.is_file() and status.stat().st_size > 0
        ), f"{status} is missing or empty"

        # 3. Verify the NooBaa diagnostics archive in raw_output has the CR files
        verify_diagnostics_archive(
            find_single_file(raw_output, DIAGNOSTICS_ARCHIVE_GLOB)
        )

        # 4. Verify gather-debug.log has no FATAL or missing-tool lines
        debug_log = find_single_file(
            noobaa_must_gather.root, f"**/{const_must_gather.GATHER_COMMANDS_LOG}"
        )
        assert_no_matching_lines(
            debug_log.read_text(errors="replace"),
            GATHER_DEBUG_ERROR_PATTERNS,
            const_must_gather.GATHER_COMMANDS_LOG,
        )

    @tier2
    @polarion_id("OCS-XXXX")
    def test_noobaa_cli_diagnostics_collect(self, mcg_obj, tmp_path):
        """
        Verify that "noobaa diagnostics collect" produces a complete archive

        The command is client-side: it lists the NooBaa CRs, describes the
        resources and pulls the logs of every pod and container. It never execs
        into the hardened mcg-core container, so a non-empty log of each running
        mcg-core container in the archive is the hardening-specific signal.
        exec_mcg_cmd raises on a non-zero exit code.

        1. Discover the running mcg-core containers
        2. Collect the diagnostics into a temporary directory
        3. Verify the CLI reports the archive was saved, with no error lines
        4. Verify the archive has the NooBaa CR list files
        5. Verify the archive has a non-empty log of each running mcg-core container

        """
        # 1. Discover the running mcg-core containers
        runnable_containers, _ = MCG.get_mcg_core_image_containers()
        assert runnable_containers, "No running mcg-core container was found"

        # 2. Collect the diagnostics into a temporary directory
        result = mcg_obj.exec_mcg_cmd(
            f"diagnostics collect --dir {tmp_path}", cwd=tmp_path
        )

        # 3. Verify the CLI reports the archive was saved, with no error lines
        assert (
            DIAGNOSTICS_SAVED_MARKER in result.stderr
        ), f"The CLI did not report saving the archive:\n{result.stderr}"
        assert_no_matching_lines(
            result.stderr, CLI_ERROR_PATTERNS, "diagnostics collect output"
        )

        # 4. Verify the archive has the NooBaa CR list files
        archive = find_single_file(tmp_path, DIAGNOSTICS_ARCHIVE_GLOB)
        members = verify_diagnostics_archive(archive)
        logger.info(f"{archive.name} has {len(members)} files")

        # 5. Verify the archive has a non-empty log of each running mcg-core container
        # The init containers' logs (e.g. copy-leader-elect) are empty, so only the
        # logs of the containers that run the mcg-core image are asserted
        expected_logs = [
            f"{pod.name}-{container}.log" for pod, container in runnable_containers
        ]
        missing_logs = [name for name in expected_logs if not members.get(name)]
        assert (
            not missing_logs
        ), f"{archive.name} lacks or has empty logs of the containers: {missing_logs}"

    @tier2
    @polarion_id("OCS-XXXX")
    @pytest.mark.parametrize(
        argnames="command",
        argvalues=[
            pytest.param("diagnostics db-dump --dir {}", id="db-dump"),
            pytest.param(
                "diagnostics collect --db-dump --dir {}", id="collect-db-dump"
            ),
        ],
    )
    def test_noobaa_cli_db_dump(self, mcg_obj, tmp_path, command):
        """
        Verify that the NooBaa CLI DB dump completes and is a valid pg_dumpall

        The dump runs "pg_dumpall | gzip" in the primary CNPG DB pod. On failure
        the CLI logs an error but still exits with code 0, so the archive and the
        CLI output are asserted, not the exit code.

        The test is parametrized by the command that takes the dump. Step 2 runs
        the given command, and step 5 applies only to "diagnostics collect".

        1. Verify a primary NooBaa DB pod exists
        2. Run the dump command
        3. Verify the CLI reports the dump was saved, with no failure lines
        4. Verify the dump archive holds a pg_dumpall SQL file with the nbcore DB
        5. For "diagnostics collect", verify the diagnostics archive was also made

        """
        # 1. Verify a primary NooBaa DB pod exists
        get_primary_nb_db_pod()

        # 2. Run the dump command
        result = mcg_obj.exec_mcg_cmd(command.format(tmp_path), cwd=tmp_path)

        # 3. Verify the CLI reports the dump was saved, with no failure lines
        assert (
            DB_DUMP_SAVED_MARKER in result.stderr
        ), f"The CLI did not report saving the DB dump:\n{result.stderr}"
        assert_no_matching_lines(
            result.stderr, DB_DUMP_FAILURE_PATTERNS, "DB dump output"
        )

        # 4. Verify the dump archive holds a pg_dumpall SQL file with the nbcore DB
        archive = find_single_file(tmp_path, DB_DUMP_ARCHIVE_GLOB)
        sql = read_db_dump_sql(archive)
        logger.info(f"The SQL file in {archive.name} is {len(sql)} characters long")
        # The header comment is preceded by a bare "--" line
        assert (
            PG_DUMPALL_HEADER in sql[:200]
        ), f"{archive.name} does not start with a pg_dumpall header:\n{sql[:200]}"
        assert (
            f"CREATE DATABASE {constants.NOOBAA_DB_NAME}" in sql
        ), f"{archive.name} has no CREATE DATABASE {constants.NOOBAA_DB_NAME}"

        # 5. For "diagnostics collect", verify the diagnostics archive was also made
        if "collect" in command:
            verify_diagnostics_archive(
                find_single_file(tmp_path, DIAGNOSTICS_ARCHIVE_GLOB)
            )
