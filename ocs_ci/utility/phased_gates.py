"""
Optional integration with the Red Hat internal "Phased Gates" Insights rules.

The Phased Gates repository (https://gitlab.cee.redhat.com/support-insights/phased-gates)
is Red Hat internal and reachable only from the Red Hat network, so it is NOT a
dependency of ocs-ci. If it is checked out (together with its own virtual
environment) under ``external/phased-gates``, the rules are executed against the
ODF must-gather right after it is collected (and before it is packed into a
tarball). Otherwise this module silently does nothing.

Everything here is best effort: no exception ever leaves the public entry point,
so a problem with Phased Gates can never fail a test run or log collection.

Expected layout (created e.g. by the ocs4-jenkins pipeline)::

    external/phased-gates/            <- git clone of phased-gates
    external/phased-gates/venv/       <- virtualenv with its requirements installed

Configuration (``REPORTING["phased_gates"]`` in the ocs-ci config)::

    enabled (bool): run the rules after ODF must-gather collection
    print_summary (bool): log the short result summary
    path (str): checkout location, default ``external/phased-gates``
    insights_cmd (str): ``insights`` executable, default ``<path>/venv/bin/insights``
    timeout (int): timeout in seconds for each ``insights run`` invocation
"""

import json
import logging
import os
import re
import subprocess

from ocs_ci.framework import config
from ocs_ci.ocs import constants

log = logging.getLogger(__name__)

PG_DIR_NAME = "phased-gates"
PG_REPOSITORY = "https://gitlab.cee.redhat.com/support-insights/phased-gates.git"
ODF_RULES_PACKAGE = "phased_gates.must_gather.checks_4_layered_products.checks_4_2_odf"
DEFAULT_TIMEOUT = 300
# Reports are written in a directory next to the must-gather directory, because
# the must-gather directory itself is deleted after it is packed.
REPORT_DIR_NAME = "phased_gates"
JSON_REPORT = "phased_gates_report.json"
MARKDOWN_REPORT = "phased_gates_report.md"
# Response types shown in the summary together with their counts
SUMMARY_TYPES = (
    ("pass", "Passed"),
    ("fail", "Failed"),
    ("warning", "Warning"),
    ("info", "Info"),
    ("NA", "N/A"),
    ("skip_with_content", "Skipped"),
)
HIT_TYPES = ("fail", "warning")
MAX_HIT_LINES = 50

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def strip_ansi(text):
    """
    Remove ANSI escape (color) sequences from the text.

    Args:
        text (str): text which might contain ANSI escape sequences

    Returns:
        str: text without ANSI escape sequences

    """
    return ANSI_ESCAPE_RE.sub("", text)


def get_settings():
    """
    Get Phased Gates settings from the config with defaults applied.

    Returns:
        dict: settings with keys enabled, print_summary, path, insights_cmd, timeout

    """
    user_cfg = config.REPORTING.get("phased_gates") or {}
    path = user_cfg.get("path") or os.path.join(constants.EXTERNAL_DIR, PG_DIR_NAME)
    path = os.path.abspath(os.path.expanduser(path))
    insights_cmd = user_cfg.get("insights_cmd") or os.path.join(
        path, "venv", "bin", "insights"
    )
    return {
        "enabled": bool(user_cfg.get("enabled", False)),
        "print_summary": bool(user_cfg.get("print_summary", False)),
        "path": path,
        "insights_cmd": os.path.expanduser(insights_cmd),
        "timeout": int(user_cfg.get("timeout") or DEFAULT_TIMEOUT),
    }


def _run_insights(settings, output_format, mg_dir, output_path):
    """
    Run the ODF Phased Gates rules against must-gather and save the output.

    Args:
        settings (dict): settings returned by get_settings
        output_format (str): formatter, e.g. formats.pgjson
        mg_dir (str): must-gather directory
        output_path (str): file where to store the (ANSI stripped) output

    Raises:
        subprocess.CalledProcessError: if the command fails
        subprocess.TimeoutExpired: if the command takes too long

    """
    cmd = [
        settings["insights_cmd"],
        "run",
        "-p",
        ODF_RULES_PACKAGE,
        "-f",
        output_format,
        mg_dir,
    ]
    env = os.environ.copy()
    # Use the checked out sources (and not a possibly stale installed copy)
    env["PYTHONPATH"] = os.pathsep.join(
        [settings["path"]] + ([env["PYTHONPATH"]] if env.get("PYTHONPATH") else [])
    )
    log.info(f"Running Phased Gates ({output_format}): {' '.join(cmd)}")
    result = subprocess.run(
        cmd,
        cwd=settings["path"],
        env=env,
        capture_output=True,
        text=True,
        timeout=settings["timeout"],
        check=True,
    )
    with open(output_path, "w") as fd:
        fd.write(strip_ansi(result.stdout))


def _iter_rule_nodes(node):
    """
    Iterate over rule result nodes (not directories) of the JSON report.

    Args:
        node (dict): part of the JSON report ("rule_sets")

    Yields:
        dict: rule result node with ``node_metadata``

    """
    if not isinstance(node, dict):
        return
    metadata = node.get("node_metadata")
    if isinstance(metadata, dict) and not metadata.get("is_directory"):
        yield node
    for key, value in node.items():
        if key != "node_metadata":
            yield from _iter_rule_nodes(value)


def summarize_report(report):
    """
    Create short summary of the JSON report.

    Args:
        report (dict): loaded content of the JSON report

    Returns:
        tuple: (counts, hits) where counts is a dict response type -> number of
            rules and hits is a list of (response_type, rule_number, rule_name,
            message) for every fail/warning message

    """
    counts = {}
    hits = []
    for node in _iter_rule_nodes(report.get("rule_sets", {})):
        metadata = node["node_metadata"]
        response_type = metadata.get("response_type")
        counts[response_type] = counts.get(response_type, 0) + 1
        if response_type not in HIT_TYPES:
            continue
        result = node.get("result")
        found = False
        for entry in result if isinstance(result, list) else []:
            if entry.get("response_type") in HIT_TYPES:
                found = True
                name = (entry.get("name") or "").rstrip(": ")
                message = str(entry.get("message") or "").lstrip("- ").strip()
                hits.append(
                    (
                        entry["response_type"],
                        metadata.get("number"),
                        metadata.get("name"),
                        f"{name}: {message}" if name else message,
                    )
                )
        if not found:
            hits.append(
                (response_type, metadata.get("number"), metadata.get("name"), "")
            )
    hits.sort(key=lambda h: (h[0] != "fail", str(h[1])))
    return counts, hits


def format_summary(counts, hits, report_dir=None, cluster_name=None):
    """
    Format the summary as a plain text (no colors).

    Args:
        counts (dict): response type -> number of rules
        hits (list): fail/warning hits as returned by summarize_report
        report_dir (str): directory with full reports to mention
        cluster_name (str): name of the cluster to mention in the header

    Returns:
        str: the formatted summary

    """
    header = "Phased Gates ODF checks summary"
    if cluster_name:
        header += f" (cluster {cluster_name})"
    lines = [header]
    lines.append(
        ", ".join(f"{label}: {counts.get(key, 0)}" for key, label in SUMMARY_TYPES)
    )
    for response_type, number, name, message in hits[:MAX_HIT_LINES]:
        text = f"  [{response_type.upper()}] {number} {name}"
        if message:
            text += f" - {message}"
        lines.append(text)
    if len(hits) > MAX_HIT_LINES:
        lines.append(f"  ... and {len(hits) - MAX_HIT_LINES} more, see the full report")
    if report_dir:
        lines.append(f"Full reports: {report_dir}")
    return "\n".join(lines)


def run_phased_gates_odf(mg_dir, report_dir, cluster_name=None):
    """
    Run the ODF Phased Gates rules against the collected ODF must-gather.

    This function never raises. If anything goes wrong, a warning with the reason
    is logged and the execution continues.

    Args:
        mg_dir (str): directory with the collected ODF must-gather
        report_dir (str): directory where the reports will be stored
        cluster_name (str): cluster name used in the console summary

    """
    try:
        settings = get_settings()
        if not settings["enabled"]:
            log.debug("Phased Gates integration is disabled, skipping.")
            return
        if not os.path.isfile(settings["insights_cmd"]) or not os.access(
            settings["insights_cmd"], os.X_OK
        ):
            log.info(
                "Phased Gates are not available ('insights' not found at "
                f"{settings['insights_cmd']}), skipping. Clone {PG_REPOSITORY} to "
                f"{settings['path']} and install it in its 'venv' to enable it."
            )
            return
        if not os.path.isdir(mg_dir):
            log.warning(f"Phased Gates: must-gather {mg_dir} not found, skipping.")
            return
        os.makedirs(report_dir, exist_ok=True)
        json_path = os.path.join(report_dir, JSON_REPORT)
        _run_insights(settings, "formats.pgjson", mg_dir, json_path)
        try:
            _run_insights(
                settings,
                "formats.pgmarkdown",
                mg_dir,
                os.path.join(report_dir, MARKDOWN_REPORT),
            )
        except Exception as ex:
            log.warning(f"Phased Gates: failed to create the markdown report: {ex}")
        log.info(f"Phased Gates reports stored in {report_dir}")
        if settings["print_summary"]:
            with open(json_path) as fd:
                counts, hits = summarize_report(json.load(fd))
            log.info(
                "\n"
                + format_summary(counts, hits, report_dir, cluster_name=cluster_name)
            )
    except subprocess.CalledProcessError as ex:
        log.warning(
            f"Phased Gates run failed (ignored): exit code {ex.returncode}, "
            f"stderr: {strip_ansi(ex.stderr or '')[-500:]}"
        )
    except subprocess.TimeoutExpired as ex:
        log.warning(f"Phased Gates run timed out after {ex.timeout}s (ignored).")
    except Exception as ex:
        log.warning(f"Phased Gates run failed (ignored): {type(ex).__name__}: {ex}")
