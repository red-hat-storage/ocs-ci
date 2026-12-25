"""
Unit tests for ocs_ci.utility.phased_gates.
"""

import json
import logging
import os
import stat
from unittest.mock import patch

import pytest

from ocs_ci.utility import phased_gates

REPORT = {
    "rule_sets": {
        "phased_gates": {
            "node_metadata": {"is_directory": True, "key": None},
            "check_a": {
                "node_metadata": {
                    "is_directory": False,
                    "number": "4.2.1.2.1",
                    "name": "ODF Minimum Version",
                    "response_type": "warning",
                },
                "result": [
                    {"message": "Checking", "name": None, "response_type": None},
                    {
                        "message": "- reason: version is old",
                        "name": "ODF minimum version",
                        "response_type": "warning",
                    },
                ],
            },
            "check_b": {
                "node_metadata": {
                    "is_directory": False,
                    "number": "4.2.2.3.1.1",
                    "name": "RBD",
                    "response_type": "fail",
                },
                "result": [],
            },
            "check_c": {
                "node_metadata": {
                    "is_directory": False,
                    "number": "4.2.1.1.1",
                    "name": "Identification",
                    "response_type": "pass",
                },
                "result": [],
            },
        }
    }
}


def _settings(tmp_path, **kwargs):
    cfg = {"enabled": True, "print_summary": True, "path": str(tmp_path)}
    cfg.update(kwargs)
    return patch.dict(phased_gates.config.REPORTING, {"phased_gates": cfg})


def _fake_insights(tmp_path, body):
    """
    Create fake `insights` executable in <tmp_path>/venv/bin.
    """
    bin_dir = tmp_path / "venv" / "bin"
    bin_dir.mkdir(parents=True)
    insights = bin_dir / "insights"
    insights.write_text(body)
    insights.chmod(insights.stat().st_mode | stat.S_IEXEC)
    return insights


def test_strip_ansi():
    assert phased_gates.strip_ansi("\x1b[32m[pass]\x1b[0m ok") == "[pass] ok"


def test_summarize_report():
    counts, hits = phased_gates.summarize_report(REPORT)
    assert counts == {"warning": 1, "fail": 1, "pass": 1}
    # failures first
    assert hits[0][0] == "fail"
    assert hits[1] == (
        "warning",
        "4.2.1.2.1",
        "ODF Minimum Version",
        "ODF minimum version: reason: version is old",
    )


def test_format_summary():
    counts, hits = phased_gates.summarize_report(REPORT)
    text = phased_gates.format_summary(counts, hits, "/logs/pg", cluster_name="c1")
    assert "(cluster c1)" in text
    assert "Passed: 1, Failed: 1, Warning: 1" in text
    assert "[WARNING] 4.2.1.2.1 ODF Minimum Version" in text
    assert "Full reports: /logs/pg" in text


def test_disabled_does_nothing(tmp_path):
    with (
        _settings(tmp_path, enabled=False),
        patch("ocs_ci.utility.phased_gates.subprocess.run") as run,
    ):
        phased_gates.run_phased_gates_odf(str(tmp_path), str(tmp_path / "out"))
    run.assert_not_called()


def test_missing_tool_is_skipped(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    with _settings(tmp_path):
        phased_gates.run_phased_gates_odf(str(tmp_path), str(tmp_path / "out"))
    assert "Phased Gates are not available" in caplog.text
    assert not (tmp_path / "out").exists()


def test_successful_run(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    report = json.dumps(REPORT)
    # fake tool prints colored markdown or the json report depending on -f
    _fake_insights(
        tmp_path,
        "#!/bin/sh\n"
        'case "$*" in\n'
        f"  *pgjson*) echo '{report}' ;;\n"
        "  *) printf '\\033[32m[pass]\\033[0m md\\n' ;;\n"
        "esac\n",
    )
    mg_dir = tmp_path / "mg"
    mg_dir.mkdir()
    out = tmp_path / "out"
    with _settings(tmp_path):
        phased_gates.run_phased_gates_odf(str(mg_dir), str(out), cluster_name="c1")
    assert json.loads((out / phased_gates.JSON_REPORT).read_text()) == REPORT
    assert (out / phased_gates.MARKDOWN_REPORT).read_text() == "[pass] md\n"
    assert "Phased Gates ODF checks summary (cluster c1)" in caplog.text
    assert "[FAIL] 4.2.2.3.1.1 RBD" in caplog.text


def test_summary_can_be_disabled(tmp_path, caplog):
    caplog.set_level(logging.INFO)
    _fake_insights(tmp_path, f"#!/bin/sh\necho '{json.dumps(REPORT)}'\n")
    mg_dir = tmp_path / "mg"
    mg_dir.mkdir()
    with _settings(tmp_path, print_summary=False):
        phased_gates.run_phased_gates_odf(str(mg_dir), str(tmp_path / "out"))
    assert os.path.isfile(tmp_path / "out" / phased_gates.JSON_REPORT)
    assert "checks summary" not in caplog.text


@pytest.mark.parametrize(
    "script",
    [
        "#!/bin/sh\necho boom >&2\nexit 3\n",
        "#!/bin/sh\necho 'not a json'\n",
        "#!/bin/sh\nsleep 5\n",
    ],
    ids=["exit-code", "invalid-json", "timeout"],
)
def test_failures_never_raise(tmp_path, caplog, script):
    caplog.set_level(logging.INFO)
    _fake_insights(tmp_path, script)
    mg_dir = tmp_path / "mg"
    mg_dir.mkdir()
    with _settings(tmp_path, timeout=1):
        phased_gates.run_phased_gates_odf(str(mg_dir), str(tmp_path / "out"))
    assert "(ignored)" in caplog.text
