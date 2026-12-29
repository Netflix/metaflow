"""
Tests for configs of a resumed run.

`resume --origin-run-id=<id>` used to load the configs of the latest run instead of
the named one, because the configs are loaded from the raw CLI arguments before the
subcommand is parsed, and only the `--origin-run-id <id>` spelling was recognised.
"""

import os
import shutil
import subprocess
import sys

import pytest

FLOWS_DIR = os.path.join(os.path.dirname(__file__), "flows")
FLOW_FILE = "config_resume_flow.py"


def _run(flow_dir, *args):
    result = subprocess.run(
        [sys.executable, FLOW_FILE, *args],
        cwd=flow_dir,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout + result.stderr


@pytest.mark.parametrize("separator", ["=", " "])
def test_resume_uses_configs_of_the_origin_run(tmp_path, separator):
    shutil.copy(os.path.join(FLOWS_DIR, FLOW_FILE), tmp_path / FLOW_FILE)

    # A run with config A, whose run id we keep, then a later run with config B, so
    # that the latest run and the origin run disagree.
    _run(
        tmp_path,
        "--config-value",
        "cfg",
        '{"model": "A"}',
        "run",
        "--run-id-file",
        "origin_run_id.txt",
    )
    with open(tmp_path / "origin_run_id.txt") as f:
        origin_run_id = f.read().strip()
    _run(tmp_path, "--config-value", "cfg", '{"model": "B"}', "run")

    if separator == "=":
        origin_arg = ["--origin-run-id=%s" % origin_run_id]
    else:
        origin_arg = ["--origin-run-id", origin_run_id]

    output = _run(tmp_path, "resume", *origin_arg, "train")

    assert "RESULT config=A decorator=A" in output
