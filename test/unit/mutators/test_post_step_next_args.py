"""Tests for how post_step return values affect the self.next call.

These run real flows: the transition is recorded in the task process and only
checked later by the scheduler, in another process.
"""

import os

import pytest

from metaflow import Runner

FLOWS_DIR = os.path.join(os.path.dirname(__file__), "flows")


@pytest.fixture
def run_case(monkeypatch):
    """Run a flow with the decorators selected by case and return the run."""

    def _run_case(flow_file, case):
        # Runner imports the flow in this process too, so env= is not enough.
        monkeypatch.setenv("CASE", case)
        flow_path = os.path.join(FLOWS_DIR, flow_file)
        with Runner(flow_path, cwd=FLOWS_DIR).run() as running:
            return running.run

    return _run_case


@pytest.mark.parametrize("case", ["skip", "replace", "log_over_skip_generator"])
def test_default_post_step_keeps_skip(run_case, case):
    """The default post_step returns (None, None), which must not undo a skip."""
    run = run_case("skip_step_flow.py", case)
    assert run.successful
    assert "body_ran" not in run["start"].task.data


def test_swallowed_exception_still_calls_next(run_case):
    """A post_step returning (None, None) can still swallow an exception."""
    run = run_case("skip_step_flow.py", "swallow")
    assert run.successful
    assert run["start"].task.data.body_ran


@pytest.mark.parametrize(
    "case, expected",
    [
        ("log_over_first", [1]),
        ("last_over_first", [3]),
        ("default_over_first", [1, 2, 3]),
    ],
)
def test_outermost_override_wins(run_case, case, expected):
    """Only an explicit value from an outer post_step replaces an inner one."""
    run = run_case("foreach_override_flow.py", case)
    assert run.successful
    assert run["join"].task.data.seen == expected
