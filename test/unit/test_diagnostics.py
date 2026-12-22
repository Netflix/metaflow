from types import SimpleNamespace

import pytest

from metaflow._vendor.click.testing import CliRunner
from metaflow.diagnostics import (
    DiagnosticReport,
    WorkflowNoFailure,
    WorkflowRunNotFound,
    classify_error,
    diagnose_run,
    validate_run_id,
)
from metaflow.plugins.diagnose_cli import cli as diagnose_cli


class MockTask:
    def __init__(self, task_id, successful=True, finished=True, exception=None, stderr=""):
        self.id = task_id
        self.successful = successful
        self.finished = finished
        self.exception = exception
        self.stderr = stderr
        self.stdout = ""


class MockStep:
    def __init__(self, step_id, tasks, parents=None, children=None):
        self.id = step_id
        self._tasks = tasks
        self.parent_steps = iter(parents or [])
        self.child_steps = iter(children or [])

    def __iter__(self):
        return iter(self._tasks)


class MockRun:
    def __init__(self, steps):
        self._steps = {step.id: step for step in steps}

    def __iter__(self):
        return iter(self._steps.values())

    def __getitem__(self, step_id):
        return self._steps[step_id]


def make_failed_run(stderr="MemoryError: unable to allocate"):
    upstream = MockStep("prepare", [MockTask("prepare-task")])
    failed_task = MockTask(
        "train-task",
        successful=False,
        finished=True,
        exception=MemoryError("unable to allocate"),
        stderr=stderr,
    )
    failed = MockStep("train", [failed_task], parents=[upstream])
    downstream = MockStep("evaluate", [], parents=[failed])
    upstream.child_steps = iter([failed])
    failed.child_steps = iter([downstream])
    return MockRun([upstream, failed, downstream]), failed_task


def test_successful_failed_task_identification():
    run, task = make_failed_run()
    report = diagnose_run(run, "12345")
    assert report.failed_step == "train"
    assert report.failed_task == "train-task"


@pytest.mark.parametrize(
    "error_text,exception,category",
    [
        ("MemoryError: not enough memory", MemoryError(), "Memory failure"),
        ("FileNotFoundError: missing.csv", FileNotFoundError(), "Missing file"),
        ("TimeoutError: exceeded limit", TimeoutError(), "Execution timeout"),
        ("PermissionError: denied", PermissionError(), "Permission failure"),
        ("ConnectionError: refused", ConnectionError(), "Network connection failure"),
        ("RuntimeError: unexpected", RuntimeError(), "Unknown failure"),
    ],
)
def test_failure_classification(error_text, exception, category):
    assert classify_error(error_text, exception)[0] == category


def test_upstream_dependency_tracing():
    run, _ = make_failed_run()
    report = diagnose_run(run, "12345")
    assert report.upstream_dependencies == ["prepare"]


def test_downstream_affected_tasks_identification():
    run, _ = make_failed_run()
    report = diagnose_run(run, "12345")
    assert report.downstream_affected_steps == ["evaluate (unexecuted)"]


def test_missing_run_id_validation():
    with pytest.raises(ValueError):
        validate_run_id("")


def test_missing_workflow_run():
    with pytest.raises(WorkflowRunNotFound):
        diagnose_run(None, "12345")


def test_workflow_with_no_failures():
    run = MockRun([MockStep("start", [MockTask("start-task")])])
    with pytest.raises(WorkflowNoFailure):
        diagnose_run(run, "12345")


def test_empty_or_unavailable_logs():
    run, task = make_failed_run("")
    task.exception = None
    report = diagnose_run(run, "12345")
    assert report.error_summary == "No error details were available."
    assert report.category == "Unknown failure"


def test_diagnose_cli_success(monkeypatch):
    run, _ = make_failed_run()
    monkeypatch.setattr(
        "metaflow.client.core.Run",
        lambda *args, **kwargs: run,
    )
    obj = SimpleNamespace(flow=SimpleNamespace(name="ExampleFlow"))
    result = CliRunner().invoke(
        diagnose_cli,
        ["diagnose", "--run-id", "12345"],
        obj=obj,
    )
    assert result.exit_code == 0
    assert "Workflow Diagnostic Report" in result.output
    assert "Failed step: train" in result.output


def test_diagnose_cli_missing_run(monkeypatch):
    monkeypatch.setattr(
        "metaflow.client.core.Run",
        lambda *args, **kwargs: (_ for _ in ()).throw(KeyError("missing")),
    )
    obj = SimpleNamespace(flow=SimpleNamespace(name="ExampleFlow"))
    result = CliRunner().invoke(
        diagnose_cli,
        ["diagnose", "--run-id", "12345"],
        obj=obj,
    )
    assert result.exit_code != 0
    assert "not found" in result.output.lower()


def test_diagnose_cli_no_failures(monkeypatch):
    run = MockRun([MockStep("start", [MockTask("start-task")])])
    monkeypatch.setattr("metaflow.client.core.Run", lambda *args, **kwargs: run)
    obj = SimpleNamespace(flow=SimpleNamespace(name="ExampleFlow"))
    result = CliRunner().invoke(
        diagnose_cli,
        ["diagnose", "--run-id", "12345"],
        obj=obj,
    )
    assert result.exit_code != 0
    assert "without a failed task" in result.output.lower()


def test_existing_plugin_registration():
    from metaflow.plugins import get_plugin_cli_path

    assert "diagnose" in get_plugin_cli_path()
