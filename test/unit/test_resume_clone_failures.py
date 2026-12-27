"""A resume that cannot clone a task must fail instead of finishing silently.

See GitHub issue #3595: the clone error was only logged, the run continued,
printed "Done!" and was marked successful without the task.
"""
from types import SimpleNamespace

import pytest

from metaflow import runtime as runtime_module
from metaflow.runtime import NativeRuntime


def _runtime():
    rt = NativeRuntime.__new__(NativeRuntime)
    rt._flow = SimpleNamespace(name="TestFlow")
    rt._clone_run_id = "origin-run"
    rt._run_id = "resumed-run"
    rt._cloned_tasks = []
    rt._clone_failures = []
    rt._is_cloned = {}
    rt._finished = {}
    rt._logger = lambda msg, system_msg=False: None
    rt._flow_datastore = None
    rt._metadata = None
    rt._origin_ds_set = None
    return rt


def test_clone_task_records_a_failure(monkeypatch):
    def boom(*args, **kwargs):
        raise IOError("datastore unavailable")

    monkeypatch.setattr(runtime_module, "clone_task_helper", boom)
    rt = _runtime()

    rt.clone_task("train", "task-1", "[0]", "[0]", (), (), None, generate_task_obj=False)

    assert [failure[:2] for failure in rt._clone_failures] == [("train", "task-1")]
    assert isinstance(rt._clone_failures[0][2], IOError)
    assert ("train", (), ()) not in rt._finished


def test_raise_on_clone_failures_names_the_first_failure():
    rt = _runtime()
    rt._clone_failures.append(("train", "task-1", IOError("datastore unavailable")))

    with pytest.raises(RuntimeError) as exc:
        rt._raise_on_clone_failures()

    message = str(exc.value)
    assert "origin-run" in message
    assert "train/task-1" in message
    assert "datastore unavailable" in message


def test_raise_on_clone_failures_is_quiet_when_every_task_cloned():
    assert _runtime()._raise_on_clone_failures() is None


def test_raise_on_clone_failures_marks_the_resume_failed_for_followers():
    # Followers poll for _resume_done, which is only written on success, so the
    # leader must leave a failure marker before it raises.
    rt = _runtime()
    marked = []
    rt._params_task = SimpleNamespace(mark_resume_failed=marked.append)
    rt._clone_failures.append(("train", "task-1", IOError("datastore unavailable")))

    with pytest.raises(RuntimeError):
        rt._raise_on_clone_failures()

    assert len(marked) == 1
    assert "train/task-1" in marked[0]


def test_raise_on_clone_failures_still_raises_if_marking_fails():
    rt = _runtime()

    def boom(_):
        raise RuntimeError("cannot write metadata")

    rt._params_task = SimpleNamespace(mark_resume_failed=boom)
    rt._clone_failures.append(("train", "task-1", IOError("datastore unavailable")))

    with pytest.raises(RuntimeError) as exc:
        rt._raise_on_clone_failures()

    assert "train/task-1" in str(exc.value)
