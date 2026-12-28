"""A resume that cannot clone a task must fail instead of finishing silently.

See GitHub issue #3595: the clone error was only logged, the run continued,
printed "Done!" and was marked successful without the task.
"""

from types import SimpleNamespace

import pytest

from metaflow import runtime as runtime_module
from metaflow.runtime import NativeRuntime, Task


def _task():
    return Task.__new__(Task)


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

    rt.clone_task(
        "train", "task-1", "[0]", "[0]", (), (), None, generate_task_obj=False
    )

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


def _follower_ds(state=None, done=False, failed=False):
    return SimpleNamespace(
        load_metadata=lambda names, add_attempt=True: {name: state for name in names},
        has_metadata=lambda name, add_attempt=True: (
            done if name == "_resume_done" else failed
        ),
    )


def test_read_resume_state_lets_a_failure_override_an_earlier_success():
    # Repeating --reentrant --clone-only for the same run and identifier leaves
    # _resume_done from the first attempt behind, so a follower that only reads
    # the markers would report the failed retry as a success.
    ds = _follower_ds(state="failed", done=True, failed=True)

    assert _task()._read_resume_state(ds) == "failed"


def test_read_resume_state_lets_a_later_success_override_an_earlier_failure():
    ds = _follower_ds(state="done", done=True, failed=True)

    assert _task()._read_resume_state(ds) == "done"


def test_read_resume_state_falls_back_to_the_markers_of_an_older_leader():
    assert _task()._read_resume_state(_follower_ds(done=True)) == "done"
    assert _task()._read_resume_state(_follower_ds(failed=True)) == "failed"
    assert _task()._read_resume_state(_follower_ds()) is None


def test_marking_the_resume_publishes_the_state_key():
    saved = []
    rt = _task()
    rt.step = "_parameters"
    rt._is_resume_leader = True
    rt._ds = SimpleNamespace(
        _dangerous_save_metadata_post_done=lambda contents, add_attempt=True: saved.append(
            contents
        )
    )

    rt.mark_resume_done()
    rt.mark_resume_failed("datastore unavailable")

    assert saved[0]["_resume_state"] == "done"
    assert saved[1]["_resume_state"] == "failed"
    assert saved[1]["_resume_failed"] == "datastore unavailable"
    # The entries are written one after the other, so the state key has to be
    # the first one: a partial write then leaves the older marker behind, not
    # an older state that a follower would read as the current one.
    assert list(saved[0])[0] == "_resume_state"
    assert list(saved[1])[0] == "_resume_state"
