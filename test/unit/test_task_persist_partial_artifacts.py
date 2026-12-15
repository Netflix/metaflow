import os
import threading

import pytest

from metaflow import FlowSpec, step
from metaflow.datastore.artifacts.serializer import SerializerStore
from metaflow.datastore.exceptions import UnpicklableArtifactException
from metaflow.datastore.flow_datastore import FlowDataStore
from metaflow.event_logger import NullEventLogger
from metaflow.metaflow_environment import MetaflowEnvironment
from metaflow.monitor import NullMonitor
from metaflow.plugins.datastores.local_storage import LocalStorage
from metaflow.plugins.datastores.serializers.pickle_serializer import PickleSerializer
from metaflow.plugins.metadata_providers.local import LocalMetadataProvider
from metaflow.task import MetaflowTask


def _build_task(flow_cls, tmp_path, monkeypatch):
    ds_root = str(tmp_path / ".metaflow")
    os.makedirs(ds_root, exist_ok=True)
    monkeypatch.setattr(LocalStorage, "SYSROOT_VAR", str(tmp_path))
    monkeypatch.setattr(LocalStorage, "datastore_root", ds_root)
    # Isolate from test serializers registered at import time by other test modules.
    monkeypatch.setattr(
        SerializerStore,
        "get_ordered_serializers",
        classmethod(lambda cls: [PickleSerializer]),
    )
    flow = flow_cls(use_cli=False)
    env = MetaflowEnvironment(flow)
    event_logger = NullEventLogger()
    monitor = NullMonitor()
    metadata = LocalMetadataProvider(env, flow, event_logger, monitor)
    flow_datastore = FlowDataStore(
        flow_name=flow.name,
        environment=env,
        metadata=metadata,
        event_logger=event_logger,
        monitor=monitor,
        storage_impl=LocalStorage,
        ds_root=ds_root,
    )
    metadata.register_run_id("1")
    metadata.register_task_id("1", "_parameters", "0", 0)
    params_ds = flow_datastore.get_task_datastore(
        "1", "_parameters", "0", attempt=0, mode="w"
    )
    params_ds.init_task()
    params_ds.save_artifacts([("_foreach_stack", []), ("_graph_info", {})])
    params_ds.done()
    task = MetaflowTask(
        flow=flow,
        flow_datastore=flow_datastore,
        metadata=metadata,
        environment=env,
        console_logger=lambda *args, **kwargs: None,
        event_logger=event_logger,
        monitor=monitor,
        ubf_context=None,
    )
    return task, flow_datastore


def test_run_step_persists_picklable_artifacts_when_artifact_unpicklable(
    tmp_path, monkeypatch
):
    """Issue #1187: when persisting fails on an unpicklable artifact, all other
    picklable artifacts are still persisted, output.done() marks the attempt
    complete with _task_ok=False, and UnpicklableArtifactException is raised."""

    class PartialPersistFlow(FlowSpec):
        @step
        def start(self):
            self.a_good = "before"
            self.bad = threading.Lock()
            self.z_good = "after"
            self.next(self.end)

        @step
        def end(self):
            pass

    task, flow_datastore = _build_task(PartialPersistFlow, tmp_path, monkeypatch)

    with pytest.raises(UnpicklableArtifactException, match='named "bad"'):
        task.run_step(
            step_name="start",
            run_id="1",
            task_id="1",
            origin_run_id=None,
            input_paths=["1/_parameters/0"],
            split_index=None,
            retry_count=0,
            max_user_code_retries=0,
        )

    read_ds = flow_datastore.get_task_datastore("1", "start", "1", mode="r")
    assert read_ds["a_good"] == "before"
    assert read_ds["z_good"] == "after"
    assert "bad" not in read_ds
    assert read_ds["_task_ok"] is False
    assert read_ds["_success"] is False
    assert "Cannot pickle dump artifact" in str(read_ds["_exception"])


def test_run_step_persists_partial_artifacts_when_step_also_crashes(
    tmp_path, monkeypatch
):
    """When user code raises AND also leaves an unpicklable artifact, valid
    artifacts are still persisted and the original step exception is preserved."""

    class CrashAndUnpicklableFlow(FlowSpec):
        @step
        def start(self):
            self.a_good = 123
            self.bad = threading.Lock()
            self.z_good = 456
            raise RuntimeError("step exploded")

        @step
        def end(self):
            pass

    task, flow_datastore = _build_task(CrashAndUnpicklableFlow, tmp_path, monkeypatch)

    with pytest.raises(UnpicklableArtifactException, match='named "bad"'):
        task.run_step(
            step_name="start",
            run_id="1",
            task_id="1",
            origin_run_id=None,
            input_paths=["1/_parameters/0"],
            split_index=None,
            retry_count=0,
            max_user_code_retries=0,
        )

    read_ds = flow_datastore.get_task_datastore("1", "start", "1", mode="r")
    assert read_ds["a_good"] == 123
    assert read_ds["z_good"] == 456
    assert "bad" not in read_ds
    assert read_ds["_task_ok"] is False
    assert "step exploded" in str(read_ds["_exception"])


def test_run_step_removes_inherited_artifact_when_replacement_unpicklable(
    tmp_path, monkeypatch
):
    """Overwriting an inherited artifact with an unpicklable value must not
    expose the parent's value in the failed child task's datastore."""

    class InheritOverwriteFlow(FlowSpec):
        @step
        def start(self):
            self.shared = "parent_value"
            self.untouched = "keep_me"
            self.next(self.child)

        @step
        def child(self):
            self.shared = threading.Lock()
            self.next(self.end)

        @step
        def end(self):
            pass

    task, flow_datastore = _build_task(InheritOverwriteFlow, tmp_path, monkeypatch)
    task.run_step(
        step_name="start",
        run_id="1",
        task_id="1",
        origin_run_id=None,
        input_paths=["1/_parameters/0"],
        split_index=None,
        retry_count=0,
        max_user_code_retries=0,
    )

    child_task, _ = _build_task(InheritOverwriteFlow, tmp_path, monkeypatch)
    with pytest.raises(UnpicklableArtifactException, match='named "shared"'):
        child_task.run_step(
            step_name="child",
            run_id="1",
            task_id="2",
            origin_run_id=None,
            input_paths=["1/start/1"],
            split_index=None,
            retry_count=0,
            max_user_code_retries=0,
        )

    child_ds = flow_datastore.get_task_datastore("1", "child", "2", mode="r")
    assert "shared" not in child_ds
    assert child_ds["untouched"] == "keep_me"
    assert child_ds["_task_ok"] is False
    assert child_ds["_success"] is False


def test_run_step_skips_done_if_failed_status_save_errors(tmp_path, monkeypatch):
    """If rewriting _task_ok=False/_success=False hits a storage error after
    persist() failed, done() must not publish stale _task_ok=True/_success=True."""
    from metaflow.datastore.exceptions import DataException
    from metaflow.datastore.task_datastore import TaskDataStore

    class StatusSaveErrorFlow(FlowSpec):
        @step
        def start(self):
            self.a_good = "ok"
            self.bad = threading.Lock()
            self.next(self.end)

        @step
        def end(self):
            pass

    task, flow_datastore = _build_task(StatusSaveErrorFlow, tmp_path, monkeypatch)

    orig_save_artifacts = TaskDataStore.save_artifacts

    def flaky_save_artifacts(self, artifacts_iter, len_hint=0):
        if self._step_name == "start":
            if not getattr(self, "_first_start_call_done", False):
                self._first_start_call_done = True
                return orig_save_artifacts(self, artifacts_iter, len_hint=len_hint)
            raise RuntimeError("transient storage failure")
        return orig_save_artifacts(self, artifacts_iter, len_hint=len_hint)

    monkeypatch.setattr(TaskDataStore, "save_artifacts", flaky_save_artifacts)

    with pytest.raises(UnpicklableArtifactException, match='named "bad"'):
        task.run_step(
            step_name="start",
            run_id="1",
            task_id="1",
            origin_run_id=None,
            input_paths=["1/_parameters/0"],
            split_index=None,
            retry_count=0,
            max_user_code_retries=0,
        )

    with pytest.raises(DataException, match="No completed attempts"):
        flow_datastore.get_task_datastore("1", "start", "1", mode="r")
