"""Regression tests for TaskMetadataCache poisoning on non-done task datastores (#3547)."""

from metaflow.datastore.flow_datastore import FlowDataStore
from metaflow.metaflow_environment import MetaflowEnvironment
from metaflow.plugins.datastores.local_storage import LocalStorage
from metaflow.plugins.metadata_providers.local import LocalMetadataProvider


class _DummyFlow:
    name = "TestFlow"


class _DictMetadataCache:
    def __init__(self):
        self.entries = {}
        self.store_calls = []

    def load_metadata(self, run_id, step_name, task_id, attempt):
        return self.entries.get((run_id, step_name, task_id, attempt))

    def store_metadata(self, run_id, step_name, task_id, attempt, metadata):
        key = (run_id, step_name, task_id, attempt)
        self.store_calls.append((key, metadata))
        self.entries[key] = metadata


def _make_flow_datastore(tmp_path, cache, monkeypatch):
    monkeypatch.setattr(LocalStorage, "datastore_root", str(tmp_path / "datastore"))
    env = MetaflowEnvironment(_DummyFlow())
    fds = FlowDataStore(
        flow_name="TestFlow",
        environment=env,
        metadata=LocalMetadataProvider(env, _DummyFlow(), None, None),
        storage_impl=LocalStorage,
    )
    fds.set_metadata_cache(cache)
    return fds


def test_unstarted_attempt_does_not_poison_metadata_cache(tmp_path, monkeypatch):
    cache = _DictMetadataCache()
    fds = _make_flow_datastore(tmp_path, cache, monkeypatch)

    # Reading an unstarted explicit attempt must not cache empty metadata.
    early_ds = fds.get_task_datastore("1", "start", "1", attempt=0, mode="r")
    assert early_ds.ds_metadata == {"objects": {}, "info": {}}
    assert cache.store_calls == []
    assert cache.load_metadata("1", "start", "1", 0) is None

    # Complete attempt 0 in storage and verify subsequent reads load and cache real metadata.
    writer = fds.get_task_datastore("1", "start", "1", attempt=0, mode="w")
    writer.init_task()
    writer.save_artifacts([("answer", 42)])
    writer.done()
    assert cache.store_calls == []

    fresh_fds = _make_flow_datastore(tmp_path, cache, monkeypatch)
    loaded_ds = fresh_fds.get_task_datastore("1", "start", "1", attempt=0, mode="r")
    assert loaded_ds["answer"] == 42
    assert len(cache.store_calls) == 1
    cached = cache.load_metadata("1", "start", "1", 0)
    assert cached is not None
    assert "answer" in cached["objects"]


def test_write_mode_and_caller_metadata_do_not_poison_cache(tmp_path, monkeypatch):
    cache = _DictMetadataCache()
    fds = _make_flow_datastore(tmp_path, cache, monkeypatch)

    # Write mode with explicit attempt must neither read nor write metadata cache.
    fds.get_task_datastore("2", "start", "1", attempt=0, mode="w")
    assert cache.store_calls == []

    # Caller-supplied placeholder data_metadata must not be persisted to cache.
    placeholder = {"objects": {}, "info": {}}
    fds.get_task_datastore(
        "2", "start", "1", attempt=0, data_metadata=placeholder, mode="r"
    )
    assert cache.store_calls == []


def test_bulk_get_task_datastores_populates_metadata_cache(tmp_path, monkeypatch):
    cache = _DictMetadataCache()
    fds = _make_flow_datastore(tmp_path, cache, monkeypatch)

    writer = fds.get_task_datastore("3", "start", "1", attempt=0, mode="w")
    writer.init_task()
    writer.save_artifacts([("bulk", "ok")])
    writer.done()

    fresh_fds = _make_flow_datastore(tmp_path, cache, monkeypatch)
    datastores = fresh_fds.get_task_datastores(run_id="3", steps=["start"])
    assert len(datastores) == 1
    assert datastores[0]["bulk"] == "ok"
    assert len(cache.store_calls) == 1
    cached = cache.load_metadata("3", "start", "1", 0)
    assert cached is not None
    assert "bulk" in cached["objects"]
