import pytest

from metaflow.client.filecache import FileCache, TaskMetadataCache
from metaflow.datastore.exceptions import DataException
from metaflow.datastore.flow_datastore import FlowDataStore
from metaflow.plugins.datastores.local_storage import LocalStorage


def _make_cached_flow_ds(storage_root, cache_dir):
    flow_ds = FlowDataStore(
        "CachePoisonFlow",
        environment=None,
        storage_impl=LocalStorage,
        ds_root=str(storage_root),
    )
    cache = FileCache(cache_dir=str(cache_dir))
    flow_ds.set_metadata_cache(
        TaskMetadataCache(cache, "local", str(storage_root), "CachePoisonFlow")
    )
    return flow_ds, cache


def _write_completed_attempt(storage_root, run_id, step_name, task_id, attempt, val):
    writer_ds = FlowDataStore(
        "CachePoisonFlow",
        environment=None,
        storage_impl=LocalStorage,
        ds_root=str(storage_root),
    )
    ds = writer_ds.get_task_datastore(
        run_id, step_name, task_id, attempt=attempt, mode="w"
    )
    ds.init_task()
    ds.save_artifacts([("result", val)], len_hint=1)
    ds.done()


def test_unstarted_attempt_zero_does_not_poison_metadata_cache(tmp_path):
    storage_root = tmp_path / "storage"
    cache_dir = tmp_path / "cache"
    storage_root.mkdir()
    cache_dir.mkdir()

    reader1, _ = _make_cached_flow_ds(storage_root, cache_dir)
    unstarted = reader1.get_task_datastore(
        "run1", "start", "1", attempt=0, allow_not_done=False
    )
    assert unstarted.ds_metadata == {"objects": {}, "info": {}}
    assert unstarted._has_done_metadata is False
    assert list(cache_dir.rglob("*.cached")) == []

    # Once attempt 0 finishes, a separate process / FileCache instance must see it.
    _write_completed_attempt(storage_root, "run1", "start", "1", 0, "done_val")

    reader2, _ = _make_cached_flow_ds(storage_root, cache_dir)
    loaded = reader2.get_task_datastore(
        "run1", "start", "1", attempt=0, allow_not_done=False
    )
    assert loaded["result"] == "done_val"
    assert loaded._has_done_metadata is True
    assert len(list(cache_dir.rglob("*.cached"))) == 1

    # Subsequent reads should reuse the populated cache entry cleanly.
    reader3, _ = _make_cached_flow_ds(storage_root, cache_dir)
    cached = reader3.get_task_datastore(
        "run1", "start", "1", attempt=0, allow_not_done=False
    )
    assert cached["result"] == "done_val"


def test_unstarted_retry_attempt_does_not_poison_metadata_cache(tmp_path):
    storage_root = tmp_path / "storage"
    cache_dir = tmp_path / "cache"
    storage_root.mkdir()
    cache_dir.mkdir()

    _write_completed_attempt(storage_root, "run2", "step_a", "1", 0, "attempt0_val")

    reader1, _ = _make_cached_flow_ds(storage_root, cache_dir)
    # max_attempt is 0, so attempt=1 is > max_attempt and returns empty metadata.
    unstarted_retry = reader1.get_task_datastore(
        "run2", "step_a", "1", attempt=1, allow_not_done=False
    )
    assert unstarted_retry.ds_metadata == {"objects": {}, "info": {}}

    _write_completed_attempt(storage_root, "run2", "step_a", "1", 1, "attempt1_val")

    reader2, _ = _make_cached_flow_ds(storage_root, cache_dir)
    loaded_retry = reader2.get_task_datastore(
        "run2", "step_a", "1", attempt=1, allow_not_done=False
    )
    assert loaded_retry["result"] == "attempt1_val"


def test_write_mode_and_caller_metadata_do_not_poison_cache(tmp_path):
    storage_root = tmp_path / "storage"
    cache_dir = tmp_path / "cache"
    storage_root.mkdir()
    cache_dir.mkdir()

    cached_ds, _ = _make_cached_flow_ds(storage_root, cache_dir)
    writer = cached_ds.get_task_datastore("run3", "start", "1", attempt=0, mode="w")
    assert list(cache_dir.rglob("*.cached")) == []
    writer.init_task()
    writer.save_artifacts([("result", "from_writer")], len_hint=1)
    writer.done()

    # Mimic FileCache.get_log_size passing dummy empty data_metadata with attempt set.
    cached_ds.get_task_datastore(
        "run3",
        "start",
        "1",
        attempt=0,
        data_metadata={"objects": {}, "info": {}},
    )
    assert list(cache_dir.rglob("*.cached")) == []

    reader2, _ = _make_cached_flow_ds(storage_root, cache_dir)
    loaded = reader2.get_task_datastore(
        "run3", "start", "1", attempt=0, allow_not_done=False
    )
    assert loaded["result"] == "from_writer"


def test_inflight_attempt_raises_without_poisoning_cache(tmp_path):
    storage_root = tmp_path / "storage"
    cache_dir = tmp_path / "cache"
    storage_root.mkdir()
    cache_dir.mkdir()

    cached_ds, _ = _make_cached_flow_ds(storage_root, cache_dir)
    writer = cached_ds.get_task_datastore("run4", "start", "1", attempt=0, mode="w")
    writer.init_task()
    writer.save_artifacts([("result", "final_val")], len_hint=1)

    with pytest.raises(DataException, match="No completed attempts"):
        cached_ds.get_task_datastore(
            "run4", "start", "1", attempt=0, allow_not_done=False
        )

    writer.done()

    reader2, _ = _make_cached_flow_ds(storage_root, cache_dir)
    loaded = reader2.get_task_datastore(
        "run4", "start", "1", attempt=0, allow_not_done=False
    )
    assert loaded["result"] == "final_val"
