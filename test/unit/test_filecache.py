"""Regression tests for FileCache indexing/GC and atomic temp-file replacement."""

import os
from tempfile import NamedTemporaryFile

import pytest

from metaflow.client import filecache as filecache_mod
from metaflow.client.filecache import FileCache


def test_index_objects_counts_cached_and_blob_and_triggers_gc(monkeypatch, tmp_path):
    old_cached = tmp_path / "ds" / "aa" / "old.cached"
    old_blob = tmp_path / "ds" / "bb" / "old.blob"
    ignored = tmp_path / "ds" / "bb" / "note.tmp"
    for p, size in ((old_cached, 600_000), (old_blob, 600_000), (ignored, 50)):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * size)

    ctimes = {str(old_cached): 1.0, str(old_blob): 2.0}
    monkeypatch.setattr(filecache_mod.os.path, "getctime", lambda p: ctimes[p])
    monkeypatch.setattr(filecache_mod.time, "time", lambda: 100.0)

    fc = FileCache(cache_dir=str(tmp_path), max_size=1)
    fc._index_objects()

    assert len(fc._objects) == 2
    assert fc._total == 1_200_000

    new_blob = tmp_path / "ds" / "cc" / "fresh.blob"
    fc.create_file(str(new_blob), b"y" * 100)

    assert not old_cached.exists()
    assert old_blob.exists() and new_blob.exists() and ignored.exists()
    assert fc._total == 600_100


def test_create_file_closes_temp_handle_replaces_existing_and_cleans_on_error(
    monkeypatch, tmp_path
):
    opened_tmps = []
    real_ntf = NamedTemporaryFile
    real_replace = os.replace
    saw_closed_on_replace = []

    def tracked_ntf(*args, **kwargs):
        tmp = real_ntf(*args, **kwargs)
        opened_tmps.append(tmp)
        return tmp

    def checked_replace(src, dst):
        saw_closed_on_replace.append(opened_tmps[-1].file.closed)
        return real_replace(src, dst)

    monkeypatch.setattr(filecache_mod, "NamedTemporaryFile", tracked_ntf)
    monkeypatch.setattr(filecache_mod.os, "replace", checked_replace)

    fc = FileCache(cache_dir=str(tmp_path), max_size=10)
    target = tmp_path / "ds" / "aa" / "item.blob"

    fc.create_file(str(target), b"v1")
    fc.create_file(str(target), b"v2")

    assert saw_closed_on_replace == [True, True]
    assert fc.read_file(str(target)) == b"v2"

    def fail_replace(src, dst):
        assert opened_tmps[-1].file.closed
        raise PermissionError("simulated failure")

    monkeypatch.setattr(filecache_mod.os, "replace", fail_replace)
    with pytest.raises(PermissionError, match="simulated failure"):
        fc.create_file(str(target), b"v3")

    assert list(target.parent.glob("dlobj*")) == []
    assert fc.read_file(str(target)) == b"v2"
