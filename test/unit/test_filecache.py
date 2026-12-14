import os

import pytest

from metaflow.client import filecache as filecache_mod
from metaflow.client.filecache import FileCache


def test_index_objects_indexes_cached_and_blob_for_gc(monkeypatch, tmp_path):
    old_cached = tmp_path / "ds" / "aa" / "old.cached"
    old_blob = tmp_path / "ds" / "bb" / "old.blob"
    ignored = tmp_path / "ds" / "bb" / "note.tmp"
    for p, size in ((old_cached, 600_000), (old_blob, 600_000), (ignored, 50)):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(b"x" * size)

    ctimes = {str(old_cached): 0.0, str(old_blob): 1.0}
    monkeypatch.setattr(
        filecache_mod.os.path, "getctime", lambda p: ctimes.get(p, 100.0)
    )
    monkeypatch.setattr(filecache_mod.time, "time", lambda: 100.0)

    new_blob = tmp_path / "ds" / "cc" / "new.blob"
    fc = FileCache(cache_dir=str(tmp_path), max_size=1)
    fc.create_file(str(new_blob), b"y" * 500_000)

    assert not old_cached.exists()
    assert not old_blob.exists()
    assert new_blob.exists()
    assert ignored.exists()


def test_create_file_closes_tmpfile_before_rename_and_unlink(monkeypatch, tmp_path):
    opened = []
    states = []
    real_ntf = filecache_mod.NamedTemporaryFile
    real_rename = os.rename
    real_unlink = os.unlink

    def fake_ntf(*args, **kwargs):
        f = real_ntf(*args, **kwargs)
        opened.append(f)
        return f

    def fake_rename(src, dst):
        states.append(("rename", opened[-1].closed))
        real_rename(src, dst)

    def fake_unlink(p):
        states.append(("unlink", opened[-1].closed))
        real_unlink(p)

    monkeypatch.setattr(filecache_mod, "NamedTemporaryFile", fake_ntf)
    monkeypatch.setattr(filecache_mod.os, "rename", fake_rename)
    monkeypatch.setattr(filecache_mod.os, "unlink", fake_unlink)

    fc = FileCache(cache_dir=str(tmp_path), max_size=10)
    target = tmp_path / "ds" / "aa" / "ok.blob"
    fc.create_file(str(target), b"hello")
    assert states == [("rename", True)]
    assert target.read_bytes() == b"hello"

    def fail_write(_value):
        raise RuntimeError("boom")

    def failing_ntf(*args, **kwargs):
        f = fake_ntf(*args, **kwargs)
        monkeypatch.setattr(f, "write", fail_write)
        return f

    monkeypatch.setattr(filecache_mod, "NamedTemporaryFile", failing_ntf)
    with pytest.raises(RuntimeError, match="boom"):
        fc.create_file(str(tmp_path / "ds" / "aa" / "fail.blob"), b"hello")
    assert states == [("rename", True), ("unlink", True)]
    assert [p.name for p in target.parent.iterdir()] == ["ok.blob"]


@pytest.mark.parametrize("failing_stat", ["getctime", "getsize"])
def test_index_objects_skips_disappeared_files(monkeypatch, tmp_path, failing_stat):
    gone = tmp_path / "ds" / "aa" / "gone.blob"
    keep = tmp_path / "ds" / "bb" / "keep.cached"
    for p, data in ((gone, b"vanish"), (keep, b"keep")):
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)

    real_fn = getattr(os.path, failing_stat)

    def delete_then_stat(p):
        if p == str(gone):
            os.unlink(p)
        return real_fn(p)

    monkeypatch.setattr(filecache_mod.os.path, failing_stat, delete_then_stat)

    fc = FileCache(cache_dir=str(tmp_path), max_size=10)
    fc._index_objects()

    assert fc._total == len(b"keep")
    assert [path for _, _, path in fc._objects] == [str(keep)]
