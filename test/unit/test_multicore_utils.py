import gc
import os
import sys
import time
import weakref
from types import SimpleNamespace

import pytest

import metaflow.multicore_utils as mu


class _Payload(object):
    pass


def _assert_no_children():
    with pytest.raises(ChildProcessError):
        os.waitpid(-1, os.WNOHANG)


def test_success_path_unchanged(tmp_path):
    res = sorted(mu.parallel_imap_unordered(lambda x: x * 2, range(6), 3, str(tmp_path)))
    assert res == [0, 2, 4, 6, 8, 10]
    assert os.listdir(tmp_path) == []
    _assert_no_children()


def test_child_failure_cleans_up_siblings(tmp_path):
    def func(x):
        if x == 0:
            raise RuntimeError("boom")
        time.sleep(30)

    start = time.monotonic()
    with pytest.raises(mu.MulticoreException):
        list(mu.parallel_imap_unordered(func, [0, 1, 2], 3, str(tmp_path)))
    assert time.monotonic() - start < 10
    assert os.listdir(tmp_path) == []
    _assert_no_children()


def test_generator_close_cleans_up(tmp_path):
    gen = mu.parallel_imap_unordered(
        lambda x: time.sleep(x) or x, [0, 30, 30], 3, str(tmp_path)
    )
    assert next(gen) == 0
    gen.close()
    assert os.listdir(tmp_path) == []
    _assert_no_children()


def test_terminate_children_uses_monotonic_only(tmp_path, monkeypatch):
    pid_info = mu._spawn(lambda x: time.sleep(30), 0, str(tmp_path))
    # Fake clock module without time.time(): any wall-clock use fails loudly
    monkeypatch.setattr(
        mu, "time", SimpleNamespace(monotonic=time.monotonic, sleep=time.sleep)
    )
    mu._terminate_children([pid_info])
    mu._remove_file(pid_info[1])
    _assert_no_children()


@pytest.mark.parametrize("failing", ["stdout", "stderr"])
def test_flush_failure_removes_temp_file(tmp_path, monkeypatch, failing):
    class _Failing(object):
        def flush(self):
            raise OSError("flush failed")

    monkeypatch.setattr(sys, failing, _Failing())
    with pytest.raises(OSError):
        mu._spawn(lambda x: x, 0, str(tmp_path))
    monkeypatch.undo()
    assert os.listdir(tmp_path) == []


def test_result_not_retained_when_spawning_next(tmp_path, monkeypatch):
    gen = mu.parallel_imap_unordered(lambda x: _Payload(), [0, 1], 1, str(tmp_path))
    item = next(gen)
    ref = weakref.ref(item)
    del item

    real_spawn = mu._spawn
    released = []

    def checking_spawn(*args, **kwargs):
        gc.collect()
        released.append(ref() is None)
        return real_spawn(*args, **kwargs)

    monkeypatch.setattr(mu, "_spawn", checking_spawn)
    list(gen)
    assert released == [True]