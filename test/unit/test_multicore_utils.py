import os
import signal
import time
from unittest import mock

import pytest

from metaflow.multicore_utils import (
    MulticoreException,
    parallel_imap_unordered,
    parallel_map,
)


def test_parallel_map():
    assert parallel_map(lambda s: s.upper(), ["a", "b", "c", "d", "e", "f"]) == [
        "A",
        "B",
        "C",
        "D",
        "E",
        "F",
    ]


# --- cleanup behavior -------------------------------------------------------
#
# The helpers below let a test coordinate with forked workers through files in a
# temporary directory (workers run in separate processes, so they cannot share
# memory with the test).


def _wait_for(path, timeout=10):
    deadline = time.time() + timeout
    while not os.path.exists(path):
        if time.time() > deadline:
            raise AssertionError("timed out waiting for %s" % path)
        time.sleep(0.01)


def _read_pid(path):
    _wait_for(path)
    # the pid file is written in one go, but guard against a partial read
    for _ in range(100):
        with open(path) as f:
            content = f.read()
        if content:
            return int(content)
        time.sleep(0.01)
    raise AssertionError("empty pid file %s" % path)


def _announce(path):
    # write atomically so readers never see a partially written pid
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(str(os.getpid()))
    os.rename(tmp, path)


def _is_gone(pid):
    # A child that was terminated *and reaped* no longer exists. A child that
    # was left behind is either still running or a zombie; kill(pid, 0)
    # succeeds for both.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    return False


def _leftover_files(tmp_path):
    return sorted(
        p.name for p in tmp_path.iterdir() if p.name.startswith("parallel_map_")
    )


def _sibling_pid_file(tmp_path):
    return str(tmp_path / "sibling.pid")


def test_success_leaves_no_temp_files(tmp_path):
    res = parallel_map(lambda x: x * 2, range(10), max_parallel=3, dir=str(tmp_path))
    assert res == [x * 2 for x in range(10)]
    assert _leftover_files(tmp_path) == []


def test_worker_failure_stops_siblings_and_removes_temp_files(tmp_path):
    pid_file = _sibling_pid_file(tmp_path)

    def worker(i):
        if i == 0:
            # fail only once the sibling is definitely running
            _wait_for(pid_file)
            raise ValueError("boom")
        _announce(pid_file)
        time.sleep(60)

    it = parallel_imap_unordered(worker, [0, 1], max_parallel=2, dir=str(tmp_path))
    with pytest.raises(MulticoreException):
        list(it)

    assert _is_gone(_read_pid(pid_file))
    assert _leftover_files(tmp_path) == []


def test_close_stops_outstanding_workers_and_removes_temp_files(tmp_path):
    pid_file = _sibling_pid_file(tmp_path)

    def worker(i):
        if i == 0:
            _wait_for(pid_file)
            return "fast"
        _announce(pid_file)
        time.sleep(60)

    it = parallel_imap_unordered(worker, [0, 1], max_parallel=2, dir=str(tmp_path))
    assert next(it) == "fast"
    it.close()

    assert _is_gone(_read_pid(pid_file))
    assert _leftover_files(tmp_path) == []


def test_close_removes_temp_file_of_the_yielded_result(tmp_path):
    # Single worker: nothing else is outstanding, but the result file of the
    # worker whose result was just yielded must not be left behind either.
    it = parallel_imap_unordered(
        lambda x: x, [1, 2, 3], max_parallel=1, dir=str(tmp_path)
    )
    assert next(it) == 1
    it.close()
    assert _leftover_files(tmp_path) == []


def test_unpicklable_result_cleans_up(tmp_path):
    # The child cannot pickle a lambda and exits non-zero without writing a
    # result; its (empty) temp file must still be removed.
    it = parallel_imap_unordered(
        lambda x: (lambda: x), [1], max_parallel=1, dir=str(tmp_path)
    )
    with pytest.raises(MulticoreException):
        list(it)
    assert _leftover_files(tmp_path) == []


def test_worker_ignoring_sigterm_is_still_stopped(tmp_path):
    pid_file = _sibling_pid_file(tmp_path)

    def worker(i):
        if i == 0:
            _wait_for(pid_file)
            raise ValueError("boom")
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        _announce(pid_file)
        time.sleep(60)

    it = parallel_imap_unordered(worker, [0, 1], max_parallel=2, dir=str(tmp_path))
    start = time.time()
    with pytest.raises(MulticoreException):
        list(it)

    assert time.time() - start < 30
    assert _is_gone(_read_pid(pid_file))
    assert _leftover_files(tmp_path) == []


def test_spawn_failure_cleans_up_already_started_workers(tmp_path):
    real_fork = os.fork
    forked = []

    def flaky_fork():
        if len(forked) == 1:
            raise OSError("fork failed")
        pid = real_fork()
        if pid:
            # record the child's pid from the parent: the child itself may be
            # terminated before it gets to run any code of its own
            forked.append(pid)
        return pid

    with mock.patch("os.fork", flaky_fork):
        it = parallel_imap_unordered(
            lambda x: time.sleep(60), [0, 1], max_parallel=2, dir=str(tmp_path)
        )
        with pytest.raises(OSError):
            next(it)

    assert len(forked) == 1
    assert _is_gone(forked[0])
    assert _leftover_files(tmp_path) == []
