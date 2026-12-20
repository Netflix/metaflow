import os
import time

import pytest

from metaflow.multicore_utils import (
    MulticoreException,
    parallel_imap_unordered,
    parallel_map,
)


def _record_pid(pid_file):
    with open(pid_file, "a") as f:
        f.write("%d\n" % os.getpid())


def _is_running(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    try:
        reaped_pid, _ = os.waitpid(pid, os.WNOHANG)
    except ChildProcessError:
        return False
    return reaped_pid == 0


def _read_pids(pid_file, expected):
    deadline = time.time() + 10
    while time.time() < deadline:
        if os.path.exists(pid_file):
            with open(pid_file) as f:
                pids = [int(line) for line in f.read().splitlines() if line]
            if len(pids) >= expected:
                return pids
        time.sleep(0.05)
    raise AssertionError("timed out waiting for %d worker pids" % expected)


def _sleep_task(arg):
    pid_file, delay = arg
    _record_pid(pid_file)
    time.sleep(delay)
    return delay


def test_parallel_map():
    assert parallel_map(lambda s: s.upper(), ["a", "b", "c", "d", "e", "f"]) == [
        "A",
        "B",
        "C",
        "D",
        "E",
        "F",
    ]


def test_parallel_imap_unordered_cleans_up_on_early_close(tmp_path):
    pid_file = str(tmp_path / "pids")
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    gen = parallel_imap_unordered(
        _sleep_task,
        [(pid_file, 0.05), (pid_file, 30), (pid_file, 30)],
        max_parallel=3,
        dir=str(work_dir),
    )
    try:
        assert next(gen) == 0.05
        pids = _read_pids(pid_file, 3)
    finally:
        gen.close()

    assert list(work_dir.glob("parallel_map_*")) == []
    for pid in pids:
        assert not _is_running(pid)


def test_parallel_imap_unordered_cleans_up_on_child_failure(tmp_path):
    pid_file = str(tmp_path / "pids")
    work_dir = tmp_path / "work"
    work_dir.mkdir()

    def task(arg):
        pid_file_arg, fail = arg
        _record_pid(pid_file_arg)
        if fail:
            raise ValueError("boom")
        time.sleep(30)
        return fail

    gen = parallel_imap_unordered(
        task,
        [(pid_file, False), (pid_file, True)],
        max_parallel=2,
        dir=str(work_dir),
    )
    with pytest.raises(MulticoreException):
        next(gen)

    pids = _read_pids(pid_file, 2)
    assert list(work_dir.glob("parallel_map_*")) == []
    for pid in pids:
        assert not _is_running(pid)
