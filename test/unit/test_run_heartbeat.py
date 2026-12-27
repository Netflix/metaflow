"""The run heartbeat must stop even when the wrapped body raises.

A resume that fails while cloning raises inside `with runtime.run_heartbeat()`,
which used to skip `stop_heartbeat()` and leave the heartbeat running.
"""
from types import SimpleNamespace

import pytest

from metaflow.runtime import NativeRuntime


def _runtime():
    rt = NativeRuntime.__new__(NativeRuntime)
    calls = []
    rt._flow = SimpleNamespace(name="TestFlow")
    rt._run_id = "run-1"
    rt._metadata = SimpleNamespace(
        start_run_heartbeat=lambda *a: calls.append(("start", a)),
        stop_heartbeat=lambda: calls.append(("stop", None)),
    )
    return rt, calls


def test_heartbeat_stops_on_the_normal_path():
    rt, calls = _runtime()
    with rt.run_heartbeat():
        pass
    assert [c[0] for c in calls] == ["start", "stop"]


def test_heartbeat_stops_when_the_body_raises():
    rt, calls = _runtime()
    with pytest.raises(RuntimeError):
        with rt.run_heartbeat():
            raise RuntimeError("clone failed")
    assert [c[0] for c in calls] == ["start", "stop"]
