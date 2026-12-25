import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import pytest

from metaflow.plugins.kubernetes.kubernetes_job import RunningJob, k8s_retry


def make_job(pod):
    job = object.__new__(RunningJob)  # skip __init__ (no k8s client needed)
    job._pod = pod
    job._job = {"status": {"active": 1}, "spec": {"parallelism": 1}}
    job._fetch_job = lambda: job._job
    job._fetch_pod = lambda: job._pod
    return job


def pod(state):
    return {"status": {"container_statuses": [{"state": state}]}}


@pytest.mark.parametrize(
    "current",
    [
        {},
        {"status": {"container_statuses": None}},
        pod({"waiting": {"reason": "ImagePullBackOff"}, "running": None}),
    ],
)
def test_pending_job_is_waiting(current):
    job = make_job(current)
    assert job.is_waiting is True
    assert job.is_running is False


def test_running_container_is_running():
    job = make_job(pod({"running": {}, "waiting": None}))
    assert job.is_running is True
    assert job.is_waiting is False


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504])
def test_transient_errors_are_retried(status, monkeypatch):
    # Stand-in for the kubernetes package, which unit test jobs do not install
    class ApiException(Exception):
        def __init__(self, status):
            self.status = status

    fake = ModuleType("kubernetes")
    fake.client = SimpleNamespace(rest=SimpleNamespace(ApiException=ApiException))
    monkeypatch.setitem(sys.modules, "kubernetes", fake)
    calls = []

    @k8s_retry()
    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise ApiException(status)
        return "ok"

    with patch("time.sleep"):
        assert flaky() == "ok"
    assert len(calls) == 2
