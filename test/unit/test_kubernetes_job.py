"""Unit tests for Kubernetes `RunningJob` failure detection and `Kubernetes.wait`."""

import pytest
from metaflow.plugins.kubernetes import kubernetes as k8s_mod
from metaflow.plugins.kubernetes.kubernetes_job import RunningJob

_RUN = {"state": {"running": {}}}


def _t(code=0, reason="Completed", fin="t"):
    st = {"exit_code": code, "reason": reason, "finished_at": fin}
    return {"state": {"terminated": st}}


def _job(statuses, failed=0, extra=None):
    rj = RunningJob.__new__(RunningJob)
    rj._name, rj._pod_name = "job", "pod"
    rj._job = {"status": {"failed": failed}, "spec": {"parallelism": 1}}
    rj._pod = {"status": {"container_statuses": statuses, **(extra or {})}}
    rj._fetch_job, rj._fetch_pod = (lambda: rj._job), (lambda: rj._pod)
    return rj


@pytest.mark.parametrize(
    "statuses, failed, extra, exp_reason",
    [
        ([_t(137, "OOMKilled")], 0, None, (137, "OOMKilled")),
        ([_t(128, "ContainerCannotRun")], 0, None, (128, "ContainerCannotRun")),
        ([_t(0, "StartError")], 0, None, (0, "StartError")),
        ([_t(2, None)], 0, None, (2, None)),
        ([_t(1, "Completed")], 0, None, (1, "Completed")),
        ([_t(0, "Completed")], 0, None, (0, None)),
        ([_RUN, _t(0, None, None), _t(137, "OOMKilled")], 1, None, (137, "OOMKilled")),
        ([_t(0, "Completed"), _t(137, "OOMKilled")], 0, None, (137, "OOMKilled")),
        ([], 1, {"reason": "Evicted", "message": "OOM"}, (None, "Evicted: OOM")),
    ],
)
def test_running_job_failure_detection(statuses, failed, extra, exp_reason):
    rj = _job(statuses, failed, extra)
    ok = exp_reason == (0, None)
    assert rj._has_any_container_failed is (not ok and bool(statuses))
    assert (rj.has_failed, rj.has_succeeded, rj.reason) == (not ok, ok, exp_reason)


@pytest.mark.parametrize(
    "term_args, match",
    [
        ((137, "OOMKilled"), "Task ran out of memory"),
        ((128, "ContainerCannotRun"), r"ContainerCannotRun \(exit code 128\)"),
        ((0, "StartError"), r"StartError\. This could"),
        ((0, "Completed"), None),
    ],
)
def test_kubernetes_wait_handles_container_outcomes(mocker, term_args, match):
    mocker.patch.object(k8s_mod, "get_log_tailer")
    mocker.patch.object(k8s_mod, "tail_logs")
    k8s = k8s_mod.Kubernetes.__new__(k8s_mod.Kubernetes)
    k8s._datastore = mocker.Mock(TYPE="local")
    k8s._job, msgs = _job([_t(*term_args)]), []
    echo = lambda m, *a, **k: msgs.append(m)
    if match:
        with pytest.raises(k8s_mod.KubernetesException, match=match):
            k8s.wait("out", "err", echo=echo)
        assert not any("Task finished with exit code" in m for m in msgs)
    else:
        k8s.wait("out", "err", echo=echo)
        assert any("Task finished with exit code 0." in m for m in msgs)
