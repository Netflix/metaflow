import pytest
from unittest.mock import patch
from metaflow.plugins.kubernetes.kubernetes_job import RunningJob


def make_job(container_statuses, phase="Running", job_failed=None):
    rj = object.__new__(RunningJob)  # skip __init__ (no k8s client needed)
    rj._pod = {"status": {"phase": phase, "container_statuses": container_statuses}}
    rj._job = {"status": {"failed": job_failed}, "spec": {"parallelism": 1}}
    return rj


def terminated(exit_code, reason):
    return {"state": {"terminated": {"exit_code": exit_code, "reason": reason}}}


RUNNING = {"state": {"running": {}}}


@pytest.mark.parametrize(
    "exit_code,reason",
    [
        (137, "OOMKilled"),
        (128, "ContainerCannotRun"),
        (128, "StartError"),
        (1, "Error"),
    ],
)
def test_single_container_failure_detected(exit_code, reason):
    rj = make_job([terminated(exit_code, reason)])
    assert rj._has_any_container_failed() is True


def test_early_return_bug_running_container_first():
    # Old code returned False at the first non-terminated container
    rj = make_job([RUNNING, terminated(137, "OOMKilled")])
    assert rj._has_any_container_failed() is True


def test_successful_sidecar_then_failed_main():
    rj = make_job([terminated(0, "Completed"), terminated(137, "OOMKilled")])
    assert rj._has_any_container_failed() is True


def test_all_success_not_failed():
    rj = make_job([terminated(0, "Completed")], phase="Succeeded")
    assert rj._has_any_container_failed() is False


def test_has_failed_before_job_controller_updates():
    # Pod finished, Job.status.failed not yet set (the race)
    rj = make_job([terminated(137, "OOMKilled")], phase="Failed", job_failed=None)
    with patch.object(RunningJob, "is_done", True):
        assert rj.has_failed is True


def test_reason_reports_failing_container_not_first():
    rj = make_job(
        [terminated(0, "Completed"), terminated(137, "OOMKilled")], phase="Failed"
    )
    with patch.object(RunningJob, "is_done", True), patch.object(
        RunningJob, "has_succeeded", False
    ):
        code, msg = rj.reason
        assert code == 137 and "OOMKilled" in msg


def test_has_failed_when_parallelism_zero():
    rj = make_job([RUNNING], phase="Running")
    rj._job["spec"] = {"parallelism": 0}
    with patch.object(RunningJob, "is_done", True):
        assert rj.has_failed is False


@pytest.mark.parametrize(
    "container_statuses,phase,job_failed",
    [
        ([terminated(137, "OOMKilled")], "Failed", None),
        ([terminated(137, "OOMKilled")], "Running", 1),
        ([terminated(137, "OOMKilled")], "Failed", 1),
    ],
)
def test_parallelism_zero_takes_precedence_over_failure_status(
    container_statuses, phase, job_failed
):
    rj = make_job(container_statuses, phase=phase, job_failed=job_failed)
    rj._job["spec"] = {"parallelism": 0}
    with patch.object(RunningJob, "is_done", True):
        assert rj.has_failed is False
