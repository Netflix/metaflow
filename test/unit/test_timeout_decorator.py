import signal

import pytest

from metaflow.plugins.timeout_decorator import TimeoutDecorator


@pytest.fixture(autouse=True)
def restore_alarm():
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.alarm(0)
    signal.signal(signal.SIGALRM, previous)


def _armed_decorator(seconds=30):
    deco = TimeoutDecorator(attributes={"seconds": seconds})
    deco.init()
    deco.task_pre_step("start", None, None, "1", "1", None, None, 0, 0, None, [])
    return deco


def test_alarm_is_armed_before_the_step():
    _armed_decorator()
    assert signal.alarm(0) > 0


def test_task_post_step_disarms_the_alarm():
    deco = _armed_decorator()
    deco.task_post_step("start", None, None, 0, 0)
    assert signal.alarm(0) == 0


def test_task_exception_disarms_the_alarm_and_does_not_swallow_the_exception():
    # If the step raises, the alarm must not stay armed while the failed task is
    # persisted, otherwise it can fire in the middle of that and mask the real error.
    deco = _armed_decorator()
    handled = deco.task_exception(ValueError("boom"), "start", None, None, 0, 0)
    assert signal.alarm(0) == 0
    assert not handled
