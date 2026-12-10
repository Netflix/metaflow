import pytest

from metaflow.exception import MetaflowException
from metaflow.plugins.timeout_decorator import (
    TimeoutDecorator,
    get_run_time_limit_for_task,
)


@pytest.mark.parametrize(
    "attributes, expected_secs",
    [
        ({"seconds": 30}, 30),
        ({"hours": 0.5}, 1800),
        ({"minutes": 1.5}, 90),
        ({"hours": 0.28}, 1008),
        ({"hours": 0.5, "minutes": 1.5, "seconds": 10}, 1900),
        ({"hours": "0.5"}, 1800),
        ({"minutes": "1.5", "seconds": "15"}, 105),
    ],
)
def test_timeout_fractional_and_string_durations(attributes, expected_secs):
    deco = TimeoutDecorator(attributes=attributes)
    deco.init()
    assert deco.secs == expected_secs
    assert isinstance(deco.secs, int)
    assert get_run_time_limit_for_task([deco]) == expected_secs


@pytest.mark.parametrize(
    "attributes",
    [
        {"seconds": -5},
        {"minutes": -1},
        {"hours": -0.5},
        {"hours": 1, "minutes": -60},
        {"seconds": "-5"},
        {"seconds": True},
        {"minutes": "not-a-number"},
        {"seconds": float("nan")},
        {"hours": float("inf")},
    ],
)
def test_timeout_rejects_negative_and_invalid_durations(attributes):
    deco = TimeoutDecorator(attributes=attributes)
    with pytest.raises(MetaflowException):
        deco.init()


@pytest.mark.parametrize(
    "attributes",
    [
        {},
        {"seconds": 0},
        {"seconds": 0.5},
    ],
)
def test_timeout_step_init_requires_positive_duration(attributes):
    deco = TimeoutDecorator(attributes=attributes)
    deco.init()
    with pytest.raises(MetaflowException, match="Specify a duration for @timeout."):
        deco.step_init(None, None, None, None, None, None, None)
