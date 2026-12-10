"""Deploy-time functions that return a value of the wrong type must raise
ParameterFieldTypeMismatch with a readable message, including when the field
accepts several types (e.g. ``@trigger(event=...)`` allows ``[str, dict]``)."""

import pytest

from metaflow.exception import ParameterFieldTypeMismatch
from metaflow.parameters import DeployTimeField, set_parameter_context
from metaflow.plugins.datastores.local_storage import LocalStorage


@pytest.fixture(autouse=True)
def _parameter_context():
    set_parameter_context("SampleFlow", lambda *a, **k: None, LocalStorage, {})


@pytest.mark.parametrize(
    ("allowed", "expected_names"),
    [([str, dict], "str, dict"), ([list, dict, tuple], "list, dict, tuple")],
)
def test_wrong_type_for_multi_type_field_raises_mismatch(allowed, expected_names):
    field = DeployTimeField("event", allowed, None, lambda ctx: 123, return_str=False)
    with pytest.raises(ParameterFieldTypeMismatch, match=expected_names):
        field(deploy_time=True)


@pytest.mark.parametrize("value", ["my_event", {"name": "my_event"}])
def test_allowed_type_for_multi_type_field_is_returned(value):
    field = DeployTimeField(
        "event", [str, dict], None, lambda ctx: value, return_str=False
    )
    assert field(deploy_time=True) == value


def test_wrong_type_for_single_type_field_still_raises_mismatch():
    field = DeployTimeField(
        "p", int, "default", lambda ctx: "not an int", return_str=False
    )
    with pytest.raises(ParameterFieldTypeMismatch, match="Expected a int"):
        field(deploy_time=True)
