import pytest

import metaflow.parameters as parameters
from metaflow.exception import ParameterFieldTypeMismatch
from metaflow.parameters import (
    DeployTimeField,
    ParameterContext,
    deploy_time_eval,
)
from metaflow.plugins.events_decorator import TriggerDecorator


@pytest.fixture(autouse=True)
def _param_ctx(monkeypatch):
    ctx = ParameterContext(
        flow_name="TestFlow",
        user_name="testuser",
        parameter_name=None,
        logger=lambda *args, **kwargs: None,
        ds_type="local",
        configs=None,
    )
    monkeypatch.setattr(parameters, "context_proto", ctx)


@pytest.mark.parametrize(
    "allowed_types, bad_value, expected_tokens",
    [
        ([str, dict], 123, ["str", "dict"]),
        ([list, dict, tuple], "invalid", ["list", "dict", "tuple"]),
        ([int, float], "invalid", ["int", "float"]),
    ],
    ids=["str_or_dict", "list_dict_tuple", "int_or_float"],
)
def test_deploy_time_field_list_type_mismatch(
    allowed_types, bad_value, expected_tokens
):
    field = DeployTimeField(
        "event",
        allowed_types,
        None,
        lambda ctx: bad_value,
        return_str=False,
    )
    with pytest.raises(ParameterFieldTypeMismatch) as exc_info:
        deploy_time_eval(field)

    msg = str(exc_info.value)
    for token in expected_tokens:
        assert token in msg


@pytest.mark.parametrize(
    "allowed_types, valid_value",
    [
        ([str, dict], "my_event"),
        ([str, dict], {"name": "my_event"}),
        ([list, dict, tuple], {"a": "b"}),
        ([list, dict, tuple], [("a", "b")]),
    ],
    ids=["str_event", "dict_event", "dict_params", "tuple_list_params"],
)
def test_deploy_time_field_list_type_accepts_valid_values(allowed_types, valid_value):
    field = DeployTimeField(
        "event",
        allowed_types,
        None,
        lambda ctx: valid_value,
        return_str=False,
    )
    assert deploy_time_eval(field) == valid_value


def test_trigger_callable_invalid_return_raises_type_mismatch():
    deco = TriggerDecorator(
        attributes={"event": lambda ctx: 123}, statically_defined=True
    )
    deco.triggers = [deco.process_event(lambda ctx: 123)]

    with pytest.raises(ParameterFieldTypeMismatch, match="str, dict"):
        deco.format_deploytime_value()


def test_trigger_parameters_callable_invalid_return_raises_type_mismatch():
    deco = TriggerDecorator(
        attributes={"event": {"name": "evt", "parameters": lambda ctx: "bad"}},
        statically_defined=True,
    )
    deco.triggers = [
        deco.process_event({"name": "evt", "parameters": lambda ctx: "bad"})
    ]

    with pytest.raises(ParameterFieldTypeMismatch, match="list, dict, tuple"):
        deco.format_deploytime_value()


def test_str_parameter_still_serializes_json_at_deploy_time():
    field = DeployTimeField("p", str, "default", lambda ctx: {"k": 1}, return_str=True)
    assert deploy_time_eval(field) == '{"k": 1}'
