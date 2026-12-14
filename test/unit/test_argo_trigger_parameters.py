"""Regression tests for @trigger parameter case-handling in ArgoWorkflows."""

import sys
import types

import pytest

from metaflow import FlowSpec, JSONType, Parameter, step, trigger
from metaflow.decorators import _init_flow_decorators
from metaflow.plugins.argo.argo_workflows import ArgoWorkflows, ArgoWorkflowsException


def _patch_argo_sensor_env(mocker, monkeypatch):
    monkeypatch.setattr("metaflow.plugins.argo.argo_workflows.ARGO_EVENTS_EVENT", "evt")
    monkeypatch.setattr(
        "metaflow.plugins.argo.argo_workflows.ARGO_EVENTS_EVENT_SOURCE", "evt-src"
    )
    monkeypatch.setattr(
        "metaflow.plugins.argo.argo_workflows.ARGO_EVENTS_SERVICE_ACCOUNT", "evt-sa"
    )
    monkeypatch.setattr(
        "metaflow.plugins.argo.argo_workflows.ARGO_EVENTS_EVENT_BUS", "default"
    )
    monkeypatch.setattr(
        "metaflow.plugins.argo.argo_workflows.ARGO_EVENTS_SENSOR_NAMESPACE",
        "argo-events",
    )
    monkeypatch.setattr(
        "metaflow.plugins.argo.argo_workflows.KUBERNETES_NAMESPACE", "default"
    )
    try:
        import kubernetes  # noqa: F401
    except ImportError:
        fake_client = types.SimpleNamespace(
            V1ResourceRequirements=lambda **kw: types.SimpleNamespace(
                to_dict=lambda: kw
            ),
            V1Container=lambda **kw: types.SimpleNamespace(
                to_dict=lambda: {
                    "name": kw.get("name"),
                    "resources": kw["resources"].to_dict(),
                }
            ),
        )
        fake_k8s = types.SimpleNamespace(client=fake_client)
        monkeypatch.setitem(sys.modules, "kubernetes", fake_k8s)
        monkeypatch.setitem(sys.modules, "kubernetes.client", fake_client)

    mocker.patch.object(ArgoWorkflows, "_compile_workflow_template", return_value=None)


def _make_triggered_argo(mocker, monkeypatch, flow_cls, name="trigger-flow"):
    _patch_argo_sensor_env(mocker, monkeypatch)
    flow_cls._process_config_decorators({}, process_configs=False)
    flow = flow_cls(use_cli=False)
    _init_flow_decorators(flow, flow_cls._graph, None, None, None, None, None, {})
    return ArgoWorkflows(
        name=name,
        graph=flow_cls._graph,
        flow=flow,
        code_package_metadata={},
        code_package_sha="sha",
        code_package_url="s3://metaflow/trigger-flow",
        production_token="token",
        metadata=None,
        flow_datastore=None,
        environment=None,
        event_logger=None,
        monitor=None,
        username="test-user",
        enable_heartbeat_daemon=False,
    )


def test_trigger_explicit_uppercase_parameter_compiles_sensor(mocker, monkeypatch):
    @trigger(event={"name": "upstream.evt", "parameters": {"MyParam": "payload_val"}})
    class UpperExplicitFlow(FlowSpec):
        MyParam = Parameter("MyParam", default="fallback")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    aw = _make_triggered_argo(mocker, monkeypatch, UpperExplicitFlow)

    assert aw.triggers[0]["parameters"] == {"MyParam": "payload_val"}
    sensor = aw._sensor.to_json()
    k8s_trigger = sensor["spec"]["triggers"][0]["template"]["k8s"]
    dests = [p["dest"] for p in k8s_trigger["parameters"]]
    assert "spec.arguments.parameters.#(name=MyParam).value" in dests
    resource_param_names = [
        p["name"]
        for p in k8s_trigger["source"]["resource"]["spec"]["arguments"]["parameters"]
    ]
    assert "MyParam" in resource_param_names


def test_trigger_case_insensitive_explicit_key_maps_to_canonical_name(
    mocker, monkeypatch
):
    @trigger(event={"name": "upstream.evt", "parameters": {"myparam": "evt_key"}})
    class CaseInsensitiveExplicitFlow(FlowSpec):
        MyParam = Parameter("MyParam", default="fallback")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    aw = _make_triggered_argo(mocker, monkeypatch, CaseInsensitiveExplicitFlow)

    assert aw.triggers[0]["parameters"] == {"MyParam": "evt_key"}
    k8s_trigger = aw._sensor.to_json()["spec"]["triggers"][0]["template"]["k8s"]
    param_spec = next(
        p
        for p in k8s_trigger["parameters"]
        if p["dest"] == "spec.arguments.parameters.#(name=MyParam).value"
    )
    assert param_spec["src"]["value"] == '"fallback"'
    assert 'get $.Input.body.payload "evt_key"' in param_spec["src"]["dataTemplate"]


def test_trigger_implicit_single_event_with_uppercase_required_and_json_params(
    mocker, monkeypatch
):
    @trigger(event="upstream.evt")
    class ImplicitUpperParamsFlow(FlowSpec):
        REQ_PARAM = Parameter("REQ_PARAM", required=True)
        Json_Cfg = Parameter("Json_Cfg", type=JSONType, default={"k": "v"})

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    aw = _make_triggered_argo(mocker, monkeypatch, ImplicitUpperParamsFlow)

    assert aw.triggers[0]["parameters"] == {
        "REQ_PARAM": "REQ_PARAM",
        "Json_Cfg": "Json_Cfg",
    }
    sensor = aw._sensor.to_json()
    k8s_trigger = sensor["spec"]["triggers"][0]["template"]["k8s"]
    params_by_dest = {p["dest"]: p["src"] for p in k8s_trigger["parameters"]}

    assert (
        params_by_dest["spec.arguments.parameters.#(name=REQ_PARAM).value"]["value"]
        == "null"
    )
    json_template = params_by_dest["spec.arguments.parameters.#(name=Json_Cfg).value"][
        "dataTemplate"
    ]
    assert "| toRawJson | toRawJson" in json_template

    filter_exprs = sensor["spec"]["dependencies"][0]["filters"]["exprs"]
    assert any(
        field.get("path") == "body.payload.REQ_PARAM"
        for expr in filter_exprs
        for field in expr.get("fields", [])
    )


def test_compile_sensor_handles_lowercased_trigger_key_against_uppercase_param(
    mocker, monkeypatch
):
    @trigger(event={"name": "upstream.evt", "parameters": {"MyParam": "evt_val"}})
    class DirectSensorFlow(FlowSpec):
        MyParam = Parameter("MyParam", default="init")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    aw = _make_triggered_argo(mocker, monkeypatch, DirectSensorFlow)
    # Simulate a trigger dict carrying a lowercased parameter key.
    aw.triggers[0]["parameters"] = {"myparam": "evt_val"}
    sensor = aw._compile_sensor().to_json()
    dests = [
        p["dest"]
        for p in sensor["spec"]["triggers"][0]["template"]["k8s"]["parameters"]
    ]
    assert "spec.arguments.parameters.#(name=MyParam).value" in dests


def test_trigger_rejects_mixed_case_duplicates_and_unknown_params(mocker, monkeypatch):
    @trigger(
        events=[
            {"name": "evt.one", "parameters": {"MyParam": "field_a"}},
            {"name": "evt.two", "parameters": {"myparam": "field_b"}},
        ]
    )
    class DuplicateMixedCaseFlow(FlowSpec):
        MyParam = Parameter("MyParam", default="x")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(ArgoWorkflowsException, match="Duplicate entries"):
        _make_triggered_argo(mocker, monkeypatch, DuplicateMixedCaseFlow)

    @trigger(event={"name": "evt.one", "parameters": {"MissingParam": "field_a"}})
    class MissingParamFlow(FlowSpec):
        MyParam = Parameter("MyParam", default="x")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    with pytest.raises(ArgoWorkflowsException, match="not found in the flow"):
        _make_triggered_argo(mocker, monkeypatch, MissingParamFlow)
