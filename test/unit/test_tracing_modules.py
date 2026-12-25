import contextlib
import importlib
import sys
import types
from unittest.mock import MagicMock


def _load_tracing_modules(monkeypatch):
    """Import metaflow.tracing.tracing_modules, stubbing opentelemetry if absent."""
    try:
        import opentelemetry  # noqa: F401
        import opentelemetry.sdk.trace  # noqa: F401
    except ImportError:
        otel = types.ModuleType("opentelemetry")
        trace_api = types.ModuleType("opentelemetry.trace")
        trace_api.SpanKind = types.SimpleNamespace(SERVER="SERVER")
        trace_api.get_current_span = MagicMock()
        trace_api.get_tracer_provider = MagicMock()
        trace_api.set_tracer_provider = MagicMock()

        span_mod = types.ModuleType("opentelemetry.trace.span")
        span_mod.format_trace_id = lambda trace_id: "{:032x}".format(trace_id)

        ctx_mod = types.ModuleType("opentelemetry.context")
        ctx_mod.attach = MagicMock(return_value="token")
        ctx_mod.detach = MagicMock()

        prop_mod = types.ModuleType("opentelemetry.propagate")
        prop_mod.set_global_textmap = MagicMock()
        prop_mod.extract = MagicMock(return_value={})
        prop_mod.inject = MagicMock()

        sdk_mod = types.ModuleType("opentelemetry.sdk")
        sdk_trace = types.ModuleType("opentelemetry.sdk.trace")
        sdk_trace.TracerProvider = MagicMock()
        sdk_export = types.ModuleType("opentelemetry.sdk.trace.export")
        sdk_export.BatchSpanProcessor = MagicMock()
        sdk_res = types.ModuleType("opentelemetry.sdk.resources")
        sdk_res.SERVICE_NAME = "service.name"
        sdk_res.Resource = types.SimpleNamespace(create=lambda d: d)

        for name, mod in [
            ("opentelemetry", otel),
            ("opentelemetry.trace", trace_api),
            ("opentelemetry.trace.span", span_mod),
            ("opentelemetry.context", ctx_mod),
            ("opentelemetry.propagate", prop_mod),
            ("opentelemetry.sdk", sdk_mod),
            ("opentelemetry.sdk.trace", sdk_trace),
            ("opentelemetry.sdk.trace.export", sdk_export),
            ("opentelemetry.sdk.resources", sdk_res),
        ]:
            monkeypatch.setitem(sys.modules, name, mod)

    monkeypatch.delitem(sys.modules, "metaflow.tracing.tracing_modules", raising=False)
    return importlib.import_module("metaflow.tracing.tracing_modules")


def test_get_trace_id_returns_empty_for_invalid_or_zero_span(monkeypatch):
    tm = _load_tracing_modules(monkeypatch)

    invalid_span = MagicMock()
    invalid_span.get_span_context.return_value = types.SimpleNamespace(
        trace_id=0, is_valid=False
    )
    monkeypatch.setattr(tm.trace_api, "get_current_span", lambda: invalid_span)
    assert tm.get_trace_id() == ""

    zero_trace_span = MagicMock()
    zero_trace_span.get_span_context.return_value = types.SimpleNamespace(
        trace_id=0, is_valid=True
    )
    monkeypatch.setattr(tm.trace_api, "get_current_span", lambda: zero_trace_span)
    assert tm.get_trace_id() == ""

    valid_span = MagicMock()
    valid_span.get_span_context.return_value = types.SimpleNamespace(
        trace_id=0x1234, is_valid=True
    )
    monkeypatch.setattr(tm.trace_api, "get_current_span", lambda: valid_span)
    assert tm.get_trace_id() == "{:032x}".format(0x1234)


def test_post_fork_uses_new_tracer_provider_and_flushes(monkeypatch):
    tm = _load_tracing_modules(monkeypatch)

    global_provider = MagicMock(name="global_provider")
    child_provider = MagicMock(name="child_provider")
    child_tracer = MagicMock(name="child_tracer")
    child_span = MagicMock(name="child_span")
    child_provider.get_tracer.return_value = child_tracer
    child_tracer.start_as_current_span.return_value = contextlib.nullcontext(child_span)

    def fake_init_tracing():
        tm.tracer_provider = child_provider

    monkeypatch.setattr(tm, "init_tracing", fake_init_tracing)
    monkeypatch.setattr(tm.trace_api, "get_tracer_provider", lambda: global_provider)
    monkeypatch.setattr(tm.context, "attach", lambda ctx: "tok")
    monkeypatch.setattr(tm.context, "detach", lambda tok: None)
    monkeypatch.setattr(tm, "extract", lambda env: {})

    with tm.post_fork():
        pass

    global_provider.get_tracer.assert_not_called()
    child_provider.get_tracer.assert_called_once_with(tm.__name__)
    child_provider.force_flush.assert_called_once_with()


def test_post_fork_handles_missing_tracer_provider(monkeypatch):
    tm = _load_tracing_modules(monkeypatch)
    monkeypatch.setattr(tm, "init_tracing", lambda: None)
    tm.tracer_provider = None

    with tm.post_fork():
        ran = True
    assert ran is True


def test_otel_exporter_merges_auth_key_and_service_headers(monkeypatch):
    import metaflow.tracing.span_exporter as span_exporter

    captured = {}

    class FakeExporter:
        def __init__(self, **kwargs):
            captured.update(kwargs)

    otlp_mod = types.ModuleType("opentelemetry.exporter.otlp.proto.http.trace_exporter")
    otlp_mod.OTLPSpanExporter = FakeExporter
    monkeypatch.setitem(
        sys.modules, "opentelemetry.exporter.otlp.proto.http.trace_exporter", otlp_mod
    )

    custom_headers = {"x-custom": "value", "x-api-key": "from-headers"}
    monkeypatch.setattr(
        span_exporter, "OTEL_ENDPOINT", "https://otel.example/v1/traces"
    )
    monkeypatch.setattr(span_exporter, "SERVICE_AUTH_KEY", "secret-key")
    monkeypatch.setattr(span_exporter, "SERVICE_HEADERS", custom_headers)

    span_exporter._create_otel_exporter()

    assert captured["headers"] == {"x-custom": "value", "x-api-key": "secret-key"}
    assert custom_headers == {"x-custom": "value", "x-api-key": "from-headers"}
