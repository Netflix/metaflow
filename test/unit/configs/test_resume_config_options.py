from unittest.mock import MagicMock

import pytest

from metaflow import Config, FlowMutator, FlowSpec, step
from metaflow.cli import start
from metaflow.flowspec import FlowStateItems
from metaflow.parameters import flow_context
from metaflow.user_configs.config_parameters import ConfigValue
from metaflow.user_decorators.user_flow_decorator import FlowMutatorMeta


@pytest.fixture(autouse=True)
def _restore_mutator_registry():
    before_modules = set(FlowMutatorMeta._import_modules)
    before_decos = set(FlowMutatorMeta._all_registered_decorators.get_unique_prefixes())
    yield
    FlowMutatorMeta._import_modules.intersection_update(before_modules)
    for name in (
        set(FlowMutatorMeta._all_registered_decorators.get_unique_prefixes())
        - before_decos
    ):
        FlowMutatorMeta._all_registered_decorators.remove(name)


def test_process_config_decorators_uses_exact_config_name():
    seen = {}

    class CaptureMutator(FlowMutator):
        def pre_mutate(self, mutable_flow):
            seen["val"] = mutable_flow.my_cfg
            seen["plain"] = mutable_flow._flow_cls.plain_cfg

    @CaptureMutator()
    class MixedConfigFlow(FlowSpec):
        my_cfg = Config("My-Config", default_value={"k": "default"})
        plain_cfg = Config("Plain-Config", plain=True, default_value="default")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    with flow_context(MixedConfigFlow):
        MixedConfigFlow._process_config_decorators(
            {
                "My-Config": ConfigValue({"k": "resumed"}),
                "Plain-Config": "resumed-raw",
            }
        )

    assert seen["val"].to_dict() == {"k": "resumed"}
    assert seen["plain"] == "resumed-raw"
    assert MixedConfigFlow.my_cfg.to_dict() == {"k": "resumed"}
    assert MixedConfigFlow.plain_cfg == "resumed-raw"


def test_resume_rebuilds_config_options_from_origin_run(monkeypatch):
    seen = {}

    class CaptureMutator(FlowMutator):
        def pre_mutate(self, mutable_flow):
            seen["my_cfg"] = mutable_flow.my_cfg
            seen["plain_cfg"] = mutable_flow._flow_cls.plain_cfg
            seen["opt_cfg"] = mutable_flow._flow_cls.opt_cfg

    @CaptureMutator()
    class ResumeConfigFlow(FlowSpec):
        my_cfg = Config("My-Config", default_value={"mode": "local"})
        plain_cfg = Config("Plain-Config", plain=True, default_value="local-raw")
        opt_cfg = Config("Opt-Config")

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    flow = ResumeConfigFlow(use_cli=False)
    flow._flow_state[FlowStateItems.CONFIGS] = {
        "My-Config": ({"mode": "local"}, False),
        "Plain-Config": ("local-raw", True),
        "Opt-Config": (None, False),
    }

    origin_param_ds = {
        "my_cfg": {"mode": "origin"},
        "plain_cfg": "origin-raw",
        "opt_cfg": None,
    }
    monkeypatch.setattr("metaflow.cli.FlowDataStore", MagicMock())
    monkeypatch.setattr(
        "metaflow.cli.TaskDataStoreSet", lambda *a, **k: [origin_param_ds]
    )
    monkeypatch.setattr("metaflow.cli.cli_args", MagicMock())
    monkeypatch.setattr("metaflow.cli.system_context", MagicMock())
    monkeypatch.setattr("metaflow.cli._system_logger", MagicMock())
    monkeypatch.setattr("metaflow.cli._system_monitor", MagicMock())
    monkeypatch.setattr("metaflow.cli.current", MagicMock())
    monkeypatch.setattr("metaflow.cli.parameters", MagicMock())
    monkeypatch.setattr("metaflow.cli.resolve_identity", lambda: "tester")
    monkeypatch.setattr("metaflow.cli.DATASTORES", [MagicMock(TYPE="local")])
    monkeypatch.setattr("metaflow.cli.ENVIRONMENTS", [MagicMock(TYPE="local")])
    monkeypatch.setattr("metaflow.cli.METADATA_PROVIDERS", [MagicMock(TYPE="local")])
    monkeypatch.setattr(
        "metaflow.cli.LOGGING_SIDECARS", {"nullSidecarLogger": MagicMock()}
    )
    monkeypatch.setattr(
        "metaflow.cli.MONITOR_SIDECARS", {"nullSidecarMonitor": MagicMock()}
    )

    obj = MagicMock()
    obj.flow = flow
    obj.has_config_options = True
    obj.has_cl_config_options = False
    obj.delayed_config_exception = None

    ctx = MagicMock()
    ctx.obj = obj
    ctx.params = {}
    ctx.saved_args = ["resume", "--origin-run-id", "42"]

    with flow_context(ResumeConfigFlow):
        start.callback.__wrapped__(
            ctx,
            quiet=True,
            decospecs=[],
            metadata="local",
            environment="local",
            datastore="local",
            datastore_root="/tmp/ds",
            event_logger="nullSidecarLogger",
            monitor="nullSidecarMonitor",
            package_suffixes=".py",
            pylint=False,
            local_config_file=None,
            config={"My-Config": ConfigValue({"mode": "local"})},
            config_value=None,
            force_rebuild_environments=False,
        )

    assert isinstance(seen["my_cfg"], ConfigValue)
    assert seen["my_cfg"].to_dict() == {"mode": "origin"}
    assert seen["plain_cfg"] == "origin-raw"
    assert seen["opt_cfg"] is None
    assert obj.config_options["My-Config"].to_dict() == {"mode": "origin"}
    assert obj.config_options["Plain-Config"] == "origin-raw"
    assert obj.config_options["Opt-Config"] is None
    assert flow._flow_state[FlowStateItems.CONFIGS]["My-Config"] == (
        {"mode": "origin"},
        False,
    )
    assert flow._flow_state[FlowStateItems.CONFIGS]["Plain-Config"] == (
        "origin-raw",
        True,
    )
