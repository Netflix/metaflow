import copy

import pytest

from metaflow import Runner
from metaflow.runner.click_api import extract_flow_class_from_file
from metaflow.user_decorators.user_flow_decorator import FlowMutatorMeta


FLOW_SOURCE = """
from metaflow import Config, FlowMutator, FlowSpec, Parameter, step


class AddParamMutator(FlowMutator):
    def pre_mutate(self, mutable_flow):
        cfg = dict(next(v for k, v in mutable_flow.configs if k == "cfg"))
        name = cfg["param"]
        mutable_flow.add_parameter(
            name, Parameter(name, default=cfg["default"])
        )


@AddParamMutator()
class DynamicConfigFlow(FlowSpec):
    cfg = Config("cfg", default_value={"param": "default_p", "default": "init"})

    @step
    def start(self):
        self.next(self.end)

    @step
    def end(self):
        pass
"""


@pytest.fixture(autouse=True)
def restore_flow_mutator_registry():
    orig_decorators = copy.deepcopy(FlowMutatorMeta._all_registered_decorators)
    orig_do_not_register = set(FlowMutatorMeta._do_not_register)
    orig_import_modules = set(FlowMutatorMeta._import_modules)
    try:
        yield
    finally:
        FlowMutatorMeta._all_registered_decorators = orig_decorators
        FlowMutatorMeta._do_not_register = orig_do_not_register
        FlowMutatorMeta._import_modules = orig_import_modules


def test_extract_flow_class_returns_fresh_class(tmp_path):
    flow_file = tmp_path / "dynamic_config_flow.py"
    flow_file.write_text(FLOW_SOURCE)

    first_cls = extract_flow_class_from_file(str(flow_file))
    first_cls._configs_processed = True

    second_cls = extract_flow_class_from_file(str(flow_file))

    assert first_cls is not second_cls
    assert second_cls._configs_processed is False


def test_repeated_runner_calls_isolate_configs_and_mutators(tmp_path):
    flow_file = tmp_path / "dynamic_config_flow.py"
    flow_file.write_text(FLOW_SOURCE)

    first_runner = Runner(
        str(flow_file),
        config_value=[("cfg", {"param": "alpha", "default": "one"})],
    )
    first_api = first_runner.api(**first_runner.top_level_kwargs)
    _ = first_api.run
    first_params = {p.name: p for p in first_api._cached_computed_parameters}

    second_runner = Runner(
        str(flow_file),
        config_value=[("cfg", {"param": "beta", "default": "two"})],
    )
    second_api = second_runner.api(**second_runner.top_level_kwargs)
    _ = second_api.run
    second_params = {p.name: p for p in second_api._cached_computed_parameters}

    assert first_api._flow_cls is not second_api._flow_cls
    assert set(first_params) == {"alpha"}
    assert set(second_params) == {"beta"}
    assert first_api._flow_cls.cfg["default"] == "one"
    assert second_api._flow_cls.cfg["default"] == "two"
    assert first_params["alpha"].kwargs["default"] == "one"
    assert second_params["beta"].kwargs["default"] == "two"
