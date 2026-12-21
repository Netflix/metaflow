import copy

import pytest

from metaflow import Runner
from metaflow.runner.click_api import extract_flow_class_from_file
from metaflow.user_decorators.common import ClassPath_Trie
from metaflow.user_decorators.user_flow_decorator import FlowMutatorMeta
from metaflow.user_decorators.user_step_decorator import UserStepDecoratorMeta


FLOW_SOURCE = """
from metaflow import Config, FlowMutator, FlowSpec, Parameter, StepMutator, step


class AddParamMutator(FlowMutator):
    def pre_mutate(self, mutable_flow):
        cfg = dict(next(v for k, v in mutable_flow.configs if k == "cfg"))
        name = cfg["param"]
        mutable_flow.add_parameter(
            name, Parameter(name, default=cfg["default"])
        )


class TagStepMutator(StepMutator):
    def pre_mutate(self, mutable_step):
        assert mutable_step.has_decorator("TagStepMutator")


@AddParamMutator()
class DynamicConfigFlow(FlowSpec):
    cfg = Config("cfg", default_value={"param": "default_p", "default": "init"})

    @TagStepMutator()
    @step
    def start(self):
        self.next(self.end)

    @step
    def end(self):
        pass
"""


@pytest.fixture(autouse=True)
def restore_decorator_registries():
    orig_flow = copy.deepcopy(FlowMutatorMeta._all_registered_decorators)
    orig_flow_dnr = set(FlowMutatorMeta._do_not_register)
    orig_flow_mods = set(FlowMutatorMeta._import_modules)
    orig_step = copy.deepcopy(UserStepDecoratorMeta._all_registered_decorators)
    orig_step_dnr = set(UserStepDecoratorMeta._do_not_register)
    orig_step_mods = set(UserStepDecoratorMeta._import_modules)
    try:
        yield
    finally:
        FlowMutatorMeta._all_registered_decorators = orig_flow
        FlowMutatorMeta._do_not_register = orig_flow_dnr
        FlowMutatorMeta._import_modules = orig_flow_mods
        UserStepDecoratorMeta._all_registered_decorators = orig_step
        UserStepDecoratorMeta._do_not_register = orig_step_dnr
        UserStepDecoratorMeta._import_modules = orig_step_mods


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


def test_repeated_loads_preserve_mutator_short_name(tmp_path):
    flow_file = tmp_path / "dynamic_config_flow.py"
    flow_file.write_text(FLOW_SOURCE)

    first_cls = extract_flow_class_from_file(str(flow_file))
    first_flow_mut = FlowMutatorMeta.get_decorator_by_name("AddParamMutator")
    first_step_mut = UserStepDecoratorMeta.get_decorator_by_name("TagStepMutator")

    second_cls = extract_flow_class_from_file(str(flow_file))
    second_flow_mut = FlowMutatorMeta.get_decorator_by_name("AddParamMutator")
    second_step_mut = UserStepDecoratorMeta.get_decorator_by_name("TagStepMutator")

    assert first_cls is not second_cls
    assert first_flow_mut is not None and second_flow_mut is not None
    assert first_flow_mut is not second_flow_mut
    assert first_step_mut is not None and second_step_mut is not None
    assert first_step_mut is not second_step_mut

    assert FlowMutatorMeta.get_decorator_name(first_flow_mut) == "AddParamMutator"
    assert FlowMutatorMeta.get_decorator_name(second_flow_mut) == "AddParamMutator"
    assert UserStepDecoratorMeta.get_decorator_name(first_step_mut) == "TagStepMutator"
    assert UserStepDecoratorMeta.get_decorator_name(second_step_mut) == "TagStepMutator"
    assert FlowMutatorMeta.all_decorators()["AddParamMutator"] is second_flow_mut
    assert UserStepDecoratorMeta.all_decorators()["TagStepMutator"] is second_step_mut


def test_preparing_multiple_runners_keeps_first_runner_working(tmp_path):
    flow_file = tmp_path / "dynamic_config_flow.py"
    flow_file.write_text(FLOW_SOURCE)

    first_runner = Runner(
        str(flow_file),
        config_value=[("cfg", {"param": "alpha", "default": "one"})],
    )
    second_runner = Runner(
        str(flow_file),
        config_value=[("cfg", {"param": "beta", "default": "two"})],
    )

    first_api = first_runner.api(**first_runner.top_level_kwargs)
    _ = first_api.run
    second_api = second_runner.api(**second_runner.top_level_kwargs)
    _ = second_api.run

    assert {p.name for p in first_api._cached_computed_parameters} == {"alpha"}
    assert {p.name for p in second_api._cached_computed_parameters} == {"beta"}


def test_classpath_trie_reinsert_updates_in_place():
    trie = ClassPath_Trie()
    trie.init()

    class First:
        pass

    class Second:
        pass

    class Other:
        pass

    trie.insert("mod_a.Shared", First)
    trie.insert("mod_a.Shared", Second)

    assert trie.unique_prefix_value("Shared") is Second
    assert trie.unique_prefix_for_type(First) == "Shared"
    assert trie.unique_prefix_for_type(Second) == "Shared"
    assert trie.get_unique_prefixes() == {"Shared": Second}

    trie.insert("mod_b.Shared", Other)

    class Third:
        pass

    trie.insert("mod_a.Shared", Third)
    assert trie.unique_prefix_value("Shared") is None
    assert trie.unique_prefix_value("mod_a.Shared") is Third
    assert trie.unique_prefix_value("mod_b.Shared") is Other
    assert trie.unique_prefix_for_type(First) == "mod_a.Shared"
    assert trie.unique_prefix_for_type(Second) == "mod_a.Shared"
    assert trie.unique_prefix_for_type(Third) == "mod_a.Shared"
    assert trie.unique_prefix_for_type(Other) == "mod_b.Shared"
    assert trie.get_unique_prefixes() == {
        "mod_a.Shared": Third,
        "mod_b.Shared": Other,
    }

    trie.remove("mod_a.Shared")
    assert trie.unique_prefix_for_type(First) is None
    assert trie.unique_prefix_for_type(Third) is None
