import copy

import pytest

from metaflow import Runner
from metaflow.runner.click_api import extract_flow_class_from_file
from metaflow.user_decorators.common import ClassPath_Trie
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


def test_repeated_loads_preserve_mutator_short_name(tmp_path):
    flow_file = tmp_path / "dynamic_config_flow.py"
    flow_file.write_text(FLOW_SOURCE)

    first_cls = extract_flow_class_from_file(str(flow_file))
    first_mutator = FlowMutatorMeta.get_decorator_by_name("AddParamMutator")

    second_cls = extract_flow_class_from_file(str(flow_file))
    second_mutator = FlowMutatorMeta.get_decorator_by_name("AddParamMutator")

    assert first_cls is not second_cls
    assert first_mutator is not None
    assert second_mutator is not None
    assert first_mutator is not second_mutator
    assert FlowMutatorMeta.get_decorator_name(second_mutator) == "AddParamMutator"
    assert FlowMutatorMeta.all_decorators()["AddParamMutator"] is second_mutator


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
    assert trie.unique_prefix_for_type(Second) == "Shared"
    assert trie.unique_prefix_for_type(First) is None
    assert trie.get_unique_prefixes() == {"Shared": Second}

    trie.insert("mod_b.Shared", Other)

    class Third:
        pass

    trie.insert("mod_a.Shared", Third)
    assert trie.unique_prefix_value("Shared") is None
    assert trie.unique_prefix_value("mod_a.Shared") is Third
    assert trie.unique_prefix_value("mod_b.Shared") is Other
    assert trie.unique_prefix_for_type(Third) == "mod_a.Shared"
    assert trie.unique_prefix_for_type(Other) == "mod_b.Shared"
    assert trie.get_unique_prefixes() == {
        "mod_a.Shared": Third,
        "mod_b.Shared": Other,
    }
