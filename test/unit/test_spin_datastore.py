from types import SimpleNamespace

import pytest

from metaflow import FlowSpec, Parameter, Runner, step
from metaflow.client import core as client_core
from metaflow.client.core import Task
from metaflow.datastore import FlowDataStore, SpinTaskDatastore, TaskDataStoreSet
from metaflow.datastore.content_addressed_store import ContentAddressedStore
from metaflow.exception import UnhandledInMergeArtifactsException
from metaflow.plugins.datastores.local_storage import LocalStorage
from metaflow.plugins.datastores.spin_storage import SpinStorage
from metaflow.plugins.metadata_providers.local import LocalMetadataProvider
from metaflow.task import MetaflowTask


class _NoNeqValue:
    """Picklable helper whose __ne__ fails if merge_artifacts compares raw values instead of SHAs."""

    def __init__(self, vals):
        self.vals = vals

    def __ne__(self, other):
        raise AssertionError("merge_artifacts compared raw values instead of SHAs")


def _make_flow_datastore(tmp_path, storage_cls, flow_name="SpinTestFlow"):
    FlowDataStore.content_addressed_store = ContentAddressedStore
    return FlowDataStore(
        flow_name, environment=None, storage_impl=storage_cls, ds_root=str(tmp_path)
    )


def _save_task_artifacts(flow_ds, run_id, step_name, task_id, artifacts):
    ds = flow_ds.get_task_datastore(run_id, step_name, task_id, attempt=0, mode="w")
    ds.init_task()
    ds.save_artifacts(artifacts.items(), len_hint=len(artifacts))
    ds.done()
    return ds


def test_spin_datastore_is_none_items_keys_and_pathspecs(tmp_path):
    orig_ds_root = tmp_path / "orig"
    orig_ds_root.mkdir()
    flow_ds = _make_flow_datastore(orig_ds_root, LocalStorage)
    _save_task_artifacts(
        flow_ds,
        "100",
        "step_a",
        "1",
        {
            "kept": 10,
            "same": "same_val",
            "null_orig": None,
            "_foreach_stack": [SimpleNamespace(index=2)],
            "_transition": (["join"], None),
        },
    )
    read_orig = flow_ds.get_task_datastore("100", "step_a", "1", attempt=0, mode="r")
    spin_ds = SpinTaskDatastore(
        "SpinTestFlow",
        "100",
        "step_a",
        "1",
        read_orig,
        {
            "kept": 99,
            "same": "same_val",
            "spin_only": "hello",
            "spin_none": None,
        },
    )

    assert spin_ds.pathspec == "100/step_a/1"
    assert spin_ds.pathspec_index == "100/step_a[2]"
    assert spin_ds.keys_for_artifacts(["kept", "missing"]) == [
        read_orig._objects["kept"],
        None,
    ]
    assert spin_ds.is_none("missing") is True
    assert spin_ds.is_none("null_orig") is True
    assert spin_ds.is_none("spin_none") is True
    assert spin_ds.is_none("kept") is False

    items_map = dict(spin_ds.items())
    assert set(items_map) == {
        "kept",
        "same",
        "null_orig",
        "_foreach_stack",
        "spin_only",
        "spin_none",
    }
    assert isinstance(items_map["kept"], str)
    assert items_map["kept"] != read_orig._objects["kept"]
    assert items_map["same"] == read_orig._objects["same"]
    assert items_map["null_orig"] == read_orig._objects["null_orig"]


def test_init_data_uses_orig_flow_datastore_when_more_than_four_inputs(tmp_path):
    orig_root = tmp_path / "orig"
    spin_root = tmp_path / "spin"
    orig_root.mkdir()
    spin_root.mkdir()

    orig_flow_ds = _make_flow_datastore(orig_root, LocalStorage)
    spin_flow_ds = _make_flow_datastore(spin_root, SpinStorage)

    input_paths = []
    for i in range(6):
        _save_task_artifacts(
            orig_flow_ds,
            "100",
            "body",
            str(i),
            {
                "val": i,
                "_foreach_stack": [
                    SimpleNamespace(
                        step="body", var="x", num_splits=6, index=i, value=i
                    )
                ],
            },
        )
        input_paths.append(f"100/body/{i}/0")

    class DummyFlow:
        name = "SpinTestFlow"

    task = MetaflowTask(
        DummyFlow(),
        spin_flow_ds,
        metadata=None,
        environment=None,
        console_logger=lambda *a, **k: None,
        event_logger=None,
        monitor=None,
        ubf_context=None,
        orig_flow_datastore=orig_flow_ds,
        spin_artifacts={"100/body/2": {"val": 200}},
    )

    ds_list = task._init_data("200", "foreach", input_paths)
    assert [ds.pathspec for ds in ds_list] == [f"100/body/{i}" for i in range(6)]
    assert [ds["val"] for ds in ds_list] == [0, 1, 200, 3, 4, 5]


def test_spin_join_persist_transfers_passdown_and_merged_blobs(tmp_path):
    orig_root = tmp_path / "orig"
    spin_root = tmp_path / "spin"
    orig_root.mkdir()
    spin_root.mkdir()

    orig_flow_ds = _make_flow_datastore(
        orig_root, LocalStorage, flow_name="JoinSpinFlow"
    )
    spin_flow_ds = _make_flow_datastore(
        spin_root, SpinStorage, flow_name="JoinSpinFlow"
    )

    _save_task_artifacts(
        orig_flow_ds,
        "100",
        "branch_a",
        "1",
        {
            "common": "shared",
            "from_a": 123,
            "alpha": 0.5,
            "_foreach_stack": [],
            "_graph_info": {"steps": {}},
        },
    )
    _save_task_artifacts(
        orig_flow_ds,
        "100",
        "branch_b",
        "2",
        {
            "common": "shared",
            "alpha": 0.5,
            "_foreach_stack": [],
            "_graph_info": {"steps": {}},
        },
    )

    spin_inputs = TaskDataStoreSet(
        spin_flow_ds,
        "100",
        pathspecs=["100/branch_a/1/0", "100/branch_b/2/0"],
        join_type="linear",
        orig_flow_datastore=orig_flow_ds,
        spin_artifacts={"100/branch_a/1": {"from_a": 999, "spin_only": "injected"}},
    )
    inp_a = spin_inputs.get_with_pathspec("100/branch_a/1")
    inp_b = spin_inputs.get_with_pathspec("100/branch_b/2")

    class JoinSpinFlow(FlowSpec):
        alpha = Parameter("alpha", default=0.1)
        _current_step = "join"
        _graph = {"join": SimpleNamespace(type="join")}

        @step
        def start(self):
            self.next(self.branch_a, self.branch_b)

        @step
        def branch_a(self):
            self.next(self.join)

        @step
        def branch_b(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    output = spin_flow_ds.get_task_datastore(
        "200", "join", "10", attempt=0, mode="w", persist=True
    )
    output.init_task()

    flow = JoinSpinFlow(use_cli=False)
    flow._set_datastore(output)
    flow._graph = JoinSpinFlow._graph

    flow_a = JoinSpinFlow(use_cli=False)
    flow_a._set_datastore(inp_a)
    flow_b = JoinSpinFlow(use_cli=False)
    flow_b._set_datastore(inp_b)

    output.passdown_partial(inp_a, ["alpha", "_graph_info"])
    flow.merge_artifacts([flow_a, flow_b])

    # Merged artifacts must already be readable from spin datastore during the join step.
    assert flow.common == "shared"
    assert flow.from_a == 999
    assert flow.spin_only == "injected"

    flow.joined_val = "ok"
    output.persist(flow)
    output.done()

    # Re-open from SpinStorage only (no orig_flow_datastore) to confirm no dangling SHAs.
    persisted = spin_flow_ds.get_task_datastore(
        "200", "join", "10", attempt=0, mode="r"
    )
    assert persisted["alpha"] == 0.5
    assert persisted["_graph_info"] == {"steps": {}}
    assert persisted["common"] == "shared"
    assert persisted["from_a"] == 999
    assert persisted["spin_only"] == "injected"
    assert persisted["joined_val"] == "ok"


def test_spin_linear_persist_saves_unaccessed_spin_artifacts(tmp_path):
    orig_root = tmp_path / "orig"
    spin_root = tmp_path / "spin"
    orig_root.mkdir()
    spin_root.mkdir()

    orig_flow_ds = _make_flow_datastore(
        orig_root, LocalStorage, flow_name="LinearSpinFlow"
    )
    spin_flow_ds = _make_flow_datastore(
        spin_root, SpinStorage, flow_name="LinearSpinFlow"
    )
    _save_task_artifacts(orig_flow_ds, "100", "start", "1", {"x": 1, "kept": "ok"})

    inp = spin_flow_ds.get_task_datastore(
        "100",
        "start",
        "1",
        attempt=0,
        orig_flow_datastore=orig_flow_ds,
        spin_artifacts={"x": 99, "unaccessed": 42},
    )

    class LinearFlow(FlowSpec):
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    flow = LinearFlow(use_cli=False)
    flow._set_datastore(inp)

    output = spin_flow_ds.get_task_datastore(
        "200", "next_step", "1", attempt=0, mode="w", persist=True
    )
    output.init_task()
    output.persist(flow)
    output.done()

    persisted = spin_flow_ds.get_task_datastore(
        "200", "next_step", "1", attempt=0, mode="r"
    )
    assert persisted["x"] == 99
    assert persisted["unaccessed"] == 42
    assert persisted["kept"] == "ok"


def test_spin_join_merge_matching_overrides(tmp_path):
    orig_root = tmp_path / "orig"
    spin_root = tmp_path / "spin"
    orig_root.mkdir()
    spin_root.mkdir()

    orig_flow_ds = _make_flow_datastore(
        orig_root, LocalStorage, flow_name="MatchJoinFlow"
    )
    spin_flow_ds = _make_flow_datastore(
        spin_root, SpinStorage, flow_name="MatchJoinFlow"
    )
    _save_task_artifacts(
        orig_flow_ds, "100", "a", "1", {"common": "shared", "_foreach_stack": []}
    )
    _save_task_artifacts(
        orig_flow_ds, "100", "b", "2", {"common": "shared", "_foreach_stack": []}
    )

    class MatchJoinFlow(FlowSpec):
        _current_step = "join"
        _graph = {"join": SimpleNamespace(type="join")}

        @step
        def start(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.join)

        @step
        def b(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    def _run_merge(spin_overrides, attempt):
        spin_inputs = TaskDataStoreSet(
            spin_flow_ds,
            "100",
            pathspecs=["100/a/1/0", "100/b/2/0"],
            join_type="linear",
            orig_flow_datastore=orig_flow_ds,
            spin_artifacts=spin_overrides,
        )
        output = spin_flow_ds.get_task_datastore(
            "200", "join", "10", attempt=attempt, mode="w", persist=True
        )
        output.init_task()
        flow = MatchJoinFlow(use_cli=False)
        flow._set_datastore(output)
        flow._graph = MatchJoinFlow._graph
        flow_a = MatchJoinFlow(use_cli=False)
        flow_a._set_datastore(spin_inputs.get_with_pathspec("100/a/1"))
        flow_b = MatchJoinFlow(use_cli=False)
        flow_b._set_datastore(spin_inputs.get_with_pathspec("100/b/2"))
        flow.merge_artifacts([flow_a, flow_b])
        output.persist(flow)
        output.done()
        return spin_flow_ds.get_task_datastore(
            "200", "join", "10", attempt=attempt, mode="r"
        )

    persisted = _run_merge(
        {
            # Override matches branch b's persisted value AND overrides both branches
            # with separate instances whose __ne__ raises if raw values are compared.
            "100/a/1": {"common": "shared", "custom": _NoNeqValue([1, 2])},
            "100/b/2": {"custom": _NoNeqValue([1, 2])},
        },
        attempt=0,
    )
    assert persisted["common"] == "shared"
    assert persisted["custom"].vals == [1, 2]

    with pytest.raises(UnhandledInMergeArtifactsException):
        _run_merge({"100/a/1": {"common": "diverged"}}, attempt=1)


def test_spin_linear_persist_saves_parameter_override(tmp_path):
    orig_root = tmp_path / "orig"
    spin_root = tmp_path / "spin"
    orig_root.mkdir()
    spin_root.mkdir()

    orig_flow_ds = _make_flow_datastore(
        orig_root, LocalStorage, flow_name="ParamSpinFlow"
    )
    spin_flow_ds = _make_flow_datastore(
        spin_root, SpinStorage, flow_name="ParamSpinFlow"
    )
    _save_task_artifacts(
        orig_flow_ds,
        "100",
        "start",
        "1",
        {
            "alpha": 0.1,
            "beta": "orig_beta",
            "CONST_VAL": "orig_const",
            "x": 1,
            "_graph_info": {"steps": {}},
        },
    )

    class ParamSpinFlow(FlowSpec):
        alpha = Parameter("alpha", default=0.1)
        beta = Parameter("beta", default="orig_beta")
        CONST_VAL = "orig_const"

        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    ParamSpinFlow._process_config_decorators({}, process_configs=False)
    inp = spin_flow_ds.get_task_datastore(
        "100",
        "start",
        "1",
        attempt=0,
        orig_flow_datastore=orig_flow_ds,
        spin_artifacts={"alpha": 0.99, "beta": "new_beta", "CONST_VAL": "new_const"},
    )
    flow = ParamSpinFlow(use_cli=False)
    task = MetaflowTask(
        flow,
        spin_flow_ds,
        metadata=None,
        environment=None,
        console_logger=lambda *a, **k: None,
        event_logger=None,
        monitor=None,
        ubf_context=None,
        orig_flow_datastore=orig_flow_ds,
    )
    flow._set_datastore(inp)
    task._init_parameters(inp, passdown=False)
    assert flow.alpha == 0.99
    assert flow.CONST_VAL == "orig_const"
    # Intentionally leave flow.beta unaccessed before persist().

    output = spin_flow_ds.get_task_datastore(
        "200", "end", "1", attempt=0, mode="w", persist=True
    )
    output.init_task()
    output.persist(flow)
    output.done()

    persisted = spin_flow_ds.get_task_datastore("200", "end", "1", attempt=0, mode="r")
    assert persisted["alpha"] == 0.99
    assert persisted["beta"] == "new_beta"
    assert persisted["CONST_VAL"] == "new_const"
    assert persisted["x"] == 1


def _setup_mock_task_graph(monkeypatch, graph_info, tasks):
    """Register in-memory task records/metadata/artifacts for parent_task_pathspecs tests."""
    import re

    def fake_get_object(cls, obj_type, sub_type, filters, attempt, *args):
        if (obj_type, sub_type) == ("task", "self"):
            pathspec = "/".join(args[:4])
            if pathspec in tasks:
                return {"flow_id": args[0], "task_id": args[3], "ts_epoch": 1000}
            return None
        if (obj_type, sub_type) == ("task", "metadata"):
            pathspec = "/".join(args[:4])
            info = tasks.get(pathspec, {})
            meta = []
            if info.get("fep") is not None:
                meta.append(
                    {
                        "field_name": "foreach-execution-path",
                        "value": info["fep"],
                        "ts_epoch": 1000,
                        "type": "foreach-execution-path",
                    }
                )
            return meta
        if (obj_type, sub_type) == ("artifact", "self"):
            pathspec = "/".join(args[:4])
            art_name = args[4]
            info = tasks.get(pathspec, {})
            if art_name == "_graph_info" or art_name in info.get("artifacts", {}):
                return {"name": art_name, "ts_epoch": 1000}
            return None
        return None

    def fake_filter_tasks(cls, flow_id, run_id, step_name, field_name, pattern):
        regex = re.compile(pattern)
        matched = []
        for pathspec, info in tasks.items():
            f, r, s, _ = pathspec.split("/")
            if (f, r, s) != (flow_id, run_id, step_name):
                continue
            if pattern == ".*" or (
                field_name == "foreach-execution-path"
                and info.get("fep") is not None
                and regex.fullmatch(info["fep"])
            ):
                matched.append(pathspec)
        return matched

    from metaflow.client.core import DataArtifact

    def fake_artifact_data(self):
        task_pathspec = "/".join(self.path_components[:4])
        if self.id == "_graph_info":
            return graph_info
        return tasks[task_pathspec]["artifacts"][self.id]

    monkeypatch.setattr(client_core, "current_metadata", LocalMetadataProvider)
    monkeypatch.setattr(client_core, "current_namespace", None)
    monkeypatch.setattr(
        LocalMetadataProvider, "get_object", classmethod(fake_get_object)
    )
    monkeypatch.setattr(
        LocalMetadataProvider,
        "filter_tasks_by_metadata",
        classmethod(fake_filter_tasks),
    )
    monkeypatch.setattr(DataArtifact, "data", property(fake_artifact_data))


def test_parent_task_pathspecs_nested_foreach_with_switch_join(monkeypatch):
    graph_info = {
        "steps": {
            "start": {"type": "start", "next": ["outer"]},
            "outer": {
                "type": "split-foreach",
                "next": ["inner"],
                "matching_join": "outer_join",
            },
            "inner": {
                "type": "split-foreach",
                "next": ["cond"],
                "matching_join": "inner_join",
            },
            "cond": {
                "type": "split-switch",
                "next": ["case_a", "case_b", "inner_join"],
            },
            "case_a": {"type": "linear", "next": ["inner_join"]},
            "case_b": {"type": "linear", "next": ["inner_join"]},
            "inner_join": {"type": "join", "next": ["outer_join"]},
            "outer_join": {"type": "join", "next": ["end"]},
            "end": {"type": "end", "next": []},
        }
    }
    tasks = {
        # outer:0 -> inner:0 took case_a; inner:1 took case_b; inner:2 took shortcut to inner_join
        "F/1/cond/10": {
            "fep": "outer:0,inner:0",
            "artifacts": {"_transition": (["case_a"], None)},
        },
        "F/1/case_a/11": {
            "fep": "outer:0,inner:0",
            "artifacts": {"_transition": (["inner_join"], None)},
        },
        "F/1/cond/12": {
            "fep": "outer:0,inner:1",
            "artifacts": {"_transition": (["case_b"], None)},
        },
        "F/1/case_b/13": {
            "fep": "outer:0,inner:1",
            "artifacts": {"_transition": (["inner_join"], None)},
        },
        "F/1/cond/14": {
            "fep": "outer:0,inner:2",
            "artifacts": {"_transition": (["inner_join"], None)},
        },
        "F/1/inner_join/15": {"fep": "outer:0", "artifacts": {}},
        # outer:1 sibling tasks must not leak into outer:0's inner_join
        "F/1/case_a/20": {
            "fep": "outer:1,inner:0",
            "artifacts": {"_transition": (["inner_join"], None)},
        },
        "F/1/inner_join/21": {"fep": "outer:1", "artifacts": {}},
    }
    _setup_mock_task_graph(monkeypatch, graph_info, tasks)

    join_task = Task("F/1/inner_join/15", _namespace_check=False)
    assert sorted(join_task.parent_task_pathspecs) == [
        "F/1/case_a/11",
        "F/1/case_b/13",
        "F/1/cond/14",
    ]


def test_parent_task_pathspecs_recursive_switch_standalone_and_in_foreach(monkeypatch):
    graph_info = {
        "steps": {
            "start": {"type": "start", "next": ["outer"]},
            "outer": {
                "type": "split-foreach",
                "next": ["prep"],
                "matching_join": "end",
            },
            "prep": {"type": "linear", "next": ["loop"]},
            "loop": {"type": "split-switch", "next": ["loop", "end"]},
            "end": {"type": "join", "next": []},
        }
    }
    tasks = {
        # Branch outer:0 loops 3 times: iter 0, 1, 2 -> end
        "F/1/prep/1": {"fep": "outer:0", "artifacts": {}},
        "F/1/loop/2": {
            "fep": "outer:0",
            "artifacts": {"_iteration_stack": [0], "_transition": (["loop"], None)},
        },
        "F/1/loop/3": {
            "fep": "outer:0",
            "artifacts": {"_iteration_stack": [1], "_transition": (["loop"], None)},
        },
        "F/1/loop/4": {
            "fep": "outer:0",
            "artifacts": {"_iteration_stack": [2], "_transition": (["end"], None)},
        },
        # Branch outer:1 loops 2 times: iter 0, 1 -> end
        "F/1/prep/5": {"fep": "outer:1", "artifacts": {}},
        "F/1/loop/6": {
            "fep": "outer:1",
            "artifacts": {"_iteration_stack": [0], "_transition": (["loop"], None)},
        },
        "F/1/loop/7": {
            "fep": "outer:1",
            "artifacts": {"_iteration_stack": [1], "_transition": (["end"], None)},
        },
        "F/1/end/8": {"fep": None, "artifacts": {}},
    }
    _setup_mock_task_graph(monkeypatch, graph_info, tasks)

    assert list(Task("F/1/loop/2", _namespace_check=False).parent_task_pathspecs) == [
        "F/1/prep/1"
    ]
    assert list(Task("F/1/loop/3", _namespace_check=False).parent_task_pathspecs) == [
        "F/1/loop/2"
    ]
    assert list(Task("F/1/loop/4", _namespace_check=False).parent_task_pathspecs) == [
        "F/1/loop/3"
    ]
    assert sorted(Task("F/1/end/8", _namespace_check=False).parent_task_pathspecs) == [
        "F/1/loop/4",
        "F/1/loop/7",
    ]


def test_parent_task_pathspecs_recursive_switch_standalone(monkeypatch):
    graph_info = {
        "steps": {
            "start": {"type": "start", "next": ["loop"]},
            "loop": {"type": "split-switch", "next": ["loop", "end"]},
            "end": {"type": "end", "next": []},
        }
    }
    tasks = {
        "F/2/start/1": {"fep": None, "artifacts": {"_transition": (["loop"], None)}},
        "F/2/loop/2": {
            "fep": None,
            "artifacts": {"_iteration_stack": [0], "_transition": (["loop"], None)},
        },
        "F/2/loop/3": {
            "fep": None,
            "artifacts": {"_iteration_stack": [1], "_transition": (["end"], None)},
        },
        "F/2/end/4": {"fep": None, "artifacts": {}},
    }
    _setup_mock_task_graph(monkeypatch, graph_info, tasks)

    assert list(Task("F/2/loop/2", _namespace_check=False).parent_task_pathspecs) == [
        "F/2/start/1"
    ]
    assert list(Task("F/2/loop/3", _namespace_check=False).parent_task_pathspecs) == [
        "F/2/loop/2"
    ]
    assert list(Task("F/2/end/4", _namespace_check=False).parent_task_pathspecs) == [
        "F/2/loop/3"
    ]


E2E_SPIN_FLOW = """
from metaflow import FlowSpec, Parameter, step


class E2ESpinJoinAndSwitchFlow(FlowSpec):
    alpha = Parameter("alpha", default=0.5)

    @step
    def start(self):
        self.outers = [0, 1]
        self.shared = "from_start"
        self.next(self.outer_step, foreach="outers")

    @step
    def outer_step(self):
        self.inners = [0, 1, 2, 3, 4]
        self.next(self.inner_step, foreach="inners")

    @step
    def inner_step(self):
        self.is_even = self.input % 2 == 0
        self.next({True: self.even_step, False: self.odd_step}, condition="is_even")

    @step
    def even_step(self):
        self.val = self.input
        self.next(self.inner_join)

    @step
    def odd_step(self):
        self.val = self.input
        self.next(self.inner_join)

    @step
    def inner_join(self, inputs):
        self.vals = sorted(inp.val for inp in inputs)
        self.merge_artifacts(inputs, include=["shared"])
        self.next(self.outer_join)

    @step
    def outer_join(self, inputs):
        self.all_vals = sorted(tuple(inp.vals) for inp in inputs)
        self.count = 0
        self.next(self.loop)

    @step
    def loop(self):
        self.count += 1
        self.done = self.count >= 2
        self.next({True: self.end, False: self.loop}, condition="done")

    @step
    def end(self):
        self.seen_alpha = self.alpha


if __name__ == "__main__":
    E2ESpinJoinAndSwitchFlow()
"""


def test_e2e_spin_nested_foreach_switch_join_and_recursive_switch(tmp_path):
    flow_file = tmp_path / "e2e_spin_flow.py"
    flow_file.write_text(E2E_SPIN_FLOW)

    with Runner(str(flow_file), cwd=str(tmp_path), show_output=False).run() as running:
        assert running.status == "successful"
        run = running.run

    inner_join_task = next(iter(run["inner_join"]))
    first_parent = next(inner_join_task.parent_task_pathspecs).split("/", 1)[1]
    join_artifacts = tmp_path / "join_artifacts.py"
    join_artifacts.write_text(
        f"ARTIFACTS = {{{first_parent!r}: {{'shared': 'from_start'}}}}\n"
    )
    with Runner(str(flow_file), cwd=str(tmp_path), show_output=False).spin(
        inner_join_task.pathspec, artifacts_module=str(join_artifacts), persist=True
    ) as spin_join:
        assert spin_join.task["vals"].data == [0, 1, 2, 3, 4]
        assert spin_join.task["shared"].data == "from_start"
        assert spin_join.task["alpha"].data == 0.5

    second_loop_task = sorted(run["loop"], key=lambda t: t.data.count)[-1]
    with Runner(str(flow_file), cwd=str(tmp_path), show_output=False).spin(
        second_loop_task.pathspec, persist=True
    ) as spin_loop:
        assert spin_loop.task["count"].data == 2

    end_task = run["end"].task
    end_artifacts = tmp_path / "end_artifacts.py"
    end_artifacts.write_text("ARTIFACTS = {'alpha': 0.99}\n")
    with Runner(str(flow_file), cwd=str(tmp_path), show_output=False).spin(
        end_task.pathspec, artifacts_module=str(end_artifacts), persist=True
    ) as spin_end:
        assert spin_end.task["count"].data == 2
        assert spin_end.task["seen_alpha"].data == 0.99
        assert spin_end.task["alpha"].data == 0.99
