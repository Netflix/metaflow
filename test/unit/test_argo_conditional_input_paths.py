import base64
from math import inf

import pytest

from metaflow import FlowSpec, step
from metaflow.plugins.argo.argo_workflows import ArgoWorkflows
from metaflow.plugins.argo.conditional_input_paths import generate_input_paths
from metaflow.util import compress_list, decompress_list

RUN_ID = "argo-run"


class ChainSkipReproFlow(FlowSpec):
    @step
    def start(self):
        self.route1 = "step2"
        self.next({"end": self.end, "step2": self.step2}, condition="route1")

    @step
    def step2(self):
        self.route2 = "end"
        self.next({"end": self.end, "step3": self.step3}, condition="route2")

    @step
    def step3(self):
        self.next(self.end)

    @step
    def end(self):
        pass


@pytest.fixture
def chain_skip_argo(mocker):
    mocker.patch.object(ArgoWorkflows, "_compile_workflow_template", return_value=None)
    mocker.patch.object(ArgoWorkflows, "_compile_sensor", return_value=None)

    return ArgoWorkflows(
        name="chain-skip-repro",
        graph=ChainSkipReproFlow._graph,
        flow=ChainSkipReproFlow(use_cli=False),
        code_package_metadata={},
        code_package_sha="sha",
        code_package_url="s3://metaflow/chain-skip-repro",
        production_token="token",
        metadata=None,
        flow_datastore=None,
        environment=None,
        event_logger=None,
        monitor=None,
        username="test-user",
    )


def _encode_input_paths(paths):
    return base64.b64encode(compress_list(paths, zlibmin=inf).encode("utf-8")).decode(
        "utf-8"
    )


def _decode_input_paths(paths):
    return decompress_list(paths)


def _task_path(step_name):
    return "%s/%s/%s-task" % (RUN_ID, step_name, step_name)


def _unresolved_task_path(step_name):
    return "%s/%s/{{{{tasks.%s.outputs.parameters.task-id}}}}" % (
        RUN_ID,
        step_name,
        step_name,
    )


def _skipped_task_path(step_name):
    return "%s/%s/SKIPPED" % (RUN_ID, step_name)


def test_chain_skip_fallback_uses_latest_executed_split_switch(chain_skip_argo):
    node = chain_skip_argo.graph["end"]
    assert node.in_funcs == ["start", "step2", "step3"]

    skippable_steps = chain_skip_argo._skippable_input_steps_in_dag_order(node)
    assert skippable_steps == ["step2", "start"]

    input_paths = _encode_input_paths(
        [_task_path("start"), _task_path("step2"), _unresolved_task_path("step3")]
    )

    result = generate_input_paths(input_paths, skippable_steps)

    assert _decode_input_paths(result) == [_task_path("step2")]


def test_chain_skip_with_skipped_sentinel(chain_skip_argo):
    """Same as above but with the legacy SKIPPED task-id sentinel."""
    node = chain_skip_argo.graph["end"]
    skippable_steps = chain_skip_argo._skippable_input_steps_in_dag_order(node)

    input_paths = _encode_input_paths(
        [_task_path("start"), _task_path("step2"), _skipped_task_path("step3")]
    )

    result = generate_input_paths(input_paths, skippable_steps)

    assert _decode_input_paths(result) == [_task_path("step2")]


def test_chain_skip_with_empty_task_id(chain_skip_argo):
    """Argo >=3.7.13 resolves a skipped task's task-id to an empty string."""
    node = chain_skip_argo.graph["end"]
    skippable_steps = chain_skip_argo._skippable_input_steps_in_dag_order(node)

    input_paths = _encode_input_paths(
        [_task_path("start"), _task_path("step2"), "%s/step3/" % RUN_ID]
    )

    result = generate_input_paths(input_paths, skippable_steps)

    assert _decode_input_paths(result) == [_task_path("step2")]


@pytest.mark.parametrize(
    "paths, skippable_steps, expected",
    [
        (
            [_task_path("left"), _task_path("right")],
            [],
            [_task_path("left"), _task_path("right")],
        ),
        (
            [_task_path("start"), _task_path("branch")],
            ["start"],
            [_task_path("branch")],
        ),
        ([_task_path("step"), _task_path("step2")], ["step"], [_task_path("step2")]),
        (
            [_task_path("start"), _skipped_task_path("branch")],
            ["start"],
            [_task_path("start")],
        ),
        (
            [_task_path("start"), _task_path("step2"), _skipped_task_path("step3")],
            ["step2", "start"],
            [_task_path("step2")],
        ),
        (
            [_skipped_task_path("left"), _task_path("right")],
            [],
            [_task_path("right")],
        ),
    ],
    ids=[
        "normal_join",
        "non_skippable_executed",
        "exact_step_name",
        "skipped_non_skippable",
        "skipped_with_skippable_fallback",
        "skipped_no_skippable_steps",
    ],
)
def test_generate_input_paths_filters_by_exact_step_name(
    paths, skippable_steps, expected
):
    result = generate_input_paths(_encode_input_paths(paths), skippable_steps)

    assert _decode_input_paths(result) == expected


def test_outer_split_with_skipping_switch_preserves_both_branches():
    # start -> [b1(switch) -> {c1, outer_join}, b2] -> outer_join
    skip_if_seen = {"b1": {"c1"}}
    skipped = _encode_input_paths(
        [_task_path("b1"), _skipped_task_path("c1"), _task_path("b2")]
    )
    assert _decode_input_paths(generate_input_paths(skipped, ["b1"], skip_if_seen)) == [
        _task_path("b1"),
        _task_path("b2"),
    ]

    taken = _encode_input_paths([_task_path("b1"), _task_path("c1"), _task_path("b2")])
    assert _decode_input_paths(generate_input_paths(taken, ["b1"], skip_if_seen)) == [
        _task_path("c1"),
        _task_path("b2"),
    ]


def test_skip_map_avoids_shell_pipe_for_multi_branch_switch(mocker):
    import subprocess
    import sys

    class TwoBranchSkipFlow(FlowSpec):
        @step
        def start(self):
            self.route = "end"
            self.next(
                {"b1": self.b1, "b2": self.b2, "end": self.end}, condition="route"
            )

        @step
        def b1(self):
            self.next(self.end)

        @step
        def b2(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    mocker.patch.object(ArgoWorkflows, "_compile_workflow_template", return_value=None)
    mocker.patch.object(ArgoWorkflows, "_compile_sensor", return_value=None)
    argo = ArgoWorkflows(
        name="two-branch-skip",
        graph=TwoBranchSkipFlow._graph,
        flow=TwoBranchSkipFlow(use_cli=False),
        code_package_metadata={},
        code_package_sha="sha",
        code_package_url="s3://metaflow/two-branch-skip",
        production_token="token",
        metadata=None,
        flow_datastore=None,
        environment=None,
        event_logger=None,
        monitor=None,
        username="test-user",
    )
    node = argo.graph["end"]
    skippable = argo._skippable_input_steps_in_dag_order(node)
    in_set = set(node.in_funcs)
    seen, stack = set(), list(argo.graph["start"].out_funcs)
    while stack:
        cur = stack.pop()
        if cur not in (node.name, "start") and cur not in seen:
            seen.add(cur)
            stack.extend(argo.graph[cur].out_funcs)
    skip_arg = "start:%s" % "+".join(sorted(seen & in_set))
    assert "|" not in skip_arg
    assert skip_arg == "start:b1+b2"

    encoded = _encode_input_paths(
        [_task_path("start"), _task_path("b1"), _skipped_task_path("b2")]
    )
    out = subprocess.check_output(
        [
            sys.executable,
            "-m",
            "metaflow.plugins.argo.conditional_input_paths",
            encoded,
            ",".join(skippable),
            skip_arg,
        ],
        text=True,
    ).strip()
    assert _decode_input_paths(out) == [_task_path("b1")]
