from types import SimpleNamespace

from metaflow.runtime import NativeRuntime
from metaflow.tuple_util import ForeachFrame


def _make_runtime(graph, finished):
    runtime = NativeRuntime.__new__(NativeRuntime)
    runtime._graph = graph
    runtime._finished = finished
    runtime._translate_index = lambda task, next_step, *args, **kwargs: None
    queued = []
    runtime._queue_push = lambda step, args, index: queued.append((step, args, index))
    return runtime, queued


def _foreach_join_graph(branches):
    return {
        "split_step": SimpleNamespace(type="foreach", out_funcs=["switch_step"]),
        "join_step": SimpleNamespace(
            split_parents=["split_step"],
            in_funcs=branches,
            parallel_foreach=False,
        ),
    }


def _make_task(step, frame, iteration_stack=()):
    foreach_stack = (frame,)
    return SimpleNamespace(
        step=step,
        is_cloned=False,
        finished_id=(step, foreach_stack, iteration_stack),
        path=f"run/{step}/{frame.index}",
        results=SimpleNamespace(is_none=lambda key: True),
    )


def test_foreach_join_after_split_switch_preserves_split_order():
    branches = ["branch_a", "branch_b"]
    # Interleave branches across split indices 0..4 so grouping by parent
    # branch would reorder inputs away from split-index order.
    branch_by_index = ["branch_b", "branch_a", "branch_b", "branch_a", "branch_b"]
    num_splits = len(branch_by_index)

    finished = {}
    expected = []
    for idx, branch in enumerate(branch_by_index):
        frame = ForeachFrame(
            step="split_step", var="x", num_splits=num_splits, index=idx
        )
        path = f"run/{branch}/{idx}"
        finished[(branch, (frame,), ())] = path
        expected.append(path)

    last_frame = ForeachFrame(
        step="split_step", var="x", num_splits=num_splits, index=num_splits - 1
    )
    task = _make_task(branch_by_index[-1], last_frame)

    runtime, queued = _make_runtime(_foreach_join_graph(branches), finished)
    runtime._queue_task_join(task, ["join_step"])

    assert len(queued) == 1
    step, args, _ = queued[0]
    assert step == "join_step"
    assert args["join_type"] == "foreach"
    assert args["input_paths"] == expected


def test_foreach_join_after_split_switch_waits_for_all_splits():
    branches = ["branch_a", "branch_b"]
    num_splits = 3
    finished = {
        (
            "branch_b",
            (ForeachFrame(step="split_step", var="x", num_splits=num_splits, index=0),),
            (),
        ): "run/branch_b/0",
        (
            "branch_a",
            (ForeachFrame(step="split_step", var="x", num_splits=num_splits, index=2),),
            (),
        ): "run/branch_a/2",
    }
    task = _make_task(
        "branch_a",
        ForeachFrame(step="split_step", var="x", num_splits=num_splits, index=2),
    )

    runtime, queued = _make_runtime(_foreach_join_graph(branches), finished)
    runtime._queue_task_join(task, ["join_step"])

    assert queued == []
