from types import SimpleNamespace

from metaflow.runtime import NativeRuntime
from metaflow.task import MetaflowTask


class _FakeInput(dict):
    def __init__(self, step_name, data=None):
        super().__init__(data or {})
        self.step_name = step_name


def _make_runtime():
    runtime = NativeRuntime.__new__(NativeRuntime)
    runtime._graph = {
        "start": SimpleNamespace(type="start", out_funcs=["loop_a"]),
        "loop_a": SimpleNamespace(type="split-switch", out_funcs=["loop_a", "loop_b"]),
        "loop_b": SimpleNamespace(type="split-switch", out_funcs=["loop_b", "end"]),
        "end": SimpleNamespace(type="end", out_funcs=[]),
    }
    runtime._ran_or_scheduled_task_index = set()
    runtime._run_queue = []
    runtime._unprocessed_steps = set()
    return runtime


def _make_task(step, task_index):
    return SimpleNamespace(step=step, task_index=task_index, path=f"run/{step}/1")


def test_init_iteration_resets_when_entering_different_recursive_step():
    task = MetaflowTask.__new__(MetaflowTask)
    task.flow = SimpleNamespace()

    # Exiting loop_a (at iteration 2) directly into loop_b starts loop_b at [0].
    task._init_iteration(
        "loop_b", [_FakeInput("loop_a", {"_iteration_stack": [2]})], True
    )
    assert task.flow._iteration_stack == [0]

    # Looping inside loop_b increments its own counter.
    task._init_iteration(
        "loop_b", [_FakeInput("loop_b", {"_iteration_stack": [0]})], True
    )
    assert task.flow._iteration_stack == [1]

    # Exiting to a non-recursive step clears the stack.
    task._init_iteration(
        "end", [_FakeInput("loop_b", {"_iteration_stack": [1]})], False
    )
    assert task.flow._iteration_stack == []


def test_queue_task_switch_chained_recursive_loops_index():
    runtime = _make_runtime()

    # loop_a[ ][2] -> loop_b should pop loop_a's index and enter loop_b at 0.
    runtime._queue_task_switch(_make_task("loop_a", "loop_a[][2]"), ["loop_b"], True)
    assert runtime._run_queue == [("loop_b", {"input_paths": ["run/loop_a/1"]})]
    assert runtime._ran_or_scheduled_task_index == {"loop_b[][0]"}

    # Preserves foreach index too when chained inside a foreach.
    runtime._queue_task_switch(_make_task("loop_a", "loop_a[1][2]"), ["loop_b"], True)
    assert "loop_b[1][0]" in runtime._ran_or_scheduled_task_index

    # Exiting loop_b to a non-recursive step still produces an empty iteration index.
    runtime._queue_task_switch(_make_task("loop_b", "loop_b[][1]"), ["end"], True)
    assert "end[][]" in runtime._ran_or_scheduled_task_index

    # Re-queuing the cloned loop_b[][0] index is deduplicated on resume.
    runtime._queue_task_switch(_make_task("loop_a", "loop_a[][2]"), ["loop_b"], True)
    assert len(runtime._run_queue) == 3


def test_resume_pre_fix_chained_loop_skips_completed_legacy_index():
    runtime = _make_runtime()
    # Pre-fix run cloned loop_b starting at loop_a's final counter + 1 (3).
    runtime._ran_or_scheduled_task_index.update({"loop_b[][3]", "loop_b[][4]"})

    runtime._queue_task_switch(_make_task("loop_a", "loop_a[][2]"), ["loop_b"], True)
    assert runtime._run_queue == []

    # Same legacy match inside a foreach.
    runtime._ran_or_scheduled_task_index.add("loop_b[1][3]")
    runtime._queue_task_switch(_make_task("loop_a", "loop_a[1][2]"), ["loop_b"], True)
    assert runtime._run_queue == []

    # Next uncompleted iteration in the pre-fix run still schedules normally.
    runtime._queue_task_switch(_make_task("loop_b", "loop_b[][4]"), ["loop_b"], True)
    assert runtime._run_queue == [("loop_b", {"input_paths": ["run/loop_b/1"]})]
    assert "loop_b[][5]" in runtime._ran_or_scheduled_task_index
