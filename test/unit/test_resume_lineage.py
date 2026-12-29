"""Lineage of tasks in a resumed run.

`Task.parent_tasks` and `Task.child_tasks` match tasks on the `foreach-execution-path`
metadata. Tasks that `resume` clones into the new run carry only their origin metadata,
so the lookup found nothing and the lineage came back empty, see #3591.
"""

import os
import re
import subprocess
import sys
import textwrap

import pytest

FLOW = textwrap.dedent("""
    import os
    from metaflow import FlowSpec, step

    class ShardFlow(FlowSpec):
        @step
        def start(self):
            self.shards = ["eu", "us", "ap"]
            self.next(self.prep, foreach="shards")

        @step
        def prep(self):
            self.shard = self.input
            self.next(self.train)

        @step
        def train(self):
            if os.environ.get("FAIL") and self.shard == "us":
                raise ValueError("transient")
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    if __name__ == "__main__":
        ShardFlow()
    """)

LINEAGE = textwrap.dedent("""
    import sys
    from metaflow import Run, namespace

    namespace(None)
    run = Run("ShardFlow/" + sys.argv[1])
    for task in run["train"]:
        print("LINEAGE %s %s" % (task.data.shard, sorted(p.data.shard for p in task.parent_tasks)))
    """)


def _run(cwd, args, extra_env=None):
    env = dict(os.environ)
    env.update(
        {
            "USERNAME": "resume-lineage-test",
            "METAFLOW_DEFAULT_METADATA": "local",
            "METAFLOW_DEFAULT_DATASTORE": "local",
        }
    )
    env.update(extra_env or {})
    return subprocess.run(
        [sys.executable, *args], cwd=cwd, env=env, capture_output=True, text=True
    )


@pytest.fixture()
def workspace(tmp_path):
    (tmp_path / "flow.py").write_text(FLOW)
    (tmp_path / "lineage.py").write_text(LINEAGE)
    return tmp_path


def _lineage(cwd, run_id):
    result = _run(cwd, ["lineage.py", run_id])
    assert result.returncode == 0, result.stdout + result.stderr
    out = {}
    for line in result.stdout.splitlines():
        if line.startswith("LINEAGE "):
            _, shard, parents = line.split(" ", 2)
            out[shard] = parents.strip()
    return out


def test_resumed_run_keeps_parent_tasks(workspace):
    run = _run(workspace, ["flow.py", "run", "--run-id-file", "id"])
    assert run.returncode == 0, run.stdout + run.stderr
    origin_run_id = (workspace / "id").read_text().strip()

    # the same run, but with one shard failing, so that resume has work to do
    failed = _run(workspace, ["flow.py", "run", "--run-id-file", "id2"], {"FAIL": "1"})
    assert failed.returncode != 0
    failed_run_id = (workspace / "id2").read_text().strip()

    resumed = _run(
        workspace, ["flow.py", "resume", "--origin-run-id", failed_run_id, "train"]
    )
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr

    # resume creates a new run; its id is in every task line it logs
    resumed_run_id = re.search(r"\[(\d+)/", resumed.stdout + resumed.stderr).group(1)

    assert _lineage(workspace, origin_run_id) == {
        "eu": "['eu']",
        "us": "['us']",
        "ap": "['ap']",
    }
    assert _lineage(workspace, resumed_run_id) == {
        "eu": "['eu']",
        "us": "['us']",
        "ap": "['ap']",
    }
