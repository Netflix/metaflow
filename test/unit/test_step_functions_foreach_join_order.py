"""Regression tests for AWS Step Functions foreach join input ordering (#3590)."""

import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

import metaflow
from metaflow.plugins.aws.step_functions.dynamo_db_client import (
    DynamoDbClient,
    _FOREACH_JOIN_CHUNK_SIZE,
)


@pytest.fixture
def dynamodb_stub():
    """In-memory DynamoDB HTTP stub that returns string sets sorted alphabetically,
    simulating DynamoDB's unordered SS return order."""
    db = {}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            op = self.headers["X-Amz-Target"].split(".")[1]
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            out = {}
            if op == "UpdateItem":
                db.setdefault(req["Key"]["pathspec"]["S"], set()).update(
                    req["ExpressionAttributeValues"][":val"]["SS"]
                )
            elif op == "GetItem":
                # Reverse-sorted order ensures even small splits require
                # numeric index sorting rather than relying on ascending order.
                ids = sorted(db[req["Key"]["pathspec"]["S"]], reverse=True)
                out = {"Item": {"parent_task_ids_for_foreach_join": {"SS": ids}}}
            body = json.dumps(out).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield "http://127.0.0.1:%d" % server.server_port, db
    finally:
        server.shutdown()
        server.server_close()


def _make_mock_client(mocker, stored_set):
    mock_boto = mocker.Mock()

    def update_item(**kwargs):
        stored_set.update(kwargs["ExpressionAttributeValues"][":val"]["SS"])

    def get_item(**kwargs):
        # Return reverse-lexicographical order to stress numeric sorting.
        return {
            "Item": {
                "parent_task_ids_for_foreach_join": {
                    "SS": sorted(stored_set, reverse=True)
                }
            }
        }

    mock_boto.update_item.side_effect = update_item
    mock_boto.get_item.side_effect = get_item

    client = DynamoDbClient.__new__(DynamoDbClient)
    client._client = mock_boto
    client.name = "test-table"
    return client


def test_dynamodb_client_sorts_indexed_task_ids_numerically(mocker):
    stored = set()
    client = _make_mock_client(mocker, stored)

    # 12 splits so lexicographical ordering ("10", "11", "2") differs from
    # numerical ordering (2, 10, 11).
    expected_ids = ["job-%02d" % (11 - i) for i in range(12)]
    for idx, task_id in enumerate(expected_ids):
        client.save_parent_task_id_for_foreach_join("split-1", task_id, split_index=idx)

    assert "0:job-11" in stored
    assert "10:job-01" in stored
    assert client.get_parent_task_ids_for_foreach_join("split-1") == expected_ids


def test_dynamodb_client_preserves_colons_inside_task_id(mocker):
    stored = set()
    client = _make_mock_client(mocker, stored)

    client.save_parent_task_id_for_foreach_join("split-1", "arn:job:b", split_index=1)
    client.save_parent_task_id_for_foreach_join("split-1", "arn:job:a", split_index=0)

    assert client.get_parent_task_ids_for_foreach_join("split-1") == [
        "arn:job:a",
        "arn:job:b",
    ]


@pytest.mark.parametrize(
    ("raw_ss", "expected"),
    [
        (["job-b", "job-a", "job-c"], ["job-b", "job-a", "job-c"]),
        (
            ["legacy-x", "1:job-1", "0:job-0", "arn:aws:batch:job"],
            ["job-0", "job-1", "legacy-x", "arn:aws:batch:job"],
        ),
        (
            ["\u00b2:job-sup", "\u0662:job-arabic", "0:job-0"],
            ["job-0", "\u00b2:job-sup", "\u0662:job-arabic"],
        ),
    ],
    ids=[
        "legacy-unprefixed-only",
        "mixed-indexed-and-legacy",
        "non-ascii-digits-treated-as-legacy",
    ],
)
def test_dynamodb_client_handles_legacy_unprefixed_task_ids(mocker, raw_ss, expected):
    mock_boto = mocker.Mock()
    mock_boto.get_item.return_value = {
        "Item": {"parent_task_ids_for_foreach_join": {"SS": raw_ss}}
    }
    client = DynamoDbClient.__new__(DynamoDbClient)
    client._client = mock_boto
    client.name = "test-table"

    assert client.get_parent_task_ids_for_foreach_join("split-1") == expected


def test_dynamodb_client_save_without_split_index_is_backward_compatible(mocker):
    stored = set()
    client = _make_mock_client(mocker, stored)

    client.save_parent_task_id_for_foreach_join("split-1", "job-legacy")

    assert stored == {"job-legacy"}


def test_dynamodb_client_shards_large_foreach_across_items(mocker):
    items = {}
    mock_boto = mocker.Mock()

    def put_item(**kwargs):
        item = kwargs["Item"]
        items[item["pathspec"]["S"]] = {
            "for_each_cardinality": {"NS": list(item["for_each_cardinality"]["NS"])},
            "ttl": item["ttl"],
        }

    def update_item(**kwargs):
        key = kwargs["Key"]["pathspec"]["S"]
        entry = items.setdefault(key, {})
        ss = entry.setdefault("parent_task_ids_for_foreach_join", {"SS": set()})["SS"]
        ss.update(kwargs["ExpressionAttributeValues"][":val"]["SS"])
        if ":ttl" in kwargs["ExpressionAttributeValues"]:
            assert kwargs["ExpressionAttributeNames"] == {"#ttl": "ttl"}
            entry.setdefault("ttl", kwargs["ExpressionAttributeValues"][":ttl"])

    def get_item(**kwargs):
        key = kwargs["Key"]["pathspec"]["S"]
        if key not in items:
            return {}
        stored_item = items[key]
        out = {}
        if "parent_task_ids_for_foreach_join" in stored_item:
            out["parent_task_ids_for_foreach_join"] = {
                "SS": sorted(
                    stored_item["parent_task_ids_for_foreach_join"]["SS"], reverse=True
                )
            }
        if (
            "for_each_cardinality" in kwargs.get("ProjectionExpression", "")
            and "for_each_cardinality" in stored_item
        ):
            out["for_each_cardinality"] = stored_item["for_each_cardinality"]
        return {"Item": out}

    mock_boto.put_item.side_effect = put_item
    mock_boto.update_item.side_effect = update_item
    mock_boto.get_item.side_effect = get_item

    client = DynamoDbClient.__new__(DynamoDbClient)
    client._client = mock_boto
    client.name = "test-table"

    total = 10000
    client.save_foreach_cardinality("split-big", total, ttl=999999)

    expected_ids = ["%08x-0000-4000-8000-%012x" % (total - i, i) for i in range(total)]
    for idx, task_id in enumerate(expected_ids):
        client.save_parent_task_id_for_foreach_join(
            "split-big", task_id, split_index=idx, ttl=999999
        )

    # 10,000 splits spread across 3 items (4000 + 4000 + 2000), keeping each
    # item well below DynamoDB's 400 KiB limit and setting TTL on extra chunks.
    assert set(items.keys()) == {"split-big", "split-big:1", "split-big:2"}
    assert len(items["split-big"]["parent_task_ids_for_foreach_join"]["SS"]) == (
        _FOREACH_JOIN_CHUNK_SIZE
    )
    assert len(items["split-big:1"]["parent_task_ids_for_foreach_join"]["SS"]) == (
        _FOREACH_JOIN_CHUNK_SIZE
    )
    assert len(items["split-big:2"]["parent_task_ids_for_foreach_join"]["SS"]) == (
        total - 2 * _FOREACH_JOIN_CHUNK_SIZE
    )
    assert items["split-big:1"]["ttl"] == {"N": "999999"}
    assert items["split-big:2"]["ttl"] == {"N": "999999"}

    for key, item in items.items():
        ss_bytes = sum(
            len(s.encode("utf-8"))
            for s in item["parent_task_ids_for_foreach_join"]["SS"]
        )
        ns_bytes = sum(
            len(n.encode("utf-8"))
            for n in item.get("for_each_cardinality", {}).get("NS", [])
        )
        assert ss_bytes + ns_bytes < 300 * 1024, key

    assert client.get_parent_task_ids_for_foreach_join("split-big") == expected_ids


def test_dynamodb_client_large_rolling_upgrade_skips_absent_chunks(mocker):
    mock_boto = mocker.Mock()
    legacy_ids = ["job-%04d" % i for i in range(5000)]

    def get_item(**kwargs):
        key = kwargs["Key"]["pathspec"]["S"]
        if key == "split-legacy":
            return {
                "Item": {
                    "parent_task_ids_for_foreach_join": {"SS": legacy_ids},
                    "for_each_cardinality": {"NS": [str(i) for i in range(5000)]},
                }
            }
        # Extra chunk item does not exist because tasks ran on older code.
        return {}

    mock_boto.get_item.side_effect = get_item
    client = DynamoDbClient.__new__(DynamoDbClient)
    client._client = mock_boto
    client.name = "test-table"

    assert client.get_parent_task_ids_for_foreach_join("split-legacy") == legacy_ids


FLAT_FOREACH_FLOW = """\
from metaflow import FlowSpec, step


class RegionFlow(FlowSpec):
    @step
    def start(self):
        self.regions = ["us", "eu", "ap", "ca", "jp"]
        self.next(self.prep, foreach="regions")

    @step
    def prep(self):
        self.region = self.input
        self.next(self.train)

    @step
    def train(self):
        self.score = {"us": 0.9, "eu": 0.5, "ap": 0.1, "ca": 0.7, "jp": 0.3}[
            self.region
        ]
        self.next(self.join)

    @step
    def join(self, inputs):
        scores = dict(zip(inputs[0].regions, [i.score for i in inputs]))
        print("RESULT:", [i.region for i in inputs], max(scores, key=scores.get))
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    RegionFlow()
"""

NESTED_FOREACH_FLOW = """\
import json
from metaflow import FlowSpec, step


class NestedFlow(FlowSpec):
    @step
    def start(self):
        self.outer = ["z", "a"]
        self.next(self.outer_step, foreach="outer")

    @step
    def outer_step(self):
        self.outer_val = self.input
        self.inner = ["three", "one", "two"]
        self.next(self.inner_step, foreach="inner")

    @step
    def inner_step(self):
        self.inner_val = self.input
        self.next(self.inner_join)

    @step
    def inner_join(self, inputs):
        self.outer_val = inputs[0].outer_val
        self.inner_order = [i.inner_val for i in inputs]
        self.next(self.outer_join)

    @step
    def outer_join(self, inputs):
        result = [(i.outer_val, i.inner_order) for i in inputs]
        print("NESTED_RESULT:" + json.dumps(result))
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    NestedFlow()
"""

SPLIT_IN_FOREACH_FLOW = """\
import json
from metaflow import FlowSpec, step


class SplitInForeachFlow(FlowSpec):
    @step
    def start(self):
        self.items = ["third", "first", "second"]
        self.next(self.prep, foreach="items")

    @step
    def prep(self):
        self.val = self.input
        self.next(self.branch_a, self.branch_b)

    @step
    def branch_a(self):
        self.next(self.split_join)

    @step
    def branch_b(self):
        self.next(self.split_join)

    @step
    def split_join(self, inputs):
        self.item = inputs.branch_a.val
        self.next(self.foreach_join)

    @step
    def foreach_join(self, inputs):
        print("SPLIT_RESULT:" + json.dumps([i.item for i in inputs]))
        self.next(self.end)

    @step
    def end(self):
        pass


if __name__ == "__main__":
    SplitInForeachFlow()
"""


def _subprocess_pythonpath():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(metaflow.__file__)))
    parts = [repo_root]
    for entry in os.environ.get("PYTHONPATH", "").split(os.pathsep):
        if entry:
            parts.append(os.path.abspath(entry))
    return os.pathsep.join(parts)


def _sfn_base_env(endpoint, tmp_path):
    mf_home = tmp_path / "mfhome"
    mf_home.mkdir(exist_ok=True)
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith("METAFLOW_")
        and k not in ("AWS_PROFILE", "AWS_SESSION_TOKEN", "AWS_DEFAULT_PROFILE")
    }
    env.update(
        PYTHONPATH=_subprocess_pythonpath(),
        USERNAME="repro",
        METAFLOW_HOME=str(mf_home),
        METAFLOW_RUN_ID="r1",
        SFN_STATE_MACHINE="sm",
        METAFLOW_DEFAULT_METADATA="local",
        METAFLOW_DEFAULT_DATASTORE="local",
        METAFLOW_SFN_DYNAMO_DB_TABLE="t",
        AWS_DEFAULT_REGION="us-east-1",
        AWS_ACCESS_KEY_ID="x",
        AWS_SECRET_ACCESS_KEY="x",
        AWS_ENDPOINT_URL_DYNAMODB=endpoint,
    )
    return env


def _run_sfn_step(cwd, env, step_name, job_id, parents, *extra_args, **extra_env):
    cmd = [
        sys.executable,
        "flow.py",
        "--quiet",
        "--with",
        "step_functions_internal",
        "step",
        step_name,
        "--run-id",
        "sfn-r1",
        "--task-id",
        job_id,
        "--input-paths",
        "sfn-r1/" + parents,
        *extra_args,
    ]
    res = subprocess.run(
        cmd,
        cwd=cwd,
        env=dict(env, AWS_BATCH_JOB_ID=job_id, **extra_env),
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout


def _export_parent_ids(cwd, env, split_parent_task_id):
    out_file = cwd / ("ids_%s.sh" % split_parent_task_id)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "metaflow.plugins.aws.step_functions.set_batch_environment",
            "parent_tasks",
            str(out_file),
        ],
        cwd=cwd,
        env=dict(env, METAFLOW_SPLIT_PARENT_TASK_ID=split_parent_task_id),
        check=True,
    )
    return out_file.read_text().strip().split("=", 1)[1]


def test_step_functions_flat_and_multistep_foreach_join_order(tmp_path, dynamodb_stub):
    endpoint, _ = dynamodb_stub
    (tmp_path / "flow.py").write_text(FLAT_FOREACH_FLOW)
    env = _sfn_base_env(endpoint, tmp_path)

    subprocess.run(
        [
            sys.executable,
            "flow.py",
            "--quiet",
            "init",
            "--run-id",
            "sfn-r1",
            "--task-id",
            "p",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    _run_sfn_step(tmp_path, env, "start", "job-start", "_parameters/p")

    # Assign Batch job IDs whose alphabetical order differs from split order
    # across 5 splits (also exercising TaskDataStoreSet for > 4 inputs).
    prep_jobs = ["prep-e", "prep-c", "prep-a", "prep-d", "prep-b"]
    train_jobs = ["train-z", "train-m", "train-a", "train-q", "train-f"]
    for idx, (p_job, t_job) in enumerate(zip(prep_jobs, train_jobs)):
        _run_sfn_step(
            tmp_path, env, "prep", p_job, "start/job-start", "--split-index", str(idx)
        )
        _run_sfn_step(
            tmp_path,
            env,
            "train",
            t_job,
            "prep/" + p_job,
            METAFLOW_SPLIT_PARENT_TASK_ID_FOR_FOREACH_JOIN="job-start",
        )

    parent_ids = _export_parent_ids(tmp_path, env, "job-start")
    assert parent_ids == "train-z,train-m,train-a,train-q,train-f"

    out = _run_sfn_step(tmp_path, env, "join", "job-join", "train/:" + parent_ids)
    assert "RESULT: ['us', 'eu', 'ap', 'ca', 'jp'] us" in out


def test_step_functions_nested_foreach_join_order(tmp_path, dynamodb_stub):
    endpoint, _ = dynamodb_stub
    (tmp_path / "flow.py").write_text(NESTED_FOREACH_FLOW)
    env = _sfn_base_env(endpoint, tmp_path)

    subprocess.run(
        [
            sys.executable,
            "flow.py",
            "--quiet",
            "init",
            "--run-id",
            "sfn-r1",
            "--task-id",
            "p",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    _run_sfn_step(tmp_path, env, "start", "job-start", "_parameters/p")

    # Outer jobs deliberately reverse-ordered alphabetically vs split index.
    outer_jobs = ["outer-z", "outer-a"]
    inner_join_jobs = ["ij-z", "ij-a"]
    for outer_idx, (o_job, ij_job) in enumerate(zip(outer_jobs, inner_join_jobs)):
        _run_sfn_step(
            tmp_path,
            env,
            "outer_step",
            o_job,
            "start/job-start",
            "--split-index",
            str(outer_idx),
        )
        inner_jobs = [
            "inner-%d-c" % outer_idx,
            "inner-%d-a" % outer_idx,
            "inner-%d-b" % outer_idx,
        ]
        for inner_idx, i_job in enumerate(inner_jobs):
            _run_sfn_step(
                tmp_path,
                env,
                "inner_step",
                i_job,
                "outer_step/" + o_job,
                "--split-index",
                str(inner_idx),
                METAFLOW_SPLIT_PARENT_TASK_ID_FOR_FOREACH_JOIN=o_job,
            )
        inner_parent_ids = _export_parent_ids(tmp_path, env, o_job)
        assert inner_parent_ids == ",".join(inner_jobs)

        _run_sfn_step(
            tmp_path,
            env,
            "inner_join",
            ij_job,
            "inner_step/:" + inner_parent_ids,
            METAFLOW_SPLIT_PARENT_TASK_ID_FOR_FOREACH_JOIN="job-start",
        )

    outer_parent_ids = _export_parent_ids(tmp_path, env, "job-start")
    assert outer_parent_ids == "ij-z,ij-a"

    out = _run_sfn_step(
        tmp_path, env, "outer_join", "job-outer-join", "inner_join/:" + outer_parent_ids
    )
    prefix = "NESTED_RESULT:"
    result_line = [line for line in out.splitlines() if line.startswith(prefix)][0]
    assert json.loads(result_line[len(prefix) :]) == [
        ["z", ["three", "one", "two"]],
        ["a", ["three", "one", "two"]],
    ]


def test_step_functions_static_split_inside_foreach_join_order(tmp_path, dynamodb_stub):
    endpoint, _ = dynamodb_stub
    (tmp_path / "flow.py").write_text(SPLIT_IN_FOREACH_FLOW)
    env = _sfn_base_env(endpoint, tmp_path)

    subprocess.run(
        [
            sys.executable,
            "flow.py",
            "--quiet",
            "init",
            "--run-id",
            "sfn-r1",
            "--task-id",
            "p",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    _run_sfn_step(tmp_path, env, "start", "job-start", "_parameters/p")

    sj_jobs = ["sj-c", "sj-a", "sj-b"]
    for idx, sj_job in enumerate(sj_jobs):
        p_job = "prep-%d" % idx
        ba = "ba-%d" % idx
        bb = "bb-%d" % idx
        _run_sfn_step(
            tmp_path, env, "prep", p_job, "start/job-start", "--split-index", str(idx)
        )
        _run_sfn_step(tmp_path, env, "branch_a", ba, "prep/" + p_job)
        _run_sfn_step(tmp_path, env, "branch_b", bb, "prep/" + p_job)
        _run_sfn_step(
            tmp_path,
            env,
            "split_join",
            sj_job,
            ":branch_a/%s,branch_b/%s" % (ba, bb),
            METAFLOW_SPLIT_PARENT_TASK_ID_FOR_FOREACH_JOIN="job-start",
        )

    parent_ids = _export_parent_ids(tmp_path, env, "job-start")
    assert parent_ids == "sj-c,sj-a,sj-b"

    out = _run_sfn_step(
        tmp_path, env, "foreach_join", "job-fjoin", "split_join/:" + parent_ids
    )
    prefix = "SPLIT_RESULT:"
    result_line = [line for line in out.splitlines() if line.startswith(prefix)][0]
    assert json.loads(result_line[len(prefix) :]) == ["third", "first", "second"]
