"""Regression tests for FileCache datastore root cache-key collisions (#3588)."""

import os
import subprocess
import sys

import pytest

import metaflow
from metaflow.client.filecache import FileBlobCache, FileCache, TaskMetadataCache

COLLIDING_ROOT_PAIRS = [
    ("local", "/tmp/a_b/c/.metaflow", "/tmp/a/b_c/.metaflow"),
    ("s3", "s3://bkt/ml_dev/metaflow", "s3://bkt/ml/dev/metaflow"),
    ("local", "/tmp/p#1/.metaflow", "/tmp/p#2/.metaflow"),
    ("local", "/tmp/p?1/.metaflow", "/tmp/p?2/.metaflow"),
    ("local", "/tmp/.metaflow;1", "/tmp/.metaflow;2"),
    ("gs", "gs://ml_dev/mf", "gs://ml/dev/mf"),
    ("s3", "s3://bkt/ML/mf", "s3://bkt/ml/mf"),
    ("local", r"C:\a_b\c\.metaflow", r"C:\a\b_c\.metaflow"),
    ("local", r"C:\a\b\.metaflow", r"D:\a\b\.metaflow"),
]

COLLIDING_ROOT_IDS = [
    "local-slash-vs-underscore",
    "s3-slash-vs-underscore",
    "fragment-hash-in-root",
    "query-question-in-root",
    "params-semicolon-in-final-segment",
    "bucket-vs-prefix",
    "case-difference",
    "windows-backslash-vs-underscore",
    "windows-drive-letter",
]

UNSAFE_AND_EDGE_ROOTS = [
    "http://localhost:9000/bucket/prefix",
    "file:///C:/Users/dev/.metaflow",
    "",
    "..",
    "/tmp/a/../b/.metaflow",
    "/tmp/café/日本語/.metaflow",
    "s3://[bad",
    's3://bkt/a:b*c?d"e<f>g|h',
    "s3://company-ml-platform-prod-us-west-2/"
    + "team-recs/exp-2026/" * 12
    + "metaflow",
]

UNSAFE_AND_EDGE_IDS = [
    "url-with-port",
    "file-uri-with-drive",
    "empty-root",
    "dot-dot",
    "parent-traversal",
    "unicode-path",
    "malformed-ipv6-brackets",
    "windows-illegal-chars",
    "very-long-root",
]

WINDOWS_ILLEGAL_CHARS = set('/\\:*?"<>|')

SPIN_FLOW = """\
import os
from metaflow import FlowSpec, step


class TrainingFlow(FlowSpec):
    @step
    def start(self):
        self.model = os.environ.get("MODEL")
        self.next(self.end)

    @step
    def end(self):
        print("end sees:", self.model)


if __name__ == "__main__":
    TrainingFlow()
"""


@pytest.mark.parametrize(
    ("ds_type", "root_a", "root_b"),
    COLLIDING_ROOT_PAIRS,
    ids=COLLIDING_ROOT_IDS,
)
def test_flow_ds_id_distinguishes_roots(ds_type, root_a, root_b):
    id_a = FileCache.flow_ds_id(ds_type, root_a, "TrainingFlow")
    id_b = FileCache.flow_ds_id(ds_type, root_b, "TrainingFlow")

    assert id_a != id_b
    # Case-insensitive filesystems (macOS, Windows) treat keys differing only in
    # case as the same directory, so keys must also differ after lowercasing.
    assert id_a.lower() != id_b.lower()
    assert not (WINDOWS_ILLEGAL_CHARS & set(id_a))
    assert not (WINDOWS_ILLEGAL_CHARS & set(id_b))


@pytest.mark.parametrize(
    ("ds_type", "root_a", "root_b"),
    COLLIDING_ROOT_PAIRS,
    ids=COLLIDING_ROOT_IDS,
)
def test_task_ds_id_distinguishes_roots(ds_type, root_a, root_b):
    id_a = FileCache.task_ds_id(
        ds_type, root_a, "TrainingFlow", "sched-1", "end", "t2", 0
    )
    id_b = FileCache.task_ds_id(
        ds_type, root_b, "TrainingFlow", "sched-1", "end", "t2", 0
    )

    assert id_a != id_b
    assert id_a.lower() != id_b.lower()
    assert not (WINDOWS_ILLEGAL_CHARS & set(id_a))
    assert not (WINDOWS_ILLEGAL_CHARS & set(id_b))


@pytest.mark.parametrize("ds_root", UNSAFE_AND_EDGE_ROOTS, ids=UNSAFE_AND_EDGE_IDS)
def test_ds_ids_are_filesystem_safe_and_bounded(ds_root):
    flow_id = FileCache.flow_ds_id("s3", ds_root, "RecommendationTrainingFlow")
    task_id = FileCache.task_ds_id(
        "s3",
        ds_root,
        "RecommendationTrainingFlow",
        "argo-rec-train-abcde",
        "train_model",
        "t-1234567890",
        0,
    )

    for cache_id in (flow_id, task_id):
        assert not (WINDOWS_ILLEGAL_CHARS & set(cache_id))
        assert len(cache_id.encode("utf-8")) <= 255
        assert cache_id not in (".", "..")


def test_long_ds_root_writes_to_file_and_metadata_caches(tmp_path):
    long_root = (
        "s3://company-ml-platform-prod-us-west-2/"
        + "team-recs/exp-2026/" * 12
        + "metaflow"
    )
    fc = FileCache(cache_dir=str(tmp_path / "cache"))
    meta_cache = TaskMetadataCache(fc, "s3", long_root, "RecommendationTrainingFlow")
    meta_cache.store_metadata(
        "argo-rec-train-abcde",
        "train_model",
        "t-1234567890",
        0,
        {"objects": {"a": "sha"}, "info": {}},
    )
    assert meta_cache.load_metadata(
        "argo-rec-train-abcde", "train_model", "t-1234567890", 0
    ) == {"objects": {"a": "sha"}, "info": {}}

    blob_cache = FileBlobCache(
        fc, FileCache.flow_ds_id("s3", long_root, "RecommendationTrainingFlow")
    )
    blob_cache.store_key("abcdef0123456789", b"payload")
    assert blob_cache.load_key("abcdef0123456789") == b"payload"


def test_long_flow_name_stays_within_name_max_and_remains_distinct(tmp_path):
    long_flow_a = "F" * 210 + "_A"
    long_flow_b = "F" * 210 + "_B"
    ds_root = "/tmp/.metaflow"

    flow_id_a = FileCache.flow_ds_id("local", ds_root, long_flow_a)
    flow_id_b = FileCache.flow_ds_id("local", ds_root, long_flow_b)
    task_id_a = FileCache.task_ds_id(
        "local", ds_root, long_flow_a, "sched-1", "end", "t2", 0
    )
    task_id_b = FileCache.task_ds_id(
        "local", ds_root, long_flow_b, "sched-1", "end", "t2", 0
    )

    for cache_id in (flow_id_a, flow_id_b, task_id_a, task_id_b):
        assert len(cache_id.encode("utf-8")) <= 255
    assert task_id_a.startswith("_")
    assert not FileCache.flow_ds_id("local", ds_root, "ShortFlow").startswith("_")
    assert flow_id_a != flow_id_b
    assert flow_id_a.lower() != flow_id_b.lower()
    assert task_id_a != task_id_b
    assert task_id_a.lower() != task_id_b.lower()

    # Verify real disk writes succeed for a 210-character flow name and a
    # 250-character flow name in both TaskMetadataCache and FileBlobCache.
    fc = FileCache(cache_dir=str(tmp_path / "cache"))
    very_long_flow = "F" * 250
    meta_cache = TaskMetadataCache(fc, "local", ds_root, very_long_flow)
    meta_cache.store_metadata("sched-1", "end", "t2", 0, {"objects": {}, "info": {}})
    assert meta_cache.load_metadata("sched-1", "end", "t2", 0) == {
        "objects": {},
        "info": {},
    }

    blob_cache = FileBlobCache(
        fc, FileCache.flow_ds_id("local", ds_root, very_long_flow)
    )
    blob_cache.store_key("0123456789abcdef", b"data")
    assert blob_cache.load_key("0123456789abcdef") == b"data"


def test_ds_ids_are_deterministic():
    assert FileCache.flow_ds_id(
        "s3", "s3://bkt/ml/dev/metaflow", "TrainingFlow"
    ) == FileCache.flow_ds_id("s3", "s3://bkt/ml/dev/metaflow", "TrainingFlow")
    assert FileCache.task_ds_id(
        "s3", "s3://bkt/ml/dev/metaflow", "TrainingFlow", "r1", "end", "t1", 0
    ) == FileCache.task_ds_id(
        "s3", "s3://bkt/ml/dev/metaflow", "TrainingFlow", "r1", "end", "t1", 0
    )


def _create_scheduled_run(flow_file, run_dir, model_value, env):
    os.makedirs(run_dir / ".metaflow", exist_ok=True)
    run_env = dict(env, MODEL=model_value)
    base = [sys.executable, str(flow_file), "--quiet"]
    subprocess.run(
        base + ["init", "--run-id", "sched-1", "--task-id", "params"],
        cwd=run_dir,
        env=run_env,
        check=True,
    )
    subprocess.run(
        base
        + [
            "step",
            "start",
            "--run-id",
            "sched-1",
            "--task-id",
            "t1",
            "--input-paths",
            "sched-1/_parameters/params",
        ],
        cwd=run_dir,
        env=run_env,
        check=True,
    )
    subprocess.run(
        base
        + [
            "step",
            "end",
            "--run-id",
            "sched-1",
            "--task-id",
            "t2",
            "--input-paths",
            "sched-1/start/t1",
        ],
        cwd=run_dir,
        env=run_env,
        check=True,
    )


def _subprocess_pythonpath():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(metaflow.__file__)))
    parts = [repo_root]
    for entry in os.environ.get("PYTHONPATH", "").split(os.pathsep):
        if entry:
            parts.append(os.path.abspath(entry))
    return os.pathsep.join(parts)


@pytest.mark.parametrize(
    ("dir_a", "dir_b"),
    [
        ("a_b/c", "a/b_c"),
        ("p#1", "p#2"),
    ],
    ids=["slash-vs-underscore", "hash-fragment"],
)
def test_spin_and_client_isolate_colliding_datastore_roots(tmp_path, dir_a, dir_b):
    flow_file = tmp_path / "flow.py"
    flow_file.write_text(SPIN_FLOW)
    cache_dir = tmp_path / "cache"
    mf_home = tmp_path / "mfhome"
    mf_home.mkdir()

    env = {k: v for k, v in os.environ.items() if not k.startswith("METAFLOW_")}
    env.update(
        PYTHONPATH=_subprocess_pythonpath(),
        USERNAME="repro",
        METAFLOW_HOME=str(mf_home),
        METAFLOW_CLIENT_CACHE_PATH=str(cache_dir),
        METAFLOW_DEFAULT_METADATA="local",
        METAFLOW_DEFAULT_DATASTORE="local",
    )

    root_a = tmp_path / dir_a
    root_b = tmp_path / dir_b
    _create_scheduled_run(flow_file, root_a, "model-A", env)
    _create_scheduled_run(flow_file, root_b, "model-B", env)

    # 1. Cross-process spin with shared FileCache must load each root's own model.
    spin_a = subprocess.run(
        [sys.executable, str(flow_file), "spin", "sched-1/end/t2"],
        cwd=root_a,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    spin_b = subprocess.run(
        [sys.executable, str(flow_file), "spin", "sched-1/end/t2"],
        cwd=root_b,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "end sees: model-A" in spin_a.stdout
    assert "end sees: model-B" in spin_b.stdout

    # 2. Single-process client reads across colliding roots (with distinct run
    # IDs and captured logs) must not share cached FlowDataStore instances or
    # fail on artifact/log reads.
    run_a_id_file = root_a / "run_id"
    run_b_id_file = root_b / "run_id"
    subprocess.run(
        [
            sys.executable,
            str(flow_file),
            "--quiet",
            "run",
            "--run-id-file",
            str(run_a_id_file),
        ],
        cwd=root_a,
        env=dict(env, MODEL="model-A-run"),
        check=True,
    )
    subprocess.run(
        [
            sys.executable,
            str(flow_file),
            "--quiet",
            "run",
            "--run-id-file",
            str(run_b_id_file),
        ],
        cwd=root_b,
        env=dict(env, MODEL="model-B-run"),
        check=True,
    )
    run_a_id = run_a_id_file.read_text().strip()
    run_b_id = run_b_id_file.read_text().strip()

    client_script = """
import os, sys
from metaflow import Run, metadata, namespace
from metaflow.plugins.datastores.local_storage import LocalStorage

namespace(None)
pairs = [(sys.argv[1], sys.argv[2]), (sys.argv[3], sys.argv[4])]
for root, run_id in pairs:
    LocalStorage.datastore_root = os.path.join(root, ".metaflow")
    metadata("local@%s" % root)
    task = Run("TrainingFlow/%s" % run_id)["end"].task
    print("%s|%s" % (task.data.model, task.stdout.strip()))
"""
    client_out = subprocess.run(
        [
            sys.executable,
            "-c",
            client_script,
            str(root_a),
            run_a_id,
            str(root_b),
            run_b_id,
        ],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    lines = client_out.stdout.strip().splitlines()
    assert lines == [
        "model-A-run|end sees: model-A-run",
        "model-B-run|end sees: model-B-run",
    ]
