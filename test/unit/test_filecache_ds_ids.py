"""Distinct datastore roots must not share a client cache id.

See GitHub issue #3588: the id replaced path separators with "_" without
escaping "_", so s3://bkt/ml_dev/metaflow and s3://bkt/ml/dev/metaflow both
became bkt_ml_dev_metaflow and a cached artifact from one root could be served
for the other.
"""
import pytest

from metaflow.client.filecache import FileCache


def test_flow_ds_id_distinguishes_roots_that_differ_by_a_separator():
    underscored = FileCache.flow_ds_id("s3", "s3://bkt/ml_dev/metaflow", "Flow")
    nested = FileCache.flow_ds_id("s3", "s3://bkt/ml/dev/metaflow", "Flow")

    assert underscored != nested


def test_task_ds_id_distinguishes_roots_that_differ_by_a_separator():
    underscored = FileCache.task_ds_id(
        "s3", "s3://bkt/ml_dev/metaflow", "Flow", "1", "step", "task", 0
    )
    nested = FileCache.task_ds_id(
        "s3", "s3://bkt/ml/dev/metaflow", "Flow", "1", "step", "task", 0
    )

    assert underscored != nested


def test_ds_ids_are_stable_for_the_same_root():
    args = ("s3", "s3://bkt/root", "Flow")
    assert FileCache.flow_ds_id(*args) == FileCache.flow_ds_id(*args)
    assert FileCache.flow_ds_id(*args).startswith("s3.bkt_root_")
    assert FileCache.flow_ds_id(*args).endswith(".Flow")


def test_roots_whose_readable_parts_are_ambiguous_still_differ():
    # a_/b and a/_b both read as a__b once separators are replaced.
    assert FileCache.flow_ds_id("s3", "s3://bkt/a_/b", "Flow") != FileCache.flow_ds_id(
        "s3", "s3://bkt/a/_b", "Flow"
    )


def test_long_roots_keep_the_id_short():
    root = "s3://bkt/" + "_".join("segment%03d" % i for i in range(40))
    flow_id = FileCache.flow_ds_id("s3", root, "Flow")
    task_id = FileCache.task_ds_id("s3", root, "Flow", "1", "step", "task", 0)
    assert len(flow_id) < 80
    assert len(task_id) < 120


def test_ds_ids_still_separate_flows_and_types():
    assert FileCache.flow_ds_id("s3", "s3://bkt/root", "A") != FileCache.flow_ds_id(
        "s3", "s3://bkt/root", "B"
    )
    assert FileCache.flow_ds_id("s3", "s3://bkt/root", "A") != FileCache.flow_ds_id(
        "azure", "s3://bkt/root", "A"
    )


def test_ids_handle_a_local_path_that_is_not_valid_utf8():
    import os

    root = os.fsdecode(b"/tmp/\xff/.metaflow")
    flow_id = FileCache.flow_ds_id("local", root, "Flow")
    task_id = FileCache.task_ds_id("local", root, "Flow", "1", "step", "task", 0)
    assert flow_id.startswith("local.")
    assert task_id.startswith("local.")
