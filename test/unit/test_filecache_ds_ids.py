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
    assert FileCache.flow_ds_id(*args) == "s3.bkt_root.Flow"


def test_ds_ids_still_separate_flows_and_types():
    assert FileCache.flow_ds_id("s3", "s3://bkt/root", "A") != FileCache.flow_ds_id(
        "s3", "s3://bkt/root", "B"
    )
    assert FileCache.flow_ds_id("s3", "s3://bkt/root", "A") != FileCache.flow_ds_id(
        "azure", "s3://bkt/root", "A"
    )
