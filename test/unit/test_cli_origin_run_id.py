import pytest

from metaflow.cli import _origin_run_id_from_args


@pytest.mark.parametrize(
    "args,expected",
    [
        (["resume", "--origin-run-id", "123", "train"], "123"),
        (["resume", "--origin-run-id=123", "train"], "123"),
        (["resume", "train"], None),
        (["resume", "--origin-run-id"], None),
        (["resume", "--origin-run-id", "123", "--origin-run-id=456"], "456"),
    ],
    ids=["space-separated", "equals", "absent", "missing-value", "last-one-wins"],
)
def test_origin_run_id_from_args(args, expected):
    assert _origin_run_id_from_args(args) == expected
