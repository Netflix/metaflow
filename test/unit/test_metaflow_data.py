import copy
import pickle

import pytest

from metaflow.client.core import MetaflowData


class _FakeArtifact(object):
    # MetaflowData only needs `.id` and `.data` from each artifact. Defined at
    # module level so that it can be pickled.
    def __init__(self, id, data):
        self.id = id
        self.data = data


def _make_data():
    return MetaflowData([_FakeArtifact("x", 1), _FakeArtifact("y", [1, 2])])


@pytest.mark.parametrize(
    "clone",
    [
        copy.copy,
        copy.deepcopy,
        lambda obj: pickle.loads(pickle.dumps(obj)),
    ],
    ids=["copy", "deepcopy", "pickle"],
)
def test_metaflow_data_can_be_cloned(clone):
    # copy, deepcopy and unpickling build the new object without calling
    # __init__ and then look up hooks such as __setstate__ on it. Before the
    # fix, that lookup went through __getattr__, which read self._artifacts
    # before it existed and recursed until RecursionError.
    clone_data = clone(_make_data())
    assert clone_data.x == 1
    assert clone_data.y == [1, 2]
    assert "x" in clone_data


def test_metaflow_data_uninitialized_instance_raises_attribute_error():
    # An instance created without __init__ has no _artifacts yet; attribute
    # lookups must fail cleanly instead of recursing.
    data = MetaflowData.__new__(MetaflowData)
    assert not hasattr(data, "x")
    with pytest.raises(AttributeError):
        data.x


def test_metaflow_data_missing_artifact_raises_attribute_error():
    data = _make_data()
    with pytest.raises(AttributeError):
        data.missing
    assert getattr(data, "missing", None) is None
