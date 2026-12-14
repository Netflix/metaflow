import pytest

from metaflow.exception import MetaflowTaggingError
from metaflow.plugins.metadata_providers.local import LocalMetadataProvider


@pytest.fixture
def local_run(monkeypatch):
    """Back LocalMetadataProvider's run record with an in-memory dict so that
    tag mutation runs through the real validation and local provider code
    without touching the file system."""
    record = {"tags": ["existing"], "system_tags": ["user:tester"]}

    def fake_get_object(cls, obj_type, sub_type, filters, attempt, *args):
        assert (obj_type, sub_type) == ("run", "self")
        return dict(record, tags=list(record["tags"]))

    def fake_persist(cls, flow_id, run_id, tags, system_tags):
        record["tags"] = sorted(tags)

    monkeypatch.setattr(
        LocalMetadataProvider, "get_object", classmethod(fake_get_object)
    )
    monkeypatch.setattr(
        LocalMetadataProvider, "_persist_tags_for_run", classmethod(fake_persist)
    )
    return record


def _mutate(tags_to_add=None, tags_to_remove=None):
    return LocalMetadataProvider.mutate_user_tags_for_run(
        "TagFlow", "1", tags_to_add=tags_to_add, tags_to_remove=tags_to_remove
    )


@pytest.mark.parametrize(
    "to_add, to_remove, expected",
    [
        (["gen_a", "gen_b"], None, ["existing", "gen_a", "gen_b"]),
        (None, ["existing"], []),
        (["new"], ["existing"], ["new"]),
    ],
    ids=["add", "remove", "replace"],
)
def test_mutate_tags_from_generators(local_run, to_add, to_remove, expected):
    # Before the fix, validation consumed the generators and the provider
    # received exhausted iterables, so nothing changed and no error was raised.
    final = _mutate(
        tags_to_add=None if to_add is None else (t for t in to_add),
        tags_to_remove=None if to_remove is None else (t for t in to_remove),
    )
    assert sorted(final) == expected
    assert local_run["tags"] == expected


def test_empty_generators_are_rejected_like_empty_lists(local_run):
    with pytest.raises(MetaflowTaggingError, match="at least one tag"):
        _mutate(tags_to_add=[], tags_to_remove=[])
    with pytest.raises(MetaflowTaggingError, match="at least one tag"):
        _mutate(tags_to_add=(t for t in []), tags_to_remove=(t for t in []))
    assert local_run["tags"] == ["existing"]


def test_invalid_tag_in_generator_is_still_rejected(local_run):
    with pytest.raises(MetaflowTaggingError):
        _mutate(tags_to_add=(t for t in ["ok", ""]))
    assert local_run["tags"] == ["existing"]


def test_provider_implementation_receives_lists(monkeypatch):
    # Provider implementations need re-iterable inputs: e.g. the local
    # provider's retry loop iterates them more than once.
    seen = {}

    def capture(cls, flow_id, run_id, tags_to_add=None, tags_to_remove=None):
        seen["add"] = tags_to_add
        seen["remove"] = tags_to_remove
        return []

    monkeypatch.setattr(
        LocalMetadataProvider, "_mutate_user_tags_for_run", classmethod(capture)
    )
    _mutate(tags_to_add=iter(["a"]), tags_to_remove=iter(["b"]))
    assert seen == {"add": ["a"], "remove": ["b"]}
