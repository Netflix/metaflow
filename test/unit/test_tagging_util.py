import pytest

from metaflow.exception import MetaflowTaggingError
from metaflow.tagging_util import validate_tag, validate_tags


@pytest.mark.parametrize("bad_tag", [123, None, ["a"], {"a": 1}])
def test_validate_tag_non_string_formats_type_without_type_error(bad_tag):
    with pytest.raises(MetaflowTaggingError) as exc_info:
        validate_tag(bad_tag)

    err = exc_info.value
    assert err.line_no is None
    msg = "Tags must be some kind of string (bytes or unicode), got %s"
    assert str(err) == msg % str(type(bad_tag))


def test_validate_tags_accepts_valid_and_rejects_invalid_type():
    validate_tags(["ok", b"ok_bytes"])
    with pytest.raises(MetaflowTaggingError) as exc_info:
        validate_tags(["ok", 42])
    assert str(exc_info.value) == (
        "Tags must be some kind of string (bytes or unicode), got <class 'int'>"
    )
