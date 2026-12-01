import pytest

from metaflow.plugins.aws.aws_utils import parse_s3_full_path
from metaflow.plugins.datatools.s3.s3util import parse_s3_url

# S3 keys may contain '?' and '#' verbatim. urlparse would split '?'
# into the query (even with allow_fragments=False) and '#' into the
# fragment, truncating such keys and colliding distinct keys such as
# 'a?b' and 'a?c'. parse_s3_url and parse_s3_full_path must preserve
# both characters exactly.
PARSE_S3_URL_CASES = [
    # (url, scheme, netloc, path)
    ("s3://bucket/normal/key.txt", "s3", "bucket", "/normal/key.txt"),
    ("s3://bucket/a?b", "s3", "bucket", "/a?b"),
    ("s3://bucket/a?c", "s3", "bucket", "/a?c"),
    ("s3://bucket/runs?x=1/code.tar", "s3", "bucket", "/runs?x=1/code.tar"),
    ("s3://bucket/team#2/pkg.tar", "s3", "bucket", "/team#2/pkg.tar"),
    (
        "s3://bucket/what?where#frag/data.bin",
        "s3",
        "bucket",
        "/what?where#frag/data.bin",
    ),
    ("s3://bucket", "s3", "bucket", ""),
    ("s3://bucket/", "s3", "bucket", "/"),
    ("s3://bucket/trailing/slash/", "s3", "bucket", "/trailing/slash/"),
    ("S3://bucket/key.txt", "s3", "bucket", "/key.txt"),
    ("not-a-url", "", "", "not-a-url"),
]

PARSE_S3_FULL_PATH_CASES = [
    # (uri, bucket, path)
    ("s3://bucket/normal/key.txt", "bucket", "normal/key.txt"),
    ("s3://bucket/a?b", "bucket", "a?b"),
    ("s3://bucket/a?c", "bucket", "a?c"),
    ("s3://bucket/runs?x=1/code.tar", "bucket", "runs?x=1/code.tar"),
    ("s3://bucket/team#2/pkg.tar", "bucket", "team#2/pkg.tar"),
    (
        "s3://bucket/what?where#frag/data.bin",
        "bucket",
        "what?where#frag/data.bin",
    ),
    ("s3://bucket", "bucket", None),
    ("s3://bucket/", "bucket", None),
    ("s3://bucket/a/", "bucket", "a"),
    ("S3://bucket/key.txt", "bucket", "key.txt"),
]


@pytest.mark.parametrize(
    "url,scheme,netloc,path",
    PARSE_S3_URL_CASES,
    ids=[case[0] for case in PARSE_S3_URL_CASES],
)
def test_parse_s3_url(url, scheme, netloc, path):
    parts = parse_s3_url(url)
    assert parts.scheme == scheme
    assert parts.netloc == netloc
    assert parts.path == path


def test_parse_s3_url_question_mark_keys_do_not_collide():
    # The regression: urlparse truncated both keys to 'a'.
    assert parse_s3_url("s3://bucket/a?b").path != parse_s3_url("s3://bucket/a?c").path


def test_parse_s3_url_matches_urlparse_for_normal_urls():
    from urllib.parse import urlparse

    for url in (
        "s3://bucket/normal/key.txt",
        "s3://bucket",
        "s3://bucket/",
        "s3://bucket/trailing/slash/",
    ):
        expected = urlparse(url, allow_fragments=False)
        parts = parse_s3_url(url)
        assert parts.scheme == expected.scheme
        assert parts.netloc == expected.netloc
        assert parts.path == expected.path


@pytest.mark.parametrize(
    "uri,bucket,path",
    PARSE_S3_FULL_PATH_CASES,
    ids=[case[0] for case in PARSE_S3_FULL_PATH_CASES],
)
def test_parse_s3_full_path(uri, bucket, path):
    assert parse_s3_full_path(uri) == (bucket, path)


def test_parse_s3_full_path_question_mark_keys_do_not_collide():
    assert parse_s3_full_path("s3://bucket/a?b") != parse_s3_full_path(
        "s3://bucket/a?c"
    )


@pytest.mark.parametrize(
    "uri",
    ["https://bucket/key.txt", "s3:foo", "bucket/key.txt"],
)
def test_parse_s3_full_path_rejects_non_s3_uri(uri):
    with pytest.raises(AssertionError):
        parse_s3_full_path(uri)
