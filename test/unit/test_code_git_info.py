from metaflow.client.core import MetaflowCode


def _code_with_info(info):
    # Skip __init__: it needs a datastore blob; only `_info` is read here
    code = MetaflowCode.__new__(MetaflowCode)
    code._info = info
    return code


def test_git_returns_only_git_keys():
    info = {
        "repo_url": "https://github.com/org/repo",
        "branch_name": "main",
        "commit_sha": "abc123",
        "has_uncommitted_changes": True,
        "script": "flow.py",
        "platform": "Linux",
    }
    assert _code_with_info(info).git == {
        "repo_url": "https://github.com/org/repo",
        "branch_name": "main",
        "commit_sha": "abc123",
        "has_uncommitted_changes": True,
    }


def test_git_is_empty_outside_a_repo():
    assert _code_with_info({"script": "flow.py"}).git == {}


def test_git_is_empty_when_info_missing():
    assert _code_with_info(None).git == {}
