import os
import tempfile

from metaflow.packaging_sys.utils import walk


def _make_file(path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("")


def test_walk_includes_files_when_hidden_dir_is_ancestor_of_root():
    """Regression: hidden ancestor dirs must not exclude user files."""
    with tempfile.TemporaryDirectory() as base:
        root = os.path.join(base, ".hidden_parent", "project", "flows")
        os.makedirs(root)
        _make_file(os.path.join(root, "hello_flow.py"))

        results = {rel for _, rel in walk(root, exclude_hidden=True)}
        assert any(
            "hello_flow.py" in r for r in results
        ), f"Expected hello_flow.py in walk results, got: {results}"


def test_walk_excludes_hidden_dirs_under_root():
    """Hidden directories *under* root should still be excluded."""
    with tempfile.TemporaryDirectory() as base:
        root = os.path.join(base, ".hidden_parent", "project")
        os.makedirs(root)
        _make_file(os.path.join(root, "visible.py"))
        _make_file(os.path.join(root, ".secret", "hidden.py"))

        results = {rel for _, rel in walk(root, exclude_hidden=True)}
        assert any("visible.py" in r for r in results)
        assert not any(
            "hidden.py" in r for r in results
        ), f"hidden.py should be excluded, got: {results}"


def test_walk_arcnames_for_filesystem_root(monkeypatch):
    """Regression (#944): a flow in "/" must be packaged as "flow.py", not "low.py"."""
    import metaflow.packaging_sys.utils as utils

    def fake_walk(root, exclude_tl_dirs=None):
        yield root, [], ["flow.py"]

    monkeypatch.setattr(utils, "walk_without_cycles", fake_walk)
    # MetaflowPackage passes dirname(abspath(argv[0])) + "/", which is "//" here.
    for root in ("/", "//"):
        results = [rel for _, rel in utils.walk(root)]
        assert results == ["flow.py"], f"root={root!r}: {results}"


def test_walk_arcnames_for_relative_root_without_separator(monkeypatch):
    """A relative root without a trailing separator keeps its full name."""
    with tempfile.TemporaryDirectory() as base:
        _make_file(os.path.join(base, "project", "flow.py"))
        monkeypatch.chdir(base)
        results = {rel for _, rel in walk("project")}
        assert results == {"project/flow.py"}, results


def test_walk_arcnames_unchanged_for_absolute_roots():
    with tempfile.TemporaryDirectory() as base:
        root = os.path.join(base, "project")
        _make_file(os.path.join(root, "pkg", "flow.py"))
        assert {rel for _, rel in walk(root + "/")} == {"pkg/flow.py"}
        assert {rel for _, rel in walk(root)} == {"project/pkg/flow.py"}
