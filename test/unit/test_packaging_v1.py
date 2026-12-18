import importlib
import io
import json
import os
import sys
import tarfile
from pathlib import Path

from metaflow.packaging_sys import (
    MFCONTENT_MARKER,
    ContentType,
    MetaflowCodeContent,
    TarPackagingBackend,
)
from metaflow.packaging_sys.v1 import MetaflowCodeContentV1


def _make_v1(monkeypatch):
    monkeypatch.setattr(
        MetaflowCodeContentV1,
        "_metaflow_distribution_files",
        lambda self: iter(()),
    )
    monkeypatch.setattr(
        MetaflowCodeContentV1,
        "_metaflow_extension_files",
        lambda self: iter(()),
    )
    return MetaflowCodeContentV1(criteria=lambda _m: False)


class _FakeDist:
    def __init__(self, name, root, rel_files):
        self.metadata = {"Name": name}
        self._root = Path(root)
        self.files = [Path(p) for p in rel_files]

    def locate_file(self, path):
        return self._root / path

    def read_text(self, filename):
        if filename == "METADATA":
            return f"Name: {self.metadata['Name']}\nVersion: 1.0.0\n"
        return ""


def test_add_module_packages_regular_package_submodules(tmp_path, monkeypatch):
    pkg_dir = tmp_path / "mypkg"
    sub_dir = pkg_dir / "nested"
    sub_dir.mkdir(parents=True)
    (pkg_dir / "__init__.py").write_text("# root\n")
    (sub_dir / "__init__.py").write_text("# nested\n")
    (sub_dir / "mod.py").write_text("VALUE = 1\n")

    monkeypatch.syspath_prepend(str(tmp_path))
    sys.modules.pop("mypkg.nested.mod", None)
    sys.modules.pop("mypkg.nested", None)
    sys.modules.pop("mypkg", None)
    monkeypatch.setattr("metaflow.packaging_sys.v1.modules_to_distributions", dict)

    try:
        mod = importlib.import_module("mypkg")
        content = _make_v1(monkeypatch)
        content.add_module(mod)

        packaged = set(content._files_from_modules.values())
        assert packaged == {
            os.path.join(".mf_code", "mypkg", "__init__.py"),
            os.path.join(".mf_code", "mypkg", "nested", "__init__.py"),
            os.path.join(".mf_code", "mypkg", "nested", "mod.py"),
        }
    finally:
        for k in list(sys.modules):
            if k == "mypkg" or k.startswith("mypkg."):
                sys.modules.pop(k, None)


def test_module_files_nested_distribution_and_shared_namespace_roots(
    tmp_path, monkeypatch
):
    dist_root = (tmp_path / "site-packages").resolve()
    sub_dir = dist_root / "pkg" / "sub"
    sub_dir.mkdir(parents=True)
    (sub_dir / "__init__.py").write_text("")
    (sub_dir / "mod.py").write_text("")

    dist = _FakeDist("pkg-dist", dist_root, ["pkg/sub/__init__.py", "pkg/sub/mod.py"])
    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions",
        lambda: {"pkg": [dist]},
    )

    content = _make_v1(monkeypatch)
    files = dict(content._module_files("pkg.sub", {sub_dir.as_posix()}))
    assert set(files.values()) == {
        os.path.join(".mf_code", "pkg", "sub", "__init__.py"),
        os.path.join(".mf_code", "pkg", "sub", "mod.py"),
    }

    # Shared namespace package root across two distributions must not fail
    ns_dir = (dist_root / "ns").resolve()
    ns_dir.mkdir(parents=True)
    (ns_dir / "a.py").write_text("")
    (ns_dir / "b.py").write_text("")
    dist_a = _FakeDist("ns-a", dist_root, ["ns/a.py"])
    dist_b = _FakeDist("ns-b", dist_root, ["ns/b.py"])
    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions",
        lambda: {"ns": [dist_a, dist_b]},
    )
    ns_files = dict(content._module_files("ns", {ns_dir.as_posix()}))
    assert set(ns_files.values()) == {
        os.path.join(".mf_code", "ns", "a.py"),
        os.path.join(".mf_code", "ns", "b.py"),
        os.path.join(".mf_code", "ns", "__init__.py"),
    }


def test_module_files_non_dist_submodule_uses_slash_parts(tmp_path, monkeypatch):
    sub_dir = tmp_path / "pkg" / "sub"
    sub_dir.mkdir(parents=True)
    (sub_dir / "__init__.py").write_text("")
    (sub_dir / "helper.py").write_text("")

    monkeypatch.setattr("metaflow.packaging_sys.v1.modules_to_distributions", dict)
    content = _make_v1(monkeypatch)
    files = dict(content._module_files("pkg.sub", {sub_dir.resolve().as_posix()}))
    assert set(files.values()) == {
        os.path.join(".mf_code", "pkg", "sub", "__init__.py"),
        os.path.join(".mf_code", "pkg", "sub", "helper.py"),
    }


def test_module_files_local_submodule_shadowing_installed_distribution(
    tmp_path, monkeypatch
):
    installed_root = tmp_path / "site_packages"
    installed_sub = installed_root / "pkg" / "sub"
    installed_sub.mkdir(parents=True)
    (installed_sub / "__init__.py").write_text("INSTALLED = True\n")

    local_sub = tmp_path / "local" / "pkg" / "sub"
    local_sub.mkdir(parents=True)
    (local_sub / "__init__.py").write_text("INSTALLED = False\n")
    (local_sub / "local_mod.py").write_text("X = 1\n")

    dist = _FakeDist("pkg-dist", installed_root, ["pkg/sub/__init__.py"])
    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions", lambda: {"pkg": [dist]}
    )
    content = _make_v1(monkeypatch)
    files = dict(content._module_files("pkg.sub", {local_sub.resolve().as_posix()}))
    assert files == {
        (local_sub / "__init__.py").resolve().as_posix(): os.path.join(
            ".mf_code", "pkg", "sub", "__init__.py"
        ),
        (local_sub / "local_mod.py").resolve().as_posix(): os.path.join(
            ".mf_code", "pkg", "sub", "local_mod.py"
        ),
    }


def test_module_files_single_file_installed_module_preserves_dist_metadata(
    tmp_path, monkeypatch
):
    site_packages = tmp_path / "site_packages"
    site_packages.mkdir()
    mod_file = site_packages / "singlemod.py"
    mod_file.write_text("X = 1\n")

    dist = _FakeDist("singlemod-dist", site_packages, ["singlemod.py"])
    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions",
        lambda: {"singlemod": [dist]},
    )
    content = _make_v1(monkeypatch)
    mod_posix = mod_file.resolve().as_posix()
    files = dict(content._module_files("singlemod", {mod_posix}))
    assert files == {mod_posix: os.path.join(".mf_code", "singlemod.py")}
    assert "singlemod-dist" in content._distmetainfo


def test_v1_archive_content_classification_and_filename_lookup(tmp_path, monkeypatch):
    module_member = ".mf_code/pkg/mod.py"
    code_member = ".mf_code/flow.py"
    meta_member = ".mf_meta/INFO"
    user_member = "data/input.txt"

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for name, data in (
            (
                MFCONTENT_MARKER,
                json.dumps({"version": 1, "module_files": [module_member]}).encode(),
            ),
            (meta_member, b"{}"),
            (module_member, b"x = 1\n"),
            (code_member, b"y = 2\n"),
            (user_member, b"hello\n"),
        ):
            info = tarfile.TarInfo(name=name)
            info.size = len(data)
            tf.addfile(info, io.BytesIO(data))
    buf.seek(0)

    with tarfile.open(fileobj=buf, mode="r") as tf:
        other_members = {
            TarPackagingBackend.cls_member_name(m)
            for m in MetaflowCodeContent.get_archive_content_members(
                tf, ContentType.OTHER_CONTENT.value
            )
        }
        assert other_members == {MFCONTENT_MARKER, meta_member}

        user_members = {
            TarPackagingBackend.cls_member_name(m)
            for m in MetaflowCodeContent.get_archive_content_members(
                tf, ContentType.USER_CONTENT.value
            )
        }
        assert user_members == {user_member}

        module_members = {
            TarPackagingBackend.cls_member_name(m)
            for m in MetaflowCodeContent.get_archive_content_members(
                tf, ContentType.MODULE_CONTENT.value
            )
        }
        assert module_members == {module_member}

        code_members = {
            TarPackagingBackend.cls_member_name(m)
            for m in MetaflowCodeContent.get_archive_content_members(
                tf, ContentType.CODE_CONTENT.value
            )
        }
        assert code_members == {code_member}

        assert (
            MetaflowCodeContent.get_archive_filename(
                tf, "pkg/mod.py", ContentType.MODULE_CONTENT
            )
            == module_member
        )
        assert (
            MetaflowCodeContent.get_archive_filename(
                tf, "flow.py", ContentType.CODE_CONTENT
            )
            == code_member
        )
        assert (
            MetaflowCodeContent.get_archive_filename(
                tf, "INFO", ContentType.OTHER_CONTENT
            )
            == meta_member
        )

    # Extracted lookup for get_filename(..., MODULE_CONTENT)
    mf_root = tmp_path / "extracted" / ".mf_code"
    mod_file = mf_root / "pkg" / "mod.py"
    mf_root.mkdir(parents=True)
    mod_file.parent.mkdir(parents=True)
    mod_file.write_text("x = 1\n")
    marker = tmp_path / "extracted" / MFCONTENT_MARKER
    marker.write_text(json.dumps({"version": 1, "module_files": [module_member]}))

    monkeypatch.setattr(MetaflowCodeContent, "_cached_mfcontent_info", {})
    monkeypatch.setattr(
        "metaflow.packaging_sys.get_metaflow_root", lambda: str(mf_root)
    )
    assert MetaflowCodeContent.get_filename(
        "pkg/mod.py", ContentType.MODULE_CONTENT
    ) == str(mod_file)
