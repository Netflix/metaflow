from io import BytesIO
import os
from pathlib import Path, PurePosixPath
from types import ModuleType, SimpleNamespace

from metaflow.packaging_sys import ContentType, MFCONTENT_MARKER, MetaflowCodeContent
from metaflow.packaging_sys.tar_backend import TarPackagingBackend
from metaflow.packaging_sys.v1 import MetaflowCodeContentV1


def _write(path, text=""):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _build_tar_from_v1(content_v1, user_files):
    backend = TarPackagingBackend()
    with backend.create() as archive:
        for path_or_bytes, arcname in content_v1.contents():
            if isinstance(path_or_bytes, str):
                archive.add_file(path_or_bytes, arcname=arcname)
            else:
                archive.add_data(BytesIO(path_or_bytes), arcname=arcname)
        for src_path, arcname in user_files:
            archive.add_file(str(src_path), arcname=arcname)
    return BytesIO(backend.get_blob())


def test_add_module_packages_regular_package_and_submodules(tmp_path, monkeypatch):
    pkg_dir = tmp_path / "mypkg"
    _write(pkg_dir / "__init__.py", "ROOT = 1\n")
    _write(pkg_dir / "helper.py", "HELPER = 2\n")
    _write(pkg_dir / "nested" / "__init__.py", "NESTED = 3\n")
    _write(pkg_dir / "nested" / "deep.py", "DEEP = 4\n")

    single_file = tmp_path / "solo.py"
    _write(single_file, "SOLO = 5\n")

    pkg_mod = ModuleType("mypkg")
    pkg_mod.__file__ = str(pkg_dir / "__init__.py")
    pkg_mod.__path__ = [str(pkg_dir)]

    solo_mod = ModuleType("solo")
    solo_mod.__file__ = str(single_file)

    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions", lambda: {}
    )
    content = MetaflowCodeContentV1(criteria=lambda _: False)
    content.add_module(pkg_mod)
    content.add_module(solo_mod)

    arcnames = {arc for _, arc in content.contents(ContentType.MODULE_CONTENT)}
    assert arcnames == {
        ".mf_code/mypkg/__init__.py",
        ".mf_code/mypkg/helper.py",
        ".mf_code/mypkg/nested/__init__.py",
        ".mf_code/mypkg/nested/deep.py",
        ".mf_code/solo.py",
    }


def test_add_module_handles_installed_distribution_and_submodules(
    tmp_path, monkeypatch
):
    site = tmp_path / "site-packages"
    _write(site / "distpkg" / "__init__.py", "")
    _write(site / "distpkg" / "sub" / "__init__.py", "")
    _write(site / "distpkg" / "sub" / "mod.py", "X = 1\n")
    _write(site / "distpkg" / "sibling" / "extra.py", "Y = 2\n")

    class FakeDist:
        metadata = {"Name": "distpkg"}
        files = [
            PurePosixPath("distpkg/__init__.py"),
            PurePosixPath("distpkg/sub/__init__.py"),
            PurePosixPath("distpkg/sub/mod.py"),
        ]

        def locate_file(self, rel):
            return Path(site) / str(rel)

        def read_text(self, name):
            return f"Name: distpkg ({name})"

    class SiblingDist:
        metadata = {"Name": "sibling-dist"}
        files = [PurePosixPath("distpkg/sibling/extra.py")]

        def locate_file(self, rel):
            return Path(site) / str(rel)

        def read_text(self, name):
            return ""

    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions",
        lambda: {"distpkg": [FakeDist(), SiblingDist()]},
    )

    full_pkg_mod = ModuleType("distpkg")
    full_pkg_mod.__file__ = str(site / "distpkg" / "__init__.py")
    full_pkg_mod.__path__ = [str(site / "distpkg")]

    content_full = MetaflowCodeContentV1(criteria=lambda _: False)
    content_full.add_module(full_pkg_mod)
    assert {arc for _, arc in content_full.contents(ContentType.MODULE_CONTENT)} == {
        ".mf_code/distpkg/__init__.py",
        ".mf_code/distpkg/sub/__init__.py",
        ".mf_code/distpkg/sub/mod.py",
        ".mf_code/distpkg/sibling/extra.py",
    }
    assert set(content_full._distmetainfo) == {"distpkg", "sibling-dist"}

    # Packaging only distpkg.sub must not duplicate sub/sub or include SiblingDist.
    sub_mod = ModuleType("distpkg.sub")
    sub_mod.__file__ = str(site / "distpkg" / "sub" / "__init__.py")
    sub_mod.__path__ = [str(site / "distpkg" / "sub")]

    content_sub = MetaflowCodeContentV1(criteria=lambda _: False)
    content_sub.add_module(sub_mod)
    assert {arc for _, arc in content_sub.contents(ContentType.MODULE_CONTENT)} == {
        ".mf_code/distpkg/sub/__init__.py",
        ".mf_code/distpkg/sub/mod.py",
    }
    assert set(content_sub._distmetainfo) == {"distpkg"}


def test_module_files_non_dist_directory_submodule_and_namespace_pkg(
    tmp_path, monkeypatch
):
    local_root = tmp_path / "local"
    _write(local_root / "pkg" / "sub" / "worker.py", "W = 1\n")
    _write(local_root / "pkg" / "sub" / "__init__.py", "")

    ns_dir = tmp_path / "nsroot" / "nspkg"
    _write(ns_dir / "part.py", "P = 1\n")

    sub_mod = ModuleType("pkg.sub")
    sub_mod.__file__ = str(local_root / "pkg" / "sub" / "__init__.py")
    sub_mod.__path__ = [str(local_root / "pkg" / "sub")]

    ns_mod = ModuleType("nspkg")
    ns_mod.__spec__ = SimpleNamespace(submodule_search_locations=[str(ns_dir)])

    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions", lambda: {}
    )
    content = MetaflowCodeContentV1(criteria=lambda _: False)
    content.add_module(sub_mod)
    content.add_module(ns_mod)

    assert {arc for _, arc in content.contents(ContentType.MODULE_CONTENT)} == {
        ".mf_code/pkg/sub/__init__.py",
        ".mf_code/pkg/sub/worker.py",
        ".mf_code/nspkg/part.py",
        ".mf_code/nspkg/__init__.py",
    }


def test_archive_content_member_classification_and_filename_lookup(
    tmp_path, monkeypatch
):
    pkg_dir = tmp_path / "mymod"
    _write(pkg_dir / "__init__.py", "")
    _write(pkg_dir / "sub.py", "VAL = 42\n")

    extra_code = tmp_path / "extra_code.py"
    _write(extra_code, "EXTRA = 1\n")

    other_file = tmp_path / "notes.txt"
    _write(other_file, "hello\n")

    user_flow = tmp_path / "my_flow.py"
    _write(user_flow, "# flow\n")

    mod = ModuleType("mymod")
    mod.__file__ = str(pkg_dir / "__init__.py")
    mod.__path__ = [str(pkg_dir)]

    monkeypatch.setattr(
        "metaflow.packaging_sys.v1.modules_to_distributions", lambda: {}
    )
    content = MetaflowCodeContentV1(criteria=lambda _: False)
    content.add_info({"version": "test"})
    content.add_config({"cfg": 1})
    content.add_module(mod)
    content.add_code_file(str(extra_code), "extra_code.py")
    content.add_other_file(str(other_file), "notes.txt")

    archive_bytes = _build_tar_from_v1(content, [(user_flow, "my_flow.py")])

    MetaflowCodeContent._cached_mfcontent_info.clear()
    with TarPackagingBackend.cls_open(archive_bytes) as opened:

        def member_names(mask):
            return {
                TarPackagingBackend.cls_member_name(m)
                for m in MetaflowCodeContent.get_archive_content_members(
                    opened, mask, TarPackagingBackend
                )
            }

        user_members = member_names(ContentType.USER_CONTENT.value)
        assert user_members == {"my_flow.py"}
        assert MFCONTENT_MARKER not in user_members

        other_members = member_names(ContentType.OTHER_CONTENT.value)
        assert MFCONTENT_MARKER in other_members
        assert {
            ".mf_install",
            ".mf_meta/INFO",
            ".mf_meta/CONFIG",
            ".mf_meta/DIST_INFO",
            ".mf_meta/notes.txt",
        } == other_members

        module_members = member_names(ContentType.MODULE_CONTENT.value)
        assert module_members == {
            ".mf_code/mymod/__init__.py",
            ".mf_code/mymod/sub.py",
        }

        code_members = member_names(ContentType.CODE_CONTENT.value)
        assert ".mf_code/extra_code.py" in code_members
        assert ".mf_code/mymod/sub.py" not in code_members
        assert MFCONTENT_MARKER not in code_members

        all_members = member_names(None)
        assert all_members == (
            user_members | other_members | module_members | code_members
        )

        assert (
            MetaflowCodeContent.get_archive_filename(
                opened, "extra_code.py", ContentType.CODE_CONTENT, TarPackagingBackend
            )
            == ".mf_code/extra_code.py"
        )
        assert (
            MetaflowCodeContent.get_archive_filename(
                opened, "mymod/sub.py", ContentType.MODULE_CONTENT, TarPackagingBackend
            )
            == ".mf_code/mymod/sub.py"
        )
        assert (
            MetaflowCodeContent.get_archive_filename(
                opened, "notes.txt", ContentType.OTHER_CONTENT, TarPackagingBackend
            )
            == ".mf_meta/notes.txt"
        )
