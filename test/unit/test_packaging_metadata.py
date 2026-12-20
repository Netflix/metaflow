from email.parser import Parser
import importlib.util
from pathlib import Path
import shutil
import subprocess
import sys
import zipfile

import pytest

from metaflow._vendor import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SUPPORTED_PYTHON_CLASSIFIERS = [
    "Programming Language :: Python :: 3",
    "Programming Language :: Python :: 3.7",
    "Programming Language :: Python :: 3.8",
    "Programming Language :: Python :: 3.9",
    "Programming Language :: Python :: 3.10",
    "Programming Language :: Python :: 3.11",
    "Programming Language :: Python :: 3.12",
    "Programming Language :: Python :: 3.13",
    "Programming Language :: Python :: 3.14",
]


def _has_setuptools() -> bool:
    return importlib.util.find_spec("setuptools") is not None


def _has_bdist_wheel() -> bool:
    if importlib.util.find_spec("wheel") is not None:
        return True
    if not _has_setuptools():
        return False
    return importlib.util.find_spec("setuptools.command.bdist_wheel") is not None


def _parse_metadata(raw_text: str):
    return Parser().parsestr(raw_text)


@pytest.mark.skipif(not _has_setuptools(), reason="setuptools not installed")
def test_setup_egg_info_declares_python_requires_and_classifiers(tmp_path):
    egg_base = tmp_path / "egg"
    egg_base.mkdir()
    subprocess.run(
        [sys.executable, "setup.py", "egg_info", "--egg-base", str(egg_base)],
        cwd=REPO_ROOT,
        check=True,
    )

    pkg_info_files = list(egg_base.glob("*.egg-info/PKG-INFO"))
    assert len(pkg_info_files) == 1
    metadata = _parse_metadata(pkg_info_files[0].read_text(encoding="utf-8"))

    assert metadata.get("Requires-Python") == ">=3.7.0"
    classifiers = metadata.get_all("Classifier", [])
    assert "Programming Language :: Python :: 3.6" not in classifiers
    assert "Programming Language :: Python :: 2" not in classifiers
    for expected in SUPPORTED_PYTHON_CLASSIFIERS:
        assert expected in classifiers


def test_publish_workflow_does_not_build_universal_wheels():
    workflow_path = REPO_ROOT / ".github" / "workflows" / "publish.yml"
    workflow = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))

    wheel_steps = []
    for step in workflow["jobs"]["deploy"]["steps"]:
        run_cmd = step.get("run", "")
        if "bdist_wheel" in run_cmd:
            wheel_steps.append(run_cmd)
            assert "--universal" not in run_cmd

    assert len(wheel_steps) == 2


@pytest.mark.skipif(not _has_bdist_wheel(), reason="bdist_wheel command not available")
def test_built_wheel_advertises_python3_only_tags(tmp_path):
    build_dir = tmp_path / "build"
    dist_dir = tmp_path / "dist"
    bdist_dir = tmp_path / "bdist"
    egg_base = tmp_path / "egg"
    for directory in (build_dir, dist_dir, bdist_dir, egg_base):
        directory.mkdir()

    subprocess.run(
        [
            sys.executable,
            "setup.py",
            "egg_info",
            "--egg-base",
            str(egg_base),
            "build",
            "--build-base",
            str(build_dir),
            "bdist_wheel",
            "--dist-dir",
            str(dist_dir),
            "--bdist-dir",
            str(bdist_dir),
        ],
        cwd=REPO_ROOT,
        check=True,
    )

    wheels = list(dist_dir.glob("*.whl"))
    assert len(wheels) == 1
    wheel_path = wheels[0]
    assert wheel_path.name.endswith("-py3-none-any.whl")
    assert "py2" not in wheel_path.name

    with zipfile.ZipFile(wheel_path) as archive:
        wheel_entry = next(
            name for name in archive.namelist() if name.endswith(".dist-info/WHEEL")
        )
        metadata_entry = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        wheel_info = archive.read(wheel_entry).decode("utf-8")
        metadata = _parse_metadata(archive.read(metadata_entry).decode("utf-8"))

    assert "Tag: py3-none-any" in wheel_info
    assert "Tag: py2-none-any" not in wheel_info
    assert metadata.get("Requires-Python") == ">=3.7.0"


@pytest.mark.skipif(not _has_setuptools(), reason="setuptools not installed")
def test_stubs_setup_egg_info_declares_python_requires_and_classifiers(tmp_path):
    stubs_dir = tmp_path / "stubs"
    shutil.copytree(
        REPO_ROOT / "stubs",
        stubs_dir,
        ignore=shutil.ignore_patterns(
            "build", "dist", "*.egg-info", "metaflow-stubs", "version.py"
        ),
    )
    (stubs_dir / "metaflow-stubs").mkdir(exist_ok=True)
    metaflow_dir = tmp_path / "metaflow"
    metaflow_dir.mkdir()
    shutil.copy2(REPO_ROOT / "metaflow" / "version.py", metaflow_dir / "version.py")
    egg_base = tmp_path / "egg"
    egg_base.mkdir()

    subprocess.run(
        [sys.executable, "setup.py", "egg_info", "--egg-base", str(egg_base)],
        cwd=stubs_dir,
        check=True,
    )

    pkg_info_files = list(egg_base.glob("*.egg-info/PKG-INFO"))
    assert len(pkg_info_files) == 1
    metadata = _parse_metadata(pkg_info_files[0].read_text(encoding="utf-8"))

    assert metadata.get("Requires-Python") == ">=3.7.0"
    classifiers = metadata.get_all("Classifier", [])
    assert "Programming Language :: Python :: 2" not in classifiers
    for expected in SUPPORTED_PYTHON_CLASSIFIERS:
        assert expected in classifiers

    if _has_bdist_wheel():
        build_dir = tmp_path / "stubs_build"
        dist_dir = tmp_path / "stubs_dist"
        bdist_dir = tmp_path / "stubs_bdist"
        for directory in (build_dir, dist_dir, bdist_dir):
            directory.mkdir()
        subprocess.run(
            [
                sys.executable,
                "setup.py",
                "egg_info",
                "--egg-base",
                str(egg_base),
                "build",
                "--build-base",
                str(build_dir),
                "bdist_wheel",
                "--dist-dir",
                str(dist_dir),
                "--bdist-dir",
                str(bdist_dir),
            ],
            cwd=stubs_dir,
            check=True,
        )
        wheels = list(dist_dir.glob("*.whl"))
        assert len(wheels) == 1
        assert wheels[0].name.endswith("-py3-none-any.whl")
        assert "py2" not in wheels[0].name
