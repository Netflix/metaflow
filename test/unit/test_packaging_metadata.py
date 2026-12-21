"""Regression tests for the install metadata in built Metaflow distributions.

The wheel must be tagged for Python 3 only, and both the wheel and source
distribution must declare the same minimum supported Python version so that
installers reject unsupported interpreters.
"""

import shutil
import subprocess
import sys
import tarfile
import zipfile
from email.parser import BytesParser
from pathlib import Path

import pytest
from packaging.specifiers import SpecifierSet
from packaging.tags import Tag
from packaging.utils import parse_wheel_filename

REPO_ROOT = Path(__file__).resolve().parents[2]

MIN_SUPPORTED_PYTHON = "3.7.0"
EXPECTED_REQUIRES_PYTHON = f">={MIN_SUPPORTED_PYTHON}"

# Build artifacts and local environments that should not be copied into the
# isolated build directory.
_COPY_IGNORE = shutil.ignore_patterns(
    ".git",
    ".metaflow",
    ".metaflow_spin",
    ".pytest_cache",
    ".tox",
    "__pycache__",
    "*.egg-info",
    "build",
    "dist",
    "metaflow_card_cache",
    "node_modules",
)


def _parse_metadata(contents):
    return BytesParser().parsebytes(contents)


def _wheel_metadata(wheel_path):
    with zipfile.ZipFile(wheel_path) as wheel:
        metadata_files = [
            name
            for name in wheel.namelist()
            if name.count("/") == 1 and name.endswith(".dist-info/METADATA")
        ]
        assert len(metadata_files) == 1, metadata_files
        return _parse_metadata(wheel.read(metadata_files[0]))


def _sdist_metadata(sdist_path):
    with tarfile.open(sdist_path, "r:gz") as sdist:
        pkg_info_files = [
            member
            for member in sdist.getmembers()
            if member.isfile()
            and member.name.count("/") == 1
            and member.name.endswith("/PKG-INFO")
        ]
        assert len(pkg_info_files) == 1, [m.name for m in pkg_info_files]
        extracted = sdist.extractfile(pkg_info_files[0])
        assert extracted is not None
        return _parse_metadata(extracted.read())


@pytest.fixture(scope="module")
def built_distributions(tmp_path_factory):
    """Build the sdist and wheel once in an isolated copy of the repository."""
    build_root = tmp_path_factory.mktemp("packaging_metadata")
    project_dir = build_root / "project"
    dist_dir = build_root / "dist"

    shutil.copytree(REPO_ROOT, project_dir, ignore=_COPY_IGNORE)

    for build_target in ("--sdist", "--wheel"):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "build",
                "--no-isolation",
                build_target,
                "--outdir",
                str(dist_dir),
            ],
            cwd=str(project_dir),
            capture_output=True,
        )
        output = (result.stdout + result.stderr).decode("utf-8", errors="replace")
        assert result.returncode == 0, f"Failed to build {build_target}:\n{output}"

    wheels = list(dist_dir.glob("*.whl"))
    sdists = list(dist_dir.glob("*.tar.gz"))
    assert len(wheels) == 1, wheels
    assert len(sdists) == 1, sdists

    return {
        "wheel": wheels[0],
        "sdist": sdists[0],
        "wheel_metadata": _wheel_metadata(wheels[0]),
        "sdist_metadata": _sdist_metadata(sdists[0]),
    }


def test_wheel_is_python3_only(built_distributions):
    _, _, _, tags = parse_wheel_filename(built_distributions["wheel"].name)
    assert tags == frozenset({Tag("py3", "none", "any")})


def test_requires_python_is_declared_consistently(built_distributions):
    wheel_requires_python = built_distributions["wheel_metadata"].get("Requires-Python")
    sdist_requires_python = built_distributions["sdist_metadata"].get("Requires-Python")

    assert wheel_requires_python == EXPECTED_REQUIRES_PYTHON
    assert sdist_requires_python == wheel_requires_python


@pytest.mark.parametrize("distribution", ["wheel", "sdist"], ids=["wheel", "sdist"])
@pytest.mark.parametrize(
    "python_version,supported",
    [
        ("2.7", False),
        ("3.5", False),
        ("3.6", False),
        (MIN_SUPPORTED_PYTHON, True),
        ("3.13", True),
    ],
    ids=["py2.7", "py3.5", "py3.6", "minimum-supported", "current"],
)
def test_requires_python_gate(
    built_distributions, distribution, python_version, supported
):
    metadata = built_distributions[f"{distribution}_metadata"]
    requires_python = metadata.get("Requires-Python")
    assert requires_python is not None
    assert SpecifierSet(requires_python).contains(python_version) is supported
