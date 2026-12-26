import os
import shutil
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
EXPECTED_PYTHON = {
    "metaflow": ">=3.7",
    "metaflow-stubs": ">=3.7.0",
}


def _copy_distribution_sources(project_root):
    for path in ("setup.py", "setup.cfg", "MANIFEST.in", "README.md", "LICENSE"):
        shutil.copy2(REPO_ROOT / path, project_root / path)
    for path in ("metaflow", "devtools", "stubs"):
        shutil.copytree(
            REPO_ROOT / path,
            project_root / path,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )


def _build_distribution(package_dir, output_dir):
    result = subprocess.run(
        [
            sys.executable,
            "setup.py",
            "sdist",
            "--dist-dir",
            str(output_dir),
            "bdist_wheel",
            "--dist-dir",
            str(output_dir),
        ],
        cwd=package_dir,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.fixture(scope="module")
def built_distributions(tmp_path_factory):
    build_root = tmp_path_factory.mktemp("distribution-build")
    project_root = build_root / "project"
    project_root.mkdir()
    _copy_distribution_sources(project_root)

    output_dirs = {name: build_root / name for name in EXPECTED_PYTHON}
    for output_dir in output_dirs.values():
        output_dir.mkdir()
    generate_stubs = subprocess.run(
        [
            sys.executable,
            "-c",
            "from metaflow.cmd.develop.stub_generator import StubGenerator; "
            "StubGenerator('./metaflow-stubs').write_out()",
        ],
        cwd=project_root / "stubs",
        env={
            **os.environ,
            "PYTHONPATH": str(project_root),
        },
        capture_output=True,
        text=True,
    )
    assert generate_stubs.returncode == 0, generate_stubs.stdout + generate_stubs.stderr
    _build_distribution(project_root, output_dirs["metaflow"])
    _build_distribution(project_root / "stubs", output_dirs["metaflow-stubs"])

    artifacts = {}
    for name in EXPECTED_PYTHON:
        output_dir = output_dirs[name]
        normalized_name = name.replace("-", "_")
        wheels = list(output_dir.glob("%s-*.whl" % normalized_name))
        sdists = list(
            {
                *output_dir.glob("%s-*.tar.gz" % normalized_name),
                *output_dir.glob("%s-*.tar.gz" % name),
            }
        )
        assert len(wheels) == 1, "Expected one %s wheel, found %s" % (name, wheels)
        assert len(sdists) == 1, "Expected one %s sdist, found %s" % (name, sdists)
        wheel = wheels[0]
        sdist = sdists[0]
        with zipfile.ZipFile(wheel) as archive:
            metadata_name = next(
                path
                for path in archive.namelist()
                if path.endswith(".dist-info/METADATA")
            )
            wheel_metadata = archive.read(metadata_name).decode("utf-8")
        with tarfile.open(sdist, "r:gz") as archive:
            pkg_info_name = next(
                path
                for path in archive.getnames()
                if path.endswith("/PKG-INFO") and ".egg-info/" not in path
            )
            sdist_metadata = archive.extractfile(pkg_info_name).read().decode("utf-8")
        artifacts[name] = (wheel, wheel_metadata, sdist, sdist_metadata)
    return artifacts


@pytest.mark.parametrize("name", EXPECTED_PYTHON)
def test_distribution_wheel_tag_and_metadata(name, built_distributions):
    wheel, wheel_metadata, _, _ = built_distributions[name]
    assert wheel.name.endswith("-py3-none-any.whl")
    requires_python = [
        line
        for line in wheel_metadata.splitlines()
        if line.startswith("Requires-Python:")
    ]
    assert requires_python == ["Requires-Python: %s" % EXPECTED_PYTHON[name]]
    assert "Classifier: Programming Language :: Python :: 2" not in wheel_metadata


@pytest.mark.parametrize("name", EXPECTED_PYTHON)
def test_distribution_sdist_metadata(name, built_distributions):
    _, _, sdist, sdist_metadata = built_distributions[name]
    assert sdist.is_file()
    requires_python = [
        line
        for line in sdist_metadata.splitlines()
        if line.startswith("Requires-Python:")
    ]
    assert requires_python == ["Requires-Python: %s" % EXPECTED_PYTHON[name]]
    assert "Classifier: Programming Language :: Python :: 2" not in sdist_metadata


def test_publish_workflow_does_not_force_universal_wheels():
    workflow = (REPO_ROOT / ".github/workflows/publish.yml").read_text()

    def step_lines(name):
        marker = "    - name: %s\n" % name
        start = workflow.index(marker) + len(marker)
        end = workflow.find("\n    - ", start)
        if end == -1:
            end = len(workflow)
        lines = {line.strip() for line in workflow[start:end].splitlines()}
        commands = {line[5:] if line.startswith("run: ") else line for line in lines}
        return commands - {"|"}

    stub_generation_command = (
        "cd ./stubs && rm -rf metaflow-stubs/ && python -c "
        '"from metaflow.cmd.develop.stub_generator import StubGenerator; '
        "StubGenerator('./metaflow-stubs').write_out()\" && cd -"
    )
    assert "--universal" not in workflow
    assert step_lines("Generate Stubs") == {stub_generation_command}
    assert step_lines("Build metaflow package") == {
        "python3 setup.py sdist bdist_wheel"
    }
    assert step_lines("Build metaflow-stubs package") == {
        "cd ./stubs && python3 setup.py sdist bdist_wheel && cd -"
    }
