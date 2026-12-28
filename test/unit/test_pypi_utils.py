import sys

import pytest

from metaflow.plugins.pypi.utils import conda_platform

_64_BIT_MAXSIZE = 2**63 - 1
_32_BIT_MAXSIZE = 2**31 - 1


@pytest.fixture
def host(mocker, monkeypatch):
    """Factory fixture that makes the interpreter report a given host."""

    def _host(system, machine, maxsize=_64_BIT_MAXSIZE):
        mocker.patch("platform.system", return_value=system)
        mocker.patch("platform.machine", return_value=machine)
        monkeypatch.setattr(sys, "maxsize", maxsize)

    return _host


@pytest.mark.parametrize(
    "system,machine,maxsize,expected",
    [
        ("Linux", "x86_64", _64_BIT_MAXSIZE, "linux-64"),
        ("Linux", "i686", _32_BIT_MAXSIZE, "linux-32"),
        # Linux on ARM64 (e.g. AWS Graviton, Docker linux/arm64 on Apple
        # Silicon) reports "aarch64"; some kernels report "arm64".
        ("Linux", "aarch64", _64_BIT_MAXSIZE, "linux-aarch64"),
        ("Linux", "arm64", _64_BIT_MAXSIZE, "linux-aarch64"),
        # A 32-bit interpreter on a 64-bit ARM kernel keeps its old result.
        ("Linux", "aarch64", _32_BIT_MAXSIZE, "linux-32"),
        ("Darwin", "arm64", _64_BIT_MAXSIZE, "osx-arm64"),
        ("Darwin", "x86_64", _64_BIT_MAXSIZE, "osx-64"),
    ],
    ids=[
        "linux-x86_64",
        "linux-i686",
        "linux-aarch64",
        "linux-arm64",
        "linux-aarch64-32bit-python",
        "darwin-arm64",
        "darwin-x86_64",
    ],
)
def test_conda_platform(host, system, machine, maxsize, expected):
    host(system, machine, maxsize)
    assert conda_platform() == expected
