"""
Unit tests for CondaStepDecorator and CondaFlowDecorator.

Pure logic tests -- no conda/micromamba installation needed.
"""

import pytest

from metaflow.plugins.pypi.conda_decorator import CondaFlowDecorator, CondaStepDecorator

DECORATOR_CLASSES = (CondaStepDecorator, CondaFlowDecorator)


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
def test_default_attributes(decorator_cls):
    deco = decorator_cls()
    deco.init()
    assert deco.attributes["packages"] == {}
    assert deco.attributes["python"] is None
    assert not deco.attributes["disabled"]


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
def test_user_defined_python_is_tracked(decorator_cls):
    deco = decorator_cls(attributes={"python": "3.9"})
    deco.init()
    assert deco.is_attribute_user_defined("python")
    assert not deco.is_attribute_user_defined("packages")
    assert deco.attributes["python"] == "3.9"


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
def test_user_defined_packages_are_tracked(decorator_cls):
    deco = decorator_cls(attributes={"packages": {"numpy": "1.21"}})
    deco.init()
    assert deco.is_attribute_user_defined("packages")
    assert not deco.is_attribute_user_defined("python")
    assert deco.attributes["packages"] == {"numpy": "1.21"}


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
def test_libraries_are_merged_into_packages_and_tracked(decorator_cls):
    deco = decorator_cls(attributes={"libraries": {"scipy": "1.7"}})
    deco.init()
    assert deco.is_attribute_user_defined("packages")
    assert deco.is_attribute_user_defined("libraries")
    assert deco.attributes["packages"] == {"scipy": "1.7"}
    assert deco.attributes["libraries"] == {}


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
def test_disabled_flag_is_preserved(decorator_cls):
    deco = decorator_cls(attributes={"disabled": True})
    deco.init()
    assert deco.attributes["disabled"] is True


@pytest.mark.parametrize("decorator_cls", DECORATOR_CLASSES)
@pytest.mark.parametrize(
    "attributes, expected_packages",
    [
        (
            {"packages": {"numpy": "1.21"}, "libraries": {"scipy": "1.7"}},
            {"numpy": "1.21", "scipy": "1.7"},
        ),
        (
            {"packages": {"numpy": "2.4.3"}, "libraries": {"numpy": "2.4.1"}},
            {"numpy": "2.4.3"},
        ),
    ],
)
def test_packages_and_libraries_merge_with_packages_precedence(
    decorator_cls, attributes, expected_packages
):
    deco = decorator_cls(attributes=attributes)
    deco.init()
    assert deco.attributes["packages"] == expected_packages
    assert deco.attributes["libraries"] == {}


def test_micromamba_call_without_solver_problems_falls_back_to_stderr(monkeypatch):
    import subprocess
    import pytest
    from metaflow.plugins.pypi.micromamba import Micromamba, MicromambaException

    def fake_check_output(*args, **kwargs):
        raise subprocess.CalledProcessError(
            returncode=1,
            cmd=["micromamba", "create", "--json"],
            output=b'{"success": false}',
            stderr=b"critical libmamba Could not fetch channel",
        )

    monkeypatch.setattr(subprocess, "check_output", fake_check_output)
    monkeypatch.setattr(Micromamba, "bin", property(lambda self: "micromamba"))
    mm = object.__new__(Micromamba)

    with pytest.raises(MicromambaException) as exc_info:
        mm._call(["create"])

    assert "critical libmamba Could not fetch channel" in str(exc_info.value)


def test_micromamba_call_empty_json_and_empty_stderr_falls_back_to_exit_code(
    monkeypatch,
):
    import subprocess
    import pytest
    from metaflow.plugins.pypi.micromamba import Micromamba, MicromambaException

    def fake_check_output(*args, **kwargs):
        raise subprocess.CalledProcessError(
            returncode=2,
            cmd=["micromamba", "create", "--json"],
            output=b"{}",
            stderr=b"",
        )

    monkeypatch.setattr(subprocess, "check_output", fake_check_output)
    monkeypatch.setattr(Micromamba, "bin", property(lambda self: "micromamba"))
    mm = object.__new__(Micromamba)

    with pytest.raises(MicromambaException) as exc_info:
        mm._call(["create"])

    assert "exit code 2" in str(exc_info.value)


def test_micromamba_call_with_solver_problems_preserves_formatting(monkeypatch):
    import subprocess
    import pytest
    from metaflow.plugins.pypi.micromamba import Micromamba, MicromambaException

    def fake_check_output(*args, **kwargs):
        raise subprocess.CalledProcessError(
            returncode=1,
            cmd=["micromamba", "create", "--json"],
            output=b'{"solver_problems": ["nothing provides foo"]}',
            stderr=b"ignored stderr",
        )

    monkeypatch.setattr(subprocess, "check_output", fake_check_output)
    monkeypatch.setattr(Micromamba, "bin", property(lambda self: "micromamba"))
    mm = object.__new__(Micromamba)

    with pytest.raises(MicromambaException) as exc_info:
        mm._call(["create"])

    assert "nothing provides foo" in str(exc_info.value)
    assert "ignored stderr" not in str(exc_info.value)


def test_micromamba_call_malformed_json_falls_back_to_stderr(monkeypatch):
    import subprocess
    import pytest
    from metaflow.plugins.pypi.micromamba import Micromamba, MicromambaException

    def fake_check_output(*args, **kwargs):
        raise subprocess.CalledProcessError(
            returncode=1,
            cmd=["micromamba", "create", "--json"],
            output=b"not valid json",
            stderr=b"unexpected output format",
        )

    monkeypatch.setattr(subprocess, "check_output", fake_check_output)
    monkeypatch.setattr(Micromamba, "bin", property(lambda self: "micromamba"))
    mm = object.__new__(Micromamba)

    with pytest.raises(MicromambaException) as exc_info:
        mm._call(["create"])

    assert "unexpected output format" in str(exc_info.value)
