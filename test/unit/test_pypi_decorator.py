import pytest

from metaflow.plugins.datastores.local_storage import LocalStorage
from metaflow.plugins.pypi.parsers import requirements_txt_parser
from metaflow.plugins.pypi.pypi_decorator import PyPIFlowDecorator, PyPIStepDecorator


class _FakeEnv:
    TYPE = "pypi"

    def __init__(self):
        self.local_root = None

    def set_local_root(self, local_root):
        self.local_root = local_root


class _FakeFlow:
    def __init__(self, base_packages):
        base = PyPIFlowDecorator(attributes={"packages": base_packages})
        base.init()
        self._flow_decorators = {"pypi_base": [base]}


def test_decorator_custom_attributes():
    deco = PyPIStepDecorator(attributes={"python": "3.9"})
    deco.init()
    assert deco.is_attribute_user_defined(
        "python"
    ), "python is supposed to be an user-defined attribute"
    assert not deco.is_attribute_user_defined(
        "packages"
    ), "packages is supposed to be default"


@pytest.mark.parametrize(
    "base_packages, step_packages, expected_packages",
    [
        (
            requirements_txt_parser("pkg[z,a]==1.0")["packages"],
            {"pkg[z,a]": "2.0"},
            {"pkg[a,z]": "2.0"},
        ),
        (
            {"pkg[z, a, a]": "1.0", "requests": "2.31.0"},
            {"pkg[a,z]": "2.0"},
            {"pkg[a,z]": "2.0", "requests": "2.31.0"},
        ),
        (
            {"pkg[z,a]@https://example.com/pkg.whl": ""},
            {"pkg[a,z]@https://example.com/pkg.whl": ""},
            {"pkg[a,z]@https://example.com/pkg.whl": ""},
        ),
        (
            {"pkg@https://example.com/repo.git#egg=pkg[z,a]": ""},
            {"other": "1.0"},
            {"pkg@https://example.com/repo.git#egg=pkg[z,a]": "", "other": "1.0"},
        ),
    ],
    ids=[
        "parser_base_with_reversed_step_override",
        "whitespace_and_duplicate_extras",
        "extras_with_direct_url",
        "direct_url_fragment_left_untouched",
    ],
)
def test_step_init_overrides_reordered_extras(
    monkeypatch, base_packages, step_packages, expected_packages
):
    monkeypatch.setattr(
        LocalStorage,
        "get_datastore_root_from_config",
        classmethod(lambda cls, echo, create_on_absent=True: "/tmp/metaflow"),
    )
    deco = PyPIStepDecorator(attributes={"packages": step_packages})
    deco.init()
    deco.step_init(
        _FakeFlow(base_packages),
        graph=None,
        step="start",
        decos=[],
        environment=_FakeEnv(),
        flow_datastore=None,
        logger=lambda *args, **kwargs: None,
    )
    assert deco.attributes["packages"] == expected_packages
