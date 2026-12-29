from metaflow.plugins.pypi.pypi_decorator import PyPIStepDecorator


def test_decorator_custom_attributes():
    deco = PyPIStepDecorator(attributes={"python": "3.9"})
    deco.init()
    assert deco.is_attribute_user_defined(
        "python"
    ), "python is supposed to be an user-defined attribute"
    assert not deco.is_attribute_user_defined(
        "packages"
    ), "packages is supposed to be default"


def test_normalize_package_key_sorts_extras():
    from metaflow.plugins.pypi.pypi_decorator import _normalize_package_key

    # A step override written with extras in any order must land on the
    # same key as the sorted key parsed from a file.
    assert _normalize_package_key("pkg[b,a]") == "pkg[a,b]"
    assert _normalize_package_key("pkg[a,b]") == "pkg[a,b]"
    assert _normalize_package_key("pkg") == "pkg"
    assert (
        _normalize_package_key("pkg[b,a]@https://example.com/pkg.tar.gz")
        == "pkg[a,b]@https://example.com/pkg.tar.gz"
    )
