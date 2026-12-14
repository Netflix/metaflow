import pytest

from metaflow.plugins.pypi.pip import Pip


class _StopBeforePip(Exception):
    pass


@pytest.mark.parametrize(
    "version, expected",
    [
        ("2.0", "pandas==2.0"),
        ("==2.0", "pandas==2.0"),
        ("===2.0", "pandas===2.0"),
        ("=2.0", "pandas===2.0"),
        (">=2.0", "pandas>=2.0"),
    ],
    ids=["bare", "double-equal", "triple-equal", "single-equal", "range"],
)
def test_solve_builds_valid_requirement(mocker, version, expected):
    micromamba = mocker.Mock()
    micromamba._call.return_value = [{"name": "python", "version": "3.11.0"}]
    pip = Pip(micromamba=micromamba)
    call = mocker.patch.object(pip, "_call", side_effect=_StopBeforePip)

    with pytest.raises(_StopBeforePip):
        pip.solve("env-id", {"pandas": version}, "3.11", "linux-64")

    assert expected in call.call_args[0][1]
