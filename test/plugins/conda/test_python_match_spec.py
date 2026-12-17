"""The conda match spec built for the environment Python version.

An operator-carrying version such as ">=3.11,<3.12" used to be written as
"python==>=3.11,<3.12", which micromamba rejects, so a fuzzy or ranged Python
could not be asked for at all.
"""

from unittest import mock

import pytest

from metaflow.plugins.pypi.micromamba import Micromamba, _python_match_spec


@pytest.mark.parametrize(
    "python,expected_spec,expected_freethreaded",
    [
        ("3.11", "python==3.11", False),
        ("3.11.0", "python==3.11.0", False),
        ("==3.11.5", "python==3.11.5", False),
        ("=3.11", "python=3.11", False),
        (">=3.11,<3.12", "python>=3.11,<3.12", False),
        ("<=3.11", "python<=3.11", False),
        ("3.13t", "python==3.13", True),
    ],
)
def test_python_match_spec(python, expected_spec, expected_freethreaded):
    spec, freethreaded = _python_match_spec(python)
    assert spec == expected_spec
    assert freethreaded is expected_freethreaded


def test_solve_passes_the_normalized_python_spec_to_micromamba():
    """solve() puts the normalized spec on the command line, not "python==>=...\"."""
    micromamba = object.__new__(Micromamba)
    micromamba.info = lambda: {"channels": ["conda-forge"]}

    with mock.patch.object(
        Micromamba, "_call", return_value={"actions": {"LINK": []}}
    ) as call:
        micromamba.solve("env-id", {}, ">=3.11,<3.12", "linux-64")

    cmd = call.call_args[0][0]
    assert "python>=3.11,<3.12" in cmd
    assert "python==>=3.11,<3.12" not in cmd
