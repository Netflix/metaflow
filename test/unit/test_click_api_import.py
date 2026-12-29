"""Importing the Runner API must not depend on deprecated typing names."""

import subprocess
import sys
import textwrap


def test_click_api_imports_without_no_type_check_decorator():
    """Python 3.15 removed typing.no_type_check_decorator, see #3614.

    The vendored typing_extensions re-exports that name at import time, so the
    import path has to restore it before typeguard pulls the module in.

    The check runs in a fresh interpreter: dropping the name and reimporting
    the module in-process would leave ``metaflow.runner.click_api`` pointing at
    a module that is no longer in ``sys.modules`` for the rest of the session.
    """
    script = textwrap.dedent(
        """
        import typing

        if hasattr(typing, "no_type_check_decorator"):
            del typing.no_type_check_decorator

        import metaflow.runner.click_api as click_api

        assert hasattr(click_api, "MetaflowAPI")
        """
    )
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
