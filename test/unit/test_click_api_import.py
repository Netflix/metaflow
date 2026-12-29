"""Importing the Runner API must not depend on deprecated typing names."""

import importlib
import sys
import typing

import pytest


def test_click_api_imports_without_no_type_check_decorator(monkeypatch):
    """Python 3.15 removed typing.no_type_check_decorator, see #3614.

    The vendored typing_extensions re-exports that name at import time, so the
    import path has to restore it before typeguard pulls the module in.
    """
    monkeypatch.delattr(typing, "no_type_check_decorator", raising=False)
    for name in (
        "metaflow.runner.click_api",
        "metaflow._vendor.typeguard",
        "metaflow._vendor.typing_extensions",
    ):
        monkeypatch.delitem(sys.modules, name, raising=False)

    module = importlib.import_module("metaflow.runner.click_api")

    assert hasattr(module, "MetaflowAPI")
