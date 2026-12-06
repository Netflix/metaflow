"""Regression test for Metaflow issue #3482."""

import os
import tempfile
from unittest.mock import MagicMock

from metaflow.package import MetaflowPackage
from metaflow.packaging_sys.tar_backend import TarPackagingBackend


def test_metaflow_package_make_calls_create_once():
    """Verify _make() creates the archive only once."""
    pkg = object.__new__(MetaflowPackage)
    pkg._backend = TarPackagingBackend
    pkg._mfcontent = MagicMock()
    pkg._mfcontent.contents.return_value = [
        (b"info content", "INFO"),
        (b"config content", "CONFIG"),
    ]
    pkg._cached_user_members = []

    with tempfile.NamedTemporaryFile(mode="w", suffix=".py", delete=False) as f:
        f.write('print("hello")')
        temp_file = f.name

    original_init = TarPackagingBackend.__init__
    call_count = 0

    def tracking_init(self):
        nonlocal call_count
        original_init(self)
        original_create = self.create

        def counting_create():
            nonlocal call_count
            call_count += 1
            return original_create()

        self.create = counting_create

    try:
        pkg._cached_user_members = [(temp_file, "user/code.py")]
        TarPackagingBackend.__init__ = tracking_init

        blob = pkg._make()

        assert call_count == 1, (
            f"create() called {call_count} times, expected 1"
        )
        assert blob is not None
        assert len(blob) > 0
    finally:
        TarPackagingBackend.__init__ = original_init
        os.unlink(temp_file)
