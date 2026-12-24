import builtins
from concurrent.futures import Future
import tempfile

import pytest

from metaflow.plugins.datastores import azure_storage as azure_storage_mod
from metaflow.plugins.datastores import gs_storage as gs_storage_mod
from metaflow.plugins.datastores.azure_storage import AzureStorage
from metaflow.plugins.datastores.gs_storage import GSStorage
from metaflow.plugins.pypi import conda_environment as conda_environment_module
from metaflow.plugins.pypi.conda_environment import _DOWNLOAD_TIMEOUT, LazyOpen


class _FakeResponse:
    def __init__(self, chunks, error=None, stream_error=None):
        self._chunks = chunks
        self._error = error
        self._stream_error = stream_error
        self.closed = False

    def raise_for_status(self):
        if self._error is not None:
            raise self._error

    def iter_content(self, chunk_size=1):
        for chunk in self._chunks:
            yield chunk
        if self._stream_error is not None:
            raise self._stream_error

    def close(self):
        self.closed = True


class _FakeRequests:
    def __init__(self, response):
        self._response = response
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        return self._response


def test_download_passes_timeout_and_stream(monkeypatch, tmp_path):
    monkeypatch.setattr(conda_environment_module, "ARTIFACT_LOCALROOT", str(tmp_path))
    instances = _record_spooled_tempfiles(monkeypatch)
    fake_response = _FakeResponse([b"hello"])
    fake_requests = _FakeRequests(fake_response)
    lazy = LazyOpen(None, "rb", url="https://example.com/pkg.conda")
    lazy.requests = fake_requests

    assert lazy.read() == b"hello"
    assert fake_response.closed
    lazy.close()

    assert len(instances) == 1
    assert instances[0].init_kwargs.get("dir") == str(tmp_path)
    assert instances[0].init_kwargs.get("prefix") == "metaflow.conda.download."
    assert len(fake_requests.calls) == 1
    url, kwargs = fake_requests.calls[0]
    assert url == "https://example.com/pkg.conda"
    assert kwargs.get("stream") is True
    assert kwargs["timeout"] == _DOWNLOAD_TIMEOUT
    assert isinstance(kwargs["timeout"], tuple) and len(kwargs["timeout"]) == 2
    assert all(isinstance(t, (int, float)) and t > 0 for t in kwargs["timeout"])


def test_download_streams_chunks_and_supports_seek_tell():
    chunks = [b"abc", b"", b"defgh", b"ij"]
    fake_requests = _FakeRequests(_FakeResponse(chunks))
    lazy = LazyOpen(None, "rb", url="https://example.com/pkg.conda")
    lazy.requests = fake_requests

    assert lazy.read() == b"abcdefghij"
    assert lazy.tell() == 10

    assert lazy.seek(0) == 0
    assert lazy.tell() == 0
    assert lazy.read(4) == b"abcd"
    assert lazy.tell() == 4
    assert lazy.read() == b"efghij"
    lazy.close()


def _record_spooled_tempfiles(monkeypatch):
    instances = []
    base_cls = tempfile.SpooledTemporaryFile

    class _Recorder(base_cls):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.init_kwargs = kwargs
            instances.append(self)

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", _Recorder)
    return instances


def test_download_propagates_http_error(monkeypatch):
    class _HttpError(Exception):
        pass

    instances = _record_spooled_tempfiles(monkeypatch)
    fake_response = _FakeResponse([], error=_HttpError("404"))
    fake_requests = _FakeRequests(fake_response)
    lazy = LazyOpen(None, "rb", url="https://example.com/missing.conda")
    lazy.requests = fake_requests

    with pytest.raises(_HttpError):
        lazy.read()
    assert instances == []
    assert fake_response.closed


def test_download_closes_response_on_stream_error(monkeypatch):
    class _StreamError(Exception):
        pass

    instances = _record_spooled_tempfiles(monkeypatch)
    fake_response = _FakeResponse([b"part"], stream_error=_StreamError("reset"))
    fake_requests = _FakeRequests(fake_response)
    lazy = LazyOpen(None, "rb", url="https://example.com/pkg.conda")
    lazy.requests = fake_requests

    with pytest.raises(_StreamError):
        lazy.read()
    assert len(instances) == 1
    assert instances[0].closed is True
    assert fake_response.closed


def test_local_file_wins_over_url(tmp_path):
    local_file = tmp_path / "pkg.conda"
    local_file.write_bytes(b"local-bytes")

    fake_requests = _FakeRequests(_FakeResponse([b"remote-bytes"]))
    lazy = LazyOpen(str(local_file), "rb", url="https://example.com/pkg.conda")
    lazy.requests = fake_requests

    assert lazy.read() == b"local-bytes"
    assert fake_requests.calls == []
    lazy.close()


def test_close_and_git_url_error():
    fake_requests = _FakeRequests(_FakeResponse([b"data"]))
    lazy = LazyOpen(None, "rb", url="https://example.com/pkg.conda")
    lazy.requests = fake_requests

    assert lazy.read() == b"data"
    assert not lazy._file.closed
    lazy.close()
    assert lazy._file.closed

    vcs_lazy = LazyOpen(None, "rb", url="git+https://example.com/repo.git")
    with pytest.raises(ValueError):
        vcs_lazy.read()


@pytest.mark.parametrize(
    "storage_cls,storage_mod",
    [(GSStorage, gs_storage_mod), (AzureStorage, azure_storage_mod)],
)
def test_save_bytes_closes_lazy_open_before_staging(
    monkeypatch, tmp_path, storage_cls, storage_mod
):
    monkeypatch.setattr(conda_environment_module, "ARTIFACT_LOCALROOT", str(tmp_path))
    monkeypatch.setattr(storage_mod, "ARTIFACT_LOCALROOT", str(tmp_path))
    instances = _record_spooled_tempfiles(monkeypatch)

    payload = b"x" * (1024 * 1024 + 1024)
    lazy = LazyOpen(None, "rb", url="https://example.com/big.conda")
    lazy.requests = _FakeRequests(_FakeResponse([payload]))

    spool_closed_before_stage = []
    real_open = builtins.open

    def tracking_open(file, mode="r", *args, **kwargs):
        if mode == "wb" and str(file).startswith(str(tmp_path)):
            spool_closed_before_stage.append(lazy._file.closed)
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", tracking_open)

    class _DummyExecutor:
        def submit(self, fn, *args, **kwargs):
            fut = Future()
            fut.set_result(None)
            return fut

    class _DummyRootClient:
        save_bytes_single = staticmethod(lambda *a, **kw: None)

    storage = object.__new__(storage_cls)
    storage._executor = _DummyExecutor()
    storage._root_client = _DummyRootClient()

    storage.save_bytes([("pkg/big.conda", lazy)], overwrite=True, len_hint=1)

    assert len(instances) == 1
    assert instances[0].init_kwargs.get("dir") == str(tmp_path)
    assert instances[0].closed is True
    assert spool_closed_before_stage == [True]
