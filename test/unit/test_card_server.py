"""Unit and HTTP handler tests for `metaflow.plugins.cards.card_server`."""

import gc
import http.client
from io import BytesIO
import json
import threading
from types import SimpleNamespace
import warnings

import pytest

from metaflow.plugins.cards import card_server
from metaflow.plugins.cards.card_server import CardViewerRoutes, ThreadingHTTPServer


class _FakeCard:
    def __init__(self, html="<html>ok</html>", data=None):
        self._html = html
        self._data = data

    def get(self):
        return self._html

    def get_data(self):
        return self._data


class _FakeTask:
    def __init__(self, finished=True, successful=True):
        self.finished = finished
        self.successful = successful


def _make_handler(mocker, path, run_object=None):
    handler = CardViewerRoutes.__new__(CardViewerRoutes)
    handler.path = path
    handler.wfile = BytesIO()
    handler.send_response = mocker.Mock()
    handler.send_header = mocker.Mock()
    handler.end_headers = mocker.Mock()
    handler.log_message = mocker.Mock()
    handler.card_options = SimpleNamespace(
        flow_datastore=object(),
        run_object=run_object,
        only_running=False,
        max_cards=20,
        poll_interval=5,
        flow_name="TestFlow",
        refresh_run=lambda: False,
    )
    return handler


def _parse_json_body(handler):
    return json.loads(handler.wfile.getvalue().decode("utf-8"))


@pytest.mark.parametrize("method_name", ["get_card", "get_data"])
def test_missing_card_returns_json_404(mocker, method_name):
    mocker.patch("metaflow.plugins.cards.card_server.cards_for_task", return_value=[])
    handler = _make_handler(mocker, "/card/TestFlow/1/start/1/missing")

    getattr(handler, method_name)(None)

    handler.send_response.assert_called_once_with(404)
    handler.send_header.assert_called_once_with("Content-type", "application/json")
    assert _parse_json_body(handler) == {"status": "Card Not Found"}


@pytest.mark.parametrize(
    "path",
    [
        "/card",
        "/card/TestFlow/1",
        "/card/TestFlow/1/start/1/hash/extra",
        "/card//1/start/1/hash",
        "/data",
        "/data/TestFlow/1/start",
        "/data/TestFlow/1/start/1/hash/extra",
        "/data/TestFlow//start/1/hash",
    ],
    ids=[
        "card-no-segments",
        "card-too-few",
        "card-too-many",
        "card-empty-segment",
        "data-no-segments",
        "data-too-few",
        "data-too-many",
        "data-empty-segment",
    ],
)
def test_malformed_paths_return_json_400_without_lookup(mocker, path):
    mock_lookup = mocker.patch("metaflow.plugins.cards.card_server.cards_for_task")
    handler = _make_handler(mocker, path)

    handler.do_GET()

    mock_lookup.assert_not_called()
    handler.send_response.assert_called_once_with(400)
    handler.send_header.assert_called_once_with("Content-type", "application/json")
    assert _parse_json_body(handler) == {"status": "Invalid Request"}


@pytest.mark.parametrize(
    "path",
    [
        "/card/TestFlow/1/start/1/abc123?embed=true",
        "//card/TestFlow/1/start/1/abc123?embed=true",
    ],
    ids=["standard-query", "double-leading-slash"],
)
def test_get_card_returns_html_and_handles_edge_paths(mocker, path):
    mock_lookup = mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        return_value=[_FakeCard(html="<html>card-body</html>")],
    )
    handler = _make_handler(mocker, path)

    handler.do_GET()

    mock_lookup.assert_called_once_with(
        handler.card_options.flow_datastore,
        "TestFlow/1/start/1",
        card_hash="abc123",
    )
    handler.send_response.assert_called_once_with(200)
    handler.send_header.assert_called_once_with("Content-type", "text/html")
    assert handler.wfile.getvalue() == b"<html>card-body</html>"


def test_get_data_returns_payload_and_handles_missing_task(mocker):
    fake_card = _FakeCard(data={"reload_token": "final", "data": {"n": 1}})
    mocker.patch(
        "metaflow.plugins.cards.card_server.cards_for_task",
        return_value=[fake_card],
    )
    run_obj = {"start": {"1": _FakeTask(finished=True, successful=True)}}
    handler = _make_handler(
        mocker, "/data/TestFlow/1/start/1/abc123", run_object=run_obj
    )

    handler.do_GET()

    handler.send_response.assert_called_once_with(200)
    assert _parse_json_body(handler) == {
        "status": "ok",
        "payload": {"reload_token": "final", "data": {"n": 1}},
        "is_complete": True,
    }

    missing_task_handler = _make_handler(
        mocker, "/data/TestFlow/1/start/1/abc123", run_object=None
    )
    missing_task_handler.do_GET()
    missing_task_handler.send_response.assert_called_once_with(404)
    assert _parse_json_body(missing_task_handler) == {
        "status": "Task Not Found",
        "is_complete": False,
    }


def test_viewer_html_closes_file_without_resource_warning(
    mocker, monkeypatch, tmp_path
):
    viewer = tmp_path / "viewer.html"
    viewer.write_text("<html>viewer-ok — café</html>", encoding="utf-8")
    monkeypatch.setattr(card_server, "VIEWER_PATH", str(viewer))

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        assert card_server._read_viewer_html() == "<html>viewer-ok — café</html>"
        handler = _make_handler(mocker, "/")
        handler.do_GET()
        gc.collect()

    resource_warnings = [w for w in caught if issubclass(w.category, ResourceWarning)]
    assert resource_warnings == []
    handler.send_response.assert_called_once_with(200)
    handler.send_header.assert_called_once_with("Content-type", "text/html")
    assert handler.wfile.getvalue().decode("utf-8") == "<html>viewer-ok — café</html>"


def test_live_http_server_routes_and_error_responses(monkeypatch, tmp_path):
    viewer = tmp_path / "viewer.html"
    viewer.write_text("<html>index</html>", encoding="utf-8")
    monkeypatch.setattr(card_server, "VIEWER_PATH", str(viewer))

    fake_cards = {
        ("TestFlow/1/start/1", "h1"): [_FakeCard(html="<p>hi</p>", data={"k": 1})]
    }
    monkeypatch.setattr(
        card_server,
        "cards_for_task",
        lambda ds, ps, card_hash=None, **kw: fake_cards.get((ps, card_hash), []),
    )
    monkeypatch.setattr(
        CardViewerRoutes,
        "card_options",
        SimpleNamespace(
            flow_datastore=object(),
            run_object={"start": {"1": _FakeTask(finished=True, successful=True)}},
            only_running=False,
            max_cards=20,
            poll_interval=5,
            flow_name="TestFlow",
            refresh_run=lambda: False,
        ),
    )
    monkeypatch.setattr(CardViewerRoutes, "log_request", lambda *a, **kw: None)
    monkeypatch.setattr(CardViewerRoutes, "log_message", lambda *a, **kw: None)

    server = ThreadingHTTPServer(("127.0.0.1", 0), CardViewerRoutes)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request("GET", "/")
            r_home = conn.getresponse()
            assert (r_home.status, r_home.read()) == (200, b"<html>index</html>")

            conn.request("GET", "/card/TestFlow/1/start/1/h1?embed=true")
            r_card = conn.getresponse()
            assert (r_card.status, r_card.read()) == (200, b"<p>hi</p>")

            conn.request("GET", "/card/TestFlow/1/start/1/missing")
            r_missing = conn.getresponse()
            assert r_missing.status == 404
            assert json.loads(r_missing.read().decode("utf-8")) == {
                "status": "Card Not Found"
            }

            conn.request("GET", "/card/bad/url")
            r_bad_card = conn.getresponse()
            assert r_bad_card.status == 400
            assert json.loads(r_bad_card.read().decode("utf-8")) == {
                "status": "Invalid Request"
            }

            conn.request("GET", "/data/TestFlow/1/start/1/h1")
            r_data = conn.getresponse()
            assert r_data.status == 200
            assert json.loads(r_data.read().decode("utf-8"))["payload"] == {"k": 1}

            conn.request("GET", "/data/bad")
            r_bad_data = conn.getresponse()
            assert r_bad_data.status == 400
            assert json.loads(r_bad_data.read().decode("utf-8")) == {
                "status": "Invalid Request"
            }
        finally:
            conn.close()
    finally:
        server.shutdown()
        server.server_close()
