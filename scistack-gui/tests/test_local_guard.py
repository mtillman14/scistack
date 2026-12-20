"""The local API refuses requests a foreign web page could forge.

Before 2026-12-20 any page the user visited could POST ``text/plain`` to
``http://localhost:8765/api/run`` (a "simple" request, no CORS preflight)
and handlers.py would ``json.loads`` the body anyway: start a run, change
project paths, delete variants. local_guard checks Host, Origin and
Content-Type before any route runs.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from scistack_gui.app import create_app
from scistack_gui.local_guard import LocalOnlyMiddleware


def _guarded_app() -> FastAPI:
    app = FastAPI()

    @app.post("/api/act")
    async def act():
        return {"acted": True}

    @app.get("/api/read")
    def read():
        return {"ok": True}

    @app.websocket("/ws")
    async def ws(websocket: WebSocket):
        await websocket.accept()
        await websocket.send_text("hi")
        await websocket.close()

    app.add_middleware(LocalOnlyMiddleware)
    return app


@pytest.fixture
def client():
    with TestClient(_guarded_app(), base_url="http://localhost:8765") as c:
        yield c


def test_own_page_json_post_passes(client):
    r = client.post("/api/act", json={"x": 1},
                    headers={"Origin": "http://localhost:8765"})
    assert r.status_code == 200, r.text


def test_script_without_origin_passes(client):
    assert client.post("/api/act", json={}).status_code == 200
    assert client.get("/api/read").status_code == 200


def test_vite_dev_origin_passes(client):
    r = client.post("/api/act", json={}, headers={"Origin": "http://localhost:5173"})
    assert r.status_code == 200


def test_cross_site_text_plain_post_is_refused(client, caplog):
    r = client.post(
        "/api/act",
        content=b'{"x": 1}',
        headers={"Content-Type": "text/plain", "Origin": "https://evil.example"},
    )
    assert r.status_code == 403
    assert "[local_guard] refused POST /api/act" in caplog.text


def test_text_plain_body_is_refused_even_without_origin(client):
    r = client.post("/api/act", content=b"{}", headers={"Content-Type": "text/plain"})
    assert r.status_code == 403
    assert "content-type" in r.json()["detail"]


def test_foreign_origin_with_json_is_refused(client):
    r = client.post("/api/act", json={}, headers={"Origin": "https://evil.example"})
    assert r.status_code == 403
    # A GET from a foreign page is refused too: no reading the API cross-site.
    r = client.get("/api/read", headers={"Origin": "https://evil.example"})
    assert r.status_code == 403


def test_null_origin_is_refused(client):
    # Sandboxed iframes and some redirects send "Origin: null".
    r = client.post("/api/act", json={}, headers={"Origin": "null"})
    assert r.status_code == 403


def test_rebound_host_is_refused():
    # DNS rebinding: the attacker's hostname resolves to 127.0.0.1, and the
    # browser treats it as same-origin, but Host still carries the name.
    with TestClient(_guarded_app(), base_url="http://attacker.example:8765") as c:
        assert c.get("/api/read").status_code == 403


def test_ipv6_loopback_host_passes():
    with TestClient(_guarded_app(), base_url="http://[::1]:8765") as c:
        assert c.get("/api/read").status_code == 200


def test_websocket_from_foreign_origin_is_refused(client):
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/ws", headers={"Origin": "https://evil.example"}):
            pass


def test_websocket_from_own_page_passes(client):
    # TestClient's handshake sends Host "testserver" whatever base_url says;
    # a browser on the GUI page sends the page's host.
    headers = {"Origin": "http://localhost:8765", "Host": "localhost:8765"}
    with client.websocket_connect("/ws", headers=headers) as ws:
        assert ws.receive_text() == "hi"


def test_create_app_installs_the_guard():
    # Runs before routing: a forged POST to /api/run is refused without a
    # database or a run ever being touched.
    with TestClient(create_app()) as c:
        r = c.post(
            "/api/run",
            content=b'{"function_name": "f"}',
            headers={"Content-Type": "text/plain", "Origin": "https://evil.example"},
        )
        assert r.status_code == 403
        # The guard lets ordinary requests through to routing.
        assert c.get("/api/definitely-not-a-route").status_code != 403
