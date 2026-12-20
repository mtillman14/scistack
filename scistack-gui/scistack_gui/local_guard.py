"""Keep the GUI's local API to its own page.

The browser GUI binds ``localhost`` with no token, so without this any web
page the user visits could POST to it (start a run, change project paths,
delete variants), and a DNS-rebinding page could read from it. This module
is the one owner of "may this request reach the API?":

* **Host** must name the loopback interface. A rebinding page reaches us
  under its own hostname, so its Host header gives it away.
* **Origin**, when present, must be one of ours: the server's own origin
  (same host and port as Host) or the Vite dev server. Browsers always send
  Origin on cross-site POSTs and WebSocket handshakes; scripts and tests
  send none and are let through.
* A state-changing request with a **body** must say
  ``Content-Type: application/json``. A cross-site ``text/plain`` POST is a
  "simple" request that skips the CORS preflight; requiring JSON forces one.

The VS Code extension talks JSON-RPC over stdio and never reaches this.
"""

from __future__ import annotations

import json
import logging
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

# Hostnames that reach the loopback interface. "testserver" is the Host
# Starlette's TestClient sends; no browser can be steered to it by a remote
# page (it would need the user's own resolver to map it to 127.0.0.1).
ALLOWED_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "testserver"})

# Origins allowed besides the server's own. The Vite dev server proxies
# /api and /ws to the backend during frontend development. CORSMiddleware in
# app.py reads the same tuple.
DEV_ORIGINS = ("http://localhost:5173",)

_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


def _hostname(host_header: str) -> str:
    """``localhost:8765`` -> ``localhost``; ``[::1]:8765`` -> ``::1``."""
    return (urlsplit(f"//{host_header}").hostname or "").lower()


def refusal(scope: dict) -> str | None:
    """Why *scope* may not reach the API, or None when it may.

    Pure: reads only the ASGI scope, so tests can call it directly.
    """
    headers = {k.decode("latin-1").lower(): v.decode("latin-1")
               for k, v in scope.get("headers", [])}
    host = headers.get("host", "")
    if _hostname(host) not in ALLOWED_HOSTS:
        return f"host {host!r} is not localhost"

    origin = headers.get("origin")
    if origin is not None:
        # The page's own origin. A WebSocket from that page carries the
        # page's http origin too, so one check covers both scope types.
        own = {f"http://{host}", f"https://{host}"}
        if origin not in own and origin not in DEV_ORIGINS:
            return f"origin {origin!r} is not this GUI"

    if scope["type"] == "http" and scope.get("method", "GET") not in _SAFE_METHODS:
        has_body = (
            headers.get("content-length", "0") not in ("", "0")
            or "transfer-encoding" in headers
        )
        if has_body:
            ctype = headers.get("content-type", "").split(";")[0].strip().lower()
            if ctype != "application/json":
                return f"content-type {ctype or '(none)'!r} is not application/json"
    return None


class LocalOnlyMiddleware:
    """ASGI middleware applying :func:`refusal` to HTTP and WebSocket scopes."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        reason = refusal(scope)
        if reason is None:
            await self.app(scope, receive, send)
            return
        logger.warning(
            "[local_guard] refused %s %s: %s",
            scope.get("method", "WS"), scope.get("path"), reason,
        )
        if scope["type"] == "websocket":
            # Close before accept: the handshake fails with a 403.
            await send({"type": "websocket.close", "code": 1008})
            return
        body = json.dumps({"detail": f"Forbidden: {reason}"}).encode()
        await send({
            "type": "http.response.start",
            "status": 403,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(len(body)).encode()),
            ],
        })
        await send({"type": "http.response.body", "body": body})
