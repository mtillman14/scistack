"""An error says its reason, in the browser too (GUI run-through 2026-12-24)."""

import pytest
from fastapi.testclient import TestClient

from scistack_gui.app import create_app
from scistack_gui.project import registry


def test_an_unexpected_error_reaches_the_browser_with_its_text(caplog):
    """The submodule Run dialog said only "500 Internal Server Error"."""
    app = create_app()

    @app.get("/api/boom")
    def boom():
        raise AttributeError("'float' object has no attribute 'get'")

    app.router.routes.insert(0, app.router.routes.pop())  # before the page's catch-all
    resp = TestClient(app, raise_server_exceptions=False, base_url="http://127.0.0.1").get("/api/boom")
    assert resp.status_code == 500
    assert resp.json()["detail"] == "AttributeError: 'float' object has no attribute 'get'"
    assert "request failed" in caplog.text


def test_a_missing_function_names_the_file_that_did_not_load(monkeypatch):
    """It asked about --module; the file had been skipped, and only the log
    said so."""
    monkeypatch.setattr(
        registry, "all_load_errors", lambda: [{"source": "plots.py", "error": "top-level call"}]
    )
    with pytest.raises(KeyError, match="plots.py: top-level call"):
        registry.get_function("no_such_function_here")
    monkeypatch.setattr(registry, "all_load_errors", lambda: [])
    with pytest.raises(KeyError, match="--module"):
        registry.get_function("no_such_function_here")
