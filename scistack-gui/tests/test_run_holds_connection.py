"""A run keeps the DuckDB connection open for its whole life, whichever
request started it.

The JSON-RPC server (the VS Code extension) closes the connection when the
request that started a run returns, while the run goes on in its own thread.
Until 2026-12-16 only ``start_run`` held the connection across that gap;
``start_pipeline_run`` did not, so Show and whole-canvas runs died with
"Connection already closed!" whenever the request finished first.

Each test makes that order certain instead of likely: the run thread waits
until the request has returned before it touches the database.
"""

import logging
import threading

import pytest
from tests.conftest import bandpass_filter
from tests.run_wait import wait_for_runs

from scistack_gui import server
from scistack_gui.project import registry
from scistack_gui.runtime import db as db_mod
from scistack_gui.services import run_service

RUNS = {
    "start_run": {"function_name": "bandpass_filter"},
    "start_pipeline_run": {"pipeline_id": "main", "mode": "all", "skip_computed": False},
}


@pytest.fixture
def rpc(populated_db, per_request_policy, monkeypatch):
    """``call(method, params) -> (response, run messages)`` through the real
    RPC handler, with the run held back until the request has returned."""
    registry._functions["bandpass_filter"] = bandpass_filter
    sent: list[dict] = []
    pushed: list[dict] = []
    request_returned = threading.Event()
    monkeypatch.setattr(server, "_send", sent.append)
    monkeypatch.setattr(run_service, "push_message", pushed.append)
    real_enter = run_service.enter_project_root

    def enter_after_the_request():
        assert request_returned.wait(30), "the request never returned"
        return real_enter()

    monkeypatch.setattr(run_service, "enter_project_root", enter_after_the_request)

    def call(method, params):
        server._handle_request({"id": 1, "method": method, "params": params})
        request_returned.set()
        wait_for_runs()
        (response,) = [m for m in sent if m.get("id") == 1]
        return response, pushed

    # The server starts each request with the connection closed.
    db_mod._db_open = True
    db_mod.close_initial_connection()
    yield call
    request_returned.set()
    wait_for_runs()
    if not db_mod._db_open:
        populated_db.reopen()
        db_mod._db_open = True


@pytest.mark.parametrize("method", RUNS)
def test_a_run_outlives_the_request_that_started_it(rpc, method, caplog):
    with caplog.at_level(logging.INFO, logger=run_service.logger.name):
        response, pushed = rpc(method, {**RUNS[method], "run_id": "held"})

    assert "error" not in response, response
    (done,) = [m for m in pushed if m.get("type") == "run_done"]
    text = "".join(m.get("text", "") for m in pushed if m.get("type") == "run_output")
    assert done["success"] is True, text
    # The run really used the database, and let go of it at the end.
    assert "Connection already closed" not in text
    assert db_mod._db_refcount == 0
    assert db_mod._db_open is False
    lines = [r.getMessage() for r in caplog.records]
    assert any("held" in m and "released the DuckDB connection" in m for m in lines), lines


def test_a_run_whose_database_cannot_be_entered_lets_go(
    populated_db, per_request_policy, monkeypatch
):
    """The hold is released even when the target never runs; a leaked one
    would lock MATLAB out for the rest of the session."""
    monkeypatch.setattr(run_service, "push_message", lambda message: None)
    db_mod._db_open = True
    run_service._start_run_thread("broken", lambda: None, db=object())
    wait_for_runs()
    assert db_mod._db_refcount == 0
    assert db_mod._db_open is False
    populated_db.reopen()
    db_mod._db_open = True
