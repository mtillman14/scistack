"""``Handler.shares_reads``: the call runs inside scidb's
``current_record_snapshot`` (.claude/plan-canvas-refresh-speed.md, Stage 3b).

The flag may only make a call cheaper, never change its answer.
"""

import dataclasses
import inspect

import pytest

from sciduckdb import statement_tally
from scidb.provenance import query as pq
from scistack_gui.api.run import RUN_HANDLERS
from scistack_gui.api.schema import SCHEMA_HANDLERS
from scistack_gui.api.scopes import SCOPE_HANDLERS

HANDLERS = {h.name: h for h in (*RUN_HANDLERS, *SCHEMA_HANDLERS, *SCOPE_HANDLERS)}
#: One request per flagged read. The MATLAB script names a fresh run each
#: time, so it is checked by the flag test only.
REQUESTS = {
    "get_schema_level": {"function_name": "bandpass_filter", "node_id": None, "stated": None},
    "run_report": {"part": "list", "function_name": "bandpass_filter"},
    "data_view": {"part": "view"},
    "get_pipeline_plan": {"pipeline_id": "main"},
}


def test_the_flagged_handlers():
    flagged = {n for n, h in HANDLERS.items() if h.shares_reads}
    assert flagged == {*REQUESTS, "generate_matlab_pipeline_command"}
    # The snapshot must not outlive the open file (node_location_service
    # opens its own inside its connection).
    assert all(HANDLERS[n].holds_db_lock and HANDLERS[n].needs_db for n in flagged)


@pytest.mark.parametrize("name", sorted(REQUESTS))
def test_the_answer_is_the_same_and_costs_no_more(populated_db, name):
    shared = HANDLERS[name]
    alone = dataclasses.replace(shared, shares_reads=False)

    def ask(h):
        with statement_tally(name) as tally:
            result = h.invoke(h.parse(REQUESTS[name]), populated_db, transport="rpc")
        return result, tally.count

    ask(alone)  # first call: tables, caches
    expected, n_alone = ask(alone)
    got, n_shared = ask(shared)
    assert got == expected
    assert n_shared <= n_alone
    assert pq._SNAPSHOT.get() is None, "closed after the call"


def test_a_run_done_that_promises_a_refresh_sends_one():
    """``refresh_follows`` makes the extension drop its own refresh, so the
    promise must be kept in the same function (matlabRunTracker.ts)."""
    from scistack_gui.matlab import run_watch
    from scistack_gui.services import run_service

    promised = 0
    for module in (run_service, run_watch):
        for _name, fn in inspect.getmembers(module, inspect.isfunction):
            if fn.__module__ != module.__name__:
                continue
            src = inspect.getsource(fn)
            sent = src.find('"refresh_follows": True')
            if sent >= 0:
                promised += 1
                assert "notify_records_changed()" in src[sent:], fn.__qualname__
    assert promised == 5
