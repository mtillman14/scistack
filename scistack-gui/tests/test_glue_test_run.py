"""
"Test glue": run the glue that feeds a function node, in the GUI server,
with the consumer replaced by scidb's GlueProbe.

Why (2026-12-10): Python glue feeding a MATLAB function runs inside MATLAB's
embedded Python, where the GUI's debugger is not attached, so a breakpoint in
the glue never stopped. The glue test runs the same glue on the same input in
this process, where it is. See docs/claude/free-code-glue-nodes.md,
"Testing glue on its own".

These tests pin, on a real database and a stored canvas
(RawSignal -> glue -> consumer -> output):

* a Python consumer's glue runs per location, as a Python run applies it;
* a MATLAB consumer's glue runs per location too, as a MATLAB run applies
  it since 2026-12-12, and the consumer is never looked up in the Python
  registry;
* already-computed outputs do not skip the glue;
* nothing is written: no records, no run row, no dispatch wiring;
* run_done carries the report in the Try popup's shape;
* start_run keeps a glue test in Python for a MATLAB consumer.
"""

from __future__ import annotations

import types

import pytest

from scistack_gui.runtime.db import get_db
from scistack_gui.services import run_service

#: What the glue was handed, per call: its type name and length.
SEEN: list[tuple[str, int]] = []


def glue_peek(table):
    SEEN.append((type(table).__name__, len(table)))
    return table


def total(signal):
    return float(sum(signal))


GLUE = "var__glue_peek__ab12cd34"  # the GUI's glue spelling (var__ prefix)


def _place(client, node_id, node_type, label):
    r = client.put(
        f"/api/layout/{node_id}",
        json={"x": 0, "y": 0, "node_type": node_type, "label": label, "pipeline_id": "main"},
    )
    assert r.status_code == 200, r.text


def _edge(client, edge_id, source, target, handle=None):
    body = {"source": source, "target": target}
    if handle:
        body["target_handle"] = handle
    r = client.put(f"/api/edges/{edge_id}", json=body)
    assert r.status_code == 200, r.text


def _canvas(client, consumer: str, node_id: str) -> str:
    """RawSignal -> glue_peek -> <consumer> -> GlueTested, stored."""
    _place(client, GLUE, "glueNode", "glue_peek")
    _place(client, node_id, "functionNode", consumer)
    _place(client, "mv_out", "variableNode", "GlueTested")
    _edge(client, "t1", "var__RawSignal", GLUE, "in__table")
    _edge(client, "t2", GLUE, node_id, "in__signal")
    _edge(client, "t3", node_id, "mv_out")
    return node_id


@pytest.fixture
def registered(client):
    from scistack_gui.project import registry

    mod = types.ModuleType("glue_test_pipeline")
    for name, obj in {"glue_peek": glue_peek, "total": total}.items():
        obj.__module__ = mod.__name__
        setattr(mod, name, obj)
    registry.register_module(mod)
    SEEN.clear()
    yield
    SEEN.clear()


@pytest.fixture
def matlab_total(registered):
    """``total_m(signal)``: a MATLAB function, known only to matlab_registry."""
    from scistack_gui.matlab import registry as matlab_registry
    from scistack_gui.matlab.parser import MatlabFunctionInfo

    before = dict(matlab_registry._matlab_functions)
    matlab_registry._matlab_functions["total_m"] = MatlabFunctionInfo(
        name="total_m",
        file_path=None,
        params=["signal"],
        source_hash="0" * 64,
        n_outputs=1,
        output_names=["out"],
    )
    yield "total_m"
    matlab_registry._matlab_functions.clear()
    matlab_registry._matlab_functions.update(before)


def _counts(db) -> dict:
    q = db._duck.fetchall
    return {
        "records": q("SELECT COUNT(*) FROM _record")[0][0],
        "runs": q("SELECT COUNT(*) FROM _run")[0][0],
    }


def _glue_test(monkeypatch, fn_name, node_id) -> dict:
    """Run a glue test through the run thread; return its run_done."""
    emitted: list[dict] = []
    monkeypatch.setattr(run_service, "push_message", emitted.append)
    monkeypatch.setattr(run_service, "enter_project_root", lambda: None)
    run_service._run_in_thread(
        "glue-test-1",
        fn_name,
        [],
        get_db(),
        node_id=node_id,
        run_options={"glue_test": True},
    )
    (done,) = [m for m in emitted if m.get("type") == "run_done"]
    return done


class TestGlueTestRun:
    def test_python_consumer_glue_runs_per_location(self, client, registered, monkeypatch):
        node = _canvas(client, "total", "mf_total")
        done = _glue_test(monkeypatch, "total", node)

        assert done["success"] is True, done
        assert len(SEEN) == 4, SEEN  # 2 subjects x 2 sessions, one call each
        (report,) = done["try_results"]
        assert report["total_rows"] == 4
        assert set(report["rows"][0]["outputs"]) == {"signal"}
        assert report["function_name"].startswith("glue into total")

    def test_matlab_consumer_glue_runs_per_location(
        self, client, matlab_total, monkeypatch
    ):
        # Before 2026-12-12 a MATLAB run handed Python glue the whole table,
        # once, and so did this test: SEEN was [("DataFrame", 4)].
        node = _canvas(client, matlab_total, "mf_total_m")
        done = _glue_test(monkeypatch, matlab_total, node)

        assert done["success"] is True, done
        assert len(SEEN) == 4, SEEN  # 2 subjects x 2 sessions, one call each
        assert done["try_results"][0]["total_rows"] == 4

    def test_writes_nothing_and_ignores_skip_computed(self, client, registered, monkeypatch):
        node = _canvas(client, "total", "mf_total")
        db = get_db()
        before = _counts(db)
        wirings_before = db._duck.fetchall("SELECT COUNT(*) FROM _node_wiring")[0][0]

        _glue_test(monkeypatch, "total", node)
        _glue_test(monkeypatch, "total", node)  # a second test still runs the glue

        assert len(SEEN) == 8
        assert _counts(db) == before
        assert db._duck.fetchall("SELECT COUNT(*) FROM _node_wiring")[0][0] == wirings_before


class TestRouting:
    def test_the_flag_has_one_reader(self):
        assert run_service.is_glue_test({"glue_test": True}) is True
        assert run_service.is_glue_test({"try": True}) is False
        assert run_service.is_glue_test(None) is False

    def test_start_run_keeps_a_matlab_consumer_in_python(
        self, client, matlab_total, monkeypatch
    ):
        started: list = []
        monkeypatch.setattr(
            run_service, "_start_run_thread", lambda run_id, *a, **k: started.append(run_id)
        )
        req = run_service.RunRequest(
            function_name=matlab_total,
            node_id=_canvas(client, matlab_total, "mf_total_m"),
            run_options={"glue_test": True},
        )
        result = run_service.start_run(get_db(), req, transport="rpc")

        assert "host_execution_required" not in result, result
        assert started == [result["run_id"]]
