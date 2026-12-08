"""
"What will Run do?" has one owner (plan-duckdb-owned-state C4, G6).

scistack-debug.log 2026-12-07: Run on a MATLAB submodule showed the plan
dialog with zero steps. ``build_backend_pipeline`` asked only the Python
registry, dropped every MATLAB step with a WARN, and the dialog disabled
Run, so the MATLAB run path (which ``start_pipeline_run`` already routes to)
was never reached.

Now ``registry.resolve_function`` is the one place that names a function's
language, and ``execution_service.scope_steps`` / ``run_route`` feed the
plan, run routing, the MATLAB script and code export alike. These tests pin:

- an all-MATLAB scope gives a non-empty plan (and the API returns it);
- for a mixed scope the plan's runnable steps are the steps the run executes;
- a function in neither registry is listed with its reason, never dropped.
"""

from __future__ import annotations

import logging
import re

from scistack_gui.matlab import registry as matlab_registry
from scistack_gui.project import registry
from scistack_gui.runtime.db import get_db
from test_matlab_pipeline_execution import (
    _build_matlab_only_scope,
    _register_fake_matlab_fn,
)


def _add_python_step(client, pid: str) -> None:
    """bandpass_filter (a conftest Python function), wired in *pid*."""
    client.put("/api/layout/pv_in", json={
        "x": 0, "y": 40, "node_type": "variableNode", "label": "RawSignal", "pipeline_id": pid,
    })
    client.put("/api/layout/pf_a", json={
        "x": 10, "y": 40, "node_type": "functionNode", "label": "bandpass_filter", "pipeline_id": pid,
    })
    client.put("/api/layout/pv_out", json={
        "x": 20, "y": 40, "node_type": "variableNode", "label": "FilteredSignal", "pipeline_id": pid,
    })
    client.put("/api/edges/pe_in", json={
        "source": "pv_in", "target": "pf_a", "target_handle": "in__signal",
    })
    client.put("/api/edges/pe_out", json={"source": "pf_a", "target": "pv_out"})
    client.put("/api/layout/pc_low_hz", json={
        "x": 5, "y": 45, "node_type": "parameterNode", "label": "low_hz", "pipeline_id": pid,
    })
    client.put("/api/edges/pe_low_hz", json={
        "source": "pc_low_hz", "target": "pf_a", "target_handle": "in__low_hz",
    })
    client.put("/api/parameters/low_hz/pending/20")


def _add_missing_step(client, pid: str, name: str = "no_such_fn") -> None:
    client.put("/api/layout/mx_missing", json={
        "x": 40, "y": 0, "node_type": "functionNode", "label": name, "pipeline_id": pid,
    })


def _runnable(plan: list[dict]) -> list[str]:
    return sorted({e["step"] for e in plan if not e.get("skip_reason")})


class TestResolveFunction:
    def test_python_matlab_and_missing(self, client):
        _register_fake_matlab_fn("matlab_proc", ["signal"])
        try:
            assert registry.resolve_function("bandpass_filter").language == "python"
            assert callable(registry.resolve_function("bandpass_filter").fn)
            m = registry.resolve_function("matlab_proc")
            assert m.language == "matlab"
            assert m.fn.name == "matlab_proc"
            language, fn, reason = registry.resolve_function("no_such_fn")
            assert (language, fn) == (None, None)
            assert reason.startswith("not found in the Python or MATLAB registry")
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)

    def test_a_failed_file_named_after_the_function_is_the_reason(self, client):
        matlab_registry._load_errors.append(
            {"source": "/proj/matlab/broken_fn.m", "error": "parse error at line 3"}
        )
        try:
            reason = registry.resolve_function("broken_fn").reason
            assert reason == "load error in /proj/matlab/broken_fn.m: parse error at line 3"
            # Unrelated names get the generic reason plus a hint.
            other = registry.resolve_function("other_fn").reason
            assert "1 file(s) failed to load" in other
        finally:
            matlab_registry._load_errors.clear()


class TestPlanListsEveryStep:
    def test_an_all_matlab_scope_plans_its_steps(self, client, caplog):
        """The reported bug: a MATLAB submodule planned zero steps."""
        from scistack_gui.services.execution_service import plan_pipeline

        _register_fake_matlab_fn("matlab_proc", ["signal", "gain"])
        try:
            pid = client.post("/api/pipelines", json={"name": "matlab_only"}).json()["pipeline_id"]
            _build_matlab_only_scope(client, pid)
            with caplog.at_level(logging.INFO, logger="scistack_gui.services.execution_service"):
                plan = plan_pipeline(get_db(), pid)
            assert [(e["step"], e["language"]) for e in plan] == [("matlab_proc", "matlab")]
            assert not plan[0].get("skip_reason")
            assert _runnable(plan) == ["matlab_proc"]
            summary = [r.message for r in caplog.records if "] plan " in r.message]
            assert len(summary) == 1
            assert "route=matlab" in summary[0]
            assert "0 python, 1 matlab runnable; 0 skipped" in summary[0]

            # Through the endpoint the dialog calls.
            api = client.get(f"/api/pipelines/{pid}/plan").json()
            assert _runnable(api) == ["matlab_proc"]
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)

    def test_a_matlab_submodule_plans_from_its_parent(self, client):
        from scistack_gui.services.execution_service import plan_pipeline

        _register_fake_matlab_fn("matlab_proc", ["signal", "gain"])
        try:
            child = client.post("/api/pipelines", json={"name": "matlab_child"}).json()["pipeline_id"]
            _build_matlab_only_scope(client, child)
            parent = client.post("/api/pipelines", json={"name": "parent"}).json()["pipeline_id"]
            client.post(f"/api/pipelines/{parent}/uses", json={"child_pipeline_id": child})
            plan = plan_pipeline(get_db(), parent)
            assert [(e["step"], e["pipeline"], e["language"]) for e in plan] == [
                ("matlab_proc", "matlab_child", "matlab")
            ]
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)

    def test_mixed_scope_plan_equals_what_the_matlab_run_executes(self, client):
        """A mixed scope runs on the MATLAB route: the script holds the MATLAB
        steps only, and the plan says the Python step is skipped and why."""
        from scistack_gui.services.execution_service import (
            PYTHON_ON_MATLAB_ROUTE,
            plan_pipeline,
        )
        from scistack_gui.services.matlab_command_service import (
            generate_matlab_pipeline_command,
        )

        _register_fake_matlab_fn("matlab_proc", ["signal", "gain"])
        try:
            pid = client.post("/api/pipelines", json={"name": "mixed"}).json()["pipeline_id"]
            _build_matlab_only_scope(client, pid)
            _add_python_step(client, pid)

            plan = plan_pipeline(get_db(), pid)
            script = generate_matlab_pipeline_command(pid, get_db(), {"mode": "all"})
            executed = sorted(set(re.findall(r"scidb\.for_each\(@(\w+)", script["command"])))

            assert _runnable(plan) == executed == ["matlab_proc"]
            skipped = {e["step"]: e for e in plan if e.get("skip_reason")}
            assert skipped["bandpass_filter"]["language"] == "python"
            assert skipped["bandpass_filter"]["skip_reason"] == PYTHON_ON_MATLAB_ROUTE
            assert script["warnings"] == [f"'bandpass_filter': {PYTHON_ON_MATLAB_ROUTE}"]
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)

    def test_python_scope_plan_equals_what_the_run_executes(self, client):
        from scistack_gui.services.execution_service import plan_pipeline, run_pipeline

        plan = plan_pipeline(get_db(), "main")
        assert plan and all(e["language"] == "python" for e in plan)
        result = run_pipeline(get_db(), "main", mode="all")
        ran = sorted({e["step"] for e in result["report"] if not e.get("skip_reason")})
        assert _runnable(plan) == ran

    def test_a_missing_function_is_listed_with_its_reason(self, client):
        from scistack_gui.services.execution_service import plan_pipeline

        _add_missing_step(client, "main")
        plan = plan_pipeline(get_db(), "main")
        missing = [e for e in plan if e["step"] == "no_such_fn"]
        assert len(missing) == 1
        assert missing[0]["language"] is None
        assert missing[0]["skip_reason"].startswith(
            "not found in the Python or MATLAB registry"
        )
        # The Python steps still run.
        assert "bandpass_filter" in _runnable(plan)

    def test_a_missing_function_on_the_matlab_route_is_not_called_python(self, client):
        from scistack_gui.services.execution_service import plan_pipeline
        from scistack_gui.services.matlab_command_service import (
            generate_matlab_pipeline_command,
        )

        _register_fake_matlab_fn("matlab_proc", ["signal", "gain"])
        try:
            pid = client.post("/api/pipelines", json={"name": "m"}).json()["pipeline_id"]
            _build_matlab_only_scope(client, pid)
            _add_missing_step(client, pid)
            plan = plan_pipeline(get_db(), pid)
            assert _runnable(plan) == ["matlab_proc"]
            (missing,) = [e for e in plan if e["step"] == "no_such_fn"]
            assert missing["skip_reason"].startswith("not found in the Python or MATLAB")

            warnings = generate_matlab_pipeline_command(pid, get_db(), {"mode": "all"})["warnings"]
            assert len(warnings) == 1
            assert warnings[0].startswith("'no_such_fn' skipped: not found")
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)

    def test_code_export_reports_a_missing_function_instead_of_mixing(self, client):
        """Code export used to count a missing name as Python, so a MATLAB
        scope with one refused to export as "mixed-language"."""
        from scistack_gui.services.code_export_service import export_pipeline_to_code

        _register_fake_matlab_fn("matlab_proc", ["signal", "gain"])
        try:
            pid = client.post("/api/pipelines", json={"name": "m"}).json()["pipeline_id"]
            _build_matlab_only_scope(client, pid)
            _add_missing_step(client, pid)
            result = export_pipeline_to_code(get_db(), pid)
            assert result["language"] == "matlab"
            assert "@no_such_fn" not in result["script"]
            assert any(w.startswith("'no_such_fn' skipped:") for w in result["warnings"])
        finally:
            matlab_registry._matlab_functions.pop("matlab_proc", None)
