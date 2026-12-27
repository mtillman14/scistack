"""
Glue extra inputs on the canvas (Stage 2 of .claude/plan-glue-extra-inputs.md).

A glue node draws one ``in__<arg>`` handle per parameter. The edge on the
FIRST parameter's handle is the piped input; every other edge on a parameter
handle is an EXTRA input, a constant (a single-valued Parameter). Until
2026-12-08 the resolver followed only the first edge in the edge list and
dropped the rest, so a two-parameter glue failed mid-run with a TypeError, or
piped the wrong input when the edges were listed in the other order.

These tests pin:

* edge resolution: piped vs extra by PARAMETER, in either edge order; a stale
  handle is reported and never used; no piped edge means no head; a chain of
  two glue nodes keeps each one's extras; an unknown signature falls back to
  the first edge;
* the run: ``build_run_glue`` states ``pipe_param`` and resolves each extra
  (a variable on an extra handle is refused by scidb, naming it);
* the call id: the canvas's ``compute_call_id`` equals scidb's forward id;
* the seam end to end: canvas edges -> target -> ``for_each`` on a real
  database, the output reflects the extra, an unchanged re-run skips, a
  changed Parameter recomputes, and the canvas call id is the one history
  reports.
"""

from __future__ import annotations

import inspect
import logging
import types

import numpy as np
import pytest
from scidb import BaseVariable, GlueExtraInputError, Parameter, for_each

from scistack_gui.domain.parameter_values import ParameterValues
from scistack_gui.domain.edge_resolver import (
    GLUE_NODE_TYPE,
    parameter_binding,
    resolve_function_edges,
    resolve_glue_links,
)

FN_IDS = {"fn__analyze"}


def _edge(eid, source, target, target_handle=None):
    return {
        "id": eid,
        "source": source,
        "target": target,
        "targetHandle": target_handle,
        "sourceHandle": None,
    }


def _glue_node(label):
    return {"type": GLUE_NODE_TYPE, "label": label}


@pytest.fixture
def signatures(monkeypatch):
    """Fake the registry's signatures: ``{function name: [params]}``. The
    glue node's handles and the piped-parameter rule both read
    ``graph_service.fn_arguments``."""
    from scifor.signature import Argument

    from scistack_gui.services import graph_service

    table: dict[str, list[str]] = {}

    def fake(name):
        return [
            Argument(p, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            for p in table.get(name, [])
        ]

    monkeypatch.setattr(graph_service, "fn_arguments", fake)
    return table


# ===========================================================================
# Edge resolution
# ===========================================================================
class TestPipedAndExtraByParameter:
    @pytest.mark.parametrize("reverse", [False, True])
    def test_two_edges_are_a_piped_input_and_an_extra_in_either_order(
        self, signatures, reverse
    ):
        signatures["glue_shift"] = ["emg", "offset"]
        manual_nodes = {"g1": _glue_node("glue_shift")}
        into_glue = [
            _edge("e1", "var__RawEMG", "g1", "in__emg"),
            _edge("e2", "param__offset_p", "g1", "in__offset"),
        ]
        if reverse:
            into_glue.reverse()
        edges = [*into_glue, _edge("e3", "g1", "fn__analyze", "in__signal")]

        resolved = resolve_function_edges(FN_IDS, edges, manual_nodes, {})

        assert resolved.input_types == {"signal": "RawEMG"}
        assert resolved.glue_chains == {"signal": ["glue_shift"]}
        assert resolved.glue_extras == {
            "signal": {"glue_shift": {"offset": parameter_binding("offset_p")}}
        }
        # The extra is the GLUE's input, never the consumer's.
        assert "offset" not in resolved.bindings

    def test_a_glue_without_extras_reports_none(self, signatures):
        signatures["glue_drop"] = ["emg"]
        manual_nodes = {"g1": _glue_node("glue_drop")}
        edges = [
            _edge("e1", "var__RawEMG", "g1", "in__emg"),
            _edge("e2", "g1", "fn__analyze", "in__signal"),
        ]
        resolved = resolve_function_edges(FN_IDS, edges, manual_nodes, {})
        assert resolved.glue_extras == {}
        assert resolved.glue_chains == {"signal": ["glue_drop"]}

    def test_a_stale_handle_is_reported_and_never_used(self, signatures, caplog):
        signatures["glue_shift"] = ["emg", "offset"]
        manual_nodes = {"g1": _glue_node("glue_shift")}
        edges = [
            _edge("e_old", "param__offset_p", "g1", "in__ofset"),
            _edge("e1", "var__RawEMG", "g1", "in__emg"),
            _edge("e3", "g1", "fn__analyze", "in__signal"),
        ]
        with caplog.at_level(logging.WARNING):
            resolved = resolve_function_edges(FN_IDS, edges, manual_nodes, {})
        assert resolved.glue_extras == {}
        assert resolved.input_types == {"signal": "RawEMG"}
        assert "in__ofset" in caplog.text

    def test_no_edge_on_the_piped_parameter_means_no_head(self, signatures, caplog):
        signatures["glue_shift"] = ["emg", "offset"]
        manual_nodes = {"g1": _glue_node("glue_shift")}
        edges = [
            _edge("e2", "param__offset_p", "g1", "in__offset"),
            _edge("e3", "g1", "fn__analyze", "in__signal"),
        ]
        with caplog.at_level(logging.WARNING):
            resolved = resolve_function_edges(FN_IDS, edges, manual_nodes, {})
        # The extra must never be promoted to the piped input.
        assert "signal" not in resolved.bindings
        assert "no edge on its piped parameter 'emg'" in caplog.text

    def test_each_glue_in_a_chain_keeps_its_own_extras(self, signatures):
        signatures["glue_a"] = ["t", "k"]
        signatures["glue_b"] = ["t", "k"]
        manual_nodes = {"g1": _glue_node("glue_a"), "g2": _glue_node("glue_b")}
        edges = [
            _edge("e1", "var__RawEMG", "g1", "in__t"),
            _edge("e2", "param__k1", "g1", "in__k"),
            _edge("e3", "g1", "g2", "in__t"),
            _edge("e4", "param__k2", "g2", "in__k"),
            _edge("e5", "g2", "fn__analyze", "in__signal"),
        ]
        links, head = resolve_glue_links("g2", edges, manual_nodes, {})
        assert [link["name"] for link in links] == ["glue_a", "glue_b"]
        assert links[0]["extras"] == {"k": parameter_binding("k1")}
        assert links[1]["extras"] == {"k": parameter_binding("k2")}
        assert head["kind"] == "variable"

    def test_an_unknown_signature_follows_the_first_edge(self, signatures, caplog):
        manual_nodes = {"g1": _glue_node("glue_unknown")}
        edges = [
            _edge("e1", "var__RawEMG", "g1", "in__emg"),
            _edge("e2", "param__offset_p", "g1", "in__offset"),
            _edge("e3", "g1", "fn__analyze", "in__signal"),
        ]
        with caplog.at_level(logging.WARNING):
            resolved = resolve_function_edges(FN_IDS, edges, manual_nodes, {})
        assert resolved.input_types == {"signal": "RawEMG"}
        assert resolved.glue_extras == {}
        assert "signature is unknown" in caplog.text


# ===========================================================================
# The run and the call id, against a real registry and database
# ===========================================================================
class GlueScaled(BaseVariable):
    pass


def glue_scale(table, factor):
    """Piped value first; the Parameter-fed factor second.

    Glue runs per iteration by default, so the piped value is the same value
    ``total`` receives (one location's array), not the whole loaded table.
    The parameter keeps its name: the piped-parameter tests below assert it.
    """
    return np.asarray(table, dtype=float) * factor


def total(signal):
    return float(np.sum(signal))


def _register(factor_values=(2.0,)):
    from scistack_gui.project import registry

    mod = types.ModuleType("glue_extras_pipeline")
    for name, obj in {
        "glue_scale": glue_scale,
        "total": total,
        "scale_factor": Parameter(*factor_values),
    }.items():
        if callable(obj) and not isinstance(obj, (type, Parameter)):
            obj.__module__ = mod.__name__
        setattr(mod, name, obj)
    registry.register_module(mod)


def _canvas(factor_source="param__scale_factor"):
    manual_nodes = {"g1": _glue_node("glue_scale")}
    edges = [
        _edge("e1", "var__RawSignal", "g1", "in__table"),
        _edge("e2", factor_source, "g1", "in__factor"),
        _edge("e3", "g1", "fn__total", "in__signal"),
    ]
    return edges, manual_nodes


def _target(edges, manual_nodes):
    from scistack_gui.services.execution_service import _edge_targets

    resolved = resolve_function_edges({"fn__total"}, edges, manual_nodes, {})
    resolved.output_types[:] = ["GlueScaled"]
    values = ParameterValues.load(None, None)
    (target,) = _edge_targets(resolved, {}, values.with_glue_values(resolved.glue_extras))
    return target


def _run(db, target):
    from scistack_gui.services.execution_service import build_run_glue, build_run_inputs

    for_each(
        total,
        inputs=build_run_inputs(target, "total", db),
        outputs=[GlueScaled],
        db=db,
        glue=build_run_glue(target, "total") or None,
        skip_computed=True,
        subject=[1, 2],
        session=["pre", "post"],
    )


class TestTheRunSeam:
    def test_build_run_glue_states_the_piped_parameter_and_the_extra(
        self, populated_db
    ):
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        target = _target(*_canvas())
        (spec,) = build_run_glue(target, "total")["signal"]
        assert spec.pipe_param == "table"
        assert spec.extra_inputs == {"factor": 2.0}

    def test_an_undeclared_parameter_feeds_nothing(self, populated_db):
        """The run is stopped for it (_parameter_blocker); there is no older
        value to pass instead."""
        from scistack_gui.domain.edge_resolver import parameter_binding
        from scistack_gui.domain.glue_extras import extra_input
        from scistack_gui.project import registry
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        del registry._parameters["scale_factor"]
        assert extra_input({**parameter_binding("scale_factor"), "values": []}) is None
        assert build_run_glue(_target(*_canvas()), "total")["signal"][0].extra_inputs == {}

    def test_the_values_the_tab_uses_are_passed(self, populated_db):
        _register(factor_values=(2.0, 3.0))
        target = _target(*_canvas())
        binding = target["glue_extras"]["signal"]["glue_scale"]["factor"]
        assert binding["values"] == [2.0, 3.0]

    def test_a_variable_on_an_extra_handle_is_refused_by_name(self, populated_db):
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        target = _target(*_canvas(factor_source="var__FilteredSignal"))
        with pytest.raises(GlueExtraInputError, match="FilteredSignal"):
            build_run_glue(target, "total")

    def test_a_multi_valued_parameter_extra_is_refused(self, populated_db):
        from scistack_gui.services.execution_service import build_run_glue

        _register(factor_values=(2.0, 3.0))
        target = _target(*_canvas())
        with pytest.raises(GlueExtraInputError, match="multi-valued Parameter"):
            build_run_glue(target, "total")

    def test_the_canvas_call_id_equals_scidbs_forward_id(self, populated_db):
        from scidb.run.foreach_config import ForEachConfig
        from scidb.run.glue import normalize_glue

        from scistack_gui.domain.variant_resolver import compute_call_id
        from scistack_gui.services.execution_service import (
            build_run_glue,
            build_run_inputs,
        )

        _register()
        target = _target(*_canvas())
        forward = ForEachConfig(
            total,
            build_run_inputs(target, "total", populated_db),
            glue=normalize_glue(build_run_glue(target, "total")),
        ).to_call_id()
        assert compute_call_id("total", target) == forward

    def test_end_to_end_values_skip_recompute_and_history_call_id(
        self, populated_db
    ):
        from scidb.provenance import query as pq

        from scistack_gui.domain.variant_resolver import compute_call_id
        from scistack_gui.project import registry

        _register()
        target = _target(*_canvas())
        raw = {
            (s, e): float(np.sum(v))
            for s, e, v in (
                (rec["subject"], rec["session"], rec["data"])
                for rec in _raw_records(populated_db)
            )
        }

        _run(populated_db, target)
        got = _glue_scaled_totals(populated_db)
        assert got == sorted(round(2.0 * t, 6) for t in raw.values())

        history = [
            v for v in pq.pipeline_variants(populated_db._duck)
            if v["function_name"] == "total"
        ]
        history_ids = {v["call_id"] for v in history}
        assert compute_call_id("total", target) in history_ids, [
            {k: v.get(k) for k in ("call_id", "input_types", "constants",
                                   "glue_chains", "glue_extras", "run_options")}
            for v in history
        ]

        # Unchanged: skips (no new GlueScaled versions).
        before = _glue_scaled_count(populated_db)
        _run(populated_db, target)
        assert _glue_scaled_count(populated_db) == before

        # The Parameter's value changes: recomputes with it.
        registry._parameters["scale_factor"] = Parameter(5.0)
        _run(populated_db, _target(*_canvas()))
        assert _glue_scaled_count(populated_db) > before


def test_a_rerun_takes_the_extra_from_the_canvas_not_from_history(client, populated_db):
    """History records an extra's VALUE; build_run_glue reads bindings. A
    re-run kept the recorded one and died with "'float' object has no
    attribute 'get'" while planning (2026-12-24)."""
    from scistack_gui.services.execution_service import build_run_glue, derive_target_for_node

    _register()
    node = "fn__total__aa11bb22"
    glue = "var__glue_scale__ab12cd34"
    for nid, kind, label in (
        (node, "functionNode", "total"),
        (glue, "glueNode", "glue_scale"),
        ("param__scale_factor", "parameterNode", "scale_factor"),
    ):
        r = client.put(f"/api/layout/{nid}", json={"x": 0, "y": 0, "node_type": kind, "label": label})
        assert r.status_code == 200, r.text
    for eid, source, target, handle in (
        ("x1", "var__RawSignal", glue, "in__table"),
        ("x2", "param__scale_factor", glue, "in__factor"),
        ("x3", glue, node, "in__signal"),
        ("x4", node, "var__GlueScaled", None),
    ):
        r = client.put(f"/api/edges/{eid}", json={"source": source, "target": target, "target_handle": handle})
        assert r.status_code == 200, r.text

    (first,) = derive_target_for_node(populated_db, node)
    _run(populated_db, first)
    (again,) = derive_target_for_node(populated_db, node)
    assert again.get("call_id"), "the re-run target should come from the recorded row"
    (spec,) = build_run_glue(again, "total")["signal"]
    assert spec.extra_inputs == {"factor": 2.0}


def _raw_records(db):
    from conftest import RawSignal

    out = []
    for subj in (1, 2):
        for sess in ("pre", "post"):
            rec = RawSignal.load(subject=subj, session=sess)
            out.append({"subject": subj, "session": sess, "data": rec.data})
    return out


def _glue_scaled_count(db):
    return db._duck.fetchall(
        "SELECT COUNT(*) FROM _record WHERE type = ?", ["GlueScaled"]
    )[0][0]


def _glue_scaled_totals(db):
    vals = []
    for subj in (1, 2):
        for sess in ("pre", "post"):
            vals.append(round(float(GlueScaled.load(subject=subj, session=sess).data), 6))
    return sorted(vals)


# ===========================================================================
# Stage 3: the exported script and the MATLAB run command
# ===========================================================================
class TestPythonExport:
    def test_a_glue_with_extras_is_written_as_a_gluespec(self, populated_db):
        from scistack_gui.services.code_export_service import _py_glue_literal
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        glue = build_run_glue(_target(*_canvas()), "total")
        assert _py_glue_literal(glue) == (
            "{'signal': [GlueSpec(name='glue_scale', fn=glue_scale, "
            "pipe_param='table', extra_inputs={'factor': 2.0})]}"
        )

    def test_the_exported_spec_has_the_same_identity_as_the_run(self, populated_db):
        """The export's contract: running it reproduces the records. The
        extras are part of the glue's hash, so the literal must rebuild the
        very same spec."""
        from scidb.run.glue import GlueSpec

        from scistack_gui.services.code_export_service import _py_glue_literal
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        glue = build_run_glue(_target(*_canvas()), "total")
        rebuilt = eval(  # noqa: S307 - the literal under test, our own output
            _py_glue_literal(glue), {"GlueSpec": GlueSpec, "glue_scale": glue_scale}
        )
        assert rebuilt["signal"][0].hash == glue["signal"][0].hash

    def test_a_glue_without_extras_is_still_a_bare_name(self):
        from scidb.run.glue import GlueSpec

        from scistack_gui.services.code_export_service import _py_glue_literal

        def glue_drop(emg):
            return emg

        assert (
            _py_glue_literal({"emg": [GlueSpec(name="glue_drop", fn=glue_drop)]})
            == "{'emg': [glue_drop]}"
        )

    def test_the_header_imports_gluespec(self):
        import inspect as _inspect

        from scistack_gui.services import code_export_service

        assert "    GlueSpec," in _inspect.getsource(code_export_service)

    def test_a_matlab_export_refuses_extras_by_name(self, populated_db):
        from scistack_gui.services.code_export_service import _matlab_glue_struct
        from scistack_gui.services.execution_service import build_run_glue

        _register()
        glue = build_run_glue(_target(*_canvas()), "total")
        with pytest.raises(ValueError, match="glue_scale"):
            _matlab_glue_struct(glue)


class TestMatlabRunCommand:
    def test_a_python_glue_struct_carries_its_extras(self):
        from scistack_gui.services.matlab_command_format import _format_glue_struct

        src = _format_glue_struct(
            {
                "signal": [
                    {
                        "name": "glue_scale",
                        "language": "python",
                        "source_file": "/p/glue_scale.py",
                        "pipe_param": "table",
                        "extra_inputs": {"factor": 2.0, "labels": ["a", "b"]},
                    }
                ]
            }
        )
        assert "'pipe_param', 'table'" in src
        # A cell value is wrapped once more inside struct() (struct-array trap).
        assert "'extra_inputs', struct('factor', 2.0, 'labels', [\"a\", \"b\"])" in src
        assert src.startswith("struct('signal', {{") and src.endswith("}})")

    def test_a_python_glue_without_extras_is_unchanged(self):
        from scistack_gui.services.matlab_command_format import _format_glue_struct

        src = _format_glue_struct(
            {"c": [{"name": "g", "language": "python", "source_file": "/g.py"}]}
        )
        assert "extra_inputs" not in src and "pipe_param" not in src

    def _collect(self, monkeypatch, language):
        from scistack_gui.services import glue_service
        from scistack_gui.services.matlab_command_service import _collect_glue_chains

        monkeypatch.setattr(
            glue_service,
            "list_glue_nodes",
            lambda: [{"name": "glue_scale", "language": language, "path": "/p/g"}],
        )
        edges, manual_nodes = _canvas()
        return _collect_glue_chains("total", edges, manual_nodes)

    def test_the_collected_chain_carries_the_parameters_value(
        self, populated_db, monkeypatch
    ):
        _register()
        chains = self._collect(monkeypatch, "python")
        (element,) = chains["signal"]
        assert element["pipe_param"] == "table"
        assert element["extra_inputs"] == {"factor": 2.0}

    def test_matlab_glue_with_extras_is_refused_when_generating(
        self, populated_db, monkeypatch
    ):
        from scistack_gui.services.matlab_command_service import MatlabBindingError

        _register()
        with pytest.raises(MatlabBindingError, match="glue_scale"):
            self._collect(monkeypatch, "matlab")


class TestPipedHandleOnTheCanvas:
    def test_the_node_receives_its_params_in_signature_order(self, signatures):
        """GlueNode marks the FIRST handle as piped (glueHandles.ts), so the
        order the backend sends is the rule's order."""
        from scistack_gui.domain.glue_extras import glue_params, piped_param

        signatures["glue_shift"] = ["emg", "offset", "scale"]
        assert glue_params("glue_shift") == ["emg", "offset", "scale"]
        assert piped_param("glue_shift") == "emg"
        assert piped_param("glue_unknown") is None


class TestOneMatlabCallReadsOneNode:
    """Two placements of one function, each feeding the same glue a DIFFERENT
    Parameter. The MATLAB command for one node must carry that node's value.

    Regression for scistack-debug.log 2026-12-10 16:01:32: the FilteredEMG
    split node's gait-event glue ran with the XSENS split node's ``fs=100.0``
    instead of its own 2000, because ``_resolve_matlab_wiring`` read every
    node of the function and the last glue extras won
    (docs/claude/node-rekey-and-per-node-glue.md §2)."""

    A = "fn__total__aaaaaa"
    B = "fn__total__bbbbbb"

    def _setup(self, monkeypatch):
        from scistack_gui.project import registry
        from scistack_gui.services import glue_service

        mod = types.ModuleType("glue_extras_two_nodes")
        for name, obj in {
            "glue_scale": glue_scale,
            "total": total,
            "rate_a": Parameter(2000.0),
            "rate_b": Parameter(100.0),
        }.items():
            if callable(obj) and not isinstance(obj, (type, Parameter)):
                obj.__module__ = mod.__name__
            setattr(mod, name, obj)
        registry.register_module(mod)
        monkeypatch.setattr(
            glue_service,
            "list_glue_nodes",
            lambda: [{"name": "glue_scale", "language": "python", "path": "/p/g"}],
        )
        manual_nodes = {"gA": _glue_node("glue_scale"), "gB": _glue_node("glue_scale")}
        edges = [
            _edge("a1", "var__RawSignal", "gA", "in__table"),
            _edge("a2", "param__rate_a", "gA", "in__factor"),
            _edge("a3", "gA", self.A, "in__signal"),
            _edge("b1", "var__FilteredSignal", "gB", "in__table"),
            _edge("b2", "param__rate_b", "gB", "in__factor"),
            _edge("b3", "gB", self.B, "in__signal"),
        ]
        return edges, manual_nodes

    def test_each_node_gets_its_own_glue_extra(self, populated_db, monkeypatch):
        from scistack_gui.services.matlab_command_service import _collect_glue_chains

        edges, manual_nodes = self._setup(monkeypatch)
        (a,) = _collect_glue_chains("total", edges, manual_nodes, self.A)["signal"]
        (b,) = _collect_glue_chains("total", edges, manual_nodes, self.B)["signal"]
        assert a["extra_inputs"] == {"factor": 2000.0}
        assert b["extra_inputs"] == {"factor": 100.0}

    def test_each_node_gets_only_its_own_variable_input(
        self, populated_db, monkeypatch
    ):
        from scistack_gui.services.matlab_command_service import (
            _collect_variable_inputs,
        )

        edges, manual_nodes = self._setup(monkeypatch)
        a = _collect_variable_inputs("total", edges, manual_nodes, self.A)
        b = _collect_variable_inputs("total", edges, manual_nodes, self.B)
        assert "FilteredSignal" not in str(a) and "RawSignal" in str(a)
        assert "RawSignal" not in str(b) and "FilteredSignal" in str(b)

    def test_without_a_node_id_merging_two_nodes_warns(
        self, populated_db, monkeypatch, caplog
    ):
        import logging

        from scistack_gui.services.matlab_command_service import _collect_glue_chains

        edges, manual_nodes = self._setup(monkeypatch)
        with caplog.at_level(logging.WARNING):
            _collect_glue_chains("total", edges, manual_nodes)
        assert any(
            "no node_id given" in r.getMessage() and "2 nodes" in r.getMessage()
            for r in caplog.records
        )


class TestAnExtraThroughASubmodulePort:
    """The gait pipeline (log 2026-12-21): inside a submodule, one glue
    function placed twice, each with its own sampling rate from a port."""

    USES = [{"use_id": "u1", "parent_pipeline_id": "main", "child_pipeline_id": "sub"}]

    @pytest.fixture
    def canvas(self, signatures):
        signatures["glue_to_samples"] = ["events", "rate_hz"]

        def node(kind, label, scope="sub"):
            return {"type": kind, "label": label, "pipeline_id": scope}

        nodes, edges = {}, []
        for kind in ("emg", "xsens"):
            nodes |= {
                f"port_{kind}": node("inputPortNode", f"{kind}_rate"),
                f"var__g_{kind}": node(GLUE_NODE_TYPE, "glue_to_samples"),
                f"fn__split__{kind}": node("functionNode", "split"),
                f"param__{kind}_rate": node("parameterNode", f"{kind}_rate", "main"),
            }
            edges += [
                _edge(f"{kind}1", f"param__{kind}_rate", "u1", f"in__{kind}_rate"),
                _edge(f"{kind}2", f"port_{kind}", f"var__g_{kind}", "in__rate_hz"),
                _edge(f"{kind}3", "var__Events", f"var__g_{kind}", "in__events"),
                _edge(f"{kind}4", f"var__g_{kind}", f"fn__split__{kind}", "in__events"),
            ]
        return nodes, edges

    def test_each_step_gets_its_own_rate(self, canvas, caplog):
        from scistack_gui.domain import ports

        nodes, edges = canvas
        joined = ports.resolve_wiring(edges, nodes, self.USES).edges
        with caplog.at_level(logging.WARNING):
            for kind in ("emg", "xsens"):
                got = resolve_function_edges({f"fn__split__{kind}"}, joined, nodes, {})
                assert got.glue_extras == {
                    "events": {"glue_to_samples": {"rate_hz": parameter_binding(f"{kind}_rate")}}
                }
        assert "not a bindable source" not in caplog.text

    def test_asking_for_names_on_the_drawn_edges_does_not_warn(self, canvas, caplog):
        """Drawing the canvas only compares chains by name; it warned 72 times
        in ten minutes that the rate "stays unbound" while every run had it."""
        from scistack_gui.domain.edge_resolver import resolve_glue_chain

        nodes, edges = canvas
        with caplog.at_level(logging.WARNING):
            names, head = resolve_glue_chain("var__g_emg", edges, nodes, {})
        assert names == ["glue_to_samples"] and head["ref"] == ["Events"]
        assert "not a bindable source" not in caplog.text
        # Asked for the inputs themselves, an unusable source still warns.
        with caplog.at_level(logging.WARNING):
            resolve_glue_links("var__g_emg", edges, nodes, {})
        assert "not a bindable source" in caplog.text
