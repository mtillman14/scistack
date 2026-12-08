"""Default values on submodule input ports.

Plan ``.claude/plan-submodule-port-defaults.md``; concept
``docs/claude/defaults-and-port-defaults.md``.

Stage 1: where a default is stored, who may write it, what a port feeds, and
which ports may hold one. Resolution (connected > default > open) is stage 2.
"""

from __future__ import annotations

import pytest

from scistack_gui.domain import ports
from scistack_gui.runtime.db import get_db
from scistack_gui.services import canvas_snapshot
from scistack_gui.stores import pipeline_store as ps


def _place(client, node_id, node_type, label, pipeline_id="main"):
    return client.put(
        f"/api/layout/{node_id}",
        json={"x": 0, "y": 0, "node_type": node_type, "label": label, "pipeline_id": pipeline_id},
    )


def _node(node_type, label, pipeline_id):
    return {"type": node_type, "label": label, "pipeline_id": pipeline_id}


def _edge(edge_id, source, target, target_handle=None):
    edge = {"id": edge_id, "source": source, "target": target}
    if target_handle:
        edge["targetHandle"] = target_handle
    return edge


def _set(client, node_id, value=None, clear=False):
    return client.post("/api/ports/default", json={"node_id": node_id, "value": value, "clear": clear})


def _stored(node_id):
    return ports.port_default(ps.get_node_config(get_db(), node_id))


@pytest.fixture
def submodule(client):
    """``sub``: input node ``p_fs`` -> ``fcn.fs``; input node ``p_var`` -> a
    variable node; output node ``p_out``. Placed once on main."""
    pid = client.post("/api/pipelines", json={"name": "sub"}).json()["pipeline_id"]
    _place(client, "p_fs", "inputPortNode", "fs", pid)
    _place(client, "p_var", "inputPortNode", "VarC", pid)
    _place(client, "p_out", "outputPortNode", "Y", pid)
    _place(client, "mf", "functionNode", "fcn", pid)
    _place(client, "mv_c", "variableNode", "VarC", pid)
    assert client.put("/api/edges/i1", json={"source": "p_fs", "target": "mf", "target_handle": "in__fs"}).status_code == 200
    client.put("/api/edges/i2", json={"source": "p_var", "target": "mv_c"})
    client.put("/api/edges/i3", json={"source": "mf", "target": "p_out"})
    client.post("/api/pipelines/main/uses", json={"child_pipeline_id": pid})
    return client, pid


class TestStoredShape:
    def test_none_is_a_value_and_absence_is_no_default(self):
        assert ports.port_default({}) == (False, None)
        assert ports.port_default(ports.with_port_default({}, None)) == (True, None)
        assert ports.port_default(ports.with_port_default({}, 0)) == (True, 0)

    def test_clearing_keeps_the_rest_of_the_config(self):
        config = ports.with_port_default({"other": 1}, {"fs": 2000})
        assert ports.with_port_default(config) == {"other": 1}

    def test_a_malformed_value_reads_as_no_default(self):
        assert ports.port_default({ports.PORT_DEFAULT_KEY: 5}) == (False, None)


class TestPortTargets:
    def test_traced_through_a_nested_placement(self):
        nodes = {
            "fn": _node("functionNode", "fcn", "inner"),
            "in_inner": _node(ports.INPUT_PORT_NODE, "x", "inner"),
            "in_outer": _node(ports.INPUT_PORT_NODE, "x", "outer"),
        }
        uses = [{"use_id": "u_inner", "parent_pipeline_id": "outer", "child_pipeline_id": "inner"}]
        edges = [
            _edge("m", "in_outer", "u_inner", "in__x"),
            _edge("i", "in_inner", "fn", "in__a"),
        ]
        assert ports.port_targets("in_outer", edges, nodes, uses) == [("fn", "in__a")]
        assert ports.port_targets("in_inner", edges, nodes, uses) == [("fn", "in__a")]


class TestLegality:
    NODES = {
        "fn": _node("functionNode", "fcn", "s"),
        "glue": _node("glueNode", "glue_x", "s"),
        "var__C": _node("variableNode", "VarC", "s"),
        "merge": _node("mergeNode", "m", "s"),
    }

    @pytest.mark.parametrize("targets", [[], [("fn", "in__a")], [("glue", "in__config")],
                                         [("fn", "in__a"), ("fn", "in__b")]])
    def test_function_arguments_may_take_a_default(self, targets):
        assert ports.default_target_reason(targets, self.NODES) is None

    @pytest.mark.parametrize("targets", [[("var__C", None)], [("merge", "in__a")],
                                         [("fn", "in__a"), ("var__C", None)]])
    def test_anything_else_may_not(self, targets):
        assert "not a function argument" in ports.default_target_reason(targets, self.NODES)


class TestSetPortDefault:
    def test_set_and_clear(self, submodule):
        client, _pid = submodule
        r = _set(client, "p_fs", 2000)
        assert r.status_code == 200, r.text
        assert _stored("p_fs") == (True, 2000)
        assert _set(client, "p_fs", clear=True).status_code == 200
        assert _stored("p_fs") == (False, None)

    def test_a_dict_default_round_trips(self, submodule):
        client, _pid = submodule
        value = {"fs": 2000, "channels": ["RHAM", "RTA"]}
        assert _set(client, "p_fs", value).status_code == 200
        assert _stored("p_fs") == (True, value)

    def test_refused_on_a_port_that_feeds_a_variable(self, submodule):
        client, _pid = submodule
        r = _set(client, "p_var", 1)
        assert r.status_code == 400
        assert "not a function argument" in r.text
        assert _stored("p_var") == (False, None)

    @pytest.mark.parametrize("node_id", ["p_out", "mf", "nope"])
    def test_refused_on_anything_but_an_input_node(self, submodule, node_id):
        client, _pid = submodule
        assert _set(client, node_id, 1).status_code == 400

    def test_undo_restores_the_previous_default(self, submodule):
        from tests.test_history import _change, _undo

        client, _pid = submodule
        _set(client, "p_fs", 1000)
        r = client.post("/api/ports/default", json={"node_id": "p_fs", "value": 2000},
                        headers=_change("set_default"))
        assert r.status_code == 200
        assert _stored("p_fs") == (True, 2000)
        assert _undo(client, "set_default")["status"] == "ok"
        assert _stored("p_fs") == (True, 1000)


class TestTravelsWithTheDefinition:
    def test_duplicate_keeps_it(self, submodule):
        client, pid = submodule
        _set(client, "p_fs", 2000)
        new_pid = client.post(f"/api/pipelines/{pid}/duplicate", json={"name": "copy"}).json()["pipeline_id"]
        copies = [
            nid for nid, m in ps.get_manual_nodes(get_db()).items()
            if m.get("pipeline_id") == new_pid and m.get("type") == ports.INPUT_PORT_NODE
            and m.get("label") == "fs"
        ]
        assert len(copies) == 1
        assert _stored(copies[0]) == (True, 2000)

    def test_it_is_part_of_the_canvas_signature(self, submodule):
        client, pid = submodule

        def sig():
            return canvas_snapshot.signature(canvas_snapshot.capture(get_db(), [pid]), pid, {})

        before = sig()
        _set(client, "p_fs", 2000)
        assert sig() != before


# ---------------------------------------------------------------------------
# Stage 2: resolution (connected > default > open), pure
# ---------------------------------------------------------------------------


class TestResolution:
    NODES = {
        "in": _node(ports.INPUT_PORT_NODE, "x", "sub"),
        "in_var": _node(ports.INPUT_PORT_NODE, "v", "sub"),
        "fn": _node("functionNode", "fcn", "sub"),
        "var__C": _node("variableNode", "C", "sub"),
        "var__A": _node("variableNode", "A", "main"),
    }
    USES = [{"use_id": "u1", "parent_pipeline_id": "main", "child_pipeline_id": "sub"}]
    INNER = _edge("i", "in", "fn", "in__a")

    def _resolve(self, edges, defaults=None):
        return ports.resolve_wiring(edges, self.NODES, self.USES, port_defaults=defaults)

    def test_open_without_a_default_is_open(self):
        wiring = self._resolve([self.INNER])
        assert wiring.open_arguments("fn") == ["a"]
        assert wiring.defaulted_inputs == {}

    def test_open_with_a_default_feeds_the_default(self):
        wiring = self._resolve([self.INNER], {"in": 10})
        assert wiring.open_arguments("fn") == []
        d = wiring.defaulted_arguments("fn")["a"]
        assert (d.value, d.port, d.scope, d.port_id) == (10, "x", "sub", "in")
        assert wiring.defaults_in_use("sub") == ["x"]

    def test_a_connection_beats_the_default(self):
        wiring = self._resolve([self.INNER, _edge("o", "var__A", "u1", "in__x")], {"in": 10})
        assert wiring.defaulted_inputs == {}
        assert wiring.open_inputs == set()
        assert [(e["source"], e["target"]) for e in wiring.edges] == [("var__A", "fn")]

    def test_none_is_a_default(self):
        wiring = self._resolve([self.INNER], {"in": None})
        assert wiring.defaulted_arguments("fn")["a"].value is None

    def test_a_default_made_illegal_is_ignored(self):
        """An inner edit made the port also feed a variable: the default is
        ignored whole, and the argument is open again."""
        edges = [self.INNER, _edge("i2", "in", "var__C")]
        wiring = self._resolve(edges, {"in": 10})
        assert wiring.defaulted_inputs == {}
        assert wiring.open_arguments("fn") == ["a"]

    def test_one_wiring_another_placement_connects_it(self):
        uses = self.USES + [{"use_id": "u2", "parent_pipeline_id": "main", "child_pipeline_id": "sub"}]
        wiring = ports.resolve_wiring(
            [self.INNER, _edge("o", "var__A", "u2", "in__x")], self.NODES, uses,
            port_defaults={"in": 10},
        )
        assert wiring.defaulted_inputs == {}


class TestNestedPrecedence:
    """Outer port P -> inner placement port Q -> fn.a: the outermost default
    met walking inward wins; an outer port with none falls through."""

    NODES = {
        "fn": _node("functionNode", "fcn", "inner"),
        "Q": _node(ports.INPUT_PORT_NODE, "q", "inner"),
        "P": _node(ports.INPUT_PORT_NODE, "p", "outer"),
        "var__A": _node("variableNode", "A", "main"),
    }
    USES = [
        {"use_id": "u_inner", "parent_pipeline_id": "outer", "child_pipeline_id": "inner"},
        {"use_id": "u_outer", "parent_pipeline_id": "main", "child_pipeline_id": "outer"},
    ]
    EDGES = [_edge("m", "P", "u_inner", "in__q"), _edge("i", "Q", "fn", "in__a")]

    @pytest.mark.parametrize("defaults,connected,expected", [
        ({"P": 5, "Q": 10}, True, "connected"),
        ({"P": 5, "Q": 10}, False, 5),
        ({"Q": 10}, False, 10),
        ({"P": 5}, False, 5),
        ({}, False, "open"),
    ])
    def test_every_row(self, defaults, connected, expected):
        edges = list(self.EDGES)
        if connected:
            edges.append(_edge("o", "var__A", "u_outer", "in__p"))
        wiring = ports.resolve_wiring(edges, self.NODES, self.USES, port_defaults=defaults)
        if expected == "connected":
            assert [(e["source"], e["target"]) for e in wiring.edges] == [("var__A", "fn")]
            assert wiring.defaulted_inputs == {} and wiring.open_inputs == set()
        elif expected == "open":
            assert wiring.open_arguments("fn") == ["a"]
        else:
            assert wiring.defaulted_arguments("fn")["a"].value == expected
            assert wiring.open_inputs == set()


# ---------------------------------------------------------------------------
# Stage 2-3 end to end: the seeded bandpass_filter run (low_hz=20, 4 records)
# ---------------------------------------------------------------------------


@pytest.fixture
def extracted(client):
    """bandpass_filter extracted into ``sub``: its ``low_hz`` port starts
    connected to the ``low_hz`` Parameter. Returns (client, fn id, low_hz port
    id, the outer Parameter edge, use id)."""
    nodes = client.get("/api/pipeline").json()["nodes"]
    fn = next(n["id"] for n in nodes if n["type"] == "functionNode")
    r = client.post("/api/pipelines/main/extract", json={"node_ids": [fn], "name": "sub"})
    assert r.status_code == 200, r.text
    pid, use_id = r.json()["pipeline_id"], r.json()["use_id"]
    manual = ps.get_manual_nodes(get_db())
    port = next(nid for nid, m in manual.items()
                if m.get("type") == ports.INPUT_PORT_NODE and m.get("label") == "low_hz")
    outer = next(e for e in ps.get_manual_edges(get_db())
                 if e["target"] == use_id and e.get("targetHandle") == "in__low_hz")
    return client, fn, port, outer, use_id, pid


def _disconnect(client, edge):
    assert client.delete(f"/api/edges/{edge['id']}").status_code == 200


def _reconnect(client, edge):
    r = client.put(f"/api/edges/{edge['id']}", json={
        "source": edge["source"], "target": edge["target"], "target_handle": edge["targetHandle"],
    })
    assert r.status_code == 200, r.text


def _targets(fn):
    from scistack_gui.services.execution_service import derive_target_for_node

    return derive_target_for_node(get_db(), fn)


def _invocations():
    return get_db()._duck.fetchall("SELECT COUNT(*) FROM _invocation")[0][0]


def _run():
    from scistack_gui.services.execution_service import run_pipeline

    result = run_pipeline(get_db(), "main", mode="until", target="bandpass_filter")
    assert result["ok"] is True, result
    return result


def _placement(client, use_id):
    nodes = client.get("/api/pipeline").json()["nodes"]
    return next(n for n in nodes if n["id"] == use_id)["data"]


class TestEndToEnd:
    def test_open_without_a_default_runs_nothing(self, extracted):
        client, fn, _port, outer, use_id, _pid = extracted
        _disconnect(client, outer)
        assert _targets(fn) == []
        assert "low_hz" in _placement(client, use_id)["open_ports"]["inputs"]

    def test_the_default_equal_to_history_reruns_nothing(self, extracted):
        """The promise: ports never reach identity, so a default of 20 is the
        same computation as the Parameter's recorded 20."""
        from scistack_gui.services.execution_service import _target_key

        client, fn, port, outer, _use, _pid = extracted
        before = sorted(_target_key(t) for t in _targets(fn))
        _disconnect(client, outer)
        assert _set(client, port, 20).status_code == 200
        targets = _targets(fn)
        assert [t["constants"] for t in targets] == [{"low_hz": 20}]
        assert sorted(_target_key(t) for t in targets) == before
        n = _invocations()
        _run()
        assert _invocations() == n

    def test_a_new_default_is_a_new_variant(self, extracted):
        client, fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        assert [t["constants"] for t in _targets(fn)] == [{"low_hz": 30}]
        n = _invocations()
        _run()
        assert _invocations() > n
        reprs = {r[0] for r in get_db()._duck.fetchall("SELECT DISTINCT value_repr FROM _constant")}
        assert "30" in reprs and "20" in reprs

    def test_a_connection_beats_the_default_and_keeps_it(self, extracted):
        client, fn, port, outer, use_id, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        _reconnect(client, outer)
        assert [t["constants"] for t in _targets(fn)] == [{"low_hz": 20}]
        assert _stored(port) == (True, 30)
        data = _placement(client, use_id)
        assert data["port_defaults"] == {"low_hz": 30}
        assert data["defaults_in_use"] == []

    def test_a_defaulted_port_is_not_an_open_port(self, extracted):
        client, _fn, port, outer, use_id, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        data = _placement(client, use_id)
        assert "low_hz" not in (data.get("open_ports") or {}).get("inputs", [])
        assert data["port_defaults"] == {"low_hz": 30}
        assert data["defaults_in_use"] == ["low_hz"]

    def test_wiring_id_does_not_move(self, extracted):
        """Constants aren't in a wiring id: the node keeps its id and its
        settings whatever the default."""
        client, fn, port, outer, _use, pid = extracted

        def fn_ids():
            nodes = client.get("/api/pipeline", params={"pipeline_id": pid}).json()["nodes"]
            return sorted(n["id"] for n in nodes if n["type"] == "functionNode")

        before = fn_ids()
        _disconnect(client, outer)
        for step in (lambda: _set(client, port, 30), lambda: _set(client, port, {"a": 1}),
                     lambda: _set(client, port, clear=True)):
            step()
            assert fn_ids() == before == [fn]

    def test_a_dict_default_runs(self, extracted):
        """docs/claude/constants-are-not-scalars.md: grouping by constants
        must not hash the dict."""
        client, fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, {"hz": 30})
        assert [t["constants"] for t in _targets(fn)] == [{"low_hz": {"hz": 30}}]

    def test_a_port_fed_argument_is_not_a_step_value(self, extracted):
        from scistack_gui.services.library_service import unwired_step_values

        client, _fn, port, outer, _use, pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        assert not [sv for sv in unwired_step_values(get_db(), [pid]) if sv["input"] == "low_hz"]



class TestReports:
    def test_the_plan_does_not_skip_a_defaulted_step(self, extracted):
        client, _fn, port, outer, _use, _pid = extracted
        def plan():
            return {e["step"]: e for e in client.get("/api/pipelines/main/plan").json()}

        _disconnect(client, outer)
        # Open: it can't run. Since C4 the plan lists every canvas step and
        # names why a step will not run.
        assert plan()["bandpass_filter"].get("skip_reason")
        _set(client, port, 20)
        assert plan()["bandpass_filter"]["state"] == "green"  # = the recorded 20
        _set(client, port, 30)
        assert plan()["bandpass_filter"]["state"] == "red"  # a new variant to run

    def test_the_canvas_does_not_draw_it_disconnected(self, extracted):
        client, fn, port, outer, _use, pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        nodes = client.get("/api/pipeline", params={"pipeline_id": pid}).json()["nodes"]
        data = next(n for n in nodes if n["id"] == fn)["data"]
        assert not data.get("disconnected"), data.get("disconnected")


class TestExports:
    def test_python_code_export_carries_the_default(self, extracted):
        client, _fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        r = client.get("/api/pipelines/main/export-code")
        assert r.status_code == 200, r.text
        assert "'low_hz': 30" in r.json()["script"]

    def test_the_default_travels_in_an_exported_document(self, extracted):
        from scistack_gui.services.portability_service import export_pipeline

        client, _fn, port, outer, _use, pid = extracted
        _set(client, port, {"hz": 30})
        document = export_pipeline(get_db(), pid)
        port_nodes = [n for n in document["canvas"]["nodes"]
                      if n["node_type"] == ports.INPUT_PORT_NODE and n["label"] == "low_hz"]
        assert len(port_nodes) == 1
        assert ports.port_default(port_nodes[0].get("config")) == (True, {"hz": 30})


def _info(client, node_id):
    r = client.get(f"/api/ports/{node_id}/default")
    assert r.status_code == 200, r.text
    return r.json()


class TestPanelInfo:
    def test_connected(self, extracted):
        client, _fn, port, _outer, _use, _pid = extracted
        info = _info(client, port)
        assert info["name"] == "low_hz" and info["has_default"] is False
        assert info["feeding"]["source"] == "connected"
        assert info["arguments"][0]["function"] == "bandpass_filter"
        assert info["arguments"][0]["argument"] == "low_hz"

    def test_history_from_before_the_extract_is_suggested(self, extracted):
        """The seeded run happened before the extract; ports never reached
        identity, so its low_hz=20 is still this port's history."""
        client, _fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        info = _info(client, port)
        assert info["feeding"]["source"] == "open"
        history = [s for s in info["suggestions"] if s["source"] == "history"]
        assert [(s["value"], s["arguments"]) for s in history] == [(20, ["low_hz"])]
        assert history[0]["invocations"] >= 1

    def test_a_run_adds_its_value_and_never_writes_the_default(self, extracted):
        client, _fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        _run()
        _set(client, port, clear=True)
        info = _info(client, port)
        assert info["has_default"] is False  # the run set nothing
        values = sorted(s["value"] for s in info["suggestions"] if s["source"] == "history")
        assert values == [20, 30]

    def test_feeding_the_default(self, extracted):
        client, _fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        info = _info(client, port)
        assert info["feeding"] == {"source": "default", "port": "low_hz", "own": True}
        assert (info["has_default"], info["default"]) == (True, 30)

    def test_the_canvas_node_carries_its_default(self, extracted):
        client, _fn, port, outer, _use, pid = extracted
        _set(client, port, 30)

        def node():
            nodes = client.get("/api/pipeline", params={"pipeline_id": pid}).json()["nodes"]
            return next(n for n in nodes if n["id"] == port)["data"]

        assert node()["port_default"] == {"value": 30} and node()["default_in_use"] is False
        _disconnect(client, outer)
        assert node()["default_in_use"] is True

    def test_not_an_input_node(self, extracted):
        client, fn, *_ = extracted
        assert client.get(f"/api/ports/{fn}/default").status_code == 400


# ---------------------------------------------------------------------------
# The declared spelling: MATLAB passes a default of 6 as 6.0, so the GUI
# states it (declared_values) and scidb's declared_spelling records 6.
# ---------------------------------------------------------------------------


class TestDeclaredValues:
    def test_targets_carry_the_port_defaults(self, extracted):
        client, fn, port, outer, _use, _pid = extracted
        assert all("declared_values" not in t for t in _targets(fn))  # connected
        _disconnect(client, outer)
        _set(client, port, 30)
        assert [t["declared_values"] for t in _targets(fn)] == [{"low_hz": 30}]
        _set(client, port, 20)  # the recorded rows' branch
        assert [t["declared_values"] for t in _targets(fn)] == [{"low_hz": 20}]

    def test_the_pair_is_literal_text(self):
        from scistack_gui.services.matlab_command_format import _format_declared_values_pair

        assert _format_declared_values_pair(None) == ""
        assert _format_declared_values_pair({"low_hz": 6, "cfg": {"hz": 30}}) == (
            "'declared_values', struct('cfg', '{''hz'': 30}', 'low_hz', '6')"
        )

    def test_the_matlab_command_states_it(self):
        from scistack_gui.services.matlab_command_format import generate_matlab_command

        cmd = generate_matlab_command(
            "process", "/tmp/x.duckdb", ["subject"], declared_values={"low_hz": 6},
        )
        assert "'declared_values', struct('low_hz', '6')" in cmd

    def test_a_python_run_states_it_too(self, extracted):
        """Same fact on both paths: the Python run passes declared_values, a
        no-op for an already-int value, so the rule has one owner."""
        client, _fn, port, outer, _use, _pid = extracted
        _disconnect(client, outer)
        _set(client, port, 30)
        _run()
        reprs = {r[0] for r in get_db()._duck.fetchall("SELECT DISTINCT value_repr FROM _constant")}
        assert "30" in reprs and "30.0" not in reprs
