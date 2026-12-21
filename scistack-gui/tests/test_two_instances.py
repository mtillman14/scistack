"""Two nodes of one function that write one variable are judged apart
(.claude/plan-gui-state-one-owner.md, 2b; the user's rule, 2026-12-21: a
function node is judged only on its OWN runs, meaning the same inputs, outputs
and Parameter values).

Until then the chip was looked up by function and output, so a node that had
never run said "succeeded" from the other node's records.
"""

import numpy as np
import pytest
from scidb import BaseVariable, Parameter

from scistack_gui.project import registry
from tests.run_wait import wait_for_runs


class TiA(BaseVariable):
    pass


class TiB(BaseVariable):
    pass


class TiOut(BaseVariable):
    pass


def ti_scale(signal, k):
    return np.asarray(signal, dtype=float) * k


@pytest.fixture(params=["same tab", "two tabs"])
def tabs(request, client, populated_db, monkeypatch):
    monkeypatch.setitem(registry._functions, "ti_scale", ti_scale)
    for name, value in (("ti_k", 1.0), ("ti_k20", 20.0), ("ti_k30", 30.0)):
        monkeypatch.setitem(registry._parameters, name, Parameter(value))
    for subject in (1, 2):
        for session in ("pre", "post"):
            TiA.save(np.arange(3.0), subject=subject, session=session)
            TiB.save(np.arange(3.0) + 5, subject=subject, session=session)
    first = client.post("/api/hypotheses", json={"name": "one"}).json()["pipeline_id"]
    if request.param == "same tab":
        return first, first
    return first, client.post("/api/hypotheses", json={"name": "two"}).json()["pipeline_id"]


def _graph(client, tab):
    return client.get("/api/pipeline", params={"pipeline_id": tab}).json()


def _step(client, tab, name, source, parameter):
    """source + Parameter -> ti_scale -> TiOut, drawn on *tab*."""
    def drawn(kind, label):
        return next((n["id"] for n in _graph(client, tab)["nodes"]
                     if n["type"] == kind and n["data"].get("label") == label), None)

    ends = {}
    for kind, label in (("variableNode", source), ("parameterNode", parameter), ("variableNode", "TiOut")):
        if drawn(kind, label) is None:
            r = client.put(f"/api/layout/{kind}_{label}_{tab}", json={
                "x": 0, "y": 0, "node_type": kind, "label": label, "pipeline_id": tab})
            assert r.json()["ok"], r.text
        ends[label] = drawn(kind, label)
    r = client.put(f"/api/layout/{name}", json={
        "x": 9, "y": 0, "node_type": "functionNode", "label": "ti_scale", "pipeline_id": tab})
    assert r.json()["ok"], r.text
    for i, edge in enumerate((
        {"source": ends[source], "target": name, "target_handle": "in__signal"},
        {"source": ends[parameter], "target": name, "target_handle": "in__k"},
        {"source": name, "target": ends["TiOut"]},
    )):
        assert client.put(f"/api/edges/e{i}_{name}", json=edge).status_code == 200


def _verdicts(client, tabs):
    """``{(source, Parameter): needs_running}`` of every ti_scale node, by what
    is DRAWN into it."""
    out = {}
    for tab in dict.fromkeys(tabs):
        graph = _graph(client, tab)
        labels = {n["id"]: n["data"].get("label") for n in graph["nodes"]}
        for n in graph["nodes"]:
            if n["type"] != "functionNode" or labels[n["id"]] != "ti_scale":
                continue
            fed = {e["targetHandle"]: labels[e["source"]] for e in graph["edges"] if e["target"] == n["id"]}
            key = (fed.get("in__signal"), fed.get("in__k") or fed.get("param__k"))
            out[key] = n["data"]["verdict"]["needs_running"]
    return out


def _run(client, tab, name):
    r = client.post("/api/run", json={
        "function_name": "ti_scale", "variants": [], "node_id": name, "pipeline_id": tab})
    assert r.status_code == 200, r.text
    wait_for_runs()


def test_different_inputs(client, tabs):
    _step(client, tabs[0], "fn__ti_scale__aaaaaa", "TiA", "ti_k")
    _step(client, tabs[1], "fn__ti_scale__bbbbbb", "TiB", "ti_k")
    _run(client, tabs[0], "fn__ti_scale__aaaaaa")
    assert _verdicts(client, tabs) == {("TiA", "ti_k"): False, ("TiB", "ti_k"): True}


def test_only_the_parameter_differs(client, tabs):
    """The node's stored identity has no Parameter in it; the value tells the
    two apart."""
    _step(client, tabs[0], "fn__ti_scale__aaaaaa", "TiA", "ti_k20")
    _step(client, tabs[1], "fn__ti_scale__bbbbbb", "TiA", "ti_k30")
    _run(client, tabs[0], "fn__ti_scale__aaaaaa")
    assert _verdicts(client, tabs) == {("TiA", "ti_k20"): False, ("TiA", "ti_k30"): True}
