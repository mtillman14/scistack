"""One variable wired into several inputs of a function keeps every line.

The user's report (2026-12-21): Demographics -> age, gender and smmi_value of
plot_smmi_norms showed one line of the three. The other two were stored, and
used by the run, but build_edges took them for duplicates of the first.
As in the report, each input reads a different column of the variable.
"""

import pandas as pd
from scidb import BaseVariable

from scistack_gui.project import registry
from tests.run_wait import wait_for_runs


class OvPeople(BaseVariable):
    pass


class OvOut(BaseVariable):
    pass


def ov_three(age, gender, smmi_value):
    return 100.0 * _one(age) + 10.0 * _one(gender) + _one(smmi_value)


def _one(column):
    """A selected column's one value, however it is handed over."""
    return float(pd.DataFrame(column).to_numpy().ravel()[0]) if hasattr(column, "__len__") else float(column)


PORTS = ["in__age", "in__gender", "in__smmi_value"]


def _lines(client, tab):
    graph = client.get("/api/pipeline", params={"pipeline_id": tab}).json()
    fn = next(n for n in graph["nodes"] if n["data"].get("label") == "ov_three")
    lines = {e["targetHandle"]: e for e in graph["edges"] if e["target"] == fn["id"]}
    assert len(lines) == sum(e["target"] == fn["id"] for e in graph["edges"]), "no line twice"
    return fn, lines


def test_every_line_stays_before_and_after_a_run(client, populated_db, monkeypatch):
    monkeypatch.setitem(registry._functions, "ov_three", ov_three)
    for subject in (1, 2):
        for session in ("pre", "post"):
            OvPeople.save(pd.DataFrame({"Age": [3.0], "Sex": [2.0], "SMMI": [1.0]}),
                          subject=subject, session=session)
    tab = client.post("/api/hypotheses", json={"name": "smmi"}).json()["pipeline_id"]
    for nid, kind, label in (
        ("ov_in", "variableNode", "OvPeople"),
        ("fn__ov_three__aaaaaa", "functionNode", "ov_three"),
        ("ov_out", "variableNode", "OvOut"),
    ):
        r = client.put(f"/api/layout/{nid}", json={
            "x": 0, "y": 0, "node_type": kind, "label": label, "pipeline_id": tab})
        assert r.json()["ok"], r.text
    ids = {n["data"].get("label"): n["id"] for n in
           client.get("/api/pipeline", params={"pipeline_id": tab}).json()["nodes"]}
    edges = [{"source": ids["OvPeople"], "target": ids["ov_three"], "target_handle": p} for p in PORTS]
    edges.append({"source": ids["ov_three"], "target": ids["OvOut"]})
    for i, edge in enumerate(edges):
        assert client.put(f"/api/edges/manual__ov{i}", json=edge).status_code == 200

    fn, lines = _lines(client, tab)
    assert sorted(lines) == PORTS
    picked = {"age": "Age", "gender": "Sex", "smmi_value": "SMMI"}
    r = client.put(f"/api/layout/{fn['id']}/config", json={"config": {
        "columnSelections": {arg: {"columns": [c], "iterate": False} for arg, c in picked.items()}}})
    assert r.status_code == 200, r.text

    r = client.post("/api/run", json={
        "function_name": "ov_three", "variants": [], "node_id": fn["id"], "pipeline_id": tab})
    assert r.status_code == 200, r.text
    wait_for_runs()
    # The first build after a run adopts the step; the lines went missing from
    # the second one on.
    for _build in range(2):
        fn, lines = _lines(client, tab)
        assert sorted(lines) == PORTS, "history draws one line per argument"
    # Each input was given its own column, and the node knows it is done.
    assert float(OvOut.load(subject=1, session="pre").data) == 321.0
    assert {a: s["columns"] for a, s in fn["data"]["columnSelections"].items()} == {
        a: [c] for a, c in picked.items()}
    assert fn["data"]["verdict"]["word"] == "succeeded", fn["data"]["verdict"]

    # Removing one line removes that one. The canvas sends the line's ends,
    # which say which tab it was removed on.
    gone = lines["in__gender"]
    r = client.request("DELETE", f"/api/edges/{gone['id']}", json={
        "source": gone["source"], "target": gone["target"], "target_handle": "in__gender"})
    assert r.status_code == 200, r.text
    fn, lines = _lines(client, tab)
    assert sorted(lines) == ["in__age", "in__smmi_value"]
    # The step says so in its chip, and its results are still up to date
    # (user's rule 2026-12-21: wiring is no answer to "needs running").
    verdict = fn["data"]["verdict"]
    assert verdict["chip"] == "✂ input not connected"
    assert verdict["reasons"][0]["kind"] == "disconnected"
    assert (verdict["word"], verdict["needs_running"]) == ("succeeded", False)
