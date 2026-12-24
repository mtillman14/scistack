"""The step verdicts, the data view and "Clean up outdated…" in the GUI
(scistack_gui.services.step_status_service; GitHub #28).

Every state and word is scidb's (scidb/tests/test_pipeline_status.py); these
pin that the canvas payload carries the verdict, that the ``data_view``
handler reaches each part, and that the data view's actions reach scidb.

Fixture (conftest ``populated_db``): RawSignal at subject {1,2} x session
{pre,post}, ``bandpass_filter`` run everywhere -> FilteredSignal.
"""


def post(client, path, body):
    r = client.post(path, json=body)
    assert r.status_code == 200, r.text
    return r.json()


def _fn_node(graph):
    return next(n for n in graph["nodes"] if n["type"] == "functionNode" and n["data"]["label"] == "bandpass_filter")


def test_the_canvas_node_carries_its_verdict(client):
    graph = client.get("/api/pipeline").json()
    verdict = _fn_node(graph)["data"]["verdict"]
    assert verdict["word"] == "succeeded"
    assert verdict["chip"] == "" and verdict["new_chip"] == ""
    assert verdict["needs_running"] is False
    assert verdict["status_line"].startswith("✅ Succeeded")
    assert "outputs" not in verdict, "the node carries words and counts, not locations"
    assert graph["exclusions"] == []


def test_view_part_has_one_column_per_variable(client):
    view = post(client, "/api/data-view", {"part": "view"})
    names = [c["variable"] for c in view["columns"]]
    assert names.index("RawSignal") < names.index("FilteredSignal"), "pipeline order"
    filt = next(c for c in view["columns"] if c["variable"] == "FilteredSignal")
    assert filt["footer"] == "4/4"
    assert set(filt["cells"]) == {
        "subject=1|session=pre", "subject=1|session=post",
        "subject=2|session=pre", "subject=2|session=post",
    }
    assert "dropoff" not in view, "drop-off removed 2026-12-02"
    raw = next(c for c in view["columns"] if c["variable"] == "RawSignal")
    assert raw["data_kind"]["summary"] == "vector", "RawSignal is np.random.randn(10)"
    assert set(view["locations"]) == set().union(*(c.get("cells", {}) for c in view["columns"])), \
        "the full view's rows are every column's cells, as a focused view's are its own"


def test_focused_view_rows_are_the_focused_columns_cells(client):
    """Focused, the rows are the focused columns' cells (present, expected
    or excluded: scidb.provenance.data_view._row_locations), so a location
    where the variable should exist but is missing is a row too. The full
    view uses the same rule over every column
    (test_view_part_has_one_column_per_variable)."""
    focused = post(client, "/api/data-view", {"part": "view", "variables": ["FilteredSignal"]})
    (col,) = focused["columns"]
    assert col["variable"] == "FilteredSignal"
    assert set(focused["locations"]) == set(col["cells"]) == {
        "subject=1|session=pre", "subject=1|session=post",
        "subject=2|session=pre", "subject=2|session=post",
    }


def test_focused_view_carries_the_values_table_and_the_full_view_none(client):
    """Focused on one variable, the reply's ``table`` is its values with each
    row's state (scidb data_view.focused_table); the full view has none."""
    assert post(client, "/api/data-view", {"part": "view"})["table"] is None
    focused = post(client, "/api/data-view", {"part": "view", "variables": ["FilteredSignal"]})
    table = focused["table"]
    assert {r["location_key"] for r in table["rows"]} == set(focused["columns"][0]["cells"])
    assert all(r["state"] == "present" and r["values"] for r in table["rows"])
    assert table["where"] is None and table["where_error"] is None


def test_focused_view_where_rows_reach_the_table(client):
    """A where= row the GUI sends is resolved through the project's variable
    classes (where_service); a bad one comes back as text, not a failure."""
    body = {"part": "view", "variables": ["FilteredSignal"],
            "where": [{"variable": "FilteredSignal", "op": "~", "value": "1"}]}
    table = post(client, "/api/data-view", body)["table"]
    assert table["rows"] == [] and "must be one of" in table["where_error"]


def test_view_part_carries_the_legend(client):
    """The data view's legend (its filter buttons) is built from the reply:
    every state, in scidb's order, each with a glyph, a label and a meaning."""
    view = post(client, "/api/data-view", {"part": "view"})
    from scidb.provenance.status import STATES

    assert view["states"] == list(STATES) and view["states"][0] == "present"
    for s in view["states"]:
        assert view["glyphs"][s] and view["labels"][s] and view["meanings"][s], s


def test_step_and_cell_parts(client):
    step = post(client, "/api/data-view", {"part": "step", "function_name": "bandpass_filter"})
    assert step["verdict"]["word"] == "succeeded"
    assert [(c["variable"], c["role"]) for c in step["columns"]] == [
        ("RawSignal", "input"), ("FilteredSignal", "output"),
    ], "inputs beside outputs"
    cells = step["columns"][1]["cells"]
    assert len(cells) == 4 and set(step["locations"]) == set(cells)
    rid = next(iter(cells.values()))["record_ids"][0]
    cell = post(client, "/api/data-view", {"part": "cell", "variable": "FilteredSignal", "record_ids": [rid]})
    (rec,) = cell["records"]
    assert rec["made_by"].startswith("made by bandpass_filter with low_hz=20 from RawSignal@")


def test_exclude_for_one_variable_reaches_the_step(client):
    post(client, "/api/inventory/exclude", {
        "columns": ["subject", "session"], "row": ["1", "pre"],
        "reason": "marked missing as expected", "variable": "RawSignal",
    })
    step = post(client, "/api/data-view", {"part": "step", "function_name": "bandpass_filter"})
    out = next(c for c in step["columns"] if c["role"] == "output")
    cell = out["cells"]["subject=1|session=pre"]
    assert cell["state"] == "excluded" and "RawSignal" in cell["detail"]
    graph = client.get("/api/pipeline").json()
    assert [e["variable"] for e in graph["exclusions"]] == ["RawSignal"]
    assert _fn_node(graph)["data"]["verdict"]["chip"] == "⊘ 1 excluded"


def test_the_step_view_and_the_node_answer_alike(client, caplog):
    """The step view asks the node's own question (``judged_as``), so its
    verdict is the node's, and its output cells are the states counted."""
    node = _fn_node(client.get("/api/pipeline").json())
    asked = node["data"]["judged_as"]
    assert asked["outputs"] == ["FilteredSignal"] and len(asked["call_ids"]) == 1
    with caplog.at_level("INFO"):
        step = post(client, "/api/data-view", {
            "part": "step", "function_name": "bandpass_filter", "node_id": node["id"], "judged_as": asked,
        })
    assert step["verdict"]["status_line"] == node["data"]["verdict"]["status_line"]
    assert step["verdict"]["state_counts"] == node["data"]["verdict"]["state_counts"] == {"present": 4}
    assert f"[step_view] bandpass_filter node={node['id']}: ✅ Succeeded" in caplog.text
    # An instance that never ran is judged as such, whatever its sibling saved.
    never = post(client, "/api/data-view", {
        "part": "step", "function_name": "bandpass_filter", "node_id": node["id"],
        "judged_as": {**asked, "call_ids": []},
    })
    assert never["verdict"]["state_counts"] == {"not_run": 4}


def test_key_roles_round_trip(client):
    roles = post(client, "/api/data-view", {"part": "roles"})
    assert set(roles["roles"].values()) == {"crossed"}
    assert set(roles["meanings"]) == {"crossed", "planning", "ragged"}
    out = post(client, "/api/schema/roles", {"planning": ["subject"], "ragged": []})
    assert out["roles"]["subject"] == "planning" and out["changed"] == ["subject"]
    assert post(client, "/api/data-view", {"part": "roles"})["roles"]["subject"] == "planning"


def test_cleanup_plan_has_nothing_when_the_code_is_current(client):
    plan = post(client, "/api/data-view", {"part": "cleanup_plan"})
    assert plan["candidates"] == []


def test_bad_parts_are_400(client):
    assert client.post("/api/data-view", json={"part": "bogus"}).status_code == 400
    assert client.post("/api/data-view", json={"part": "step"}).status_code == 400


def test_the_preview_refuses_a_row_limit_out_of_range(client):
    """A negative limit made ``head(-n)`` return almost every row (security
    review, plan-data-view-table); the request model now refuses it."""
    for limit in (0, -5, 5001):
        r = client.post("/api/variables/preview", json={"variable": "RawSignal", "limit": limit})
        assert r.status_code == 422, (limit, r.status_code, r.text[:200])
    ok = client.post("/api/variables/preview", json={"variable": "RawSignal", "limit": 2})
    assert ok.status_code == 200 and len(ok.json()["rows"]) == 2
