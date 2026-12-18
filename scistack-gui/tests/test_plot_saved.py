"""Saved plots in the GUI backend (services/saved_plot_service.py).

The store and the drift handling are tested where they live
(scistackplotdb/tests/test_saved_plots.py, scistackplot/tests/test_restore.py).
These tests check the adaptation: one round trip opens a plot with its
capability report, replies are JSON-safe, refusals are 400s, both transports
reach the same code, and opening a plot writes nothing.
"""

import json

import pytest

pytest.importorskip("scistackplot")
pytest.importorskip("scistackplotdb")

from scistack_gui.services import plot_service, saved_plot_service

VIEW = {"previewMode": "pane", "aspectChoice": "16:9", "figureIndex": 1}


@pytest.fixture(autouse=True)
def _clear_source_cache():
    plot_service.invalidate()
    yield
    plot_service.invalidate()


def _spec(db) -> dict:
    return plot_service.describe(db, "RawSignal")["spec"]


def _slot(spec: dict, layer: int = 0) -> dict:
    """A layer's one-variable slot (``value``): where its variant, frozen
    code and follow-latest live (layers, 2026-12-09)."""
    return spec["layers"][layer]["slots"]["value"]


def test_save_list_and_open_round_trip(populated_db):
    spec = _spec(populated_db)
    saved = saved_plot_service.save(populated_db, "Fig 1", spec, VIEW)
    assert saved["plot"]["name"] == "Fig 1"
    assert [p["name"] for p in saved["plots"]] == ["Fig 1"]

    # Per project: listed with no variable, and filtered by any variable a
    # slot draws.
    listed = saved_plot_service.list_plots(populated_db)
    assert listed["plots"] == saved["plots"]
    assert saved["plots"][0]["variables"] == ["RawSignal"]
    assert saved_plot_service.list_plots(populated_db, "RawSignal")["plots"] == saved["plots"]
    assert saved_plot_service.list_plots(populated_db, "FilteredSignal")["plots"] == []

    opened = saved_plot_service.open_plot(populated_db, saved["plot"]["plot_id"])
    assert opened["plot"]["spec"] == spec
    assert opened["plot"]["view"] == VIEW
    assert opened["plot"]["notes"] == []
    assert opened["capabilities"] is not None
    json.dumps(opened)  # crosses the webview boundary


def test_open_reconciles_with_todays_data(populated_db):
    spec = _spec(populated_db)
    spec["layers"][0]["show_sample"] = ["trial"]  # no trial key here
    saved = saved_plot_service.save(populated_db, "Fig 1", spec, None)

    opened = saved_plot_service.open_plot(populated_db, saved["plot"]["plot_id"])
    assert opened["plot"]["spec"]["layers"][0].get("show_sample", []) == []
    notes = [(n["path"], n["kind"]) for n in opened["plot"]["notes"]]
    assert len(notes) == 1 and notes[0][0].endswith("show_sample") and notes[0][1] == "not_in_data", notes


def test_a_drifted_row_opens_with_notes(populated_db):
    from scistackplotdb.saved import STORE

    from scistackplotdb.saved import PROJECT_SCOPE

    spec = _spec(populated_db)
    spec["layers"][0]["wobble"] = 3
    spec["x_layers"] = ["session"]
    # The store is append-only (plan WP A5): a raw row goes in the way a
    # bundle's rows do.
    STORE.load_rows(populated_db, [{
        "plot_id": "old00001", "variable": PROJECT_SCOPE, "name": "Old", "version": 1,
        "saved_at": "2026-01-01T00:00:00+00:00", "hidden": False,
        "envelope_json": json.dumps({"format": 0, "spec": spec, "view": VIEW}),
    }])
    opened = saved_plot_service.open_plot(populated_db, "old00001")
    assert sorted(n["path"] for n in opened["plot"]["notes"]) == ["layers[0].wobble", "x_layers"]
    assert opened["plot"]["view"] == VIEW


def test_a_pre_layers_row_is_refused_with_a_message(populated_db):
    """A plot saved before layers is refused, never translated
    (`spec.refuse_old_shape`): a ValueError, so a 400 with the reason."""
    from scistackplotdb.saved import PROJECT_SCOPE, STORE

    old = {"measures": ["RawSignal"], "kind": "line", "roles": {}}
    STORE.load_rows(populated_db, [{
        "plot_id": "old00002", "variable": PROJECT_SCOPE, "name": "Older", "version": 1,
        "saved_at": "2026-01-01T00:00:00+00:00", "hidden": False,
        "envelope_json": json.dumps({"format": 0, "spec": old, "view": VIEW}),
    }])
    with pytest.raises(ValueError, match="before plots were made of layers"):
        saved_plot_service.open_plot(populated_db, "old00002")


def test_older_versions_open_by_number(populated_db):
    spec = _spec(populated_db)
    first = saved_plot_service.save(populated_db, "Fig 1", spec, None)
    saved_plot_service.save(populated_db, "Fig 1", {**spec, "layers": [{**spec["layers"][0], "kind": "band"}]}, None
    )
    plot_id = first["plot"]["plot_id"]
    versions = saved_plot_service.history(populated_db, plot_id)["versions"]
    assert [v["version"] for v in versions] == [2, 1]
    old = saved_plot_service.open_plot(populated_db, plot_id, version=1)
    assert old["plot"]["spec"]["layers"][0]["kind"] == spec["layers"][0]["kind"]


def test_rename_and_hide_return_the_refreshed_list(populated_db):
    spec = _spec(populated_db)
    plot_id = saved_plot_service.save(populated_db, "A", spec, None)["plot"]["plot_id"]

    renamed = saved_plot_service.rename(populated_db, plot_id, "B")
    assert [p["name"] for p in renamed["plots"]] == ["B"]

    hidden = saved_plot_service.hide(populated_db, plot_id)
    assert hidden["plots"] == []
    assert saved_plot_service.hide(populated_db, plot_id, hidden=False)["plots"][0]["name"] == "B"


def test_saving_onto_another_plots_name_is_a_question(populated_db):
    spec = _spec(populated_db)
    a = saved_plot_service.save(populated_db, "A", spec, None)["plot"]
    b = saved_plot_service.save(populated_db, "B", spec, None)["plot"]

    asked = saved_plot_service.save(populated_db, "B", spec, None,
        overwrite=False, current_plot_id=a["plot_id"],
    )
    assert asked["ok"] is False
    assert asked["exists"]["plot_id"] == b["plot_id"]

    confirmed = saved_plot_service.save(populated_db, "B", spec, None,
        overwrite=True, current_plot_id=a["plot_id"],
    )
    assert confirmed["ok"] is True
    assert (confirmed["plot"]["plot_id"], confirmed["plot"]["version"]) == (b["plot_id"], 2)

    own = saved_plot_service.save(populated_db, "A", spec, None,
        overwrite=False, current_plot_id=a["plot_id"],
    )
    assert own["ok"] is True and own["plot"]["version"] == 2


def test_opening_writes_nothing(populated_db):
    """Opening reads the stored row; it never rewrites it (a later build may
    salvage more of it) nor appends a version."""
    from scistackplotdb.saved import STORE

    spec = _spec(populated_db)
    plot_id = saved_plot_service.save(populated_db, "A", spec, None)["plot"]["plot_id"]
    before = STORE.dump_rows(populated_db)
    saved_plot_service.open_plot(populated_db, plot_id)
    assert STORE.dump_rows(populated_db) == before


# --- transports ---------------------------------------------------------------


def test_http_and_rpc_reach_the_same_service(client, populated_db):
    from scistack_gui.server import METHODS

    spec = _spec(populated_db)
    response = client.post(
        "/api/plot/saved/save",
        json={"name": "Fig 1", "spec": spec, "view": VIEW},
    )
    assert response.status_code == 200

    http_list = client.post("/api/plot/saved/list", json={}).json()
    rpc_list = METHODS["plot_saved_list"]({})
    assert http_list == rpc_list

    plot_id = rpc_list["plots"][0]["plot_id"]
    http_open = client.post("/api/plot/saved/open", json={"plot_id": plot_id}).json()
    rpc_open = METHODS["plot_saved_open"]({"plot_id": plot_id})
    assert http_open["plot"]["spec"] == rpc_open["plot"]["spec"] == spec


def test_refusals_are_400s_over_http(client, populated_db):
    spec = _spec(populated_db)
    blank = client.post(
        "/api/plot/saved/save",
        json={"name": "   ", "spec": spec},
    )
    assert blank.status_code == 400
    assert "name" in blank.text

    legacy = client.post(
        "/api/plot/saved/save",
        json={"name": "x", "spec": {**spec, "x_layers": []}},
    )
    # Refused at the boundary by the spec's wire model (scistack_gui.api.
    # spec_params), naming the key, before any service reads it.
    assert legacy.status_code == 422
    assert "x_layers" in legacy.text

    missing = client.post("/api/plot/saved/open", json={"plot_id": "nope"})
    assert missing.status_code == 400


def test_only_open_takes_its_own_connection():
    from scistack_gui import server

    assert "plot_saved_open" in server.SELF_MANAGED_DB_METHODS
    # Reopens the plot (loads frames), so it manages its own hold too.
    assert "plot_saved_follow_latest" in server.SELF_MANAGED_DB_METHODS
    for method in (
        "plot_saved_list",
        "plot_saved_save",
        "plot_saved_rename",
        "plot_saved_hide",
        "plot_saved_history",
    ):
        assert method in server.METHODS
        assert method not in server.SELF_MANAGED_DB_METHODS


# --- frozen code versions, per slot (docs/claude/saved-plots.md) -------------


def _rerun_bandpass_with_an_edited_body():
    """A body EDIT of the fixture's `bandpass_filter`: same name, new hash."""
    import numpy as np
    from scidb import for_each

    from conftest import FilteredSignal, RawSignal

    def bandpass_filter(signal, low_hz):
        return np.asarray(signal, dtype=float) * float(low_hz) + 1.0

    for_each(
        bandpass_filter,
        inputs={"signal": RawSignal, "low_hz": 20},
        outputs=[FilteredSignal],
        subject=[1, 2],
        session=["pre", "post"],
    )
    plot_service.invalidate()


def test_a_saved_plot_reopens_on_its_version_and_reports_newer(populated_db):
    spec = plot_service.describe(populated_db, "FilteredSignal")["spec"]
    plot_id = saved_plot_service.save(populated_db, "F", spec, None)[
        "plot"
    ]["plot_id"]
    assert saved_plot_service.open_plot(populated_db, plot_id)["plot"]["newer"] == []

    _rerun_bandpass_with_an_edited_body()
    opened = saved_plot_service.open_plot(populated_db, plot_id)

    # A version is named by its code hash (2026-12-17); the order, oldest
    # first, is scidb's.
    from scidb.provenance.query import function_versions

    old, new = [
        v["version"]
        for v in function_versions(populated_db._duck, ["bandpass_filter"])["bandpass_filter"]
    ]
    newer = opened["plot"]["newer"]
    assert [(n["function"], n["frozen"], n["newest"]) for n in newer] == [
        ("bandpass_filter", [old], new)
    ]
    assert [(n["layer"], n["slot"]) for n in newer] == [("FilteredSignal", "value")]
    assert _slot(opened["plot"]["spec"])["frozen"] == {"Code:bandpass_filter": old}
    json.dumps(opened)


def test_switching_to_latest_appends_a_version_and_stops_asking(populated_db):
    spec = plot_service.describe(populated_db, "FilteredSignal")["spec"]
    plot_id = saved_plot_service.save(populated_db, "F", spec, None)[
        "plot"
    ]["plot_id"]
    _rerun_bandpass_with_an_edited_body()

    switched = saved_plot_service.follow_latest(populated_db, plot_id)

    assert switched["plot"]["version"] == 2
    assert switched["plot"]["newer"] == []
    assert _slot(switched["plot"]["spec"])["follow_latest"] is True
    assert [p["version"] for p in switched["plots"]] == [2]
    reopened = saved_plot_service.open_plot(populated_db, plot_id)
    assert reopened["plot"]["newer"] == []


def test_follow_latest_over_both_transports(client, populated_db):
    from scistack_gui.server import METHODS

    spec = plot_service.describe(populated_db, "FilteredSignal")["spec"]
    plot_id = saved_plot_service.save(populated_db, "F", spec, None)[
        "plot"
    ]["plot_id"]
    _rerun_bandpass_with_an_edited_body()

    http = client.post("/api/plot/saved/follow-latest", json={"plot_id": plot_id})
    assert http.status_code == 200
    assert http.json()["plot"]["version"] == 2
    rpc = METHODS["plot_saved_follow_latest"]({"plot_id": plot_id})
    assert rpc["plot"]["version"] == 3


def test_an_empty_figure_is_not_saved(populated_db):
    """An empty studio says why it cannot be saved instead of storing nothing."""
    reply = saved_plot_service.save(populated_db, "Empty", {}, None)
    assert reply["ok"] is False and "Add a layer" in reply["message"]
    assert saved_plot_service.list_plots(populated_db)["plots"] == []


def test_a_saved_plot_keeps_its_plot_level_and_layers(populated_db):
    from scistack_gui.services import plot_service

    spec = plot_service.describe(populated_db, "RawSignal")["spec"]
    spec.update(figure_level="subject")
    spec["layers"] = [
        {
            "name": "Raw",
            "kind": "line",
            "slots": {"value": {"variable": "RawSignal"}},
            "summary": True,
            "shade": "gradient",
        },
        {"name": "Filtered", "kind": "line", "slots": {"value": {"variable": "FilteredSignal"}}, "panel": "Raw"},
    ]
    saved = saved_plot_service.save(populated_db, "Layers", spec, None)
    opened = saved_plot_service.open_plot(populated_db, saved["plot"]["plot_id"])
    reopened = opened["plot"]["spec"]
    assert reopened["figure_level"] == "subject"
    # Summary and shade are each layer's own (plan-plot-per-layer-reduction).
    assert reopened["layers"][0]["summary"] is True
    assert reopened["layers"][0]["shade"] == "gradient"
    assert [lay["name"] for lay in reopened["layers"]] == ["Raw", "Filtered"]
    assert reopened["layers"][1]["panel"] == "Raw"
    assert saved["plots"][0]["variables"] == ["RawSignal", "FilteredSignal"]


def test_a_layer_with_no_variable_yet_is_saved_and_reopens_empty(populated_db):
    """User, 2026-12-10: "+ Add layer" adds a layer with empty inputs, and a
    plot saved in that state reopens with the layer still there and still
    empty. It draws nothing until its variable is chosen
    (``scistackplot.model.slots.is_filled``)."""
    spec = _spec(populated_db)
    spec["layers"].append({"name": "Line", "kind": "line", "slots": {}})

    resolved = plot_service.resolve_figures(populated_db, spec)
    assert resolved["ok"], resolved["error"]
    report = plot_service.capabilities_for(populated_db, spec)
    assert [(e["name"], e["filled"], e["drawn"]) for e in report["layers"]] == [
        (spec["layers"][0]["name"], True, True),
        ("Line", False, False),
    ]

    saved = saved_plot_service.save(populated_db, "With an empty layer", spec, VIEW)
    assert saved["plots"][0]["variables"] == ["RawSignal"]
    opened = saved_plot_service.open_plot(populated_db, saved["plot"]["plot_id"])
    assert opened["plot"]["notes"] == []
    assert [(layer["name"], layer.get("slots") or {}) for layer in opened["plot"]["spec"]["layers"]][1:] == [("Line", {})]
    json.dumps(opened)


def test_a_plot_of_only_an_empty_layer_resolves_to_no_figures(populated_db):
    spec = {"layers": [{"name": "Line", "kind": "line", "slots": {}}]}
    resolved = plot_service.resolve_figures(populated_db, spec)
    assert resolved["ok"] and resolved["empty"] and resolved["figures"] == []
    report = plot_service.capabilities_for(populated_db, spec)
    assert report["empty"] and [e["name"] for e in report["layers"]] == ["Line"]
