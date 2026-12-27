"""One ``sheet_name``, "ROM" in one tab and "MMT" in another, typed and run in a
real browser. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_parameter_values_per_tab_journey.py
"""

from __future__ import annotations

import textwrap

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS, api_post, canvas_node, db_values, gui_server, node, open_canvas, page, run, screenshot, seed,
    select_node, wait_canvas_settled,
)

MODULE = textwrap.dedent(
    '''
    import scidb
    from scidb import BaseVariable, Parameter


    class Raw(BaseVariable):
        pass


    class RomTable(BaseVariable):
        pass


    class MmtTable(BaseVariable):
        pass


    sheet_name = Parameter()


    def read_sheet(signal, sheet):
        return {"ROM": 1.0, "MMT": 2.0}[sheet]
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    sys.path.insert(0, {project!r})
    from scidb import configure_database
    from sheet_steps import Raw

    db = configure_database({db!r}, ["subject"])
    Raw.save(1.0, subject="S1")
    db.close()
    print("SEEDED")
    '''
)


def _put(page, server, path: str, body: dict) -> None:
    r = page.request.put(server["url"] + "api/" + path, data=body)
    assert r.ok, r.text()


TABS = {"ROM tab": ("ROM", "RomTable"), "MMT tab": ("MMT", "MmtTable")}


def _open_tab(page, name: str) -> None:
    page.get_by_text(name, exact=True).first.click()
    node(page, "variable", TABS[name][1]).wait_for(timeout=STEP_TIMEOUT_MS)
    wait_canvas_settled(page)


def _type(page, value: str) -> None:
    select_node(canvas_node(page, "parameterNode", "sheet_name"))
    box = page.get_by_placeholder("value…")
    box.fill(value)
    box.press("Enter")
    page.get_by_test_id(f"parameter-value-{value}").wait_for(timeout=STEP_TIMEOUT_MS)


def _ticked(page) -> dict[str, bool]:
    return {
        row.get_attribute("data-testid").removeprefix("parameter-value-"): box.is_checked()
        for row in page.locator("[data-testid^=parameter-value-]").all()
        for box in row.get_by_role("checkbox").all()
    }


def test_each_tab_runs_with_the_value_typed_in_it(page, tmp_path):
    (tmp_path / "sheet_steps.py").write_text(MODULE)
    db = tmp_path / "sheets.duckdb"
    seed(tmp_path, SEED.format(project=str(tmp_path), db=str(db)))
    with gui_server(tmp_path, [str(db), "--module", str(tmp_path / "sheet_steps.py")]) as server:
        _type_and_run(page, server)
    saved = db_values(tmp_path, db.name, ["subject"], ["RomTable", "MmtTable"])
    assert {k: {r["value"] for r in rows} for k, rows in saved.items()} == {
        "RomTable": {1.0}, "MmtTable": {2.0}}, "each tab read its own sheet"


def _type_and_run(page, server) -> None:
    for i, (name, (_value, out)) in enumerate(TABS.items()):
        tab = api_post(server, "hypotheses", {"name": name})["pipeline_id"]
        for x, (nid, kind, label) in enumerate([
            (f"v{i}", "variableNode", "Raw"), (f"p{i}", "parameterNode", "sheet_name"),
            (f"f{i}", "functionNode", "read_sheet"), (f"o{i}", "variableNode", out),
        ]):
            _put(page, server, f"layout/{nid}", {
                "x": 260 * x, "y": 150 * (x % 2), "node_type": kind, "label": label, "pipeline_id": tab})
        _put(page, server, f"edges/a{i}", {"source": f"v{i}", "target": f"f{i}", "target_handle": "in__signal"})
        _put(page, server, f"edges/b{i}", {"source": f"p{i}", "target": f"f{i}", "target_handle": "in__sheet"})
        _put(page, server, f"edges/c{i}", {"source": f"f{i}", "target": f"o{i}"})

    open_canvas(page, server, min_nodes=0)
    _open_tab(page, "ROM tab")
    _type(page, "ROM")
    _open_tab(page, "MMT tab")
    _type(page, "MMT")
    note = page.get_by_test_id("parameter-note")
    note.wait_for(timeout=STEP_TIMEOUT_MS)
    assert note.inner_text() == "This tab now uses only MMT. Tick ROM to use both."
    wait_canvas_settled(page)
    assert _ticked(page) == {"MMT": True, "ROM": False}
    assert "ROM (ROM tab)" in canvas_node(page, "parameterNode", "sheet_name").inner_text()
    screenshot(page, server, "values-per-tab-mmt")

    assert run(page, server, "read_sheet")["success"] is True
    _open_tab(page, "ROM tab")
    select_node(canvas_node(page, "parameterNode", "sheet_name"))
    assert _ticked(page) == {"ROM": True, "MMT": False}
    assert run(page, server, "read_sheet")["success"] is True

    assert page.smoke_errors == [], page.smoke_errors
