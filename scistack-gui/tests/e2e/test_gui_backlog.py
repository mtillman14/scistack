"""Browser regression tests for older "pytest passes, GUI unchecked" items
(grug follow-up 5). Each names its item in docs/gui-manual-testing-todo.md.

Only what the browser GUI can reach. Extension-only steps (VS Code commands,
opening a file in the editor, separate VS Code tabs) stay on the manual list.

The project is a real one (scistack.toml + an entities file), so the palette
can delete a declaration and undo can bring it back.

Opt-in: see gui_e2e.py.
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import click, gui_server, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

STEPS = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class BacklogRaw(BaseVariable):
        pass


    class BacklogOut(BaseVariable):
        pass


    def backlog_double(signal):
        return np.asarray(signal, dtype=float) * 2.0
    '''
)

#: SpareVar is declared only here and is on no canvas, so it is deletable.
ENTITIES = 'variables = ["SpareVar"]\n'

CONFIG = textwrap.dedent(
    '''
    modules = ["backlog_steps.py"]
    entities_file = "scistack_entities.toml"
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from backlog_steps import BacklogOut, BacklogRaw, backlog_double

    db = configure_database({db!r}, ["subject"])
    for s in ("1", "2"):
        BacklogRaw.save(np.arange(5.0), subject=s)
    for_each(backlog_double, {{"signal": BacklogRaw}}, [BacklogOut], subject=[])
    db.close()
    print("SEEDED")
    '''
)

#: GitHub #28 hid these entry points behind frontend switches (hide, don't
#: delete); the data view replaces them. The tests stay for when a switch
#: flips back on.
HIDDEN_EXPECTED = pytest.mark.skip(
    reason="Expected locations is hidden: SHOW_EXPECTED_LOCATIONS = false "
    "(frontend/src/components/Expectation/expectationTypes.ts, GitHub #28)"
)
HIDDEN_LEGACY = pytest.mark.skip(
    reason="Coverage is hidden: SHOW_LEGACY_DATA_ENTRIES = false "
    "(frontend/src/components/DataView/openDataView.ts, GitHub #28)"
)

STATUSES = {"present", "missing_unexpected", "present_unexpected", "missing_expected", "excluded"}


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("backlog")
    (project / "backlog_steps.py").write_text(STEPS)
    (project / "scistack_entities.toml").write_text(ENTITIES)
    (project / "scistack.toml").write_text(CONFIG)
    db = project / "backlog.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--project", str(project)]) as srv:
        yield srv


def test_palette_search_narrows_the_list(page, server):
    """Item 0zzzzzzzzzzzzzzzz (palette search): typing narrows every row to
    the query; Esc clears it."""
    open_canvas(page, server)
    click(page, server, page.get_by_test_id("palette-tab-function"), "palette Functions tab")
    search = page.get_by_test_id("palette-search")
    search.fill("backlog")
    rows = page.get_by_test_id("palette-item")
    rows.first.wait_for()
    labels = [r.get_attribute("data-label") or "" for r in rows.all() if r.is_visible()]
    assert labels, "no palette row matched 'backlog'"
    assert all("backlog" in label.lower() for label in labels), labels
    search.press("Escape")
    assert search.input_value() == ""


#: Holds back delete_entity's response by 1 s, after the server has answered,
#: so the dag_updated refetch removes the palette row BEFORE the undo step is
#: pushed: the order a slow CI runner produced by chance.
_DELAY_DELETE_RESPONSE = """
const fetch0 = window.fetch;
window.fetch = async (...args) => {
  const response = await fetch0(...args);
  const url = String(args[0]?.url ?? args[0]);
  if (url.includes('/entities/delete')) await new Promise(r => setTimeout(r, 1000));
  return response;
};
"""


def test_palette_delete_then_undo_restores_the_file(page, server):
    """Item 0zzzzzzzzzzzzzzzz steps 4-5, as the sidebar Delete (GitHub #26):
    right-click → Delete… on a declaration-only variable removes exactly that
    entry from the entities file; Ctrl/Cmd+Z puts the file back byte for byte.

    The row vanishing does NOT mean the step is on the undo stack:
    delete_entity broadcasts dag_updated before its own response, and the
    step is pushed only when that response arrives. On a slow runner the
    palette refetch won, Ctrl+Z met an empty stack, and the wait timed out
    (CI, 2026-12-14). The response is held back here so the test always takes
    that order, and Ctrl+Z waits for the ↶ button to name the step."""
    entities = server["project"] / "scistack_entities.toml"
    before = entities.read_text()
    page.add_init_script(_DELAY_DELETE_RESPONSE)
    open_canvas(page, server)
    click(page, server, page.get_by_test_id("palette-tab-variable"), "palette Variables tab")
    page.get_by_test_id("palette-search").fill("SpareVar")
    row = page.locator('[data-testid="palette-item"][data-label="SpareVar"]').first
    row.click(button="right")
    page.get_by_test_id("palette-context-delete").click()
    page.get_by_test_id("delete-confirm").click()
    row.wait_for(state="detached")
    assert "SpareVar" not in entities.read_text(), entities.read_text()

    undo = page.get_by_role("button", name="Undo")
    page.wait_for_function(
        "() => document.querySelector('button[aria-label=\"Undo\"]')?.title.startsWith('Undo: delete')"
    )
    assert undo.is_enabled(), undo.get_attribute("title")

    page.locator("body").click(position={"x": 5, "y": 5})  # focus the page, not an input
    page.keyboard.press("ControlOrMeta+z")
    page.wait_for_function(
        "() => document.querySelector('[data-testid=\"palette-item\"][data-label=\"SpareVar\"]') !== null"
    )
    assert entities.read_text() == before


@HIDDEN_EXPECTED
def test_expected_locations_lists_every_location(page, server):
    """Item 0zzzzzzzzzzzzzzzzzzzzzzz step 1: right-click a variable →
    Expected locations… shows one row per location, each with a known status.
    Both seeded subjects were computed, so both are present."""
    open_canvas(page, server)
    node(page, "variable", "BacklogOut").click(button="right")
    page.get_by_test_id("menu-expected-locations").click()
    popup = page.get_by_test_id("expected-locations-popup")
    rows = popup.get_by_test_id("expected-row")
    rows.first.wait_for()
    statuses = [r.get_attribute("data-status") for r in rows.all()]
    assert set(statuses) <= STATUSES, statuses
    assert statuses.count("present") == 2, statuses
    assert page.smoke_errors == [], page.smoke_errors


@HIDDEN_EXPECTED
def test_unmark_takes_the_mark_back(page, server):
    """Mark a location Not expected, then Unmark it. Unmark used
    window.confirm, which a VS Code webview answers False (and Playwright
    auto-dismisses), so it silently did nothing (user report 2026-11-17).
    Leaves the database as it found it."""
    open_canvas(page, server)
    node(page, "variable", "BacklogOut").click(button="right")
    page.get_by_test_id("menu-expected-locations").click()
    popup = page.get_by_test_id("expected-locations-popup")
    rows = popup.get_by_test_id("expected-row")
    rows.first.wait_for()
    first = rows.first
    assert first.get_attribute("data-status") == "present"

    first.get_by_role("button", name="Mark…").click()
    popup.get_by_role("button", name="Not expected", exact=True).click()
    popup.get_by_placeholder("Reason (required), e.g. file never recorded").fill("e2e")
    popup.get_by_role("button", name="Save mark").click()
    popup.locator('[data-testid="expected-row"][data-status="present_unexpected"]').wait_for()

    marked = popup.locator('[data-testid="expected-row"][data-status="present_unexpected"]')
    marked.get_by_test_id("row-unmark").click()
    page.get_by_test_id("app-dialog-ok").click()
    page.get_by_test_id("app-dialog").wait_for(state="detached")
    marked.wait_for(state="detached")
    statuses = [r.get_attribute("data-status") for r in rows.all()]
    assert statuses.count("present") == 2, statuses
    assert popup.get_by_test_id("row-unmark").count() == 0
    assert page.smoke_errors == [], page.smoke_errors


@HIDDEN_LEGACY
def test_coverage_has_a_row_per_subject(page, server):
    """Item 0zzzzzzzzzzzzzzzzzzzzzzz step 6: header ✅ Coverage by subject has
    one row per subject value."""
    open_canvas(page, server)
    page.get_by_test_id("coverage-button").click()
    popup = page.get_by_test_id("coverage-popup")
    popup.get_by_label("subject").check()
    rows = popup.get_by_test_id("coverage-row")
    rows.first.wait_for()
    assert rows.count() == 2, rows.count()
    assert page.smoke_errors == [], page.smoke_errors


def test_data_view_lists_every_location(page, server):
    """GitHub #28: right-click a variable → ▦ Data view replaces Expected
    locations and Coverage (both hidden). The popup is focused on that
    variable: its name in the title, its one column headed "status"
    (dataView.columnHeader, 2026-12-02), "◂ All variables" to go back, and
    one row per seeded subject."""
    open_canvas(page, server)
    node(page, "variable", "BacklogOut").click(button="right")
    click(page, server, page.get_by_test_id("menu-data-view"), "menu-data-view")
    view = page.get_by_test_id("data-view")
    rows = view.locator("tbody tr")
    rows.first.wait_for()
    assert rows.count() == 2, rows.count()
    assert view.get_by_text("Data — BacklogOut").count() == 1
    assert view.locator("thead th").filter(has_text="status").count() == 1
    assert view.get_by_role("button", name="◂ All variables").count() == 1
    assert page.smoke_errors == [], page.smoke_errors


def test_node_panel_header_and_back_to_palette(page, server):
    """Item 0zzzzzzzzzzzzzzzz (node panels) steps 1-2: selecting a node shows
    the shared header with its kind; ← Palette returns to the palette."""
    open_canvas(page, server)
    # The header corner, not the centre: a small function node's centre is
    # its Run button, and a stray run's report then covered the NEXT test's
    # canvas (CI 2026-11-16, test_plot_studio_rail_groups_all_render).
    node(page, "function", "backlog_double").click(position={"x": 8, "y": 6})
    assert page.get_by_test_id("panel-kind").is_visible()
    page.get_by_test_id("panel-back-to-palette").click()
    page.get_by_test_id("palette-search").wait_for()
    # Selecting a node must not run it (a run streams run_output first).
    page.wait_for_timeout(500)
    runs = [f for f in page.smoke_frames if f.get("type") in ("run_output", "run_done")]
    assert runs == [], f"selecting the node started a run: {runs[:2]}"


def test_plot_studio_rail_groups_all_render(page, server):
    """The Plot Studio split (grug plotstudio_split): the always-shown rail
    groups render after the move to PlotStudioRail.tsx + the state hooks."""
    open_canvas(page, server)
    node(page, "variable", "BacklogOut").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url) as described:
        click(page, server, page.get_by_test_id("open-plot-studio"), "Open Plot Studio")
    resp = described.value
    body = resp.text()
    assert resp.status == 200, body[:2000]
    # The rail renders only for an eligible variable; say why when it is not.
    try:
        payload = resp.json()
    except ValueError:
        payload = None
    if isinstance(payload, dict) and payload.get("eligible") is False:
        pytest.fail(f"BacklogOut is not plottable: {payload.get('reason')!r}")
    # Rail groups exist only in the Advanced view; a fresh studio opens in
    # Step by step.
    page.get_by_test_id("rail-tab-layers").click()
    # The three-section rail (2026-12-10): the Layers list, then these groups.
    page.get_by_test_id("layers-list").wait_for(timeout=20_000)
    for title in ("Layer", "Figure", "Not yet redesigned"):
        # Two tabs since 2026-12-13: the layer's settings, then the figure's.
        page.get_by_test_id("rail-tab-layers" if title == "Layer" else "rail-tab-figure").click()
        group = page.get_by_test_id(f"rail-group-{title}")
        try:
            group.wait_for(timeout=20_000)
        except Exception as exc:
            shot = screenshot(page, server, f"rail-group-{title}-missing")
            text = page.locator("body").inner_text()[-1500:]
            raise AssertionError(
                f"rail group {title!r} never appeared. describe: {body[:800]}\n"
                f"page text (end): {text}\nscreenshot: {shot}\nserver log: {server['log']}"
            ) from exc
    assert page.smoke_errors == [], page.smoke_errors
