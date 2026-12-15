"""Each sided muscle on its own leg's gait cycles, in a real browser: a
where= key of the project (``OwnLeg``: ``MuscleSide == side``) and the key
board's "Only where" (.claude/plan-derived-keys-window.md).

The user's case (2026-12-13): ``EmgNorm`` holds one column per sided muscle
(LHAM, RHAM) for every gait cycle, and which leg a cycle is lives in
``Segmented.side``, a text column of ANOTHER variable at the same location.
Wanted: one figure per muscle, coloured by the muscle's side, where the L
line is LHAM on left cycles only and the R line RHAM on right cycles only.

Cycles 1 and 3 are left, 2 and 4 right. LHAM is 1 on a left cycle and 11 on
a right one; RHAM is 2 on a left cycle and 12 on a right one. So the HAM
figure's lines are

    every row                  L 6   R 7    (each muscle over both legs' cycles)
    only where OwnLeg is True  L 1   R 12   (each muscle on its own leg's cycles)
    only where it is False     L 11  R 2    (each muscle on the other leg's)

The numbers on screen say which rule ran. The where= is DEFINED in the
Derived keys window (the formula, a name per outcome); which rows a plot
keeps is chosen on its key board, for the figure or for one layer.

Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_key_comparison_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS, board, board_move, figures_by, gui_server, key_saved, keys_tab, make_key, node, open_canvas, open_keys_window,
    page, screenshot, seed, server_log_lines, stored_keys, type_and_save, unuse_key, use_key,
)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class EmgNorm(BaseVariable):
        pass


    class Segmented(BaseVariable):
        """Per gait cycle: which leg it is (side) and where it starts."""


    class EmgCount(BaseVariable):
        pass


    class SegCount(BaseVariable):
        pass


    # One step per variable, so each is a node of the pipeline canvas.
    def emg_count(emg):
        return float(len(emg))


    def seg_count(segmented):
        return 1.0
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from compare_steps import EmgNorm, EmgCount, Segmented, SegCount, emg_count, seg_count

    db = configure_database({db!r}, ["subject", "cycle"])
    for s in ("1", "2"):
        for k, c in enumerate(("1", "2", "3", "4")):
            where = dict(subject=s, cycle=c)
            right = k % 2 == 1
            Segmented.save({{"side": "R" if right else "L", "startIdx": float(100 * k)}}, **where)
            EmgNorm.save({{
                "LHAM": np.full(8, 11.0 if right else 1.0),
                "RHAM": np.full(8, 12.0 if right else 2.0),
            }}, **where)
    every = dict(subject=[], cycle=[])
    for_each(emg_count, {{"emg": EmgNorm}}, [EmgCount], **every)
    for_each(seg_count, {{"segmented": Segmented}}, [SegCount], **every)
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("compare")
    (project / "compare_steps.py").write_text(MODULE)
    db = project / "compare.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "compare_steps.py")]) as srv:
        yield srv


#: The key board and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const all = id => [...document.querySelectorAll(`[data-testid="${id}"]`)].filter(visible)
  const q = id => all(id)[0] || null
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  const nums = a => Array.from(a || []).map(v => (typeof v === 'number' ? Math.round(v * 1e6) / 1e6 : v))
  return {
    colourBy: q('layer-colour-by') ? q('layer-colour-by').value : null,
    // The selected layer's half of the key board: [key, is it a line each (true) or averaged (false)].
    groupBy: [...document.querySelectorAll('[data-testid="board-chip"]')].filter(b => b.dataset.row === 'mark' || b.dataset.row === 'average').map(b => [b.dataset.key, b.dataset.row === 'mark']),
    notUsed: all('board-unused-chip').map(c => c.dataset.key),
    keep: Object.fromEntries(all('where-key-keep').map(el => [el.dataset.key, el.value])),
    layerKeep: Object.fromEntries(all('layer-rows-keep').map(el => [el.dataset.key, el.value])),
    // The editors the window replaced: none of them is in the page.
    replaced: ['layer-derived-keys', 'comparison-keys', 'key-comparisons', 'key-comparison-add'].filter(id => document.querySelector(`[data-testid="${id}"]`)),
    dialogError: q('derived-keys-error') ? q('derived-keys-error').textContent.trim() : null,
    items: all('derived-keys-item').map(i => i.dataset.key),
    notes: all('layer-notes').map(n => n.textContent.trim()),
    figure: plot ? {
      title: ((plot.layout.title || {}).text) || null,
      // Each legend entry's line: the distinct heights it is drawn at.
      lines: Object.fromEntries(plot.data.filter(t => t.name && t.showlegend !== false && (t.y || []).length).map(t => [t.name, [...new Set(nums(t.y))]])),
      colours: Object.fromEntries(plot.data.filter(t => t.name && t.showlegend !== false && (t.y || []).length).map(t => [t.name, (t.line || {}).color || null])),
    } : null,
  }
}"""


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"compare-{step}")
    log.info("[compare dom] %s: %s", step, json.dumps(seen))
    return seen


def wait(page, condition: str) -> None:
    try:
        page.wait_for_function(f"(js) => {{ const d = eval(js)(); return {condition} }}", arg=DOM, timeout=30_000)
    except Exception as exc:
        raise AssertionError(f"never true: {condition}\ndom: {json.dumps(page.evaluate(DOM))}") from exc


def _body(response) -> dict:
    assert response.status == 200, response.text()[:2000]
    body = response.json()
    assert body.get("ok") is True, body.get("error")
    return body


def _sent(response) -> dict:
    return json.loads(response.request.post_data or "{}").get("spec", {})


def _resolving(page, needle: str = ""):
    return page.expect_response(
        lambda r: "/api/plot/resolve" in r.url and needle in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS
    )


MUSCLE = {"LHAM": "HAM", "RHAM": "HAM"}
MUSCLE_SIDE = {"LHAM": "L", "RHAM": "R"}

LINES = "d.figure && JSON.stringify([(d.figure.lines.L || [])[0], (d.figure.lines.R || [])[0]])"


def _says(page, text: str) -> None:
    """Wait until the page says ``text`` (the caption lands with its figure)."""
    try:
        page.wait_for_function("text => document.body.innerText.includes(text)", arg=text, timeout=30_000)
    except Exception as exc:
        raise AssertionError(f"the page never said {text!r}: {page.inner_text('body')[-600:]}") from exc


def _only_muscle_side_is_a_line(page) -> None:
    """MuscleSide alone in "Separate lines"; every other key of the layer averaged."""
    for _ in range(8):
        change = next(((key, is_line) for key, is_line in page.evaluate(DOM)["groupBy"] if is_line != (key == "MuscleSide")), None)
        if change is None:
            return
        _body(board_move(page, change[0], "mark" if change[0] == "MuscleSide" else "average"))
    raise AssertionError(f"the layer's rows never settled: {page.evaluate(DOM)['groupBy']}")


def test_each_muscle_on_its_own_legs_cycles_is_a_where_key_and_one_select(page, server):
    page.on("console", lambda m: ("[Plot Studio]" in m.text or "[derived keys]" in m.text) and log.info("[browser] %s", m.text))
    # The muscle and its side, read off the column names: project keys.
    make_key(server, kind="columns", name="Muscle", levels=MUSCLE)
    make_key(server, kind="columns", name="MuscleSide", levels=MUSCLE_SIDE)
    open_canvas(page, server)
    node(page, "variable", "EmgNorm").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.notUsed.includes('Muscle') && d.notUsed.includes('MuscleSide')")
    assert page.evaluate(DOM)["replaced"] == [], "the plot defines no key and no where= of its own"

    # One figure per muscle; a line per MuscleSide, coloured by it.
    _body(use_key(page, "Muscle"))
    _body(use_key(page, "MuscleSide"))
    moved = figures_by(page, ["Muscle"])
    assert moved is not None, "Muscle was not a figure each before"
    _body(moved)
    sent = _sent(moved)
    assert sent["figure_level"] == "Muscle" and sent["figure_by"] == ["Muscle"], sent
    _only_muscle_side_is_a_line(page)
    seen = board(page)
    assert seen["rows"]["figure"] == ["Muscle"] and seen["rows"]["mark"] == ["MuscleSide"] and seen["rows"]["panel"] == [], seen
    if page.evaluate(DOM)["colourBy"] != "key:MuscleSide":
        with _resolving(page, '"colour_by":"MuscleSide"') as resolved:
            page.get_by_test_id("layer-colour-by").select_option("key:MuscleSide")
        _body(resolved.value)
    wait(page, f"{LINES} === '[6,7]'")
    before = dom(page, server, "1-no-where")
    assert "HAM" in before["figure"]["title"], before["figure"]
    assert before["figure"]["lines"] == {"L": [6], "R": [7]}, "each muscle averaged over both legs' cycles"
    assert before["figure"]["colours"]["L"] != before["figure"]["colours"]["R"], "coloured by MuscleSide"

    # --- the window, opened from the key board ----------------------------------
    # Which leg a cycle is: Segmented's column side, picked on the graph.
    dialog = open_keys_window(page, "board")
    keys_tab(dialog, "variable")
    dialog.get_by_test_id("derived-keys-new").click()
    picker = page.get_by_test_id("dag-picker")
    picker.locator(".react-flow__node-variableNode").filter(has_text="Segmented").first.click()
    side = picker.locator("label").filter(has_text="side").locator('input[type="checkbox"]')
    try:
        side.first.wait_for(timeout=30_000)
    except Exception as exc:
        shot = screenshot(page, server, "compare-picker-stuck")
        raise AssertionError(f"Segmented's columns were never listed: {picker.inner_text()[:1500]!r}; screenshot {shot}") from exc
    assert picker.locator("label").filter(has_text="startIdx").locator('input[type="checkbox"]').count() == 0, "a numeric column is not a key"
    side.first.check()
    with key_saved(page) as saved:
        picker.get_by_role("button", name="Apply (1)").click()
    assert saved.value.status == 200, saved.value.text()[:1000]
    wait(page, "d.items.join() === 'side'")
    held = stored_keys(server)["side"]
    assert held["kind"] == "variable" and (held["variable"]["variable"], held["variable"]["column"]) == ("Segmented", "side"), held

    # The where=: a name and a formula over the two keys.
    keys_tab(dialog, "where")
    dialog.get_by_test_id("derived-keys-new").click()
    dialog.get_by_test_id("derived-key-name").fill("OwnLeg")
    type_and_save(page, dialog.get_by_test_id("derived-key-formula"), "MuscleSide == side")
    wait(page, "d.items.join() === 'OwnLeg'")
    own = stored_keys(server)["OwnLeg"]
    assert own["where"] == {"left": "MuscleSide", "op": "==", "right": "side", "literal": False}, own
    assert own["levels"] == {"true": "True", "false": "False"}, "the outcomes start as True and False"
    page.get_by_test_id("derived-keys-close").click()

    # A new key changes nothing in the open plot: it is in "Not used".
    wait(page, f"d.notUsed.includes('OwnLeg') && d.notUsed.includes('side') && {LINES} === '[6,7]'")

    # --- used: the key, and the key its formula reads ---------------------------
    used = use_key(page, "OwnLeg")
    _body(used)
    sent = _sent(used)
    # The key its formula reads is used with it, in its own right.
    assert sent["uses"] == ["Muscle", "MuscleSide", "side", "OwnLeg"], sent["uses"]
    assert not sent.get("derived_keys") and not sent.get("key_matches") and not sent.get("factor_variables"), "the plot stores names only"
    wait(page, "!d.notUsed.includes('side') && 'OwnLeg' in d.keep")
    _only_muscle_side_is_a_line(page)
    wait(page, f"{LINES} === '[6,7]' && d.keep.OwnLeg === ''")
    said = server_log_lines(server, r"compared with")
    log.info("[compare] server said: %s", said)
    assert "OwnLeg = (MuscleSide compared with side): 8 True, 8 False, 0 left out" in said

    # "Only where": each muscle on its own leg's cycles, in one select.
    keep = page.locator('[data-testid="where-key-keep"][data-key="OwnLeg"]')
    with _resolving(page, '"include":["True"]') as resolved:
        keep.select_option("true")
    _body(resolved.value)
    assert _sent(resolved.value)["filters"] == [{"column": "OwnLeg", "include": ["True"]}]
    wait(page, f"{LINES} === '[1,12]'")
    seen = dom(page, server, "2-own-leg")
    assert seen["figure"]["lines"] == {"L": [1], "R": [12]}, "LHAM on left cycles, RHAM on right cycles"
    assert seen["figure"]["colours"] == before["figure"]["colours"], "still coloured by MuscleSide, the same colours"
    assert not seen["notes"], seen["notes"]
    placed = board(page)["rows"]
    assert placed["figure"] == ["Muscle"] and placed["mark"] == ["MuscleSide"] and placed["panel"] == [], placed
    _says(page, "Only where: OwnLeg = True")

    # The other outcome: each muscle on the other leg's cycles.
    with _resolving(page, '"include":["False"]') as resolved:
        keep.select_option("false")
    _body(resolved.value)
    wait(page, f"{LINES} === '[11,2]'")
    _says(page, "Only where: OwnLeg = False")
    dom(page, server, "3-other-leg")

    # --- the formula edited in the window: the open plot follows ---------------
    # != swaps what True means; the plot still keeps "False", now the own leg.
    dialog = open_keys_window(page, "board")
    keys_tab(dialog, "where")
    type_and_save(page, dialog.get_by_test_id("derived-key-formula"), "MuscleSide != side")
    wait(page, f"{LINES} === '[1,12]'")
    type_and_save(page, dialog.get_by_test_id("derived-key-formula"), "MuscleSide == side")
    wait(page, f"{LINES} === '[11,2]'")
    # A formula cannot read the key itself, or a key that is not there.
    formula = dialog.get_by_test_id("derived-key-formula")
    with page.expect_response(lambda r: r.url.endswith("/api/schema/derived-keys") and r.request.method == "POST", timeout=STEP_TIMEOUT_MS) as reply:
        formula.fill("MuscleSide == nothing")
        formula.press("Enter")
    assert reply.value.status == 400, reply.value.text()[:500]
    wait(page, "d.dialogError && d.dialogError.includes('nothing')")
    assert stored_keys(server)["OwnLeg"]["formula"] == "MuscleSide == side", "a refused formula is not stored"
    # An outcome renamed: the plot's filter named the old one, so it is dropped.
    with _resolving(page, '"filters":[]') as resolved:
        type_and_save(page, dialog.get_by_test_id("derived-key-false"), "Contra")
    _body(resolved.value)
    page.get_by_test_id("derived-keys-close").click()
    wait(page, f"{LINES} === '[6,7]' && d.keep.OwnLeg === ''")
    assert "Only where:" not in page.inner_text("body"), "no caption while every row is plotted"
    with _resolving(page, '"include":["Contra"]') as resolved:
        keep.select_option("false")
    _body(resolved.value)
    wait(page, f"{LINES} === '[11,2]'")
    _says(page, "Only where: OwnLeg = Contra")
    with _resolving(page, '"filters":[]') as resolved:
        keep.select_option("")
    _body(resolved.value)
    wait(page, f"{LINES} === '[6,7]'")

    # --- ONE layer's rows ("Rows", on the key board's layer half) --------------
    assert board(page)["layer"] == "EmgNorm", board(page)
    rows = page.locator('[data-testid="layer-rows-keep"][data-key="OwnLeg"]')
    with _resolving(page, '"where"') as resolved:
        rows.select_option("true")
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["layers"][0]["where"] == [{"column": "OwnLeg", "include": ["True"]}], sent["layers"][0]
    assert sent["filters"] == [], "the layer's own filter is not the figure's"
    wait(page, f"{LINES} === '[1,12]'")
    _says(page, "Only where: EmgNorm: OwnLeg = True")
    with _resolving(page) as resolved:
        rows.select_option("")
    _body(resolved.value)
    assert "where" not in _sent(resolved.value)["layers"][0]
    wait(page, f"{LINES} === '[6,7]'")

    # --- back to "Not used": the plot lets go of it, the project keeps it ------
    with _resolving(page, '"include":["True"]') as resolved:
        keep.select_option("true")
    _body(resolved.value)
    gone = unuse_key(page, "OwnLeg")
    _body(gone)
    sent = _sent(gone)
    assert sent["uses"] == ["Muscle", "MuscleSide", "side"] and sent["filters"] == [], "its filter went with it; side stays, used in its own right"
    wait(page, f"{LINES} === '[6,7]' && d.notUsed.includes('OwnLeg') && !d.notUsed.includes('side')")
    assert "OwnLeg" in stored_keys(server)
    dom(page, server, "4-not-used")
    assert page.smoke_errors == [], page.smoke_errors


def test_the_window_lists_a_where_key_and_deletes_it(page, server):
    """Header, ⋯ > Derived keys, the where= tab: a key is listed with its
    formula, and "Delete key" removes it from the project."""
    make_key(server, kind="where", name="FirstCycle", formula='cycle == "1"', true="First", false="Later")
    open_canvas(page, server)
    dialog = open_keys_window(page)
    keys_tab(dialog, "where")
    listed = dialog.locator('[data-testid="derived-keys-item"][data-key="FirstCycle"]')
    listed.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "cycle ==" in listed.inner_text(), listed.inner_text()
    listed.click()
    assert dialog.get_by_test_id("derived-key-true").input_value() == "First"
    assert dialog.get_by_test_id("derived-key-false").input_value() == "Later"
    screenshot(page, server, "window-where-key")
    with page.expect_response(lambda r: "/api/schema/derived-keys/delete" in r.url, timeout=STEP_TIMEOUT_MS) as deleted:
        dialog.get_by_test_id("derived-key-delete").click()
    assert deleted.value.status == 200, deleted.value.text()[:500]
    assert "FirstCycle" not in [key["name"] for key in deleted.value.json()["keys"]]
    listed.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == [], page.smoke_errors
