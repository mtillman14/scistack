"""The Derived keys window, in a real browser: the ONE place a derived key
is made, edited and deleted, and a plot that uses the project's keys
(.claude/plan-derived-keys-window.md).

An EMG struct with one field per sided muscle (LHAM, RHAM, LRF, RRF), one
record per gait cycle, and ``Side``, a label per cycle (L, R).

All four tabs are driven here: Muscle from Emg's column names (picked on the
graph), Half typed against ``cycle``, Side a recorded variable as a key
(picked on the graph), OnLeft a where= (``Side == "L"``). Then a plot of Emg:
every key starts in "Not used", is used with a click, and an edit in the
window (opened from the key board) shows in the open plot at once.

Each muscle on its own leg's gait cycles is test_plot_key_comparison_journey.py.

Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_keys_agree_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS, board, figures_by, gui_server, key_saved, keys_tab, node, not_used, open_canvas, open_keys_window, page,
    screenshot, seed, stored_keys, type_and_save, unuse_key, use_key,
)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class Emg(BaseVariable):
        pass


    class Side(BaseVariable):
        """Which leg each gait cycle belongs to."""


    class EmgCount(BaseVariable):
        pass


    class SideCopy(BaseVariable):
        pass


    # One step per variable, so each is a node of the pipeline canvas.
    def emg_count(emg):
        return float(len(emg))


    def side_copy(side):
        return str(side)
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from combine_steps import Emg, EmgCount, Side, SideCopy, emg_count, side_copy

    db = configure_database({db!r}, ["subject", "cycle"])
    for s in ("1", "2"):
        for k, c in enumerate(("1", "2", "3", "4")):
            where = dict(subject=s, cycle=c)
            Side.save("L" if k % 2 == 0 else "R", **where)
            Emg.save({{
                "LHAM": np.full(8, 1.0), "RHAM": np.full(8, 2.0),
                "LRF": np.full(8, 3.0), "RRF": np.full(8, 4.0),
            }}, **where)
    every = dict(subject=[], cycle=[])
    for_each(emg_count, {{"emg": Emg}}, [EmgCount], **every)
    for_each(side_copy, {{"side": Side}}, [SideCopy], **every)
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("combine")
    (project / "combine_steps.py").write_text(MODULE)
    db = project / "combine.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "combine_steps.py")]) as srv:
        yield srv


#: The key board, the window and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const all = id => [...document.querySelectorAll(`[data-testid="${id}"]`)].filter(visible)
  const q = id => all(id)[0] || null
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  return {
    board: (b => (b ? {
      keys: b.dataset.order ? b.dataset.order.split(',') : [],
      figures: [...b.querySelectorAll('[data-testid="board-chip"][data-row="figure"]')].map(c => c.dataset.key),
    } : null))(document.querySelector('[data-testid="key-board"]')),
    notUsed: all('board-unused-chip').map(c => c.dataset.key),
    keep: Object.fromEntries(all('where-key-keep').map(el => [el.dataset.key, el.value])),
    pager: (document.body.innerText.match(/[0-9]+ of [0-9]+/) || [null])[0],
    // The editors the window replaced: none of them is in the page.
    replaced: ['layer-derived-keys', 'comparison-keys', 'key-comparisons', 'grouping-add', 'key-order'].filter(id => document.querySelector(`[data-testid="${id}"]`)),
    dialog: q('derived-keys-dialog') ? {
      error: q('derived-keys-error') ? q('derived-keys-error').textContent.trim() : null,
      tabs: Object.fromEntries(all('derived-keys-tab').map(t => [t.dataset.kind, t.textContent.trim()])),
      tab: q('derived-keys-list').dataset.kind,
      items: all('derived-keys-item').map(i => i.dataset.key),
      selected: q('derived-keys-detail').dataset.key,
      name: q('derived-key-name') ? q('derived-key-name').value : null,
      levels: Object.fromEntries(all('derived-key-level').map(c => [c.dataset.level, c.value])),
      palette: all('derived-key-palette').map(c => c.dataset.key),
    } : null,
    figure: plot ? { title: ((plot.layout.title || {}).text) || null, traces: plot.data.length } : null,
  }
}"""


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"keys-{step}")
    log.info("[keys dom] %s: %s", step, json.dumps(seen))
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


MUSCLE = {"LHAM": "HAM", "RHAM": "HAM", "LRF": "RF", "RRF": "RF"}
HALF = {"1": "early", "2": "early", "3": "late", "4": "late"}


def _level(dialog, level: str):
    return dialog.locator(f'[data-testid="derived-key-level"][data-level="{level}"]')


def _refused(page, action) -> str:
    """Do ``action``, which the project refuses (400): the window says why."""
    with page.expect_response(lambda r: "/api/schema/derived-keys" in r.url and r.request.method == "POST", timeout=STEP_TIMEOUT_MS) as reply:
        action()
    assert reply.value.status == 400, reply.value.text()[:500]
    wait(page, "d.dialog && d.dialog.error")
    return page.evaluate(DOM)["dialog"]["error"]


def test_keys_are_made_in_one_window_and_a_plot_uses_the_projects(page, server):
    page.on("console", lambda m: ("[derived keys]" in m.text or "[Plot Studio]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    assert stored_keys(server) == {}, "a fresh project stores none"

    # --- tab 1, From column names: Muscle, off Emg's columns -------------------
    dialog = open_keys_window(page)
    seen = dom(page, server, "1-open")
    assert seen["dialog"]["tab"] == "columns" and seen["dialog"]["items"] == []
    assert seen["dialog"]["tabs"] == {
        "columns": "From column names (0)", "where": "where= (0)", "variable": "Categorical variables (0)", "typed": "Typed by hand (0)",
    }
    dialog.get_by_test_id("derived-keys-new").click()
    dialog.get_by_test_id("derived-key-name").fill("Muscle")
    # The variable is picked on the pipeline graph, not in a dropdown.
    dialog.get_by_test_id("derived-key-pick-variable").click()
    picker = page.get_by_test_id("dag-picker")
    emg = picker.locator('[data-testid="variable-pick-node"][data-variable="Emg"]')
    emg.wait_for(timeout=STEP_TIMEOUT_MS)
    assert emg.get_attribute("data-ready") == "1"
    assert picker.locator('[data-testid="variable-pick-node"][data-variable="Side"]').get_attribute("data-ready") == "0", "a single value has no column names"
    with key_saved(page) as saved:
        emg.click()
    assert saved.value.status == 200, saved.value.text()[:1000]
    picker.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    wait(page, "d.dialog.items.join() === 'Muscle' && d.dialog.selected === 'Muscle'")
    assert page.evaluate(DOM)["dialog"]["levels"] == {c: c for c in MUSCLE}, "a new key starts with every column as its own level"
    for column, level in MUSCLE.items():
        type_and_save(page, _level(dialog, column), level)
    assert stored_keys(server)["Muscle"]["levels"] == MUSCLE and stored_keys(server)["Muscle"]["kind"] == "columns"

    # --- tab 4, Typed by hand: Half, typed against cycle ------------------------
    keys_tab(dialog, "typed")
    dialog.get_by_test_id("derived-keys-new").click()
    dialog.get_by_test_id("derived-key-name").fill("Half")
    with key_saved(page) as saved:
        dialog.get_by_test_id("derived-key-source").select_option("cycle")
    assert saved.value.status == 200, saved.value.text()[:1000]
    wait(page, "d.dialog.items.join() === 'Half' && d.dialog.selected === 'Half'")
    for cycle, half in HALF.items():
        type_and_save(page, _level(dialog, cycle), half)
    stored = stored_keys(server)
    assert (stored["Half"]["kind"], stored["Half"]["source"], stored["Half"]["levels"]) == ("typed", "cycle", HALF)

    # A name that is a schema key is refused, said in the window, and the
    # stored name is shown again.
    name = dialog.get_by_test_id("derived-key-name")
    said = _refused(page, lambda: (name.fill("subject"), name.press("Enter")))
    log.info("[keys] a taken name: %s", said)
    wait(page, "d.dialog.name === 'Half'")
    assert set(stored_keys(server)) == {"Half", "Muscle"}

    # --- tab 3, Categorical variables: Side, picked on the graph ----------------
    keys_tab(dialog, "variable")
    dialog.get_by_test_id("derived-keys-new").click()
    picker = page.get_by_test_id("dag-picker")
    picker.locator(".react-flow__node-variableNode").filter(has_text="Side").filter(has_not_text="SideCopy").first.click()
    picker.locator('input[type="checkbox"]').first.check()
    try:
        picker.get_by_role("button", name="Apply (1)").wait_for(timeout=15_000)
    except Exception as exc:
        shot = screenshot(page, server, "keys-picker-stuck")
        raise AssertionError(f"the picker never offered Apply (1): {picker.inner_text()[:1500]!r}; screenshot {shot}") from exc
    with key_saved(page) as saved:
        picker.get_by_role("button", name="Apply (1)").click()
    assert saved.value.status == 200, saved.value.text()[:1000]
    wait(page, "d.dialog.items.join() === 'Side'")
    side = stored_keys(server)["Side"]
    assert side["kind"] == "variable" and (side["variable"]["variable"], side["variable"]["column"]) == ("Side", None), side

    # --- tab 2, where=: OnLeft, a formula and a name per outcome ----------------
    keys_tab(dialog, "where")
    dialog.get_by_test_id("derived-keys-new").click()
    dialog.get_by_test_id("derived-key-name").fill("OnLeft")
    seen = dom(page, server, "2-where-new")
    # Schema keys and the keys of the other three tabs; never a where=.
    assert sorted(seen["dialog"]["palette"]) == ["Half", "Muscle", "Side", "cycle", "subject"], seen["dialog"]["palette"]
    # A formula that is not one comparison is refused, in words.
    formula = dialog.get_by_test_id("derived-key-formula")
    said = _refused(page, lambda: (formula.fill("Side"), formula.press("Enter")))
    log.info("[keys] not a formula: %s", said)
    assert "OnLeft" not in stored_keys(server)
    formula = dialog.get_by_test_id("derived-key-formula")
    type_and_save(page, formula, 'Side == "L"')
    wait(page, "d.dialog.items.join() === 'OnLeft' && d.dialog.selected === 'OnLeft'")
    on_left = stored_keys(server)["OnLeft"]
    assert on_left["kind"] == "where" and on_left["levels"] == {"true": "True", "false": "False"}, on_left
    assert on_left["where"] == {"left": "Side", "op": "==", "right": "L", "literal": True}, on_left
    type_and_save(page, dialog.get_by_test_id("derived-key-true"), "Left")
    type_and_save(page, dialog.get_by_test_id("derived-key-false"), "Right")
    assert stored_keys(server)["OnLeft"]["levels"] == {"true": "Left", "false": "Right"}

    # A key a formula uses cannot be deleted: the window says which formula.
    keys_tab(dialog, "variable")
    with page.expect_response(lambda r: "/api/schema/derived-keys/delete" in r.url, timeout=STEP_TIMEOUT_MS) as reply:
        dialog.get_by_test_id("derived-key-delete").click()
    assert reply.value.status == 400, reply.value.text()[:500]
    wait(page, "d.dialog.error && d.dialog.error.includes('OnLeft')")
    assert "Side" in stored_keys(server)

    # Closed and opened again: what is shown is what is stored.
    page.get_by_test_id("derived-keys-close").click()
    dialog = open_keys_window(page)
    wait(page, "d.dialog.items.join() === 'Muscle'")
    seen = dom(page, server, "3-reopened")
    assert seen["dialog"]["tabs"] == {
        "columns": "From column names (1)", "where": "where= (1)", "variable": "Categorical variables (1)", "typed": "Typed by hand (1)",
    }
    assert seen["dialog"]["levels"] == MUSCLE
    page.get_by_test_id("derived-keys-close").click()

    # --- a plot: every key of the project starts in "Not used" ------------------
    node(page, "variable", "Emg").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.board && d.notUsed.length === 4")
    seen = dom(page, server, "4-plot-opened")
    assert sorted(seen["notUsed"]) == ["Half", "Muscle", "OnLeft", "Side"]
    assert not {"Half", "Muscle", "OnLeft", "Side"} & set(seen["board"]["keys"]), "a key not used is not on the board"
    assert seen["replaced"] == [], "the plot has no key editor of its own"

    # Used with a click; then it is a chip like any key. One figure per muscle.
    used = use_key(page, "Muscle")
    sent = _sent(used)
    assert sent["uses"] == ["Muscle"] and not sent.get("derived_keys"), "the plot stores the NAME, the project the definition"
    moved = figures_by(page, ["Muscle"])
    assert moved is not None, "Muscle was not a figure each before"
    body = _body(moved)
    sent = _sent(moved)
    assert sent["figure_by"] == ["Muscle"] and sent["uses"] == ["Muscle"] and not sent.get("derived_keys"), sent
    assert body["figure_count"] == 2, "HAM and RF"
    wait(page, "d.pager === '1 of 2' && d.figure && /HAM/.test(d.figure.title)")
    assert sorted(page.evaluate(DOM)["notUsed"]) == ["Half", "OnLeft", "Side"]

    # --- an edit in the window shows in the open plot at once -------------------
    dialog = open_keys_window(page, "board")
    wait(page, "d.dialog.selected === 'Muscle'")
    for column in ("LRF", "RRF"):
        type_and_save(page, _level(dialog, column), "HAM")
    # Every muscle is HAM now: one figure, with no edit in the plot.
    wait(page, "d.pager !== '1 of 2' && d.figure && /HAM/.test(d.figure.title)")
    dom(page, server, "5-edited-live")
    for column in ("LRF", "RRF"):
        type_and_save(page, _level(dialog, column), "RF")
    wait(page, "d.pager === '1 of 2'")
    page.get_by_test_id("derived-keys-close").click()

    # --- a where key: used, one outcome kept, the outcome renamed ----------------
    used = use_key(page, "OnLeft")
    assert _sent(used)["uses"] == ["Muscle", "Side", "OnLeft"], "the key its formula reads is used with it"
    _body(used)
    # Side is on the board now, not in "Not used".
    wait(page, "d.board.keys.includes('Side') && d.board.keys.includes('OnLeft') && d.notUsed.join() === 'Half'")
    keep = page.locator('[data-testid="where-key-keep"][data-key="OnLeft"]')
    with _resolving(page, '"include":["Left"]') as resolved:
        keep.select_option("true")
    _body(resolved.value)
    assert _sent(resolved.value)["filters"] == [{"column": "OnLeft", "include": ["Left"]}]
    wait(page, "d.keep.OnLeft === 'true'")
    dialog = open_keys_window(page, "board")
    keys_tab(dialog, "where")
    # Renamed in the window: the plot's filter named the old outcome and
    # would keep no row, so it is dropped (every row again).
    with _resolving(page, '"filters":[]') as resolved:
        type_and_save(page, dialog.get_by_test_id("derived-key-true"), "Port")
    _body(resolved.value)
    page.get_by_test_id("derived-keys-close").click()
    wait(page, "d.keep.OnLeft === ''")
    assert [o.strip() for o in keep.locator("option").all_inner_texts()] == ["OnLeft: all rows", "OnLeft: only Port", "OnLeft: only Right"]

    # --- back to "Not used": the plot lets go, the project keeps it --------------
    gone = unuse_key(page, "OnLeft")
    _body(gone)
    sent = _sent(gone)
    assert sent["uses"] == ["Muscle", "Side"] and sent["figure_by"] == ["Muscle"], sent
    # Side was placed by the user's click too: it stays until it is taken out itself.
    wait(page, "!d.board.keys.includes('OnLeft') && d.board.keys.includes('Side') && d.notUsed.slice().sort().join() === 'Half,OnLeft'")
    assert set(stored_keys(server)) == {"Half", "Muscle", "OnLeft", "Side"}
    dom(page, server, "6-not-used-again")
    assert page.smoke_errors == [], page.smoke_errors
