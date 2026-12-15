"""Heel strikes on a trial's trace, in a real browser
(.claude/plan-axis-line-columns-events-colour.md, stages 1-3).

The user's figure (2026-12-12), clicked through and read back from the DOM:

  FilteredEmg, one figure per trial  →  "+ Add layer" → Segmented (a table
  per CYCLE: a segment trace, the heel strike's sample index, a Side label)
  →  plot type "Axis line (event marker)"  →  Columns: startHSidx only  →
  one vertical line per cycle  →  Colour by: Segmented.Side  →  the L lines
  one colour, the R lines another, both in the legend.

Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_axis_line_heel_strikes_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, board_move, figures_by, gui_server, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

#: cycle -> (heel strike sample index, side), the same in every trial.
CYCLES = {"1": (3.0, "L"), "2": (9.0, "R"), "3": (15.0, "L"), "4": (21.0, "R")}

MODULE = textwrap.dedent(
    '''
    import numpy as np
    from scidb import BaseVariable


    class FilteredEmg(BaseVariable):
        pass


    class Burst(BaseVariable):
        pass


    class Angles(BaseVariable):
        pass


    class Segmented(BaseVariable):
        pass


    class EmgLength(BaseVariable):
        pass


    class StrikeCopy(BaseVariable):
        pass


    # One step per variable, so each is a node of the pipeline canvas.
    def emg_length(emg):
        return float(len(emg))


    def strike_copy(segmented):
        return float(segmented["startHSidx"])


    # Where the muscle is "on": one true / false value per sample of the
    # trace (samples 5..9), the form a shaded region reads.
    def burst(emg):
        on = np.zeros(len(emg))
        on[5:10] = 1.0
        return on


    # A table whose COLUMN NAMES hold a joint and a side: the trace shifted
    # by 10 per joint and 1 per side, so each column is told apart.
    def angles(emg):
        emg = np.asarray(emg, dtype=float)
        return {"LHIP": emg, "RHIP": emg + 1, "LKNEE": emg + 10, "RKNEE": emg + 11}
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from strike_steps import Angles, angles, Burst, EmgLength, FilteredEmg, Segmented, StrikeCopy, burst, emg_length, strike_copy

    db = configure_database({db!r}, ["subject", "trial", "cycle"])
    cycles = {cycles!r}
    for s in ("1", "2"):
        for t in ("1", "2"):
            FilteredEmg.save(np.sin(np.linspace(0, 6, 30)) + int(t), subject=s, trial=t)
            for c, (strike, side) in cycles.items():
                Segmented.save(
                    {{"segment": np.arange(6.0) + int(c), "startHSidx": strike, "Side": side}},
                    subject=s, trial=t, cycle=c,
                )
    for_each(emg_length, {{"emg": FilteredEmg}}, [EmgLength], subject=[], trial=[])
    for_each(strike_copy, {{"segmented": Segmented}}, [StrikeCopy], subject=[], trial=[], cycle=[])
    for_each(burst, {{"emg": FilteredEmg}}, [Burst], subject=[], trial=[])
    for_each(angles, {{"emg": FilteredEmg}}, [Angles], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("strikes")
    (project / "strike_steps.py").write_text(MODULE)
    db = project / "strikes.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db), cycles=CYCLES))
    with gui_server(project, [str(db), "--module", str(project / "strike_steps.py")]) as srv:
        yield srv


#: The Layer pane and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const q = id => document.querySelector(`[data-testid="${id}"]`)
  const chips = [...document.querySelectorAll('[data-testid="board-chip"]')]
  const select = id => {
    const el = q(id)
    return el && visible(el) ? {
      value: el.value,
      text: el.selectedOptions[0] ? el.selectedOptions[0].textContent.trim() : null,
      options: [...el.options].map(o => ({ value: o.value, text: o.textContent.trim(), group: o.parentElement.tagName === 'OPTGROUP' ? o.parentElement.label : null })),
    } : null
  }
  const settings = q('layer-settings')
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  const lines = plot ? (plot.layout.shapes || []).filter(s => (s.name || '').startsWith('reference:')) : []
  return {
    rows: [...document.querySelectorAll('[data-testid="layers-list"] [data-testid="layer-row"]')].map(r => ({
      name: r.dataset.layer, kind: r.querySelector('[data-testid="layer-kind"]').textContent.trim(),
      note: Boolean(r.querySelector('[data-testid="layer-note-tag"]')), noData: r.textContent.includes('no data'),
    })),
    settingsLayer: settings ? settings.dataset.layer : null,
    plotType: select('layer-function'),
    axis: select('layer-axis'),
    colourBy: select('layer-colour-by'),
    span: select('layer-span'),
    // The key board: which keys are a figure each, and every key on it.
    figureKeys: chips.filter(c => c.dataset.row === 'figure').map(c => c.dataset.key),
    boardKeys: chips.map(c => c.dataset.key),
    columnKeys: q('layer-derived-keys') ? q('layer-derived-keys').dataset.keys : null,
    keyLevels: [...document.querySelectorAll('[data-testid="derived-key-level"]')].map(el => [el.dataset.key, el.dataset.level, el.value]),
    // The selected layer's half of the board: [key, true in "Separate lines" / false in "Averaged together"].
    groupBy: chips.filter(c => c.dataset.row === 'mark' || c.dataset.row === 'average').map(c => [c.dataset.key, c.dataset.row === 'mark']),
    pager: (document.body.innerText.match(/[0-9]+ of [0-9]+/) || [null])[0],
    title: plot && plot.layout.title ? (plot.layout.title.text || '') : '',
    colourByError: q('layer-colour-by-error') ? q('layer-colour-by-error').textContent : null,
    notes: [...document.querySelectorAll('[data-testid="layer-notes"]')].filter(visible).map(n => n.textContent.trim()),
    columns: [...document.querySelectorAll('[data-testid="layer-column"]')].map(el => [el.dataset.level, el.checked]),
    columnsSummary: q('layer-columns-summary-value') ? q('layer-columns-summary-value').textContent.trim() : null,
    picker: Boolean(q('dag-picker')),
    figure: plot ? {
      lines: lines.map(s => ({ x: s.x0, colour: s.line.color })).sort((a, b) => a.x - b.x),
      // What is PAINTED: the SVG paths Plotly drew for the shapes.
      drawnLines: plot.querySelectorAll('.shapelayer path').length,
      spans: (plot.layout.shapes || []).filter(s => (s.name || '').startsWith('reference-band:')).map(s => ({ x0: s.x0, x1: s.x1, fill: s.fillcolor, opacity: s.opacity, below: s.layer === 'below' })),
      legend: [...plot.querySelectorAll('.legend .legendtext')].map(t => t.textContent.trim()),
      traces: plot.data.filter(t => (t.y || []).length > 1).length,
    } : null,
  }
}"""


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"strikes-{step}")
    log.info("[strikes dom] %s: %s", step, json.dumps(seen))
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


def _figure_per_trial(page) -> None:
    """One figure per subject x trial: on the key board, ``subject`` and
    ``trial`` in "Separate figures" and nothing else there."""
    resolved = figures_by(page, ["subject", "trial"])
    if resolved is not None:
        sent = _sent(resolved)
        assert sent["figure_by"] == ["subject", "trial"] and sent["figure_level"] == "trial", sent
        assert _body(resolved)["figure_count"] == 4, "one figure per subject x trial"
    assert page.evaluate(DOM)["figureKeys"] == ["subject", "trial"]


def test_heel_strikes_per_cycle_on_a_trials_trace_coloured_by_side(page, server):
    page.on("console", lambda m: ("[layers]" in m.text or "[Plot Studio]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "FilteredEmg").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    _figure_per_trial(page)
    wait(page, "d.pager === '1 of 4'")  # one figure per subject x trial

    # A second layer: Segmented, drawn as an axis line.
    page.get_by_test_id("add-layer").click()
    wait(page, "d.settingsLayer === 'Layer'")
    page.get_by_test_id("layer-input-value").click()
    picker = page.get_by_test_id("dag-picker")
    picker.wait_for(timeout=STEP_TIMEOUT_MS)
    picker.locator(".react-flow__node-variableNode").filter(has_text="Segmented").click()
    picker.get_by_role("button", name="Apply").click()
    picker.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    wait(page, "d.settingsLayer === 'Segmented' && d.plotType && d.plotType.options.some(o => o.value === 'axis_line')")
    dom(page, server, "1-segmented-added")
    with _resolving(page, '"kind":"axis_line"') as resolved:
        page.get_by_test_id("layer-function").select_option("axis_line")
    _body(resolved.value)

    # Stage 1. Two columns and none picked: no line, and the layer says what to do.
    wait(page, "d.axis && d.notes.some(n => n.includes('under Columns'))")
    seen = dom(page, server, "2-axis-line-needs-a-column")
    assert seen["rows"][1] == {"name": "Segmented", "kind": "Axis line", "note": True, "noData": False}
    assert seen["figure"]["lines"] == []
    assert any("2 columns (segment, startHSidx)" in n for n in seen["notes"]), seen["notes"]

    # The Columns fold is on an axis line too: keep startHSidx only.
    page.get_by_test_id("layer-columns-summary-value").click()
    with _resolving(page, '"columns":["startHSidx"]') as resolved:
        page.locator('[data-testid="layer-column"][data-column="segment"]').uncheck()
    _body(resolved.value)

    # Stage 2. Every cycle of the trial draws its line (4, not the first one).
    strikes = sorted(v for v, _ in CYCLES.values())
    wait(page, f"d.figure && d.figure.lines.length === {len(strikes)}")
    seen = dom(page, server, "3-one-line-per-cycle")
    assert [line["x"] for line in seen["figure"]["lines"]] == strikes
    assert len({line["colour"] for line in seen["figure"]["lines"]}) == 1, "uncoloured: the trace's colour"
    assert seen["figure"]["drawnLines"] >= len(strikes), "the lines are painted, not only in the layout"
    assert not any("under Columns" in n for n in seen["notes"])
    assert seen["columnsSummary"] == "Columns: 1 of 2 (startHSidx)"
    # An axis line that draws is not tagged "no data" (it has no rows of its own).
    assert seen["rows"][1] == {"name": "Segmented", "kind": "Axis line", "note": False, "noData": False}

    # Stage 3. Colour by: the table's own Side column is offered, with the keys.
    wait(page, "d.colourBy && d.colourBy.options.some(o => o.text.startsWith('Segmented.Side'))")
    seen = dom(page, server, "4-colour-by-offers")
    assert seen["colourBy"]["value"] == "" and seen["colourBy"]["text"] == "The trace it sits on"
    keys = [o["text"] for o in seen["colourBy"]["options"] if o["group"] == "Schema keys"]
    assert keys == ["subject", "trial", "cycle"], keys
    own = [o for o in seen["colourBy"]["options"] if o["group"] == "Columns of Segmented"]
    assert [o["text"] for o in own] == ["Segmented.Side (2)"], own
    with _resolving(page, '"colour_by"') as resolved:
        page.get_by_test_id("layer-colour-by").select_option(own[0]["value"])
    sent = _sent(resolved.value)
    line = next(layer for layer in sent["layers"] if layer["kind"] == "axis_line")
    assert line["colour_by"]["variable"] == "Segmented" and line["colour_by"]["column"] == "Side", line
    _body(resolved.value)

    wait(page, "d.figure && new Set(d.figure.lines.map(l => l.colour)).size === 2 && d.figure.legend.length === 2")
    seen = dom(page, server, "5-coloured-by-side")
    colour_of = {line["x"]: line["colour"] for line in seen["figure"]["lines"]}
    by_side: dict[str, set] = {}
    for strike, side in CYCLES.values():
        by_side.setdefault(side, set()).add(colour_of[strike])
    assert all(len(colours) == 1 for colours in by_side.values()), by_side
    assert by_side["L"] != by_side["R"], "L and R are told apart"
    assert seen["figure"]["legend"] == ["Side: L", "Side: R"]
    assert seen["colourBy"]["text"] == "Segmented.Side (2)"
    assert seen["colourByError"] is None

    # Back to the trace's colour: one colour again, no legend entry left.
    with _resolving(page) as resolved:
        page.get_by_test_id("layer-colour-by").select_option("")
    assert "colour_by" not in next(l for l in _sent(resolved.value)["layers"] if l["kind"] == "axis_line")
    wait(page, "d.figure && new Set(d.figure.lines.map(l => l.colour)).size === 1 && d.figure.legend.length === 0")
    assert page.smoke_errors == [], page.smoke_errors


def test_where_the_muscle_is_on_is_shaded_across_the_trace(page, server):
    """Plan-layer-group-by-and-colour-by, 4g: an axis-line layer drawn as
    shaded regions. ``Burst`` holds a true / false value per sample (true on
    samples 5..9): one red rectangle from 4.5 to 9.5 behind each trial's
    trace, and no line."""
    page.on("console", lambda m: ("[layers]" in m.text or "[Plot Studio]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "FilteredEmg").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    _figure_per_trial(page)

    page.get_by_test_id("add-layer").click()
    wait(page, "d.settingsLayer === 'Layer'")
    page.get_by_test_id("layer-input-value").click()
    picker = page.get_by_test_id("dag-picker")
    picker.wait_for(timeout=STEP_TIMEOUT_MS)
    picker.locator(".react-flow__node-variableNode").filter(has_text="Burst").click()
    picker.get_by_role("button", name="Apply").click()
    picker.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    wait(page, "d.settingsLayer === 'Burst' && d.plotType && d.plotType.options.some(o => o.value === 'axis_line')")
    with _resolving(page, '"kind":"axis_line"') as resolved:
        page.get_by_test_id("layer-function").select_option("axis_line")
    _body(resolved.value)
    wait(page, "d.span && d.figure && d.figure.lines.length > 0")
    seen = dom(page, server, "span-1-as-lines")
    assert seen["span"]["value"] == "" and seen["span"]["text"] == "Lines"
    assert seen["figure"]["spans"] == [], "lines first: a line at each value"

    with _resolving(page, '"span":"mask"') as resolved:
        page.get_by_test_id("layer-span").select_option("mask")
    _body(resolved.value)
    wait(page, "d.span.value === 'mask' && d.figure && d.figure.spans.length === 1 && d.figure.lines.length === 0")
    seen = dom(page, server, "span-2-shaded")
    (span,) = seen["figure"]["spans"]
    assert (span["x0"], span["x1"]) == (4.5, 9.5), "samples 5..9, half a sample either side"
    assert span["below"] and 0 < span["opacity"] < 0.5
    assert seen["figure"]["traces"] == 1, "the trace is still drawn, over the region"
    assert seen["figure"]["drawnLines"] >= 1, "the region is painted, not only in the layout"
    assert not seen["notes"], seen["notes"]

    # The layer's own colour paints the region.
    with _resolving(page, '"colour":"#ff0000"') as resolved:
        page.get_by_test_id("layer-colour").fill("#ff0000")
    _body(resolved.value)
    wait(page, "d.figure && d.figure.spans.length === 1 && d.figure.spans[0].fill === '#ff0000'")
    dom(page, server, "span-3-red")

    # Back to lines: no region left.
    with _resolving(page) as resolved:
        page.get_by_test_id("layer-span").select_option("")
    assert "span" not in next(l for l in _sent(resolved.value)["layers"] if l["kind"] == "axis_line")
    wait(page, "d.figure && d.figure.spans.length === 0 && d.figure.lines.length > 0")
    assert page.smoke_errors == [], page.smoke_errors


def _typed(page, locator, text: str, needle: str):
    """Type into one of the keys editor's cells and leave it (it writes on
    leaving); the resolve that follows carries ``needle``."""
    with _resolving(page, needle) as resolved:
        locator.fill(text)
        locator.press("Enter")
    return _body(resolved.value)


def test_keys_read_from_column_names_make_a_figure_per_joint_coloured_by_side(page, server):
    """Plan-layer-group-by-and-colour-by, 4f. ``Angles`` is a table with the
    columns LHIP, RHIP, LKNEE, RKNEE. The joint and the side are typed once
    against the column names; from then on Joint and Side are chips of the key
    board (Joint moved to "Separate figures", Side to "Separate lines") and
    Side a Colour by, like any schema key."""
    page.on("console", lambda m: "[Plot Studio]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "Angles").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.columnKeys === ''")
    seen = dom(page, server, "keys-1-none")
    assert "Joint" not in seen["boardKeys"]

    page.get_by_test_id("layer-derived-keys").locator("summary").click()
    for name, levels in (
        ("Joint", {"LHIP": "HIP", "RHIP": "HIP", "LKNEE": "KNEE", "RKNEE": "KNEE"}),
        ("Side", {"LHIP": "L", "RHIP": "R", "LKNEE": "L", "RKNEE": "R"}),
    ):
        with _resolving(page, '"Key"') as resolved:
            page.locator('[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-add"]').click()
        _body(resolved.value)
        _typed(page, page.locator('[data-testid="derived-key-name"][data-key="Key"]'), name, f'"{name}"')
        for column, level in levels.items():
            cell = page.locator(f'[data-testid="derived-key-level"][data-key="{name}"][data-level="{column}"]')
            assert cell.input_value() == column, "a new key starts with every column as its own level"
            _typed(page, cell, level, f'"{column}":"{level}"')
    wait(page, "d.columnKeys === 'Joint,Side' && d.boardKeys.includes('Joint') && d.boardKeys.includes('Side')")
    seen = dom(page, server, "keys-2-typed")
    assert not seen["notes"], seen["notes"]

    # Joint alone in "Separate figures" (the last move's request is the one read).
    resolved = figures_by(page, ["Joint"])
    assert resolved is not None, "Joint was not a figure key before"
    sent = _sent(resolved)
    assert sent["derived_keys"]["Side"] == {
        "source": None, "levels": {"LHIP": "L", "RHIP": "R", "LKNEE": "L", "RKNEE": "R"},
    }
    assert sent["figure_by"] == ["Joint"] and sent["figure_level"] == "Joint", sent
    assert sent["key_order"][0] == "Joint", "one figure per Joint, not per subject x trial x Joint"
    _body(resolved)
    wait(page, "d.pager === '1 of 2' && d.groupBy.some(g => g[0] === 'Side')")
    seen = dom(page, server, "keys-3-figure-per-joint")
    assert seen["figureKeys"] == ["Joint"]
    assert "Joint" not in [key for key, _ in seen["groupBy"]], "the figure's key is not in the layer's rows: every mark is split by it"

    # One mean line per side: Side alone in "Separate lines", every other
    # key of the layer in "Averaged together".
    for _ in range(6):
        state = dict(page.evaluate(DOM)["groupBy"])
        change = next((k for k, on in state.items() if on != (k == "Side")), None)
        if change is None:
            break
        moved = board_move(page, change, "mark" if change == "Side" else "average")
        assert moved is not None
        _body(moved)
    else:
        raise AssertionError(f"the layer's rows never settled on Side alone: {page.evaluate(DOM)['groupBy']}")
    assert dict(page.evaluate(DOM)["groupBy"]).get("Side") is True
    with _resolving(page, '"colour_by":"Side"') as resolved:
        page.get_by_test_id("layer-colour-by").select_option(label="Side")
    sent = _sent(resolved.value)
    _body(resolved.value)
    assert sent["layers"][0]["group_by"] == ["Joint", "Side"]
    wait(page, "d.figure && d.figure.legend.join() === 'L,R'")
    seen = dom(page, server, "keys-4-coloured-by-side")
    assert "HIP" in seen["title"], seen["title"]
    assert not seen["notes"], seen["notes"]
    assert page.smoke_errors == [], page.smoke_errors
