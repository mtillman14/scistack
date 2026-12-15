"""The levels-first rail in a real browser
(.claude/plan-plot-studio-levels-first-rail.md, Stage 6).

The user's workflow, clicked through and read back from the DOM (the rail's
controls and the Plotly figure the page holds, not only the server's reply):

  "One figure per" first  →  "+ Add layer" (a blank layer)  →  its Variable
  Variant  →  its plot type  →  "One <mark> per" (the level alone decides
  record vs mean)  →  the figure's default mark level  →  the plot's own key
  order  →  the columns of a table-valued variable.

StepLength = 10*subject + session_index + 0.1*trial, so every mean on screen
is worked out by hand. Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_levels_first_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import BOARD_JS, GROUP_BY_JS, STEP_TIMEOUT_MS, board_move, figures_by, group_down_to, gui_server, rail_tab, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class KneeAngle(BaseVariable):
        pass


    class StepLength(BaseVariable):
        pass


    class BodyMass(BaseVariable):
        pass


    class PeakTime(BaseVariable):
        pass


    class Emg(BaseVariable):
        pass


    class StepTwice(BaseVariable):
        pass


    class MassTwice(BaseVariable):
        pass


    class EmgCount(BaseVariable):
        pass


    class Side(BaseVariable):
        """Which side each trial was recorded on: a label per trial."""


    class SideCopy(BaseVariable):
        pass


    # One step per variable, so each is a node of the pipeline canvas (the
    # picker and "Open Plot Studio" work from the canvas).
    def peak_time(angle):
        import numpy as np

        return float(np.argmax(np.asarray(angle, dtype=float)))


    def step_twice(step):
        return float(step) * 2


    def mass_twice(mass):
        return float(mass) * 2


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
    from levels_steps import (
        BodyMass, Emg, EmgCount, KneeAngle, MassTwice, PeakTime, Side, SideCopy, StepLength, StepTwice,
        emg_count, mass_twice, peak_time, side_copy, step_twice,
    )

    db = configure_database({db!r}, ["subject", "session", "trial"])
    for i, s in enumerate(("1", "2")):
        BodyMass.save(70.0 + i, subject=s)
        for j, e in enumerate(("post", "pre")):
            for k, t in enumerate(("1", "2", "3")):
                where = dict(subject=s, session=e, trial=t)
                StepLength.save(10.0 * i + j + 0.1 * k, **where)
                KneeAngle.save(np.sin(np.linspace(0, 3, 20)) + 10.0 * i + j + 0.1 * k, **where)
                # Trial 1 is a Left trial; trials 2 and 3 are Right.
                Side.save("Left" if k == 0 else "Right", **where)
                Emg.save({{"RHAM": np.arange(8.0) + k, "RTA": np.arange(8.0) * 2 + k, "LMG": np.arange(8.0) * 3 + k}}, **where)
    every = dict(subject=[], session=[], trial=[])
    for_each(peak_time, {{"angle": KneeAngle}}, [PeakTime], **every)
    for_each(step_twice, {{"step": StepLength}}, [StepTwice], **every)
    for_each(emg_count, {{"emg": Emg}}, [EmgCount], **every)
    for_each(side_copy, {{"side": Side}}, [SideCopy], **every)
    for_each(mass_twice, {{"mass": BodyMass}}, [MassTwice], subject=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("levels")
    (project / "levels_steps.py").write_text(MODULE)
    db = project / "levels.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "levels_steps.py")]) as srv:
        yield srv


#: The rail and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const top = el => (el ? Math.round(el.getBoundingClientRect().top) : null)
  const q = id => document.querySelector(`[data-testid="${id}"]`)
  const select = id => {
    const el = q(id)
    return el && visible(el) ? {
      value: el.value, disabled: el.disabled,
      text: el.selectedOptions[0] ? el.selectedOptions[0].textContent.trim() : null,
      options: [...el.options].map(o => ({ value: o.value, text: o.textContent.trim(), disabled: o.disabled, reason: o.dataset.reason || null })),
    } : null
  }
  const text = id => { const el = q(id); return el && visible(el) ? el.textContent.trim() : null }
  const settings = q('layer-settings')
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  const nums = a => Array.from(a || []).map(v => (typeof v === 'number' ? Math.round(v * 1e6) / 1e6 : v))
  return {
    tops: { board: top(q('key-board')), tabs: top(q('rail-tab-layers')), layers: top(q('layers-list-section')), settings: top(settings) },
    // The key board: every key in one of four rows, each row's count, and
    // the line under it that says what the plot draws now.
    board: __BOARD__,
    status: text('board-status'),
    boardText: q('key-board') ? q('key-board').textContent : '',
    // The three controls the board replaced: none of them is in the page.
    replaced: ['one-figure-per', 'figure-level-select', 'layer-group-by', 'group-by-key', 'panel-keys', 'panel-key'].filter(id => q(id)),
    rows: [...document.querySelectorAll('[data-testid="layers-list"] [data-testid="layer-row"]')].map(r => ({
      name: r.dataset.layer,
      selected: r.getAttribute('aria-selected') === 'true',
      noVariable: Boolean(r.querySelector('[data-testid="layer-no-variable"]')),
      kind: r.querySelector('[data-testid="layer-kind"]').textContent.trim(),
    })),
    addLayer: q('add-layer') ? { tag: q('add-layer').tagName, text: q('add-layer').textContent.trim() } : null,
    settingsLayer: settings ? settings.dataset.layer : null,
    // The order the Layer pane's controls come in, top to bottom.
    order: settings ? ['layer-input-value', 'layer-input-y', 'layer-function']
      .map(id => [id, settings.querySelector(`[data-testid="${id}"]`)]).filter(([, el]) => visible(el))
      .sort((a, b) => top(a[1]) - top(b[1])).map(([id]) => id) : [],
    inputs: [...document.querySelectorAll('[data-testid^="layer-input-"]')].filter(visible).map(b => ({
      slot: b.dataset.testid.slice('layer-input-'.length), text: b.textContent.trim(), empty: b.dataset.empty === 'true',
    })),
    plotType: select('layer-function'),
    level: __GROUP_BY__,
    colourBy: select('layer-colour-by'),
    unpainted: text('board-unpainted'),
    spread: select('layer-spread'),
    axis: select('layer-axis'),
    // Each key inside the figure: a panel each, or sharing the axes (a line
    // each, or averaged).
    arrange: [...document.querySelectorAll('[data-testid="board-chip"]')].filter(el => el.dataset.row !== 'figure')
      .map(el => [el.dataset.key, el.dataset.row === 'panel' ? 'panels' : 'axes']),
    keyOrder: [...document.querySelectorAll('[data-testid="key-order-row"]')].map(el => el.dataset.key),
    keyKinds: [...document.querySelectorAll('[data-testid="key-order-row"]')].map(el => el.dataset.kind),
    groupPicker: [...document.querySelectorAll('div, h2, h3, span')].some(e => e.children.length === 0 && /^Group by which variable\?$/.test(e.textContent.trim())),
    ticks: plot ? [...plot.querySelectorAll('.xtick text, .xaxislayer-above text')].map(t => t.textContent.trim()) : [],
    columns: [...document.querySelectorAll('[data-testid="layer-column"]')].map(el => [el.dataset.column, el.checked]),
    columnsSummary: text('layer-columns-summary-value'),
    olderRolesOpen: q('older-key-roles') ? q('older-key-roles').open : null,
    picker: Boolean(q('dag-picker')),
    figure: plot ? {
      traces: plot.data.map(t => ({ type: t.type, mode: t.mode || null, name: t.name || null, colour: (t.marker && typeof t.marker.color === 'string' ? t.marker.color : (t.line || {}).color) || null, legend: t.showlegend !== false, fill: t.fill || null, n: (t.y || []).length, x: nums(t.x).slice(0, 12), y: nums(t.y).slice(0, 12), custom: Array.from(t.customdata || []).slice(0, 12), text: Array.from(t.hovertext || t.text || []).slice(0, 12) })),
      xaxis: { ticktext: Array.from((plot.layout.xaxis || {}).ticktext || []), tickvals: nums((plot.layout.xaxis || {}).tickvals) },
      annotations: (plot.layout.annotations || []).map(a => a.text),
      panels: Object.keys(plot.layout).filter(k => /^xaxis\\d*$/.test(k)).length,
      // A panel's name is its y-axis title (render.base.panel_y_title).
      panelTitles: Object.keys(plot.layout).filter(k => /^yaxis\\d*$/.test(k))
        .sort((a, b) => (Number(a.slice(5)) || 1) - (Number(b.slice(5)) || 1))
        .map(k => { const t = plot.layout[k].title; return String((t && typeof t === 'object' ? t.text : t) || '').replace(/<[^>]+>/g, ' ').trim() }),
      shapes: (plot.layout.shapes || []).map(s => s.name || ''),
    } : null,
  }
}""".replace("__GROUP_BY__", GROUP_BY_JS).replace("__BOARD__", BOARD_JS)


def dom(page, server, step: str) -> dict:
    """The screen, read from the DOM and logged with a screenshot at every
    step, so a failure shows what was there."""
    seen = page.evaluate(DOM)
    screenshot(page, server, f"levels-{step}")
    log.info("[levels dom] %s: %s", step, json.dumps(seen))
    return seen


def wait(page, condition: str) -> None:
    """Wait until ``condition`` (JS over ``d``, the DOM above) holds."""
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


def _log_plot_answer(response) -> None:
    """Each plot request's keys and how it was answered: a capability
    report that fails leaves the rail as it was, with nothing on screen."""
    if "/api/plot/resolve" not in response.url and "/api/plot/capabilities" not in response.url:
        return
    spec = _sent(response)
    try:
        answer = response.text()[:300] if response.status != 200 else "ok"
    except Exception as exc:  # the page moved on
        answer = f"unread ({exc})"
    log.info(
        "[plot answer] %s %s: key_order=%s figure_by=%s -> %s",
        response.url.rsplit("/", 1)[-1], response.status, spec.get("key_order"), spec.get("figure_by"), answer,
    )


def _open(page, server, variable: str) -> None:
    page.on("console", lambda m: ("[layers]" in m.text or "[Plot Studio]" in m.text) and log.info("[browser] %s", m.text))
    page.on("response", _log_plot_answer)
    open_canvas(page, server)
    node(page, "variable", variable).click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.rows.length === 1 && d.board && !d.board.pending")


def _figures(page, keys: list[str], count: int):
    """Make exactly ``keys`` a figure each on the board ("Separate figures")
    and check how many figures that is: in the reply of the last move, and in
    the count the board's row shows. Returns that reply (None when the board
    already had them so)."""
    resolved = figures_by(page, keys)
    if resolved is not None:
        assert _body(resolved)["figure_count"] == count, (keys, _sent(resolved).get("figure_by"))
        assert _sent(resolved)["figure_by"] == keys, _sent(resolved)
    seen = page.evaluate(DOM)["board"]
    assert seen["rows"]["figure"] == keys, seen
    assert seen["counts"]["figure"] == f"{count} figure{'' if count == 1 else 's'}", seen
    return resolved


def _counts(seen: dict) -> tuple[str, str]:
    """What the board says the selected layer draws: its marks per panel and
    the records each one averages."""
    return seen["board"]["counts"]["mark"], seen["board"]["counts"]["average"]


def _resolving(page, needle: str = ""):
    return page.expect_response(
        lambda r: "/api/plot/resolve" in r.url and needle in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS
    )


def _bars(seen: dict) -> list[float]:
    return sorted(v for trace in seen["figure"]["traces"] if trace["type"] == "bar" for v in trace["y"])


def _pick(page, variable: str) -> None:
    """Choose ``variable`` in the canvas picker the Variable Variant button opened."""
    picker = page.get_by_test_id("dag-picker")
    picker.wait_for(timeout=STEP_TIMEOUT_MS)
    picker.locator(".react-flow__node-variableNode").filter(has_text=variable).click()
    picker.get_by_role("button", name="Apply").wait_for(timeout=STEP_TIMEOUT_MS)
    picker.get_by_role("button", name="Apply").click()
    picker.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)


def test_figure_level_first_then_a_blank_layer_its_data_its_type_and_its_level(page, server):
    _open(page, server, "StepLength")
    seen = dom(page, server, "1-opened")

    # (1) The key board is the first control: above the tabs' own content
    # (the Layers list, the layer's settings), every key on it exactly once,
    # and no "Not set". The three controls it replaced are gone.
    assert seen["replaced"] == [], seen["replaced"]
    assert seen["tops"]["tabs"] < seen["tops"]["board"] < seen["tops"]["layers"] < seen["tops"]["settings"], seen["tops"]
    placed = seen["board"]["rows"]
    assert sorted(k for row in placed.values() for k in row) == ["session", "subject", "trial"], placed
    assert seen["board"]["order"] == ["subject", "session", "trial"]
    assert "not set" not in seen["boardText"].lower()

    resolved = _figures(page, ["subject"], 2)  # one figure per subject
    if resolved is not None:
        assert _sent(resolved)["figure_level"] == "subject"
    wait(page, "d.board.rows.figure.join() === 'subject' && d.level")

    # (4c) the plot types are the ones this variable can be drawn as: one
    # number per record cannot be a line, greyed with the reason.
    seen = dom(page, server, "2-per-subject")
    types = {o["value"]: o for o in seen["plotType"]["options"]}
    assert types["line"]["disabled"] and "1-D variable" in (types["line"]["reason"] or ""), types["line"]
    assert not types["bar"]["disabled"]
    assert "band" not in types, "a line and its mean are one plot type: the level decides"
    assert seen["order"] == ["layer-input-value", "layer-function"], "Data, then Plot type (the keys are on the board)"
    # (2) the Variable Variant control stays after it is chosen.
    assert seen["inputs"] == [{"slot": "value", "text": "⋔ StepLength", "empty": False}]

    if seen["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"') as resolved:
            page.get_by_test_id("layer-function").select_option("bar")
        _body(resolved.value)
    wait(page, "d.plotType.value === 'bar' && / bars? per panel$/.test(d.board.counts.mark)")

    # (4d) one bar per trial: every record of the figure's subject.
    resolved = group_down_to(page, "trial")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'trial' && d.figure && d.figure.traces.some(t => t.type === 'bar')")
    seen = dom(page, server, "3-bar-per-trial")
    assert _counts(seen) == ("6 bars per panel", "nothing averaged")
    assert seen["status"] == "Now: 2 figures × 1 panel × 6 bars."
    assert seen["spread"] is None
    assert _bars(seen) == [0.0, 0.1, 0.2, 1.0, 1.1, 1.2], "subject 1's six trials"

    # One bar per session: the mean of that session's three trials.
    resolved = group_down_to(page, "session")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'session' && d.board.rows.average.join() === 'trial'")
    seen = dom(page, server, "4-bar-per-session")
    assert (seen["board"]["rows"]["mark"], seen["board"]["rows"]["average"]) == (["session"], ["trial"])
    assert _counts(seen) == ("2 bars per panel", "3 records per bar")
    assert seen["status"] == "Now: 2 figures × 1 panel × 2 bars, 3 records each."
    assert seen["spread"] is not None and seen["spread"]["value"] == "sd"
    assert _bars(seen) == [0.1, 1.1], "the mean of each session's trials"
    assert [r["kind"] for r in seen["rows"]] == ["Bar + error"]

    # (5) the two ends. Every key inside the figure averaged: split by
    # nothing, so one bar, the mean of subject 1's six trials.
    resolved = board_move(page, "session", "average")
    _body(resolved)
    sent = _sent(resolved)["layers"][0]
    assert sent["group_by"] == ["subject"], sent
    # (A board move writes summary=false, its cleared value: board.moved.)
    assert "level" not in sent and not sent.get("summary"), f"one field says it: {json.dumps(sent)}"
    wait(page, "d.board.rows.mark.length === 0 && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 1")
    seen = dom(page, server, "5-one-per-figure")
    assert _bars(seen) == [0.6], "the mean of the figure's six records"
    assert seen["board"]["rows"]["average"] == ["session", "trial"]
    assert _counts(seen) == ("1 bar per panel", "6 records per bar")
    assert seen["status"] == "Now: 2 figures × 1 panel × 1 bar, 6 records each."
    assert not page.get_by_test_id("mark-level-select").count(), "the figure has no mark level of its own any more"
    # Every key a bar each: nothing averaged.
    board_move(page, "session", "mark")
    resolved = board_move(page, "trial", "mark")
    _body(resolved)
    assert _sent(resolved)["layers"][0]["group_by"] == ["subject", "session", "trial"]
    wait(page, "d.level.value === 'trial' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 6")
    assert _counts(dom(page, server, "5b-every-record")) == ("6 bars per panel", "nothing averaged")

    # (3) "+ Add layer" is a plain button: a blank layer, no type asked.
    seen = dom(page, server, "6-before-add")
    assert seen["addLayer"] == {"tag": "BUTTON", "text": "+ Add layer"}
    page.get_by_test_id("add-layer").click()
    wait(page, "d.rows.length === 2 && d.settingsLayer === 'Layer'")
    seen = dom(page, server, "7-blank-layer")
    assert seen["rows"][1] == {"name": "Layer", "selected": True, "noVariable": True, "kind": "no type yet"}
    assert seen["picker"] is False, "nothing opens by itself"
    assert seen["inputs"] == [{"slot": "value", "text": "+ Variable Variant", "empty": True}]
    assert seen["plotType"]["disabled"] and seen["plotType"]["text"] == "choose the data first"
    # No rows of its own before there is data: the board stays on the layer
    # that has keys to place.
    assert seen["board"]["layer"] == "StepLength", seen["board"]
    assert seen["figure"] is not None, "a blank layer leaves the figure as it was"

    # (4b) its Variable Variant: the layer takes the variable's name and a
    # plot type from the backend (the first layer's, since it can draw it).
    page.get_by_test_id("layer-input-value").click()
    with _resolving(page, '"PeakTime"') as resolved:
        _pick(page, "PeakTime")
    _body(resolved.value)
    layers = _sent(resolved.value)["layers"]
    assert [(l["name"], l.get("kind"), l["slots"]["value"]["variable"]) for l in layers] == [
        ("StepLength", "bar", "StepLength"), ("PeakTime", "bar", "PeakTime"),
    ]
    wait(page, "d.settingsLayer === 'PeakTime' && d.plotType && d.plotType.value === 'bar' && d.level")
    seen = dom(page, server, "8-filled")
    assert seen["rows"][1] == {"name": "PeakTime", "selected": True, "noVariable": False, "kind": "Bar + error"}
    assert seen["inputs"] == [{"slot": "value", "text": "⋔ PeakTime", "empty": False}], "the control stays"
    # (4d) nothing stored yet: the plot type's own default (a bar per session).
    assert "group_by" not in layers[1], layers[1]
    assert seen["board"]["layer"] == "PeakTime"
    assert seen["level"]["value"] == "session" and seen["level"]["keys"] == ["subject", "session"]
    assert seen["board"]["rows"] == {"figure": ["subject"], "panel": [], "mark": ["session"], "average": ["trial"]}
    assert _counts(seen) == ("2 bars per panel", "3 records per bar")
    assert page.smoke_errors == [], page.smoke_errors


def test_a_line_per_trial_or_its_mean_per_session_and_an_axis_line_as_a_plot_type(page, server):
    _open(page, server, "KneeAngle")
    _figures(page, ["subject"], 2)
    wait(page, "d.level && / lines? per panel$/.test(d.board.counts.mark)")

    resolved = group_down_to(page, "trial")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'trial' && d.figure.traces.filter(t => t.n === 20).length === 6")
    seen = dom(page, server, "line-1-per-trial")
    assert _counts(seen) == ("6 lines per panel", "nothing averaged")
    assert seen["plotType"]["value"] == "line"
    assert "band" not in [o["value"] for o in seen["plotType"]["options"]]

    # The level alone turns the lines into a mean with its spread.
    resolved = group_down_to(page, "session")
    sent = _sent(resolved)
    assert sent["layers"][0]["kind"] == "line" and not sent["layers"][0].get("summary"), "the board writes the set, nothing else"
    assert sent["layers"][0]["group_by"] == ["subject", "session"] and "level" not in sent["layers"][0]
    _body(resolved)
    wait(page, "d.level.value === 'session' && d.board.rows.average.join() === 'trial' && d.figure.traces.some(t => t.fill)")
    seen = dom(page, server, "line-2-per-session")
    assert (seen["board"]["rows"]["mark"], seen["board"]["rows"]["average"]) == (["session"], ["trial"])
    assert _counts(seen) == ("2 lines per panel", "3 records per line")
    assert seen["plotType"]["value"] == "line" and seen["rows"][0]["kind"] == "Line"
    means = [t for t in seen["figure"]["traces"] if t["n"] == 20 and not t["fill"] and t["mode"] == "lines"]
    # Subject 1, sessions post (0) and pre (1): sin(0) + session + mean(0, .1, .2).
    assert sorted(t["y"][0] for t in means) == [0.1, 1.1], [t["y"][0] for t in means]
    assert any(t["fill"] for t in seen["figure"]["traces"]), "the spread around each mean"

    # A second layer, blank, then PeakTime; its plot type: an axis line.
    page.get_by_test_id("add-layer").click()
    wait(page, "d.settingsLayer === 'Layer' && d.inputs.length === 1 && d.inputs[0].empty")
    page.get_by_test_id("layer-input-value").click()
    with _resolving(page, '"PeakTime"') as resolved:
        _pick(page, "PeakTime")
    # The select holds only its own value until the resolve's capabilities
    # arrive, so wait for the offer itself, not for the select being enabled
    # (CI 2026-12-13: read between the two, there was no axis_line to find).
    wait(page, "d.settingsLayer === 'PeakTime' && d.plotType && !d.plotType.disabled && d.plotType.options.some(o => o.value === 'axis_line')")
    seen = dom(page, server, "line-3-peak-added")
    axis = next(o for o in seen["plotType"]["options"] if o["value"] == "axis_line")
    assert axis["text"] == "Axis line (event marker)" and not axis["disabled"], axis
    with _resolving(page, '"kind":"axis_line"') as resolved:
        page.get_by_test_id("layer-function").select_option("axis_line")
    body = _body(resolved.value)
    shapes = body["figures"][0]["figure"]["layout"].get("shapes", [])
    assert any(str(s.get("name", "")).startswith("reference:PeakTime") for s in shapes)
    wait(page, "d.axis && d.plotType.value === 'axis_line' && d.figure.shapes.some(n => n.startsWith('reference:PeakTime'))")
    seen = dom(page, server, "line-4-axis-line")
    assert seen["rows"][1]["kind"] == "Axis line"
    # (2) an axis line keeps its Variable Variant control, and can be changed back.
    assert seen["inputs"] == [{"slot": "value", "text": "⋔ PeakTime", "empty": False}]
    assert seen["axis"]["value"] == "x"
    assert page.smoke_errors == [], page.smoke_errors


def _arrange(page, key: str, how: str):
    """Put ``key`` in the board's "Separate panels" row (a panel each), or
    back in "Separate lines" (a line each, on shared axes)."""
    return board_move(page, key, "panel" if how == "panels" else "mark")


def _lines(seen: dict) -> list[dict]:
    return [t for t in seen["figure"]["traces"] if t["n"] == 20 and not t["fill"]]


def test_group_by_splits_within_a_panel_or_between_panels_in_any_order(page, server):
    """Plan-derived-keys-and-group-by-structure (2026-12-12). Reported: with
    two keys splitting the lines, the outer one silently became a panel each.
    Now every key in "Separate lines" shares the axes, and the board's
    "Separate panels" row takes any of them, several at once, nested in the
    key order.

    KneeAngle = sin + 10*subject + session + 0.1*trial; one figure per
    subject, so subject 1's six records start at 0, .1, .2, 1, 1.1, 1.2."""
    _open(page, server, "KneeAngle")
    _figures(page, ["subject"], 2)
    wait(page, "d.level && / lines? per panel$/.test(d.board.counts.mark)")
    resolved = group_down_to(page, "trial")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'trial' && d.figure.traces.filter(t => t.n === 20).length === 6 && d.figure.panels === 1")
    seen = dom(page, server, "arrange-1-both-within")
    assert seen["arrange"] == [["session", "axes"], ["trial", "axes"]], "every key inside the figure shares the axes by default"
    assert sorted(t["y"][0] for t in _lines(seen)) == [0.0, 0.1, 0.2, 1.0, 1.1, 1.2]

    # session between panels, trial within: two panels of three lines.
    sent = _sent(_arrange(page, "session", "panels"))
    assert sent["roles"] == {"session": "facet"}
    # The layer's set, as the board writes it: figure keys, line keys, panel keys.
    assert sent["layers"][0]["group_by"] == ["subject", "trial", "session"], "the panel key is in the layer's set"
    wait(page, "d.figure.panels === 2 && d.figure.traces.filter(t => t.n === 20).length === 6")
    seen = dom(page, server, "arrange-2-session-panels")
    assert seen["arrange"] == [["session", "panels"], ["trial", "axes"]]
    log.info("[arrange] panel titles: %s", seen["figure"]["panelTitles"])
    assert sorted(seen["figure"]["panelTitles"]) == ["post", "pre"]

    # The panel grid (rows, columns, slots) is in Figure > Panels, once: it
    # moved there from "Not yet redesigned" > Structure > Layout (2026-12-13).
    rail_tab(page, "figure")
    grid = page.get_by_test_id("rail-group-Figure").get_by_test_id("panel-grid")
    grid.wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.get_by_test_id("panel-grid").count() == 1, "one panel grid in the rail"
    with _resolving(page, '"n_cols":1') as resolved:
        grid.get_by_label("N columns").fill("1")
        grid.get_by_label("N columns").press("Enter")
    _body(resolved.value)
    log.info("[panels] one column sent: %s", _sent(resolved.value).get("facet"))
    with _resolving(page) as resolved:
        grid.get_by_label("N columns").fill("")
        grid.get_by_label("N columns").press("Enter")
    assert not (_sent(resolved.value).get("facet") or {}).get("n_cols"), "cleared: the grid is automatic again"

    # both between panels: a panel per record, session outside trial.
    sent = _sent(_arrange(page, "trial", "panels"))
    assert sent["roles"] == {"session": "facet", "trial": "facet"}
    wait(page, "d.figure.panels === 6")
    seen = dom(page, server, "arrange-3-both-panels")
    titles = seen["figure"]["panelTitles"]
    log.info("[arrange] nested panel titles: %s", titles)
    assert titles == [f"{e} \u00b7 {t}" for e in ("post", "pre") for t in "123"], titles

    # the other order: trial above session in Figure > Key order (subject is
    # a figure each, so it is on the board and not a row of that list).
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    if not page.locator('[data-testid="key-order-row"][data-key="trial"]').is_visible():
        page.get_by_test_id("key-order").locator("summary").first.click()
    with _resolving(page, '"key_order":[') as resolved:
        _move(page, "trial", "up")
    _body(resolved.value)
    sent = _sent(resolved.value)
    log.info("[arrange] reorder sent: %s", json.dumps({k: sent.get(k) for k in ("key_order", "figure_by", "figure_level", "roles", "groups")} | {"group_by": sent["layers"][0].get("group_by")}))
    assert [k for k in sent["key_order"] if k != "subject"] == ["trial", "session"], sent["key_order"]
    assert sent["roles"] == {"session": "facet", "trial": "facet"}, "reordering keeps the placement"
    wait(page, "d.keyOrder.join() === 'subject,trial,session' && d.figure.panels === 6 && d.figure.panelTitles[0].startsWith('1')")
    seen = dom(page, server, "arrange-4-trial-outside-session")
    titles = seen["figure"]["panelTitles"]
    assert titles == [f"{t} \u00b7 {e}" for t in "123" for e in ("post", "pre")], titles
    with _resolving(page) as resolved:
        rail_tab(page, "figure")
        page.get_by_test_id("key-order-reset").click()
    _body(resolved.value)
    wait(page, "d.keyOrder.join() === 'subject,session,trial'")

    # only the INNER key between panels: a panel per trial, a line per session.
    sent = _sent(_arrange(page, "session", "axes"))
    assert sent["roles"] == {"trial": "facet"}
    wait(page, "d.figure.panels === 3 && d.figure.traces.filter(t => t.n === 20).length === 6")
    dom(page, server, "arrange-5-trial-panels")

    # A key is in ONE row: while trial is a panel each it is in neither of
    # the layer's two rows, so the two cannot disagree.
    rail_tab(page, "layers")
    offers = f"({GROUP_BY_JS} || {{options: []}}).options"
    wait(page, f"!{offers}.some(o => o.value === 'trial') && {offers}.some(o => o.value === 'session')")
    placed = page.evaluate(DOM)["board"]
    assert placed["rows"] == {"figure": ["subject"], "panel": ["trial"], "mark": ["session"], "average": []}, placed
    assert placed["counts"]["panel"] == "3 panels per figure" and placed["counts"]["mark"] == "2 lines per panel", placed

    # Out of the panels, trial is back in "Separate lines": a line per
    # record on one pair of axes, nothing averaged by surprise.
    sent = _sent(_arrange(page, "trial", "axes"))
    assert sent.get("roles") in ({}, None) and sent["layers"][0]["group_by"] == ["subject", "session", "trial"], sent
    wait(page, "d.figure.panels === 1 && d.figure.traces.filter(t => t.n === 20).length === 6")
    rail_tab(page, "layers")
    wait(page, f"{offers}.some(o => o.value === 'trial' && o.chosen)")

    # Moved to "Averaged together", trial is averaged; it is still a chip
    # that can be made a panel.
    resolved = group_down_to(page, "session")
    _body(resolved)
    wait(page, "d.level.value === 'session' && d.figure.panels === 1")
    seen = dom(page, server, "arrange-6-trial-averaged")
    rail_tab(page, "figure")
    wait(page, "d.arrange.length === 2")
    assert page.evaluate(DOM)["arrange"] == [["session", "axes"], ["trial", "axes"]]
    assert (seen["board"]["rows"]["mark"], seen["board"]["rows"]["average"]) == (["session"], ["trial"])
    assert _counts(seen) == ("2 lines per panel", "3 records per line")
    means = [t for t in _lines(seen) if t["mode"] == "lines"]
    assert sorted(t["y"][0] for t in means) == [0.1, 1.1]
    assert page.smoke_errors == [], page.smoke_errors


def test_a_figure_per_session_holds_every_subject_whatever_the_key_order(page, server):
    """The figures are a SET of keys on the board, not a cut in the key order
    (docs/claude/plot-key-board.md). Subject and session both a figure each:
    4 figures. Session alone: 2, every subject in each, with no reordering
    (it took moving session above subject in the key order before). And
    Figure > Key order, which only nests the keys INSIDE a figure, cannot
    change what a figure is."""
    _open(page, server, "StepLength")
    _figures(page, ["subject", "session"], 4)  # one figure per subject AND session
    wait(page, "d.board.rows.figure.join() === 'subject,session' && d.plotType")
    if page.evaluate(DOM)["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"'):
            page.get_by_test_id("layer-function").select_option("bar")

    # One figure per session, every subject in it: subject leaves the figures.
    resolved = _figures(page, ["session"], 2)
    assert _sent(resolved)["figure_level"] == "session"
    rail_tab(page, "figure")
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    if not page.locator('[data-testid="key-order-row"][data-key="trial"]').is_visible():
        page.get_by_test_id("key-order").locator("summary").first.click()
    # The figure's key nests outermost: the first row of the order.
    wait(page, "d.keyOrder.join() === 'session,subject,trial' && d.board.order.join() === 'session,subject,trial'")

    resolved = group_down_to(page, "subject")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'subject' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 2")
    seen = dom(page, server, "order-1-session-above-subject")
    assert seen["board"]["rows"] == {"figure": ["session"], "panel": [], "mark": ["subject"], "average": ["trial"]}
    assert _counts(seen) == ("2 bars per panel", "3 records per bar")
    # Session "post" (index 0): subject 1 → 0.1, subject 2 → 10.1.
    assert _bars(seen) == [0.1, 10.1]
    assert seen["olderRolesOpen"] in (False, None), "the key-by-key roles are folded away"

    # Reordering the keys inside the figure leaves the figures and the bars.
    with _resolving(page, '"key_order":[') as resolved:
        _move(page, "trial", "up")
    body = _body(resolved.value)
    sent = _sent(resolved.value)
    log.info("[order] reorder sent: %s", json.dumps({k: sent.get(k) for k in ("key_order", "figure_by", "figure_level")}))
    assert [k for k in sent["key_order"] if k != "session"] == ["trial", "subject"], sent["key_order"]
    assert sent["figure_by"] == ["session"] and body["figure_count"] == 2, "the order cannot change what a figure is"
    wait(page, "d.keyOrder.join() === 'session,trial,subject' && d.board.rows.figure.join() === 'session'")
    assert _bars(dom(page, server, "order-2-trial-above-subject")) == [0.1, 10.1]

    with _resolving(page) as resolved:
        rail_tab(page, "figure")
        page.get_by_test_id("key-order-reset").click()
    sent = _sent(resolved.value)
    log.info("[order] reset sent: %s", json.dumps({k: sent.get(k) for k in ("key_order", "figure_by", "figure_level")}))
    assert sent["figure_by"] == ["session"] and _body(resolved.value)["figure_count"] == 2
    wait(page, "d.keyOrder.join() === 'session,subject,trial'")
    assert page.smoke_errors == [], page.smoke_errors


def test_columns_are_chosen_beside_the_variable_and_a_level_the_data_lacks_is_greyed(page, server):
    _open(page, server, "Emg")
    resolved = figures_by(page, ["subject"])
    if resolved is not None:
        _body(resolved)
        assert _sent(resolved)["figure_level"] == "subject"
    wait(page, "d.columnsSummary === 'Columns: all 3'")
    seen = dom(page, server, "columns-1-all")
    panels_before = seen["figure"]["panels"]

    # (1b) the columns are picked right under the Variable Variant.
    page.get_by_test_id("layer-columns-summary-value").click()
    wait(page, "d.columns.length === 3 && d.columns.every(c => c[1])")
    with _resolving(page, '"columns":["RHAM","LMG"]') as resolved:
        page.locator('[data-testid="layer-column"][data-column="RTA"]').uncheck()
    _body(resolved.value)
    wait(page, "d.columnsSummary === 'Columns: 2 of 3 (RHAM, LMG)'")
    wait(page, f"d.figure && d.figure.panels < {panels_before}")
    seen = dom(page, server, "columns-2-two")
    assert seen["columns"] == [["RHAM", True], ["RTA", False], ["LMG", True]]
    assert seen["figure"]["panels"] * 3 == panels_before * 2, (seen["figure"]["panels"], panels_before)
    assert seen["inputs"] == [{"slot": "value", "text": "⋔ Emg", "empty": False}]

    with _resolving(page) as resolved:
        page.get_by_test_id("layer-columns-only").click()
    assert "columns" not in _sent(resolved.value)["layers"][0]["slots"]["value"]
    wait(page, "d.columnsSummary === 'Columns: all 3'")
    assert page.smoke_errors == [], page.smoke_errors


def test_a_key_the_plotted_variable_is_not_recorded_at_is_not_on_its_board(page, server):
    """BodyMass is recorded per subject: it has no session or trial to make
    a figure, a panel or a line of, so those keys are not chips. (The
    removed "One figure per" select listed them greyed, with the reason.)"""
    _open(page, server, "BodyMass")
    seen = dom(page, server, "greyed-1")
    assert seen["board"]["order"] == ["subject"], seen["board"]
    assert sorted(k for row in seen["board"]["rows"].values() for k in row) == ["subject"]
    assert page.smoke_errors == [], page.smoke_errors


def _move(page, key: str, direction: str) -> None:
    rail_tab(page, "figure")
    page.locator(f'[data-testid="key-order-row"][data-key="{key}"] [data-testid="key-{direction}"]').click()


def test_a_stored_variable_groups_like_a_schema_key_in_one_reorderable_list(page, server):
    """The user's example (2026-12-12): StepLength averaged over subjects and
    trials, grouped by session (their "task") and Side, both ways, by moving
    one row. Side is a variable stored in the database, a label per trial.

    Left = trial 1, Right = trials 2 and 3, so with StepLength = 10*subject +
    session + 0.1*trial the means are Left 5.0 / 6.0 and Right 5.15 / 6.15
    (post / pre)."""
    _open(page, server, "StepLength")
    _figures(page, [], 1)
    wait(page, "d.plotType")
    if page.evaluate(DOM)["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"'):
            page.get_by_test_id("layer-function").select_option("bar")
    # A bar per subject and session, the mean of its trials (a bar's own
    # default, said on the board: leaving the figures made every key a bar).
    resolved = group_down_to(page, "session")
    if resolved is not None:
        _body(resolved)
    rail_tab(page, "figure")
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    if not page.get_by_test_id("grouping-add").is_visible():
        page.get_by_test_id("key-order").locator("summary").first.click()
    seen = dom(page, server, "group-1-before")
    assert (seen["keyOrder"], seen["keyKinds"]) == (["subject", "session", "trial"], ["key", "key", "key"])

    # "+ Group by a variable…": pick Side on the canvas.
    rail_tab(page, "figure")
    page.get_by_test_id("grouping-add").click()
    wait(page, "d.groupPicker")
    picker = page.get_by_test_id("dag-picker")
    picker.locator(".react-flow__node-variableNode").filter(has_text="Side").filter(has_not_text="SideCopy").first.click()
    # Step two: tick what to group by (a single-column variable has one box).
    picker.locator('input[type="checkbox"]').first.check()
    try:
        picker.get_by_role("button", name="Apply (1)").wait_for(timeout=15_000)
    except Exception as exc:
        shot = screenshot(page, server, "group-picker-stuck")
        raise AssertionError(f"the Group by picker never offered Apply (1): {picker.inner_text()[:1500]!r}; screenshot {shot}") from exc
    with _resolving(page, '"factor_variables":[{') as resolved:
        picker.get_by_role("button", name="Apply (1)").click()
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert [g["variable"] for g in sent["factor_variables"]] == ["Side"]
    log.info("[group] add sent: %s", json.dumps({k: sent.get(k) for k in ("key_order", "figure_by", "figure_level", "roles")} | {"group_by": sent["layers"][0].get("group_by")}))
    assert "Side" not in (sent.get("roles") or {}), "no role of its own: the levels decide"
    # It is a row of the one list, just above the key it is recorded at.
    wait(page, "d.keyOrder.join() === 'subject,session,Side,trial'")
    seen = dom(page, server, "group-2-side-added")
    assert seen["keyKinds"] == ["key", "key", "variable", "key"]
    # A chip of the board like any key, in the same order.
    assert seen["board"]["order"] == ["subject", "session", "Side", "trial"]
    assert "Side" in [o["value"] for o in seen["level"]["options"]], "a level like any key"

    # One bar per session and Side, subjects and trials averaged: said on
    # the board, key by key. (A layer's bars are a SET of keys, so an
    # averaged key cannot nest between two of them: Side is made a bar
    # before the order below is asked for.)
    board_move(page, "Side", "mark")
    resolved = board_move(page, "subject", "average")
    body = _body(resolved)
    assert _sent(resolved)["layers"][0]["group_by"] == ["session", "Side"], _sent(resolved)["layers"][0]
    # The keys that are bars nest first, in the plot's key order.
    wait(page, "d.board.order.join() === 'session,Side,subject,trial'")
    wait(page, "d.level.value === 'Side' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 4")
    seen = dom(page, server, "group-3-session-then-side")
    assert (seen["board"]["rows"]["mark"], seen["board"]["rows"]["average"]) == (["session", "Side"], ["subject", "trial"])
    # A Left bar is trial 1 of two subjects, a Right bar trials 2 and 3.
    assert _counts(seen) == ("4 bars per panel", "2–4 records per bar")
    assert _bars(seen) == [5.0, 5.15, 6.0, 6.15]
    # On screen: a cluster per session (the brackets), a Left and a Right
    # bar in each (the ticks), each bar's height by its place.
    assert seen["figure"]["annotations"] == ["post", "pre"], "the outer grouping: session"
    assert seen["ticks"] == ["Left", "Right", "Left", "Right"], "the inner grouping: Side"
    assert _bar_at(seen) == {"post|Left": 5.0, "post|Right": 5.15, "pre|Left": 6.0, "pre|Right": 6.15}
    assert body["figures"][0]["figure"]["layout"]["meta"]["caption"] == [{"key": "Average over", "value": "subject, trial"}]

    # Move ONE row: Side above session, one bar per session. Same means,
    # grouped the other way.
    # (Figure > Key order lists a variable just above the key it is recorded
    # at, so here session is the row that moves: up, to just under Side.)
    with _resolving(page, '"key_order":["Side","session","subject","trial"]') as resolved:
        _move(page, "session", "up")
    body = _body(resolved.value)
    wait(page, "d.keyOrder.join() === 'Side,session,subject,trial'")
    # The layer is still grouped by session and Side: the ORDER changed, the
    # marks did not (the set is stored, not a cut in the order).
    assert _sent(resolved.value)["layers"][0]["group_by"] == ["session", "Side"]
    wait(page, "d.level.value === 'session' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 4")
    seen = dom(page, server, "group-4-side-then-session")
    assert _bars(seen) == [5.0, 5.15, 6.0, 6.15]
    assert seen["board"]["order"] == ["Side", "session", "subject", "trial"]
    assert sorted(seen["board"]["rows"]["mark"]) == ["Side", "session"] and seen["board"]["rows"]["average"] == ["subject", "trial"]
    assert _counts(seen) == ("4 bars per panel", "2–4 records per bar")
    assert seen["figure"]["annotations"] == ["Left", "Right"], "the outer grouping is now Side"
    assert seen["ticks"] == ["post", "pre", "post", "pre"], "a bar per session inside each"
    assert _bar_at(seen) == {"Left|post": 5.0, "Left|pre": 6.0, "Right|post": 5.15, "Right|pre": 6.15}

    # One figure per Side: a variable is a figure key too.
    resolved = _figures(page, ["Side"], 2)
    assert _sent(resolved)["figure_level"] == "Side"
    wait(page, "d.board.rows.figure.join() === 'Side' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 2")
    assert _bars(dom(page, server, "group-5-figure-per-side")) == [5.0, 6.0], "the Left figure"

    # ✕ stops grouping by it: the row, the chip and the figures by it go.
    with _resolving(page, '"factor_variables":[]') as resolved:
        rail_tab(page, "figure")
        page.get_by_test_id("grouping-remove").click()
    sent = _sent(resolved.value)
    log.info("[group] remove sent: %s", json.dumps({k: sent.get(k) for k in ("key_order", "figure_by", "figure_level")}))
    assert sent["figure_level"] == "*" and "Side" not in sent.get("key_order", [])
    assert _body(resolved.value)["figure_count"] == 1
    wait(page, "!d.keyOrder.includes('Side') && d.board && !d.board.order.includes('Side') && d.board.rows.figure.length === 0")
    assert page.smoke_errors == [], page.smoke_errors


def _bar_at(seen: dict) -> dict[str, float]:
    """Each bar's height by its place on the x axis ("outer|inner"), read
    from the Plotly figure the page holds."""
    return {
        str(x).replace("\u241f", "|"): y
        for trace in seen["figure"]["traces"] if trace["type"] == "bar"
        for x, y in zip(trace["x"], trace["y"])
    }


def test_the_layers_are_a_row_of_the_same_list(page, server):
    """Two layers drawn together are a grouping too: innermost by default
    (every tick holds one bar per layer), and moved up the list each layer
    is its own cluster. Mean of a session over subjects and trials:
    5.1 (post), 6.1 (pre)."""
    _open(page, server, "StepLength")
    _figures(page, [], 1)
    wait(page, "d.plotType")
    if page.evaluate(DOM)["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"'):
            page.get_by_test_id("layer-function").select_option("bar")
    rail_tab(page, "figure")
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    if not page.get_by_test_id("grouping-add").is_visible():
        page.get_by_test_id("key-order").locator("summary").first.click()
    with _resolving(page, '"key_order":["session","subject","trial"'):
        _move(page, "session", "up")
    wait(page, "d.keyOrder.join().startsWith('session,subject,trial') && d.level && d.level.options[0].value === 'session'")
    # One bar per session, then the copy: a duplicate keeps its keys' rows.
    resolved = group_down_to(page, "session")
    if resolved is not None:
        _body(resolved)
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and len(_sent(r).get("layers", [])) == 2, timeout=STEP_TIMEOUT_MS) as resolved:
        rail_tab(page, "layers")
        page.get_by_test_id("layer-duplicate").click()
    _body(resolved.value)
    copy = _sent(resolved.value)["layers"][1]["name"]
    wait(page, "d.keyOrder.join() === 'session,subject,trial,Layer' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 4")
    seen = dom(page, server, "layers-1-inside")
    assert seen["keyKinds"] == ["key", "key", "key", "layers"]
    assert seen["figure"]["annotations"] == ["post", "pre"]
    assert seen["ticks"] == ["StepLength", copy, "StepLength", copy], "one bar per layer inside each session"
    assert _bar_at(seen) == {f"post|StepLength": 5.1, f"post|{copy}": 5.1, f"pre|StepLength": 6.1, f"pre|{copy}": 6.1}

    # Move the Layers row to the top: a cluster per layer.
    for expected in ("session,subject,Layer,trial", "session,Layer,subject,trial", "Layer,session,subject,trial"):
        with _resolving(page, '"Layer"') as resolved:
            _move(page, "Layer", "up")
        _body(resolved.value)
        wait(page, f"d.keyOrder.join() === '{expected}'")
    wait(page, "d.figure.annotations.length === 2 && d.figure.annotations[0] === 'StepLength'")
    seen = dom(page, server, "layers-2-outside")
    assert seen["figure"]["annotations"] == ["StepLength", copy], "the outer grouping is now the layers"
    assert seen["ticks"] == ["post", "pre", "post", "pre"]
    assert _bar_at(seen) == {"StepLength|post": 5.1, "StepLength|pre": 6.1, f"{copy}|post": 5.1, f"{copy}|pre": 6.1}
    assert page.smoke_errors == [], page.smoke_errors


def test_dragging_a_row_reorders_the_grouping_order(page, server):
    """A row dragged onto another takes its place, the same change the
    arrows make: session dragged onto subject puts session on top, and
    session dragged onto trial lands in trial's place. A key that is a
    figure each (the board) is not a row of the list."""
    _open(page, server, "StepLength")
    _figures(page, [], 1)
    rail_tab(page, "figure")
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    if not page.get_by_test_id("grouping-add").is_visible():
        page.get_by_test_id("key-order").locator("summary").first.click()
    rows = page.get_by_test_id("key-order-row")
    assert page.evaluate(DOM)["keyOrder"] == ["subject", "session", "trial"]
    assert rows.evaluate_all("els => els.map(el => el.draggable)") == [True, True, True]

    # Up: session onto subject.
    with _resolving(page, '"key_order":["session","subject","trial"]') as resolved:
        rows.nth(1).drag_to(rows.nth(0))
    _body(resolved.value)
    wait(page, "d.keyOrder.join() === 'session,subject,trial'")

    # Down: session onto trial lands in trial's place.
    with _resolving(page, '"key_order":["subject","trial","session"]') as resolved:
        rows.nth(0).drag_to(rows.nth(2))
    _body(resolved.value)
    wait(page, "d.keyOrder.join() === 'subject,trial,session'")
    seen = dom(page, server, "drag-down")
    assert seen["keyOrder"] == ["subject", "trial", "session"]

    # One figure per session: 2 figures, every subject in each, wherever
    # session was in the order; it now comes first.
    _figures(page, ["session"], 2)
    wait(page, "d.keyOrder.join() === 'session,subject,trial'")
    assert page.smoke_errors == [], page.smoke_errors


def test_a_layer_is_coloured_by_a_key_its_group_by_leaves_out(page, server):
    """Colour by is the layer's own, on any plot type, and it is PAINT
    (plan-derived-keys-and-group-by-structure, 2026-12-12): a colour key
    the layer averages splits nothing. Bars per subject (0.6, 10.6),
    coloured by session: still two bars, unpainted, and the board says
    why and offers the one click that makes session a bar each. After it: a bar per
    subject and session (0.1, 1.1, 10.1, 11.1), two colours, a legend."""
    _open(page, server, "StepLength")
    placed = _figures(page, [], 1)
    wait(page, "d.plotType")
    if page.evaluate(DOM)["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"'):
            page.get_by_test_id("layer-function").select_option("bar")
    wait(page, "d.level && d.colourBy")
    resolved = group_down_to(page, "subject")
    if resolved is not None:
        _body(resolved)
    # What the board's moves stored for the layer (nothing, when none was needed).
    placed = resolved or placed
    grouped_before = _sent(placed)["layers"][0].get("group_by") if placed is not None else None
    log.info("[levels] group_by before the colour: %s", grouped_before)
    assert grouped_before in (None, ["subject"]), grouped_before
    wait(page, "d.level.value === 'subject' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 2")
    seen = dom(page, server, "colour-1-per-subject")
    assert _bars(seen) == [0.6, 10.6]
    assert seen["colourBy"]["value"] == "" and seen["colourBy"]["text"] == "The figure's colour"
    keys = [o["value"] for o in seen["colourBy"]["options"] if o["value"].startswith("key:")]
    assert keys == ["key:subject", "key:session", "key:trial"], seen["colourBy"]["options"]

    with _resolving(page, '"colour_by":"session"') as resolved:
        rail_tab(page, "layers")
        page.get_by_test_id("layer-colour-by").select_option("key:session")
    log.info("[levels] colour by sent: %s", json.dumps(_sent(resolved.value)))
    _body(resolved.value)
    sent = _sent(resolved.value)["layers"][0]
    assert sent["colour_by"] == "session" and sent.get("group_by") == grouped_before, "the layer's keys are untouched"
    wait(page, "d.colourBy.value === 'key:session' && /paints nothing/.test(d.unpainted || '')")
    seen = dom(page, server, "colour-2-by-session-unpainted")
    assert _bars(seen) == [0.6, 10.6], "colour never splits the marks"
    assert seen["unpainted"] == "Colour by session paints nothing while session is averaged. Move it to Separate bars"
    assert _counts(seen) == ("2 bars per panel", "6 records per bar")
    # The chips did not move: session is still averaged.
    assert [(o["value"], o["chosen"]) for o in seen["level"]["options"]] == [
        ("subject", True), ("session", False), ("trial", False),
    ]

    # One click moves the colour key to "Separate bars": now it splits AND paints.
    tick = page.get_by_test_id("board-unpainted-fix")
    assert tick.text_content().strip() == "Move it to Separate bars"
    with _resolving(page, '"group_by"') as resolved:
        tick.click()
    _body(resolved.value)
    assert _sent(resolved.value)["layers"][0]["group_by"] == ["subject", "session"]
    wait(page, "d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 4")
    seen = dom(page, server, "colour-3-ticked")
    assert _bars(seen) == [0.1, 1.1, 10.1, 11.1], "a bar per subject and session"
    bars = [t for t in seen["figure"]["traces"] if t["type"] == "bar"]
    assert {t["name"] for t in bars} == {"post", "pre"}
    assert len({t["colour"] for t in bars}) == 2, bars
    assert (seen["board"]["rows"]["mark"], seen["board"]["rows"]["average"]) == (["subject", "session"], ["trial"])
    assert _counts(seen) == ("4 bars per panel", "3 records per bar")
    assert page.get_by_test_id("board-unpainted").count() == 0
    # The rail's read-only texts name the key that PAINTS the bars (the
    # layer's own), not the figure's setting, which is empty here.
    told = page.get_by_test_id("coloured-by")
    if told.count() == 0:
        for title in ("Appearance", "Style", "Colours"):
            group = page.get_by_test_id(f"rail-group-{title}")
            if group.count():
                group.first.locator("xpath=./*[1]").click()
                break
    told.first.wait_for(state="attached", timeout=STEP_TIMEOUT_MS)
    assert told.first.text_content().strip() == "Coloured by session"

    # Back to no colour of its own: the same four bars, the Group by kept.
    with _resolving(page) as resolved:
        rail_tab(page, "layers")
        page.get_by_test_id("layer-colour-by").select_option("")
    assert "colour_by" not in _sent(resolved.value)["layers"][0]
    wait(page, "d.colourBy.value === '' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 4")
    assert page.smoke_errors == [], page.smoke_errors


LEVELS_AND_CHIPS = """() => {
  const q = id => document.querySelector(`[data-testid="${id}"]`)
  const shown = el => !!el && el.offsetParent !== null
  const figure = q('rail-pane-figure')
  const titles = figure ? [...figure.querySelectorAll('div')].map(d => d.textContent.trim()) : []
  const at = text => titles.indexOf(text)
  return {
    tabs: ['layers', 'figure', 'guided'].map(t => [t, q(`rail-tab-${t}`)?.getAttribute('aria-pressed')]),
    layersShown: shown(q('layers-list')) && shown(q('layer-settings')),
    figureShown: shown(q('key-order')),
    boardShown: shown(q('key-board')),
    // Each row of the board as it reads: its title, its count, its keys.
    boardRows: Object.fromEntries([...document.querySelectorAll('[data-testid="board-row"]')].map(row => [row.dataset.row, {
      title: row.firstElementChild.firstElementChild.textContent.trim(),
      count: row.querySelector('[data-testid="board-count"]')?.textContent.trim() ?? null,
      keys: [...row.querySelectorAll('[data-testid="board-chip"]')].map(c => c.dataset.key),
    }])),
    schemaKeysBeforePanels: at('Schema keys') >= 0 && at('Schema keys') < at('Filters') && at('Filters') < at('Panels'),
    whereLabel: q('key-comparisons') ? q('key-comparisons').firstElementChild.textContent.trim() : null,
    whereAdd: q('key-comparison-add')?.textContent.trim() ?? null,
  }
}"""


def test_the_rail_has_a_layers_and_a_figure_tab_and_the_board_says_what_each_row_does(page, server):
    """Reported 2026-12-13: Group by read backwards ("I select trial and
    cycle to average over them"), because a ticked chip and a bare one did
    not say what each did. On the board (2026-12-14) a key is IN the row
    that names what happens to it: "Separate bars" or "Averaged together".
    Asked for with it: the two levels of settings as tabs, Schema keys first
    in Figure, and the key comparisons named ``where=``."""
    _open(page, server, "StepLength")
    _figures(page, ["subject"], 2)
    resolved = group_down_to(page, "session")
    if resolved is not None:
        _body(resolved)
    wait(page, "d.level.value === 'session'")
    seen = page.evaluate(LEVELS_AND_CHIPS)
    screenshot(page, server, "tabs-1-layers")
    log.info("[tabs dom] layers: %s", json.dumps(seen))
    assert seen["tabs"] == [["layers", "true"], ["figure", "false"], ["guided", "false"]]
    assert seen["layersShown"] and not seen["figureShown"] and seen["boardShown"]
    rows = seen["boardRows"]
    assert [rows[r]["title"] for r in ("figure", "panel", "average")] == ["Separate figures", "Separate panels", "Averaged together"]
    # The layer's row is named by its plot type: "Separate bars", "Separate points".
    mark = rows["mark"]["title"].removeprefix("Separate ").removesuffix("s")
    assert rows["mark"]["title"] == f"Separate {mark}s" and mark.isalpha(), rows["mark"]["title"]
    assert (rows["figure"]["keys"], rows["mark"]["keys"], rows["average"]["keys"]) == (["subject"], ["session"], ["trial"])
    assert rows["mark"]["count"] == f"2 {mark}s per panel" and rows["average"]["count"] == f"3 records per {mark}"

    # Figure > Panels is there once a key is a panel each (which keys are is
    # the board's; the section holds their grid).
    board_move(page, "session", "panel")
    rail_tab(page, "figure")
    page.wait_for_function("(js) => eval(js)().schemaKeysBeforePanels", arg=LEVELS_AND_CHIPS, timeout=30_000)
    seen = page.evaluate(LEVELS_AND_CHIPS)
    screenshot(page, server, "tabs-2-figure")
    log.info("[tabs dom] figure: %s", json.dumps(seen))
    assert seen["tabs"] == [["layers", "false"], ["figure", "true"], ["guided", "false"]]
    assert seen["figureShown"] and not seen["layersShown"] and seen["boardShown"], "the board stays above both tabs"
    assert seen["schemaKeysBeforePanels"], "Schema keys, then Filters, then Panels"
    assert seen["whereLabel"] == "where=" and seen["whereAdd"] == "+ where=…"
