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

from gui_e2e import STEP_TIMEOUT_MS, gui_server, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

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
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from levels_steps import (
        BodyMass, Emg, EmgCount, KneeAngle, MassTwice, PeakTime, StepLength, StepTwice,
        emg_count, mass_twice, peak_time, step_twice,
    )

    db = configure_database({db!r}, ["subject", "session", "trial"])
    for i, s in enumerate(("1", "2")):
        BodyMass.save(70.0 + i, subject=s)
        for j, e in enumerate(("post", "pre")):
            for k, t in enumerate(("1", "2", "3")):
                where = dict(subject=s, session=e, trial=t)
                StepLength.save(10.0 * i + j + 0.1 * k, **where)
                KneeAngle.save(np.sin(np.linspace(0, 3, 20)) + 10.0 * i + j + 0.1 * k, **where)
                Emg.save({{"RHAM": np.arange(8.0) + k, "RTA": np.arange(8.0) * 2 + k, "LMG": np.arange(8.0) * 3 + k}}, **where)
    every = dict(subject=[], session=[], trial=[])
    for_each(peak_time, {{"angle": KneeAngle}}, [PeakTime], **every)
    for_each(step_twice, {{"step": StepLength}}, [StepTwice], **every)
    for_each(emg_count, {{"emg": Emg}}, [EmgCount], **every)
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
    tops: { figurePer: top(q('one-figure-per')), layers: top(q('layers-list-section')), settings: top(settings) },
    figureLevel: select('figure-level-select'),
    figureRefused: text('figure-level-refused'),
    rows: [...document.querySelectorAll('[data-testid="layers-list"] [data-testid="layer-row"]')].map(r => ({
      name: r.dataset.layer,
      selected: r.getAttribute('aria-selected') === 'true',
      noVariable: Boolean(r.querySelector('[data-testid="layer-no-variable"]')),
      kind: r.querySelector('[data-testid="layer-kind"]').textContent.trim(),
    })),
    addLayer: q('add-layer') ? { tag: q('add-layer').tagName, text: q('add-layer').textContent.trim() } : null,
    settingsLayer: settings ? settings.dataset.layer : null,
    // The order the Layer pane's controls come in, top to bottom.
    order: settings ? ['layer-input-value', 'layer-input-y', 'layer-function', 'layer-level']
      .map(id => [id, settings.querySelector(`[data-testid="${id}"]`)]).filter(([, el]) => visible(el))
      .sort((a, b) => top(a[1]) - top(b[1])).map(([id]) => id) : [],
    inputs: [...document.querySelectorAll('[data-testid^="layer-input-"]')].filter(visible).map(b => ({
      slot: b.dataset.testid.slice('layer-input-'.length), text: b.textContent.trim(), empty: b.dataset.empty === 'true',
    })),
    plotType: select('layer-function'),
    level: select('layer-level'),
    levelLabel: text('layer-level-label'),
    averages: text('layer-averages'),
    spread: select('layer-spread'),
    axis: select('layer-axis'),
    markLevel: select('mark-level-select'),
    arrange: [...document.querySelectorAll('[data-testid="arrange-select"]')].map(el => [el.dataset.key, el.value]),
    keyOrder: [...document.querySelectorAll('[data-testid="key-order-row"]')].map(el => el.dataset.key),
    columns: [...document.querySelectorAll('[data-testid="layer-column"]')].map(el => [el.dataset.column, el.checked]),
    columnsSummary: text('layer-columns-summary-value'),
    olderRolesOpen: q('older-key-roles') ? q('older-key-roles').open : null,
    picker: Boolean(q('dag-picker')),
    figure: plot ? {
      traces: plot.data.map(t => ({ type: t.type, mode: t.mode || null, name: t.name || null, fill: t.fill || null, n: (t.y || []).length, x: nums(t.x).slice(0, 12), y: nums(t.y).slice(0, 12) })),
      panels: Object.keys(plot.layout).filter(k => /^xaxis\\d*$/.test(k)).length,
      shapes: (plot.layout.shapes || []).map(s => s.name || ''),
    } : null,
  }
}"""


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


def _open(page, server, variable: str) -> None:
    page.on("console", lambda m: ("[layers]" in m.text or "[Plot Studio]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", variable).click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_text("Advanced", exact=True).first.click()
    page.get_by_test_id("figure-level-select").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.rows.length === 1")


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

    # (1) "One figure per" is the first control: above the Layers list,
    # every level offered, and no "Not set".
    assert seen["tops"]["figurePer"] < seen["tops"]["layers"] < seen["tops"]["settings"], seen["tops"]
    assert [o["value"] for o in seen["figureLevel"]["options"]] == ["*", "subject", "session", "trial"]
    assert seen["figureLevel"]["value"] in ("*", "subject", "session", "trial")
    assert all("not set" not in o["text"].lower() for o in seen["figureLevel"]["options"])

    with _resolving(page, '"figure_level":"subject"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("subject")
    assert _body(resolved.value)["figure_count"] == 2, "one figure per subject"
    wait(page, "d.figureLevel.value === 'subject' && d.level")

    # (4c) the plot types are the ones this variable can be drawn as: one
    # number per record cannot be a line, greyed with the reason.
    seen = dom(page, server, "2-per-subject")
    types = {o["value"]: o for o in seen["plotType"]["options"]}
    assert types["line"]["disabled"] and "1-D variable" in (types["line"]["reason"] or ""), types["line"]
    assert not types["bar"]["disabled"]
    assert "band" not in types, "a line and its mean are one plot type: the level decides"
    assert seen["order"] == ["layer-input-value", "layer-function", "layer-level"], "Data, then Plot type, then the level"
    # (2) the Variable Variant control stays after it is chosen.
    assert seen["inputs"] == [{"slot": "value", "text": "⋔ StepLength", "empty": False}]

    if seen["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"') as resolved:
            page.get_by_test_id("layer-function").select_option("bar")
        _body(resolved.value)
    wait(page, "d.plotType.value === 'bar' && d.levelLabel === 'One bar per'")

    # (4d) one bar per trial: every record of the figure's subject.
    with _resolving(page, '"level":"trial"') as resolved:
        page.get_by_test_id("layer-level").select_option("trial")
    _body(resolved.value)
    wait(page, "d.level.value === 'trial' && d.figure && d.figure.traces.some(t => t.type === 'bar')")
    seen = dom(page, server, "3-bar-per-trial")
    assert seen["averages"] == "Each bar is one record: nothing is averaged."
    assert seen["spread"] is None
    assert _bars(seen) == [0.0, 0.1, 0.2, 1.0, 1.1, 1.2], "subject 1's six trials"

    # One bar per session: the mean of that session's three trials.
    with _resolving(page, '"level":"session"') as resolved:
        page.get_by_test_id("layer-level").select_option("session")
    _body(resolved.value)
    wait(page, "d.level.value === 'session' && d.averages && d.averages.includes('mean')")
    seen = dom(page, server, "4-bar-per-session")
    assert seen["averages"] == "Each bar is the mean over trial."
    assert seen["spread"] is not None and seen["spread"]["value"] == "sd"
    assert _bars(seen) == [0.1, 1.1], "the mean of each session's trials"
    assert [r["kind"] for r in seen["rows"]] == ["Bar + error"]

    # (5) the figure's default mark level: the layer goes back to "the
    # figure's", and the Figure settings choose it for every layer.
    with _resolving(page) as resolved:
        page.get_by_test_id("layer-level").select_option("")
    assert "level" not in _sent(resolved.value)["layers"][0]
    page.get_by_test_id("rail-group-Figure").locator("button").first.click() if page.get_by_test_id("mark-level-select").count() == 0 or not page.get_by_test_id("mark-level-select").is_visible() else None
    page.get_by_test_id("mark-level-select").wait_for(timeout=STEP_TIMEOUT_MS)
    with _resolving(page, '"mark_level":"session"') as resolved:
        page.get_by_test_id("mark-level-select").select_option("session")
    _body(resolved.value)
    wait(page, "d.level.value === '' && d.level.text === 'Same as the figure (session)'")
    seen = dom(page, server, "5-figure-default-session")
    assert [o["value"] for o in seen["markLevel"]["options"]] == ["", "subject", "session", "trial"]
    assert _bars(seen) == [0.1, 1.1], "the layer draws at the figure's default level"
    assert seen["averages"] == "Each bar is the mean over trial."
    # The layer overrides the default.
    with _resolving(page, '"level":"trial"') as resolved:
        page.get_by_test_id("layer-level").select_option("trial")
    _body(resolved.value)
    wait(page, "d.level.value === 'trial' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 6")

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
    assert seen["level"] is None, "no level before there is data"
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
    # (4d) its level inherits the figure's default until it names its own.
    assert seen["level"]["value"] == "" and seen["level"]["text"] == "Same as the figure (session)"
    assert seen["averages"] == "Each bar is the mean over trial."
    assert page.smoke_errors == [], page.smoke_errors


def test_a_line_per_trial_or_its_mean_per_session_and_an_axis_line_as_a_plot_type(page, server):
    _open(page, server, "KneeAngle")
    with _resolving(page, '"figure_level":"subject"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("subject")
    assert _body(resolved.value)["figure_count"] == 2
    wait(page, "d.level && d.levelLabel === 'One line per'")

    with _resolving(page, '"level":"trial"') as resolved:
        page.get_by_test_id("layer-level").select_option("trial")
    _body(resolved.value)
    wait(page, "d.level.value === 'trial' && d.figure.traces.filter(t => t.n === 20).length === 6")
    seen = dom(page, server, "line-1-per-trial")
    assert seen["averages"] == "Each line is one record: nothing is averaged."
    assert seen["plotType"]["value"] == "line"
    assert "band" not in [o["value"] for o in seen["plotType"]["options"]]

    # The level alone turns the lines into a mean with its spread.
    with _resolving(page, '"level":"session"') as resolved:
        page.get_by_test_id("layer-level").select_option("session")
    sent = _sent(resolved.value)
    assert sent["layers"][0]["kind"] == "line" and "summary" not in sent["layers"][0], "the rail writes the level, nothing else"
    _body(resolved.value)
    wait(page, "d.level.value === 'session' && d.averages.includes('mean') && d.figure.traces.some(t => t.fill)")
    seen = dom(page, server, "line-2-per-session")
    assert seen["averages"] == "Each line is the mean over trial."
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
    wait(page, "d.settingsLayer === 'PeakTime' && d.plotType && !d.plotType.disabled")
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


def test_the_plots_own_key_order_puts_session_above_subject(page, server):
    _open(page, server, "StepLength")
    with _resolving(page, '"figure_level":"session"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("session")
    assert _body(resolved.value)["figure_count"] == 4, "the dataset's order: one figure per subject AND session"
    wait(page, "d.figureLevel.value === 'session' && d.plotType")
    if page.evaluate(DOM)["plotType"]["value"] != "bar":
        with _resolving(page, '"kind":"bar"'):
            page.get_by_test_id("layer-function").select_option("bar")
    if not page.get_by_test_id("key-order").is_visible():
        page.get_by_test_id("rail-group-Figure").locator("button").first.click()
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    page.get_by_test_id("key-order").locator("summary").click()
    wait(page, "d.keyOrder.join() === 'subject,session,trial'")

    with _resolving(page, '"key_order":["session","subject","trial"]') as resolved:
        page.locator('[data-testid="key-order-row"][data-key="session"] [data-testid="key-up"]').click()
    body = _body(resolved.value)
    assert body["figure_count"] == 2, "one figure per session, every subject in it"
    wait(page, "d.keyOrder.join() === 'session,subject,trial' && d.figureLevel.options.map(o => o.value).join() === '*,session,subject,trial'")

    with _resolving(page, '"level":"subject"') as resolved:
        page.get_by_test_id("layer-level").select_option("subject")
    _body(resolved.value)
    wait(page, "d.level.value === 'subject' && d.figure.traces.filter(t => t.type === 'bar').reduce((n, t) => n + t.n, 0) === 2")
    seen = dom(page, server, "order-1-session-above-subject")
    assert seen["averages"] == "Each bar is the mean over trial."
    # Session "post" (index 0): subject 1 → 0.1, subject 2 → 10.1.
    assert _bars(seen) == [0.1, 10.1]
    assert seen["olderRolesOpen"] in (False, None), "the key-by-key roles are folded away"

    with _resolving(page) as resolved:
        page.get_by_test_id("key-order-reset").click()
    assert "key_order" not in _sent(resolved.value)
    wait(page, "d.keyOrder.join() === 'subject,session,trial'")
    assert page.smoke_errors == [], page.smoke_errors


def test_columns_are_chosen_beside_the_variable_and_a_level_the_data_lacks_is_greyed(page, server):
    _open(page, server, "Emg")
    with _resolving(page, '"figure_level":"subject"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("subject")
    _body(resolved.value)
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


def test_a_figure_level_the_plotted_variable_does_not_have_is_greyed_with_the_reason(page, server):
    _open(page, server, "BodyMass")
    seen = dom(page, server, "greyed-1")
    levels = {o["value"]: o for o in seen["figureLevel"]["options"]}
    assert not levels["*"]["disabled"] and not levels["subject"]["disabled"]
    for key in ("session", "trial"):
        assert levels[key]["disabled"], levels[key]
        assert levels[key]["reason"] == f"BodyMass is recorded per subject: it has no {key} to make one figure of."
    assert "session, trial" in seen["figureRefused"] and "BodyMass is recorded per subject" in seen["figureRefused"]
    assert page.smoke_errors == [], page.smoke_errors
