"""The layers-and-levels journey in a real browser (layers plan, Stage 12).

Open Plot Studio on a trial-level signal → subject in "Separate figures" on the key board → Summary
→ add each trial's peak time as an axis line (the user's example). Each step is checked on the
real ``/api/plot/resolve`` reply the built bundle receives: one figure per
subject, the caption naming the roles, a band, and the mean peak time with
its spread drawn as layout shapes. Opt-in like every e2e test (gui_e2e.py). Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_layers_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import BOARD_JS, GROUP_BY_JS, STEP_TIMEOUT_MS, board, board_move, figures_by, gui_server, node, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

log = logging.getLogger(__name__)

MODULE = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class KneeAngle(BaseVariable):
        pass


    class BodyMass(BaseVariable):
        pass


    class PeakTime(BaseVariable):
        pass


    class Events(BaseVariable):
        pass


    def peak_time(angle):
        return float(np.argmax(np.asarray(angle, dtype=float)))
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from layer_steps import BodyMass, Events, KneeAngle, PeakTime, peak_time

    db = configure_database({db!r}, ["subject", "trial"])
    for s in ("1", "2"):
        BodyMass.save(70.0 + int(s), subject=s)
        for t in ("1", "2", "3"):
            # Each trial peaks at a different sample, so the peak times vary.
            KneeAngle.save(np.sin(np.linspace(0, 3, 20) - 0.3 * int(t)) + int(t), subject=s, trial=t)
            # Event times along the trace (workflow 2): int(t) + 1 of them.
            Events.save([2.0 + 4.0 * i for i in range(int(t) + 1)], subject=s, trial=t)
    for_each(peak_time, {{"angle": KneeAngle}}, [PeakTime], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("layers")
    (project / "layer_steps.py").write_text(MODULE)
    db = project / "layers.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "layer_steps.py")]) as srv:
        yield srv


def _resolved(response) -> dict:
    assert response.status == 200, response.text()[:2000]
    body = response.json()
    assert body.get("ok") is True, body.get("error")
    return body


def _figures_by(page, keys: list[str]):
    """``figures_by`` once the plot that opened is drawn. A move made while
    the opening ``/api/plot/resolve`` is still in flight is answered first by
    THAT resolve (the spec before the move), which is not the reply the
    journey reads (seen 2026-12-14: figure_level "trial" came back for a
    move of trial out of the figures)."""
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    page.wait_for_function(
        "() => [...document.querySelectorAll('.js-plotly-plot')].some(p => p.clientWidth > 400 && (p.data || []).length)",
        timeout=STEP_TIMEOUT_MS,
    )
    return figures_by(page, keys)


RAIL_DOM = """() => {
  const rect = el => { const r = el.getBoundingClientRect(); return [Math.round(r.top), Math.round(r.bottom)] }
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const list = document.querySelector('[data-testid="layers-list"]')
  const settings = document.querySelector('[data-testid="layer-settings"]')
  const group = t => document.querySelector(`[data-testid="rail-group-${t}"]`)
  const select = id => {
    const el = document.querySelector(`[data-testid="${id}"]`)
    return el && visible(el) ? {
      value: el.value,
      options: [...el.options].map(o => ({ value: o.value, text: o.textContent.trim(), disabled: o.disabled })),
    } : null
  }
  return {
    rows: [...document.querySelectorAll('[data-testid="layers-list"] [data-testid="layer-row"]')].map(r => ({
      name: r.dataset.layer,
      text: r.querySelector('span[title]') ? r.querySelector('span[title]').textContent : null,
      selected: r.getAttribute('aria-selected') === 'true',
      shown: r.querySelector('[data-testid="layer-visible"]').checked,
      opacity: getComputedStyle(r).opacity,
      draggable: r.draggable,
      kind: r.querySelector('[data-testid="layer-kind"]').textContent,
      remove: Boolean(r.querySelector('[data-testid="layer-remove"]')),
    })),
    rowsAnywhere: document.querySelectorAll('[data-testid="layer-row"]').length,
    list: list ? { role: list.getAttribute('role'), overflowY: getComputedStyle(list).overflowY, box: rect(list) } : null,
    settingsLayer: settings ? settings.dataset.layer : null,
    name: settings && settings.querySelector('[data-testid="layer-name"]') ? settings.querySelector('[data-testid="layer-name"]').value : null,
    fn: select('layer-function'),
    level: __GROUP_BY__,
    // The key board, pinned above the tabs: each row's keys and counts.
    board: __BOARD__,
    inputs: [...document.querySelectorAll('[data-testid^="layer-input-"]')].filter(visible).map(b => [b.dataset.testid, b.textContent.trim()]),
    labels: settings ? [...settings.querySelectorAll('label > span:first-child, div > span:first-child')].filter(visible).map(e => e.textContent.trim()) : [],
    markText: (() => { const n = settings && settings.querySelector('[data-testid="layer-mark-text"]'); return n ? n.textContent : null })(),
    colourInput: Boolean(settings && settings.querySelector('[data-testid="layer-colour"]')),
    picker: (() => {
      const title = [...document.querySelectorAll('div, h2, h3, span')].find(e => e.children.length === 0 && /^(Data|x|y) of layer /.test(e.textContent))
      if (!title) return null
      // The dialog itself (the nearest box holding its Apply button): the
      // pipeline canvas behind the studio has nodes of its own.
      let box = title
      while (box && ![...box.querySelectorAll('button')].some(b => b.textContent.trim() === 'Apply')) box = box.parentElement
      return {
        title: title.textContent,
        canvasNodes: box ? box.querySelectorAll('.react-flow__node').length : 0,
        loading: Boolean(box && box.textContent.includes('Loading the pipeline')),
        buttons: box ? [...box.querySelectorAll('button')].map(b => b.textContent.trim()).filter(Boolean) : [],
      }
    })(),
    groups: ['Layer', 'Figure', 'Not yet redesigned'].map(t => {
      const g = group(t)
      return g ? { title: t, shown: visible(g), open: g.querySelector('button').getAttribute('aria-expanded') === 'true', top: rect(g)[0] } : { title: t, missing: true }
    }),
    oldGroupsVisible: ['Data', 'Chart', 'Structure', 'Statistics', 'Appearance'].filter(t => visible(group(t))),
    coarser: (() => { const n = document.querySelector('[data-testid="coarser-notice"]'); return n ? n.textContent : null })(),
    warning: (() => { const n = document.querySelector('[data-testid="layer-coarser"]'); return n && visible(n) ? n.textContent : null })(),
  }
}""".replace("__GROUP_BY__", GROUP_BY_JS).replace("__BOARD__", BOARD_JS)


def rail_dom(page, step: str) -> dict:
    """The rail as the browser has it: read straight from the DOM (what dev
    tools would show), logged at every step so a failure shows the screen."""
    dom = page.evaluate(RAIL_DOM)
    log.info("[rail dom] %s: %s", step, json.dumps(dom))
    return dom


@pytest.mark.skip(reason="The type-first '+ Add layer' and the 'Mean ± spread' type were replaced by the levels-first rail (2026-12-12): tests/e2e/test_plot_levels_first_journey.py walks the new flow. Kept for the record.")
def test_one_figure_per_subject_summary_and_an_axis_line(page, server):
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()

    # Plot Studio opens on Step by step; the rail is the Advanced view.
    page.get_by_test_id("rail-tab-layers").click()
    body = _resolved(_figures_by(page, ["subject"]))
    log.info("[journey] level=subject -> %d figure(s)", body["figure_count"])
    assert body["figure_count"] == 2, "one figure per subject"
    caption = body["figures"][0]["figure"]["layout"]["meta"]["caption"]
    assert caption[0] == {"key": "Separate figures", "value": "subject"}
    page.get_by_test_id("role-caption").wait_for(timeout=STEP_TIMEOUT_MS)

    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        # Individual / Summary is the choice of FUNCTION, in the Layer
        # settings (three-section rail, Stage 5): Mean ± spread summarises.
        page.get_by_test_id("layer-function").select_option("band")
    spec = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    # The function's entry sets the type and Summary together (layers.chooseLayerFunction).
    assert [layer.get("summary") for layer in spec.get("layers", [])] == [True], "Summary is the layer's own (Stage 1)"
    assert [layer["kind"] for layer in spec.get("layers", [])] == ["band"]
    # The Layers list shows that one layer.
    assert page.get_by_test_id("layer-row").count() == 1
    _resolved(resolved.value)

    # The user's example: each trial's peak time on its trace's axis. In
    # Summary the trials are averaged, so it is one mean line and its SD band.
    # The resolve CARRYING the axis line: one still in flight from the
    # previous step can land first (found 2026-12-10, full e2e run).
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and "axis_line" in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS) as resolved:
        # "+ Add layer" → Event / axis lines (Stage 8: one add control).
        page.get_by_test_id("add-layer").select_option("axis:PeakTime")
    body = _resolved(resolved.value)
    sent = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    axis_lines = [layer for layer in sent.get("layers", []) if layer["kind"] == "axis_line"]
    assert [layer["slots"]["value"]["variable"] for layer in axis_lines] == ["PeakTime"]
    shapes = body["figures"][0]["figure"]["layout"].get("shapes", [])
    lines = [s for s in shapes if str(s.get("name", "")).startswith("reference:PeakTime")]
    bands = [s for s in shapes if str(s.get("name", "")).startswith("reference-band:PeakTime")]
    log.info("[journey] peak-time lines on figure 1: %s, bands: %d", [s.get("x0") for s in lines], len(bands))
    assert len(lines) == 1 and len(bands) == 1, "Summary: the mean peak time and its spread"
    assert 0 <= lines[0]["x0"] <= 19, "drawn on the trace's own sample axis"
    # On screen: the axis line is a row of the Layers list; selected, its
    # settings are its direction (no function, no inputs).
    dom = page.evaluate(RAIL_DOM)
    assert [(r["name"], r["kind"]) for r in dom["rows"]] == [("KneeAngle", "Mean ± spread"), ("PeakTime", "Axis line")], dom["rows"]
    page.get_by_test_id("layers-list").get_by_test_id("layer-row").nth(1).click()
    dom = page.evaluate(RAIL_DOM)
    log.info("[rail dom] axis line selected: %s", json.dumps({k: dom[k] for k in ("settingsLayer", "fn", "level", "inputs", "labels")}))
    assert dom["settingsLayer"] == "PeakTime" and dom["fn"] is None and dom["inputs"] == []
    assert page.get_by_test_id("layer-settings").locator("select").first.input_value() == "x"
    assert page.smoke_errors == [], page.smoke_errors


@pytest.mark.skip(reason="The type-first '+ Add layer' and the 'Mean ± spread' type were replaced by the levels-first rail (2026-12-12): tests/e2e/test_plot_levels_first_journey.py walks the new flow. Kept for the record.")
def test_event_lines_and_the_type_first_add_layer(page, server):
    """plan-plot-per-layer-reduction, Stage 8, both workflows of 2026-12-10:

    * workflow 2, clicked through: one figure per trial, then "+ Add layer"
      → Event / axis lines → Events (a 1-D vector): one vertical line per
      event on that trial's trace;
    * workflow 1's first step: "+ Add layer" offers the plot TYPE first,
      greys a type that cannot go on top of the first layer with the
      reason, and a type that can opens the variable picker.
    """
    # The panel's own [layers] lines, so a step that does nothing says why.
    page.on("console", lambda m: "[layers]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    moved = _figures_by(page, ["subject", "trial"])
    if moved is not None:
        _resolved(moved)

    add = page.get_by_test_id("add-layer")
    add.wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and "axis_line" in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS) as resolved:
        add.select_option("axis:Events")
    body = _resolved(resolved.value)
    sent = json.loads(resolved.value.request.post_data or "{}").get("spec", {})
    assert [l["slots"]["value"]["variable"] for l in sent["layers"] if l["kind"] == "axis_line"] == ["Events"]
    shapes = body["figures"][0]["figure"]["layout"].get("shapes", [])
    lines = sorted(s.get("x0") for s in shapes if str(s.get("name", "")).startswith("reference:Events"))
    log.info("[journey] event lines on figure 1: %s", lines)
    # Figure 1 is subject 1, trial 1: two events, at 2 and 6.
    assert lines == [2.0, 6.0], "one vertical line per event of the trial"

    # Workflow 1's first step: the type first. A bar cannot go on top of a
    # line (a categorical x axis): greyed, with the backend's reason.
    bar = add.locator("option[value=bar]")
    assert bar.is_disabled()
    assert "categorical" in (bar.get_attribute("title") or "")
    assert not add.locator("option[value=scatter]").is_disabled()
    add.select_option("scatter")
    # The layer is added at once, its inputs empty; no picker opens by itself
    # (user, 2026-12-10; test_add_layer_adds_an_empty_layer_at_once below).
    page.wait_for_function("() => document.querySelectorAll('[data-testid=layer-input-x][data-empty], [data-testid=layer-input-y][data-empty]').length === 2", timeout=STEP_TIMEOUT_MS)
    assert page.get_by_test_id("dag-picker").count() == 0
    assert page.smoke_errors == [], page.smoke_errors


#: The Layers list and the Layer pane's inputs, as an empty layer shows them.
EMPTY_LAYER_DOM = """() => ({
  rows: [...document.querySelectorAll('[data-testid="layers-list"] [data-testid="layer-row"]')].map(r => ({
    name: r.dataset.layer,
    selected: r.getAttribute('aria-selected') === 'true',
    noVariable: Boolean(r.querySelector('[data-testid="layer-no-variable"]')),
    kind: r.querySelector('[data-testid="layer-kind"]').textContent,
  })),
  settingsLayer: (document.querySelector('[data-testid="layer-settings"]') || {dataset: {}}).dataset.layer || null,
  name: (document.querySelector('[data-testid="layer-name"]') || {}).value ?? null,
  fn: (document.querySelector('[data-testid="layer-function"]') || {}).value ?? null,
  inputs: [...document.querySelectorAll('[data-testid^="layer-input-"]')].map(b => ({
    slot: b.dataset.testid.slice('layer-input-'.length), text: b.textContent.trim(), empty: b.dataset.empty === 'true',
  })),
  labels: [...document.querySelectorAll('[data-testid="layer-settings"] label > span:first-child, [data-testid="layer-settings"] div > span:first-child')].map(e => e.textContent.trim()),
  picker: Boolean(document.querySelector('[data-testid="dag-picker"]')),
  pickerTitle: (() => { const d = document.querySelector('[data-testid="dag-picker"]'); return d ? d.firstElementChild.firstElementChild.firstElementChild.textContent : null })(),
  // The studio's figure, not the sidebar's small preview of the variable.
  figure: [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400).length,
})"""


def empty_layer_dom(page, server, step: str) -> dict:
    dom = page.evaluate(EMPTY_LAYER_DOM)
    screenshot(page, server, f"empty-layer-{step}")
    log.info("[empty layer] %s: %s", step, json.dumps(dom))
    return dom


def _wait_dom(page, condition: str) -> None:
    """Wait until ``condition`` (JS over ``d``, the EMPTY_LAYER_DOM) holds."""
    try:
        page.wait_for_function(f"(js) => {{ const d = eval(js)(); return {condition} }}", arg=EMPTY_LAYER_DOM, timeout=15_000)
    except Exception as exc:
        raise AssertionError(
            f"never true: {condition}\ndom: {json.dumps(page.evaluate(EMPTY_LAYER_DOM))}\n"
            f"plots: {page.evaluate(PLOTS_JS)}"
        ) from exc


@pytest.mark.skip(reason="The type-first '+ Add layer' and the 'Mean ± spread' type were replaced by the levels-first rail (2026-12-12): tests/e2e/test_plot_levels_first_journey.py walks the new flow. Kept for the record.")
def test_add_layer_adds_an_empty_layer_at_once(page, server):
    """User, 2026-12-10: "+ Add layer" adds the layer immediately, with every
    setting at its default in the Layer pane. Its input is empty, drawn as a
    "+ Variable Variant" button, and only that button opens the canvas
    picker. Before, choosing a type opened the picker and nothing existed
    until Apply."""
    page.on("console", lambda m: "[layers]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    add = page.get_by_test_id("add-layer")
    add.wait_for(timeout=STEP_TIMEOUT_MS)
    _wait_dom(page, "d.figure >= 1 && d.rows.length === 1")
    before = empty_layer_dom(page, server, "0-opened")
    first = before["rows"][0]["name"]

    # --- the layer exists at once: listed, selected, its settings shown ------
    with page.expect_response(
        lambda r: "/api/plot/resolve" in r.url and '"Line"' in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS
    ) as resolved:
        add.select_option("line")
    body = _resolved(resolved.value)
    sent = _sent(resolved.value)
    assert [(layer["name"], layer.get("slots") or {}) for layer in sent["layers"]][1:] == [("Line", {})], sent["layers"]
    assert body["figure_count"] >= 1, "the figure is still the first layer's"
    _wait_dom(page, "d.settingsLayer === 'Line' && d.inputs.length === 1 && d.labels.includes('Colour')")
    dom = empty_layer_dom(page, server, "1-added")
    assert dom["picker"] is False, "no picker opens by itself"
    assert [(r["name"], r["selected"], r["noVariable"], r["kind"]) for r in dom["rows"]] == [
        (first, False, False, "Line"),
        ("Line", True, True, "Line"),
    ]
    assert (dom["name"], dom["fn"]) == ("Line", "line")
    assert dom["inputs"] == [{"slot": "value", "text": "+ Variable Variant", "empty": True}]
    assert {"Name", "Function", "Colour", "Opacity", "Line thickness", "Shade"} <= set(dom["labels"]), dom["labels"]
    assert dom["figure"] >= 1, "an empty layer leaves the figure as it was"

    # --- Cancel in the picker keeps the layer, still empty -------------------
    page.get_by_test_id("layer-input-value").click()
    _wait_dom(page, "d.pickerTitle === 'Which variable?'")
    page.get_by_role("button", name="Cancel").click()
    page.get_by_test_id("dag-picker").wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    dom = empty_layer_dom(page, server, "2-cancelled")
    assert [r["name"] for r in dom["rows"]] == [first, "Line"] and dom["inputs"][0]["empty"]

    # --- the button opens the picker; Apply fills the input and names the layer
    page.get_by_test_id("layer-input-value").click()
    _wait_dom(page, "d.pickerTitle === 'Which variable?'")
    picker = page.get_by_test_id("dag-picker")
    picker.locator(".react-flow__node-variableNode").filter(has_text="KneeAngle").click()
    picker.get_by_role("button", name="Apply").wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(
        lambda r: "/api/plot/resolve" in r.url and (r.request.post_data or "").count('"KneeAngle"') >= 2,
        timeout=STEP_TIMEOUT_MS,
    ) as resolved:
        picker.get_by_role("button", name="Apply").click()
    _resolved(resolved.value)
    layers = _sent(resolved.value)["layers"]
    assert layers[1]["slots"]["value"]["variable"] == "KneeAngle" and layers[1]["kind"] == "line"
    named = layers[1]["name"]
    assert named != "Line" and named.startswith("KneeAngle"), "its first variable names the layer"
    _wait_dom(page, f"d.settingsLayer === {json.dumps(named)} && d.inputs.length === 1 && !d.inputs[0].empty")
    dom = empty_layer_dom(page, server, "3-filled")
    assert [(r["name"], r["selected"], r["noVariable"]) for r in dom["rows"]] == [(first, False, False), (named, True, False)]
    assert dom["inputs"][0]["text"].startswith("⋔ KneeAngle"), dom["inputs"]

    # --- an x-y type: one empty button per input ----------------------------
    add.select_option("scatter")
    _wait_dom(page, "d.settingsLayer === 'Scatter' && d.inputs.length === 2")
    dom = empty_layer_dom(page, server, "4-scatter")
    assert dom["inputs"] == [
        {"slot": "x", "text": "+ Variable Variant", "empty": True},
        {"slot": "y", "text": "+ Variable Variant", "empty": True},
    ]
    assert dom["rows"][-1] == {"name": "Scatter", "selected": True, "noVariable": True, "kind": "Scatter"}

    # --- an empty plot: the first variable brings its default figure ---------
    for _ in range(len(dom["rows"])):
        page.get_by_test_id("layers-list").get_by_test_id("layer-remove").first.click()
    _wait_dom(page, "d.rows.length === 0")
    add.select_option("line")
    _wait_dom(page, "d.settingsLayer === 'Line' && d.inputs.length === 1 && d.inputs[0].empty")
    # Nothing is drawn, and the layer's settings are still all there.
    _wait_dom(page, "d.figure === 0 && d.labels.includes('Colour')")
    dom = empty_layer_dom(page, server, "5-only-an-empty-layer")
    assert [(r["name"], r["noVariable"]) for r in dom["rows"]] == [("Line", True)]
    assert {"Name", "Function", "Colour", "Opacity", "Line thickness", "Shade"} <= set(dom["labels"]), dom["labels"]
    assert page.get_by_text("No data in this figure").count() == 1
    page.get_by_test_id("layer-input-value").click()
    _wait_dom(page, "d.pickerTitle === 'Which variable?'")
    picker.locator(".react-flow__node-variableNode").filter(has_text="KneeAngle").click()
    picker.get_by_role("button", name="Apply").wait_for(timeout=STEP_TIMEOUT_MS)
    with page.expect_response(lambda r: "/api/plot/describe" in r.url, timeout=STEP_TIMEOUT_MS) as described:
        with page.expect_response(
            lambda r: "/api/plot/resolve" in r.url and '"KneeAngle"' in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS
        ) as resolved:
            picker.get_by_role("button", name="Apply").click()
    body = _resolved(resolved.value)
    sent = _sent(resolved.value)
    default = described.value.json()["spec"]
    assert [(layer["name"], layer["kind"], layer["slots"]["value"]["variable"]) for layer in sent["layers"]] == [
        ("KneeAngle", "line", "KneeAngle")
    ]
    for field in ("roles", "groups", "figure_level", "color"):
        assert sent.get(field) == default.get(field), f"the plot's first variable brings its default figure's {field}"
    assert body["figure_count"] >= 1
    _wait_dom(page, "d.rows.length === 1 && !d.rows[0].noVariable && d.figure >= 1")
    empty_layer_dom(page, server, "6-first-variable")
    assert page.smoke_errors == [], page.smoke_errors


def _sent(response) -> dict:
    return json.loads(response.request.post_data or "{}").get("spec", {})


def test_the_three_section_rail_layers_list(page, server):
    """The rail's first two sections (plan-plot-studio-three-section-rail):
    the Layers list (select, duplicate, hide, reorder, delete) and the
    selected layer's settings (plot type), with the key board above them
    saying which keys split the selected layer's lines."""
    page.on("console", lambda m: "[Plot Studio]" in m.text and log.info("[browser] %s", m.text[:600]))
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    # Subject is the one key in Separate figures (the plot opens with a
    # figure per trial: six). The move's own resolve is the one read.
    moved = _figures_by(page, ["subject"])
    assert moved is not None, "the plot opened with trial a figure each too"
    assert (_sent(moved).get("figure_level"), _sent(moved).get("figure_by")) == ("subject", ["subject"]), _sent(moved)
    assert _resolved(moved)["figure_count"] == 2

    rows = page.get_by_test_id("layers-list").get_by_test_id("layer-row")
    settings = page.get_by_test_id("layer-settings")
    dom = rail_dom(page, "opened")
    screenshot(page, server, "rail-1-opened")
    first = dom["settingsLayer"]
    assert [(r["name"], r["selected"], r["shown"], r["draggable"], r["remove"]) for r in dom["rows"]] == [(first, True, True, True, True)]
    assert dom["rowsAnywhere"] == 1, "one Layers list in the rail"
    assert dom["list"]["role"] == "listbox" and dom["list"]["overflowY"] == "auto"
    # Two tabs (2026-12-13): Layers shows the list, then the layer's settings;
    # the figure's settings and what is not redesigned are in the Figure tab.
    groups = {g["title"]: g for g in dom["groups"]}
    assert groups["Layer"]["shown"] and dom["list"]["box"][1] <= groups["Layer"]["top"], dom
    assert not groups["Figure"]["shown"] and not groups["Not yet redesigned"]["shown"], dom
    page.get_by_test_id("rail-tab-figure").click()
    groups = {g["title"]: g for g in rail_dom(page, "figure tab")["groups"]}
    assert groups["Figure"]["shown"] and not groups["Layer"]["shown"], groups
    assert groups["Figure"]["top"] < groups["Not yet redesigned"]["top"] and not groups["Not yet redesigned"]["open"], groups
    page.get_by_test_id("rail-tab-layers").click()
    assert dom["oldGroupsVisible"] == [], "the old groups are behind Not yet redesigned"
    assert dom["name"] == first and dom["fn"]["value"] == "line"
    assert dom["inputs"] and dom["inputs"][0][1].startswith("⋔ KneeAngle"), dom["inputs"]
    assert dom["board"]["rows"] == {"figure": ["subject"], "panel": [], "mark": ["trial"], "average": []}, dom["board"]
    assert dom["board"]["layer"] == first, "the board's lower half is the selected layer's"

    # Duplicate: a copy right after it, selected, every setting kept.
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and len(_sent(r).get("layers", [])) == 2, timeout=STEP_TIMEOUT_MS) as resolved:
        page.get_by_test_id("layer-duplicate").click()
    _resolved(resolved.value)
    names = [layer["name"] for layer in _sent(resolved.value)["layers"]]
    assert names[0] == first and names[1] != first
    copy = names[1]
    dom = rail_dom(page, "duplicated")
    assert [(r["name"], r["selected"]) for r in dom["rows"]] == [(first, False), (copy, True)]
    assert (dom["settingsLayer"], dom["name"]) == (copy, copy), "the copy is selected, and its settings shown"
    assert dom["fn"]["value"] == "line" and {"Colour", "Opacity", "Line thickness", "Shade"} <= set(dom["labels"]), dom["labels"]

    # Inputs open the pipeline canvas: the variable and its variant in one picker.
    page.get_by_test_id("layer-input-value").click()
    page.wait_for_function("() => [...document.querySelectorAll('div, h2, h3, span')].some(e => e.children.length === 0 && /^Data of layer /.test(e.textContent))", timeout=STEP_TIMEOUT_MS)
    page.wait_for_function("(js) => { const p = eval(js)().picker; return p && !p.loading && p.canvasNodes >= 3 }", arg=RAIL_DOM, timeout=STEP_TIMEOUT_MS)
    dom = rail_dom(page, "input picker open")
    screenshot(page, server, "rail-2-input-picker")
    assert dom["picker"]["title"] == f"Data of layer {copy}" and dom["picker"]["canvasNodes"] >= 3, dom["picker"]
    assert {"Cancel", "← Variable", "Apply"} <= set(dom["picker"]["buttons"]), "the same picker changes the variable"
    page.get_by_role("button", name="Cancel").click()
    page.wait_for_function("() => ![...document.querySelectorAll('div, h2, h3, span')].some(e => e.children.length === 0 && /^Data of layer /.test(e.textContent))", timeout=STEP_TIMEOUT_MS)

    # The copy becomes the mean ± spread, on top of the trials' lines: its
    # LEVEL says so (levels-first rail, L2: a line and its mean are one type).
    assert board(page)["layer"] == copy, "the board's lower half follows the selected layer"
    resolved_response = board_move(page, "trial", "average")
    assert resolved_response is not None, "the copy drew every trial: averaging trial is one move"
    body = _resolved(resolved_response)
    layers = _sent(resolved_response)["layers"]
    # A move on the board writes every layer's split in full (figure keys +
    # its line keys + panel keys): the first layer's, unsaid before, is now
    # said, and is the same split.
    assert [(layer["kind"], layer.get("group_by"), layer.get("level")) for layer in layers] == [
        ("line", ["subject", "trial"], None), ("line", ["subject"], None),
    ]
    log.info("[rail] line + mean: %d figure(s), the mean grouped by %r", body["figure_count"], layers[1].get("group_by"))
    log.info("[rail] sent spec: %s", json.dumps(_sent(resolved_response))[:3000])
    assert body["figure_count"] == 2
    dom = rail_dom(page, "the copy is a mean")
    screenshot(page, server, "rail-3-line-and-mean")
    assert [r["kind"] for r in dom["rows"]] == ["Line", "Line"]
    assert dom["fn"]["value"] == "line"
    # The board's lower half, for the copy: trial is the one key inside the
    # figure, and it is averaged. The figure's key is not a chip of the
    # layer's rows (a line coarser than its figure cannot be made here).
    assert [(o["value"], o["chosen"]) for o in dom["level"]["options"]] == [("trial", False)], dom["level"]
    assert dom["level"]["keys"] == ["subject"] and dom["level"]["value"] == "", dom["level"]
    assert dom["board"]["layer"] == copy and dom["board"]["rows"] == {"figure": ["subject"], "panel": [], "mark": [], "average": ["trial"]}, dom["board"]
    assert dom["board"]["counts"] == {
        "figure": "2 figures", "panel": "1 panel per figure", "mark": "1 line per panel", "average": "3 records per line",
    }, dom["board"]
    assert "Line thickness" in dom["labels"] and dom["colourInput"], dom["labels"]
    assert dom["coarser"] is None and dom["warning"] is None
    # Seen in the screenshot (2026-12-10): the mean read "one line per trial", the line's words.
    assert dom["markText"] is None, dom["markText"]

    # Trial to Separate figures: a figure key splits EVERY layer, so the copy
    # is one line per trial again (the board cannot leave a layer coarser
    # than its figure, so nothing warns about one).
    moved = board_move(page, "trial", "figure")
    assert moved is not None
    assert _resolved(moved)["figure_count"] == 6, "one figure per trial"
    sent = _sent(moved)
    assert (sent.get("figure_level"), sent.get("figure_by")) == ("trial", ["subject", "trial"]), sent
    assert [layer.get("group_by") for layer in sent["layers"]] == [["subject", "trial"], ["subject", "trial"]], sent["layers"]
    dom = rail_dom(page, "trial is a figure each")
    screenshot(page, server, "rail-4-trial-a-figure")
    assert dom["board"]["rows"] == {"figure": ["subject", "trial"], "panel": [], "mark": [], "average": []}, dom["board"]
    assert dom["board"]["counts"]["figure"] == "6 figures" and dom["board"]["counts"]["average"] == "nothing averaged", dom["board"]
    assert dom["coarser"] is None and dom["warning"] is None
    # Back out of the figures: trial is a line each in both layers; averaged
    # again in the copy, it is the subject's mean as before.
    moved = board_move(page, "trial", "mark")
    assert _resolved(moved)["figure_count"] == 2
    assert [layer.get("group_by") for layer in _sent(moved)["layers"]] == [["subject", "trial"], ["subject", "trial"]], _sent(moved)["layers"]
    moved = board_move(page, "trial", "average")
    assert _resolved(moved)["figure_count"] == 2
    assert [layer.get("group_by") for layer in _sent(moved)["layers"]] == [["subject", "trial"], ["subject"]], _sent(moved)["layers"]

    # Untick the copy: left out of the figure, its settings kept.
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and '"visible":false' in (r.request.post_data or "").replace(" ", ""), timeout=STEP_TIMEOUT_MS) as resolved:
        rows.nth(1).get_by_test_id("layer-visible").uncheck()
    _resolved(resolved.value)
    hidden = _sent(resolved.value)["layers"][1]
    assert hidden["visible"] is False and hidden["kind"] == "line" and hidden.get("group_by") == ["subject"]
    dom = rail_dom(page, "the mean is hidden")
    assert [(r["shown"], r["opacity"]) for r in dom["rows"]] == [(True, "1"), (False, "0.5")]
    assert dom["settingsLayer"] == copy and dom["fn"]["value"] == "line", "hidden, its settings still there"
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and "visible" not in (r.request.post_data or ""), timeout=STEP_TIMEOUT_MS) as resolved:
        rows.nth(1).get_by_test_id("layer-visible").check()
    _resolved(resolved.value)

    # Alt+↑ moves the selected layer up: the list's order is the draw order.
    page.get_by_test_id("layers-list").focus()
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and [l["name"] for l in _sent(r).get("layers", [])] == [copy, first], timeout=STEP_TIMEOUT_MS) as resolved:
        page.keyboard.press("Alt+ArrowUp")
    _resolved(resolved.value)
    dom = rail_dom(page, "moved up")
    assert [(r["name"], r["selected"]) for r in dom["rows"]] == [(copy, True), (first, False)]

    # Click selects; ✕ removes, and a neighbour takes the selection.
    rows.nth(1).click()
    assert settings.get_attribute("data-layer") == first
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and len(_sent(r).get("layers", [])) == 1, timeout=STEP_TIMEOUT_MS) as resolved:
        rows.nth(1).get_by_test_id("layer-remove").click()
    _resolved(resolved.value)
    dom = rail_dom(page, "removed")
    screenshot(page, server, "rail-5-removed")
    assert [(r["name"], r["selected"]) for r in dom["rows"]] == [(copy, True)]
    assert dom["settingsLayer"] == copy
    assert page.smoke_errors == [], page.smoke_errors


FIGURE_DOM = """() => [...document.querySelectorAll('.js-plotly-plot')].flatMap(gd => (gd.data || []).map(t => ({
  name: t.name, type: t.type, opacity: t.opacity, color: (t.line || {}).color, width: (t.line || {}).width,
})))"""


def test_the_layer_settings_edit_the_figure_on_screen(page, server):
    """Section 2 and the list's mouse: each edit is checked where the user
    sees it, in the rail's DOM and in the drawn figure's own traces."""
    open_canvas(page, server)
    node(page, "variable", "KneeAngle").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    _resolved(_figures_by(page, ["subject"]))
    rows = page.get_by_test_id("layers-list").get_by_test_id("layer-row")
    first = rail_dom(page, "opened")["settingsLayer"]
    before = page.evaluate(FIGURE_DOM)
    log.info("[figure dom] before: %s", json.dumps(before))
    assert before, "the figure is drawn as traces"

    # Rename: the list, the settings and the selection follow the new name.
    name = page.get_by_test_id("layer-name")
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and [l["name"] for l in _sent(r).get("layers", [])] == ["Trials"], timeout=STEP_TIMEOUT_MS) as resolved:
        name.fill("Trials")
        name.press("Enter")
    _resolved(resolved.value)
    dom = rail_dom(page, "renamed")
    assert [(r["name"], r["selected"]) for r in dom["rows"]] == [("Trials", True)] and dom["settingsLayer"] == "Trials", (first, dom["rows"])

    # Colour and opacity are the layer's own: sent on the layer, drawn in the figure.
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and _sent(r)["layers"][0].get("colour") == "#ff0000", timeout=STEP_TIMEOUT_MS) as resolved:
        page.get_by_test_id("layer-colour").fill("#ff0000")
    _resolved(resolved.value)
    opacity = page.get_by_test_id("layer-settings").locator("label", has_text="Opacity").locator("input")
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and _sent(r)["layers"][0].get("alpha") == 0.4, timeout=STEP_TIMEOUT_MS) as resolved:
        opacity.fill("0.4")
        opacity.press("Enter")
    _resolved(resolved.value)
    page.wait_for_function("() => JSON.stringify([...document.querySelectorAll('.js-plotly-plot')].flatMap(gd => gd.data || [])).toLowerCase().match(/#ff0000|255, ?0, ?0/)", timeout=STEP_TIMEOUT_MS)
    after = page.evaluate(FIGURE_DOM)
    log.info("[figure dom] red at 0.4: %s", json.dumps(after))
    screenshot(page, server, "rail-6-red-lines")
    drawn = json.dumps(page.evaluate("() => [...document.querySelectorAll('.js-plotly-plot')].flatMap(gd => gd.data || [])")).lower()
    assert "0.4" in drawn, "the opacity reached the drawn traces"

    # A second layer, then DRAG it above the first with the mouse.
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and len(_sent(r).get("layers", [])) == 2, timeout=STEP_TIMEOUT_MS) as resolved:
        page.get_by_test_id("layer-duplicate").click()
    _resolved(resolved.value)
    copy = rail_dom(page, "duplicated")["settingsLayer"]
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and [l["name"] for l in _sent(r).get("layers", [])] == [copy, "Trials"], timeout=STEP_TIMEOUT_MS) as resolved:
        rows.nth(1).drag_to(rows.nth(0))
    _resolved(resolved.value)
    dom = rail_dom(page, "dragged above")
    assert [r["name"] for r in dom["rows"]] == [copy, "Trials"]

    # Delete on the keyboard removes the selected layer.
    page.get_by_test_id("layers-list").focus()
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url and len(_sent(r).get("layers", [])) == 1, timeout=STEP_TIMEOUT_MS) as resolved:
        page.keyboard.press("Delete")
    _resolved(resolved.value)
    dom = rail_dom(page, "deleted by key")
    assert len(dom["rows"]) == 1 and dom["rows"][0]["selected"]

    # What is not redesigned yet is one click away, as it was.
    page.get_by_test_id("rail-tab-figure").click()
    page.get_by_test_id("rail-group-Not yet redesigned").locator("button").first.click()
    dom = rail_dom(page, "parked group opened")
    screenshot(page, server, "rail-7-parked-open")
    # Since 2026-12-13 it no longer holds a Data group (Schema keys
    # is in Figure), nor Grouping and the key-by-key roles for a plot with a
    # figure level: Structure is there only for Compare or a panel Layout.
    assert dom["groups"][2]["open"], dom["groups"]
    assert "Data" not in dom["oldGroupsVisible"], dom["oldGroupsVisible"]
    parked = page.get_by_test_id("rail-group-Not yet redesigned")
    assert parked.get_by_text("Colours by key", exact=True).count() == 0, "replaced by each layer's Colour by"
    assert parked.get_by_text("Grouping", exact=True).count() == 0, "replaced by the key board (a row's chip order is the key order)"
    assert parked.locator('[data-testid="older-key-roles"]').count() == 0, "replaced by the levels"
    figure = page.get_by_test_id("rail-group-Figure")
    assert figure.get_by_text("Schema keys", exact=True).count() == 1, "the location picker is in Figure"
    # Filters and Key order left Figure with the Derived keys window
    # (.claude/plan-derived-keys-window.md): the key board says both.
    for gone in ("Filters", "Key order"):
        assert figure.get_by_text(gone, exact=True).count() == 0, f"{gone} is no longer a Figure section"
    # Colours left with them and came back the next day (2026-12-15, user:
    # per-level hex colours are necessary); Legend is new that day.
    for back in ("Colours", "Legend"):
        assert figure.get_by_text(back, exact=True).count() >= 1, f"{back} is a Figure section"
    assert page.smoke_errors == [], page.smoke_errors


#: For a failure message: what each plot element on the page holds.
PLOTS_JS = """() => [...document.querySelectorAll('.js-plotly-plot')].map(p => ({
  traces: p.querySelectorAll('.trace').length, size: [p.clientWidth, p.clientHeight],
  text: p.innerText.slice(0, 120), parent: p.parentElement.getAttribute('style'),
}))"""
