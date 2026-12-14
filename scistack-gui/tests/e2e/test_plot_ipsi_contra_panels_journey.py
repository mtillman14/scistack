"""One panel per muscle column, each painted Ipsi or Contra, in a real
browser: a COMPARISON key (a derived key with ``compare_with``).

The user's figure (2026-12-13): ``EmgNorm`` holds one column per sided muscle
(LHAM, RHAM) for every gait cycle, and which leg a cycle is lives in
``Segmented.side``, a column of ANOTHER variable. Wanted: one figure per
cycle, one panel per column, and each panel's line coloured by whether its
muscle is on the cycle's own leg ("Ipsi") or the other ("Contra"), so the
colours mean the same on an L cycle and an R one.

Cycles 1 and 3 are left, 2 and 4 right. So

    cycle 1 (L)   LHAM panel: Ipsi     RHAM panel: Contra
    cycle 2 (R)   LHAM panel: Contra   RHAM panel: Ipsi

What this pins, all four of the user's notes at once:

1. the tooltip names the key of every value (``cycle=1; ColName=LHAM; ...``);
2. ``ColName`` can be ticked in "One line per" beside derived keys, and
   gives a panel per column;
3. the joined column reads ``Segmented.side`` wherever it is named;
4. the comparison key is made in the Derived keys editor, in one row.

Opt-in like every e2e test (gui_e2e.py). Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_ipsi_contra_panels_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, gui_server, node, open_canvas, page, screenshot, seed, server_log_lines  # noqa: E402,F401 (page is a fixture)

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
    project = tmp_path_factory.mktemp("ipsi")
    (project / "compare_steps.py").write_text(MODULE)
    db = project / "compare.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "compare_steps.py")]) as srv:
        yield srv


#: The rail and every figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const all = id => [...document.querySelectorAll(`[data-testid="${id}"]`)].filter(visible)
  const q = id => all(id)[0] || null
  const options = el => [...el.options].map(o => [o.value, o.textContent.trim()])
  const keys = document.querySelector('[data-testid="layer-derived-keys"]')
  const section = document.querySelector('[data-testid="comparison-keys"]')
  const hover = t => {
    const c = t.customdata
    const first = Array.isArray(c) ? (Array.isArray(c[0]) ? c[0].join(' ') : c[0]) : null
    return [first, Array.isArray(t.text) ? t.text[0] : t.text, t.hovertemplate, t.hovertext].filter(v => typeof v === 'string').join(' ## ')
  }
  const plots = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)
  return {
    derivedKeys: keys ? keys.dataset.keys : null,
    comparisonKeys: section ? section.dataset.keys : null,
    add: Boolean(q('comparison-key-add')),
    rows: all('comparison-key').map(row => ({
      key: row.dataset.key,
      text: row.dataset.text,
      name: row.querySelector('[data-testid="comparison-key-name"]').value,
      left: row.querySelector('[data-testid="comparison-key-left"]').value,
      right: row.querySelector('[data-testid="comparison-key-right"]').value,
      rightLabel: (o => (o ? o.textContent.trim() : null))(row.querySelector('[data-testid="comparison-key-right"]').selectedOptions[0]),
      equal: row.querySelector('[data-testid="comparison-key-equal"]').value,
      differ: row.querySelector('[data-testid="comparison-key-differ"]').value,
    })),
    draft: q('comparison-key-draft') ? {
      left: options(q('comparison-key-draft').querySelector('[data-testid="comparison-key-left"]')),
      right: options(q('comparison-key-draft').querySelector('[data-testid="comparison-key-right"]')),
    } : null,
    error: q('comparison-key-error') ? q('comparison-key-error').textContent.trim() : null,
    colourBy: q('layer-colour-by') ? q('layer-colour-by').value : null,
    colourOptions: q('layer-colour-by') ? options(q('layer-colour-by')) : [],
    groupBy: [...document.querySelectorAll('[data-testid="group-by-key"]')].map(b => [b.dataset.key, b.dataset.chosen === '1', b.textContent.trim()]),
    figureLevels: q('figure-level-select') ? options(q('figure-level-select')) : [],
    notes: all('layer-notes').map(n => n.textContent.trim()),
    figures: plots.map(plot => ({
      title: ((plot.layout.title || {}).text) || null,
      // The panel titles (plotly annotations over each subplot).
      panels: (plot.layout.annotations || []).map(a => a.text).filter(Boolean),
      legend: (plot.layout.legend && plot.layout.legend.title && plot.layout.legend.title.text) || null,
      traces: plot.data.filter(t => (t.y || []).length).map(t => ({
        name: t.name || null,
        axis: t.xaxis || 'x',
        colour: (t.line || {}).color || (t.marker || {}).color || null,
        hover: hover(t),
      })),
    })),
  }
}"""


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"ipsi-{step}")
    log.info("[ipsi dom] %s: %s", step, json.dumps(seen))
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


def _typed(page, locator, text: str, needle: str):
    """Type into one of the keys editor's cells and leave it (it writes on
    leaving); the resolve that follows carries ``needle``."""
    with _resolving(page, needle) as resolved:
        locator.fill(text)
        locator.press("Enter")
    return _body(resolved.value)


MUSCLE_SIDE = {"LHAM": "L", "RHAM": "R"}
COLUMN = "var:Segmented\x00side"


def _tick_only(page, wanted: set[str]) -> None:
    """Tick exactly ``wanted`` in "One line per", one button at a time."""
    for _ in range(10):
        state = {key: on for key, on, _text in page.evaluate(DOM)["groupBy"]}
        change = next((k for k, on in state.items() if on != (k in wanted)), None)
        if change is None:
            return
        with _resolving(page, '"group_by"') as resolved:
            page.locator(f'[data-testid="group-by-key"][data-key="{change}"]').click()
        _body(resolved.value)
        wait(page, f"d.groupBy.some(g => g[0] === {change!r} && g[1] === {'true' if change in wanted else 'false'})")
    raise AssertionError(f"One line per never settled on {wanted}: {page.evaluate(DOM)['groupBy']}")


def test_a_panel_per_column_painted_ipsi_or_contra(page, server):
    page.on("console", lambda m: "[Plot Studio]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "EmgNorm").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("figure-level-select").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figures.length > 0")

    # The muscle's side, typed once against the column names.
    page.get_by_test_id("layer-derived-keys").locator("summary").click()
    with _resolving(page, '"Key"') as resolved:
        page.locator('[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-add"]').click()
    _body(resolved.value)
    _typed(page, page.locator('[data-testid="derived-key-name"][data-key="Key"]'), "MuscleSide", '"MuscleSide"')
    for column, level in MUSCLE_SIDE.items():
        cell = page.locator(f'[data-testid="derived-key-level"][data-key="MuscleSide"][data-level="{column}"]')
        _typed(page, cell, level, f'"{column}":"{level}"')
    wait(page, "d.derivedKeys === 'MuscleSide'")

    # "+ Key from a comparison…": a row that is stored once both sides are chosen.
    # The comparison key's one editor: Figure > Filters, "Named comparisons"
    # (inside the layer's collapsed Derived keys it was not found, 2026-12-13).
    assert "Figure tab, Filters" in page.get_by_test_id("layer-derived-keys-filter-hint").inner_text()
    page.get_by_test_id("rail-tab-figure").click()
    wait(page, "d.add")
    assert page.evaluate("() => document.querySelectorAll('[data-testid=\"comparison-keys\"]').length") == 1, "one editor in the rail"
    page.get_by_test_id("comparison-key-add").click()
    wait(page, "d.draft")
    draft = page.get_by_test_id("comparison-key-draft")
    draft.get_by_test_id("comparison-key-left").select_option("MuscleSide")
    seen = dom(page, server, "1-draft")
    assert seen["rows"] == [] and seen["comparisonKeys"] == "", "nothing is stored until the right side is chosen"
    right = dict(seen["draft"]["right"])
    assert "key:cycle" in right and "key:MuscleSide" not in right, right
    if COLUMN not in right:
        assert "open:Segmented" in right, right
        with page.expect_response(lambda r: "grouping" in r.url and "columns" in r.url, timeout=STEP_TIMEOUT_MS):
            draft.get_by_test_id("comparison-key-right").select_option("open:Segmented")
        wait(page, f"d.draft && d.draft.right.some(o => o[0] === {COLUMN!r})")
    assert dict(page.evaluate(DOM)["draft"]["right"])[COLUMN].startswith("Segmented.side")

    # One choice makes the key AND joins the column it reads.
    with _resolving(page, '"compare_with":"side"') as resolved:
        draft.get_by_test_id("comparison-key-right").select_option(COLUMN)
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["derived_keys"]["Key"] == {
        "source": "MuscleSide", "compare_with": "side", "levels": {"equal": "True", "differ": "False"},
    }, sent["derived_keys"]
    assert [(g["variable"], g["column"]) for g in sent["factor_variables"]] == [("Segmented", "side")]
    wait(page, "d.rows.length === 1 && !d.draft")
    seen = dom(page, server, "2-made")
    (row,) = seen["rows"]
    assert (row["name"], row["left"], row["right"], row["equal"], row["differ"]) == ("Key", "MuscleSide", "key:side", "True", "False")
    assert row["rightLabel"] == "Segmented.side", "the joined column reads as Variable.column (note 3)"
    assert not seen["error"] and not seen["notes"], seen

    # Named as the user names it.
    with _resolving(page, '"IpsiContra"') as resolved:
        name = page.get_by_test_id("comparison-key-name")
        name.fill("IpsiContra")
        name.press("Enter")
    _body(resolved.value)
    wait(page, "d.comparisonKeys === 'IpsiContra'")
    for outcome, label in (("equal", "Ipsi"), ("differ", "Contra")):
        with _resolving(page, f'"{outcome}":"{label}"') as resolved:
            box = page.get_by_test_id(f"comparison-key-{outcome}")
            box.fill(label)
            box.press("Enter")
        _body(resolved.value)
    wait(page, "d.rows.length === 1 && d.rows[0].equal === 'Ipsi' && d.rows[0].differ === 'Contra'")
    seen = dom(page, server, "3-named")
    assert seen["derivedKeys"] == "MuscleSide,IpsiContra", "listed with the derived keys in effect"
    grid = page.locator('[data-testid="derived-key-name"][data-key="IpsiContra"]')
    assert grid.count() == 0, "a comparison key maps no level: it is not a column of a mapping grid"
    # Colour by is the layer's (Layers tab); the key is offered there.
    page.get_by_test_id("rail-tab-layers").click()
    wait(page, "d.colourOptions.some(o => o[0] === 'key:IpsiContra' && o[1] === 'IpsiContra')")
    page.get_by_test_id("rail-tab-figure").click()
    said = server_log_lines(server, r"compared with")
    log.info("[ipsi] server said: %s", said)
    assert "IpsiContra = (MuscleSide compared with side): 8 Ipsi, 8 Contra, 0 left out" in said

    # A name both outcomes would share is refused, in words.
    box = page.get_by_test_id("comparison-key-differ")
    box.fill("Ipsi")
    box.press("Enter")
    wait(page, "d.error && d.error.includes('nothing would be told apart') && d.rows[0].differ === 'Contra'")

    # One figure per cycle; a line per column and per outcome, coloured by the outcome.
    with _resolving(page, '"figure_level":"cycle"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("cycle")
    _body(resolved.value)
    page.get_by_test_id("rail-tab-layers").click()
    wait(page, "d.groupBy.some(g => g[0] === 'IpsiContra') && d.groupBy.some(g => g[0] === 'ColName')")
    offered = {key: text for key, _on, text in page.evaluate(DOM)["groupBy"]}
    log.info("[ipsi] One line per offers %s", offered)
    assert "ColName" in offered, "the columns can be ticked beside derived keys (note 2)"
    # The user's report (2026-12-13): ColName ticked under Figure > "One panel
    # per" and NOT under "One line per" drew one panel. The panel tick alone
    # is enough now, and "One line per" stops offering the key.
    _tick_only(page, {"IpsiContra"})
    page.get_by_test_id("rail-tab-figure").click()
    with _resolving(page, '"roles"') as resolved:
        page.locator('[data-testid="panel-key"][data-key="ColName"]').set_checked(True)
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["roles"] == {"ColName": "facet"}, sent["roles"]
    assert "ColName" in sent["layers"][0]["group_by"], "the layer's set is written with the panel key in it"
    page.get_by_test_id("rail-tab-layers").click()
    wait(page, "!d.groupBy.some(g => g[0] === 'ColName') && d.groupBy.some(g => g[0] === 'IpsiContra' && g[1] === true)")
    said = page.get_by_test_id("layer-panel-keys")
    assert said.get_attribute("data-keys") == "ColName", "the row says which keys the panels split"
    log.info("[ipsi] One line per says: %s", said.inner_text())
    if page.evaluate(DOM)["colourBy"] != "key:IpsiContra":
        with _resolving(page, '"colour_by":"IpsiContra"') as resolved:
            page.get_by_test_id("layer-colour-by").select_option("key:IpsiContra")
        _body(resolved.value)
    drawn = "d.figures.length === 1 && d.figures[0].traces.filter(t => t.hover).length === 2"
    wait(page, f"{drawn} && d.figures[0].title.includes('cycle=1')")
    seen = dom(page, server, "4-figure-per-cycle")
    assert not seen["notes"], seen["notes"]

    # One figure at a time: 2 subjects x 4 cycles, stepped through with the
    # arrows. The joined side sits above the cycle, so a subject's L cycles
    # (1, 3) come before its R cycles (2, 4).
    colours: dict[str, set] = {"Ipsi": set(), "Contra": set()}
    for index, (subject, cycle) in enumerate((s, c) for s in ("1", "2") for c in ("1", "3", "2", "4")):
        left_cycle = cycle in ("1", "3")
        title = f"subject={subject}, Segmented.side={'L' if left_cycle else 'R'}, cycle={cycle}"
        if index:
            page.get_by_title("Next figure (→)").click()
        wait(page, f"{drawn} && d.figures[0].title === {title!r}")
        (figure,) = dom(page, server, f"5-subject{subject}-cycle{cycle}")["figures"]
        # Note 3: the title names the joined column in full.
        assert figure["title"] == title
        assert figure["legend"] == "IpsiContra"
        lines = [trace for trace in figure["traces"] if trace["hover"]]
        assert len({trace["axis"] for trace in lines}) == 2, "one line in each of two panels"
        painted = {}
        for trace in lines:
            hover = trace["hover"]
            column = next(c for c in ("LHAM", "RHAM") if f"ColName={c}" in hover)
            outcome = "Ipsi" if (column == "LHAM") == left_cycle else "Contra"
            # Note 1: every value in the tooltip says which key it is of.
            assert f"ColName={column}; IpsiContra={outcome}" in hover, (cycle, column, hover)
            assert " | " not in hover, hover
            assert trace["name"] == outcome, trace
            painted[column] = trace["axis"]
            colours[outcome].add(trace["colour"])
        assert sorted(painted) == ["LHAM", "RHAM"] and len(set(painted.values())) == 2, "one panel per column (note 2)"
    assert len(colours["Ipsi"]) == 1 and len(colours["Contra"]) == 1, colours
    assert colours["Ipsi"] != colours["Contra"], "two colours, and each means the same on an L cycle and an R one"

    # Unticking the panel key puts the columns back on the same axes, TICKED
    # in "One line per": nothing is averaged by surprise.
    page.get_by_test_id("rail-tab-figure").click()
    with _resolving(page, '"roles"') as resolved:
        page.locator('[data-testid="panel-key"][data-key="ColName"]').set_checked(False)
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["roles"] == {"ColName": "group"} and "ColName" in sent["layers"][0]["group_by"], sent
    wait(page, f"{drawn} && new Set(d.figures[0].traces.filter(t => t.hover).map(t => t.axis)).size === 1")
    page.get_by_test_id("rail-tab-layers").click()
    wait(page, "d.groupBy.some(g => g[0] === 'ColName' && g[1] === true)")
    assert page.get_by_test_id("layer-panel-keys").count() == 0
    dom(page, server, "6-columns-back-on-the-same-axes")

    # The joined column is called Segmented.side in the Figure tab too.
    page.get_by_test_id("rail-tab-figure").click()
    page.get_by_test_id("key-order").wait_for(timeout=STEP_TIMEOUT_MS)
    rail = page.inner_text("body")
    assert "Segmented.side" in rail, "the joined column by its qualified name (note 3)"

    # ✕ removes the key and what named it. The joined column STAYS here: the
    # figure level put it in the layer's Group by (side sits above cycle), so
    # something still reads it. (Un-joining a column nothing reads is pinned
    # in derivedKeys.test.ts; its row in the key order has its own ✕.)
    page.get_by_test_id("rail-tab-figure").click()
    with _resolving(page) as resolved:
        page.get_by_test_id("comparison-key-remove").click()
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert list(sent.get("derived_keys") or {}) == ["MuscleSide"], sent.get("derived_keys")
    (layer,) = sent["layers"]
    assert "IpsiContra" not in layer["group_by"] and "ColName" in layer["group_by"], layer["group_by"]
    assert layer.get("colour_by") is None, "the colour that named the key went with it"
    assert "side" in layer["group_by"]
    assert [(g["variable"], g["column"]) for g in sent["factor_variables"]] == [("Segmented", "side")]
    wait(page, "d.rows.length === 0 && d.comparisonKeys === ''")
    assert page.smoke_errors == [], page.smoke_errors
