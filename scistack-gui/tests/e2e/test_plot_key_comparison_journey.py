"""Each sided muscle on its own leg's gait cycles, in a real browser: the
Filters section's "Rows where two keys compare" (`PlotSpec.key_matches`).

The user's case (2026-12-13): ``EmgNorm`` holds one column per sided muscle
(LHAM, RHAM) for every gait cycle, and which leg a cycle is lives in
``Segmented.side``, a text column of ANOTHER variable at the same location.
Wanted: one figure per muscle, coloured by the muscle's side, where the L
line is LHAM on left cycles only and the R line RHAM on right cycles only,
set in ONE place (before: Colour by, Group by and a row hidden under Derived
keys all had to be set, and the plot lost its colours on the way).

Cycles 1 and 3 are left, 2 and 4 right. LHAM is 1 on a left cycle and 11 on
a right one; RHAM is 2 on a left cycle and 12 on a right one. So the HAM
figure's lines are

    no comparison              L 6   R 7    (each muscle over both legs' cycles)
    MuscleSide = Segmented.side  L 1   R 12   (each muscle on its own leg's cycles)
    MuscleSide ≠ Segmented.side  L 11  R 2    (each muscle on the other leg's)

The numbers on screen say which rule ran.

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

from gui_e2e import STEP_TIMEOUT_MS, board, board_move, figures_by, gui_server, node, open_canvas, page, screenshot, seed, server_log_lines  # noqa: E402,F401 (page is a fixture)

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


#: The rail and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const all = id => [...document.querySelectorAll(`[data-testid="${id}"]`)].filter(visible)
  const q = id => all(id)[0] || null
  const options = el => [...el.options].map(o => [o.value, o.textContent.trim()])
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  const nums = a => Array.from(a || []).map(v => (typeof v === 'number' ? Math.round(v * 1e6) / 1e6 : v))
  const keys = document.querySelector('[data-testid="layer-derived-keys"]')
  const section = q('key-comparisons')
  return {
    derivedKeys: keys ? keys.dataset.keys : null,
    oldRow: document.querySelectorAll('[data-testid="derived-key-match"]').length,
    filterHint: Boolean(document.querySelector('[data-testid="layer-derived-keys-filter-hint"]')),
    colourBy: q('layer-colour-by') ? q('layer-colour-by').value : null,
    // The selected layer's half of the key board: [key, is it a line each (true) or averaged (false)].
    groupBy: [...document.querySelectorAll('[data-testid="board-chip"]')].filter(b => b.dataset.row === 'mark' || b.dataset.row === 'average').map(b => [b.dataset.key, b.dataset.row === 'mark']),
    section: section ? section.dataset.comparisons : null,
    add: Boolean(q('key-comparison-add')),
    rows: all('key-comparison').map(row => ({
      text: row.dataset.text,
      left: row.querySelector('[data-testid="key-comparison-left"]').value,
      op: row.querySelector('[data-testid="key-comparison-op"]').value,
      right: row.querySelector('[data-testid="key-comparison-right"]').value,
      rightLabel: (o => (o ? o.textContent.trim() : null))(row.querySelector('[data-testid="key-comparison-right"]').selectedOptions[0]),
      joined: (j => (j ? j.textContent.trim() : null))(row.querySelector('[data-testid="key-comparison-joined"]')),
    })),
    draft: q('key-comparison-draft') ? {
      left: options(q('key-comparison-draft').querySelector('[data-testid="key-comparison-left"]')),
      right: options(q('key-comparison-draft').querySelector('[data-testid="key-comparison-right"]')),
    } : null,
    error: q('key-comparison-error') ? q('key-comparison-error').textContent.trim() : null,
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


def _typed(page, locator, text: str, needle: str):
    """Type into one of the keys editor's cells and leave it (it writes on
    leaving); the resolve that follows carries ``needle``."""
    with _resolving(page, needle) as resolved:
        locator.fill(text)
        locator.press("Enter")
    return _body(resolved.value)


MUSCLE = {"LHAM": "HAM", "RHAM": "HAM"}
MUSCLE_SIDE = {"LHAM": "L", "RHAM": "R"}


def _says(page, text: str) -> None:
    """Wait until the page says ``text`` (the caption lands with its figure)."""
    try:
        page.wait_for_function("text => document.body.innerText.includes(text)", arg=text, timeout=30_000)
    except Exception as exc:
        raise AssertionError(f"the page never said {text!r}: {page.inner_text('body')[-600:]}") from exc


def _lines(page) -> str:
    return "d.figure && JSON.stringify([(d.figure.lines.L || [])[0], (d.figure.lines.R || [])[0]])"


def test_each_muscle_on_its_own_legs_cycles_is_one_filter_row(page, server):
    page.on("console", lambda m: "[Plot Studio]" in m.text and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "EmgNorm").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("key-board").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure")

    # The muscle and its side, typed once against the column names.
    page.get_by_test_id("layer-derived-keys").locator("summary").click()
    for name, levels in (("Muscle", MUSCLE), ("MuscleSide", MUSCLE_SIDE)):
        with _resolving(page, '"Key"') as resolved:
            page.locator('[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-add"]').click()
        _body(resolved.value)
        _typed(page, page.locator('[data-testid="derived-key-name"][data-key="Key"]'), name, f'"{name}"')
        for column, level in levels.items():
            cell = page.locator(f'[data-testid="derived-key-level"][data-key="{name}"][data-level="{column}"]')
            _typed(page, cell, level, f'"{column}":"{level}"')
    wait(page, "d.derivedKeys === 'Muscle,MuscleSide'")
    seen = dom(page, server, "1-keys-typed")
    assert seen["oldRow"] == 0, 'the "only where =" row is gone from Derived keys'
    assert seen["filterHint"], "Derived keys says where the filter is"

    # One figure per muscle; a line per MuscleSide, coloured by it.
    # On the key board: Muscle is the one key in Separate figures, MuscleSide
    # the one in Separate lines, every other key is averaged.
    moved = figures_by(page, ["Muscle"])
    assert moved is not None, "Muscle was not a figure each before"
    _body(moved)
    sent = _sent(moved)
    assert sent["figure_level"] == "Muscle" and sent["figure_by"] == ["Muscle"], sent
    wait(page, "d.groupBy.some(g => g[0] === 'MuscleSide')")
    for key, is_line in page.evaluate(DOM)["groupBy"]:
        if is_line != (key == "MuscleSide"):
            _body(board_move(page, key, "mark" if key == "MuscleSide" else "average"))
    seen = board(page)
    assert seen["rows"]["figure"] == ["Muscle"] and seen["rows"]["mark"] == ["MuscleSide"] and seen["rows"]["panel"] == [], seen
    if page.evaluate(DOM)["colourBy"] != "key:MuscleSide":
        with _resolving(page, '"colour_by":"MuscleSide"') as resolved:
            page.get_by_test_id("layer-colour-by").select_option("key:MuscleSide")
        _body(resolved.value)
    wait(page, f"{_lines(page)} === '[6,7]'")
    before = dom(page, server, "2-no-comparison")
    assert "HAM" in before["figure"]["title"], before["figure"]
    assert before["figure"]["lines"] == {"L": [6], "R": [7]}, "each muscle averaged over both legs' cycles"
    assert before["figure"]["colours"]["L"] != before["figure"]["colours"]["R"], "coloured by MuscleSide"

    # Filters is in the Figure tab of the rail: no group to open.
    page.get_by_test_id("rail-tab-figure").click()
    assert page.evaluate(DOM)["add"], "the comparison row is reachable without opening Not yet redesigned"
    assert page.evaluate("() => document.querySelectorAll('[data-testid=\"key-comparisons\"]').length") == 1, "Filters is mounted once"
    wait(page, "d.add")
    page.get_by_test_id("key-comparison-add").click()
    wait(page, "d.draft")
    draft = page.get_by_test_id("key-comparison-draft")
    draft.get_by_test_id("key-comparison-left").select_option("MuscleSide")
    seen = dom(page, server, "3-draft")
    assert seen["rows"] == [], "nothing is stored until the right side is chosen"
    right = dict(seen["draft"]["right"])
    log.info("[compare] right side offers %s", right)
    assert "key:cycle" in right and "key:MuscleSide" not in right, "every other key of the plot, never the key itself"
    # Segmented is a wide table: its columns are listed when it is opened.
    column = "var:Segmented\x00side"
    if column not in right:
        assert "open:Segmented" in right, right
        with page.expect_response(lambda r: "grouping" in r.url and "columns" in r.url, timeout=STEP_TIMEOUT_MS):
            draft.get_by_test_id("key-comparison-right").select_option("open:Segmented")
        wait(page, f"d.draft && d.draft.right.some(o => o[0] === {column!r})")
    labels = dict(page.evaluate(DOM)["draft"]["right"])
    assert labels[column].startswith("Segmented.side"), labels
    assert not any(value.endswith("\x00startIdx") for value in labels), "a numeric column is not a label to compare with"

    # MuscleSide = Segmented.side: ONE choice joins the column and filters.
    with _resolving(page, '"key_matches":[["MuscleSide","side"]]') as resolved:
        draft.get_by_test_id("key-comparison-right").select_option(column)
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert [(g["variable"], g["column"]) for g in sent["factor_variables"]] == [("Segmented", "side")], sent["factor_variables"]
    wait(page, f"{_lines(page)} === '[1,12]' && d.rows.length === 1 && !d.draft")
    seen = dom(page, server, "4-own-leg")
    assert seen["figure"]["lines"] == {"L": [1], "R": [12]}, "LHAM on left cycles, RHAM on right cycles"
    assert seen["figure"]["colours"] == before["figure"]["colours"], "still coloured by MuscleSide, the same colours"
    # The layer's own controls are in the Layers tab; the key board is
    # pinned above both tabs.
    page.get_by_test_id("rail-tab-layers").click()
    layer = page.evaluate(DOM)
    page.get_by_test_id("rail-tab-figure").click()
    assert layer["colourBy"] == "key:MuscleSide"
    assert dict(layer["groupBy"]).get("side") is not True, "the joined column splits no mark"
    placed = board(page)["rows"]
    assert placed["figure"] == ["Muscle"] and placed["mark"] == ["MuscleSide"] and placed["panel"] == [], placed
    (row,) = seen["rows"]
    assert (row["left"], row["op"], row["right"], row["rightLabel"]) == ("MuscleSide", "eq", "key:side", "Segmented.side")
    assert row["joined"] and row["joined"].startswith("Segmented.side is joined for this comparison"), row
    assert seen["section"] == "MuscleSide = side"
    assert "Only where: MuscleSide = Segmented.side" in page.inner_text("body"), "the caption names the filter, the joined column in full"
    assert not seen["notes"] and not seen["error"], seen
    said = server_log_lines(server, r"keys compared")
    log.info("[compare] server said: %s", said)
    assert "keys compared (MuscleSide = side): 16 -> 8 row(s)" in said

    # ≠: each muscle on the OTHER leg's cycles.
    with _resolving(page, '"key_matches":[["MuscleSide","side","ne"]]') as resolved:
        page.get_by_test_id("key-comparison").get_by_test_id("key-comparison-op").select_option("ne")
    _body(resolved.value)
    wait(page, f"{_lines(page)} === '[11,2]'")
    seen = dom(page, server, "5-other-leg")
    assert seen["figure"]["lines"] == {"L": [11], "R": [2]}
    assert seen["section"] == "MuscleSide ≠ side"

    # ✕: the comparison goes, and so does the column joined only for it.
    with _resolving(page, '"key_matches":[]') as resolved:
        page.get_by_test_id("key-comparison-remove").click()
    _body(resolved.value)
    assert _sent(resolved.value)["factor_variables"] == [], "joined only for the comparison: un-joined with it"
    wait(page, f"{_lines(page)} === '[6,7]' && d.rows.length === 0")

    # --- a NAMED where= (plan-named-where-filters, 2026-12-13) ---------------
    # The same condition again, then "Name…": it becomes a comparison key
    # (True / False) and a filter on its level, and leaves key_matches.
    page.get_by_test_id("key-comparison-add").click()
    wait(page, "d.draft")
    draft = page.get_by_test_id("key-comparison-draft")
    draft.get_by_test_id("key-comparison-left").select_option("MuscleSide")
    wait(page, f"d.draft && d.draft.right.some(o => o[0] === {column!r})")
    with _resolving(page, '"key_matches":[["MuscleSide","side"]]') as resolved:
        draft.get_by_test_id("key-comparison-right").select_option(column)
    _body(resolved.value)
    wait(page, f"{_lines(page)} === '[1,12]' && d.rows.length === 1 && !d.draft")

    page.get_by_test_id("key-comparison-name-start").click()
    box = page.get_by_test_id("key-comparison-name")
    # A name a key already has is refused, in words.
    box.fill("MuscleSide")
    page.get_by_test_id("key-comparison-name-ok").click()
    wait(page, "d.error && d.error.includes('MuscleSide') && d.rows.length === 1")
    box.fill("OwnLeg")
    with _resolving(page, '"OwnLeg"') as resolved:
        box.press("Enter")
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["key_matches"] == [], "the pair is stored once: on the key"
    assert sent["derived_keys"]["OwnLeg"] == {
        "source": "MuscleSide", "compare_with": "side", "levels": {"equal": "True", "differ": "False"},
    }, sent["derived_keys"]
    assert sent["filters"] == [{"column": "OwnLeg", "include": ["True"]}], sent["filters"]
    assert [(g["variable"], g["column"]) for g in sent["factor_variables"]] == [("Segmented", "side")], "the key reads the joined column"
    named = page.get_by_test_id("rail-group-Figure").get_by_test_id("comparison-keys")
    named.locator('[data-testid="comparison-key"][data-key="OwnLeg"]').wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.get_by_test_id("comparison-keys").count() == 1, "one editor in the rail"
    wait(page, f"{_lines(page)} === '[1,12]' && d.rows.length === 0")
    assert page.get_by_test_id("comparison-key-keep").input_value() == "equal"
    _says(page, "Only where: OwnLeg = True")
    dom(page, server, "6-named")

    # The other outcome: each muscle on the other leg's cycles.
    with _resolving(page, '"include":["False"]') as resolved:
        page.get_by_test_id("comparison-key-keep").select_option("differ")
    _body(resolved.value)
    wait(page, f"{_lines(page)} === '[11,2]'")
    _says(page, "Only where: OwnLeg = False")

    # Renaming an outcome: the filter follows, the same rows stay.
    with _resolving(page, '"include":["Contra"]') as resolved:
        page.get_by_test_id("comparison-key-differ").fill("Contra")
        page.get_by_test_id("comparison-key-differ").press("Enter")
    _body(resolved.value)
    assert _sent(resolved.value)["filters"] == [{"column": "OwnLeg", "include": ["Contra"]}]
    wait(page, f"{_lines(page)} === '[11,2]'")
    _says(page, "Only where: OwnLeg = Contra")
    assert page.get_by_test_id("comparison-key-keep").input_value() == "differ"

    # Renaming the key: the filter follows that too.
    with _resolving(page, '"IpsiContra"') as resolved:
        page.get_by_test_id("comparison-key-name").fill("IpsiContra")
        page.get_by_test_id("comparison-key-name").press("Enter")
    _body(resolved.value)
    assert _sent(resolved.value)["filters"] == [{"column": "IpsiContra", "include": ["Contra"]}]
    wait(page, f"{_lines(page)} === '[11,2]'")
    _says(page, "Only where: IpsiContra = Contra")

    # All rows: the key stays (to colour or split by), nothing is filtered.
    with _resolving(page, '"filters":[]') as resolved:
        page.get_by_test_id("comparison-key-keep").select_option("")
    _body(resolved.value)
    wait(page, f"{_lines(page)} === '[6,7]'")
    # The caption ("Only where: …") is gone. The key board keeps its own
    # "Only where" label on the select just used, so the colon matters.
    assert "Only where:" not in page.inner_text("body")
    assert page.get_by_test_id("comparison-key-keep").input_value() == ""

    # The layer's Derived keys names it and says where it is edited.
    assert page.get_by_test_id("layer-derived-keys-filter-hint").get_attribute("data-keys") == "IpsiContra"

    # --- stage 2: ONE layer's rows ("Rows", on the key board's layer half) ----
    # The board is pinned above the tabs: no tab to switch to.
    assert board(page)["layer"] == "EmgNorm", board(page)
    rows = page.locator('[data-testid="layer-rows-keep"][data-key="IpsiContra"]')
    with _resolving(page, '"where"') as resolved:
        rows.select_option("equal")
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["layers"][0]["where"] == [{"column": "IpsiContra", "include": ["True"]}], sent["layers"][0]
    assert sent["filters"] == [], "the layer's own filter is not the figure's"
    wait(page, f"{_lines(page)} === '[1,12]'")
    _says(page, "Only where: EmgNorm: IpsiContra = True")
    with _resolving(page) as resolved:
        rows.select_option("")
    _body(resolved.value)
    assert "where" not in _sent(resolved.value)["layers"][0]
    wait(page, f"{_lines(page)} === '[6,7]'")

    # --- stage 3: the project's library ---------------------------------------
    # "Save to project" stores the definition and the column it joins.
    with page.expect_response(lambda r: "/api/schema/derived-keys" in r.url and r.request.method == "POST") as saved:
        page.get_by_test_id("comparison-key-save").click()
    stored = saved.value.json()["comparisons"]
    assert stored == [{
        "name": "IpsiContra", "source": "MuscleSide", "compare_with": "side",
        "levels": {"equal": "True", "differ": "Contra"}, "join": {"variable": "Segmented", "column": "side"},
    }], stored
    page.get_by_test_id("comparison-key-in-project").wait_for(timeout=STEP_TIMEOUT_MS)
    assert page.get_by_test_id("comparison-keys-project").count() == 0, "held by this plot: not offered again"

    # ✕: the key goes, and so does the column joined only for it.
    with _resolving(page) as resolved:
        page.get_by_test_id("comparison-key-remove").click()
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert list(sent.get("derived_keys") or {}) == ["Muscle", "MuscleSide"] and sent["factor_variables"] == [], sent
    wait(page, f"{_lines(page)} === '[6,7]'")

    # The plot no longer holds it; the project does, and offers it. The
    # project's copy changes nothing until it is used (still [6, 7] above).
    offer = page.locator('[data-testid="comparison-key-project"][data-key="IpsiContra"]')
    offer.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "MuscleSide = Segmented.side" in offer.inner_text() and "True / Contra" in offer.inner_text()
    # "Use in this plot": a copy, and the column joined again, in one edit.
    with _resolving(page, '"IpsiContra"') as resolved:
        offer.get_by_test_id("comparison-key-use").click()
    _body(resolved.value)
    sent = _sent(resolved.value)
    assert sent["derived_keys"]["IpsiContra"] == {
        "source": "MuscleSide", "compare_with": "side", "levels": {"equal": "True", "differ": "Contra"},
    }, sent["derived_keys"]
    assert [(g["variable"], g["column"]) for g in sent["factor_variables"]] == [("Segmented", "side")]
    page.get_by_test_id("comparison-key-in-project").wait_for(timeout=STEP_TIMEOUT_MS)
    with _resolving(page, '"include":["True"]') as resolved:
        page.get_by_test_id("comparison-key-keep").select_option("equal")
    _body(resolved.value)
    wait(page, f"{_lines(page)} === '[1,12]'")

    assert page.smoke_errors == [], page.smoke_errors


def test_the_projects_dialog_lists_a_named_comparison_and_removes_it(page, server):
    """Header, ⋯ > Derived keys: the project's named comparisons are listed
    (made in a plot, "Save to project"), each with ✕."""
    open_canvas(page, server)
    ipsi = {
        "name": "IpsiContra", "source": "MuscleSide", "compare_with": "side",
        "levels": {"equal": "Ipsi", "differ": "Contra"}, "join": {"variable": "Segmented", "column": "side"},
    }
    reply = page.request.post(page.url.rstrip("/") + "/api/schema/derived-keys", data=ipsi)
    assert reply.ok, reply.text()
    page.get_by_test_id("header-more").click()
    with page.expect_response(lambda r: "/api/schema/derived-keys" in r.url and r.request.method == "GET"):
        page.get_by_test_id("derived-keys-button").click()
    listed = page.locator('[data-testid="derived-keys-dialog"] [data-testid="derived-keys-comparison"][data-key="IpsiContra"]')
    listed.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "MuscleSide = Segmented.side" in listed.inner_text() and "Ipsi / Contra" in listed.inner_text()
    assert "Save to project" in page.get_by_test_id("derived-keys-comparison-hint").inner_text(), "the dialog says where one is made"
    screenshot(page, server, "dialog-named-comparison")
    with page.expect_response(lambda r: "/api/schema/derived-keys/delete" in r.url) as deleted:
        listed.get_by_test_id("derived-keys-comparison-remove").click()
    assert deleted.value.json()["comparisons"] == []
    listed.wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == [], page.smoke_errors
