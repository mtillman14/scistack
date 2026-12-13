"""Each sided muscle on its own leg's gait cycles, in a real browser: derived
keys read from column names plus "only where =" (`PlotSpec.key_matches`).

The user's case (2026-12-12): an EMG struct with one field per sided muscle
(LHAM, RHAM, LRF, RRF), one record per gait cycle, and a stored Side saying
which leg the cycle is. Wanted: one figure per muscle, an L line that is the
L muscle on L cycles and an R line that is the R muscle on R cycles.

Every LHAM sample is 1, RHAM 2, LRF 3, RRF 4, on every cycle. Without the
pair both lines of the HAM figure are 1.5 (LHAM and RHAM averaged, on either
leg's cycles); with it the L line is 1 and the R line is 2. The numbers on
screen say which rule ran.

The second test is the project's derived keys: declared once in the header's
⋯ menu, every plot has them, and a plot can change one for itself.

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

from gui_e2e import STEP_TIMEOUT_MS, gui_server, node, open_canvas, page, screenshot, seed, server_log_lines  # noqa: E402,F401 (page is a fixture)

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


#: The rail and the figure, as the browser has them.
DOM = """() => {
  const visible = el => Boolean(el && el.offsetParent !== null && el.getBoundingClientRect().height > 0)
  const all = id => [...document.querySelectorAll(`[data-testid="${id}"]`)].filter(visible)
  const q = id => all(id)[0] || null
  const select = id => {
    const el = q(id)
    return el ? { value: el.value, options: [...el.options].map(o => o.value) } : null
  }
  const plot = [...document.querySelectorAll('.js-plotly-plot')].filter(p => p.clientWidth > 400)[0]
  const nums = a => Array.from(a || []).map(v => (typeof v === 'number' ? Math.round(v * 1e6) / 1e6 : v))
  const keys = document.querySelector('[data-testid="layer-derived-keys"]')
  return {
    columnKeys: keys ? keys.dataset.keys : null,
    matches: all('derived-key-match').map(el => ({ key: el.dataset.key, value: el.value, options: [...el.options].map(o => o.value) })),
    figureLevel: select('figure-level-select'),
    groupBy: [...document.querySelectorAll('[data-testid="group-by-key"]')].map(b => [b.dataset.key, b.dataset.chosen === '1']),
    keyOrder: [...document.querySelectorAll('[data-testid="key-order-row"]')].map(el => el.dataset.key),
    groupPicker: [...document.querySelectorAll('div, h2, h3, span')].some(e => e.children.length === 0 && /^Group by which variable\\?$/.test(e.textContent.trim())),
    pager: (document.body.innerText.match(/[0-9]+ of [0-9]+/) || [null])[0],
    notes: all('layer-notes').map(n => n.textContent.trim()),
    origins: Object.fromEntries(all('derived-key-origin').map(el => [el.dataset.key, el.dataset.origin])),
    dialog: q('derived-keys-dialog') ? {
      error: q('derived-keys-error') ? q('derived-keys-error').textContent.trim() : null,
      columnSets: all('derived-keys-columns').map(el => el.dataset.variables),
      grids: all('derived-keys-grid').filter(g => q('derived-keys-dialog').contains(g)).map(g => ({
        source: g.dataset.source,
        keys: g.dataset.keys,
        levels: Object.fromEntries([...g.querySelectorAll('[data-testid="derived-key-level"]')].map(c => [`${c.dataset.key}.${c.dataset.level}`, c.value])),
      })),
    } : null,
    figure: plot ? {
      title: ((plot.layout.title || {}).text) || null,
      // Each legend entry's line: the distinct heights it is drawn at.
      lines: Object.fromEntries(plot.data.filter(t => t.name && t.showlegend !== false && (t.y || []).length).map(t => [t.name, [...new Set(nums(t.y))]])),
      traces: plot.data.length,
    } : null,
  }
}"""


def dom(page, server, step: str) -> dict:
    seen = page.evaluate(DOM)
    screenshot(page, server, f"agree-{step}")
    log.info("[agree dom] %s: %s", step, json.dumps(seen))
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


def _open(page, server) -> None:
    page.on("console", lambda m: ("[Plot Studio]" in m.text or "[combine]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    node(page, "variable", "Emg").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_text("Advanced", exact=True).first.click()
    page.get_by_test_id("figure-level-select").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure")


MUSCLE = {"LHAM": "HAM", "RHAM": "HAM", "LRF": "RF", "RRF": "RF"}
MUSCLE_SIDE = {"LHAM": "L", "RHAM": "R", "LRF": "L", "RRF": "R"}


def test_each_muscle_is_drawn_on_its_own_legs_cycles(page, server):
    _open(page, server)
    # One figure per subject first: Side is recorded per cycle, so with a
    # figure per cycle there is nothing inside a figure for it to colour.
    with _resolving(page, '"figure_level":"subject"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("subject")
    _body(resolved.value)
    # Coloured by Side, a stored label per cycle: it is loaded with the
    # layer's variable and is a key of the plot from then on.
    offered = page.get_by_test_id("layer-colour-by").evaluate("el => [...el.options].map(o => [o.value, o.textContent.trim()])")
    log.info("[agree] colour by offers %s", offered)
    with _resolving(page, '"colour_by"') as resolved:
        page.get_by_test_id("layer-colour-by").select_option(next(value for value, _ in offered if value.startswith("var:Side\x00")))
    _body(resolved.value)
    wait(page, "d.groupBy.some(g => g[0] === 'Side')")

    # The muscle and its side, typed once against the field names.
    page.get_by_test_id("layer-derived-keys").locator("summary").click()
    for name, levels in (("Muscle", MUSCLE), ("MuscleSide", MUSCLE_SIDE)):
        with _resolving(page, '"Key"') as resolved:
            page.locator('[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-add"]').click()
        _body(resolved.value)
        _typed(page, page.locator('[data-testid="derived-key-name"][data-key="Key"]'), name, f'"{name}"')
        for column, level in levels.items():
            cell = page.locator(f'[data-testid="derived-key-level"][data-key="{name}"][data-level="{column}"]')
            _typed(page, cell, level, f'"{column}":"{level}"')
    wait(page, "d.columnKeys === 'Muscle,MuscleSide' && d.matches.length === 2")
    seen = dom(page, server, "1-keys-typed")
    by_key = {m["key"]: m for m in seen["matches"]}
    assert by_key["MuscleSide"]["value"] == "", "no pair until one is chosen"
    assert "Side" in by_key["MuscleSide"]["options"], by_key
    assert "Muscle" not in by_key["MuscleSide"]["options"], "two keys of one set of names are not offered each other"

    # One figure per muscle, a mean line per Side.
    with _resolving(page, '"figure_level":"Muscle"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("Muscle")
    _body(resolved.value)
    wait(page, "d.pager === '1 of 2' && d.groupBy.some(g => g[0] === 'Side')")
    for _ in range(6):
        state = dict(page.evaluate(DOM)["groupBy"])
        change = next((k for k, on in state.items() if on != (k == "Side")), None)
        if change is None:
            break
        with _resolving(page, '"group_by"') as resolved:
            page.locator(f'[data-testid="group-by-key"][data-key="{change}"]').click()
        _body(resolved.value)
        wait(page, f"d.groupBy.some(g => g[0] === {change!r} && g[1] === {'true' if change == 'Side' else 'false'})")
    wait(page, "d.figure && Object.keys(d.figure.lines).sort().join() === 'L,R'")
    seen = dom(page, server, "2-per-muscle-per-side")
    assert "HAM" in seen["figure"]["title"], seen["figure"]
    assert seen["figure"]["lines"] == {"L": [1.5], "R": [1.5]}, "both legs' muscles averaged into each line"

    # Only where MuscleSide is the cycle's Side.
    with _resolving(page, '"key_matches":[["MuscleSide","Side"]]') as resolved:
        page.locator('[data-testid="derived-key-match"][data-key="MuscleSide"]').select_option("Side")
    _body(resolved.value)
    wait(page, "d.figure && (d.figure.lines.L || [])[0] === 1")
    seen = dom(page, server, "3-only-where-sides-agree")
    assert seen["figure"]["lines"] == {"L": [1], "R": [2]}, "LHAM on L cycles, RHAM on R cycles"
    assert {m["key"]: m["value"] for m in seen["matches"]}["MuscleSide"] == "Side"
    assert not seen["notes"], seen["notes"]
    log.info("[agree] server said: %s", server_log_lines(server, r"keys that must agree"))
    assert "keys that must agree (MuscleSide = Side)" in server_log_lines(server, r"keys that must agree")

    # (any) again: the pair is gone and so is the filter.
    with _resolving(page, '"key_matches":[]') as resolved:
        page.locator('[data-testid="derived-key-match"][data-key="MuscleSide"]').select_option("")
    _body(resolved.value)
    wait(page, "d.figure && (d.figure.lines.L || [])[0] === 1.5")
    assert page.smoke_errors == [], page.smoke_errors


def _saving(page, path: str = "/api/schema/derived-keys"):
    return page.expect_response(lambda r: path in r.url and r.request.method == "POST", timeout=STEP_TIMEOUT_MS)


def _stored(page, server) -> dict:
    reply = page.request.get(f"{server['url']}api/schema/derived-keys").json()
    return {key["name"]: (key["source"], key["levels"]) for key in reply["keys"]}


def _dialog_cell(page, source: str, key: str, level: str):
    return page.locator(
        f'[data-testid="derived-keys-dialog"] [data-testid="derived-keys-grid"][data-source="{source}"] '
        f'[data-testid="derived-key-level"][data-key="{key}"][data-level="{level}"]'
    ).first


def _dialog_type(page, locator, text: str) -> dict:
    with _saving(page) as saved:
        locator.fill(text)
        locator.press("Enter")
    assert saved.value.status == 200, saved.value.text()[:1000]
    return saved.value.json()


def test_a_projects_derived_keys_are_declared_once_and_a_plot_may_change_one(page, server):
    """The ⋯ menu's "Derived keys…": Muscle from Emg's column names and
    Cohort from subject, stored in the project. A plot of Emg that declares
    nothing has both; changing Muscle in the plot is the plot's own, and ×
    hands it back to the project."""
    page.on("console", lambda m: ("[derived keys]" in m.text or "[Plot Studio]" in m.text or "[header]" in m.text) and log.info("[browser] %s", m.text))
    open_canvas(page, server)
    assert _stored(page, server) == {}, "a fresh project stores none"

    # --- the project's dialog ------------------------------------------------
    page.get_by_test_id("header-more").click()
    with page.expect_response(lambda r: "/api/schema/derived-keys" in r.url and r.request.method == "GET"):
        page.get_by_test_id("derived-keys-button").click()
    wait(page, "d.dialog && d.dialog.columnSets.length > 0")
    seen = dom(page, server, "project-1-open")
    assert seen["dialog"]["columnSets"] == ["Emg"], "the one table-valued variable, by the columns it has"

    dialog = page.get_by_test_id("derived-keys-dialog")
    with _saving(page):
        dialog.locator('[data-testid="derived-keys-columns"] [data-testid="derived-key-add"]').click()
    wait(page, "d.dialog.grids.some(g => g.source === '' && g.keys === 'Key')")
    _dialog_type(page, dialog.locator('[data-testid="derived-key-name"][data-key="Key"]'), "Muscle")
    wait(page, "d.dialog.grids.some(g => g.source === '' && g.keys === 'Muscle')")
    for column, level in MUSCLE.items():
        _dialog_type(page, _dialog_cell(page, "", "Muscle", column), level)

    # A key from a schema key's levels: the first two cycles are early.
    dialog.get_by_test_id("derived-keys-open-source").select_option("cycle")
    with _saving(page):
        dialog.locator('[data-testid="derived-keys-grid"][data-source="cycle"] [data-testid="derived-key-add"]').click()
    wait(page, "d.dialog.grids.some(g => g.source === 'cycle' && g.keys === 'Key')")
    _dialog_type(page, dialog.locator('[data-testid="derived-key-name"][data-key="Key"]'), "Half")
    wait(page, "d.dialog.grids.some(g => g.source === 'cycle' && g.keys === 'Half')")
    for cycle, half in {"1": "early", "2": "early", "3": "late", "4": "late"}.items():
        _dialog_type(page, _dialog_cell(page, "cycle", "Half", cycle), half)
    seen = dom(page, server, "project-2-typed")
    assert seen["dialog"]["error"] is None, seen["dialog"]
    assert _stored(page, server) == {
        "Half": ("cycle", {"1": "early", "2": "early", "3": "late", "4": "late"}),
        "Muscle": (None, MUSCLE),
    }

    # A name that is a schema key is refused, said in the dialog, and the
    # stored name is shown again.
    name = dialog.locator('[data-testid="derived-key-name"][data-key="Half"]')
    name.fill("subject")
    name.press("Enter")
    assert name.input_value() == "Half", "a taken name is not kept on screen"
    assert set(_stored(page, server)) == {"Half", "Muscle"}

    # Closed and opened again: what is shown is what is stored.
    page.get_by_test_id("derived-keys-close").click()
    page.get_by_test_id("header-more").click()
    page.get_by_test_id("derived-keys-button").click()
    wait(page, "d.dialog && d.dialog.grids.length === 2")
    seen = dom(page, server, "project-3-reopened")
    grids = {g["source"]: g for g in seen["dialog"]["grids"]}
    assert grids[""]["keys"] == "Muscle" and grids["cycle"]["keys"] == "Half"
    assert grids[""]["levels"] == {f"Muscle.{c}": v for c, v in MUSCLE.items()}
    page.get_by_test_id("derived-keys-close").click()

    # --- a plot that declares nothing has them --------------------------------
    node(page, "variable", "Emg").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_text("Advanced", exact=True).first.click()
    page.get_by_test_id("figure-level-select").wait_for(timeout=STEP_TIMEOUT_MS)
    wait(page, "d.figure && d.figureLevel.options.includes('Muscle') && d.figureLevel.options.includes('Half')")
    page.get_by_test_id("layer-derived-keys").locator("summary").click()
    wait(page, "d.columnKeys === 'Half,Muscle' && d.origins.Muscle === 'project'")
    seen = dom(page, server, "project-4-in-a-plot")
    assert seen["origins"] == {"Muscle": "project", "Half": "project"}

    with _resolving(page, '"figure_level":"Muscle"') as resolved:
        page.get_by_test_id("figure-level-select").select_option("Muscle")
    body = _body(resolved.value)
    assert "derived_keys" not in _sent(resolved.value) or not _sent(resolved.value)["derived_keys"], "the plot stores none of its own"
    wait(page, "d.pager === '1 of 2' && d.figure && /HAM/.test(d.figure.title)")
    assert body["figure_count"] == 2, "HAM and RF"

    # --- the plot's own change: every muscle is HAM here ----------------------
    for column in ("LRF", "RRF"):
        cell = page.locator(f'[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-level"][data-key="Muscle"][data-level="{column}"]')
        body = _typed(page, cell, "HAM", f'"{column}":"HAM"')
    assert body["figure_count"] == 1, "one muscle in this plot"
    wait(page, "d.origins.Muscle === 'override'")
    seen = dom(page, server, "project-5-changed-here")
    assert _stored(page, server)["Muscle"] == (None, MUSCLE), "the project's own is untouched"

    # × on a changed key: back to the project's, and to two figures.
    with _resolving(page) as resolved:
        page.locator('[data-testid="layer-derived-keys-columns"] [data-testid="derived-key-remove"][data-key="Muscle"]').click()
    body = _body(resolved.value)
    assert body["figure_count"] == 2
    assert not _sent(resolved.value).get("derived_keys"), _sent(resolved.value).get("derived_keys")
    wait(page, "d.origins.Muscle === 'project' && d.pager === '1 of 2'")
    assert _sent(resolved.value).get("figure_level") == "Muscle", "a reset is not a removal: the figure level stays"

    # × on a project key: this plot does not use it; the project still has it.
    with _resolving(page, '"Half":{') as resolved:
        page.locator('[data-testid="layer-derived-keys-source"][data-source="cycle"] [data-testid="derived-key-remove"][data-key="Half"]').click()
    _body(resolved.value)
    assert _sent(resolved.value)["derived_keys"] == {"Half": {"source": "cycle", "levels": {}}}
    wait(page, "d.origins.Half === 'off' && !d.figureLevel.options.includes('Half')")
    dom(page, server, "project-6-off-here")
    assert set(_stored(page, server)) == {"Half", "Muscle"}
    said = server_log_lines(server, r"\[derived_keys\]")
    log.info("[project keys] server said: %s", said[-600:])
    assert "Half has no levels (switched off)" in said
    assert page.smoke_errors == [], page.smoke_errors
