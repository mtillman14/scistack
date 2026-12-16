"""Browser regression: an edge drawn from a node the server has just folded.

scistack-debug.log 2026-12-08. The user dropped Parameter
``delsys_sampling_frequency``. The canvas named the box with its own temporary
id (``param__delsys_sampling_frequency__xd3lim``). The next graph build folded
it into ``param__delsys_sampling_frequency::main`` (graduation), but that build
took 4.4 s to reach the page. In that window the user drew an edge from the box,
and the canvas sent the old id. The edge was stored pointing at nothing. It was
never drawn, the user drew it again, and extracting a submodule later turned the
dead edge into an extra input port.

The window is made deterministic here, not left to timing. The graph request
that follows the drop goes to the server (so the fold happens there), but its
response is HELD from the page until the edge has been drawn.

Plan: ``.claude/plan-stale-graduated-node-edge.md``. Backend regression tests:
``tests/test_stale_node_edge.py``. Opt-in: see gui_e2e.py.
"""

from __future__ import annotations

import json
import textwrap
import urllib.request

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS,
    click,
    gui_server,
    new_palette_entry,
    node,
    open_canvas,
    page,
    screenshot,
    seed,
)

STEPS = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class StaleRaw(BaseVariable):
        pass


    class StaleOut(BaseVariable):
        pass


    def stale_double(signal):
        return np.asarray(signal, dtype=float) * 2.0


    def stale_scale(signal, gain):
        return np.asarray(signal, dtype=float) * gain
    '''
)

#: `gain` is declared only, on no canvas: dropping it makes a box the next
#: build folds into the declared node, as `delsys_sampling_frequency` was.
ENTITIES = 'variables = ["StaleRaw", "StaleOut"]\n\n[parameters]\ngain = 2\n'

CONFIG = textwrap.dedent(
    '''
    modules = ["stale_steps.py"]
    entities_file = "scistack_entities.toml"
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from stale_steps import StaleOut, StaleRaw, stale_double

    db = configure_database({db!r}, ["subject"])
    for s in ("1", "2"):
        StaleRaw.save(np.arange(5.0), subject=s)
    for_each(stale_double, {{"signal": StaleRaw}}, [StaleOut], subject=[])
    db.close()
    print("SEEDED")
    '''
)

PARAM_NODE = ".react-flow__node-parameterNode"


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("stale_node")
    (project / "stale_steps.py").write_text(STEPS)
    (project / "scistack_entities.toml").write_text(ENTITIES)
    (project / "scistack.toml").write_text(CONFIG)
    db = project / "stale.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--project", str(project)]) as srv:
        yield srv


def _get(server, path: str):
    with urllib.request.urlopen(server["url"].rstrip("/") + path, timeout=60) as r:
        return json.loads(r.read())


def _post(server, path: str, body: dict):
    req = urllib.request.Request(
        server["url"].rstrip("/") + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())


def _drop(page, server, tab: str, label: str, x: int, y: int) -> None:
    """Drag a palette row onto the canvas pane at (x, y)."""
    click(page, server, page.get_by_test_id(f"palette-tab-{tab}"), f"palette {tab} tab")
    row = page.locator(f'[data-testid="palette-item"][data-label="{label}"]').first
    row.drag_to(page.locator(".react-flow__pane"), target_position={"x": x, "y": y})


def _connect(page, source, target) -> None:
    """Draw an edge with the mouse, handle to handle (React Flow listens to
    mouse events, not HTML drag and drop)."""
    a, b = source.bounding_box(), target.bounding_box()
    page.mouse.move(a["x"] + a["width"] / 2, a["y"] + a["height"] / 2)
    page.mouse.down()
    page.mouse.move(b["x"] + b["width"] / 2, b["y"] + b["height"] / 2, steps=12)
    page.mouse.up()


def test_an_edge_drawn_before_the_fold_reaches_the_page(page, server):
    open_canvas(page, server)

    # The function the edge goes into, hand-placed like filterDelsys was.
    _drop(page, server, "function", "stale_scale", 700, 300)
    fn = node(page, "function", "stale_scale")
    fn.wait_for(timeout=STEP_TIMEOUT_MS)
    gain_in = fn.locator('.react-flow__handle[data-handleid="in__gain"]')
    gain_in.wait_for(timeout=STEP_TIMEOUT_MS)
    page.wait_for_load_state("networkidle")

    # Hold every graph response from here on, so the page keeps showing the
    # box under the id it made up, whatever the server does meanwhile.
    held: list = []

    def hold(route, request):
        held.append((route, route.fetch()))

    page.route("**/api/pipeline?*", hold)
    with page.expect_response(
        lambda r: "/api/layout/param__gain__" in r.url and r.request.method == "PUT",
        timeout=STEP_TIMEOUT_MS,
    ) as placed:
        _drop(page, server, "parameter", "gain", 350, 300)
    assert placed.value.status == 200, placed.value.text()[:2000]
    box = page.locator(PARAM_NODE).filter(has_text="gain").first
    box.wait_for(timeout=STEP_TIMEOUT_MS)
    stale_id = box.get_attribute("data-id")
    assert stale_id and stale_id.startswith("param__gain__"), stale_id

    # A graph build on the server folds the box. Asked for here, outside the
    # page, so the fold surely happens: the page's own refetch may have been
    # sent before the box was saved (put_layout announces before it replies).
    _get(server, "/api/pipeline?pipeline_id=main&run_states=false")
    stored = _get(server, "/api/layout?pipeline_id=main")["manual_nodes"]
    assert stale_id not in stored, f"the build did not fold {stale_id} (log: {server['log']})"
    assert box.get_attribute("data-id") == stale_id, "the page saw the fold: nothing was held"

    with page.expect_response(
        lambda r: "/api/edges/" in r.url and r.request.method == "PUT", timeout=STEP_TIMEOUT_MS
    ) as put_edge:
        _connect(page, box.locator(".react-flow__handle.source"), gain_in)
    assert put_edge.value.status == 200, put_edge.value.text()[:2000]

    for route, response in held:
        route.fulfill(response=response)
    page.unroute("**/api/pipeline?*")

    layout = _get(server, "/api/layout?pipeline_id=main")
    into_gain = [
        e for e in layout["manual_edges"]
        if e.get("targetHandle") == "in__gain"
    ]
    shot = screenshot(page, server, "stale-node-edge")
    assert [e["source"] for e in into_gain] == ["param__gain::main"], (
        f"the edge drawn from {stale_id} must land on the node it was folded "
        f"into: {into_gain}\nscreenshot: {shot}\nserver log: {server['log']}"
    )

    graph = _get(server, "/api/pipeline?pipeline_id=main&run_states=false")
    on_canvas = {n["id"] for n in graph["nodes"]}
    dangling = [(e["source"], e["target"]) for e in graph["edges"]
                if e["source"] not in on_canvas or e["target"] not in on_canvas]
    assert dangling == [], f"edges to nodes not on the canvas: {dangling} (log: {server['log']})"

    # The symptom the user saw: extracting the function made a port per edge.
    fn_id = page.locator(".react-flow__node-functionNode").filter(has=fn).first.get_attribute("data-id")
    assert fn_id and fn_id.startswith("fn__stale_scale__"), fn_id
    sub = _post(server, "/api/pipelines/main/extract", {"node_ids": [fn_id], "name": "stale_sub"})
    interface = _get(server, f"/api/pipelines/{sub['pipeline_id']}/interface")
    assert interface["inputs"] == ["gain"], (
        f"one input port expected, got {interface['inputs']} (log: {server['log']})"
    )
    assert page.smoke_errors == [], page.smoke_errors


def test_text_typed_while_the_fold_is_on_its_way_is_kept(page, server):
    """Type a path right after dropping a path input. The panel was keyed by
    node id, so the permanent id arriving rebuilt it and threw the unsaved text
    away; the run then read an empty path (2026-12-16)."""
    open_canvas(page, server)
    new_palette_entry(page, server, "pathInput", "New path input", "param name…", "late_csv")
    page.wait_for_load_state("networkidle")

    held: list = []
    holding = True
    page.route(
        "**/api/pipeline?*",
        lambda route: held.append(route) if holding else route.continue_(),
    )
    with page.expect_response(
        lambda r: "/api/layout/pathInput__late_csv__" in r.url and r.request.method == "PUT",
        timeout=STEP_TIMEOUT_MS,
    ) as placed:
        _drop(page, server, "pathInput", "late_csv", 350, 450)
    assert placed.value.status == 200, placed.value.text()[:2000]
    box = page.locator(".react-flow__node-pathInputNode").filter(has_text="late_csv").first
    box.wait_for(timeout=STEP_TIMEOUT_MS)
    stale_id = box.get_attribute("data-id")
    assert stale_id and stale_id.startswith("pathInput__late_csv__"), stale_id

    box.click(position={"x": 6, "y": 6})
    template = page.get_by_placeholder("{subject}/{trial}.csv")
    template.fill("data/late.csv")  # typed, not saved yet

    _get(server, "/api/pipeline?pipeline_id=main&run_states=false")  # folds it
    assert box.get_attribute("data-id") == stale_id, "the page saw the fold: nothing was held"
    holding = False
    for route in held:
        route.continue_()
    page.locator('.react-flow__node[data-id="pathInput__late_csv::main"]').wait_for(
        timeout=STEP_TIMEOUT_MS
    )

    shot = screenshot(page, server, "typed-during-fold")
    assert template.input_value() == "data/late.csv", (
        f"the typed path was lost (screenshot: {shot}, log: {server['log']})"
    )
    with page.expect_response(
        lambda r: "/api/path-inputs/late_csv" in r.url and r.request.method == "PUT",
        timeout=STEP_TIMEOUT_MS,
    ) as saved:
        template.press("Enter")
    assert saved.value.status == 200, saved.value.text()[:2000]
    assert page.smoke_errors == [], page.smoke_errors
