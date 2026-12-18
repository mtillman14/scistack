"""Plot Studio's canvas picker on a project with a submodule, in a real browser.

The user's report (2026-12-10): the picker "doesn't handle submodules at all.
I need to be able to see all the variants of all the variables." Until then it
drew the root canvas only: a nested pipeline was an inert box, a variable
inside it could not be picked, and a Parameter feeding it held no variant axis.

The project: ``Raw -> smooth(raw, cutoff) -> Filtered -> rms -> Rms``, run at
cutoff 5 and 10, with ``smooth``, ``Filtered`` and ``rms`` extracted to the
submodule ``proc`` (the Parameter stays on ``main`` and enters through a port,
docs/claude/submodule-ports.md). Every check reads the picker's DOM
(``picker_dom``) and saves a screenshot beside ``server.log``. Run only this:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_submodule_picker_journey.py -o log_cli=true --log-cli-level=INFO
"""

from __future__ import annotations

import json
import logging
import re
import textwrap
import urllib.parse
import urllib.request

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import (  # noqa: E402,F401 (page is a fixture)
    STEP_TIMEOUT_MS,
    api_get,
    api_post,
    gui_server,
    node,
    open_canvas,
    page,
    screenshot,
    seed,
    server_log_lines,
)

log = logging.getLogger(__name__)

SUBMODULE = "proc"
AXIS = "smooth.cutoff"

MODULE = textwrap.dedent(
    '''
    import numpy as np

    from scidb import BaseVariable


    class Raw(BaseVariable):
        pass


    class Filtered(BaseVariable):
        pass


    class Rms(BaseVariable):
        pass


    def smooth(raw, cutoff):
        return np.asarray(raw, dtype=float) * float(cutoff)


    def rms(filtered):
        return float(np.sqrt(np.mean(np.asarray(filtered, dtype=float) ** 2)))
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    import numpy as np

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from picker_steps import Filtered, Raw, Rms, rms, smooth

    db = configure_database({db!r}, ["subject", "trial"])
    for s in ("1", "2"):
        for t in ("1", "2"):
            Raw.save(np.sin(np.linspace(0, 3, 20)) + int(t), subject=s, trial=t)
    for cutoff in (5, 10):
        for_each(smooth, {{"raw": Raw, "cutoff": cutoff}}, [Filtered], subject=[], trial=[])
        for_each(rms, {{"filtered": Filtered}}, [Rms], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("submodule_picker")
    (project / "picker_steps.py").write_text(MODULE)
    db = project / "picker.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "picker_steps.py")]) as srv:
        # The submodule is the fixture, not the thing under test: made through
        # the API the canvas's own "Extract to submodule" calls.
        graph = api_get(srv, "pipeline?pipeline_id=main&run_states=false")
        moved = [n["id"] for n in graph["nodes"] if n["data"].get("label") in ("smooth", "Filtered", "rms")]
        assert len(moved) == 3, [(n["id"], n["data"].get("label")) for n in graph["nodes"]]
        made = api_post(srv, "pipelines/main/extract", {"node_ids": moved, "name": SUBMODULE})
        log.info("[picker] extracted %s to %s", moved, made)
        # Nobody dragged these nodes before the extract, so it stacks them at
        # the origin; a picker's nodes cannot be dragged apart. Lay them out
        # as a user would have on the canvas.
        inside = api_get(srv, f"pipeline?pipeline_id={made['pipeline_id']}&run_states=false")
        columns = {"smooth": 0, "Filtered": 260, "rms": 520}
        for n in inside["nodes"]:
            x = columns.get(n["data"].get("label")) if n["type"] in ("functionNode", "variableNode") else None
            if x is not None:
                _put_position(srv, n["id"], x, made["pipeline_id"])
        _put_position(srv, next(n["id"] for n in inside["nodes"] if n["type"] == "outputPortNode"), 780, made["pipeline_id"])
        yield srv


def _put_position(server, node_id: str, x: float, pipeline_id: str) -> None:
    body = {"node_id": node_id, "x": x, "y": 0, "pipeline_id": pipeline_id}
    req = urllib.request.Request(
        f"{server['url']}api/layout/{urllib.parse.quote(node_id, safe='')}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        assert r.status == 200, r.read()


#: What the open picker shows, read from the DOM.
PICKER_DOM = """() => {
  const d = document.querySelector('[data-testid="dag-picker"]')
  if (!d) return null
  const type = n => [...n.classList].find(c => c.startsWith('react-flow__node-')).slice('react-flow__node-'.length)
  return {
    loading: d.textContent.includes('Loading the pipeline'),
    crumbs: [...d.querySelectorAll('[data-testid="dag-picker-crumb"]')].map(b => ({
      name: b.textContent, current: b.getAttribute('aria-current') === 'location', disabled: b.disabled,
    })),
    nodes: Object.fromEntries([...d.querySelectorAll('.react-flow__node')].map(n => [
      n.innerText.split('\\n')[0].trim(),
      {
        type: type(n),
        text: n.innerText.replace(/\\n+/g, ' | '),
        levels: Object.fromEntries([...n.querySelectorAll('input[type=checkbox]')].map(c => [c.parentElement.innerText.trim(), c.checked])),
        onScreen: (() => { const r = n.getBoundingClientRect(); return r.width > 0 && r.height > 0 })(),
      },
    ])),
    edges: d.querySelectorAll('.react-flow__edge').length,
    unmapped: [...d.querySelectorAll('[data-testid="variant-unmapped-axis"]')].map(r => r.dataset.column),
    chosen: [...d.querySelectorAll('span[title="The variable this variant plots"]')].map(s => s.textContent),
    title: d.firstElementChild.firstElementChild.firstElementChild.textContent,
    buttons: [...d.querySelectorAll('button')].map(b => b.textContent.trim()).filter(Boolean),
  }
}"""


def picker_dom(page, server, step: str, expect_node: str, axis_on: "str | None" = None) -> dict:
    """The picker's DOM once it shows *expect_node* (a canvas is fetched when
    it is first opened) and, with *axis_on*, once that node shows levels (the
    variable's axes arrive after the canvas). Logged and screenshotted as *step*."""
    try:
        page.wait_for_function(
            "([js, label, axis]) => { const p = eval(js)(); return p && !p.loading && label in p.nodes"
            " && (!axis || (axis in p.nodes && Object.keys(p.nodes[axis].levels).length > 0)) }",
            arg=[PICKER_DOM, expect_node, axis_on],
            timeout=STEP_TIMEOUT_MS,
        )
    except Exception as exc:
        shot = screenshot(page, server, f"picker-failed-{step}")
        raise AssertionError(
            f"the picker never showed {expect_node!r} (levels on {axis_on!r}) at step {step}: {type(exc).__name__}\n"
            f"dom: {json.dumps(page.evaluate(PICKER_DOM))[:3000]}\nscreenshot: {shot}\n"
            f"server log:\n{server_log_lines(server)}"
        ) from exc
    dom = page.evaluate(PICKER_DOM)
    screenshot(page, server, f"picker-{step}")
    log.info("[picker] %s: %s", step, json.dumps(dom))
    return dom


def in_picker(page, selector: str):
    return page.locator(f'[data-testid="dag-picker"] {selector}')


def open_submodule(page) -> None:
    in_picker(page, f'[data-testid="picker-node-submodule"][data-label="{SUBMODULE}"]').click()
    page.get_by_test_id("dag-picker-breadcrumb").wait_for(timeout=STEP_TIMEOUT_MS)


def test_the_picker_opens_a_submodule(page, server):
    """Variant axes and variables inside a submodule are reachable: on the
    parent through the Parameter feeding its port, inside through the input
    node, and a variable inside can be picked."""
    open_canvas(page, server)
    node(page, "variable", "Rms").click()
    with page.expect_response(lambda r: "/api/plot/describe" in r.url):
        page.get_by_test_id("open-plot-studio").click()
    page.get_by_test_id("rail-tab-layers").click()
    page.get_by_test_id("layer-input-value").click()

    # --- main: the Parameter outside the submodule holds the axis ----------
    dom = picker_dom(page, server, "1-main", SUBMODULE, axis_on="cutoff")
    assert dom["crumbs"] == [], "no breadcrumb at the root"
    assert dom["chosen"] == ["Rms"]
    assert dom["nodes"][SUBMODULE]["type"] == "pipelineNode"
    assert "click to open" in dom["nodes"][SUBMODULE]["text"], dom["nodes"][SUBMODULE]
    assert dom["nodes"]["cutoff"]["type"] == "parameterNode"
    assert dom["nodes"]["cutoff"]["levels"] == {"5": True, "10": False}, (
        "the Parameter feeds smooth's cutoff through the submodule's port, so it holds the axis"
    )
    assert dom["unmapped"] == [], "an axis with a node is not also listed under the canvas"
    assert dom["edges"] == 3, "Raw and cutoff into the submodule's ports, and its Rms port out"
    assert "Filtered" not in dom["nodes"], "Filtered is inside the submodule"

    # --- inside: every node of the submodule, the input node holds the axis --
    open_submodule(page)
    dom = picker_dom(page, server, "2-inside", "smooth", axis_on="cutoff")
    assert [(c["name"], c["current"]) for c in dom["crumbs"]] == [("main", False), (SUBMODULE, True)]
    assert {"smooth", "rms", "Filtered", "Raw", "Rms", "cutoff"} <= set(dom["nodes"]), dom["nodes"]
    assert all(n["onScreen"] for n in dom["nodes"].values()), dom["nodes"]
    assert (dom["nodes"]["smooth"]["type"], dom["nodes"]["rms"]["type"]) == ("functionNode", "functionNode")
    # A version is named by the start of its code hash (it was "v1" until
    # 2026-12-17), with the date it first ran beside it.
    assert re.search(r"\b[0-9a-f]{7}\b — \d{4}-\d{2}-\d{2}", dom["nodes"]["smooth"]["text"]), (
        "a function inside lists the versions it has run",
        dom["nodes"]["smooth"]["text"],
    )
    assert dom["nodes"]["cutoff"]["type"] == "inputPortNode"
    assert dom["nodes"]["cutoff"]["levels"] == {"5": True, "10": False}
    assert dom["nodes"]["Raw"]["levels"] == {} and "input" in dom["nodes"]["Raw"]["text"]
    assert dom["unmapped"] == []
    assert dom["edges"] == 5

    # A choice made inside is still made on the parent, and is what is applied.
    in_picker(page, ".react-flow__node-inputPortNode").get_by_label("10").check()
    dom = picker_dom(page, server, "3-chose-10-inside", "smooth", axis_on="cutoff")
    assert dom["nodes"]["cutoff"]["levels"] == {"5": False, "10": True}
    page.get_by_test_id("dag-picker-crumb").first.click()
    page.get_by_test_id("dag-picker-breadcrumb").wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    dom = picker_dom(page, server, "4-back-on-main", SUBMODULE, axis_on="cutoff")
    assert dom["nodes"]["cutoff"]["levels"] == {"5": False, "10": True}, "the choice survives leaving the submodule"
    with page.expect_response(lambda r: "/api/plot/resolve" in r.url, timeout=STEP_TIMEOUT_MS) as resolved:
        page.get_by_role("button", name="Apply").click()
    sent = json.loads(resolved.value.request.post_data)
    slots = [slot for layer in sent["spec"]["layers"] for slot in (layer.get("slots") or {}).values()]
    log.info("[picker] applied: %s", json.dumps(sent["spec"]["layers"])[:2000])
    assert any((slot.get("variant") or {}).get(AXIS) == "10" for slot in slots), sent["spec"]["layers"]
    assert resolved.value.json().get("ok") is True, resolved.value.text()[:2000]

    # --- a variable inside the submodule can be picked -----------------------
    page.get_by_test_id("layer-input-value").click()
    picker_dom(page, server, "5-reopened", SUBMODULE)
    page.get_by_role("button", name="← Variable").click()
    # The variable nodes are drawn again as pickable ones: wait for theirs.
    dom = picker_dom(page, server, "6-which-variable", "Rms")
    assert dom["title"] == "Which variable?" and dom["chosen"] == []
    assert "click to plot" in dom["nodes"]["Rms"]["text"]
    open_submodule(page)
    dom = picker_dom(page, server, "7-which-variable-inside", "Filtered")
    assert dom["nodes"]["Filtered"]["type"] == "variableNode"
    assert "click to plot" in dom["nodes"]["Filtered"]["text"], dom["nodes"]["Filtered"]
    in_picker(page, ".react-flow__node-variableNode").filter(has_text="Filtered").click()
    page.wait_for_function(
        "(js) => { const p = eval(js)(); return p && p.chosen[0] === 'Filtered' && p.nodes.cutoff && Object.keys(p.nodes.cutoff.levels).length === 2 }",
        arg=PICKER_DOM,
        timeout=STEP_TIMEOUT_MS,
    )
    dom = picker_dom(page, server, "8-filtered-chosen", "smooth", axis_on="cutoff")
    assert [c["name"] for c in dom["crumbs"]] == ["main", SUBMODULE], "picking keeps the canvas it was picked on"
    assert dom["nodes"]["cutoff"]["levels"] == {"5": True, "10": False}, "a new variable opens on its default variant"
    assert dom["unmapped"] == []
    page.get_by_role("button", name="Cancel").click()
    page.get_by_test_id("dag-picker").wait_for(state="detached", timeout=STEP_TIMEOUT_MS)
    assert page.smoke_errors == [], page.smoke_errors
