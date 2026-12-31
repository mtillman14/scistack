"""Show origin goes to the step that makes a variable, on whichever pipeline;
Back and Forward return to the places left. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_show_origin_journey.py
"""

from __future__ import annotations

import json
import urllib.request

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from playwright.sync_api import expect  # noqa: E402

from gui_e2e import api_get, api_post, canvas_node, gui_server, open_canvas, open_tab, page, pipeline_tab, seed, wait_canvas_settled  # noqa: E402,F401 (page is a fixture)
from test_gui_smoke import MODULE, SEED  # noqa: E402


@pytest.fixture()
def server(tmp_path):
    (tmp_path / "smoke_steps.py").write_text(MODULE)
    db = tmp_path / "origin.duckdb"
    seed(tmp_path, SEED.format(project=str(tmp_path), db=str(db)))
    with gui_server(tmp_path, [str(db), "--module", str(tmp_path / "smoke_steps.py")]) as srv:
        # As opening the project does: until then no canvas holds SmokeOut, and
        # the first one it is put on would be its only one.
        api_get(srv, "pipeline")
        yield srv


def _use_smoke_out_on(server, name: str) -> str:
    """A new pipeline with SmokeOut on its canvas, and nothing that makes it."""
    pid = api_post(server, "hypotheses", {"name": name})["pipeline_id"]
    body = {"x": 40, "y": 40, "node_type": "variableNode", "label": "SmokeOut", "pipeline_id": pid}
    request = urllib.request.Request(
        f"{server['url']}api/layout/var__SmokeOut__{pid[-6:]}", method="PUT",
        data=json.dumps(body).encode(), headers={"Content-Type": "application/json"},
    )
    urllib.request.urlopen(request, timeout=30).read()
    return pid


def _viewport(page) -> str:  # noqa: F811
    return page.locator(".react-flow__viewport").get_attribute("style")


def _show_origin(page):  # noqa: F811
    canvas_node(page, "variableNode", "SmokeOut").click(button="right")
    page.get_by_test_id("menu-show-origin").click()


def _on(page, name: str):  # noqa: F811
    expect(pipeline_tab(page, name)).to_have_attribute("aria-current", "page")


def _selected(page, kind: str, label: str):  # noqa: F811
    expect(page.locator(f".react-flow__node-{kind}.selected").filter(has_text=label)).to_have_count(1)


def test_show_origin_back_and_forward(page, server):  # noqa: F811
    _use_smoke_out_on(server, "ROM")
    open_canvas(page, server)
    back, forward = page.get_by_test_id("nav-back"), page.get_by_test_id("nav-forward")
    expect(back).to_be_disabled()
    open_tab(page, "ROM")
    expect(canvas_node(page, "variableNode", "SmokeOut")).to_be_visible()
    # The pipeline that makes it is closed: showing the origin opens it again.
    page.get_by_label("Close main").click()
    expect(pipeline_tab(page, "main")).to_have_count(0)

    # Leave the view somewhere of the user's own: drag the empty canvas.
    wait_canvas_settled(page)
    fitted = _viewport(page)
    page.mouse.move(600, 600)
    page.mouse.down()
    page.mouse.move(660, 640, steps=5)
    page.mouse.up()
    before = _viewport(page)
    assert before != fitted
    _show_origin(page)
    _on(page, "main")
    _selected(page, "functionNode", "smoke_double")

    expect(back).to_have_attribute("title", "Back to ROM (Alt+Left)")
    back.click()
    _on(page, "ROM")
    page.wait_for_function("s => document.querySelector('.react-flow__viewport').getAttribute('style') === s", arg=before)
    expect(forward).to_be_enabled()

    page.keyboard.press("Alt+ArrowRight")
    _on(page, "main")
    _selected(page, "functionNode", "smoke_double")
    expect(forward).to_be_disabled()


def test_back_skips_a_closed_tab_and_leaves_submodules(page, server):  # noqa: F811
    ids = {n["data"]["label"]: n["id"] for n in api_get(server, "pipeline")["nodes"]}
    api_post(server, "pipelines/main/extract", {"name": "sub", "node_ids": [ids["smoke_double"]]})
    _use_smoke_out_on(server, "ROM")
    api_post(server, "hypotheses", {"name": "Empty"})
    open_canvas(page, server, min_nodes=2)
    open_tab(page, "Empty")
    open_tab(page, "ROM")
    _show_origin(page)  # inside the submodule
    _on(page, "main")
    expect(page.locator("button[title='Current scope']")).to_have_text("sub")
    _selected(page, "functionNode", "smoke_double")
    page.get_by_title("Go back to main").click()
    expect(page.locator("button[title='Current scope']")).to_have_count(0)

    back = page.get_by_test_id("nav-back")
    back.click()
    expect(page.locator("button[title='Current scope']")).to_have_text("sub")
    page.get_by_label("Close ROM").click()
    page.get_by_label("Close Empty").click()
    expect(pipeline_tab(page, "Empty")).to_have_count(0)
    expect(back).to_have_attribute("title", "Back to ROM (Alt+Left)")
    back.click()  # ROM and Empty are closed: past both, to main
    expect(page.locator("button[title='Current scope']")).to_have_count(0)
    _on(page, "main")
    expect(back).to_be_disabled()


def test_several_origins_are_offered(page, server):  # noqa: F811
    ids = {n["data"]["label"]: n["id"] for n in api_get(server, "pipeline")["nodes"]}
    sub = api_post(server, "pipelines/main/extract", {"name": "sub", "node_ids": [ids["smoke_double"]]})["pipeline_id"]
    other = api_post(server, "hypotheses", {"name": "MMT"})["pipeline_id"]
    api_post(server, f"pipelines/{other}/uses", {"child_pipeline_id": sub})
    _use_smoke_out_on(server, "ROM")
    open_canvas(page, server, min_nodes=2)
    open_tab(page, "ROM")
    _show_origin(page)
    choices = page.get_by_test_id("origin-choices").get_by_role("button")
    expect(choices).to_have_text(["MMT ▸ sub ▸ smoke_double", "main ▸ sub ▸ smoke_double"])
    choices.first.click()
    _on(page, "MMT")
    _selected(page, "functionNode", "smoke_double")
