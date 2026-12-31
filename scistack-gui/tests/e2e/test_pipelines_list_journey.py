"""Tabs close, everything stays in the Pipelines list, and with nothing open
there is a start screen (.claude/plan-pipelines-list.md). Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_pipelines_list_journey.py
"""

from __future__ import annotations

import json

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from playwright.sync_api import expect  # noqa: E402

from gui_e2e import answer, api_get, api_post, gui_server, new_pipeline, node, open_canvas, open_tab, page, pipeline_tab, screenshot, seed  # noqa: E402,F401 (page is a fixture)
from test_gui_smoke import MODULE, SEED  # noqa: E402

#: A project with keys and nothing else.
EMPTY = """
from scidb import configure_database
configure_database({db!r}, ["subject"]).close()
print("SEEDED")
"""


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("pipelines")
    (project / "smoke_steps.py").write_text(MODULE)
    db = project / "pipelines.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "smoke_steps.py")]) as srv:
        yield srv


@pytest.fixture()
def new_project(tmp_path):
    db = tmp_path / "new.duckdb"
    seed(tmp_path, EMPTY.format(db=str(db)))
    with gui_server(tmp_path, [str(db)]) as srv:
        yield srv


def _card(where, name: str):
    return where.locator(f'[data-testid="pipeline-card"][data-label="{name}"]')


def _open(server) -> dict:
    return {h["name"]: h["open"] for h in api_get(server, "hypotheses")["hypotheses"]}


def test_close_all_start_screen_open_one_reload(page, server):  # noqa: F811
    rom = api_post(server, "hypotheses", {"name": "ROM"})["pipeline_id"]
    open_canvas(page, server)
    start = page.get_by_test_id("start-screen")
    expect(start).to_have_count(0)

    # Closing the tab on screen goes to its neighbour, then to the start screen.
    page.get_by_role("button", name="Close main").click()
    expect(pipeline_tab(page, "ROM")).to_have_attribute("aria-current", "page")
    expect(pipeline_tab(page, "main")).to_have_count(0)
    page.get_by_role("button", name="Close ROM").click()
    expect(start).to_be_visible()
    expect(page.get_by_test_id("palette-item")).to_have_count(0)
    assert _open(server) == {"main": False, "ROM": False}

    page.reload()
    expect(start).to_be_visible()
    screenshot(page, server, "start-screen")
    _card(start, "main").click()
    node(page, "function", "smoke_double").wait_for()
    expect(start).to_have_count(0)
    assert _open(server) == {"main": True, "ROM": False}

    page.reload()
    expect(pipeline_tab(page, "main")).to_have_attribute("aria-current", "page")
    node(page, "function", "smoke_double").wait_for()

    # The left panel lists both, and finds a closed one by its description.
    api_put = page.request.put(
        f"{server['url']}api/hypotheses/{rom}", data={"research_question": "Does symmetry change?"})
    assert api_put.ok, api_put.text()
    page.get_by_role("tab", name="Pipelines").click()
    panel = page.get_by_test_id("side-panel")
    expect(_card(panel, "main")).to_be_visible()
    expect(_card(panel, "ROM")).to_have_count(0)
    panel.get_by_role("searchbox").fill("symmetry")
    expect(_card(panel, "main")).to_have_count(0)
    screenshot(page, server, "pipelines-panel")
    _card(panel, "ROM").click()
    expect(pipeline_tab(page, "ROM")).to_have_attribute("aria-current", "page")
    expect(page.get_by_label("Description", exact=True)).to_have_value("Does symmetry change?")

    # Rename and close from the ⋯ menu reach the strip.
    _card(panel, "ROM").get_by_test_id("pipeline-menu").click()
    page.get_by_role("menuitem", name="Rename").click()
    answer(page, "ROM 2")
    expect(pipeline_tab(page, "ROM 2")).to_be_visible()
    _card(panel, "ROM 2").get_by_test_id("pipeline-menu").click()
    page.get_by_role("menuitem", name="Close").click()
    expect(pipeline_tab(page, "main")).to_have_attribute("aria-current", "page")
    expect(pipeline_tab(page, "ROM 2")).to_have_count(0)

    # Export project and Verify are in the header's menu.
    for item, dialog in (("Export project", "Export project"), ("Verify", "Verify reproduction")):
        page.get_by_test_id("header-more").click()
        page.get_by_role("menuitem", name=item).click()
        page.get_by_role("dialog", name=dialog).get_by_role("button", name="Close").click()
        expect(page.get_by_role("dialog", name=dialog)).to_have_count(0)
    assert page.smoke_errors == [], page.smoke_errors


def test_a_new_project_starts_with_the_start_screen(page, new_project):  # noqa: F811
    server = new_project
    page.goto(server["url"])
    start = page.get_by_test_id("start-screen")
    expect(start).to_contain_text("Start your first pipeline")
    screenshot(page, server, "new-project")
    new_pipeline(page, "ROM")
    expect(pipeline_tab(page, "ROM")).to_have_attribute("aria-current", "page")
    expect(start).to_have_count(0)
    assert _open(server) == {"ROM": True}, "no stray main"

    # "Open after import" off: the import goes to Closed, and it is remembered.
    document = api_get(server, "pipelines/main/export")["document"]
    document["pipelines"][0]["name"] = "gait"
    # Another project's pipeline: the same id and content would be this one again.
    text = json.dumps(document).replace('"main"', '"pipe_from_elsewhere"')
    (server["project"] / "gait.json").write_text(text)
    page.get_by_role("tab", name="Pipelines").click()
    panel = page.get_by_test_id("side-panel")
    panel.get_by_test_id("open-after-import").uncheck()
    panel.get_by_test_id("pipeline-import-file").set_input_files(server["project"] / "gait.json")
    expect(panel.get_by_test_id("closed-pipelines")).to_contain_text("Closed (1)")
    expect(pipeline_tab(page, "ROM")).to_have_attribute("aria-current", "page")
    page.reload()
    expect(panel.get_by_test_id("open-after-import")).not_to_be_checked()
    assert sum(_open(server).values()) == 1 and len(_open(server)) == 2
    assert page.smoke_errors == [], page.smoke_errors
