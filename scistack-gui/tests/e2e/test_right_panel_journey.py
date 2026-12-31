"""The right panel hides to a strip, by its button or by dragging its edge past
the minimum, and comes back as it was. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_right_panel_journey.py
"""

from __future__ import annotations

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from playwright.sync_api import expect  # noqa: E402

from gui_e2e import gui_server, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)
from test_gui_smoke import MODULE, SEED  # noqa: E402


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("right_panel")
    (project / "smoke_steps.py").write_text(MODULE)
    db = project / "right.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "smoke_steps.py")]) as srv:
        yield srv


def _drag_edge(page, by: int):  # noqa: F811
    """Drag the panel's left edge *by* px to the right."""
    box = page.get_by_test_id("right-panel").bounding_box()
    y = box["y"] + 300
    page.mouse.move(box["x"], y)
    page.mouse.down()
    page.mouse.move(box["x"] + by, y, steps=8)
    page.mouse.up()


def test_the_right_panel_hides_and_comes_back(page, server):  # noqa: F811
    open_canvas(page, server)
    panel, show = page.get_by_test_id("right-panel"), page.get_by_test_id("right-panel-show")
    expect(panel).to_be_visible()
    screenshot(page, server, "right_panel_open")
    width = panel.bounding_box()["width"]

    # A little past the minimum: it stops there, as before.
    _drag_edge(page, int(width - 200))
    expect(panel).to_be_visible()
    assert round(panel.bounding_box()["width"]) == 240

    # Well past it: hidden, and the canvas gets the room.
    _drag_edge(page, 200)
    expect(panel).to_be_hidden()
    assert show.bounding_box()["width"] <= 20
    assert page.evaluate("document.body.style.cursor") == ""
    screenshot(page, server, "right_panel_hidden")

    # Selecting a node leaves it hidden; opening it shows that node's settings
    # at the width it had.
    page.locator(".react-flow__node-functionNode").first.click()
    expect(page.locator(".react-flow__node-functionNode.selected")).to_have_count(1)
    expect(panel).to_be_hidden()
    show.click()
    expect(panel).to_be_visible()
    assert round(panel.bounding_box()["width"]) == 240

    page.get_by_test_id("right-panel-hide").click()
    expect(panel).to_be_hidden()
    page.reload()
    expect(show).to_be_visible()
    expect(panel).to_be_hidden()


def test_the_left_panel_hides_by_dragging_too(page, server):  # noqa: F811
    open_canvas(page, server)
    toggle = page.get_by_test_id("left-panel-toggle")
    expect(toggle).to_have_text("«")
    page.mouse.move(260, 400)
    page.mouse.down()
    page.mouse.move(40, 400, steps=8)
    page.mouse.up()
    expect(toggle).to_have_text("»")
    toggle.click()
    expect(toggle).to_have_text("«")
