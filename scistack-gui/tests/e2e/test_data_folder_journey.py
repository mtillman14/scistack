"""Choosing a data folder in the PathInput panel, in a real browser.

Two PathInputs declared in another system's folder: choosing this computer's
folder for one lists the other, moves both, and leaves no folder in the
project's files. Opt-in: see gui_e2e.py.
"""

from __future__ import annotations

import os

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

import gui_e2e as g  # noqa: E402
from gui_e2e import page  # noqa: E402,F401 (fixture)

SEED = '''
from scidb import configure_database
configure_database({db!r}, ["subject"]).close()
print("SEEDED")
'''


@pytest.fixture
def opened(tmp_path):
    project, data = tmp_path / "study", tmp_path / "mac_copy"
    project.mkdir()
    data.mkdir()
    machine = tmp_path / "machine.toml"
    entities = project / "entities.toml"
    entities.write_text(
        "variables = []\n\n[parameters]\n\n[path_inputs]\n"
        "RAW_A = { template = '{subject}/a.csv', root_folder = 'Q:\\lab\\raw' }\n"
        "RAW_B = { template = '{subject}/b.csv', root_folder = 'Q:\\lab\\raw' }\n"
    )
    (project / "scistack.toml").write_text('entities_file = "entities.toml"\n')
    db = project / "study.duckdb"
    g.seed(project, SEED.format(db=str(db)))
    before = os.environ.get("SCISTACK_MACHINE_FILE")
    os.environ["SCISTACK_MACHINE_FILE"] = str(machine)  # the server inherits it
    try:
        with g.gui_server(project, [str(db), "--project-root", str(project)]) as srv:
            yield srv, entities, machine, data
    finally:
        if before is None:
            del os.environ["SCISTACK_MACHINE_FILE"]
        else:
            os.environ["SCISTACK_MACHINE_FILE"] = before


def test_choosing_a_folder_moves_the_path_inputs_sharing_it(page, opened):  # noqa: F811
    srv, entities, machine, data = opened
    g.open_canvas(page, srv, min_nodes=0)
    g.place_from_palette(page, srv, "pathInput", "RAW_A", 0.4, 0.4)
    g.canvas_node(page, "pathInputNode", "RAW_A").click(position={"x": 6, "y": 6})

    section = page.get_by_test_id("path-input-data-folder")
    section.wait_for()
    assert "Q:\\lab\\raw" in section.inner_text()
    section.get_by_role("button", name="Choose folder…").click()
    asked = page.get_by_test_id("app-dialog-input")
    asked.fill(str(data))
    page.get_by_test_id("app-dialog-ok").click()

    confirm = page.get_by_test_id("path-input-folder-confirm")
    confirm.wait_for()
    assert "Also moves: RAW_B" in confirm.inner_text()
    g.screenshot(page, srv, "data_folder_confirm")
    # A canvas refresh meanwhile must not take the question away.
    with page.expect_response(lambda r: "/api/pipeline" in r.url):
        page.evaluate("fetch('/api/refresh', {method: 'POST'})")
    g.wait_canvas_settled(page)
    assert confirm.is_visible()
    confirm.get_by_role("button", name="Save").click()

    page.get_by_test_id("path-input-folder").get_by_text(str(data)).wait_for()
    g.screenshot(page, srv, "data_folder_saved")
    text = entities.read_text()
    assert "Q:" not in text and str(data) not in text
    assert text.count('root_folder = "{') == 2
    assert str(data) in machine.read_text()
    assert page.smoke_errors == [], page.smoke_errors
