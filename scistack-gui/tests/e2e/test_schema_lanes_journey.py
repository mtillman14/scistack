"""Draw lane B beside lane A, save with no question, load data, and the task is
on lane B, in a real browser (.claude/plan-schema-lanes.md). Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_schema_lanes_journey.py
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, api_get, gui_server, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

LANE_A = ["subject", "task", "group", "joint", "movement"]
LANE_B = ["subject", "task", "group", "movement"]

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class Angle(BaseVariable):
        pass


    class Score(BaseVariable):
        pass
    '''
)

# ROM's data names every key; functional_bilateral's has no joint.
SEED = textwrap.dedent(
    '''
    import sys

    sys.path.insert(0, {project!r})
    from scidb import configure_database
    from lane_vars import Angle, Score

    db = configure_database({db!r}, ["subject", "task", "group", "joint", "movement"])
    Angle.save(1.0, subject="S1", task="ROM", group="arm", joint="elbow", movement="flex")
    Score.save(1.0, subject="S1", task="functional_bilateral", group="balance", movement="left")
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("lanes")
    (project / "lane_vars.py").write_text(MODULE)
    db = project / "lanes.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "lane_vars.py")]) as srv:
        yield srv


def _drag(page, canvas, source: str, target: str) -> None:
    """Drag from *source*'s right handle to *target*'s left one."""
    def handle(key, kind):
        box = canvas.locator(".react-flow__node", has_text=key).first.locator(f".react-flow__handle.{kind}").bounding_box()
        return box["x"] + box["width"] / 2, box["y"] + box["height"] / 2

    start, end = handle(source, "source"), handle(target, "target")
    page.mouse.move(*start)
    page.mouse.down()
    page.mouse.move(*end, steps=12)
    page.mouse.up()


def test_a_second_lane_is_drawn_saved_and_filled_from_the_data(page, server):
    open_canvas(page, server, min_nodes=0)
    page.get_by_role("button", name="Schema keys…").click()
    canvas = page.get_by_test_id("schema-canvas")
    movement = canvas.locator(".react-flow__node", has_text="movement")
    movement.first.wait_for(timeout=STEP_TIMEOUT_MS)
    assert movement.count() == 1
    canvas.get_by_test_id("schema-canvas-label-key").select_option(label="task")

    _drag(page, canvas, "group", "movement")
    canvas.get_by_text("no task yet").first.wait_for(timeout=STEP_TIMEOUT_MS)
    assert movement.count() == 2, "the same key, drawn once per lane"
    assert canvas.get_by_text("no task yet").count() == 2
    screenshot(page, server, "lanes-drawn")

    with page.expect_response(lambda r: r.url.endswith("/schema-keys/drawing"), timeout=STEP_TIMEOUT_MS) as saved:
        page.get_by_role("button", name="Save", exact=True).click()
    assert saved.value.json()["ok"] is True, "no task had to be typed"
    lanes = {tuple(o["keys"]): o["scope"] for o in api_get(server, "schema/key-orders")["orders"] if o["scope"]}
    assert lanes == {tuple(LANE_A): {"task": "ROM"}, tuple(LANE_B): {"task": "functional_bilateral"}}

    canvas.get_by_text("task = functional_bilateral").wait_for(timeout=STEP_TIMEOUT_MS)
    canvas.get_by_text("task = ROM").wait_for(timeout=STEP_TIMEOUT_MS)
    screenshot(page, server, "lanes-filled")
    assert canvas.get_by_role("button", name="Save", exact=True).is_disabled(), "read back as saved"
