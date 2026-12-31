"""Schema keys → "Each variable has its own values" → Save, in a real
browser (.claude/plan-ragged-trials-toggle.md). The Data view's counts follow,
and the dialog reads the choice back. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_ragged_shared_journey.py
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, api_post, gui_server, open_canvas, page, screenshot, seed  # noqa: E402,F401 (page is a fixture)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable


    class Mat(BaseVariable):
        pass


    class Emg(BaseVariable):
        pass


    class Scaled(BaseVariable):
        pass


    def scale(x):
        return x * 2
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    sys.path.insert(0, {project!r})
    from scidb import configure_database, for_each
    from scidb.store.key_roles import set_key_roles
    from ragged_steps import Emg, Mat, Scaled, scale

    db = configure_database({db!r}, ["subject", "trial"])
    set_key_roles(db, planning=["subject"], ragged=["trial"])
    for t in "12345":
        Mat.save(1.0, subject="S1", trial=t)
    for t in "12":
        Emg.save(1.0, subject="S1", trial=t)
    for_each(scale, {{"x": Emg}}, [Scaled], subject=[], trial=[])
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("ragged")
    (project / "ragged_steps.py").write_text(MODULE)
    db = project / "ragged.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "ragged_steps.py")]) as srv:
        yield srv


def _footer(server, variable: str) -> str:
    view = api_post(server, "data-view", {"part": "view"})
    return next(c["footer"] for c in view["columns"] if c["variable"] == variable)


def _open_dialog(page):
    page.get_by_role("button", name="Schema keys…").click()
    canvas = page.get_by_test_id("schema-canvas")
    canvas.wait_for(timeout=STEP_TIMEOUT_MS)
    # For the whole project, so no key has to be clicked to see it.
    own = page.get_by_test_id("ragged-own")
    own.wait_for(timeout=STEP_TIMEOUT_MS)
    return canvas, own


def _cells(page, role: str) -> dict:
    cells = page.get_by_test_id(f"role-example-{role}").locator("[data-cell]")
    kinds = [cells.nth(i).get_attribute("data-cell") for i in range(cells.count())]
    return {k: kinds.count(k) for k in ("saved", "missing", "none")}


def test_each_variables_own_values_change_what_is_expected(page, server):
    assert _footer(server, "Scaled") == "2/5"
    open_canvas(page, server, min_nodes=1)
    canvas, own = _open_dialog(page)
    assert page.get_by_test_id("ragged-shared").is_checked()
    # A key's roles, each with the same example data as that role reads it.
    canvas.locator(".react-flow__node", has_text="trial").click()
    page.get_by_test_id("role-example-crossed").wait_for(timeout=STEP_TIMEOUT_MS)
    assert _cells(page, "crossed") == {"saved": 9, "missing": 3, "none": 0}
    assert _cells(page, "planning") == {"saved": 9, "missing": 1, "none": 2}
    assert _cells(page, "ragged") == {"saved": 9, "missing": 0, "none": 3}
    screenshot(page, server, "schema_key_roles")
    own.check()
    with page.expect_response(lambda r: r.url.endswith("/schema-keys/drawing"), timeout=STEP_TIMEOUT_MS) as saved:
        page.get_by_role("button", name="Save", exact=True).click()
    assert saved.value.json()["ok"] is True
    assert _footer(server, "Scaled") == "2/2"
    page.get_by_role("button", name="Close", exact=True).click()

    canvas, own = _open_dialog(page)
    assert own.is_checked(), "the dialog reads the stored choice back"
