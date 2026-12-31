"""Schema keys → trial → Ragged → Save, in a real browser. The roles are drawn
with an example, the Data view's counts follow, and the dialog reads the role
back. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_key_roles_journey.py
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
    set_key_roles(db, planning=["subject"])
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


def _open_trial(page):
    page.get_by_role("button", name="Schema keys…").click()
    canvas = page.get_by_test_id("schema-canvas")
    canvas.wait_for(timeout=STEP_TIMEOUT_MS)
    canvas.locator(".react-flow__node", has_text="trial").click()
    page.get_by_test_id("role-example-crossed").wait_for(timeout=STEP_TIMEOUT_MS)
    return canvas.get_by_role("radio", name="Ragged")


def _cells(page, role: str) -> dict:
    cells = page.get_by_test_id(f"role-example-{role}").locator("[data-cell]")
    kinds = [cells.nth(i).get_attribute("data-cell") for i in range(cells.count())]
    return {k: kinds.count(k) for k in ("saved", "missing", "none")}


def test_a_ragged_key_expects_each_variables_own_values(page, server):
    assert _footer(server, "Scaled") == "2/5", "crossed: Mat's trials 3-5 are missing from Emg"
    open_canvas(page, server, min_nodes=1)
    ragged = _open_trial(page)
    assert not ragged.is_checked()
    # Each role has the same example data as that role reads it.
    assert _cells(page, "crossed") == {"saved": 9, "missing": 3, "none": 0}
    assert _cells(page, "planning") == {"saved": 9, "missing": 1, "none": 2}
    assert _cells(page, "ragged") == {"saved": 9, "missing": 0, "none": 3}
    screenshot(page, server, "schema_key_roles")
    ragged.check()
    with page.expect_response(lambda r: r.url.endswith("/schema-keys/drawing"), timeout=STEP_TIMEOUT_MS) as saved:
        page.get_by_role("button", name="Save", exact=True).click()
    assert saved.value.json()["ok"] is True
    assert _footer(server, "Scaled") == "2/2"
    page.get_by_role("button", name="Close", exact=True).click()

    assert _open_trial(page).is_checked(), "the dialog reads the stored role back"
