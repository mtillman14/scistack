"""A step fed by a Parameter with no value says so in the Step view, before a
Run and after a refused one, in a real browser. Run only this one:

    cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_cannot_run_journey.py
"""

from __future__ import annotations

import textwrap

import pytest

from gui_e2e import require_playwright  # noqa: E402

require_playwright()

from gui_e2e import STEP_TIMEOUT_MS, gui_server, open_canvas, page, run, screenshot, seed  # noqa: E402,F401 (page is a fixture)

MODULE = textwrap.dedent(
    '''
    from scidb import BaseVariable, Parameter


    class Raw(BaseVariable):
        pass


    class Sheet(BaseVariable):
        pass


    sheet_name = Parameter()


    def read_sheet(signal, sheet):
        return signal
    '''
)

SEED = textwrap.dedent(
    '''
    import sys

    sys.path.insert(0, {project!r})
    from scidb import configure_database
    from sheet_steps import Raw

    db = configure_database({db!r}, ["subject"])
    Raw.save(1.0, subject="S1")
    db.close()
    print("SEEDED")
    '''
)


@pytest.fixture(scope="module")
def server(tmp_path_factory):
    project = tmp_path_factory.mktemp("cannot_run")
    (project / "sheet_steps.py").write_text(MODULE)
    db = project / "sheets.duckdb"
    seed(project, SEED.format(project=str(project), db=str(db)))
    with gui_server(project, [str(db), "--module", str(project / "sheet_steps.py")]) as srv:
        yield srv


def _put(page, server, path: str, body: dict) -> None:
    r = page.request.put(server["url"] + "api/" + path, data=body)
    assert r.ok, r.text()


def test_the_step_view_says_why_a_refused_step_cannot_run(page, server):
    for i, (nid, kind, label) in enumerate([
        ("v_raw", "variableNode", "Raw"), ("fn__read", "functionNode", "read_sheet"), ("v_out", "variableNode", "Sheet"),
    ]):
        _put(page, server, f"layout/{nid}", {"x": 260 * i, "y": 0, "node_type": kind, "label": label})
    _put(page, server, "edges/e1", {"source": "v_raw", "target": "fn__read", "target_handle": "in__signal"})
    _put(page, server, "edges/e2", {"source": "param__sheet_name", "target": "fn__read", "target_handle": "in__sheet"})
    _put(page, server, "edges/e3", {"source": "fn__read", "target": "v_out"})

    open_canvas(page, server)
    assert run(page, server, "read_sheet")["success"] is False
    view = page.get_by_test_id("step-view")
    view.wait_for(timeout=STEP_TIMEOUT_MS)
    refused = view.get_by_test_id("step-no-run")
    refused.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "'sheet_name' has no value yet" in refused.inner_text(), "the refused run"
    now = view.get_by_test_id("step-cannot-run")
    now.wait_for(timeout=STEP_TIMEOUT_MS)
    assert "'sheet_name' has no value yet" in now.inner_text(), "and how the step stands now"
    screenshot(page, server, "cannot-run")
