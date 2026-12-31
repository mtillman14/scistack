"""Mixed results at one trial, in the browser: chip, clean-up, chip gone.

A split re-run by another function returned fewer cycles, so the first one's
stay beside them and the next step reads both (``scidb.provenance.mixed``,
``.claude/plan-mixed-cycles-warning.md``).
"""

from __future__ import annotations

import logging

import gui_e2e as g
from gui_e2e import page  # noqa: F811, F401  (the fixture)

g.require_playwright()

logger = logging.getLogger("gui_e2e")

STEPS = '''
from scidb import BaseVariable


class MjRaw(BaseVariable):
    pass


class MjSeg(BaseVariable):
    pass


def mj_old(x):
    return [x + 1, x + 2, x + 3]


def mj_new(x):
    return [x + 10, x + 20]
'''

SEED = '''
from mj_steps import MjRaw, MjSeg, mj_new, mj_old
from scidb import configure_database, for_each

db = configure_database("mj.duckdb", ["subject", "trial", "cycle"])
for trial in ("1", "2"):
    MjRaw.save(0.0, subject="S1", trial=trial)
for_each(mj_old, {"x": MjRaw}, [MjSeg], subject=[], trial=[], distribute="cycle")
for_each(mj_new, {"x": MjRaw}, [MjSeg], subject=[], trial=["1"], distribute="cycle")
db.close()
print("SEEDED")
'''


def test_the_chip_leads_to_the_leftovers_and_goes_with_them(page, tmp_path_factory):  # noqa: F811
    project = tmp_path_factory.mktemp("mixed") / "proj"
    project.mkdir()
    (project / "mj_steps.py").write_text(STEPS)
    (project / "scistack.toml").write_text('modules = ["mj_steps.py"]\n')
    g.seed(project, SEED)

    with g.gui_server(project, [str(project / "mj.duckdb"), "--project", str(project)]) as srv:
        g.open_canvas(page, srv, min_nodes=4)
        chips = page.get_by_test_id("mixed-chip")
        chips.first.wait_for()
        assert chips.all_inner_texts() == ["⚠ 1 trial mixed"] * 2  # both functions' nodes
        assert "The next step reads all of them." in (chips.first.get_attribute("title") or "")
        g.screenshot(page, srv, "M1-chips")

        chips.first.click()
        line = page.get_by_test_id("step-now").get_by_test_id("mixed-line")
        line.wait_for()
        assert page.get_by_test_id("data-view").count() == 0, "a chip is about its step"
        assert "mj_new (cycle 1-2) and mj_old (cycle 1-3)" in line.inner_text()
        line.get_by_role("button", name="Delete leftovers…").click()
        page.get_by_text("Delete MjSeg left over at 1 place(s), keeping the newest save (mj_new): 3 record(s)").wait_for()
        g.screenshot(page, srv, "M2-plan")
        page.get_by_test_id("app-dialog-ok").click()
        page.get_by_text("Why is this data being deleted?").wait_for()
        page.get_by_test_id("app-dialog-ok").click()

        line.wait_for(state="detached")
        chips.first.wait_for(state="detached")
        g.screenshot(page, srv, "M3-clean")
        assert page.smoke_errors == []
