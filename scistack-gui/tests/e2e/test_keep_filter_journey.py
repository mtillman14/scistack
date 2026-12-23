"""A step given only the ipsilateral data, set up in the browser: pick
"joint_laterality = Ipsi" under the input, run, read the result; then remove
the filter and run again (docs/claude/derived-key-input-filters.md)."""

from __future__ import annotations

import logging

import gui_e2e as g
from gui_e2e import page  # noqa: F811, F401  (the fixture)

g.require_playwright()

logger = logging.getLogger("gui_e2e")

STEPS = '''
import numpy as np
from scidb import BaseVariable


class KjAngles(BaseVariable):
    pass


class KjSide(BaseVariable):
    pass


class KjAgg(BaseVariable):
    pass


def kj_agg(structs):
    """How many values are not NaN."""
    structs = structs if isinstance(structs, list) else [structs]
    return float(sum(np.isfinite(v).sum() for s in structs for v in s.values()))
'''

# Left, right, left: 3 cycles x 2 joints x 4 samples = 24 values, 12 ipsilateral.
SEED = '''
import numpy as np
from kj_steps import KjAgg, KjAngles, KjSide, kj_agg
from scidb import configure_database, for_each, set_derived_key, set_variable_key, set_where_key

db = configure_database("kj.duckdb", ["subject", "cycle"])
for cycle, side in enumerate("LRL", 1):
    KjAngles.save({"LHIP": np.ones(4), "RHIP": np.ones(4)}, subject="S1", cycle=str(cycle))
    KjSide.save(side, subject="S1", cycle=str(cycle))
set_derived_key("joint_side", {"LHIP": "L", "RHIP": "R"}, db=db)
set_variable_key("KjSide", None, name="side", db=db)
set_where_key("joint_laterality", "joint_side == side", true="Ipsi", false="Contra", db=db)
for_each(kj_agg, {"structs": KjAngles}, [KjAgg], subject=[])
db.close()
print("SEEDED")
'''


def test_a_filter_is_picked_run_and_removed(page, tmp_path_factory):  # noqa: F811
    project = tmp_path_factory.mktemp("keep") / "proj"
    project.mkdir()
    (project / "kj_steps.py").write_text(STEPS)
    (project / "scistack.toml").write_text('modules = ["kj_steps.py"]\n')
    g.seed(project, SEED)

    with g.gui_server(project, [str(project / "kj.duckdb"), "--project", str(project)]) as srv:
        g.open_canvas(page, srv, min_nodes=3)
        # Its name: the middle of the node is its Run button.
        g.click(page, srv, g.node(page, "function", "kj_agg").get_by_text("kj_agg", exact=True), "the step")
        add = page.get_by_label("structs: add a derived-key filter")
        add.wait_for()
        assert add.locator("optgroup").evaluate_all("gs => gs.map(g => g.label)") == [
            "joint_laterality", "joint_side", "side"]
        add.select_option(label="joint_laterality = Ipsi")
        assert add.locator("option").first.inner_text() == "+ Keep only…"
        value = page.get_by_label("structs: joint_laterality", exact=True)
        value.wait_for()
        assert value.input_value() == "Ipsi"
        chip = g.node(page, "function", "kj_agg").get_by_text("joint_laterality = Ipsi")
        chip.first.wait_for()
        g.screenshot(page, srv, "K1-filtered")

        page.get_by_role("button", name="Preview", exact=True).click()
        preview = page.get_by_test_id("data-preview")
        preview.get_by_text("Kept only joint_laterality = Ipsi").wait_for()
        assert preview.get_by_test_id("data-preview-rows").get_by_text("4 NaN").count() == 3
        g.screenshot(page, srv, "K1b-preview")
        preview.get_by_title("Close").click()

        done = g.run(page, srv, "kj_agg")
        assert done["success"], done
        g.wait_canvas_settled(page)

        page.get_by_label("Remove joint_laterality").click()
        removed = g.node(page, "function", "kj_agg").get_by_text("filter removed")
        removed.first.wait_for()  # its results are still the filtered ones
        page.get_by_text("the last run kept only joint_laterality = Ipsi. Run again").wait_for()
        g.screenshot(page, srv, "K1c-removed")
        done = g.run(page, srv, "kj_agg")
        assert done["success"], done
        g.wait_canvas_settled(page)
        removed.first.wait_for(state="detached")
        g.screenshot(page, srv, "K2-rerun")
        assert page.smoke_errors == []
        log = srv["log"].read_text() + (project / "scistack-debug.log").read_text() if (
            project / "scistack-debug.log").exists() else srv["log"].read_text()
    assert "keep joint_laterality = Ipsi (joint_side == side): 3 record(s) x 2 field(s): 3 value(s) kept, 3 blanked" in log
    (saved,) = g.db_values(project, "kj.duckdb", ["subject", "cycle"], ["KjAgg"])["KjAgg"]
    assert saved["value"] == 24.0, "without the filter again: every value"
