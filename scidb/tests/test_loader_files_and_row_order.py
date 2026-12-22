"""A loader's files after its wiring changed, and rows numbered by position.

Both from the gait project, 2026-12-21. ``loadGaitRiteOneFile`` reads a gait
file and a config file. It was run three ways; the results of two were deleted.
The canvas said "+2 new" for files that were loaded, because it still checked
the deleted runs, and checked their config files at that. Before that, the
loader had numbered the trials by row order: the file has no trial 4, so trials
5-11 were saved as 4-10 and nothing said so.
"""

import pandas as pd
import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.model.input_spec import find_pathinput
from scidb.provenance import status as st
from scidb.provenance.run_report import PROBLEM, run_report
from scidb.provenance.run_summary import run_summaries
from scidb.provenance.state import clear_discovery_cache
from scidb.store.key_roles import set_key_roles
from scidb.store.variant_delete import delete_variant
from scifor import Fixed, PathInput


class RoGait(BaseVariable):
    pass


class RoSteps(BaseVariable):
    pass


def ro_load(gait, config, key=""):
    trials = [int(t) for t in open(gait).read().split()]
    table = pd.DataFrame({"steps": [t * 10.0 for t in trials]})
    if key:
        table[key] = trials
    return table


def ro_split(x):
    return pd.DataFrame({"steps": [1.0, 2.0]})


@pytest.fixture
def db(tmp_path):
    clear_discovery_cache()
    database = configure_database(tmp_path / "ro.duckdb", ["subject", "task", "trial", "cycle"])
    set_key_roles(database, planning=["subject", "task"], ragged=["trial", "cycle"])
    yield database
    database.close()
    clear_discovery_cache()


@pytest.fixture
def root(tmp_path):
    """Gait files for S1 and S2; S3 has only a config file. No trial 3."""
    for s in ("S1", "S2"):
        (tmp_path / "data" / s / "walk").mkdir(parents=True)
        (tmp_path / "data" / s / "walk" / "gait.txt").write_text("1 2 4")
    (tmp_path / "configs").mkdir()
    for s in ("S1", "S2", "S3"):
        (tmp_path / "configs" / f"config_{s}.json").write_text("{}")
    return tmp_path


def _inputs(root, config_first=False, **more):
    gait = PathInput("{subject}/{task}/gait.txt", root_folder=str(root / "data"), name="ro_gait")
    config = PathInput("config_{subject}.json", root_folder=str(root / "configs"), name="ro_config")
    pair = {"config": config, "gait": gait} if config_first else {"gait": gait, "config": config}
    return {**pair, **more}


def _load(inputs, **kw):
    clear_discovery_cache()
    for_each(ro_load, inputs, [RoGait], subject=[], task=[], **kw)
    clear_discovery_cache()


def _sites(db):
    from scidb.provenance import query as pq

    return {pq.config_call_id("ro_load", c) for c in pq.function_variant_configs(db._duck, "ro_load")}


def _delete_all(db):
    rids = [r for (r,) in db._duck.fetchall('SELECT record_id FROM "RoGait_data"')]
    delete_variant(db, [{"variable": "RoGait", "record_ids": rids}], "erroneous run")
    clear_discovery_cache()


def _trials(db):
    return {
        t for (t,) in db._duck.fetchall(
            'SELECT DISTINCT s.trial FROM "RoGait_data" d JOIN _record r USING (record_id) '
            "JOIN _schema s USING (schema_id)"
        )
    }


# --- which files count ------------------------------------------------------


@pytest.mark.parametrize("config_first", [False, True])
def test_a_deleted_wiring_does_not_make_loaded_files_new(db, root, config_first):
    _load(_inputs(root, config_first), distribute="trial")
    _delete_all(db)
    _load(_inputs(root, config_first, key="trial"))
    sites = _sites(db)
    assert len(sites) == 2

    for asked in (sites, None):  # the node's own call sites; the whole function
        v = st.step_status(db, "ro_load", outputs=[RoGait], call_id=asked)
        assert v.new == 0, (asked, v.status_line())
        assert not v.needs_running, v.status_line()


def test_a_really_new_file_is_still_reported(db, root):
    _load(_inputs(root), distribute="trial")
    _delete_all(db)
    _load(_inputs(root, key="trial"))
    (root / "data" / "S3" / "walk").mkdir(parents=True)
    (root / "data" / "S3" / "walk" / "gait.txt").write_text("1")
    clear_discovery_cache()
    v = st.step_status(db, "ro_load", outputs=[RoGait], call_id=_sites(db))
    assert v.new == 1, v.status_line()


def test_every_result_deleted_leaves_the_files_to_load(db, root):
    _load(_inputs(root, key="trial"))
    _delete_all(db)
    v = st.step_status(db, "ro_load", outputs=[RoGait], call_id=_sites(db))
    assert v.needs_running, v.status_line()


@pytest.mark.parametrize("config_first", [False, True])
def test_the_most_specific_file_says_where_to_run(db, root, config_first):
    """S3 has a config file and no data: it is not a location to load."""
    inputs = _inputs(root, config_first)
    assert find_pathinput(inputs).name == "ro_gait"
    assert find_pathinput({**inputs, "gait": Fixed(inputs["gait"], task="walk")}).name == "ro_gait"
    _load({**inputs, "key": "trial"})
    (run,) = run_summaries(db._duck, "ro_load")
    assert (run.total, run.failed) == (2, 0)


def test_a_tie_keeps_the_first(root):
    a = PathInput("{subject}.a", root_folder=str(root), name="ro_a")
    b = PathInput("{subject}.b", root_folder=str(root), name="ro_b")
    assert find_pathinput({"x": b, "y": a}).name == "ro_b"


# --- numbered by row order --------------------------------------------------

BY_ROW = "trial was numbered 1, 2, 3... by row order"


def _said(db, fn, output):
    (run, *_older) = run_summaries(db._duck, fn)
    report = run_report(db, run.run_id)
    problems = [a.text for a in report.attention if a.severity == PROBLEM]
    return problems, st.step_status(db, fn, outputs=[output]).notes


def test_a_loader_numbering_by_row_order_says_so(db, root, caplog):
    with caplog.at_level("WARNING"):
        _load(_inputs(root), distribute="trial")
    assert _trials(db) == {"1", "2", "3"}  # the file says 1, 2, 4
    assert caplog.text.count(BY_ROW) == 1
    problems, notes = _said(db, "ro_load", RoGait)
    assert [p for p in problems if BY_ROW in p], problems
    assert [n for n in notes if BY_ROW in n], notes


def test_the_files_own_numbers_are_not_warned_about(db, root, caplog):
    _load(_inputs(root), distribute="trial")
    _delete_all(db)
    caplog.clear()
    with caplog.at_level("WARNING"):
        _load(_inputs(root, key="trial"))
    assert _trials(db) == {"1", "2", "4"}
    assert BY_ROW not in caplog.text
    problems, notes = _said(db, "ro_load", RoGait)
    assert not [t for t in problems + notes if BY_ROW in t]


def test_splitting_saved_data_is_not_warned_about(db, root, caplog):
    _load(_inputs(root, key="trial"))
    with caplog.at_level("WARNING"):
        for_each(ro_split, {"x": RoGait}, [RoSteps], subject=[], task=[], trial=[], distribute="cycle")
    assert "by row order" not in caplog.text
    problems, notes = _said(db, "ro_split", RoSteps)
    assert not [t for t in problems + notes if "by row order" in t]
