"""A run replaces older results only inside the key scope it ran in.

``.claude/plan-submodule-step-keys-per-tab.md`` stage 1. Two tabs share a step:
6MWT runs it per cycle, STS per trial. Until 2026-12-23 the STS run marked every
6MWT result out of date (nothing loaded there), and 6MWT's own default level
became STS's.
"""

from __future__ import annotations

import numpy as np
import pytest
import scidb
from scidb import BaseVariable, configure_database, for_each
from scidb.model.exceptions import NotFoundError
from scidb.provenance import query as pq
from scidb.provenance.status import step_status

KEYS = ["subject", "task", "trial", "cycle"]


class RsRaw(BaseVariable):
    pass


class RsNorm(BaseVariable):
    pass


class RsMean(BaseVariable):
    pass


def rs_norm(raw):
    return float(np.sum(raw))


def rs_mean(norm):
    return float(np.mean(norm))


@pytest.fixture
def db(tmp_path):
    """Uneven on purpose: subject 02 has one 6MWT cycle fewer."""
    database = configure_database(tmp_path / "t.duckdb", KEYS)
    for subject, cycles in (("01", "123"), ("02", "12")):
        for cycle in cycles:
            RsRaw.save(1.0, subject=subject, task="6MWT", trial="1", cycle=cycle)
        RsRaw.save(3.0, subject=subject, task="STS", trial="1")
    yield database
    database.close()


def run(fn, inputs, output, keys, task=None):
    scope = {"task": task} if task else None
    with scidb.within_key_scope(scope):
        for_each(fn, inputs, [output], **{k: [] for k in keys})


PER_CYCLE = KEYS
PER_TRIAL = KEYS[:3]


def n(variable, **where):
    try:
        found = variable.load(**where)
    except NotFoundError:
        return 0
    return len(found) if isinstance(found, list) else 1


def latest(db, variable, task):
    """How many of the variable's records at *task* the display calls latest."""
    rows = db._duck.fetchall(
        "SELECT r.record_id FROM _record r JOIN _schema s USING (schema_id) "
        "WHERE r.type = ? AND s.task = ?", [variable.__name__, task])
    ids = [r[0] for r in rows]
    flags = pq.variant_identity_batch(db._duck, ids)
    return sum(bool(flags[i]["is_latest"]) for i in ids)


def two_tabs(db):
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "STS")


def test_one_tabs_run_leaves_the_other_tabs_results_current(db):
    two_tabs(db)
    assert (n(RsNorm, task="6MWT"), n(RsNorm, task="STS")) == (5, 2)
    assert (latest(db, RsNorm, "6MWT"), latest(db, RsNorm, "STS")) == (5, 2)


def test_each_tab_keeps_its_own_default_level_and_status(db):
    two_tabs(db)
    for task, level in (("6MWT", PER_CYCLE), ("STS", PER_TRIAL)):
        assert pq.recorded_schema_keys(db._duck, "rs_norm", KEYS, within={"task": task}) == level
        with scidb.within_key_scope({"task": task}):
            verdict = step_status(db, rs_norm, outputs=["RsNorm"])
        assert not verdict.needs_running, (task, verdict)


def test_a_tab_that_never_ran_it_has_no_recorded_level(db):
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    assert pq.recorded_schema_keys(db._duck, "rs_norm", KEYS, within={"task": "STS"}) is None


def test_the_same_tab_run_at_another_level_still_replaces(db):
    two_tabs(db)
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "6MWT")
    assert latest(db, RsNorm, "6MWT") == 2, "the per-cycle results are out of date"
    assert n(RsNorm, task="6MWT") == 2
    assert n(RsNorm, task="STS") == 2


def test_a_run_in_no_scope_replaces_everywhere(db):
    two_tabs(db)
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL)
    assert (n(RsNorm, task="6MWT"), n(RsNorm, task="STS")) == (2, 2)
    assert latest(db, RsNorm, "6MWT") == 2


def test_results_made_in_no_scope_are_replaced_only_where_a_tab_ran(db):
    """An existing database: its runs have no recorded scope."""
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE)
    before = n(RsNorm, task="6MWT")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "STS")
    assert (before, n(RsNorm, task="6MWT")) == (5, 5)


def test_a_leftover_location_of_the_same_tab_is_still_out_of_date(db):
    """The 2026-09-14 case the global rule exists for: the newer run never wrote
    the location, and the old result there must not read as current."""
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    with scidb.within_key_scope({"task": "6MWT"}):
        for_each(rs_norm, {"raw": RsRaw}, [RsNorm], subject=["01"], task=[], trial=[])
    assert n(RsNorm, task="6MWT", subject="02") == 0


def test_a_summary_of_one_tab_survives_the_other_tabs_run(db):
    """The step below, saved per subject: it names no task, but every record it
    is made of is a 6MWT one."""
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    run(rs_mean, {"norm": RsNorm}, RsMean, ["subject"], "6MWT")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "STS")
    ids = [r[0] for r in db._duck.fetchall("SELECT record_id FROM _record WHERE type = 'RsMean'")]
    flags = pq.variant_identity_batch(db._duck, ids)
    assert [flags[i]["is_latest"] for i in ids] == [True, True]
    # Its own tab re-run at another level does make it out of date.
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "6MWT")
    flags = pq.variant_identity_batch(db._duck, ids)
    assert [flags[i]["is_latest"] for i in ids] == [False, False]


def test_the_scope_is_recorded_and_follows_a_key_rename(db):
    from scidb.provenance.save import rename_run_scope_keys

    two_tabs(db)
    rows = db._duck.fetchall('SELECT "key", "values" FROM _run_scope ORDER BY "values"')
    assert rows == [("task", ["6MWT"]), ("task", ["STS"])]
    rename_run_scope_keys(db._duck, {"task": "activity"})
    rows = db._duck.fetchall("""SELECT "values" FROM _run_scope WHERE "key" = 'activity' ORDER BY 1""")
    assert rows == [(["6MWT"],), (["STS"],)]


# What the log says about it (2026-12-24: an STS run that lost its Within
# replaced 14 6MWT results, and no line said which run, why or where).


def replaced_lines(caplog):
    out = [(r.levelname, r.getMessage()) for r in caplog.records if "[replaced]" in r.getMessage()]
    caplog.clear()
    return out


def test_a_run_with_no_within_that_replaces_a_tabs_results_warns(db, caplog):
    caplog.set_level("INFO")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    assert "within task = 6MWT" in caplog.text
    assert replaced_lines(caplog) == []
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL)
    assert "recorded with no Within: it replaces older results everywhere" in caplog.text
    [(level, line)] = replaced_lines(caplog)
    run_id = db._duck.fetchall("SELECT run_id FROM _run ORDER BY timestamp DESC LIMIT 1")[0][0]
    assert level.startswith("WARN")
    for part in ("replaced results saved within task=6MWT", "5 RsNorm result(s) at 5 place(s)", "rs_norm",
                 "level=cycle/subject/task/trial", "level=subject/task/trial", run_id):
        assert part in line


def test_a_tabs_own_change_of_keys_is_information_and_said_once(db, caplog):
    caplog.set_level("INFO")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "STS")
    assert replaced_lines(caplog) == []  # another tab: nothing replaced
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "6MWT")
    [(level, line)] = replaced_lines(caplog)
    assert level == "INFO" and "5 RsNorm result(s)" in line and "within task=6MWT" in line
    with scidb.within_key_scope({"task": "6MWT"}):  # the same way again
        for_each(rs_norm, {"raw": RsRaw}, [RsNorm], subject=[], task=[], trial=[], skip_computed=False)
    assert replaced_lines(caplog) == []


def test_switching_the_keys_back_is_reported_too(db, caplog):
    caplog.set_level("INFO")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL, "6MWT")
    caplog.clear()
    with scidb.within_key_scope({"task": "6MWT"}):
        for_each(rs_norm, {"raw": RsRaw}, [RsNorm], **{k: [] for k in PER_CYCLE}, skip_computed=False)
    [(_, line)] = replaced_lines(caplog)
    assert "2 RsNorm result(s) at 2 place(s)" in line


def test_a_load_says_which_run_replaced_what_it_leaves_out(db, caplog):
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE)
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL)
    caplog.set_level("INFO")
    caplog.clear()
    n(RsNorm)
    assert "left out 7 replaced result(s): 7 the function since ran with other run options" in caplog.text
    assert "7 RsNorm result(s) at 7 place(s), saved by rs_norm" in caplog.text  # both tasks: no Within
    assert "with no Within, so it reaches every place" in caplog.text


# -- each tab reads only its own records (plan-per-tab-step-settings, stage 2) --


def test_an_inputs_level_is_read_inside_the_scope(db):
    def level(**scope):
        return pq.variable_schema_keys(db._duck, ["RsRaw"], KEYS, within=scope)["RsRaw"]

    assert level(task="6MWT") == PER_CYCLE
    assert level(task="STS") == PER_TRIAL
    assert level() == PER_CYCLE, "no Within: every record counts"
    with scidb.within_key_scope({"task": "STS"}):
        assert pq.variable_schema_keys(db._duck, ["RsRaw"], KEYS)["RsRaw"] == PER_TRIAL


def test_deleted_records_give_no_level(db):
    from scidb.store.clear_data import clear_data

    clear_data(db, "test")
    RsRaw.save(1.0, subject="01", task="6MWT", trial="1", cycle="1")
    assert pq.variable_schema_keys(db._duck, ["RsRaw"], KEYS, within={"task": "STS"}) == {}
    assert pq.variable_schema_keys(db._duck, ["RsRaw"], KEYS)["RsRaw"] == PER_CYCLE


def test_another_tabs_finer_records_are_not_missing_here(db):
    """The STS step showed 6MWT's cycles as places it had not saved at."""
    two_tabs(db)
    with scidb.within_key_scope({"task": "STS"}):
        verdict = step_status(db, rs_norm, outputs=["RsNorm"])
    assert verdict.outputs[0].saved_keys == PER_TRIAL
    assert (verdict.word, verdict.counted) == ("succeeded", 2), verdict


def test_a_step_run_only_on_another_tab_needs_running_here(db):
    """preprocess_emg was green on 5x STS, where nothing in it had run."""
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE, "6MWT")
    with scidb.within_key_scope({"task": "ROM"}):  # a tab with no data yet
        verdict = step_status(db, rs_norm, outputs=["RsNorm"])
    assert verdict.counted == 0 and verdict.reasons[0].kind == "not_run"
    assert verdict.needs_running


@pytest.mark.parametrize("state, owed, needs", [
    (None, 0, True), (None, 2, False), ("excluded", 0, False),
])
def test_nothing_to_count_needs_running_unless_left_out_on_purpose(state, owed, needs):
    from scidb.provenance.status import LocationStatus, VariableStatus, verdict_of

    out = VariableStatus(variable="V", function_name="f", keys=["subject"], nothing_owed=owed)
    if state:
        out.locations.append(LocationStatus(location={"subject": "01"}, state=state))
    assert verdict_of("f", [out], ever_ran=True).needs_running is needs
    assert verdict_of("f", [out], ever_ran=False).needs_running


# -- two tasks in plain code (docs: "One analysis on two tasks") ----------------


def test_two_tasks_each_inside_its_own_within_keep_both(db, caplog):
    caplog.set_level("INFO")
    with scidb.within_key_scope({"task": ["6MWT"]}):
        for_each(rs_norm, {"raw": RsRaw}, [RsNorm], **{k: [] for k in PER_CYCLE})
    with scidb.within_key_scope({"task": ["STS"]}):
        for_each(rs_norm, {"raw": RsRaw}, [RsNorm], **{k: [] for k in PER_TRIAL})
    assert replaced_lines(caplog) == []
    assert (n(RsNorm, task="6MWT"), n(RsNorm, task="STS")) == (5, 2)


def test_naming_the_task_without_a_within_warns_that_the_other_task_is_replaced(db, caplog):
    caplog.set_level("INFO")
    for_each(rs_norm, {"raw": RsRaw}, [RsNorm], subject=[], task=["6MWT"], trial=[], cycle=[])
    caplog.clear()
    for_each(rs_norm, {"raw": RsRaw}, [RsNorm], subject=[], task=["STS"], trial=[])
    warned = [line for level, line in replaced_lines(caplog) if level.startswith("WARN")]
    assert len(warned) == 1
    assert "saved only at task = STS" in warned[0] and "results at task = 6MWT" in warned[0]
    assert "within_key_scope({'task': ['STS']})" in warned[0]
    assert n(RsNorm, task="6MWT") == 0, "what the warning says"


def test_a_run_over_every_value_does_not_warn(db, caplog):
    caplog.set_level("INFO")
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_CYCLE)
    caplog.clear()
    run(rs_norm, {"raw": RsRaw}, RsNorm, PER_TRIAL)
    assert [level for level, _ in replaced_lines(caplog)] == ["INFO"]
