"""A step counts only the locations its selection names, and says how many
expected ones it leaves out (.claude/plan-step-counts-its-own-selection.md).

The gait project, 2026-12-21: PLT003 and PLT005 need different ways of cutting
trials into cycles, so two functions save one variable, each set to run one
subject. Each stayed red over the other's trials.
"""

import pandas as pd
import pytest

from scidb import BaseVariable, configure_database, exclude_schema, for_each
from scidb.provenance import status as st
from scidb.provenance.run_summary import run_summaries
from scidb.provenance.state import clear_discovery_cache
from scidb.store import key_scope
from scidb.store.key_roles import set_key_roles
from scifor import PathInput


class SsFilt(BaseVariable):
    pass


class SsSeg(BaseVariable):
    pass


class SsNorm(BaseVariable):
    pass


class SsRaw(BaseVariable):
    pass


def ss_split_a(x):
    return pd.DataFrame({"v": [x, x + 1]})


def ss_split_b(x):
    return pd.DataFrame({"v": [x, x + 1, x + 2]})


def ss_norm(s):
    return 1.0


def ss_load(path):
    return float(open(path).read())


@pytest.fixture
def db(tmp_path):
    """P3 has three trials, P5 two."""
    clear_discovery_cache()
    database = configure_database(tmp_path / "ss.duckdb", ["subject", "task", "trial", "cycle"])
    set_key_roles(database, planning=["subject", "task"], ragged=["trial", "cycle"])
    for s, n in (("P3", 3), ("P5", 2)):
        for t in range(1, n + 1):
            SsFilt.save(float(t), subject=s, task="walk", trial=str(t))
    yield database
    database.close()
    clear_discovery_cache()


def only(*subjects):
    return {"include": [[["subject", s]] for s in subjects], "exclude_levels": {}}


def _split(fn, sel):
    for_each(fn, {"x": SsFilt}, [SsSeg], subject=[], task=[], trial=[], distribute="cycle", locations=sel)


def _status(db, fn, sel=None, out=SsSeg):
    return st.step_status(db, fn, outputs=[out], locations=sel)


def _norm():
    for_each(ss_norm, {"s": SsSeg}, [SsNorm], subject=[], task=[], trial=[], cycle=[])


def _view(db):
    return {
        (x.location["subject"], x.location["trial"]): x.state
        for x in st.location_status(db, SsSeg).locations
    }


def test_two_steps_that_share_one_variable_are_both_done(db, caplog):
    _split(ss_split_a, only("P3"))
    _split(ss_split_b, only("P5"))
    with caplog.at_level("INFO"):
        a, b = _status(db, ss_split_a, only("P3")), _status(db, ss_split_b, only("P5"))
    assert (a.word, a.needs_running, a.not_selected) == (st.SUCCEEDED, False, 2)
    assert (b.word, b.needs_running, b.not_selected) == (st.SUCCEEDED, False, 3)
    assert a.chip() == "◌ 2 not selected"
    assert a.status_line().endswith("6 of 6 up to date · ◌ 2 not selected")
    assert a.to_dict()["not_selected"] == 2
    assert "2 expected location(s) not selected, e.g. subject=P5" in caplog.text
    assert set(_view(db).values()) == {st.PRESENT}
    _norm()
    done = _status(db, ss_norm, out=SsNorm)
    assert (done.present, done.needs_running) == (12, False)


def test_data_nobody_computed_still_shows(db):
    _split(ss_split_a, only("P3"))
    assert not _status(db, ss_split_a, only("P3")).needs_running
    assert _view(db)[("P5", "1")] == _view(db)[("P5", "2")] == st.NOT_RUN
    _norm()
    after = _status(db, ss_norm, out=SsNorm)
    assert after.word == st.NOT_COMPLETE
    assert [r.kind for r in after.reasons] == [st.MISSING_INPUT]


def test_a_selected_location_that_has_not_run_stays_red(db):
    _split(ss_split_a, only("P3"))
    v = _status(db, ss_split_a, only("P3", "P5"))
    assert (v.needs_running, v.not_selected) == (True, 0)
    v = _status(db, ss_split_a, only("P5"))
    assert (v.needs_running, v.present, v.not_selected) == (True, 0, 3)
    assert "not run" in v.chip()  # the more important chip wins
    assert "3 not selected" in v.status_line()


@pytest.mark.parametrize("subject, red", [("P3", True), ("P5", False)])
def test_a_changed_input_matters_only_where_selected(db, subject, red):
    _split(ss_split_a, only("P3", "P5"))
    assert not _status(db, ss_split_a, only("P3")).needs_running
    SsFilt.save(99.0, subject=subject, task="walk", trial="1")
    assert _status(db, ss_split_a, only("P3")).needs_running is red
    _split(ss_split_a, only("P3"))
    assert not _status(db, ss_split_a, only("P3")).needs_running


def test_a_new_trial_of_the_selected_subject_is_asked_for(db):
    _split(ss_split_a, only("P3"))
    SsFilt.save(4.0, subject="P3", task="walk", trial="4")
    assert _status(db, ss_split_a, only("P3")).needs_running


def test_a_new_file_of_a_subject_left_out_is_not_new(db, tmp_path):
    root = tmp_path / "data"
    for name in ("P3/1", "P3/2", "P5/1"):
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / f"{name}.txt").write_text("1.0")
    pi = PathInput("{subject}/{trial}.txt", root_folder=str(root), name="ss_path")
    for_each(ss_load, {"path": pi}, [SsRaw], subject=[], trial=[], locations=only("P3"))
    clear_discovery_cache()

    v = _status(db, ss_load, only("P3"), SsRaw)
    assert (v.new, v.needs_running) == (0, False), v.status_line()
    assert v.not_selected >= 1
    # The same subject's new file, and the same step without a selection.
    (root / "P3" / "5.txt").write_text("1.0")
    clear_discovery_cache()
    assert _status(db, ss_load, only("P3"), SsRaw).needs_running
    assert _status(db, ss_load, None, SsRaw).needs_running


def test_another_tabs_task_is_not_called_not_selected(db):
    for t in ("1", "2"):
        SsFilt.save(1.0, subject="P5", task="stairs", trial=t)
    _split(ss_split_a, only("P3"))
    with key_scope.within({"task": ["walk"]}):
        v = _status(db, ss_split_a, only("P3"))
    assert (v.not_selected, v.needs_running) == (2, False)
    (run,) = run_summaries(db._duck, "ss_split_a")
    assert "not selected" not in st.run_verdict(db, run.run_id).status_line()


def test_an_excluded_location_is_excluded_only(db):
    _split(ss_split_a, only("P3"))
    exclude_schema(subject="P5", trial="1", reason="fell", db=db)
    assert _status(db, ss_split_a, only("P3")).not_selected == 1


def test_no_selection_and_an_empty_one_change_nothing(db):
    _split(ss_split_a, only("P3"))
    plain = _status(db, ss_split_a).to_dict()
    assert plain["not_selected"] == 0 and plain["needs_running"]
    assert _status(db, ss_split_a, {"include": [], "exclude_levels": {}}).to_dict() == plain
    with key_scope.within({"subject": ["P3"]}):
        assert _status(db, ss_split_a).not_selected == 0


# ---------------------------------------------------------------------------
# A step follows what the steps before it leave out (user decision D5,
# 2026-12-26): only where its input has no data. The canvas states the
# selections (canvas_facts "makers"); estimate_vo2max left out minutes 1-5 and
# plot_vo2max called all of them missing.
# ---------------------------------------------------------------------------


class SsMid(BaseVariable):
    pass


class SsOut(BaseVariable):
    pass


def ss_mid(x):
    return x * 2


def ss_out(m):
    return m + 1


NO_P5 = {"include": [], "exclude_levels": {"subject": ["P5"]}}


def _makers(first=None, *, mid=None):
    """SsFilt -> ss_split_a -> SsSeg... stood in by: ss_mid -> SsMid -> ss_out."""
    return {"makers": {
        "SsMid": [{"step": "ss_mid", "locations": first, "inputs": ["SsFilt"]}],
        "SsOut": [{"step": "ss_out", "locations": mid, "inputs": ["SsMid"]}],
    }}


def _crossed_trials(db):
    """A trial one variable has is expected in the others (uneven subjects are
    their own groups). Ragged, a place the step above left out is not expected."""
    set_key_roles(db, planning=["subject", "task"], ragged=["cycle"])


def _mid(sel=None):
    for_each(ss_mid, {"x": SsFilt}, [SsMid], subject=[], task=[], trial=[], locations=sel)


def _out():
    for_each(ss_out, {"m": SsMid}, [SsOut], subject=[], task=[], trial=[])


def _out_status(db, fn=ss_out, out=SsOut):
    return st.step_status(db, fn, [out], fn_registry={fn.__name__: fn}, level=["subject", "task", "trial"])


def _diff(db, fn="ss_out"):
    from scidb.provenance.run_report import run_report

    report = run_report(db, run_summaries(db._duck, fn)[0].run_id)
    outcomes = report.outcomes
    return {t["tile"]: t["count"] for t in outcomes["tiles"] if t["count"]}, outcomes["total"]


def test_what_the_step_before_leaves_out_is_not_selected(db, caplog):
    from scidb import within_canvas_facts

    _crossed_trials(db)
    _mid(NO_P5)
    with within_canvas_facts(_makers(NO_P5)):
        _out()
        v = _out_status(db)
    assert not v.needs_running and (v.present, v.counted, v.not_selected) == (3, 3, 2), v.status_line()
    assert "2 not selected: ss_mid leaves them out" in v.notes
    tiles, total = _diff(db)
    assert tiles == {"new": 3}, "the run's own record says the same"
    assert total["others"] == "2 others weren't part of this run: 2 not selected (left out by ss_mid)"
    # Lifted: no run is needed for the places to be missing again.
    with within_canvas_facts(_makers(None)):
        v = _out_status(db)
    assert v.word == st.NOT_COMPLETE and v.not_selected == 0 and v.state_counts["missing_input"] == 2


def test_two_steps_back_counts_too(db):
    from scidb import within_canvas_facts

    class SsLast(BaseVariable):
        pass

    def ss_last(m):
        return m

    _crossed_trials(db)
    _mid(NO_P5)
    with within_canvas_facts(_makers(NO_P5)):
        _out()
        for_each(ss_last, {"m": SsOut}, [SsLast], subject=[], task=[], trial=[])
        v = _out_status(db, ss_last, SsLast)
    assert not v.needs_running and v.not_selected == 2, v.status_line()
    assert v.notes == ["2 not selected: ss_mid leaves them out"]


def test_where_the_input_has_data_the_step_still_runs(db):
    """The guard on D5: P5 was computed before the step above left it out."""
    from scidb import within_canvas_facts

    _crossed_trials(db)
    _mid()
    with within_canvas_facts(_makers(NO_P5)):
        v = _out_status(db)
        assert v.not_selected == 0 and v.counted == 5, v.status_line()
        _out()
        v = _out_status(db)
    assert v.present == 5 and not v.needs_running
    assert _diff(db)[0] == {"new": 5}


def test_left_out_only_when_every_maker_leaves_it_out():
    from scidb import within_canvas_facts
    from scidb.provenance.left_out import left_out_by

    p5, p3 = {"subject": "P5", "trial": "1"}, {"subject": "P3", "trial": "1"}
    two = {"makers": {"V": [
        {"step": "a", "locations": only("P3"), "inputs": []},
        {"step": "b", "locations": only("P5"), "inputs": []},
    ]}}
    with within_canvas_facts(two):
        assert left_out_by("V", p3) == left_out_by("V", p5) == ()
        assert left_out_by("V", {"subject": "P9"}) == ("a", "b")
    two["makers"]["V"].pop()
    with within_canvas_facts(two):
        assert left_out_by("V", p5) == ("a",) and left_out_by("V", p3) == ()
        assert left_out_by("Other", p5) == ()
    assert left_out_by("V", p5) == (), "a script states nothing"
