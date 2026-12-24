"""What one run did at each combination (scidb.provenance.run_outcomes): "The
Diff" of the step view. Real runs on uneven data; every count is checked
against the run's own."""

import re

import numpy as np
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import run_outcomes as ro
from scidb.provenance.run_report import run_report
from scidb.provenance.run_summary import run_summaries
from scidb.store.exclusions import exclude_schema, include_schema
from scifor import PathInput


class RoRaw(BaseVariable):
    pass


class RoExtra(BaseVariable):
    pass


class RoOut(BaseVariable):
    pass


class RoMean(BaseVariable):
    pass


def ro_step(signal):
    if np.nanmax(signal) > 100:
        raise ValueError("too big")
    return signal * 2


def ro_two(signal, extra):
    return signal + extra


def ro_mean(signal):
    return 1.0


def ro_load(path):
    return np.loadtxt(path)


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    d = configure_database(tmp_path / "ro.duckdb", ["subject", "trial"])
    yield d
    _scifor.set_schema([])
    d.close()


def _seed(cls=RoRaw, places=(("1", "1"), ("1", "2"), ("1", "3"), ("2", "1"))):
    """Subject 2 has one trial, subject 1 three."""
    for s, t in places:
        cls.save(np.arange(3.0) + int(s) * 10 + int(t), subject=s, trial=t)


def _outcomes(db, fn):
    summary = run_summaries(db._duck, fn.__name__, limit=1)[0]
    out = run_report(db, summary.run_id).to_dict()["outcomes"]
    counts = {t["outcome"]: t["count"] for t in out["tiles"] if t["count"]}
    never = counts.get(ro.EXCLUDED, 0) + max(counts.get(ro.MISSING_DATA, 0) - summary.no_data, 0)
    assert sum(counts.values()) == summary.total + never, (counts, summary.status_line())
    return counts, out["column"]["cells"], out


def _go(fn=ro_step, inputs=None, outputs=(RoOut,), **kw):
    kw = kw or {"subject": [], "trial": []}
    return for_each(fn, inputs or {"signal": RoRaw}, list(outputs), **kw)


def test_new_then_up_to_date_then_the_same_again(db):
    _seed()
    _go()
    counts, cells, out = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 4}
    assert cells["subject=2|trial=1"]["state"] == ro.NEW_RESULT
    assert [t["outcome"] for t in out["tiles"]] == [k.outcome for k in ro.KINDS], "a tile for every outcome, 0 or not"
    _go(skip_computed=True, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.UP_TO_DATE: 4}
    assert cells["subject=1|trial=3"]["state"] == ro.UP_TO_DATE
    _go(skip_computed=False, subject=[], trial=[])
    assert _outcomes(db, ro_step)[0] == {ro.SAME_RESULT: 4}


def test_a_failure_says_whose_it_is(db):
    _seed()
    RoRaw.save(np.array([500.0]), subject="2", trial="2")
    _go()
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 4, ro.USER_CODE: 1}
    assert "too big" in cells["subject=2|trial=2"]["detail"]


def test_an_input_with_no_data_is_named(db):
    _seed()
    _seed(RoExtra, (("1", "1"), ("1", "2")))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra})
    counts, cells, _ = _outcomes(db, ro_two)
    assert counts == {ro.NEW_RESULT: 2, ro.MISSING_DATA: 2}
    assert cells["subject=2|trial=1"]["detail"] == "Missing data: No RoExtra here"


def test_values_the_call_names_count_only_places_that_exist(db):
    """subject 1..2 x trial 1..3 names 6 places; subject 2 has one trial."""
    _seed()
    _seed(RoExtra, (("1", "1"),))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra}, subject=["1", "2"], trial=["1", "2", "3"])
    assert _outcomes(db, ro_two)[0] == {ro.NEW_RESULT: 1, ro.MISSING_DATA: 3}


def test_excluded_is_an_outcome_with_its_reason(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")
    _go()
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 3, ro.EXCLUDED: 1}
    assert cells["subject=2|trial=1"]["detail"] == "Excluded: subject withdrew"


def test_a_selection_is_not_an_exclusion(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")
    _go(locations={"include": [[["subject", "1"], ["trial", "1"]]]}, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 1}
    assert set(cells) == {"subject=1|trial=1"}


def test_an_excluded_trial_of_a_step_per_subject_is_a_mark(db):
    _seed()
    exclude_schema("bad trial", subject="1", trial="2")
    _go(ro_mean, outputs=(RoMean,), subject=[])
    counts, cells, out = _outcomes(db, ro_mean)
    assert counts == {ro.NEW_RESULT: 2}
    assert out["column"]["keys"] == ["subject"]
    assert cells["subject=1"]["note"] == "1 excluded" and "trial=2: bad trial" in cells["subject=1"]["detail"]
    assert cells["subject=2"]["note"] == ""


def test_stopped_at_the_first_error(db):
    _seed()
    RoRaw.save(np.array([500.0]), subject="1", trial="2")
    with pytest.raises(ValueError):
        _go(on_error="stop", subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 1, ro.USER_CODE: 1, ro.NOT_REACHED: 2}
    assert cells["subject=2|trial=1"]["state"] == ro.NOT_REACHED


def test_a_step_that_reads_files(db, tmp_path):
    for s, t in (("1", "1"), ("1", "2"), ("2", "1")):
        (tmp_path / f"s{s}_t{t}.txt").write_text("1 2 3" if (s, t) != ("1", "2") else "not numbers")
    files = lambda: _go(ro_load, {"path": PathInput("s{subject}_t{trial}.txt", name="RO_FILES", root_folder=str(tmp_path))}, (RoRaw,), skip_computed=True, subject=[], trial=[])
    files()
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts[ro.NEW_RESULT] == 2 and cells["subject=1|trial=2"]["state"] == ro.USER_CODE
    (tmp_path / "s1_t2.txt").write_text("4 5 6")
    files()  # one call covers all three files: two up to date, one new
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts == {ro.NEW_RESULT: 1, ro.UP_TO_DATE: 2}
    assert cells["subject=1|trial=2"]["state"] == ro.NEW_RESULT
    assert cells["subject=2|trial=1"]["state"] == ro.UP_TO_DATE


def test_a_step_that_runs_once_over_everything(db):
    _seed()

    def ro_all(signal):
        raise ValueError("no")

    for_each(ro_all, {"signal": RoRaw}, [RoMean])
    assert _outcomes(db, ro_all)[0] == {ro.USER_CODE: 1}, "it has no location, and is still counted"


def test_an_odd_result_is_worked_but_look(db):
    _seed()

    def ro_nan(signal):
        return np.full(3, np.nan) if signal[0] > 20 else signal

    _go(ro_nan)
    counts, cells, _ = _outcomes(db, ro_nan)
    assert counts == {ro.NEW_RESULT: 3, ro.LOOK: 1}
    assert "NaN" in cells["subject=2|trial=1"]["detail"]


def test_a_draft_saves_nothing(db):
    _seed()
    _go(save=False, subject=[], trial=[])
    assert _outcomes(db, ro_step)[0] == {ro.NOT_SAVED: 4}


def test_a_run_from_before_says_not_recorded(db, monkeypatch):
    from scidb.provenance.run_summary import RunRecorder

    _seed()
    monkeypatch.setattr(RunRecorder, "_notes", lambda self, up_to_date: {})
    _go()
    tiles = {t["outcome"]: t for t in _outcomes(db, ro_step)[2]["tiles"]}
    assert not tiles[ro.EXCLUDED]["recorded"] and not tiles[ro.MISSING_DATA]["recorded"]
    assert tiles[ro.NEW_RESULT]["recorded"] and tiles[ro.NEW_RESULT]["count"] == 4


def test_what_an_old_run_did_count_is_shown(db, monkeypatch):
    """User, 2026-12-24: "2 combinations: 1 computed, 1 no data" stood above
    tiles that showed only the computed one (the other tile said "?")."""
    from scidb.provenance.run_summary import RunRecorder

    _seed()
    monkeypatch.setattr(RunRecorder, "_notes", lambda self, up_to_date: {})
    _go()
    summary = run_summaries(db._duck, "ro_step", limit=1)[0]
    # As a run from before stored it: the loop met the place with no data.
    db._duck.con._raw.execute("UPDATE _run_summary SET total = 5, no_data = 1 WHERE run_id = ?", [summary.run_id])
    tiles = {t["outcome"]: t for t in run_report(db, summary.run_id).to_dict()["outcomes"]["tiles"]}
    assert (tiles[ro.MISSING_DATA]["count"], tiles[ro.MISSING_DATA]["recorded"]) == (1, True)
    assert sum(t["count"] or 0 for t in tiles.values() if t["recorded"]) == 5
    assert tiles[ro.UP_TO_DATE]["recorded"], "the run always counted these itself"
    assert not tiles[ro.EXCLUDED]["recorded"], "0 is still unknown for these"


def test_what_a_run_left_out_never_changes_how_a_step_stands(tmp_path, monkeypatch):
    """The rows are one run's history. Read as status, an exclusion lifted
    since would hide the failure under it. So: the same runs, with and without
    those rows, leave every location in the same state."""
    from scidb.provenance import run_summary
    from scidb.provenance.status import location_status

    def states(name):
        _scifor.set_schema([])
        db = configure_database(tmp_path / f"{name}.duckdb", ["subject", "trial"])
        try:
            _seed()
            _seed(RoExtra, (("1", "1"),))
            RoRaw.save(np.array([500.0]), subject="2", trial="2")
            _go()
            exclude_schema("for now", subject="2")
            _go(skip_computed=True, subject=[], trial=[])
            _go(ro_two, {"signal": RoRaw, "extra": RoExtra}, (RoMean,))
            include_schema("back in", subject="2")
            n = db._duck.fetchall("SELECT COUNT(*) FROM _run_outcome")[0][0]
            return n, {
                v: sorted((str(c.location), c.state, re.sub(r"\d\d:\d\d", "", c.detail)) for c in location_status(db, v).locations)
                for v in ("RoOut", "RoMean")
            }
        finally:
            db.close()

    n_with, with_rows = states("with")
    monkeypatch.setattr(run_summary, "record_left_out", lambda *a, **k: 0)
    n_without, without = states("without")
    assert n_with > n_without == 1
    assert any("too big" in detail for _l, _s, detail in with_rows["RoOut"]), with_rows
    assert with_rows == without


def _excluded_two(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")


def test_an_exclusion_applies_to_values_the_call_names(db):
    """Regression (2026-12-23): with every key's values given, exclusions were
    skipped and the excluded subject ran."""
    _excluded_two(db)
    _go(subject=["1", "2"], trial=["1"])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW_RESULT: 1, ro.EXCLUDED: 1}
    assert cells["subject=2|trial=1"]["detail"] == "Excluded: subject withdrew"


def test_excluded_and_missing_count_only_places_that_exist(db):
    """Subject 2 has one trial; the call names three."""
    _excluded_two(db)
    _seed(RoExtra, (("1", "1"),))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra}, subject=["1", "2", "9"], trial=["1", "2", "3", "4"])
    assert _outcomes(db, ro_two)[0] == {ro.NEW_RESULT: 1, ro.MISSING_DATA: 2, ro.EXCLUDED: 1}


def test_an_exclusion_applies_inside_a_tab_scope(db):
    """The scope gives its keys' values, so it looked like the case above."""
    from scidb.store.key_scope import within

    _excluded_two(db)
    with within({"subject": ["1", "2"]}):
        _go(ro_mean, outputs=(RoMean,), subject=[])
    assert _outcomes(db, ro_mean)[0] == {ro.NEW_RESULT: 1, ro.EXCLUDED: 1}


def test_naming_only_an_excluded_place_runs_nothing(db):
    _excluded_two(db)
    _go(subject=["2"], trial=["1"])
    assert not db._duck.fetchall("SELECT 1 FROM _record WHERE type = 'RoOut'")


def test_an_included_place_under_an_exclusion_still_runs(db):
    _seed()
    exclude_schema("bad day", subject="1")
    include_schema("this one is fine", subject="1", trial="2")
    _go(subject=["1"], trial=["1", "2", "3"])
    assert _outcomes(db, ro_step)[0] == {ro.NEW_RESULT: 1, ro.EXCLUDED: 2}


@pytest.mark.parametrize("keys", [{"subject": [], "trial": []}, {"subject": ["1", "2"], "trial": ["1"]}])
def test_an_exclusion_applies_to_files(db, tmp_path, keys):
    """A loader into an empty database: found on disk, or named by the call."""
    for s in ("1", "2"):
        (tmp_path / f"s{s}_t1.txt").write_text("1 2 3")
    exclude_schema("subject withdrew", subject="2")
    _go(ro_load, {"path": PathInput("s{subject}_t{trial}.txt", name="RO_FILES", root_folder=str(tmp_path))}, (RoRaw,), **keys)
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts == {ro.NEW_RESULT: 1, ro.EXCLUDED: 1}
    assert cells["subject=1|trial=1"]["state"] == ro.NEW_RESULT
