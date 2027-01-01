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
from scidb.store.key_roles import CROSSED, RAGGED, set_key_role, set_key_roles
from scifor import PathInput


SKIPPED, SAME, DIFFER = "matches/skipped", "matches/same", "matches/differ"
USER_CODE = "error/user_code"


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
    # Subjects have their own number of trials, so a trial no subject saved is
    # not expected. `crossed` tests the other designation.
    set_key_role(d, "trial", RAGGED)
    yield d
    _scifor.set_schema([])
    d.close()


def _seed(cls=RoRaw, places=(("1", "1"), ("1", "2"), ("1", "3"), ("2", "1"))):
    """Subject 2 has one trial, subject 1 three."""
    for s, t in places:
        cls.save(np.arange(3.0) + int(s) * 10 + int(t), subject=s, trial=t)


def _trials_per_subject(db):
    """A trial one variable has is expected in the others of that subject.
    Ragged, a step is expected only where every input has data."""
    set_key_roles(db, planning=["subject"])


def _outcomes(db, fn):
    summary = run_summaries(db._duck, fn.__name__, limit=1)[0]
    out = run_report(db, summary.run_id).to_dict()["outcomes"]
    counts = {}
    for t in out["tiles"]:
        assert not t["parts"] or t["count"] == sum(x["count"] for x in t["parts"]), t
        for x in t["parts"] or [{"part": "", "count": t["count"]}]:
            if x["count"]:
                counts[t["tile"] + ("/" + x["part"] if x["part"] else "")] = x["count"]
    total = out["total"]
    if total["count"] is not None:
        assert sum(counts.values()) == total["count"] and total["unaccounted"] == 0, (counts, total)
    return counts, out["column"]["cells"], out


def _go(fn=ro_step, inputs=None, outputs=(RoOut,), **kw):
    kw = kw or {"subject": [], "trial": []}
    return for_each(fn, inputs or {"signal": RoRaw}, list(outputs), **kw)


def test_new_then_up_to_date_then_the_same_again(db):
    _seed()
    _go()
    counts, cells, out = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 4}
    assert cells["subject=2|trial=1"]["state"] == ro.NEW
    assert [t["tile"] for t in out["tiles"]] == [t.tile for t in ro.TILES if t.tile != ro.NOT_KEPT], "a tile for every outcome, 0 or not"
    _go(skip_computed=True, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {SKIPPED: 4}
    assert cells["subject=1|trial=3"]["state"] == ro.MATCHES
    _go(skip_computed=False, subject=[], trial=[])
    assert _outcomes(db, ro_step)[0] == {SAME: 4}


def test_a_failure_says_whose_it_is(db):
    _seed()
    RoRaw.save(np.array([500.0]), subject="2", trial="2")
    _go()
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 4, USER_CODE: 1}
    assert "too big" in cells["subject=2|trial=2"]["detail"]


def test_an_input_with_no_data_is_named(db):
    _trials_per_subject(db)
    _seed()
    _seed(RoExtra, (("1", "1"), ("1", "2")))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra})
    counts, cells, _ = _outcomes(db, ro_two)
    assert counts == {ro.NEW: 2, ro.MISSING_DATA: 2}
    assert cells["subject=2|trial=1"]["detail"] == "Missing data: No RoExtra here"


def test_values_the_call_names_count_only_places_that_exist(db):
    """subject 1..2 x trial 1..3 names 6 places; subject 2 has one trial."""
    _trials_per_subject(db)
    _seed()
    _seed(RoExtra, (("1", "1"),))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra}, subject=["1", "2"], trial=["1", "2", "3"])
    assert _outcomes(db, ro_two)[0] == {ro.NEW: 1, ro.MISSING_DATA: 3}


def test_excluded_is_an_outcome_with_its_reason(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")
    _go()
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 3, ro.EXCLUDED: 1}
    assert cells["subject=2|trial=1"]["detail"] == "Excluded: subject withdrew"


def test_a_selection_is_not_an_exclusion(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")
    _go(locations={"include": [[["subject", "1"], ["trial", "1"]]]}, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 1}
    assert set(cells) == {"subject=1|trial=1"}


def test_an_excluded_trial_of_a_step_per_subject_is_a_mark(db):
    _seed()
    exclude_schema("bad trial", subject="1", trial="2")
    _go(ro_mean, outputs=(RoMean,), subject=[])
    counts, cells, out = _outcomes(db, ro_mean)
    assert counts == {ro.NEW: 2}
    assert out["column"]["keys"] == ["subject"]
    assert cells["subject=1"]["note"] == "1 excluded" and "trial=2: bad trial" in cells["subject=1"]["detail"]
    assert cells["subject=2"]["note"] == ""


def test_stopped_at_the_first_error(db):
    _seed()
    RoRaw.save(np.array([500.0]), subject="1", trial="2")
    with pytest.raises(ValueError):
        _go(on_error="stop", subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 1, USER_CODE: 1, ro.ENDED_EARLY: 2}
    assert cells["subject=2|trial=1"]["state"] == ro.ENDED_EARLY


def test_a_step_that_reads_files(db, tmp_path):
    for s, t in (("1", "1"), ("1", "2"), ("2", "1")):
        (tmp_path / f"s{s}_t{t}.txt").write_text("1 2 3" if (s, t) != ("1", "2") else "not numbers")
    files = lambda: _go(ro_load, {"path": PathInput("s{subject}_t{trial}.txt", name="RO_FILES", root_folder=str(tmp_path))}, (RoRaw,), skip_computed=True, subject=[], trial=[])
    files()
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts[ro.NEW] == 2 and cells["subject=1|trial=2"]["state"] == ro.ERROR
    (tmp_path / "s1_t2.txt").write_text("4 5 6")
    files()  # one call covers all three files: two up to date, one new
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts == {ro.NEW: 1, SKIPPED: 2}
    assert cells["subject=1|trial=2"]["state"] == ro.NEW
    assert cells["subject=2|trial=1"]["state"] == ro.MATCHES


def test_putting_an_earlier_file_back_says_what_it_replaced(db, tmp_path):
    """2026-12-26: 6MWT trials held another file's data. Loading the right one
    again read "values same" (as the first load) and said nothing of the data
    it took over from."""
    for name, value in (("right", 1), ("wrong", 9)):
        for t in ("1", "2"):
            if (name, t) != ("wrong", "2"):
                (tmp_path / f"{name}_s1_t{t}.txt").write_text(f"{value} {t} 3")

    def load(name):
        files = PathInput(name + "_s{subject}_t{trial}.txt", name=f"RO_{name}", root_folder=str(tmp_path))
        _go(ro_load, {"path": files}, (RoRaw,), skip_computed=True, subject=[], trial=[])
        return _outcomes(db, ro_load)

    load("right")
    counts, cells, _ = load("wrong")
    assert cells["subject=1|trial=1"]["text"] == "path: RO_right → RO_wrong", "compared with what it replaced: said once"
    counts, cells, _ = load("right")
    assert counts == {SAME: 1, SKIPPED: 1}
    assert cells["subject=1|trial=1"]["text"] == (
        "replaced the result in use, which had other values (path: RO_wrong → RO_right)"
    )
    assert cells["subject=1|trial=2"]["text"] == "", "never replaced, so skipped"


def test_putting_earlier_code_back_says_what_it_replaced(db):
    _seed()
    _go(_scaled(1), {"signal": RoRaw, "cutoff": 20})

    def ro_scaled(signal, cutoff):
        return signal + cutoff

    _go(ro_scaled, {"signal": RoRaw, "cutoff": 20})
    _go(_scaled(1), {"signal": RoRaw, "cutoff": 20})
    counts, cells, _ = _outcomes(db, _scaled(1))
    assert counts == {SAME: 4}
    assert cells["subject=1|trial=1"]["text"] == (
        "replaced the result in use, which had other values (an earlier version of this function)"
    )


def test_a_step_that_runs_once_over_everything(db):
    _seed()

    def ro_all(signal):
        raise ValueError("no")

    for_each(ro_all, {"signal": RoRaw}, [RoMean])
    assert _outcomes(db, ro_all)[0] == {USER_CODE: 1}, "it has no location, and is still counted"


def test_an_odd_result_is_a_result_like_any_other(db):
    """User, 2026-12-24: odd results are not shown for now (still stored)."""
    _seed()

    def ro_nan(signal):
        return np.full(3, np.nan) if signal[0] > 20 else signal

    _go(ro_nan)
    assert _outcomes(db, ro_nan)[0] == {ro.NEW: 4}


def test_a_draft_saves_nothing(db):
    _seed()
    _go(save=False, subject=[], trial=[])
    assert _outcomes(db, ro_step)[0] == {ro.NOT_KEPT: 4}


def test_a_run_from_before_says_not_recorded(db, monkeypatch):
    from scidb.provenance.run_summary import RunRecorder

    _seed()
    monkeypatch.setattr(RunRecorder, "_notes", lambda self, up_to_date: {})
    _go()
    tiles = {t["tile"]: t for t in _outcomes(db, ro_step)[2]["tiles"]}
    assert not tiles[ro.EXCLUDED]["recorded"] and not tiles[ro.MISSING_DATA]["recorded"]
    assert tiles[ro.NEW]["recorded"] and tiles[ro.NEW]["count"] == 4
    assert _outcomes(db, ro_step)[2]["total"]["text"] == (
        "4 combos ran. This run is from before SciStack recorded what a run leaves out. "
        "Run it again for a full total."
    )


def test_an_old_run_whose_results_were_deleted_still_says_how_many_ran(db, monkeypatch):
    """The replay of 2026-12-26 read "0 combos ran" of a run that computed 2."""
    from scidb.provenance.run_summary import RunRecorder

    _seed()
    monkeypatch.setattr(RunRecorder, "_notes", lambda self, up_to_date: {})
    _go()
    from scidb.store.clear_data import clear_data

    clear_data(db, reason="start over")
    assert _outcomes(db, ro_step)[2]["total"]["text"].startswith("4 combos ran.")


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
    tiles = {t["tile"]: t for t in run_report(db, summary.run_id).to_dict()["outcomes"]["tiles"]}
    assert (tiles[ro.MISSING_DATA]["count"], tiles[ro.MISSING_DATA]["recorded"]) == (1, True)
    assert sum(t["count"] or 0 for t in tiles.values() if t["recorded"]) == 5
    assert tiles[ro.MATCHES]["recorded"], "the run always counted these itself"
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
    assert counts == {ro.NEW: 1, ro.EXCLUDED: 1}
    assert cells["subject=2|trial=1"]["detail"] == "Excluded: subject withdrew"


def test_excluded_and_missing_count_only_places_that_exist(db):
    """Subject 2 has one trial; the call names three."""
    _trials_per_subject(db)
    _excluded_two(db)
    _seed(RoExtra, (("1", "1"),))
    _go(ro_two, {"signal": RoRaw, "extra": RoExtra}, subject=["1", "2", "9"], trial=["1", "2", "3", "4"])
    assert _outcomes(db, ro_two)[0] == {ro.NEW: 1, ro.MISSING_DATA: 2, ro.EXCLUDED: 1}


def test_an_exclusion_applies_inside_a_tab_scope(db):
    """The scope gives its keys' values, so it looked like the case above."""
    from scidb.store.key_scope import within

    _excluded_two(db)
    with within({"subject": ["1", "2"]}):
        _go(ro_mean, outputs=(RoMean,), subject=[])
    assert _outcomes(db, ro_mean)[0] == {ro.NEW: 1, ro.EXCLUDED: 1}


def test_naming_only_an_excluded_place_runs_nothing(db):
    _excluded_two(db)
    _go(subject=["2"], trial=["1"])
    assert not db._duck.fetchall("SELECT 1 FROM _record WHERE type = 'RoOut'")


def test_an_included_place_under_an_exclusion_still_runs(db):
    _seed()
    exclude_schema("bad day", subject="1")
    include_schema("this one is fine", subject="1", trial="2")
    _go(subject=["1"], trial=["1", "2", "3"])
    assert _outcomes(db, ro_step)[0] == {ro.NEW: 1, ro.EXCLUDED: 2}


@pytest.mark.parametrize("keys", [{"subject": [], "trial": []}, {"subject": ["1", "2"], "trial": ["1"]}])
def test_an_exclusion_applies_to_files(db, tmp_path, keys):
    """A loader into an empty database: found on disk, or named by the call."""
    for s in ("1", "2"):
        (tmp_path / f"s{s}_t1.txt").write_text("1 2 3")
    exclude_schema("subject withdrew", subject="2")
    _go(ro_load, {"path": PathInput("s{subject}_t{trial}.txt", name="RO_FILES", root_folder=str(tmp_path))}, (RoRaw,), **keys)
    counts, cells, _ = _outcomes(db, ro_load)
    assert counts == {ro.NEW: 1, ro.EXCLUDED: 1}
    assert cells["subject=1|trial=1"]["state"] == ro.NEW


# ---- the rules of .claude/plan-diff-tiles.md ---------------------------------


def test_a_crossed_trial_that_was_never_saved_is_missing_data(db):
    set_key_role(db, "trial", CROSSED)
    _seed()
    _go()
    counts, cells, out = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 4, ro.MISSING_DATA: 2}
    assert cells["subject=2|trial=3"]["text"] == "No RoRaw here"
    assert out["total"]["text"] == "Total: 6 combos"


def _scaled(factor):
    def ro_scaled(signal, cutoff):
        return signal * factor

    return ro_scaled


def test_changed_inputs_code_and_both_say_whether_values_differ(db):
    _seed()
    inputs = {"signal": RoRaw, "cutoff": 20}
    every = {"subject": [], "trial": []}
    _go(_scaled(1), inputs, **every)
    # A Parameter the function ignores: other inputs, the same values.
    _go(_scaled(1), {**inputs, "cutoff": 30}, **every)
    counts, cells, _ = _outcomes(db, _scaled(1))
    assert counts == {"changed_inputs/same": 4}
    assert cells["subject=1|trial=1"]["label"] == "Changed inputs · values same"
    assert cells["subject=1|trial=1"]["text"] == "cutoff: 20 → 30"

    def ro_scaled(signal, cutoff):
        return signal * 1.0 + 0

    _go(ro_scaled, {**inputs, "cutoff": 30}, **every)
    assert _outcomes(db, ro_scaled)[0] == {"changed_code/same": 4}

    def ro_scaled(signal, cutoff):
        return signal + cutoff

    _seed(places=(("1", "1"),))
    RoRaw.save(np.arange(3.0), subject="2", trial="1")
    _go(ro_scaled, {**inputs, "cutoff": 30}, **every)
    counts, cells, _ = _outcomes(db, ro_scaled)
    assert counts == {"changed_code/differ": 3, "changed_both/differ": 1}
    assert cells["subject=2|trial=1"]["text"] == "RoRaw → signal: [21.0, 22.0, 23.0] → [0.0, 1.0, 2.0]"


def test_a_parameters_values_are_compared_with_their_own(db):
    """cutoff=20 is compared with cutoff=20's result, not with the newest."""
    from scidb import EachOf

    _seed()
    inputs = {"signal": RoRaw, "cutoff": EachOf(20, 30)}

    def ro_cut(signal, cutoff):
        return signal + cutoff

    _go(ro_cut, inputs)
    # Each value is a run of its own; 30 is the last.
    counts, cells, _ = _outcomes(db, ro_cut)
    assert counts == {"changed_inputs/differ": 4}
    assert cells["subject=1|trial=1"]["text"] == "cutoff: 20 → 30"

    def ro_cut(signal, cutoff):
        return cutoff + signal

    _go(ro_cut, inputs)
    for summary in run_summaries(db._duck, "ro_cut", limit=2):
        tiles = {t["tile"]: t for t in run_report(db, summary.run_id).to_dict()["outcomes"]["tiles"]}
        assert [p["count"] for p in tiles[ro.CHANGED_CODE]["parts"]] == [0, 4]


def test_values_are_compared_with_the_same_earlier_steps_settings(db):
    """Two versions of an input, told apart by an EARLIER step's Parameter."""
    from scidb import EachOf

    _seed()

    def ro_first(signal, gain):
        return signal * gain

    def ro_next(signal):
        return signal + 1

    _go(ro_first, {"signal": RoRaw, "gain": EachOf(2, 3)}, (RoExtra,))
    _go(ro_next, {"signal": RoExtra})
    counts, _cells, out = _outcomes(db, ro_next)
    assert counts == {ro.NEW: 8}
    assert out["total"]["text"] == (
        "Total: 4 combos + 4 repeats = 8: 4 combos ran once per value of `gain` (2, 3)"
    )

    def ro_first(signal, gain):
        return gain * signal

    _go(ro_first, {"signal": RoRaw, "gain": EachOf(2, 3)}, (RoExtra,))
    _go(ro_next, {"signal": RoExtra})
    counts = _outcomes(db, ro_next)[0]
    assert set(counts) <= {"changed_inputs/same", SAME}, "gain=2 against gain=2, so no value differs"


def test_the_same_call_with_another_value_is_a_warning(db):
    _seed()
    calls = iter(range(100))

    def ro_random(signal):
        return signal + next(calls)

    _go(ro_random)
    _go(ro_random, skip_computed=False, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_random)
    assert counts == {DIFFER: 4}
    assert "gave another value" in cells["subject=1|trial=1"]["detail"]


def test_a_cleared_result_counts_as_new(db):
    from scidb.store.clear_data import clear_data

    _seed()
    _go()
    clear_data(db, reason="start over")
    first = run_summaries(db._duck, "ro_step", limit=1)[0]
    total = run_report(db, first.run_id).to_dict()["outcomes"]["total"]
    assert total["text"].endswith("4 combos whose results were deleted since")
    _seed()
    _go()
    assert _outcomes(db, ro_step)[0] == {ro.NEW: 4}


def test_a_new_output_beside_an_old_one_is_new(db):
    _seed()

    def ro_pair(signal):
        return signal, signal.mean()

    for_each(ro_pair, {"signal": RoRaw}, [RoOut], subject=[], trial=[])
    for_each(ro_pair, {"signal": RoRaw}, [RoOut, RoMean], subject=[], trial=[])
    assert _outcomes(db, ro_pair)[0] == {ro.NEW: 4}


def test_all_trials_excluded_is_excluded_and_a_missing_one_is_missing_data(db):
    _seed()
    exclude_schema("bad", subject="2", trial="1")
    _go(ro_mean, outputs=(RoMean,), subject=[])
    counts, cells, _ = _outcomes(db, ro_mean)
    assert counts == {ro.NEW: 1, ro.EXCLUDED: 1}
    assert "excluded" in cells["subject=2"]["text"]
    # With crossed trials, subject 2's trials 2 and 3 are missing, not excluded.
    set_key_role(db, "trial", CROSSED)
    _go(ro_mean, outputs=(RoMean,), subject=[])
    assert _outcomes(db, ro_mean)[0][ro.MISSING_DATA] == 1


def test_what_was_not_part_of_the_run_is_told_apart(db):
    _seed()
    _go(subject=["1"], trial=[])
    _seed(places=(("1", "4"),))
    counts, _cells, out = _outcomes(db, ro_step)
    assert counts == {ro.NEW: 3}
    assert out["total"]["others"] == "2 others weren't part of this run: 1 not selected, 1 added since"


def test_a_crash_before_it_started_covers_everything(db):
    _seed()
    exclude_schema("subject withdrew", subject="2")
    with pytest.raises(Exception):
        _go(as_table=["nope"], where="not a filter", subject=[], trial=[])
    counts, _cells, out = _outcomes(db, ro_step)
    assert counts == {ro.ENDED_EARLY: 3, ro.EXCLUDED: 1}
    assert out["total"]["count"] == 4


def test_a_broken_save_loses_every_computed_combination(db, monkeypatch):
    _seed()
    RoRaw.save(np.array([500.0]), subject="2", trial="2")

    def broken(self):
        raise OSError("disk full")

    monkeypatch.setattr(RoOut, "to_db", broken, raising=False)
    try:
        _go()
    except Exception:
        pass
    counts, cells, _ = _outcomes(db, ro_step)
    assert counts == {"error/user_value": 4, USER_CODE: 1}
    assert "disk full" in cells["subject=1|trial=1"]["text"]


def test_an_unplaced_combination_is_said_and_logged(db, caplog):
    import logging

    _seed()
    _go()
    summary = run_summaries(db._duck, "ro_step", limit=1)[0]
    db._duck.con._raw.execute("UPDATE _run_summary SET total = 6 WHERE run_id = ?", [summary.run_id])
    with caplog.at_level(logging.ERROR):
        total = run_report(db, summary.run_id).to_dict()["outcomes"]["total"]
    assert total["unaccounted"] == 2 and total["text"].endswith("2 combos unaccounted for")
    assert "unaccounted for" in caplog.text


# ---------------------------------------------------------------------------
# Before and now (scidb.provenance.value_changes; user request 2026-12-26: "an
# easy way to see before/now value(s)")
# ---------------------------------------------------------------------------


class RoTable(BaseVariable):
    pass


def ro_hr(hr):
    return float(hr)


def ro_walk(hr, dist):
    return float(hr) + float(dist)


def _table(subject, hr, dist=763.8, note="ok"):
    import pandas as pd

    RoTable.save(pd.DataFrame({"HR Post (bpm)": [hr], "Distance (m)": [dist], "note": [note]}), subject=subject, trial="1")


def _column(name):
    return _scifor.ColumnSelection(RoTable, [name])


def test_a_changed_input_names_the_variable_the_column_and_the_values(db):
    """`estimate_vo2max`, 2026-12-26: "hr_at_end_of_6MWT: newer data" said
    neither the variable nor the column, and listed an argument whose column
    had not changed."""
    _table("1", 91.0)
    _table("2", 80.0)
    inputs = {"hr": _column("HR Post (bpm)"), "dist": _column("Distance (m)")}
    _go(ro_walk, inputs)
    _table("1", 130.0)
    _go(ro_walk, inputs, skip_computed=True, subject=[], trial=[])
    counts, cells, _ = _outcomes(db, ro_walk)
    assert counts == {"changed_inputs/differ": 1, SKIPPED: 1}
    cell = cells["subject=1|trial=1"]
    assert cell["text"] == "RoTable → hr: HR Post (bpm) 91 → 130"
    assert cell["result"] == "854.8 → 893.8" and cell["compare"] is False
    assert "result: 854.8 → 893.8" in cell["detail"]


def test_an_argument_whose_column_did_not_change_says_so(db):
    _table("1", 91.0)
    _go(ro_hr, {"hr": _column("HR Post (bpm)")})
    _table("1", 91.0, dist=1.0)
    _go(ro_hr, {"hr": _column("HR Post (bpm)")})
    counts, cells, _ = _outcomes(db, ro_hr)
    assert counts == {"changed_inputs/same": 1}
    assert cells["subject=1|trial=1"]["text"] == "RoTable was saved again; what hr reads from it did not change"


def test_a_rerun_with_another_value_shows_both(db, tmp_path):
    """The `read_excel` case: the same inputs and code, the file changed."""
    path = tmp_path / "s1.txt"
    template = PathInput(str(tmp_path / "s{subject}.txt"), name="ro_s")
    for value in (91, 130):
        path.write_text(str(value))
        _go(lambda_load, {"path": template}, skip_computed=False, subject=["1"])
    counts, cells, _ = _outcomes(db, lambda_load)
    assert counts == {DIFFER: 1}
    assert cells["subject=1"]["text"] == "91 → 130" and "The same inputs and code gave another value" in cells["subject=1"]["detail"]


def lambda_load(path):
    return float(open(path).read())


def test_value_changes_arrays_blanks_types_and_deleted(db):
    from scidb.provenance.value_changes import changes_text, value_changes

    class VcArr(BaseVariable):
        pass

    class VcMix(BaseVariable):
        pass

    a = VcArr.save(np.arange(1000.0), subject="1", trial="1")
    v = np.arange(1000.0)
    v[3], v[500], v[7] = 3.5, 502.0, np.nan
    b = VcArr.save(v, subject="1", trial="1")
    c = VcArr.save(np.arange(900.0), subject="1", trial="1")
    found = value_changes(db._duck, "VcArr", [(a, b), (a, c), (a, a), (a, "gone")])
    assert changes_text(found[(a, b)]) == "3 of 1,000 values differ, by up to 2"
    assert changes_text(found[(a, c)]) == "1,000 values → 900 values"
    assert found[(a, a)] == [] and changes_text(found[(a, a)]) == "stored in another form; no value differs"
    assert found[(a, "gone")] is None and changes_text(None) == "the earlier value was deleted"

    import pandas as pd

    def mixed(**kw):
        row = {"x": 1.0, "y": np.nan, "label": "a", "p": 1.0, "q": 1.0} | kw
        return VcMix.save(pd.DataFrame({k: [w] for k, w in row.items()}), subject="1", trial="1")

    base = mixed()
    blank, many = mixed(x=np.nan, label="b"), mixed(x=2.0, y=5.0, label="b", p=0.5, q=9.0)
    found = value_changes(db._duck, "VcMix", [(base, blank), (base, many)])
    assert changes_text(found[(base, blank)]) == "x 1 → blank, label a → b", "a blank equals a blank"
    assert changes_text(found[(base, many)]) == "x 1 → 2, y blank → 5, label a → b, and 2 more columns"


def test_a_large_run_is_compared_on_the_row_clicked(db, monkeypatch):
    from scidb.inspect import Inspector

    monkeypatch.setattr(ro, "COMPARE_MAX", 1)
    _table("1", 91.0)
    _go(ro_hr, {"hr": _column("HR Post (bpm)")})
    _table("1", 130.0)
    _go(ro_hr, {"hr": _column("HR Post (bpm)")})
    _counts, cells, _ = _outcomes(db, ro_hr)
    cell = cells["subject=1|trial=1"]
    assert cell["text"] == "RoTable → hr: newer data" and cell["compare"] is True
    run = run_summaries(db._duck, "ro_hr", limit=1)[0]
    (entry,) = Inspector(db).run_place_changes(run.run_id, {"subject": "1", "trial": "1"})["entries"]
    assert (entry["text"], entry["result"]) == ("RoTable → hr: HR Post (bpm) 91 → 130", "91 → 130")


PIECES: dict = {}


def ro_pieces(signal):
    import pandas as pd

    return pd.DataFrame({"v": [PIECES.get(i, i) for i in range(len(signal))]})


def test_a_step_that_saves_below_its_level_says_how_many(tmp_path, monkeypatch):
    """`loadGaitRiteOneFile`, 2026-12-26: "2 new schema key combos" beside 29
    trials. The word is the key the results are saved per, not fixed text."""
    _scifor.set_schema([])
    d = configure_database(tmp_path / "rb.duckdb", ["subject", "trial"])
    for s, n in (("1", 3), ("2", 2)):
        RoRaw.save(np.arange(float(n)), subject=s)
    _go(ro_pieces, distribute="trial", subject=[])
    _counts, cells, out = _outcomes(d, ro_pieces)
    new = next(t for t in out["tiles"] if t["tile"] == ro.NEW)
    assert (new["count"], new["saved"]) == (2, "5 trials")
    assert {k: c["note"] for k, c in cells.items()} == {"subject=1": "3 trials", "subject=2": "2 trials"}
    # read_excel, 2026-12-23: one of its minutes changed. The row says which.
    monkeypatch.setitem(PIECES, 1, 9)
    _go(ro_pieces, distribute="trial", subject=[], skip_computed=False)
    _counts, cells, _out = _outcomes(d, ro_pieces)
    assert cells["subject=1"]["text"] == "1 of 3 results differ: trial 2: 1 → 9"
    monkeypatch.setitem(PIECES, 0, 7)
    _go(ro_pieces, distribute="trial", subject=[], skip_computed=False)
    run_id = run_summaries(d._duck, "ro_pieces")[0].run_id
    from scidb.provenance.run_report import run_place_changes

    assert _outcomes(d, ro_pieces)[1]["subject=1"]["text"] == "1 of 3 results differ: trial 1: 0 → 7"
    (entry,) = run_place_changes(d, run_id, {"subject": "1"})["entries"]
    assert entry["result"] == "1 of 3 results differ: trial 1: 0 → 7"
    d.close()


def test_the_short_count_of_a_run(db):
    _seed()
    _go()
    shorts = lambda: [r.short_count() for r in run_summaries(db._duck, "ro_step")]  # noqa: E731
    assert shorts() == ["4 computed"]
    _go(skip_computed=True, subject=[], trial=[])
    RoRaw.save(np.arange(3.0), subject="2", trial="1")
    _go(skip_computed=True, subject=[], trial=[])
    assert shorts() == ["1 computed, 3 skipped", "all skipped", "4 computed"]
