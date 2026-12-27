"""A schema key that some records do not name (an "unrecorded" key), planning
keys and ragged keys.

Plan: ``.claude/plan-planning-keys-ragged-unrecorded.md``.

Main scenario (a balance study): schema ``subject, task, eyes, shoes, trial``.

* P1 did task A with eyes open/closed AND shoes on/off (shoes was tested).
* P2 did not do task A (P2 only has task B).
* P3 did task A with eyes open/closed only. P3 wore shoes, but shoes was not a
  tested comparison, so P3's records leave ``shoes`` blank (NULL: "this record
  does not name this key", docs/claude/schema-hierarchy-contiguity.md).

Planning keys ``[subject, task]``.

Diagnosed 2026-12-06 (before the fix): P3 vanished everywhere. The run gave 0
outputs (the combo value "on"/"off" never matches a blank cell), planned
locations had 0 (P3's stratum had no shoes level, so the product was empty),
and the step status listed nothing for P3.

The rule these tests pin (docs/claude/planning-keys.md):

* A key blank in SOME of a variable's records gets one more value, "not
  recorded" (``None`` in a location, shown as ``—``). A key blank in EVERY
  record of a variable is not a key of that variable (the coarse-input rule).
* "Not recorded" is never expected, only found: planned locations are the
  crossed real values plus the locations with a blank that actually exist.
* A ragged key takes, under each combination of the crossed keys, only the
  values found there; a combination with none is one location that leaves
  the ragged key out ("all trials", the same meaning an unnamed key has in an
  exclusion). ``None`` always means "not recorded", never "all".
* All of it is decided by key sets, not key positions.

Every assertion message prints what actually happened; ``-s`` prints the
observed records, planned locations and states.
"""

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, NotFoundError, configure_database, for_each
from scidb.provenance import status as st
from scidb.store import exclusions as ex
from scidb.store.key_roles import set_key_roles
from scidb.store.database import clear_current_database
from scidb.store.schema_keys_change import extend_schema_keys
from scifor.project import schema_order

SCHEMA = ["subject", "task", "eyes", "shoes", "trial"]
BALANCE = ["subject", "session", "task", "eyes", "shoes", "trial"]
EYES = ("open", "closed")
SHOES = ("on", "off")
TRIALS = ("1", "2")


class UkRaw(BaseVariable):
    pass


class UkFilt(BaseVariable):
    pass


class UkMean(BaseVariable):
    pass


class UkPaired(BaseVariable):
    pass


def uk_scale(signal):
    return signal * 2.0


def uk_pair(signal, mean):
    return signal + mean


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _roles(db, planning, ragged=()):
    """Set the key roles (``scidb.store.key_roles``). THE one place the tests
    name the setting's API."""
    set_key_roles(db, planning=list(planning), ragged=list(ragged))


def _run(fn=uk_scale, inputs=None, outputs=(UkFilt,), keys=SCHEMA):
    for_each(fn, inputs or {"signal": UkRaw}, list(outputs), **{k: [] for k in keys})


def _rows(cls, keys=SCHEMA, **where) -> list[dict]:
    """Every current record of *cls* matching *where*, as plain key dicts."""
    try:
        df = cls.load(as_df=True, **where)
    except NotFoundError:
        return []
    cols = [k for k in keys if k in df.columns]
    return [
        {k: (None if pd.isna(v) else str(v)) for k, v in zip(cols, row)}
        for row in df[cols].itertuples(index=False)
    ]


def _at(items, **where) -> list:
    """The location dicts (or LocationStatus) among *items* matching *where*."""
    def loc(i):
        return i.location if hasattr(i, "location") else i
    return [i for i in items if all(loc(i).get(k) == v for k, v in where.items())]


def _locset(planned) -> set:
    return {frozenset((k, v) for k, v in p.items()) for p in planned}


def _show(title, items):
    print(f"\n--- {title} ({len(items)}) ---")
    for it in items:
        print("   ", it)


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    clear_current_database()
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "uk.duckdb", SCHEMA)
    for e in EYES:
        for sh in SHOES:
            for t in TRIALS:
                UkRaw.save(np.array([1.0, 2.0]), subject="P1", task="A", eyes=e, shoes=sh, trial=t)
    for e in EYES:
        for t in TRIALS:
            UkRaw.save(np.array([1.0, 2.0]), subject="P2", task="B", eyes=e, shoes="on", trial=t)
            # P3: shoes not named at all.
            UkRaw.save(np.array([3.0, 4.0]), subject="P3", task="A", eyes=e, trial=t)
    _roles(database, ["subject", "task"])
    yield database
    database.close()


# ---------------------------------------------------------------------------
# The original diagnostic (P3)
# ---------------------------------------------------------------------------


class TestSeed:
    def test_p3_records_leave_shoes_blank(self, db):
        """Guards the scenario itself: P3's input really has shoes = NULL."""
        p3 = _rows(UkRaw, subject="P3")
        _show("UkRaw at P3", p3)
        assert len(p3) == 4, p3
        assert all(r.get("shoes") is None for r in p3), p3


class TestRun:
    def test_each_p3_record_is_processed_exactly_once(self, db):
        _run()
        p3 = _rows(UkFilt, subject="P3")
        p1 = _rows(UkFilt, subject="P1")
        _show("UkFilt at P1", p1)
        _show("UkFilt at P3", p3)
        assert len(p1) == 8, f"P1 (shoes named) should give 8 outputs, got {len(p1)}: {p1}"
        got = sorted((r["eyes"], r["trial"], r.get("shoes")) for r in p3)
        want = sorted((e, t, None) for e in EYES for t in TRIALS)
        assert got == want, (
            f"P3 should give one UkFilt per (eyes, trial), saved with shoes blank "
            f"(never the text '—'): {want}; got {got} (0 = dropped because shoes "
            f"matched neither value; 8 = broadcast to shoes on AND off)"
        )


class TestPlanned:
    def test_p3_is_planned_and_never_at_shoes_off(self, db):
        planned = st.planned_locations(db, SCHEMA)
        _show("planned", planned)
        p1 = _at(planned, subject="P1")
        p2a = _at(planned, subject="P2", task="A")
        p3 = _at(planned, subject="P3")
        assert len(p1) == 8, f"P1 task A: 2 eyes x 2 shoes x 2 trials; got {len(p1)}"
        assert p2a == [], f"P2 never did task A, yet planned there: {p2a}"
        assert _at(p3, shoes="off") == [], f"P3 planned at shoes=off: {p3}"
        assert len(p3) == 4 and all(p["shoes"] is None for p in p3), (
            f"P3 should have 4 planned locations (2 eyes x 2 trials, shoes not "
            f"recorded = None); got {len(p3)}: {p3}. 0 means P3's stratum has no "
            f"shoes level, so the product over shoes is empty and P3 drops out of "
            f"present/expected silently."
        )


class TestStatus:
    def test_no_p3_location_reads_missing_after_the_run(self, db):
        _run()
        v = st.step_status(db, uk_scale, [UkFilt])
        locs = v.outputs[0].locations
        _show("states", [(l.location, l.state) for l in locs])
        p3 = _at(locs, subject="P3")
        bad = [(l.location, l.state) for l in p3 if l.state != st.PRESENT]
        assert len(p3) == 4 and not bad, (
            f"P3 should read 4 x present; got {len(p3)} location(s), not present: {bad}"
        )
        print(f"\nverdict: {v.status_line()}")
        assert v.word == st.SUCCEEDED, v.status_line()


# ---------------------------------------------------------------------------
# A key blank in EVERY record is not a key of that variable (Case 6)
# ---------------------------------------------------------------------------


class TestTaskLevelInput:
    def test_a_task_level_input_is_reused_for_every_finer_location(self, db):
        """UkMean names only subject and task. The '—' value must not apply
        to it (its eyes/shoes/trial are blank in every record), so it stays a
        task-level input and broadcasts, including to P3's shoes = '—'."""
        UkMean.save(10.0, subject="P1", task="A")
        UkMean.save(20.0, subject="P3", task="A")
        _run(uk_pair, {"signal": UkRaw, "mean": UkMean}, (UkPaired,))
        p1 = _rows(UkPaired, subject="P1")
        p3 = _rows(UkPaired, subject="P3")
        _show("UkPaired at P1", p1)
        _show("UkPaired at P3", p3)
        assert len(p1) == 8, f"P1: one output per trial-level record; got {len(p1)}: {p1}"
        assert len(p3) == 4, f"P3: one output per trial-level record; got {len(p3)}: {p3}"
        means = _rows(UkMean)
        assert all(r["eyes"] is None and r["trial"] is None for r in means), means


# ---------------------------------------------------------------------------
# One variable mixing levels (Case 7)
# ---------------------------------------------------------------------------


class TestMixedLevelsInOneVariable:
    def test_a_coarse_record_is_its_own_location_processed_once(self, db):
        UkRaw.save(np.array([9.0, 9.0]), subject="P1", task="A")  # a per-task summary
        planned = _at(st.planned_locations(db, SCHEMA), subject="P1")
        _show("planned at P1", planned)
        summary = [p for p in planned if p["eyes"] is None and p["shoes"] is None and p["trial"] is None]
        assert len(planned) == 9 and len(summary) == 1, (
            f"P1: 8 crossed locations + the summary at (—, —, —); got {len(planned)}, "
            f"summary rows {summary}. More than 9 means '—' was crossed with real values."
        )
        _run()
        p1 = _rows(UkFilt, subject="P1")
        _show("UkFilt at P1", p1)
        assert len(p1) == 9, f"8 trial outputs + 1 summary output; got {len(p1)}: {p1}"


# ---------------------------------------------------------------------------
# Data added later (Cases 2 and 3): P4 is the only person
# ---------------------------------------------------------------------------


@pytest.fixture
def p4_db(tmp_path):
    """P4 saves 6 recordings (eyes x trial 1-3) with no shoes, and the step
    runs at the keys the input has (no shoes)."""
    database = configure_database(tmp_path / "p4.duckdb", SCHEMA)
    _roles(database, ["subject", "task"])
    for e in EYES:
        for t in ("1", "2", "3"):
            UkRaw.save(np.array([1.0, 2.0]), subject="P4", task="A", eyes=e, trial=t)
    _run(keys=["subject", "task", "eyes", "trial"])
    yield database
    database.close()


class TestDataAddedLater:
    def test_first_write_is_processed(self, p4_db):
        out = _rows(UkFilt, subject="P4")
        _show("UkFilt at P4 after the first write", out)
        assert len(out) == 6, out

    def test_new_shoes_sessions_keep_the_old_records(self, p4_db):
        """Case 2: shoes on/off sessions added. Today the old 6 drop out."""
        for e in EYES:
            for sh in SHOES:
                for t in ("1", "2", "3"):
                    UkRaw.save(np.array([5.0, 6.0]), subject="P4", task="A", eyes=e, shoes=sh, trial=t)
        _run()
        planned = st.planned_locations(p4_db, SCHEMA)
        out = _rows(UkFilt, subject="P4")
        _show("planned", planned)
        _show("UkFilt at P4", out)
        assert len(planned) == 18 and len(_at(planned, shoes=None)) == 6, (
            f"18 planned (6 at shoes '—', 12 at on/off); got {len(planned)}"
        )
        assert len(out) == 18, f"18 outputs, the old 6 kept; got {len(out)}"
        v = st.step_status(p4_db, uk_scale, [UkFilt])
        locs = v.outputs[0].locations
        bad = [(l.location, l.state) for l in locs if l.state != st.PRESENT]
        assert not bad, f"every P4 location present after the run; not: {bad}"

    def test_a_correction_leaves_both_copies_visible(self, p4_db):
        """Case 3: the same 6 re-saved with shoes=on. A save at another key
        set never replaces a record, so both copies exist; they must both be
        visible (12), never silently one."""
        for e in EYES:
            for t in ("1", "2", "3"):
                UkRaw.save(np.array([1.0, 2.0]), subject="P4", task="A", eyes=e, shoes="on", trial=t)
        _run()
        planned = st.planned_locations(p4_db, SCHEMA)
        _show("planned", planned)
        assert len(_at(planned, shoes=None)) == 6 and len(_at(planned, shoes="on")) == 6, planned
        assert len(_rows(UkFilt, subject="P4")) == 12
        v = st.step_status(p4_db, uk_scale, [UkFilt])
        print(f"\nnotes: {v.notes}")
        assert any("have no shoes value" in n and "6 do" in n for n in v.notes), (
            f"a planning group mixing blank and named shoes is warned about; notes: {v.notes}"
        )

    def test_a_consistent_group_is_not_warned_about(self, db):
        """P3 leaves shoes blank in EVERY record of its group: no warning."""
        _run()
        v = st.step_status(db, uk_scale, [UkFilt])
        assert not [n for n in v.notes if "no shoes value" in n], v.notes


# ---------------------------------------------------------------------------
# The real design: planning keys + ragged trial
# ---------------------------------------------------------------------------


@pytest.fixture
def balance_db(tmp_path):
    """Single-leg balance, planning keys subject/session/task.

    S1: eyes only        open: trials 1-3, closed: 1-2           (shoes blank)
    S2: shoes only       on: 1-2, off: 1-3                       (eyes blank)
    S3: eyes and shoes   open-on 1-3, open-off 1-2, closed-on 1-2, closed-off none
    """
    database = configure_database(tmp_path / "bal.duckdb", BALANCE)
    base = dict(session="1", task="slb")

    def save(subject, trials, **cond):
        for t in trials:
            UkRaw.save(np.array([1.0, 2.0]), subject=subject, trial=t, **base, **cond)

    save("S1", ("1", "2", "3"), eyes="open")
    save("S1", ("1", "2"), eyes="closed")
    save("S2", ("1", "2"), shoes="on")
    save("S2", ("1", "2", "3"), shoes="off")
    save("S3", ("1", "2", "3"), eyes="open", shoes="on")
    save("S3", ("1", "2"), eyes="open", shoes="off")
    save("S3", ("1", "2"), eyes="closed", shoes="on")
    yield database
    database.close()


class TestBalanceDesign:
    def test_without_ragged_trial_counts_cross(self, balance_db):
        """Guard for the contrast: crossed trial plans S3 at 4 x 3 = 12."""
        _roles(balance_db, ["subject", "session", "task"])
        s3 = _at(st.planned_locations(balance_db, BALANCE), subject="S3")
        assert len(s3) == 12, s3

    def test_ragged_trial_plans_what_each_condition_has(self, balance_db):
        _roles(balance_db, ["subject", "session", "task"], ragged=["trial"])
        planned = st.planned_locations(balance_db, BALANCE)
        _show("planned", planned)
        s1, s2, s3 = (_at(planned, subject=s) for s in ("S1", "S2", "S3"))
        assert len(s1) == 5 and all(p["shoes"] is None for p in s1), f"S1: {s1}"
        assert len(s2) == 5 and all(p["eyes"] is None for p in s2), f"S2: {s2}"
        empty = _at(s3, eyes="closed", shoes="off")
        assert len(s3) == 8 and len(empty) == 1 and "trial" not in empty[0], (
            f"S3: 7 recorded trials + closed-off as ONE 'all trials' row (trial "
            f"left out of the location = every trial; None would mean 'not "
            f"recorded'); got {s3}"
        )

    def test_a_condition_not_done_is_excluded_in_one_step(self, balance_db):
        _roles(balance_db, ["subject", "session", "task"], ragged=["trial"])
        _run(keys=BALANCE)
        v = st.step_status(balance_db, uk_scale, [UkFilt])
        locs = v.outputs[0].locations
        _show("states", [(l.location, l.state) for l in locs])
        gap = _at(locs, subject="S3", eyes="closed", shoes="off")
        assert len(gap) == 1 and gap[0].state in (st.MISSING_INPUT, st.NOT_RUN), gap
        others = [(l.location, l.state) for l in locs if l not in gap and l.state != st.PRESENT]
        assert not others, f"every recorded trial present: {others}"

        ex.exclude_schema(
            "condition not done", db=balance_db,
            subject="S3", session="1", task="slb", eyes="closed", shoes="off",
        )
        v = st.step_status(balance_db, uk_scale, [UkFilt])
        gap = _at(v.outputs[0].locations, subject="S3", eyes="closed", shoes="off")
        assert gap[0].state == st.EXCLUDED, gap
        assert v.word == st.SUCCEEDED, v.status_line()

        # Data then arrives for the excluded condition: runs skip it, and the
        # status says so instead of staying silent.
        for t in ("1", "2"):
            UkRaw.save(np.array([1.0, 2.0]), subject="S3", session="1", task="slb",
                       eyes="closed", shoes="off", trial=t)
        v = st.step_status(balance_db, uk_scale, [UkFilt])
        print(f"\nnotes: {v.notes}")
        # Only the input has data there, and the note must not say UkFilt does.
        note = next(n for n in v.notes if "excluded location(s)" in n)
        assert "have input data (e.g. UkRaw at " in note, v.notes
        # Excluding a condition that has results: now the step's own data is there.
        ex.exclude_schema("bad day", db=balance_db, **{
            k: next(l for l in locs if l.state == st.PRESENT).location[k] for k in ("subject", "session", "task")
        })
        v = st.step_status(balance_db, uk_scale, [UkFilt])
        assert any("excluded location(s) hold data" in n for n in v.notes), v.notes


# ---------------------------------------------------------------------------
# A key appended later behaves as if it had been declared in place
# ---------------------------------------------------------------------------


def _knee_records():
    """Old protocol: no knee_height. New protocol: knee_height low/high."""
    old = [dict(eyes=e, shoes="on", trial=t) for e in EYES for t in TRIALS]
    new = [dict(eyes=e, shoes="on", knee_height=k, trial=t)
           for e in EYES for k in ("low", "high") for t in TRIALS]
    return old, new


class TestKeyAddedLater:
    def test_appended_key_plans_like_a_key_declared_in_place(self, tmp_path):
        old, new = _knee_records()
        appended = SCHEMA + ["knee_height"]
        in_place = ["subject", "task", "eyes", "shoes", "knee_height", "trial"]

        # A: declared without knee_height, extended after the old data exists.
        path_a = tmp_path / "a.duckdb"
        db_a = configure_database(path_a, SCHEMA)
        for r in old:
            UkRaw.save(np.array([1.0]), subject="P1", task="A", **r)
        extend_schema_keys(db_a, [appended], reason="knee height added")
        _scifor.set_schema([])
        db_a = configure_database(path_a, [appended])
        for r in new:
            UkRaw.save(np.array([1.0]), subject="P1", task="A", **r)
        _roles(db_a, ["subject", "task"])
        planned_a = st.planned_locations(db_a, appended)
        _run(keys=appended)
        outputs_a = _rows(UkFilt, keys=appended)
        db_a.close()

        # B: knee_height declared before trial from the start.
        _scifor.set_schema([])
        db_b = configure_database(tmp_path / "b.duckdb", in_place)
        for r in old + new:
            UkRaw.save(np.array([1.0]), subject="P1", task="A", **r)
        _roles(db_b, ["subject", "task"])
        planned_b = st.planned_locations(db_b, in_place)
        db_b.close()

        _show("planned, appended", planned_a)
        _show("planned, in place", planned_b)
        assert _locset(planned_a) == _locset(planned_b), (
            f"only in appended: {_locset(planned_a) - _locset(planned_b)}; "
            f"only in place: {_locset(planned_b) - _locset(planned_a)}"
        )
        assert len(planned_a) == 12, (
            f"8 crossed (2 eyes x 1 shoes x 2 knee x 2 trials) + 4 old at "
            f"knee_height '—'; got {len(planned_a)}"
        )
        assert len(outputs_a) == 12, f"every record processed once; got {len(outputs_a)}"


@pytest.mark.parametrize("value", [[], ["1"], np.array([])])
def test_a_list_is_refused_as_a_records_key_value(db, value):
    """2026-12-26: a blank trial from MATLAB was saved as the text '[]'."""
    from scidb import SchemaKeyTypeError

    before = db._duck.fetchall("SELECT count(*) FROM _record")
    with pytest.raises(SchemaKeyTypeError, match="'trial'"):
        UkRaw.save(np.array([1.0]), subject="P1", task="A", eyes=EYES[0], trial=value)
    assert db._duck.fetchall("SELECT count(*) FROM _record") == before
    assert UkRaw.load(subject="P3", trial=list(TRIALS)), "a list is still a query"
