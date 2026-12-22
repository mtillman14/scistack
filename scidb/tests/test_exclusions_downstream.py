"""An exclusion of one variable reaches everything computed from it.

Design: docs/claude/pipeline-status.md, "Scoped exclusions". The rule's owner
is ``scidb.store.exclusions.governing_exclusions``.
"""

import itertools

import numpy as np
import pytest
from scidb.provenance import status as st
from scidb.provenance.state import check_node_state
from scidb.store import exclusions as ex

from scidb import BaseVariable, Fixed, configure_database, for_each

SCHEMA = ["subject", "trial"]


class EdRaw(BaseVariable):
    pass


class EdMid(BaseVariable):
    pass


class EdEnd(BaseVariable):
    pass


class EdOther(BaseVariable):
    pass


class EdJoin(BaseVariable):
    pass


class EdMean(BaseVariable):
    pass


class EdNorm(BaseVariable):
    pass


class EdLast(BaseVariable):
    pass


def ed_mid(x):
    return x + 1.0


def ed_end(x):
    return x * 2.0


def ed_join(a, b):
    return a + b


def ed_two(x):
    return x, x + 1.0


def ed_glue(table):
    return table


def ed_from_table(x):
    return float(x.select_dtypes("number").iloc[0, 0])


READ: list = []


def ed_mean(x):
    READ.append(len(np.atleast_1d(np.asarray(x)).ravel()))
    return 1.0  # constant on purpose: the VALUE never tells the runs apart


def ed_norm(x, mean):
    return x / mean


def ed_last(x):
    return x


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    READ.clear()
    database = configure_database(tmp_path / "ed.duckdb", SCHEMA)
    # Uneven on purpose: S2 has one trial fewer.
    for s, t in (("S1", "1"), ("S1", "2"), ("S1", "3"), ("S2", "1"), ("S2", "2")):
        EdRaw.save(float(t), subject=s, trial=t)
        EdOther.save(10.0, subject=s, trial=t)
    yield database
    database.close()


def _each(fn, inputs, outputs, **kw):
    for_each(fn, inputs, outputs, subject=[], trial=[], **kw)


def _chain():
    _each(ed_mid, {"x": EdRaw}, [EdMid])
    _each(ed_end, {"x": EdMid}, [EdEnd])


def _out(db, name, subject="S1", trial="3", **kw):
    (e,) = ex.governing_exclusions(
        [{"subject": subject, "trial": trial}], SCHEMA, db, outputs=[name], **kw
    )
    return e


def _exclude(db, variable, subject="S1", trial="3"):
    ex.exclude_schema("bad", db=db, variable=variable, subject=subject, trial=trial)


def _include(db, variable, subject="S1", trial="3"):
    ex.include_schema("fine", db=db, variable=variable, subject=subject, trial=trial)


def _states(db, fn, output):
    v = st.step_status(db, fn, [output])
    return v, {tuple(loc.location.values()): loc for loc in v.outputs[0].locations}


class TestTheRule:
    def test_it_carries_past_the_next_step(self, db):
        _chain()
        _exclude(db, EdRaw)
        e = _out(db, "EdEnd")
        assert e.inherited_from("EdEnd") == "EdRaw"
        assert e.via == ("EdMid", "EdRaw")
        assert "inherited from EdRaw" in e.describe("EdEnd")
        assert _out(db, "EdEnd", trial="2") is None
        assert _out(db, "EdOther") is None, "a variable not made from it is untouched"

    def test_removing_it_clears_everything_below(self, db):
        _chain()
        _exclude(db, EdRaw)
        _include(db, EdRaw)
        assert _out(db, "EdMid") is None and _out(db, "EdEnd") is None

    def test_an_include_partway_stops_it_there(self, db):
        _chain()
        _each(ed_last, {"x": EdEnd}, [EdLast])
        _exclude(db, EdRaw)
        _include(db, EdEnd)
        assert _out(db, "EdMid") is not None
        assert _out(db, "EdEnd") is None
        assert _out(db, "EdLast") is None

    def test_an_include_for_everything_does_not_stop_it(self, db):
        """It only cancels an exclusion for everything."""
        _chain()
        ex.exclude_schema("all", db=db, subject="S1", trial="3")
        ex.include_schema("all fine", db=db, subject="S1", trial="3")
        _exclude(db, EdRaw)
        assert _out(db, "EdEnd") is not None

    def test_one_bad_input_of_two_is_enough(self, db):
        _chain()
        _each(ed_join, {"a": EdEnd, "b": EdOther}, [EdJoin])
        _exclude(db, EdRaw)
        assert _out(db, "EdJoin").scope == "EdRaw"

    def test_a_step_that_never_ran_uses_its_declared_inputs(self, db):
        _each(ed_mid, {"x": EdRaw}, [EdMid])
        _exclude(db, EdRaw)
        assert _out(db, "EdEnd") is None, "nothing says yet what EdEnd is made from"
        assert _out(db, "EdEnd", inputs=["EdMid"]) is not None

    def test_an_old_wiring_does_not_count(self, db):
        """EdMid was made from EdOther once; every current EdMid is from EdRaw."""
        from scidb.provenance.query import direct_input_types

        _each(ed_mid, {"x": EdOther}, [EdMid])
        old = [r for (r,) in db._duck.fetchall("SELECT record_id FROM _record WHERE type = 'EdMid'")]
        _each(ed_mid, {"x": EdRaw}, [EdMid])
        from scidb.store.variant_delete import delete_variant

        delete_variant(db, [{"variable": "EdMid", "record_ids": old}], "old wiring")
        assert direct_input_types(db._duck)["EdMid"] >= {"EdRaw"}
        assert direct_input_types(db._duck, current_only=True)["EdMid"] == {"EdRaw"}
        _exclude(db, EdOther)
        assert _out(db, "EdMid") is None

    def test_a_bad_trial_behind_a_mean_spares_the_other_trials(self, db):
        """Going up through a subject-level mean drops the trial key: EdOther's
        trial 3 divided by that mean is not itself bad."""
        for_each(ed_mean, {"x": EdRaw}, [EdMean], subject=[])
        _each(ed_norm, {"x": EdOther, "mean": EdMean}, [EdNorm])
        _exclude(db, EdRaw)
        assert _out(db, "EdMean") is None
        assert _out(db, "EdNorm") is None
        ex.exclude_schema("whole subject", db=db, variable=EdRaw, subject="S2")
        assert _out(db, "EdNorm", subject="S2", trial="1") is not None

    def test_any_excluded_output_skips_a_step_with_two(self, db):
        _exclude(db, EdMid)
        _each(ed_two, {"x": EdRaw}, [EdMid, EdEnd])
        assert db.find_record_id(EdEnd, {"subject": "S1", "trial": "3"}) is None
        assert db.find_record_id(EdEnd, {"subject": "S1", "trial": "2"}) is not None

    def test_glue_joins_only_its_own_source(self, db):
        """Every glue record has the type ``__glue__``: read by type alone, a bad
        EdOther would exclude what is made from a glued EdRaw."""
        from scidb.provenance.query import direct_input_types
        from scidb.run.glue import GlueSpec

        glue = GlueSpec(name="ed_glue", fn=ed_glue)
        _each(ed_from_table, {"x": EdRaw}, [EdMid], glue={"x": glue}, as_table=True)
        _each(ed_from_table, {"x": EdOther}, [EdEnd], glue={"x": glue}, as_table=True)
        assert direct_input_types(db._duck, current_only=True) == {
            "EdMid": {"EdRaw"}, "EdEnd": {"EdOther"},
        }
        _exclude(db, EdOther)
        assert _out(db, "EdEnd") is not None
        assert _out(db, "EdMid") is None


def _old_rule(combo, rows, variables):
    """governing_exclusions before 2026-12-22: any scope, one step."""
    for s in [None, *variables]:
        o = ex.most_specific_match([o for o in rows if o.variable in (None, s)], combo)
        if o is not None and not o.included:
            return True
    return False


def test_the_old_and_new_rule_agree_over_one_step(db):
    """Every pair of rows (global / input / output, excluded or included, at the
    trial or the subject), asked of a step EdRaw -> EdMid. The one allowed
    difference: an include on the OUTPUT now wins (user decision D1)."""
    from datetime import datetime, timedelta

    now = datetime(2026, 1, 1)
    kinds = list(itertools.product((None, "EdRaw", "EdMid"), (True, False), ("S1", "S1/3")))
    combo = {"subject": "S1", "trial": "3"}
    differ = []
    for pair in itertools.product(kinds, kinds):
        rows = [
            ex.Override(
                dict(zip(SCHEMA, where.split("/"))), included, "r", now + timedelta(seconds=i), scope
            )
            for i, (scope, included, where) in enumerate(pair)
        ]
        new = ex._Rule(db, rows, SCHEMA).excluded("EdMid", combo, ["EdRaw"]) is not None
        if new != _old_rule(combo, rows, ["EdMid", "EdRaw"]):
            differ.append(pair)
            assert not new, f"newly excluded: {pair}"
            assert any(s == "EdMid" and inc for s, inc, _w in pair), pair
    assert differ, "the allowed difference is reachable"


class TestTheRunAndItsStatus:
    def test_the_last_step_reads_excluded_and_a_run_skips_it(self, db):
        _exclude(db, EdRaw)
        _chain()
        for fn, out in ((ed_mid, EdMid), (ed_end, EdEnd)):
            v, at = _states(db, fn, out)
            assert at[("S1", "3")].state == st.EXCLUDED
            assert at[("S1", "3")].exclusion["inherited_from"] == "EdRaw"
            assert not v.needs_running
            assert at[("S2", "2")].state == st.PRESENT

    def test_an_include_partway_lets_the_step_run_on_its_input(self, db):
        _each(ed_mid, {"x": EdRaw}, [EdMid])
        _exclude(db, EdRaw)
        _each(ed_end, {"x": EdMid}, [EdEnd])
        assert db.find_record_id(EdEnd, {"subject": "S1", "trial": "3"}) is None
        _include(db, EdEnd)
        assert _states(db, ed_end, EdEnd)[1][("S1", "3")].state != st.EXCLUDED
        _each(ed_end, {"x": EdMid}, [EdEnd])
        assert db.find_record_id(EdEnd, {"subject": "S1", "trial": "3"}) is not None

    def test_including_what_is_not_excluded_is_still_refused(self, db):
        _chain()
        with pytest.raises(ValueError, match="already included"):
            _include(db, EdEnd)
        assert ex.mark_present_expected(EdEnd, db=db, subject="S1", trial="3") is False
        _exclude(db, EdRaw)
        assert ex.mark_present_expected(EdEnd, db=db, subject="S1", trial="3") is True


class TestAverages:
    def _mean(self):
        READ.clear()
        for_each(ed_mean, {"x": EdRaw}, [EdMean], subject=[])
        return sorted(READ)

    def _check(self, db, fn, out, state, node):
        v, at = _states(db, fn, out)
        assert at[("S1",)].state == state, at[("S1",)].detail
        assert v.needs_running == (state != st.PRESENT)
        assert check_node_state(fn, [out], db=db)["state"] == node
        return at

    @pytest.mark.parametrize("variable", [EdRaw, None])
    def test_an_excluded_trial_is_not_averaged(self, db, variable):
        _exclude(db, variable)
        assert self._mean() == [2, 2]
        self._check(db, ed_mean, EdMean, st.PRESENT, "green")

    def test_out_of_date_after_each_change_and_fresh_after_each_run(self, db):
        """Run, change one thing, check, run, check; also the step BELOW."""
        def last():
            for_each(ed_last, {"x": EdMean}, [EdLast], subject=[])

        assert self._mean() == [2, 3]
        last()
        for change, rerun_reads in ((_exclude, 2), (_include, 3), (_exclude, 2)):
            change(db, EdRaw)
            at = self._check(db, ed_mean, EdMean, st.OUTDATED, "red")
            assert at[("S1",)].outdated_by == st.INPUTS_CHANGED
            assert at[("S2",)].state == st.PRESENT, "S2 did not change"
            assert _states(db, ed_last, EdLast)[1][("S1",)].state == st.OUTDATED
            assert self._mean() == [rerun_reads], "only S1 is computed again"
            last()
            self._check(db, ed_mean, EdMean, st.PRESENT, "green")
            self._check(db, ed_last, EdLast, st.PRESENT, "green")

    def test_it_reaches_an_average_two_steps_down(self, db):
        _chain()
        _exclude(db, EdRaw)
        READ.clear()
        for_each(ed_mean, {"x": EdEnd}, [EdMean], subject=[])
        assert sorted(READ) == [2, 2]

    def test_a_fixed_input_still_reads_the_location_it_names(self, db):
        _exclude(db, EdOther, trial="1")
        self._mean()
        for_each(ed_join, {"a": EdMean, "b": Fixed(EdOther, trial="1")}, [EdJoin], subject=[])
        assert db.find_record_id(EdJoin, {"subject": "S1"}) is not None
