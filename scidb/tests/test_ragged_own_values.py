"""A ragged key: each variable is expected only at values of its own.

Until 2026-12-31 a project could also expect a value found in any variable in
all of them; crossed trials inside planning conditions say that instead
(``test_lost_trials_are_reported_with_crossed_trials``).
Uneven on purpose: RsMat has trials 1-4 for S1, RsEmg only 1-2.
"""

import shutil
from pathlib import Path

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.state import clear_discovery_cache
from scidb.store.key_roles import set_key_roles
from scifor import PathInput


class RsMat(BaseVariable):
    pass


class RsEmg(BaseVariable):
    pass


class RsOut(BaseVariable):
    pass


def rs_scale(x):
    return x * 2


def rs_pair(a, b):
    return a + b


def rs_fragile(x):
    if x > 50:
        raise ValueError("too big")
    return x


def rs_load(path):
    return float(Path(path).read_text())


@pytest.fixture
def db(tmp_path):
    clear_discovery_cache()
    database = configure_database(tmp_path / "rs.duckdb", ["subject", "trial"])
    set_key_roles(database, planning=["subject"], ragged=["trial"])
    yield database
    database.close()
    clear_discovery_cache()


def _seed():
    for t in "1234":
        RsMat.save(1.0, subject="S1", trial=t)
    for t in "12":
        RsEmg.save(1.0, subject="S1", trial=t)


def _states(db, variable) -> dict:
    return {
        (loc.location["subject"], loc.location.get("trial", "(all)")): loc.state
        for loc in st.location_status(db, variable).locations
    }


def test_a_variable_is_expected_only_at_its_own_trials(db):
    _seed()
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    assert _states(db, "RsOut") == {("S1", "1"): st.PRESENT, ("S1", "2"): st.PRESENT}
    assert set(_states(db, "RsEmg")) == {("S1", "1"), ("S1", "2")}
    # An input that gains a trial is asked for.
    RsEmg.save(1.0, subject="S1", trial="3")
    assert _states(db, "RsOut")[("S1", "3")] in (st.NEW, st.NOT_RUN)


def test_two_inputs_only_where_both_have_data(db):
    _seed()
    for_each(rs_pair, {"a": RsMat, "b": RsEmg}, [RsOut], subject=["S1"], trial=["1"])
    got = _states(db, "RsOut")
    assert set(got) == {("S1", "1"), ("S1", "2")} and got[("S1", "2")] == st.NOT_RUN


def test_two_uses_reading_different_variables_keep_both_ones_trials(db):
    _seed()
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=["S1"], trial=["1"])
    for_each(rs_scale, {"x": RsMat}, [RsOut], subject=["S1"], trial=["1"])
    assert set(_states(db, "RsOut")) == {("S1", t) for t in "1234"}


def test_a_failed_trial_stays_failed(db, tmp_path):
    """It saved nothing, so "where it has data" alone would hide it. The
    input is then cleared at that trial, so only the failure names it."""
    RsEmg.save(1.0, subject="S1", trial="1")
    RsEmg.save(99.0, subject="S1", trial="2")
    for_each(rs_fragile, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    assert _states(db, "RsOut")[("S1", "2")] == st.FAILED
    own = st._own_values(db, "RsOut", ["subject", "trial"], failures=st._failures(
        db._duck, ["subject", "trial"], "RsOut", st._resolve_step(db, "rs_fragile", ["RsOut"], None, None, None, None)))
    assert own({"subject": "S1", "trial": "2"}, ["trial"]), "the failure alone keeps it"
    assert not own({"subject": "S1", "trial": "9"}, ["trial"])


def test_the_step_after_a_failed_trial_does_not_expect_it(db):
    """The failure is reported once, at the step that failed. The step after
    it has no input there, so the trial is none of its own."""
    RsMat.save(1.0, subject="S1", trial="1")
    RsMat.save(99.0, subject="S1", trial="2")
    for_each(rs_fragile, {"x": RsMat}, [RsEmg], subject=[], trial=[])
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    assert _states(db, "RsEmg")[("S1", "2")] == st.FAILED
    v = st.step_status(db, rs_scale, [RsOut])
    assert (v.word, v.present, v.counted) == (st.SUCCEEDED, 1, 1)
    set_key_roles(db, planning=["subject"])
    v = st.step_status(db, rs_scale, [RsOut])
    assert v.state_counts[st.MISSING_INPUT] == 1, "crossed: the step after says so too"


def test_a_step_that_never_ran_is_expected_where_its_input_has_data(db):
    _seed()
    v = st.step_status(db, rs_scale, [RsOut], inputs={"x": RsEmg}, level=["subject", "trial"])
    assert v.needs_running and (v.present, v.counted) == (0, 2), v.status_line()


def test_a_loader_owes_its_waiting_files_and_nothing_else(db, tmp_path):
    root = tmp_path / "files"

    def files(*names):
        for n in names:
            (root / n).parent.mkdir(parents=True, exist_ok=True)
            (root / n).write_text("1.0")
        clear_discovery_cache()

    files("S1/1.txt", "S1/2.txt")
    pi = PathInput("{subject}/{trial}.txt", root_folder=str(root), name="{subject}/{trial}.txt")
    for_each(rs_load, {"path": pi}, [RsOut], subject=[], trial=[])
    for t in "1234":
        RsMat.save(1.0, subject="S1", trial=t)
        RsMat.save(1.0, subject="S2", trial=t)
    clear_discovery_cache()
    got = _states(db, "RsOut")
    assert got == {("S1", "1"): st.PRESENT, ("S1", "2"): st.PRESENT, ("S2", "(all)"): st.MISSING_INPUT}, (
        "a subject with no data at all still shows"
    )
    files("S1/3.txt", "S2/1.txt")
    got = _states(db, "RsOut")
    assert set(got) == {("S1", "1"), ("S1", "2"), ("S1", "3"), ("S2", "1")}
    assert {got[("S1", "3")], got[("S2", "1")]} <= {st.NEW, st.NOT_RUN}
    shutil.rmtree(root)
    clear_discovery_cache()
    assert _states(db, "RsOut")[("S1", "1")] == st.PRESENT


def test_the_step_verdict_follows(db):
    _seed()
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    v = st.step_status(db, rs_scale, [RsOut])
    assert not v.reasons and not v.needs_running


def test_lost_trials_are_reported_with_crossed_trials(tmp_path):
    """Two instruments record the same trials, whose count differs between
    conditions: planning subject and session, trial left crossed. S1 pre lost
    RsEmg's trial 3, and S1 post never had one."""
    clear_discovery_cache()
    db = configure_database(tmp_path / "lost.duckdb", ["subject", "session", "trial"])
    set_key_roles(db, planning=["subject", "session"])
    for session, trials in (("pre", "123"), ("post", "12")):
        for t in trials:
            RsMat.save(1.0, subject="S1", session=session, trial=t)
            if (session, t) != ("pre", "3"):
                RsEmg.save(1.0, subject="S1", session=session, trial=t)

    def absent():
        found = st.location_status(db, "RsEmg").locations
        return [tuple(x.location.values()) for x in found if x.state != st.PRESENT]

    assert absent() == [("S1", "pre", "3")]
    set_key_roles(db, planning=["subject", "session"], ragged=["trial"])
    assert absent() == [], "ragged: uneven is normal"
    db.close()
    clear_discovery_cache()
