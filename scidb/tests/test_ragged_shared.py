"""Ragged values shared across variables, or each variable's own (2026-12-21).

``key_roles.ragged_shared``. Plan: ``.claude/plan-ragged-trials-toggle.md``.
Uneven on purpose: RsMat has trials 1-4 for S1, RsEmg only 1-2.
"""

import shutil
from pathlib import Path

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.state import clear_discovery_cache
from scidb.store.key_roles import ragged_shared, set_key_roles, set_ragged_shared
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


def test_on_by_default_and_stored(db):
    assert ragged_shared(db) is True
    assert set_ragged_shared(db, True) is False, "writing the current value writes nothing"
    assert set_ragged_shared(db, False) is True and ragged_shared(db) is False
    assert set_ragged_shared(db, True) is True and ragged_shared(db) is True


def test_a_variable_is_expected_only_at_its_own_trials(db):
    _seed()
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    assert len(_states(db, "RsOut")) == 4, "shared: trials 3 and 4 come from RsMat"
    set_ragged_shared(db, False)
    assert _states(db, "RsOut") == {("S1", "1"): st.PRESENT, ("S1", "2"): st.PRESENT}
    assert set(_states(db, "RsEmg")) == {("S1", "1"), ("S1", "2")}
    # An input that gains a trial is asked for.
    RsEmg.save(1.0, subject="S1", trial="3")
    assert _states(db, "RsOut")[("S1", "3")] in (st.NEW, st.NOT_RUN)


def test_two_inputs_only_where_both_have_data(db):
    _seed()
    for_each(rs_pair, {"a": RsMat, "b": RsEmg}, [RsOut], subject=["S1"], trial=["1"])
    set_ragged_shared(db, False)
    got = _states(db, "RsOut")
    assert set(got) == {("S1", "1"), ("S1", "2")} and got[("S1", "2")] == st.NOT_RUN


def test_two_uses_reading_different_variables_keep_both_ones_trials(db):
    _seed()
    for_each(rs_scale, {"x": RsEmg}, [RsOut], subject=["S1"], trial=["1"])
    for_each(rs_scale, {"x": RsMat}, [RsOut], subject=["S1"], trial=["1"])
    set_ragged_shared(db, False)
    assert set(_states(db, "RsOut")) == {("S1", t) for t in "1234"}


def test_a_failed_trial_stays_failed(db, tmp_path):
    """It saved nothing, so "where it has data" alone would hide it. The
    input is then cleared at that trial, so only the failure names it."""
    RsEmg.save(1.0, subject="S1", trial="1")
    RsEmg.save(99.0, subject="S1", trial="2")
    for_each(rs_fragile, {"x": RsEmg}, [RsOut], subject=[], trial=[])
    set_ragged_shared(db, False)
    assert _states(db, "RsOut")[("S1", "2")] == st.FAILED
    own = st._own_values(db, "RsOut", ["subject", "trial"], failures=st._failures(
        db._duck, ["subject", "trial"], "RsOut", st._resolve_step(db, "rs_fragile", ["RsOut"], None, None, None, None)))
    assert own({"subject": "S1", "trial": "2"}, ["trial"]), "the failure alone keeps it"
    assert not own({"subject": "S1", "trial": "9"}, ["trial"])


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
    set_ragged_shared(db, False)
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
    assert any(r.kind == st.MISSING_INPUT for r in st.step_status(db, rs_scale, [RsOut]).reasons)
    set_ragged_shared(db, False)
    v = st.step_status(db, rs_scale, [RsOut])
    assert not v.reasons and not v.needs_running
