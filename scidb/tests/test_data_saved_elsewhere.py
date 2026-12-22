"""Data the newest function did not save is not "not run" (2026-12-21).

``status.location_status`` (the Data view's column) judges a variable as its
newest function writes it. A location holding data from another function, or
saved by hand, read "not run" although a load returns that data. Plan:
``.claude/plan-picker-reads-data-view-status.md`` stage 1.
"""

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.data_view import data_view
from scidb.store.exclusions import exclude_schema, mark_missing_expected


class SeRaw(BaseVariable):
    pass


class SeOut(BaseVariable):
    pass


def se_old(x):
    return x * 2


def se_new(x):
    return x * 3


def se_fragile(x):
    if x > 5:
        raise ValueError("too big")
    return x


def se_split(x):
    return [x, x + 1]


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "se.duckdb", ["subject", "trial"])
    yield database
    database.close()


def _seed(places):
    for i, (s, t) in enumerate(places):
        SeRaw.save(float(i + 1), subject=s, trial=t)


#: Uneven on purpose: S2 has no trial 2.
PLACES = [("S1", "1"), ("S1", "2"), ("S2", "1")]


def _run(fn, subject, **kw):
    for_each(fn, {"x": SeRaw}, [SeOut], subject=[subject], trial=[], **kw)


def _at(vs) -> dict:
    return {tuple(loc.location.values()): loc for loc in vs.locations}



def test_two_functions_write_one_variable(db):
    _seed(PLACES)
    _run(se_old, "S1")
    _run(se_new, "S2")

    at = _at(st.location_status(db, "SeOut"))
    assert at["S1", "1"].state == at["S1", "2"].state == st.PRESENT
    assert "saved by se_old" in at["S1", "1"].detail and "se_new" in at["S1", "1"].detail
    assert at["S1", "1"].record_ids
    assert at["S2", "1"].state == st.PRESENT and at["S2", "1"].detail == ""
    assert at["S2", "2"].state == st.MISSING_INPUT  # nothing is there: still said

    table = data_view(db)["columns"]
    column = next(c for c in table if c["variable"] == "SeOut")
    assert column["footer"] == "3/4"


def test_the_step_itself_still_has_not_run_there(db):
    """The verdict of ``se_new`` (its node's colour) is about its own runs."""
    _seed(PLACES)
    _run(se_old, "S1")
    _run(se_new, "S2")
    verdict = st.step_status(db, "se_new", ["SeOut"])
    assert _at(verdict.outputs[0])["S1", "1"].state == st.NOT_RUN
    assert verdict.needs_running


def test_a_hand_save_beside_a_step(db):
    _seed(PLACES)
    _run(se_old, "S1")
    SeOut.save(9.0, subject="S2", trial="1")

    vs = st.location_status(db, "SeOut")
    loc = _at(vs)["S2", "1"]
    assert loc.state == st.PRESENT and "saved by hand" in loc.detail
    assert vs.unchecked == 1
    rows = data_view(db, variables=["SeOut"], variants={"SeOut": {}})["table"]["rows"]
    assert {r["location_key"] for r in rows if r["values"]} == {
        "subject=S1|trial=1", "subject=S1|trial=2", "subject=S2|trial=1",
    }


@pytest.mark.parametrize("scoped", [True, False])
def test_an_excluded_location_stays_excluded(db, scoped):
    _seed(PLACES)
    _run(se_old, "S1")
    _run(se_new, "S2")
    if scoped:
        mark_missing_expected("SeOut", db=db, subject="S1", trial="1")
    else:
        exclude_schema("sensor fell off", db=db, subject="S1", trial="1")
    at = _at(st.location_status(db, "SeOut"))
    assert at["S1", "1"].state == st.EXCLUDED
    assert at["S1", "2"].state == st.PRESENT


def test_a_failure_of_the_newest_function_is_not_hidden(db):
    SeRaw.save(9.0, subject="S1", trial="1")
    SeRaw.save(1.0, subject="S2", trial="1")
    _run(se_old, "S1")
    for_each(se_fragile, {"x": SeRaw}, [SeOut], subject=[], trial=[])
    loc = _at(st.location_status(db, "SeOut"))["S1", "1"]
    assert loc.state == st.FAILED
    assert loc.record_ids and "saved by se_old" in loc.detail


def test_a_step_that_runs_above_where_the_other_data_is(db):
    """se_split runs per subject and saves per trial. Where it has not run it
    is one location per subject; the other data there is listed per trial."""
    _seed(PLACES)
    SeOut.save(5.0, subject="S1", trial="1")
    SeOut.save(6.0, subject="S1", trial="2")
    whole = type("SeWhole", (BaseVariable,), {})
    whole.save(1.0, subject="S1")
    whole.save(2.0, subject="S2")
    for_each(se_split, {"x": whole}, [SeOut], subject=["S2"], distribute="trial")

    vs = st.location_status(db, "SeOut")
    assert vs.saved_keys == ["subject", "trial"] and vs.keys == ["subject"]
    states = {k: loc.state for k, loc in _at(vs).items()}
    assert states["S1", "1"] == states["S1", "2"] == st.PRESENT
    assert ("S1",) not in states
    column = next(c for c in data_view(db)["columns"] if c["variable"] == "SeOut")
    assert column["cells"]["subject=S1|trial=1"]["state"] == st.PRESENT


def test_the_log_says_who_saved_it(db, caplog):
    _seed(PLACES)
    _run(se_old, "S1")
    _run(se_new, "S2")
    with caplog.at_level("INFO"):
        st.location_status(db, "SeOut")
    assert any("SeOut: 2 location(s) hold data se_new did not save (se_old: 2)" in m for m in caplog.messages)
