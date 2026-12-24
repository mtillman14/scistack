"""What a run with a wrong data folder must not leave behind (2026-12-21).

The gait project was opened on a Mac with its data folder still on ``Y:``. The
EMG loader tried 150 combinations and failed at each. After the folder was
corrected, all 14 files loaded, yet RawEMG stayed red at 20 places that never
had a file, while RawXSENS beside it, with the same files, was clean.
"""

import logging

import pytest

from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.run_report import run_report
from scidb.provenance.run_summary import run_summaries
from scidb.provenance.state import clear_discovery_cache
from scidb.store.key_roles import set_key_roles, set_ragged_shared
from scidb.store.variant_delete import delete_variant
from scifor import PathInput
from scifor.failures import SetupError


class OfRaw(BaseVariable):
    pass


class OfOther(BaseVariable):
    pass


class OfSplit(BaseVariable):
    pass


def of_load(path):
    return float(open(path).read())


def of_split(x):
    return x


@pytest.fixture
def db(tmp_path):
    clear_discovery_cache()
    database = configure_database(tmp_path / "of.duckdb", ["subject", "trial", "cycle"])
    set_key_roles(database, planning=["subject"], ragged=["trial", "cycle"])
    yield database
    database.close()
    clear_discovery_cache()


@pytest.fixture
def data(tmp_path):
    """S1 has trials 1-2, S2 only trial 1."""
    root = tmp_path / "data"
    for s, t in (("S1", "1"), ("S1", "2"), ("S2", "1")):
        (root / s).mkdir(parents=True, exist_ok=True)
        (root / s / f"{t}.txt").write_text("1.0")
    return root


def _load(root, **keys):
    clear_discovery_cache()
    pi = PathInput("{subject}/{trial}.txt", root_folder=str(root), name="of_path")
    for_each(of_load, {"path": pi}, [OfRaw], **(keys or {"subject": [], "trial": []}))
    clear_discovery_cache()


def _states(db, variable=OfRaw):
    return {
        (x.location["subject"], x.location.get("trial", "(all)")): x.state
        for x in st.location_status(db, variable).locations
    }


GRID = {"subject": ["S1", "S2"], "trial": ["1", "2", "3"]}


def _fail_everywhere(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    _load(empty, **GRID)


@pytest.mark.parametrize("shared", [True, False])
def test_a_failure_where_there_is_no_file_is_not_shown(db, data, tmp_path, caplog, shared):
    set_ragged_shared(db, shared)
    for t in "123":  # other data names every trial, as the gait project's did
        for s in ("S1", "S2"):
            OfOther.save(1.0, subject=s, trial=t)
    _fail_everywhere(tmp_path)
    assert db._duck.fetchall("SELECT count(*) FROM _run_outcome WHERE outcome = 'failed'") == [(6,)]

    with caplog.at_level(logging.INFO):
        _load(data)
        states = _states(db)
    assert st.FAILED not in states.values(), states
    assert [k for k, s in states.items() if s == st.PRESENT] == [("S1", "1"), ("S1", "2"), ("S2", "1")]
    assert (("S1", "3") in states) is shared, states
    assert "old failure(s) not shown" in caplog.text


def test_a_failure_stays_while_its_file_is_there(db, data):
    OfOther.save(1.0, subject="S2", trial="1")
    (data / "S2" / "1.txt").write_text("not a number")
    _load(data)
    assert _states(db)[("S2", "1")] == st.FAILED


def test_failures_stay_when_no_file_can_be_found_at_all(db, data):
    """Nothing found looks the same as a broken path or an unplugged drive:
    then nothing is known about the files, so no failure is hidden."""
    OfOther.save(1.0, subject="S2", trial="1")
    (data / "S2" / "1.txt").write_text("not a number")
    _load(data)
    for f in data.rglob("*.txt"):
        f.unlink()
    clear_discovery_cache()
    assert _states(db)[("S2", "1")] == st.FAILED


@pytest.mark.parametrize("folder", ["Y:\\Lab\\Participants", "{no_such_root}/data", "gone"])
def test_a_missing_data_folder_refuses_the_run(db, tmp_path, folder):
    OfOther.save(1.0, subject="S1", trial="1")
    root = str(tmp_path / folder) if folder == "gone" else folder
    with pytest.raises(SetupError, match="Nothing was run.*of_path"):
        _load(root)
    # The run is stored with its reason (docs/claude/run-report.md), and leaves
    # no failure at any location: nothing turns red.
    run = run_summaries(db._duck, "of_load", limit=1)[0]
    outcomes = run_report(db, run.run_id).to_dict()["outcomes"]
    assert {t["tile"]: t["count"] for t in outcomes["tiles"] if t["count"]} == {"ended_early": 1}
    assert db._duck.fetchall("SELECT DISTINCT outcome FROM _run_outcome") == [("not_reached",)]
    assert st.FAILED not in _states(db).values()


def test_deleted_records_with_a_blank_key_are_not_planned_or_run(db):
    """20 deleted SegmentedXSENS records with no cycle kept 11 locations in the
    plan, and every run of the next step tried them ("13 no data")."""
    for t in "12":
        OfSplit.save(1.0, subject="S1", trial=t)
    delete_variant(db, [{"location": {"subject": "S1"}}], "saved without a cycle")
    for t in "12":
        for c in "12":
            OfSplit.save(1.0, subject="S1", trial=t, cycle=c)

    planned = st.planned_locations(db, ["subject", "trial", "cycle"], variables=["OfSplit"])
    assert len(planned) == 4, planned
    calls = []

    def of_count(x):
        calls.append(x)
        return x

    result = for_each(of_count, {"x": OfSplit}, [OfOther], subject=[], trial=[], cycle=[])
    assert len(calls) == 4
    assert len(result) == 4


def test_a_live_record_with_a_blank_key_is_still_planned(db):
    OfSplit.save(1.0, subject="S1", trial="1")
    OfSplit.save(1.0, subject="S1", trial="2", cycle="1")
    planned = st.planned_locations(db, ["subject", "trial", "cycle"], variables=["OfSplit"])
    assert {"subject": "S1", "trial": "1", "cycle": None} in planned
