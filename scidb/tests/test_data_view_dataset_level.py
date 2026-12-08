"""The data view of a step that runs ONCE, over the whole dataset.

The bug (2026-12-08, Best Player e2e journey, Phase 1 C2): a loader run with
no keys (``for_each(load, {"csv_path": ...}, [GameStats])``) returns a table
whose key columns split it into one record per (player, game). The data view
showed footer 0/1 and "not run", and the GUI canvas showed the step "○ not
run" right after a successful run. ``status._project`` read a record's
location at the step's keys; with no keys, ``all(...)`` over nothing was
True, so no record ever landed on the dataset location, which then read
"not run" and was never split into its saved locations.

``TestDataViewSavedLevel`` (test_pipeline_status.py) covers a step that runs
at some keys and saves deeper (``distribute``); this covers the dataset level.
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.data_view import data_view
from scifor.project import schema_order


class DvGameStats(BaseVariable):
    pass


class DvSummary(BaseVariable):
    pass


#: Two players: P1 played both games, P2 only the first.
ROWS = [("P1", "G1", 3, 4), ("P1", "G2", 2, 5), ("P2", "G1", 1, 2)]


def dv_load(csv_path):
    return pd.read_csv(csv_path)


def dv_total(table):
    return float(pd.DataFrame(table)["made"].sum())


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    pd.DataFrame(ROWS, columns=["player", "game", "made", "attempted"]).to_csv(
        tmp_path / "stats.csv", index=False
    )
    database = configure_database(tmp_path / "dv.duckdb", ["player", "game"])
    yield database
    database.close()


def _load_once():
    for_each(dv_load, {"csv_path": "stats.csv"}, [DvGameStats])


def test_a_dataset_level_loader_lists_every_saved_row(db):
    _load_once()
    (col,) = data_view(db, ["DvGameStats"])["columns"]
    assert col["run_keys"] == [], "the step runs once"
    assert col["keys"] == ["player", "game"], "its records carry both keys"
    present = {k for k, c in col["cells"].items() if c["state"] == st.PRESENT}
    assert present == {"player=P1|game=G1", "player=P1|game=G2", "player=P2|game=G1"}, col["cells"]


def test_the_missing_game_is_missing_and_the_footer_counts_rows(db):
    _load_once()
    (col,) = data_view(db, ["DvGameStats"])["columns"]
    assert col["cells"]["player=P2|game=G2"]["state"] == st.MISSING
    assert col["footer"] == "3/4", "3 rows saved of the 4 player x game locations"


def test_the_step_is_not_reported_as_never_run(db):
    _load_once()
    (col,) = data_view(db, ["DvGameStats"])["columns"]
    assert col["counts"][st.NOT_RUN] == 0, col["counts"]


def test_a_dataset_level_output_stays_one_cell(db):
    """A step that runs once and saves once, at the dataset level."""
    _load_once()
    for_each(dv_total, {"table": DvGameStats}, [DvSummary])
    (col,) = data_view(db, ["DvSummary"])["columns"]
    assert col["keys"] == col["run_keys"] == []
    assert [c["state"] for c in col["cells"].values()] == [st.PRESENT], col["cells"]
    assert col["footer"] == "1/1"
