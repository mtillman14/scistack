"""A struct-valued table column through ``for_each``: produced by one step,
consumed by the next.

Storage and load are pinned in ``test_struct_table_columns.py``; this pins
the run around them (plan stage 4,
.claude/plan-flatten-struct-table-columns.md). The shape is the one from
scistack-debug.log 2026-12-11: a function returns one table row per gait
cycle, ``distribute`` files each row at its cycle, and ``segmented_data``
holds a struct of one vector per muscle.
"""

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each

SCHEMA = ["subject", "trial", "cycle"]

RECEIVED: list = []


class StRaw(BaseVariable):
    pass


class StSegmented(BaseVariable):
    pass


class StPeak(BaseVariable):
    pass


def _cells(values) -> pd.Series:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


def st_split(raw):
    """Two cycles; the second is one sample long."""
    return pd.DataFrame(
        {
            "side": ["L", "R"],
            "segmented_data": _cells(
                [
                    {"RHAM": np.array([1.0, 2.0, 3.0]) * raw, "RRF": np.array([4.0, 5.0])},
                    {"RHAM": 6.0 * raw, "RRF": 7.0},
                ]
            ),
        }
    )


def st_peak_of_table(seg):
    RECEIVED.append(seg)
    return float(np.max(seg["segmented_data"].iloc[0]["RHAM"]))


def st_peak_of_struct(segmented_data):
    RECEIVED.append(segmented_data)
    return float(np.max(segmented_data["RHAM"]))


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    RECEIVED.clear()
    database = configure_database(tmp_path / "st.duckdb", SCHEMA)
    StRaw.save(2.0, subject="S1", trial="1")
    for_each(
        st_split, {"raw": StRaw}, [StSegmented],
        subject=["S1"], trial=["1"], distribute="cycle",
    )
    yield database
    database.close()
    _scifor.set_schema([])


def _peaks() -> dict:
    frame = StPeak.load(as_df=True)
    return {str(cycle): value for cycle, value in zip(frame["cycle"], frame["data"], strict=True)}


def test_each_distributed_row_stores_one_column_per_field(db):
    assert db.stored_data_column_types("StSegmented_data") == {
        "side": "VARCHAR",
        "segmented_data.RHAM": "DOUBLE[]",
        "segmented_data.RRF": "DOUBLE[]",
    }
    rows = db._duck.fetchall('SELECT COUNT(*) FROM "StSegmented_data"')
    assert rows == [(2,)]


def test_the_next_function_receives_the_table_with_its_struct(db):
    for_each(
        st_peak_of_table, {"seg": StSegmented}, [StPeak],
        subject=["S1"], trial=["1"], cycle=[1, 2],
    )

    assert len(RECEIVED) == 2
    for table in RECEIVED:
        assert isinstance(table, pd.DataFrame)
        assert list(table.columns) == ["side", "segmented_data"]
        assert list(table["segmented_data"].iloc[0]) == ["RHAM", "RRF"]
    assert _peaks() == {"1": 6.0, "2": 12.0}


def test_selecting_the_struct_column_by_its_own_name_gives_the_struct(db):
    for_each(
        st_peak_of_struct, {"segmented_data": StSegmented["segmented_data"]}, [StPeak],
        subject=["S1"], trial=["1"], cycle=[1, 2],
    )

    assert len(RECEIVED) == 2
    assert all(isinstance(value, dict) for value in RECEIVED)
    assert _peaks() == {"1": 6.0, "2": 12.0}


def test_rerunning_the_producing_step_is_skipped_as_up_to_date(db):
    """The record a re-run would save is the one already stored: record ids
    come from the table as returned, not from its stored columns."""
    before = db._duck.fetchall('SELECT COUNT(*) FROM "StSegmented_data"')
    for_each(
        st_split, {"raw": StRaw}, [StSegmented],
        subject=["S1"], trial=["1"], distribute="cycle",
    )

    assert db._duck.fetchall('SELECT COUNT(*) FROM "StSegmented_data"') == before
