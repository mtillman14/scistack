"""A table with a struct-valued column: stored one column per field, loaded
back with the struct.

The storage rule is sciduckdb's (sciduckdb/tests/test_struct_table_columns.py);
this pins scidb's save and load around it. History: scistack-debug.log
2026-12-11, SegmentedEMG.segmented_data was stored as JSON and could not be
plotted. Plan: .claude/plan-flatten-struct-table-columns.md
"""

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database

SCHEMA = ["subject", "trial"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_struct_table_columns.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


class SegmentedEmg(BaseVariable):
    """Records are tables; ``segmented_data`` holds a struct per row."""


def _cells(values) -> pd.Series:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


def _table(scale: float = 1.0) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "side": ["L", "R"],
            "segmented_data": _cells(
                [
                    {"RHAM": np.array([1.0, 2.0, 3.0]) * scale, "RRF": np.array([4.0, 5.0])},
                    {"RHAM": np.array([6.0, 7.0]) * scale, "RRF": np.array([8.0, 9.0, 10.0])},
                ]
            ),
        }
    )


def _assert_same_table(loaded: pd.DataFrame, expected: pd.DataFrame) -> None:
    assert list(loaded.columns) == ["side", "segmented_data"]
    assert list(loaded["side"]) == list(expected["side"])
    for got, want in zip(loaded["segmented_data"], expected["segmented_data"], strict=True):
        assert list(got) == list(want)
        for field in want:
            np.testing.assert_array_equal(got[field], want[field])


def _stored_types(db) -> dict:
    return db.stored_data_column_types("SegmentedEmg_data")


def test_a_single_save_stores_one_column_per_field(db):
    SegmentedEmg.save(_table(), subject=1, trial=1)

    assert _stored_types(db) == {
        "side": "VARCHAR",
        "segmented_data.RHAM": "DOUBLE[]",
        "segmented_data.RRF": "DOUBLE[]",
    }


def test_a_single_save_loads_back_with_the_struct(db):
    SegmentedEmg.save(_table(), subject=1, trial=1)

    _assert_same_table(SegmentedEmg.load(subject=1, trial=1).data, _table())


def test_a_batch_save_stores_and_loads_the_same_way(db):
    db.save_batch(
        SegmentedEmg,
        [(_table(1.0), {"subject": 1, "trial": 1}), (_table(2.0), {"subject": 2, "trial": 1})],
    )

    assert list(_stored_types(db)) == ["side", "segmented_data.RHAM", "segmented_data.RRF"]
    _assert_same_table(SegmentedEmg.load(subject=1, trial=1).data, _table(1.0))
    _assert_same_table(SegmentedEmg.load(subject=2, trial=1).data, _table(2.0))


def test_single_and_batch_saves_of_one_table_are_one_record(db):
    single = SegmentedEmg.save(_table(), subject=1, trial=1)
    batch = db.save_batch(SegmentedEmg, [(_table(), {"subject": 1, "trial": 1})])

    assert batch == [single]


def test_the_bulk_load_rebuilds_the_struct_too(db):
    """In bulk, not record by record: until 2026-12-11 a struct column sent
    the whole variable to the per-record fallback."""
    SegmentedEmg.save(_table(), subject=1, trial=1)

    assert db._bulk_load_fallback_reason(SegmentedEmg, db.get_dtype_meta("SegmentedEmg")) is None
    packed = db.load_all_as_df(SegmentedEmg, layout="packed")
    _assert_same_table(packed["data"].iloc[0], _table())

    spread = db.load_all_as_df(SegmentedEmg, layout="spread")
    assert "segmented_data" in spread.columns
    assert not any(str(c).startswith("segmented_data.") for c in spread.columns)
    _assert_same_table(spread[["side", "segmented_data"]], _table())
    assert db.data_column_names(SegmentedEmg) == ["side", "segmented_data"]


def test_the_bulk_load_of_many_records_matches_the_per_record_load(db):
    """Each record's rows keep their own structs when the fold-back runs over
    every record's rows at once."""
    db.save_batch(
        SegmentedEmg,
        [(_table(float(s)), {"subject": s, "trial": 1}) for s in (1, 2, 3)],
    )

    packed = db.load_all_as_df(SegmentedEmg, layout="packed")
    assert len(packed) == 3
    for _, row in packed.iterrows():
        subject = int(row["subject"])
        _assert_same_table(row["data"], SegmentedEmg.load(subject=subject, trial=1).data)
        _assert_same_table(row["data"], _table(float(subject)))

    spread = db.load_all_as_df(SegmentedEmg, layout="spread", stringify_schema=True)
    for subject in (1, 2, 3):
        rows = spread[spread["subject"] == str(subject)].reset_index(drop=True)
        _assert_same_table(rows[["side", "segmented_data"]], _table(float(subject)))


def test_a_second_save_into_the_same_columns_is_accepted(db):
    SegmentedEmg.save(_table(1.0), subject=1, trial=1)
    SegmentedEmg.save(_table(3.0), subject=1, trial=2)

    _assert_same_table(SegmentedEmg.load(subject=1, trial=2).data, _table(3.0))


# ---------------------------------------------------------------------------
# One-sample rows beside full ones (plan stage 3)
# ---------------------------------------------------------------------------


def _one_row(rham) -> pd.DataFrame:
    return pd.DataFrame({"side": ["L"], "segmented_data": _cells([{"RHAM": rham}])})


def test_a_field_holding_a_number_in_some_rows_and_a_vector_in_others(db):
    """scistack-debug.log 2026-12-11: 39 of 44 gait cycles were one sample
    long, so their fields arrived as numbers beside ~1600-sample vectors."""
    db.save_batch(
        SegmentedEmg,
        [
            (_one_row(0.0147), {"subject": 1, "trial": 1}),
            (_one_row(np.array([1.0, 2.0, 3.0])), {"subject": 1, "trial": 2}),
            (_one_row(0.0112), {"subject": 1, "trial": 3}),
        ],
    )

    assert _stored_types(db) == {"side": "VARCHAR", "segmented_data.RHAM": "DOUBLE[]"}
    by_trial = {
        trial: SegmentedEmg.load(subject=1, trial=trial).data["segmented_data"].iloc[0]["RHAM"]
        for trial in (1, 2, 3)
    }
    np.testing.assert_array_equal(by_trial[1], [0.0147])
    np.testing.assert_array_equal(by_trial[2], [1.0, 2.0, 3.0])
    np.testing.assert_array_equal(by_trial[3], [0.0112])
