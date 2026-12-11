"""A struct-valued table column is stored as one column per field.

A table whose column holds a struct per row (a dict per cell) used to store
that column as JSON, which nothing downstream can plot or query
(scistack-debug.log 2026-12-11, SegmentedEMG.segmented_data). A struct saved
on its own was already one column per field; a table column now is too, and
the struct is rebuilt on load. Plan: .claude/plan-flatten-struct-table-columns.md
"""

import logging

import numpy as np
import pandas as pd
import pytest

from sciduckdb import (
    DuckConnection,
    bulk_df_to_storage_rows,
    infer_data_columns,
    nest_struct_columns,
)

from .codec_roundtrip import column_types, fetch, roundtrip, store


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    yield db
    db.close()


def _cells(values) -> pd.Series:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


def _gait_table() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "side": ["L", "R"],
            "segmented_data": _cells(
                [
                    {"RHAM": np.array([1.0, 2.0, 3.0]), "RRF": np.array([4.0, 5.0])},
                    {"RHAM": np.array([6.0]), "RRF": np.array([7.0, 8.0, 9.0])},
                ]
            ),
            "start": [10.0, 20.0],
        }
    )


class TestStoredColumns:
    def test_each_field_is_its_own_column(self, duck):
        store(duck, "t", _gait_table())

        assert column_types(duck, "t") == {
            "side": "VARCHAR",
            "segmented_data.RHAM": "DOUBLE[]",
            "segmented_data.RRF": "DOUBLE[]",
            "start": "DOUBLE",
        }

    def test_metadata_keeps_the_table_s_own_column_names(self):
        _, meta = infer_data_columns(_gait_table())

        assert meta["df_columns"] == ["side", "segmented_data", "start"]
        assert list(meta["columns"]) == [
            "side", "segmented_data.RHAM", "segmented_data.RRF", "start",
        ]
        assert meta["struct_columns"] == {
            "segmented_data": {
                "segmented_data.RHAM": ["RHAM"],
                "segmented_data.RRF": ["RRF"],
            }
        }

    def test_the_save_names_the_stored_columns(self, caplog):
        with caplog.at_level(logging.INFO, logger="sciduck"):
            infer_data_columns(_gait_table())

        messages = [r.getMessage() for r in caplog.records]
        assert any(
            "'segmented_data'" in m and "2 column(s)" in m and "segmented_data.RHAM" in m
            for m in messages
        ), messages

    def test_a_table_without_struct_columns_records_none(self):
        _, meta = infer_data_columns(pd.DataFrame({"a": [1.0]}))

        assert "struct_columns" not in meta

    def test_nested_structs_are_flattened_to_their_leaves(self, duck):
        table = pd.DataFrame(
            {"gait": _cells([{"left": {"stance": 0.6, "swing": 0.4}, "label": "a"}])}
        )
        store(duck, "t", table)

        assert column_types(duck, "t") == {
            "gait.left.stance": "DOUBLE",
            "gait.left.swing": "DOUBLE",
            "gait.label": "VARCHAR",
        }


class TestRoundTrip:
    def test_the_struct_column_comes_back(self, duck):
        original = _gait_table()
        loaded = roundtrip(duck, "t", original)

        assert list(loaded.columns) == ["side", "segmented_data", "start"]
        assert list(loaded["side"]) == ["L", "R"]
        assert list(loaded["start"]) == [10.0, 20.0]
        for i in range(2):
            cell = loaded["segmented_data"].iloc[i]
            assert list(cell) == ["RHAM", "RRF"]
            for field in ("RHAM", "RRF"):
                assert isinstance(cell[field], np.ndarray)
                np.testing.assert_array_equal(
                    cell[field], original["segmented_data"].iloc[i][field]
                )

    def test_nested_structs_come_back_nested(self, duck):
        table = pd.DataFrame(
            {"gait": _cells([{"left": {"stance": 0.6, "swing": 0.4}, "label": "a"}])}
        )
        loaded = roundtrip(duck, "t", table)

        assert loaded["gait"].iloc[0] == {
            "left": {"stance": 0.6, "swing": 0.4},
            "label": "a",
        }

    def test_a_field_name_holding_a_dot_comes_back_as_one_field(self, duck):
        table = pd.DataFrame({"s": _cells([{"a.b": 1.0, "c": 2.0}])})
        loaded = roundtrip(duck, "t", table)

        assert loaded["s"].iloc[0] == {"a.b": 1.0, "c": 2.0}

    def test_a_missing_struct_comes_back_as_a_struct_of_empty_fields(self, duck):
        """A row with no struct is stored as NULL in every field column, and
        NULL fields are all that can be read back."""
        table = pd.DataFrame(
            {"s": _cells([{"x": 1.0, "v": np.array([1.0, 2.0])}, None])}
        )
        loaded = roundtrip(duck, "t", table)

        assert loaded["s"].iloc[0]["x"] == 1.0
        second = loaded["s"].iloc[1]
        assert list(second) == ["x", "v"]
        assert np.isnan(second["x"])
        # Like a blank cell of any vector column: stored [NULL], read [NaN].
        assert np.isnan(second["v"]).all()

    def test_a_batch_of_tables_is_typed_and_stored_together(self):
        first = pd.DataFrame({"s": _cells([{"x": np.array([1.0, 2.0])}])})
        second = pd.DataFrame({"s": _cells([{"x": np.array([3.0])}])})
        types, meta = infer_data_columns(first, more_frames=[second])

        rows = bulk_df_to_storage_rows([first, second], ["r1", "r2"], meta)

        assert types == {"s.x": "DOUBLE[]"}
        assert rows == [("r1", [1.0, 2.0]), ("r2", [3.0])]


class TestColumnsLeftAsJson:
    """What cannot be one column per field stays JSON, and the save says so."""

    def _assert_json(self, duck, table, caplog, reason):
        with caplog.at_level(logging.WARNING, logger="sciduck"):
            meta = store(duck, "t", table)
        assert column_types(duck, "t") == {"s": "JSON"}
        assert "struct_columns" not in meta
        messages = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert any("'s'" in m and "JSON" in m and reason in m for m in messages), messages
        return fetch(duck, "t", meta)

    def test_rows_with_different_fields(self, duck, caplog):
        table = pd.DataFrame({"s": _cells([{"x": 1.0}, {"x": 2.0, "y": 3.0}])})
        loaded = self._assert_json(duck, table, caplog, "same fields")

        assert loaded["s"].iloc[1] == {"x": 2.0, "y": 3.0}

    def test_a_struct_array_field(self, duck, caplog):
        table = pd.DataFrame({"s": _cells([{"events": [{"t": 1.0}, {"t": 2.0}]}])})
        self._assert_json(duck, table, caplog, "struct array")

    def test_a_struct_mixed_with_other_values(self, duck, caplog):
        table = pd.DataFrame({"s": _cells([{"x": 1.0}, 5.0])})
        self._assert_json(duck, table, caplog, "not a struct")

    def test_a_struct_with_no_fields(self, duck, caplog):
        table = pd.DataFrame({"s": _cells([{}, {}])})
        self._assert_json(duck, table, caplog, "no fields")

    def test_a_field_column_name_already_taken(self, duck, caplog):
        table = pd.DataFrame({"s": _cells([{"x": 1.0}]), "s.x": [2.0]})
        with caplog.at_level(logging.WARNING, logger="sciduck"):
            types, meta = infer_data_columns(table)

        assert types == {"s": "JSON", "s.x": "DOUBLE"}
        assert "struct_columns" not in meta
        assert any("already" in r.getMessage() for r in caplog.records)


def test_nest_struct_columns_leaves_other_tables_alone():
    table = pd.DataFrame({"a": [1.0]})

    assert nest_struct_columns(table, {}) is table
