"""One conversion of a table to stored rows, for single and batch saves.

``dataframe_to_storage_rows`` (scidb's single save) is
``bulk_df_to_storage_rows`` (its batch save) over one frame. They were two
implementations and had drifted on four inputs (measured 2026-12-11): a 3-D
array cell (batch passed the ndarray into a VARCHAR column), a length-1 array
and a numpy scalar in a scalar column (batch left them unconverted), and an
empty list in a vector column (single stored ``[[]]``).
"""

import datetime

import numpy as np
import pandas as pd
import pytest

from sciduckdb import (
    bulk_df_to_storage_rows,
    dataframe_to_storage_rows,
    infer_data_columns,
)


def _cells(values) -> pd.Series:
    """An object column holding ``values`` as they are (pandas would turn a
    list of equal-length arrays into a 2-D block, and a dict into a Series)."""
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


FRAMES = {
    "float": pd.DataFrame({"a": [1.5, 2.5]}),
    "int": pd.DataFrame({"a": [1, 2]}),
    "bool": pd.DataFrame({"a": [True, False]}),
    "text_with_blank_and_number": pd.DataFrame({"a": ["x", None, 3.0]}),
    "vector_with_nan": pd.DataFrame(
        {"a": _cells([np.array([1.0, 2.0]), np.array([3.0, np.nan])])}
    ),
    "vector_as_lists": pd.DataFrame({"a": _cells([[1.0, 2.0], [3.0]])}),
    "vector_then_scalar": pd.DataFrame({"a": _cells([np.array([1.0, 2.0]), 5.0])}),
    "vector_then_empty_list": pd.DataFrame({"a": _cells([np.array([1.0, 2.0]), []])}),
    "matrix": pd.DataFrame({"a": _cells([np.ones((2, 2)), np.zeros((3, 2))])}),
    "array_3d": pd.DataFrame({"a": _cells([np.ones((2, 2, 2)), np.zeros((2, 2, 2))])}),
    "dict": pd.DataFrame({"a": _cells([{"x": np.array([1.0, 2.0])}, {"x": 3.0}])}),
    "scalar_then_length_1_array": pd.DataFrame({"a": _cells([1.0, np.array([2.0])])}),
    "numpy_scalars": pd.DataFrame({"a": _cells([np.float64(1.0), np.float64(2.0)])}),
    "datetime": pd.DataFrame({"a": pd.to_datetime(["2026-01-01", "2026-01-02"])}),
    "naive_and_aware_datetime": pd.DataFrame(
        {"a": _cells([datetime.datetime(2026, 1, 1), pd.Timestamp("2026-01-02", tz="UTC")])}
    ),
    "text_lists": pd.DataFrame({"a": _cells([["a", "b"], ["c"]])}),
    "date": pd.DataFrame({"a": _cells([datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)])}),
    "no_rows": pd.DataFrame({"a": pd.Series([], dtype=float)}),
    "all_blank": pd.DataFrame({"a": [None, None]}),
    "two_columns": pd.DataFrame({"a": [1.0, 2.0], "b": ["x", "y"]}),
}


@pytest.mark.parametrize("name", sorted(FRAMES))
def test_single_and_batch_rows_are_the_same(name):
    frame = FRAMES[name]
    _, dtype_meta = infer_data_columns(frame)

    single = [tuple(row) for row in dataframe_to_storage_rows(frame, dtype_meta)]
    batch = [row[1:] for row in bulk_df_to_storage_rows([frame], ["rid"], dtype_meta)]

    assert repr(single) == repr(batch)
    assert len(single) == len(frame)


def _only_column(frame: pd.DataFrame) -> list:
    _, dtype_meta = infer_data_columns(frame)
    return [row[1] for row in bulk_df_to_storage_rows([frame], ["rid"], dtype_meta)]


def test_3d_array_cell_is_stored_as_json_text():
    stored = _only_column(FRAMES["array_3d"])
    assert stored[0] == "[[[1.0, 1.0], [1.0, 1.0]], [[1.0, 1.0], [1.0, 1.0]]]"


def test_length_1_array_in_a_scalar_column_is_stored_as_the_scalar():
    stored = _only_column(FRAMES["scalar_then_length_1_array"])
    assert stored == [1.0, 2.0]
    assert all(type(value) is float for value in stored)


def test_numpy_scalar_is_stored_as_a_python_scalar():
    stored = _only_column(FRAMES["numpy_scalars"])
    assert all(type(value) is float for value in stored)


def test_scalar_in_a_vector_column_is_stored_as_a_length_1_list():
    assert _only_column(FRAMES["vector_then_scalar"]) == [[1.0, 2.0], [5.0]]


def test_empty_list_in_a_vector_column_stays_empty():
    assert _only_column(FRAMES["vector_then_empty_list"]) == [[1.0, 2.0], []]


def test_batch_of_frames_keeps_each_record_id_on_its_rows():
    first = pd.DataFrame({"a": [1.0, 2.0]})
    second = pd.DataFrame({"a": [3.0]})
    _, dtype_meta = infer_data_columns(first, more_frames=[second])

    rows = bulk_df_to_storage_rows([first, second], ["r1", "r2"], dtype_meta)

    assert rows == [("r1", 1.0), ("r1", 2.0), ("r2", 3.0)]
