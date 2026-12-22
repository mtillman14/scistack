"""A table column holding both vectors and matrices is a matrix column.

MATLAB hands every vector over as 1-D, so an N x 2 matrix with N = 1 arrives as
a vector of length 2. Real case, 2026-12-21: ``leftStanceStartStop`` (one row
per stance) of 25 gait trials, one of them with a single stance. The save
failed with "Type VARCHAR with value '3.55' can't be cast to the destination
type DOUBLE[]", which named neither the column nor the cause.
"""

import logging

import numpy as np
import pandas as pd
import pytest

from sciduckdb import DuckConnection, bulk_df_to_storage_rows, infer_data_columns

from .codec_roundtrip import column_types, fetch, roundtrip


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    yield db
    db.close()


def _table(values) -> pd.DataFrame:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.DataFrame({"a": pd.Series(cells, dtype=object)})


MATRIX = np.array([[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]])
ROW = np.array([3.55, 4.2])


@pytest.mark.parametrize(
    "values",
    [
        [MATRIX, ROW],
        [ROW, MATRIX],
        [MATRIX.tolist(), ROW.tolist()],
        [None, ROW, MATRIX],
        [np.zeros((0, 0)), ROW, MATRIX],
    ],
    ids=["matrix first", "vector first", "lists", "blank first", "empty first"],
)
def test_a_vector_among_matrices_is_a_one_row_matrix(duck, values):
    loaded = roundtrip(duck, "t", _table(values))

    assert column_types(duck, "t") == {"a": "DOUBLE[][]"}
    row = next(i for i, v in enumerate(values) if v is not None and np.shape(v) == (2,))
    full = next(i for i, v in enumerate(values) if v is not None and np.shape(v) == (3, 2))
    np.testing.assert_array_equal(loaded["a"].iloc[row], [[3.55, 4.2]])
    np.testing.assert_array_equal(loaded["a"].iloc[full], MATRIX)


def test_the_batch_save_of_a_struct_field(duck):
    """The case from the log, by the path a for_each save takes: one frame per
    record, the values inside a struct, one bulk insert."""
    frames = [
        _table([{"gaitPhases": {"leftStanceStartStop": v}}]).rename(
            columns={"a": "seconds"}
        )
        for v in (MATRIX, ROW)
    ]
    types, meta = infer_data_columns(frames[0], more_values=frames[1:])
    assert types == {"seconds.gaitPhases.leftStanceStartStop": "DOUBLE[][]"}

    cols = ", ".join(f'"{c}" {t}' for c, t in types.items())
    duck.execute(f"CREATE TABLE t (record_id VARCHAR, {cols})")
    duck.bulk_insert(
        "t", ["record_id", *types], bulk_df_to_storage_rows(frames, ["r1", "r2"], meta)
    )

    loaded = fetch(duck, "t", meta)["seconds"].tolist()
    np.testing.assert_array_equal(loaded[0]["gaitPhases"]["leftStanceStartStop"], MATRIX)
    np.testing.assert_array_equal(
        loaded[1]["gaitPhases"]["leftStanceStartStop"], [[3.55, 4.2]]
    )


def test_a_fraction_among_integer_matrices_is_not_truncated(duck):
    loaded = roundtrip(duck, "t", _table([np.array([[1, 2], [3, 4]]), ROW]))

    np.testing.assert_array_equal(loaded["a"].iloc[1], [[3.55, 4.2]])


def test_an_empty_cell_among_matrices_loads_back_empty(duck):
    loaded = roundtrip(duck, "t", _table([MATRIX, np.zeros((0, 0)), np.array([])]))

    assert loaded["a"].iloc[1].shape == (0, 2)
    assert loaded["a"].iloc[2].shape == (0, 2)


def test_an_empty_matrix_among_vectors_leaves_a_vector_column(duck):
    loaded = roundtrip(duck, "t", _table([np.zeros((0, 0)), ROW]))

    assert column_types(duck, "t") == {"a": "DOUBLE[]"}
    np.testing.assert_array_equal(loaded["a"].iloc[1], ROW)


@pytest.mark.parametrize(
    "values",
    [
        [np.ones((3, 2)), np.ones(3)],
        [np.ones((2, 2)), np.ones((2, 3)), np.ones(2)],
    ],
    ids=["length is not the column count", "matrices differ in columns"],
)
def test_a_vector_of_unknown_orientation_is_refused_by_name(values):
    with pytest.raises(TypeError, match="column 'a' holds 1 vector"):
        infer_data_columns(_table(values))


def test_the_save_says_which_column_and_how_many(caplog):
    with caplog.at_level(logging.INFO, logger="sciduck"):
        infer_data_columns(_table([MATRIX, ROW, MATRIX]))

    messages = [r.getMessage() for r in caplog.records]
    assert any("'a'" in m and "1 of 3" in m and "one row" in m for m in messages), messages
