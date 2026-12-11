"""A table column holding both numbers and vectors is a vector column.

A column's type came from its first non-empty cell, so a column of vectors
whose first cell happened to be a single number was typed DOUBLE and the
vectors did not fit. Real case, 2026-12-11: gait cycles of one sample beside
cycles of ~1600 samples in one field of SegmentedEMG.segmented_data. The whole
batch decides: any vector makes the column a vector column, and a lone number
is stored as a vector of length 1.
"""

import logging

import numpy as np
import pandas as pd
import pytest

from sciduckdb import DuckConnection, infer_data_columns

from .codec_roundtrip import column_types, roundtrip, store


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


def _type_of(values) -> str:
    types, _ = infer_data_columns(pd.DataFrame({"a": _cells(values)}))
    return types["a"]


VECTOR = np.array([1.0, 2.0, 3.0])


@pytest.mark.parametrize(
    "values",
    [
        [5.0, VECTOR],
        [VECTOR, 5.0],
        [5, VECTOR],
        [np.float64(5.0), VECTOR],
        [np.array(5.0), VECTOR],
        [5.0, [1.0, 2.0, 3.0]],
        [None, 5.0, VECTOR],
    ],
    ids=[
        "number first", "vector first", "integer first", "numpy scalar first",
        "0-d array first", "vector as a list", "blank first",
    ],
)
def test_numbers_among_vectors_make_a_vector_column(values):
    assert _type_of(values) == "DOUBLE[]"


def test_a_fraction_among_integer_vectors_is_not_truncated(duck):
    table = pd.DataFrame({"a": _cells([np.array([1, 2, 3]), 2.5])})

    loaded = roundtrip(duck, "t", table)

    assert column_types(duck, "t") == {"a": "DOUBLE[]"}
    np.testing.assert_array_equal(loaded["a"].iloc[0], [1.0, 2.0, 3.0])
    np.testing.assert_array_equal(loaded["a"].iloc[1], [2.5])


def test_integers_among_integer_vectors_stay_integers():
    assert _type_of([np.array([1, 2, 3]), 4]) == "BIGINT[]"


@pytest.mark.parametrize("order", ["number first", "vector first"])
def test_a_lone_number_loads_back_as_a_vector_of_length_1(duck, order):
    values = [5.0, VECTOR] if order == "number first" else [VECTOR, 5.0]
    loaded = roundtrip(duck, "t", pd.DataFrame({"a": _cells(values)}))

    by_size = sorted(loaded["a"], key=np.size)
    assert isinstance(by_size[0], np.ndarray)
    np.testing.assert_array_equal(by_size[0], [5.0])
    np.testing.assert_array_equal(by_size[1], VECTOR)


def test_a_0d_array_is_stored_as_a_vector_of_length_1(duck):
    loaded = roundtrip(duck, "t", pd.DataFrame({"a": _cells([np.array(5.0), VECTOR])}))

    np.testing.assert_array_equal(loaded["a"].iloc[0], [5.0])


def test_the_save_says_how_many_numbers_became_vectors(caplog):
    with caplog.at_level(logging.INFO, logger="sciduck"):
        _type_of([5.0, VECTOR, 6.0])

    messages = [r.getMessage() for r in caplog.records]
    assert any("'a'" in m and "2 of 3" in m and "length 1" in m for m in messages), messages


def test_a_struct_field_mixing_numbers_and_vectors_is_a_vector_column(duck):
    """The case from the log: one-sample cycles beside full ones."""
    table = pd.DataFrame(
        {"segmented_data": _cells([{"RHAM": 0.0147}, {"RHAM": VECTOR}, {"RHAM": 0.0112}])}
    )
    store(duck, "t", table)

    assert column_types(duck, "t") == {"segmented_data.RHAM": "DOUBLE[]"}


class TestUnchanged:
    """Columns the rule does not touch are typed as before."""

    def test_a_column_of_numbers(self):
        assert _type_of([1.0, 2.0]) == "DOUBLE"

    def test_a_column_of_vectors(self):
        assert _type_of([VECTOR, VECTOR]) == "DOUBLE[]"

    def test_length_1_arrays_alone(self):
        assert _type_of([np.array([1.0]), np.array([2.0])]) == "DOUBLE[]"

    def test_text_among_vectors(self):
        assert _type_of(["a", VECTOR]) == "VARCHAR"

    def test_a_number_among_matrices(self):
        assert _type_of([np.ones((2, 2)), 5.0]) == "DOUBLE[][]"
