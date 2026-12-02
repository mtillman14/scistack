"""describe_data_kind: what a variable's data is, in words, for the GUI's
data view. Built from what infer_data_columns really stores, so the words
follow the codec (one owner of the metadata format)."""

import numpy as np
import pandas as pd
import pytest

from sciduckdb import describe_data_kind, infer_data_columns


def kind(value):
    col_types, meta = infer_data_columns(value)
    return describe_data_kind(meta, col_types)


@pytest.mark.parametrize(
    "value, summary",
    [
        ("abc", "string"),
        (3.0, "scalar numeric"),
        (3, "scalar numeric"),
        (True, "scalar logical"),
        (np.zeros(5), "vector"),
        ([1.0, 2.0], "vector"),
        (np.zeros((4, 3)), "2D matrix"),
        (np.zeros((2, 2, 2)), "3D array"),
    ],
)
def test_one_value(value, summary):
    assert kind(value)["summary"] == summary


def test_dict_of_vectors():
    out = kind({"Fx": np.zeros(5), "Fy": np.zeros(5), "Fz": np.zeros(5)})
    assert out["summary"] == "dict of vectors"
    assert [c["name"] for c in out["columns"]] == ["Fx", "Fy", "Fz"]
    assert {c["kind"] for c in out["columns"]} == {"vector"}


def test_dict_of_mixed_kinds_counts_each():
    out = kind({"Fx": np.zeros(5), "Fy": np.zeros(5), "name": "S01"})
    assert out["summary"] == "dict of 2 vectors, 1 string"


def test_dataframe_is_a_table():
    out = kind(pd.DataFrame({"a": [1.0, 2.0], "b": ["x", "y"]}))
    assert out["summary"] == "table with 2 columns"


def test_nothing_saved_is_unknown():
    assert describe_data_kind(None) == {"summary": "unknown", "columns": []}


def test_stored_type_decides_without_python_type():
    """Metadata without python_type (an older save): the DuckDB type decides."""
    meta = {"mode": "single_column", "columns": {"value": {}}}
    assert describe_data_kind(meta, {"value": "DOUBLE[][]"})["summary"] == "2D matrix"
    assert describe_data_kind(meta, {"value": "VARCHAR"})["summary"] == "string"
