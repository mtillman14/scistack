"""Which variables ``load_all_as_df`` loads record by record, and why.

``DatabaseManager._bulk_load_fallback_reason`` owns the decision.
``load_all_as_df`` dispatches on it and ``data_column_names`` answers ``None``
for the same variables. Each used to spell the four conditions out itself
(2026-12-11).
"""

import json

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database

SCHEMA = ["subject", "trial"]


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_bulk_load_fallback.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


class FlatTable(BaseVariable):
    """Records are tables of plain columns: the bulk fast path."""


class NestedDict(BaseVariable):
    """Records are dicts holding dicts."""


class CustomStored(BaseVariable):
    """Stored through to_db / from_db."""

    def to_db(self) -> pd.DataFrame:
        return pd.DataFrame({"v": list(self.data)})

    @classmethod
    def from_db(cls, df: pd.DataFrame):
        return df["v"].to_numpy()


class OwnInit(BaseVariable):
    """Overrides construction."""

    def __init__(self, data):
        super().__init__(data)


def _reason(db, variable_class):
    return db._bulk_load_fallback_reason(variable_class, db.get_dtype_meta(variable_class.__name__))


def test_a_flat_table_is_loaded_in_bulk(db):
    FlatTable.save(pd.DataFrame({"a": [1.0, 2.0], "b": ["x", "y"]}), subject=1, trial=1)

    assert _reason(db, FlatTable) is None
    assert db.data_column_names(FlatTable) == ["a", "b"]
    spread = db.load_all_as_df(FlatTable, layout="spread")
    assert list(spread["a"]) == [1.0, 2.0]


def test_a_nested_dict_is_loaded_record_by_record_and_comes_back_whole(db):
    NestedDict.save({"left": {"x": np.array([1.0, 2.0])}, "n": 3}, subject=1, trial=1)

    assert "nested dict" in _reason(db, NestedDict)
    assert db.data_column_names(NestedDict) is None
    packed = db.load_all_as_df(NestedDict, layout="packed")
    value = packed["data"].iloc[0]
    np.testing.assert_array_equal(value["left"]["x"], [1.0, 2.0])
    assert value["n"] == 3


def test_custom_serialization_is_loaded_record_by_record(db):
    CustomStored.save(np.array([1.0, 2.0]), subject=1, trial=1)

    assert "to_db / from_db" in _reason(db, CustomStored)
    assert db.data_column_names(CustomStored) is None
    packed = db.load_all_as_df(CustomStored, layout="packed")
    np.testing.assert_array_equal(packed["data"].iloc[0], [1.0, 2.0])


def test_an_overridden_init_is_loaded_record_by_record(db):
    OwnInit.save(4.0, subject=1, trial=1)

    assert "__init__" in _reason(db, OwnInit)
    assert db.data_column_names(OwnInit) is None
    packed = db.load_all_as_df(OwnInit, layout="packed")
    assert packed["data"].iloc[0] == 4.0


def test_the_stored_form_alone_can_force_the_record_by_record_load(db):
    """A variable stored in custom form whose class no longer defines
    to_db / from_db is still not assembled in bulk."""
    FlatTable.save(pd.DataFrame({"a": [1.0]}), subject=1, trial=1)
    meta = json.loads(json.dumps(db.get_dtype_meta("FlatTable")))

    assert db._bulk_load_fallback_reason(FlatTable, {**meta, "custom": True}) == (
        "it is stored in custom (to_db) form"
    )
