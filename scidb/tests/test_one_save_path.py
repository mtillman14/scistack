"""There is one save: ``save_batch``. A direct ``Var.save`` is a batch of one.

Until 2026-12-11 ``DatabaseManager.save`` was a second implementation of the
whole save (its own table creation, inserts and ``_record`` rows), and the two
had drifted: only the single save anchored non-schema kwargs in the graph and
turned ``array.array`` values into numpy arrays
(docs/claude/single-vs-batch-save-load.md). These tests hold the two entry
points together.
"""

import array

import numpy as np
import pandas as pd
import pytest

from scidb import BaseVariable, configure_database
from scidb.store.db_save_batch import _direct_save_kwargs

SCHEMA = ["subject", "trial"]


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "one_save.duckdb", SCHEMA)
    yield db
    db.close()


class OneScalar(BaseVariable):
    pass


class OneArray(BaseVariable):
    pass


class OneDict(BaseVariable):
    pass


class OneNested(BaseVariable):
    pass


class OneTable(BaseVariable):
    pass


class OneCodec(BaseVariable):
    def to_db(self) -> pd.DataFrame:
        return pd.DataFrame({"t": np.asarray(self.data, dtype=float)})

    @classmethod
    def from_db(cls, df: pd.DataFrame):
        return df["t"].tolist()


CASES = [
    (OneScalar, 3.5),
    (OneArray, np.arange(4.0)),
    (OneDict, {"a": 1.0, "b": "x"}),
    (OneNested, {"a": {"b": 1.0, "c": np.arange(3.0)}, "d": "x"}),
    (OneTable, pd.DataFrame({"a": [1, 2], "b": ["x", None]})),
    (OneCodec, [0.0, 1.0, 2.0]),
]


def _stored(db, cls):
    """Everything the save wrote for *cls*, as comparable text."""
    table = cls.table_name()
    return {
        "rows": db._duck.fetchdf(f'SELECT * FROM "{table}" ORDER BY ALL').to_json(),
        "columns": db._duck.fetchall(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position",
            [table],
        ),
        "dtype": db._duck.fetchall(
            "SELECT dtype FROM _variables WHERE variable_name = ?", [cls.__name__]
        ),
        "record": db._duck.fetchall(
            "SELECT record_id, schema_id, content_hash FROM _record WHERE type = ?",
            [cls.__name__],
        ),
    }


@pytest.mark.parametrize("cls,value", CASES, ids=[c.__name__ for c, _ in CASES])
def test_a_direct_save_is_a_batch_of_one(tmp_path, cls, value):
    """Same record id and same stored rows, whichever entry point saved it."""
    meta = {"subject": 1, "trial": 2, "note": "v1"}

    direct_db = configure_database(tmp_path / "direct.duckdb", SCHEMA)
    direct_rid = cls.save(value, db=direct_db, **meta)
    direct = _stored(direct_db, cls)
    direct_meta = cls.load(db=direct_db, subject=1, trial=2).metadata
    direct_db.close()

    batch_db = configure_database(tmp_path / "batch.duckdb", SCHEMA)
    (batch_rid,) = batch_db.save_batch(cls, [(value, meta)])
    batch = _stored(batch_db, cls)
    batch_meta = cls.load(db=batch_db, subject=1, trial=2).metadata
    batch_db.close()

    assert direct_rid == batch_rid
    assert direct == batch
    assert direct_meta == batch_meta == {"subject": 1, "trial": 2, "note": "v1"}


def test_a_table_saved_by_its_schema_columns_keeps_its_kwargs(db):
    """``Var.save(df_with_schema_columns, note=...)`` goes row by row through
    the batch; ``note`` was dropped from the graph there (only the single
    save anchored kwargs), so ``load(note=...)`` found nothing."""
    frame = pd.DataFrame({"subject": [1, 2], "trial": [1, 1], "value": [0.5, 1.5]})
    rids = OneScalar.save(frame, db=db, note="v1")
    assert len(rids) == 2

    loaded = OneScalar.load(db=db, subject=2, trial=1, note="v1")
    assert loaded.data == 1.5
    assert loaded.metadata["note"] == "v1"
    n_save_invocations = db._duck.fetchall(
        "SELECT COUNT(*) FROM _invocation WHERE function_name = '__save__'"
    )[0][0]
    assert n_save_invocations == 2


def test_a_record_an_invocation_produced_is_not_anchored_as_a_direct_save():
    """for_each stamps ``__invocation_id``; record_run writes that graph."""
    assert _direct_save_kwargs({"low_hz": 20, "__invocation_id": "abc"}) == {}
    assert _direct_save_kwargs({"note": "v1", "__fn": "f"}) == {"note": "v1"}
    assert _direct_save_kwargs({}) == {}


def test_array_array_values_save_in_a_batch(db):
    """The MATLAB bridge can hand over ``array.array``; only the single save
    converted it, and a batch raised "Object of type array is not JSON
    serializable"."""
    value = {"x": array.array("d", [1.0, 2.0]), "y": array.array("d", [3.0, 4.0])}
    (rid,) = db.save_batch(OneDict, [(value, {"subject": 1, "trial": 1})])
    assert isinstance(rid, str)
    assert isinstance(value["x"], array.array)  # the caller's dict is untouched

    loaded = OneDict.load(db=db, subject=1, trial=1).data
    np.testing.assert_array_equal(loaded["x"], [1.0, 2.0])
    np.testing.assert_array_equal(loaded["y"], [3.0, 4.0])


@pytest.mark.parametrize(
    "value", [{}, pd.DataFrame({"a": []})], ids=["empty dict", "table with no rows"]
)
def test_a_direct_save_with_nothing_to_store_raises(db, value):
    """A batch skips such a record and reports it; a direct save of one
    record has nothing else to do, so it raises and stores nothing."""
    with pytest.raises(ValueError, match="was not saved"):
        OneTable.save(value, db=db, subject=1, trial=1)
    assert db._duck.fetchall("SELECT COUNT(*) FROM _record WHERE type = 'OneTable'")[0][0] == 0
