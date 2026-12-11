"""A blank cell of a table loads as missing through every load path.

``load()`` returned the text ``'nan'`` for a blank text cell and raised on a
blank boolean cell, while the bulk load returned both as missing (found
2026-12-11). The rule is sciduckdb's (``storage_to_python``).
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "test_blank_scalar_cells.duckdb", ["subject"])
    yield db
    _scifor.set_schema([])
    db.close()


class Survey(BaseVariable):
    pass


def _table() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "name": ["a", None],
            "flag": pd.Series([True, None], dtype=object),
            "score": [1.5, None],
        }
    )


def test_load_returns_blank_cells_as_missing(db):
    Survey.save(_table(), subject=1)

    loaded = Survey.load(subject=1).data

    assert loaded["name"].iloc[0] == "a"
    assert loaded["flag"].iloc[0] is True
    assert loaded["score"].iloc[0] == 1.5
    for column in ("name", "flag", "score"):
        assert pd.isna(loaded[column].iloc[1]), column
    assert loaded["name"].iloc[1] != "nan"


def test_load_and_the_bulk_load_agree_on_which_cells_are_blank(db):
    Survey.save(_table(), subject=1)

    one = Survey.load(subject=1).data
    bulk = db.load_all_as_df(Survey, layout="spread")

    for column in ("name", "flag", "score"):
        assert list(pd.isna(one[column])) == list(pd.isna(bulk[column])) == [False, True]
