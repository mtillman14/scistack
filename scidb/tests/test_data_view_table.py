"""The data view focused on one variable: its values as a flat table, each row
with its location's state (``scidb.provenance.data_view.focused_table``,
.claude/plan-data-view-table.md).

Rows join values to states by record id (``_record_cells``, the same rule the
column's cells use), so only the shown variant's rows appear, and a location
with no data still has one row carrying its state.
"""

import numpy as np
import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import status as st
from scidb.provenance.data_view import data_view, focused_table
from scifor.project import schema_order


class TvRaw(BaseVariable):
    pass


class TvOut(BaseVariable):
    pass


class TvRows(BaseVariable):
    pass


class TvAge(BaseVariable):
    pass


class TvArr(BaseVariable):
    pass


_CLASSES = {c.__name__: c for c in (TvRaw, TvOut, TvRows, TvAge, TvArr)}


def tv_gain(signal, k):
    if float(signal) < 0:
        raise ValueError("negative signal")
    return float(signal) * k


def tv_rows(signal):
    return pd.DataFrame({"step": [1, 2], "len": [float(signal), float(signal) + 1]})


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "tv.duckdb", ["subject", "trial"])
    # S01/t2 makes tv_gain fail; S02/t2 has no input at all.
    for subject, trial, value in [("S01", "t1", 1.0), ("S01", "t2", -1.0), ("S02", "t1", 2.0)]:
        TvRaw.save(value, db=database, subject=subject, trial=trial)
    TvAge.save(82, db=database, subject="S01")
    TvAge.save(60, db=database, subject="S02")
    yield database
    database.close()


def _rows(table):
    return [(r["location_key"], r["state"], r["values"]) for r in table["rows"]]


def test_present_failed_and_missing_locations_are_all_rows(db):
    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    table = data_view(db, ["TvOut"])["table"]
    by_key = {key: (state, values) for key, state, values in _rows(table)}
    assert by_key["subject=S01|trial=t1"][0] == st.PRESENT
    assert list(by_key["subject=S01|trial=t1"][1].values()) == [2.0]
    assert by_key["subject=S01|trial=t2"] == (st.FAILED, {}), "a failed location is a row without values"
    failed = next(r for r in table["rows"] if r["location_key"] == "subject=S01|trial=t2")
    assert "negative signal" in failed["detail"], failed["detail"]
    assert by_key["subject=S02|trial=t1"][0] == st.PRESENT
    assert table["keys"] == ["subject", "trial"]
    assert table["truncated"] is False


def test_the_full_view_has_no_table(db):
    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    assert data_view(db)["table"] is None


def test_a_table_valued_variable_gives_a_row_per_data_row(db):
    for_each(tv_rows, {"signal": TvRaw}, [TvRows], subject=[], trial=[])
    table = data_view(db, ["TvRows"])["table"]
    at_t1 = [values for key, _state, values in _rows(table) if key == "subject=S01|trial=t1"]
    assert at_t1 == [{"step": 1, "len": 1.0}, {"step": 2, "len": 2.0}], at_t1
    assert {c["name"] for c in table["columns"]} == {"step", "len"}


def test_only_the_shown_variant_rows_and_pooled_shows_both(db):
    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    for_each(tv_gain, {"signal": TvRaw, "k": 3.0}, [TvOut], subject=[], trial=["t1"])
    view = data_view(db, ["TvOut"])
    v2 = view["variant"]["choices"][1]
    shown = data_view(db, ["TvOut"], variants={"TvOut": v2["selection"]})["table"]
    with_values = {key: list(values.values()) for key, _s, values in _rows(shown) if values}
    assert with_values == {"subject=S01|trial=t1": [3.0], "subject=S02|trial=t1": [6.0]}, with_values

    pooled = data_view(db, ["TvOut"], variants={"TvOut": {}})["table"]
    at_t1 = sorted(
        next(iter(values.values())) for key, _s, values in _rows(pooled)
        if key == "subject=S01|trial=t1" and values
    )
    assert at_t1 == [2.0, 3.0], "pooled: both variants' rows at S01/t1"


def test_an_array_cell_shows_its_shape_and_nans(db):
    TvArr.save(np.array([1.0, np.nan, 3.0]), db=db, subject="S01", trial="t1")
    table = data_view(db, ["TvArr"])["table"]
    (row,) = [r for r in table["rows"] if r["values"]]
    assert list(row["values"].values()) == ["float[3] 1 NaN"]


def test_rows_past_the_limit_are_counted_not_sent(db):
    from scidb.provenance.status import location_status

    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    table = focused_table(db, location_status(db, "TvOut"), limit=1)
    assert len(table["rows"]) == 1
    assert table["truncated"] is True
    assert table["n_rows"] > 1


def test_a_where_filter_keeps_passing_locations_only(db):
    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    where = [{"variable": "TvAge", "op": ">", "value": "80"}]
    table = data_view(db, ["TvOut"], where=where, resolve_class=_CLASSES.get)["table"]
    keys = {key for key, _s, _v in _rows(table)}
    assert keys and all(k.startswith("subject=S01|") for k in keys), keys
    assert table["where"][0]["text"] == "TvAge > 80"
    assert table["where_error"] is None


def test_a_bad_where_row_is_an_error_and_shows_no_rows(db):
    for_each(tv_gain, {"signal": TvRaw, "k": 2.0}, [TvOut], subject=[], trial=[])
    where = [{"variable": "TvAge", "op": "~", "value": "80"}]
    table = data_view(db, ["TvOut"], where=where, resolve_class=_CLASSES.get)["table"]
    assert table["rows"] == []
    assert "must be one of" in table["where_error"]
