"""A save stores names without surrounding whitespace (user, 2026-12-15).

scistack-debug.log 2026-12-15: ``pandas.read_excel`` returned a column
``" ROM - Left"`` for one subject and ``"ROM - Left"`` for another; ROM_df
then had both, each NaN where the other was filled. Every save is a
``save_batch``, which trims column names, dict keys and schema key values
before anything is typed or hashed (``db_save_batch._names_trimmed``; the
rule is ``sciduckdb.trimmed_names`` / ``schema_str``).
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database
from scistacklog import Log

SCHEMA = ["subject", "group"]


class WsTable(BaseVariable):
    pass


class WsDict(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "ws.duckdb", SCHEMA)
    yield db
    _scifor.set_schema([])
    db.close()


@pytest.fixture
def warned(monkeypatch):
    said: list[str] = []
    real = Log.warn
    monkeypatch.setattr(Log, "warn", staticmethod(lambda msg, *a, **k: (said.append(str(msg) % a if a else str(msg)), real(msg, *a, **k))[1]))
    return said


def _frames(db, cls=WsTable):
    loaded = db.load_all_as_df(cls)
    return {str(row["subject"]): row["data"] for _, row in loaded.iterrows()}


def test_two_spellings_of_a_column_are_one_column(db, warned):
    db.save_batch(WsTable, [
        (pd.DataFrame({"ROM - Left": [1.0], "ROM - Right": [2.0]}), {"subject": "PLT003", "group": "Hip"}),
        (pd.DataFrame({" ROM - Left": [3.0], "ROM - Right ": [4.0]}), {"subject": "PLT005", "group": "Hip"}),
    ])
    frames = _frames(db)
    assert list(frames["PLT003"].columns) == ["ROM - Left", "ROM - Right"]
    assert list(frames["PLT005"].columns) == ["ROM - Left", "ROM - Right"]
    assert frames["PLT005"]["ROM - Left"].tolist() == [3.0], "no NaN column beside it"
    assert any("[whitespace]" in line and "column name" in line for line in warned)


def test_the_callers_frame_is_not_changed(db):
    frame = pd.DataFrame({" a": [1.0]})
    db.save_batch(WsTable, [(frame, {"subject": "1", "group": "g"})])
    assert list(frame.columns) == [" a"]


def test_two_spellings_in_one_table_are_joined_when_no_row_disagrees(db, warned):
    """A concat of the two sheets: each column NaN where the other is filled."""
    frame = pd.DataFrame({"ROM - Left": [1.0, None, 5.0], " ROM - Left": [None, 2.0, 5.0], "n": [1, 2, 3]})
    db.save_batch(WsTable, [(frame, {"subject": "1", "group": "g"})])
    stored = _frames(db)["1"]
    assert list(stored.columns) == ["ROM - Left", "n"]
    assert stored["ROM - Left"].tolist() == [1.0, 2.0, 5.0]
    assert any("were joined into it" in line for line in warned)
    assert list(frame.columns) == ["ROM - Left", " ROM - Left", "n"], "the caller's frame is not changed"


def test_two_spellings_that_disagree_in_a_row_stay_two_columns_and_it_is_said(db, warned):
    """Joining would throw one of the two values away."""
    frame = pd.DataFrame({"ROM - Left": [1.0], " ROM - Left": [2.0]})
    db.save_batch(WsTable, [(frame, {"subject": "1", "group": "g"})])
    assert list(_frames(db)["1"].columns) == ["ROM - Left", " ROM - Left"]
    assert any("AS THEY ARE" in line for line in warned)


def test_a_dicts_keys_are_trimmed(db):
    db.save_batch(WsDict, [({" left": 1.0, "right ": 2.0}, {"subject": "1", "group": "g"})])
    loaded = db.load_all_as_df(WsDict)
    assert {"left", "right"} <= set(loaded.columns) or set(loaded.iloc[0]["data"]) == {"left", "right"}


def test_a_schema_key_value_is_saved_and_found_trimmed(db, warned):
    frame = pd.DataFrame({"x": [1.0]})
    db.save_batch(WsTable, [(frame, {"subject": " PLT003 ", "group": "Hip Passive "})])
    loaded = db.load_all_as_df(WsTable)
    assert loaded["subject"].astype(str).tolist() == ["PLT003"]
    assert loaded["group"].astype(str).tolist() == ["Hip Passive"]
    assert any("schema key value" in line for line in warned)
    # Asked for either way, it is the same record.
    assert WsTable.load(subject=" PLT003", group="Hip Passive", db=db) is not None


# ---------------------------------------------------------------------------
# The anomaly findings read the record AS SAVED (scistack-debug.log 2026-12-17:
# pandas.read_excel's 52 one-row ROM tables all read "all NaN": each still had
# the " ROM - Left" column, blank in every row of the other subject's sheet,
# and a blank cell beside plain numbers counted as the table's only value).
# ---------------------------------------------------------------------------


class WsIn(BaseVariable):
    pass


def ws_two_spellings(signal):
    """One row as a concat of the two subjects' sheets hands it over: the
    other spelling's column is there, blank."""
    return pd.DataFrame({
        "Normal ROM": ["120"], "ROM - Left": [float("nan")], " ROM - Left": [118.0], "ROM - Right": [115.0],
    })


def test_save_batch_hands_back_the_values_as_saved(db):
    frame = pd.DataFrame({"ROM - Left": [float("nan")], " ROM - Left": [118.0]})
    as_saved: list = []
    db.save_batch(WsTable, [(frame, {"subject": "1", "group": "g"})], as_saved=as_saved)
    assert len(as_saved) == 1
    assert list(as_saved[0].columns) == ["ROM - Left"]
    assert as_saved[0]["ROM - Left"].tolist() == [118.0]


def test_a_joined_column_is_not_a_finding(db):
    """The blank column only existed before the join: the stored row has no
    NaN, so it is neither "all NaN" nor "NaN introduced"."""
    import numpy as np

    from scidb import for_each
    from scidb.provenance import findings as fnd

    WsIn.save(np.array([1.0, 2.0]), subject="PLT005", group="Hip")
    for_each(ws_two_spellings, {"signal": WsIn}, [WsTable], subject=[], group=[])
    stored = _frames(db)["PLT005"]
    assert list(stored.columns) == ["Normal ROM", "ROM - Left", "ROM - Right"]
    n = db._duck.fetchone("SELECT COUNT(*) FROM _run_outcome WHERE outcome = 'finding'")[0] \
        if db._duck.table_exists("_run_outcome") else 0
    assert n == 0, fnd.findings_for_records(db, [r[0] for r in db._duck.fetchall("SELECT record_id FROM _record")])


@pytest.mark.parametrize("cells, kind, n, nan", [
    ({"a": [118.0], "b": [115.0], "c": [float("nan")]}, None, 3, 1),       # numbers beside one blank
    ({"a": ["180°"], "b": [float("nan")], "c": [float("nan")]}, None, 3, 2),  # text beside blanks
    ({"a": [float("nan")], "b": [None]}, "all_nan", 2, 2),                  # nothing filled
    ({"a": [[1.0, float("nan")]], "b": [2.0]}, None, 3, 1),                 # an array cell is its elements
])
def test_a_table_is_all_nan_only_when_nothing_in_it_is_filled(cells, kind, n, nan):
    from scidb.provenance.findings import _value_summary

    got = _value_summary(pd.DataFrame(cells))
    assert got[:3] == (kind, n, nan)
