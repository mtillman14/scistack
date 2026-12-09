"""A for_each grid with two spellings of one number on an UNDECLARED key.

Regression for filterXSENS, 2026-12-08: the database held trial "001".."011"
(an early loader run) and "1".."11" (a later one), with ``trial`` not yet
declared. ``for_each(trial=[])`` iterated all 22. The row matcher compares by
number on a numeric input column, so the "001" combos ran on the rows of trial
1, but lineage found no record at "001": the outputs were saved with no input
edges, as a second call site that the GUI drew as a second node.

Now the run refuses before computing anything and asks for the declaration.
"""

from __future__ import annotations

import numpy as np
import pytest
import scifor as _scifor
from scidb.model.exceptions import SchemaKeyTypeError

from scidb import BaseVariable, configure_database, for_each
from scidb.model.exceptions import NotFoundError


def _saved_trials(db) -> list[str]:
    try:
        df = Filtered.load(as_df=True, db=db)
    except NotFoundError:
        return []
    return sorted(str(t) for t in df["trial"])


class RawSignal(BaseVariable):
    pass


class Marker(BaseVariable):
    pass


class Filtered(BaseVariable):
    pass


def double_it(x):
    return np.asarray(x) * 2


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "clash.duckdb", ["subject", "trial"])
    RawSignal.save(np.array([1.0, 2.0]), subject="S1", trial="1")
    RawSignal.save(np.array([3.0, 4.0]), subject="S1", trial="2")
    # Another variable saved under the padded spelling puts "001" in _schema.
    Marker.save(np.array([0.0]), subject="S1", trial="001")
    yield db
    _scifor.set_schema([])
    db.close()


def test_undeclared_key_with_two_spellings_is_refused(db):
    with pytest.raises(SchemaKeyTypeError, match="'001'.*'1'|'1'.*'001'"):
        for_each(double_it, {"x": RawSignal}, [Filtered], subject=[], trial=[], db=db)
    assert _saved_trials(db) == []


def test_numeric_declaration_merges_the_spellings(db):
    db.set_schema_key_type("trial", "numeric", confirm_respelling=True)
    for_each(double_it, {"x": RawSignal}, [Filtered], subject=[], trial=[], db=db)
    assert _saved_trials(db) == ["1", "2"]


def test_string_declaration_keeps_them_apart(db):
    db.set_schema_key_type("trial", "string")
    for_each(double_it, {"x": RawSignal}, [Filtered], subject=[], trial=[], db=db)
    # "001" has no RawSignal, so nothing is computed there.
    assert _saved_trials(db) == ["1", "2"]


def test_distinct_numbers_are_not_a_clash(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "ok.duckdb", ["subject", "trial"])
    try:
        RawSignal.save(np.array([1.0]), subject="S1", trial="1")
        RawSignal.save(np.array([2.0]), subject="S1", trial="2")
        for_each(double_it, {"x": RawSignal}, [Filtered], subject=[], trial=[], db=db)
        assert _saved_trials(db) == ["1", "2"]
    finally:
        _scifor.set_schema([])
        db.close()


def test_save_warns_when_some_rows_bound_no_input(monkeypatch):
    """The save-side tripwire for the same failure, whatever its cause: some
    rows of a run with a variable input saved with no input record."""
    import json
    from types import SimpleNamespace

    from scidb.model.log import Log
    from scidb.run import foreach_save

    warned: list[str] = []
    monkeypatch.setattr(Log, "warn", staticmethod(lambda msg, *a, **k: warned.append(msg)))
    state = SimpleNamespace(config_keys={"__inputs": json.dumps({"x": "RawSignal"})})

    foreach_save._warn_partially_unbound(state, "f", 0, 4, [])
    foreach_save._warn_partially_unbound(state, "f", 4, 4, [{"trial": "001"}])
    assert warned == []  # none unbound, or all (the all-rows case warns elsewhere)

    foreach_save._warn_partially_unbound(state, "f", 2, 4, [{"trial": "001"}])
    assert len(warned) == 1 and "2 of 4" in warned[0] and "'001'" in warned[0]
