"""A skipped combination records the run without recomputing.

skip_computed is on by default (2026-12-08). A combination skipped as up to
date hands its EXISTING outputs to ``provenance.save.record_run``, so the run
appears in their history and its descriptive details (step name, Parameter
names, PathInput specs) are recorded, and no data row is written
(``.claude/plan-skip-refreshes-run-details.md``). A changed ``outputs=`` order
is the exception: it recomputes, because order is not identity and the stored
values would sit in the old order's types.
"""

import numpy as np
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scifor.project import schema_order

SCHEMA = ["subject"]


class SrIn(BaseVariable):
    pass


class SrOut(BaseVariable):
    pass


class SrA(BaseVariable):
    pass


class SrB(BaseVariable):
    pass


CALLS: list = []


def sr_double(x):
    CALLS.append(1)
    return x * 2


def sr_pair(x):
    CALLS.append(1)
    return float(np.mean(x)), float(np.max(x))


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    CALLS.clear()
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "sr.duckdb", SCHEMA)
    for s in ("1", "2"):
        SrIn.save(np.array([1.0, 2.0, float(s)]), subject=s)
    yield database


def _count(db, sql, params=()):
    return db._duck.fetchall(sql, list(params))[0][0]


def _runs(db, fn):
    return [r[0] for r in db._duck.fetchall(
        "SELECT run_id FROM _run WHERE function_name = ? ORDER BY timestamp", [fn]
    )]


def _saves(db):
    return _count(db, "SELECT count(*) FROM _record_save")


def test_a_skipped_rerun_records_the_run_and_writes_no_data(db):
    for_each(sr_double, {"x": SrIn}, [SrOut], subject=[])
    saves, calls = _saves(db), len(CALLS)

    for_each(sr_double, {"x": SrIn}, [SrOut], subject=[])

    assert len(CALLS) == calls, "skipped: the function was not called"
    assert _saves(db) == saves, "skipped: no data row written"
    first, second = _runs(db, "sr_double")
    invs = lambda run: {r[0] for r in db._duck.fetchall(
        "SELECT invocation_id FROM _run_invocation WHERE run_id = ?", [run])}
    assert invs(second) == invs(first) and len(invs(first)) == 2


def test_computed_and_skipped_share_one_run(db):
    for_each(sr_double, {"x": SrIn}, [SrOut], subject=["1"])
    SrIn.save(np.array([9.0]), subject="3")

    for_each(sr_double, {"x": SrIn}, [SrOut], subject=[])

    runs = _runs(db, "sr_double")
    assert len(runs) == 2
    n = _count(db, "SELECT count(*) FROM _run_invocation WHERE run_id = ?", [runs[-1]])
    assert n == 3, "the second run names the 2 computed and the 1 skipped invocation"


def test_a_dry_run_records_nothing(db):
    for_each(sr_double, {"x": SrIn}, [SrOut], subject=[])
    for_each(sr_double, {"x": SrIn}, [SrOut], subject=[], dry_run=True)
    assert len(_runs(db, "sr_double")) == 1


def test_a_changed_output_order_recomputes(db):
    for_each(sr_pair, {"x": SrIn}, [SrA, SrB], subject=[])
    calls = len(CALLS)
    for_each(sr_pair, {"x": SrIn}, [SrA, SrB], subject=[])
    assert len(CALLS) == calls, "same order: skipped"

    for_each(sr_pair, {"x": SrIn}, [SrB, SrA], subject=[])
    assert len(CALLS) == calls + 2, "new order: every location recomputed"
