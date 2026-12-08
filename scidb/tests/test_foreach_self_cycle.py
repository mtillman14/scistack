"""A bare for_each may not read the variable type it writes (a one-step cycle).

Pipeline already refused it (``Pipeline._topo_order``, PipelineCycleError);
a bare ``for_each`` -- the GUI's node Run, MATLAB and Python scripts -- ran it,
and the skip check carried a special case for an input record that IS the
output record. Refusing the cycle here is what lets that special case go
(.claude/plan-rerun-skip-and-ragged-pathinput-combos.md, step 2).
"""

import pytest

import scifor as _scifor
from scidb import BaseVariable, PipelineCycleError, configure_database, for_each


class Signal(BaseVariable):
    pass


class Cleaned(BaseVariable):
    pass


def double(x):
    return float(x) * 2


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "cycle.duckdb", ["subject"])
    for s in ("1", "2"):
        Signal.save(1.0, db=db, subject=s)
    yield db
    _scifor.set_schema([])
    db.close()


def test_reading_and_writing_one_type_is_refused(db):
    with pytest.raises(PipelineCycleError, match="Signal"):
        for_each(double, inputs={"x": Signal}, outputs=[Signal], db=db, subject=[])
    # Refused before anything ran: no new Signal record was written.
    n = db._duck.fetchall("SELECT count(*) FROM _record WHERE type = 'Signal'")[0][0]
    assert n == 2


def test_dry_run_is_refused_too(db):
    with pytest.raises(PipelineCycleError):
        for_each(double, inputs={"x": Signal}, outputs=[Signal], db=db, subject=[], dry_run=True)


def test_a_new_output_type_runs(db):
    result = for_each(double, inputs={"x": Signal}, outputs=[Cleaned], db=db, subject=[])
    assert sorted(float(v) for v in result["Cleaned"]) == [2.0, 2.0]
