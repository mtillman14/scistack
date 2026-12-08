"""skip_computed's default: ONE owner (``foreach_call.SKIP_COMPUTED_DEFAULT``).

Diagnosed 2026-12-08: a node Run re-ran 11 trials it had already computed,
because a bare for_each defaulted to ``skip_computed=False`` (Python
signature, MATLAB ``for_each.m``, the bridge and ``scifor.options`` each
restated it) while only Pipeline runs skipped. Now:

* an eager call that does not say skips what is up to date;
* ``skip_computed=False`` recomputes everything;
* a deferred Pipeline step that does not say follows the pipeline run's
  option, so ``run_all(skip_computed=False)`` still recomputes (a stored True
  default would have won the step's ``registered or run`` merge forever).
"""

import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.run.foreach_call import SKIP_COMPUTED_DEFAULT, resolve_skip_computed
from scidb.run.pipeline import _reset_pipeline_state


class Level(BaseVariable):
    pass


class Doubled(BaseVariable):
    pass


CALLS: list = []


def double(x):
    CALLS.append(float(x))
    return float(x) * 2


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    _reset_pipeline_state()
    db = configure_database(tmp_path / "skipdefault.duckdb", ["subject"])
    for s in ("1", "2", "3"):
        Level.save(float(s), db=db, subject=s)
    CALLS.clear()
    yield db
    _reset_pipeline_state()
    _scifor.set_schema([])
    db.close()


def _run(db, **kw):
    return for_each(double, inputs={"x": Level}, outputs=[Doubled], db=db, subject=[], **kw)


def test_the_default_is_owned_once():
    assert SKIP_COMPUTED_DEFAULT is True
    assert resolve_skip_computed(None) is True
    assert resolve_skip_computed(False) is False


def test_a_second_eager_run_skips_what_is_up_to_date(db):
    _run(db)
    assert len(CALLS) == 3
    CALLS.clear()
    _run(db)
    assert CALLS == [], "nothing changed, so nothing should recompute"


def test_new_input_runs_only_the_new_location(db):
    _run(db)
    CALLS.clear()
    Level.save(4.0, db=db, subject="4")
    _run(db)
    assert CALLS == [4.0]


def test_false_recomputes_everything(db):
    _run(db)
    CALLS.clear()
    _run(db, skip_computed=False)
    assert len(CALLS) == 3


def test_a_pipeline_step_left_unset_follows_the_run(db):
    _run(db)
    CALLS.clear()
    with db.pipeline("p") as pipe:
        for_each(double, inputs={"x": Level}, outputs=[Doubled], subject=[])
    pipe.run_all(skip_computed=False)
    assert len(CALLS) == 3, "run_all(skip_computed=False) must recompute an unset step"
    CALLS.clear()
    pipe.run_all()
    assert CALLS == []
