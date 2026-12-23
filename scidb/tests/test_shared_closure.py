"""Inside ``current_record_snapshot`` a set of records' upstream walk, the
settings reads and the per-variable key counts run once each
(.claude/plan-canvas-refresh-speed.md, Stage 1), and again after a write."""

import pytest

from sciduckdb import statement_tally
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import query as pq
from scidb.provenance.intent import load_statements_sql
from scidb.provenance.status import step_status
from scidb.store.unrecorded import partial_keys


class ShRaw(BaseVariable):
    schema_version = 1


class ShMid(BaseVariable):
    schema_version = 1


class ShOut(BaseVariable):
    schema_version = 1


def sh_double(x):
    return x * 2


def sh_add(x, k):
    return x + k


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "s.duckdb", ["subject", "trial"])
    # Uneven on purpose: subject 2 has no trial 2.
    for subject, trial in (("1", "1"), ("1", "2"), ("2", "1")):
        ShRaw.save(int(subject) * 10 + int(trial), subject=subject, trial=trial)
    _run()
    yield db
    db.close()


def _run():
    for_each(sh_double, inputs={"x": ShRaw}, outputs=[ShMid], subject=[], trial=[])
    for_each(sh_add, inputs={"x": ShMid, "k": 1}, outputs=[ShOut], subject=[], trial=[])


def _verdicts(db):
    return [
        step_status(db, fn, [out]).to_dict() for fn, out in ((sh_double, ShMid), (sh_add, ShOut))
    ]


def _walks(tally):
    return sum(st.count for s, st in tally.by_shape.items() if s.startswith("WITH RECURSIVE anc"))


def test_statuses_are_the_same_and_the_walks_are_fewer(db):
    with statement_tally("alone") as alone:
        expected = _verdicts(db)
    with pq.current_record_snapshot(db._duck), statement_tally("shared") as shared:
        assert _verdicts(db) == expected
        assert _verdicts(db) == expected, "a reader changed a shared answer"
    assert _walks(alone) > 0
    assert _walks(shared) < 2 * _walks(alone)


def test_the_same_records_in_any_order_are_one_walk(db):
    rids = [r for (r,) in db._duck.fetchall("SELECT record_id FROM _record WHERE type = 'ShOut'")]
    assert len(rids) == 3
    with pq.current_record_snapshot(db._duck), statement_tally("t") as tally:
        first = pq.branch_params_batch(db._duck, rids)
        assert pq.branch_params_batch(db._duck, rids[::-1]) == first
        assert _walks(tally) == 1
        pq.branch_params_batch(db._duck, rids, max_depth=1)
        assert _walks(tally) == 2, "another depth is another answer"


def test_a_write_inside_the_build_is_seen(db):
    with pq.current_record_snapshot(db._duck):
        before = _verdicts(db)
        assert not any(v["needs_running"] for v in before)
        ShRaw.save(999, subject="1", trial="1")
        changed = _verdicts(db)
        assert changed[0]["needs_running"]
        _run()
        assert not any(v["needs_running"] for v in _verdicts(db))
    assert changed != before


def test_settings_and_key_counts_are_read_once(db):
    def ask():
        return load_statements_sql(db._duck, aspect="columns"), partial_keys(db, ["ShRaw"])

    expected = ask()
    with pq.current_record_snapshot(db._duck):
        assert ask() == expected
        with statement_tally("again") as again:
            assert ask() == expected
        assert again.count == 0
