"""Judging steps inside ``current_record_snapshot`` gives the answers judging
them alone gives, with fewer queries, whatever changed in between
(.claude/plan-submodule-step-view.md, stage 0)."""

import pytest

from sciduckdb import read_memo, statement_tally
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import query as pq
from scidb.provenance.status import step_status
from scidb.store import exclusions as ex


class JrRaw(BaseVariable):
    schema_version = 1


class JrMid(BaseVariable):
    schema_version = 1


class JrOut(BaseVariable):
    schema_version = 1


def jr_double(x):
    return x * 2


def jr_add(x, k):
    return x + k


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "s.duckdb", ["subject", "trial"])
    for subject, trial in (("1", "1"), ("1", "2"), ("2", "1")):  # uneven
        JrRaw.save(int(subject) * 10 + int(trial), subject=subject, trial=trial)
    _run(1)
    yield db
    db.close()


def _run(k):
    for_each(jr_double, inputs={"x": JrRaw}, outputs=[JrMid], subject=[], trial=[])
    for_each(jr_add, inputs={"x": JrMid, "k": k}, outputs=[JrOut], subject=[], trial=[])


def _judge(db):
    return [step_status(db, f, [o]).to_dict() for f, o in ((jr_double, JrMid), (jr_add, JrOut))]


def test_the_same_answers_after_every_kind_of_change(db):
    def data_two_steps_up():
        JrRaw.save(99, subject="1", trial="2")

    def a_new_place():
        JrRaw.save(5, subject="2", trial="3")

    def an_exclusion():
        ex.exclude_schema("test", db=db, subject="2", trial="1")

    seen = []
    with pq.current_record_snapshot(db._duck):  # one block over every change
        for change in (lambda: None, data_two_steps_up, lambda: _run(1), a_new_place,
                       lambda: _run(2), an_exclusion, lambda: JrMid.save(7, subject="1", trial="1")):
            change()
            shared = _judge(db)
            token = pq._SNAPSHOT.set(None)
            memo = read_memo._MEMO.set(None)
            try:
                alone = _judge(db)
            finally:
                read_memo._MEMO.reset(memo)
                pq._SNAPSHOT.reset(token)
            assert shared == alone
            seen.append([v["status_line"] for v in shared])
    assert len({str(s) for s in seen}) >= 4, seen  # the changes were real


def test_fewer_queries(db, caplog):
    with statement_tally("alone") as alone:
        expected = _judge(db)
    with caplog.at_level("INFO", logger="sciduck"), pq.current_record_snapshot(db._duck), statement_tally("t") as t:
        assert _judge(db) == expected
    assert t.count < 0.75 * alone.count, (t.count, alone.count)
    assert "repeats answered from memory=" in caplog.text


def test_when_a_record_was_saved_is_read_once(db):
    rids = [r for (r,) in db._duck.fetchall("SELECT record_id FROM _record")]
    alone = pq.saved_at_batch(db._duck, [*rids, "no such record"])
    with pq.current_record_snapshot(db._duck):
        assert {r: t for x in rids for r, t in pq.saved_at_batch(db._duck, [x]).items()} == alone
        with statement_tally("t") as t:
            assert pq.saved_at_batch(db._duck, rids) == alone
    assert t.count == 0
