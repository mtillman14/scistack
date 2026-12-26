"""``remember_reads``: an exact repeat is answered from memory, until anything
changes (.claude/plan-submodule-step-view.md, stage 0)."""

import threading

import pytest

from sciduckdb import DuckConnection, statement_tally
from sciduckdb.read_memo import remember_reads


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    db.execute("CREATE TABLE t (a INTEGER, l INTEGER[])")
    db.execute("INSERT INTO t VALUES (1, [1, 2])")
    yield db
    db.close()


def _asks(duck, sql="SELECT a FROM t", params=None, fetch="fetchall"):
    with statement_tally("t") as tally:
        answer = getattr(duck, fetch)(sql, params)
    return answer, tally.count


def test_a_repeat_is_asked_once_only_inside_the_block(duck):
    assert _asks(duck)[1] == _asks(duck)[1] == 1
    with remember_reads(duck):
        assert _asks(duck) == ([(1,)], 1)
        assert _asks(duck) == ([(1,)], 0)
        assert _asks(duck, fetch="fetchone") == ((1,), 1)
        assert _asks(duck, fetch="fetchone") == ((1,), 0)
    assert _asks(duck)[1] == 1


def test_a_write_a_rollback_and_a_new_table_are_seen(duck):
    with remember_reads(duck):
        _asks(duck)
        duck.execute("INSERT INTO t VALUES (2, NULL)")
        assert _asks(duck) == ([(1,), (2,)], 1)
        with pytest.raises(ZeroDivisionError), duck.transaction("x"):
            duck.execute("INSERT INTO t VALUES (3, NULL)")
            assert len(_asks(duck)[0]) == 3
            raise ZeroDivisionError
        assert _asks(duck)[0] == [(1,), (2,)]
        named = "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'later'"
        assert _asks(duck, named)[0] == [(0,)]
        duck.execute("CREATE TABLE later (a INTEGER)")
        assert _asks(duck, named)[0] == [(1,)]


def test_a_caller_cannot_change_the_next_answer(duck):
    with remember_reads(duck):
        for _ in range(3):
            rows, _n = _asks(duck, "SELECT l FROM t")
            assert rows == [([1, 2],)]
            rows[0][0].append(9)
            rows.append("x")


def test_the_same_looking_parameter_of_another_type_is_another_question(duck):
    with remember_reads(duck):
        for value in (1, 1.0, True, "1"):
            assert _asks(duck, "SELECT typeof(?)", [value])[1] == 1


@pytest.mark.parametrize("sql", ["SELECT random()", "SELECT now()", "SELECT count(*) FROM glob('*.x')"])
def test_what_can_answer_differently_is_always_asked(duck, sql):
    with remember_reads(duck):
        assert _asks(duck, sql)[1] == _asks(duck, sql)[1] == 1


def test_another_thread_is_never_answered_from_memory(duck):
    seen = []
    with remember_reads(duck):
        _asks(duck)
        thread = threading.Thread(target=lambda: seen.append(_asks(duck)[1]))
        thread.start()
        thread.join()
    assert seen == [1]
