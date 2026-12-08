"""One connection, one transaction: other threads' writes wait their turn.

A DuckDB connection has exactly one transaction context. Before 2026-12-08 a
second thread's BEGIN was issued on top of an open one ("cannot start a
transaction within a transaction"), and a second thread's autocommit write
landed inside the other thread's transaction (rolled back with it). Found by
the Best Player e2e probe: a GUI Extract while a run saved failed the run
with "SciStack internal error" (.claude/plan-e2e-best-player-submodules.md,
Phase 0 findings). Reads still run between statements, so a GUI never
freezes during a long save.
"""

import logging
import threading

import pytest

from sciduckdb import DuckConnection, TransactionWaitTimeout
from sciduckdb import connection as connection_mod

#: How long a test lets a blocked thread prove it is blocked.
BLOCKED_S = 0.3


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    db.execute("CREATE TABLE t (x INTEGER)")
    yield db
    db.close()


def _rows(duck) -> list:
    return [r[0] for r in duck.fetchall("SELECT x FROM t ORDER BY x")]


def _in_thread(fn):
    """Run *fn* in a thread; returns (thread, errors list)."""
    errors: list = []

    def body():
        try:
            fn()
        except BaseException as exc:  # noqa: BLE001 - reported by the test
            errors.append(exc)

    t = threading.Thread(target=body, daemon=True)
    t.start()
    return t, errors


def test_a_second_thread_s_transaction_waits_for_the_open_one(duck):
    def other():
        with duck.transaction("other"):
            duck.execute("INSERT INTO t VALUES (2)")

    with duck.transaction("owner"):
        duck.execute("INSERT INTO t VALUES (1)")
        t, errors = _in_thread(other)
        t.join(BLOCKED_S)
        assert t.is_alive(), f"the second BEGIN did not wait: {errors}"
    t.join(5)
    assert not t.is_alive() and errors == []
    assert _rows(duck) == [1, 2]
    assert duck._tx_owner is None


def test_a_write_from_another_thread_survives_the_owner_s_rollback(duck):
    t = None
    with pytest.raises(RuntimeError, match="owner fails"):
        with duck.transaction("owner"):
            duck.execute("INSERT INTO t VALUES (1)")
            t, errors = _in_thread(lambda: duck.execute("INSERT INTO t VALUES (2)"))
            t.join(BLOCKED_S)
            assert t.is_alive(), "the autocommit write landed inside the open transaction"
            raise RuntimeError("owner fails")
    t.join(5)
    assert errors == []
    assert _rows(duck) == [2]


def test_reads_from_another_thread_do_not_wait(duck):
    seen: list = []
    with duck.transaction("owner"):
        t, errors = _in_thread(lambda: seen.append(duck.fetchall("SELECT 1")))
        t.join(5)
        assert not t.is_alive() and errors == [] and seen == [[(1,)]]


def test_a_long_wait_names_the_owner_and_then_gives_up(duck, monkeypatch, caplog):
    monkeypatch.setattr(connection_mod, "TX_WAIT_LOG_EVERY_S", 0.05)
    monkeypatch.setattr(connection_mod, "TX_WAIT_LIMIT_S", 0.3)
    caplog.set_level(logging.WARNING, logger=connection_mod.logger.name)
    with duck.transaction("slow owner"):
        t, errors = _in_thread(lambda: duck.execute("INSERT INTO t VALUES (2)"))
        t.join(5)
    assert len(errors) == 1 and isinstance(errors[0], TransactionWaitTimeout)
    assert "slow owner" in str(errors[0])
    assert any("waiting" in r.message and "slow owner" in r.message for r in caplog.records)
    assert _rows(duck) == []
