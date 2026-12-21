"""Statement timing and the per-request tally (``sciduckdb.statement_timing``).

Why: a 3–5 s GUI ``get_pipeline`` for ~10 nodes was ~40 steps of 50–150 ms
each, and the log could not say whether the time was SQL, DDL commits or
Python (scistack-debug.log 2026-12-08, ``.claude/plan-get-pipeline-perf.md``).
These tests hold the contract the GUI's per-RPC ``[sql-tally]`` line relies on:
every statement through ``DuckConnection`` counts toward the tallies open in
its context, and nothing else's.
"""

import logging
import threading

import pytest

from sciduckdb import DuckConnection, statement_tally
from sciduckdb import statement_timing


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    yield db
    db.close()


class TestTallyCountsEveryStatementKind:
    def test_each_locked_method_is_counted(self, duck):
        import pandas as pd

        with statement_tally("t") as tally:
            duck.execute("CREATE TABLE t (a INTEGER)")
            duck.execute("INSERT INTO t VALUES (1)")
            duck.fetchall("SELECT * FROM t")
            duck.fetchone("SELECT 1")
            duck.fetchdf("SELECT * FROM t")
            duck.fetchdf_if_open("SELECT * FROM t")
            duck.fetch_table("SELECT * FROM t")
            duck.insert_frame("t", pd.DataFrame({"a": [2, 3]}))
            with duck.transaction("x"):
                duck.execute("INSERT INTO t VALUES (4)")
        assert tally.by_op == {
            "execute": 3, "fetchall": 1, "fetchone": 1, "fetchdf": 1,
            "fetchdf_if_open": 1, "fetch_table": 1, "insert_frame": 1,
            "begin": 1, "commit": 1,
        }
        assert tally.count == sum(tally.by_op.values())
        assert tally.sql_s > 0

    def test_failing_statement_is_counted_and_still_raises(self, duck):
        with statement_tally("t") as tally:
            with pytest.raises(Exception):
                duck.fetchall("SELECT * FROM no_such_table")
        assert tally.count == 1

    def test_nothing_counted_outside_the_block(self, duck):
        with statement_tally("t") as tally:
            duck.fetchall("SELECT 1")
        duck.fetchall("SELECT 2")
        assert tally.count == 1


class TestShapes:
    def test_same_query_with_different_values_groups_together(self, duck):
        with statement_tally("t") as tally:
            duck.fetchall("SELECT 1 WHERE 'a' = 'a'")
            duck.fetchall("SELECT 2 WHERE 'b' = 'b'")
            duck.fetchall("SELECT ? IN (?, ?, ?)", [1, 1, 2, 3])
            duck.fetchall("SELECT ? IN (?, ?)", [1, 1, 2])
        assert len(tally.by_shape) == 2
        assert sorted(s.count for s in tally.by_shape.values()) == [2, 2]

    def test_shape_blanks_literals_and_collapses_whitespace(self):
        shape = statement_timing.sql_shape(
            "SELECT  a\n FROM t WHERE x = 'it''s' AND y = 4.5 AND z IN (?, ?, ?)"
        )
        assert shape == "SELECT a FROM t WHERE x = '?' AND y = ? AND z IN (?, …)"

    def test_summary_names_the_costliest_shape_first(self):
        """Stated times, not measured ones: on a CI runner a first ``SELECT 1``
        took longer than counting 3 million rows (v0.4.70, 2026-12-21)."""
        with statement_tally("label") as tally:
            statement_timing.record("fetchall", "SELECT 1", 0.001)
            statement_timing.record("fetchall", "SELECT COUNT(*) FROM range(3000000)", 0.002)
        text = tally.summary(top=2)
        assert text.startswith("[sql-tally] label: 2 statement(s)")
        assert text.splitlines()[1].startswith("  by kind: SELECT 2x")
        assert "range(?)" in text.splitlines()[2]


class TestIsolation:
    def test_nested_tallies_both_count(self, duck):
        with statement_tally("outer") as outer:
            duck.fetchall("SELECT 1")
            with statement_tally("inner") as inner:
                duck.fetchall("SELECT 2")
        assert (outer.count, inner.count) == (2, 1)

    def test_another_threads_statements_are_not_counted(self, duck):
        """The GUI serves each RPC on its own thread; a concurrent request's
        statements must not land in this request's tally."""
        with statement_tally("t") as tally:
            worker = threading.Thread(target=lambda: duck.fetchall("SELECT 1"))
            worker.start()
            worker.join()
            duck.fetchall("SELECT 2")
        assert tally.count == 1


class TestFirstAfterOpen:
    def test_reopen_resets_the_count_and_flags_the_first_statement(
        self, tmp_path, caplog
    ):
        db = DuckConnection(tmp_path / "f.duckdb")
        try:
            db.fetchall("SELECT 1")
            db.close()
            db.reopen()
            with caplog.at_level(logging.DEBUG, logger="sciduck"):
                with statement_tally("t") as tally:
                    db.fetchall("SELECT 1")
                    db.fetchall("SELECT 2")
            assert tally.first_after_open == 1
            assert any(
                "first statement after open" in r.getMessage() for r in caplog.records
            )
        finally:
            db.close()


class TestSlowStatementLog:
    def test_statement_over_threshold_is_logged_with_its_shape(
        self, duck, caplog, monkeypatch
    ):
        duck.fetchall("SELECT 0")  # past the first-after-open line
        monkeypatch.setattr(statement_timing, "SLOW_STATEMENT_S", 0.0)
        with caplog.at_level(logging.DEBUG, logger="sciduck"):
            duck.fetchall("SELECT 42")
        slow = [r.getMessage() for r in caplog.records if "[sql] slow" in r.getMessage()]
        assert slow and "SELECT ?" in slow[-1]
