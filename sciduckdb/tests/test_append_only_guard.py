"""The append-only guard (plan WP A2; D1, D3, D4, D10, D11).

Every statement that reaches DuckDB through a ``DuckConnection`` is checked
while the guard is on: UPDATE, DELETE, TRUNCATE, upserts, data-modifying
CTEs and data-dropping DDL are refused with ``AppendOnlyViolation``. The
one allowance is ``duck.allow_data_delete(reason, tables)``.
"""

import logging
import os
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path

import pandas as pd
import pytest

from sciduckdb import AppendOnlyViolation, DuckConnection, check_append_only
from sciduckdb.append_only import guard_enabled


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    db.execute("CREATE TABLE t (k INTEGER PRIMARY KEY, v VARCHAR, updated_at TIMESTAMP)")
    db.execute("INSERT INTO t VALUES (1, 'a', NULL), (2, 'b', NULL)")
    db.execute('CREATE TABLE "MyVar" (k INTEGER, v DOUBLE)')
    db.execute('INSERT INTO "MyVar" VALUES (1, 1.0), (2, 2.0)')
    yield db
    db.close()


def _rows(duck, table="t"):
    return duck.fetchall(f'SELECT * FROM "{table}" ORDER BY 1')


FORBIDDEN = {
    "update": "UPDATE t SET v = 'z' WHERE k = 1",
    "delete": "DELETE FROM t WHERE k = 1",
    "truncate": "TRUNCATE t",
    "do_update": "INSERT INTO t VALUES (1, 'z', NULL) ON CONFLICT (k) DO UPDATE SET v = excluded.v",
    "or_replace": "INSERT OR REPLACE INTO t VALUES (1, 'z', NULL)",
    "modifying_cte": "WITH d AS (DELETE FROM t WHERE k = 1 RETURNING *) SELECT * FROM d",
    "multi_statement": "SELECT 1; DELETE FROM t",
    "lowercase_update": "update t set v = 'z'",
}

_FRAME = pd.DataFrame({"x": [1]})

# Every DuckConnection method that runs caller SQL.
METHODS = {
    "execute": lambda d, sql: d.execute(sql),
    "fetchall": lambda d, sql: d.fetchall(sql),
    "fetchone": lambda d, sql: d.fetchone(sql),
    "fetchdf": lambda d, sql: d.fetchdf(sql),
    "fetchdf_if_open": lambda d, sql: d.fetchdf_if_open(sql),
    "fetch_table": lambda d, sql: d.fetch_table(sql),
    "_executemany": lambda d, sql: d._executemany(sql, [[]]),
    "_fetchall_with_frame": lambda d, sql: d._fetchall_with_frame(sql, _FRAME),
    "_fetchdf_with_frame": lambda d, sql: d._fetchdf_with_frame(sql, _FRAME),
}


# ----------------------------------------------------------------------
# Refusals
# ----------------------------------------------------------------------


@pytest.mark.parametrize("method", sorted(METHODS))
@pytest.mark.parametrize("form", sorted(FORBIDDEN))
def test_refuses_each_form_through_each_method(duck, append_only_guard, method, form):
    before = _rows(duck)
    with pytest.raises(AppendOnlyViolation, match="append-only"):
        METHODS[method](duck, FORBIDDEN[form])
    assert _rows(duck) == before
    # The connection is still usable afterwards.
    assert duck.fetchone("SELECT 1") == (1,)


def test_bulk_update_is_refused_while_it_exists(duck, append_only_guard):
    """A6 removes bulk_update; until then it is an UPDATE and refused."""
    if not hasattr(duck, "bulk_update"):
        pytest.skip("bulk_update removed (WP A6)")
    with pytest.raises(AppendOnlyViolation, match="UPDATE"):
        duck.bulk_update("t", ["k"], ["v"], [(1, "z")])
    assert _rows(duck)[0][1] == "a"


# A conflict "column" that turns insert_frame's DO NOTHING into DO UPDATE:
# stands in for a patched or future ``conflict=`` option.
_UPSERT_CONFLICT = ['k") DO UPDATE SET v = excluded.v --']


def test_insert_frame_checks_the_statement_it_builds(duck, append_only_guard):
    frame = pd.DataFrame({"k": [1], "v": ["z"], "updated_at": [None]})
    with pytest.raises(AppendOnlyViolation, match="DO UPDATE"):
        duck.insert_frame("t", frame, conflict=_UPSERT_CONFLICT)
    assert _rows(duck)[0][1] == "a"


def test_bulk_insert_checks_the_statement_it_builds(duck, append_only_guard):
    with pytest.raises(AppendOnlyViolation, match="DO UPDATE"):
        duck.bulk_insert("t", ["k", "v"], [(1, "z")], conflict_cols=_UPSERT_CONFLICT)
    assert _rows(duck)[0][1] == "a"


def test_frame_insert_with_do_nothing_passes(duck, append_only_guard):
    frame = pd.DataFrame({"k": [1, 3], "v": ["z", "c"]})
    duck.insert_frame("t", frame, conflict=["k"])
    duck.bulk_insert("t", ["k", "v"], [(4, "d")], conflict_cols=["k"])
    assert [r[:2] for r in _rows(duck)] == [(1, "a"), (2, "b"), (3, "c"), (4, "d")]


# ----------------------------------------------------------------------
# What stays allowed
# ----------------------------------------------------------------------


@pytest.mark.parametrize("sql", [
    "INSERT INTO t VALUES (1, 'z', NULL) ON CONFLICT DO NOTHING",
    "INSERT INTO t (k, v) VALUES (5, 'e') ON CONFLICT (k) DO NOTHING",
    "SELECT updated_at FROM t",
    "SELECT * FROM t WHERE v = 'DELETE' OR v = 'UPDATE'",
    'SELECT k AS "update" FROM t',
    "SELECT 1 -- delete from t",
    "CREATE TABLE IF NOT EXISTS u (x INTEGER, dropped BOOLEAN)",
    "CREATE OR REPLACE VIEW v_t AS SELECT * FROM t",
    "CREATE OR REPLACE MACRO m(x) AS x + 1",
    "ALTER TABLE t ADD COLUMN IF NOT EXISTS extra INTEGER",
    "CREATE INDEX IF NOT EXISTS t_v ON t (v)",
])
def test_allows(duck, append_only_guard, sql):
    duck.execute(sql)


def test_drop_view_is_not_checked(duck, append_only_guard):
    duck.execute("CREATE VIEW v_t AS SELECT * FROM t")
    duck.execute("DROP VIEW v_t")


def test_guard_is_off_without_the_fixture(duck):
    """A2 does not wire the guard in for good (that is A11)."""
    duck.execute("UPDATE t SET v = 'z' WHERE k = 1")
    assert _rows(duck)[0][1] == "z"


def test_guard_covers_connections_opened_before_it_and_turns_off_after(duck):
    with guard_enabled():
        with pytest.raises(AppendOnlyViolation):
            duck.execute("UPDATE t SET v = 'z'")
        with guard_enabled():  # re-entrant
            pass
        with pytest.raises(AppendOnlyViolation):
            duck.execute("UPDATE t SET v = 'z'")
    duck.execute("UPDATE t SET v = 'z' WHERE k = 1")
    assert _rows(duck)[0][1] == "z"


def test_reopen_keeps_the_guard(tmp_path, append_only_guard):
    db = DuckConnection(tmp_path / "x.duckdb")
    db.execute("CREATE TABLE t (x INTEGER)")
    db.close()
    db.reopen()
    with pytest.raises(AppendOnlyViolation):
        db.execute("DELETE FROM t")
    db.close()


# ----------------------------------------------------------------------
# D11: DDL that would drop data
# ----------------------------------------------------------------------


def test_drop_table_with_rows_refused_empty_allowed(duck, append_only_guard):
    with pytest.raises(AppendOnlyViolation, match="DROP TABLE"):
        duck.execute("DROP TABLE t")
    with pytest.raises(AppendOnlyViolation, match="DROP TABLE"):
        duck.execute('DROP TABLE IF EXISTS main."MyVar"')
    duck.execute("CREATE TABLE empty_t (x INTEGER)")
    duck.execute("DROP TABLE empty_t")
    duck.execute("DROP TABLE IF EXISTS never_existed")
    assert duck.table_exists("t") and duck.table_exists("MyVar")
    assert not duck.table_exists("empty_t")


def test_create_or_replace_table_with_rows_refused(duck, append_only_guard):
    with pytest.raises(AppendOnlyViolation, match="CREATE OR REPLACE TABLE"):
        duck.execute("CREATE OR REPLACE TABLE t (x INTEGER)")
    duck.execute("CREATE TABLE empty_t (x INTEGER)")
    duck.execute("CREATE OR REPLACE TABLE empty_t (y INTEGER)")
    duck.execute("CREATE OR REPLACE TABLE brand_new (y INTEGER)")
    assert len(_rows(duck)) == 2


def test_alter_drop_column_with_values_refused_all_null_allowed(duck, append_only_guard):
    with pytest.raises(AppendOnlyViolation, match="DROP COLUMN"):
        duck.execute("ALTER TABLE t DROP COLUMN v")
    duck.execute("ALTER TABLE t DROP COLUMN updated_at")  # all NULL
    duck.execute("ALTER TABLE t DROP COLUMN IF EXISTS not_a_column")
    assert duck.fetch_table("SELECT * FROM t")[0] == ["k", "v"]


def test_ddl_check_inside_a_transaction_does_not_abort_it(duck, append_only_guard):
    with duck.transaction("ddl"):
        duck.execute("CREATE TABLE empty_t (x INTEGER)")
        duck.execute("DROP TABLE empty_t")
        duck.execute("DROP TABLE IF EXISTS never_existed")
        duck.execute("INSERT INTO t VALUES (3, 'c', NULL)")
    assert len(_rows(duck)) == 3


def test_read_only_connection_skips_ddl_queries(tmp_path, append_only_guard):
    path = tmp_path / "ro.duckdb"
    rw = DuckConnection(path)
    rw.execute("CREATE TABLE t (x INTEGER)")
    rw.execute("INSERT INTO t VALUES (1)")
    rw.close()
    ro = DuckConnection(path, read_only=True)
    assert ro.fetchall("SELECT x FROM t") == [(1,)]
    with pytest.raises(AppendOnlyViolation):
        ro.execute("DELETE FROM t")
    ro.close()


# ----------------------------------------------------------------------
# The one allowance
# ----------------------------------------------------------------------


def test_allowance_permits_delete_on_its_tables_only(duck, append_only_guard):
    with duck.allow_data_delete("variant delete", ["MyVar"]):
        duck.execute('DELETE FROM "MyVar" WHERE k = 1')
        duck.execute("DELETE FROM myvar WHERE k = 2")  # identifiers ignore case
        with pytest.raises(AppendOnlyViolation, match="not in allow_data_delete"):
            duck.execute("DELETE FROM t WHERE k = 1")
        with pytest.raises(AppendOnlyViolation, match="UPDATE"):
            duck.execute('UPDATE "MyVar" SET v = 0')
        with pytest.raises(AppendOnlyViolation, match="TRUNCATE"):
            duck.execute('TRUNCATE "MyVar"')
        with pytest.raises(AppendOnlyViolation, match="DO UPDATE"):
            duck.execute(
                "INSERT INTO t VALUES (1, 'z', NULL) ON CONFLICT (k) DO UPDATE SET v = 'z'"
            )
    assert _rows(duck, "MyVar") == []
    assert len(_rows(duck)) == 2


def test_allowance_ends_at_exit(duck, append_only_guard):
    with duck.allow_data_delete("variant delete", "MyVar"):
        pass
    with pytest.raises(AppendOnlyViolation):
        duck.execute('DELETE FROM "MyVar"')


def test_allowance_is_per_thread(duck, append_only_guard):
    errors = []

    def other():
        try:
            duck.execute('DELETE FROM "MyVar" WHERE k = 1')
        except AppendOnlyViolation as exc:
            errors.append(exc)

    with duck.allow_data_delete("variant delete", ["MyVar"]):
        th = threading.Thread(target=other)
        th.start()
        th.join()
    assert len(errors) == 1
    assert len(_rows(duck, "MyVar")) == 2


def test_allowance_is_per_connection(duck, append_only_guard):
    other = DuckConnection(":memory:")
    other.execute("CREATE TABLE MyVar (k INTEGER)")
    try:
        with duck.allow_data_delete("variant delete", ["MyVar"]):
            with pytest.raises(AppendOnlyViolation):
                other.execute("DELETE FROM MyVar")
    finally:
        other.close()


def test_allowance_needs_reason_and_tables(duck):
    with pytest.raises(ValueError):
        with duck.allow_data_delete("", ["MyVar"]):
            pass
    with pytest.raises(ValueError):
        with duck.allow_data_delete("why", []):
            pass


# ----------------------------------------------------------------------
# Transactions and logs
# ----------------------------------------------------------------------


def test_refusal_inside_a_transaction_leaves_the_database_unchanged(duck, append_only_guard):
    before = _rows(duck)
    with pytest.raises(AppendOnlyViolation):
        with duck.transaction("mixed"):
            duck.execute("INSERT INTO t VALUES (3, 'c', NULL)")
            duck.execute("UPDATE t SET v = 'z'")
    assert _rows(duck) == before
    assert duck._tx_depth == 0


def test_refusal_logs_error(duck, append_only_guard, caplog):
    with caplog.at_level(logging.DEBUG, logger="sciduck"):
        with pytest.raises(AppendOnlyViolation):
            duck.execute("UPDATE t SET v = 'z'")
    refused = [r for r in caplog.records
               if r.levelno == logging.ERROR and "append-only: REFUSED" in r.getMessage()]
    assert len(refused) == 1
    msg = refused[0].getMessage()
    assert "UPDATE" in msg and "thread=" in msg and "tx_owner=" in msg


def test_allowed_delete_logs_info(duck, append_only_guard, caplog):
    with caplog.at_level(logging.INFO, logger="sciduck"):
        with duck.allow_data_delete("variant delete", ["MyVar"]):
            duck.execute('DELETE FROM "MyVar" WHERE k = 1')
    info = [r.getMessage() for r in caplog.records if r.levelno == logging.INFO]
    assert any("allow_data_delete OPEN" in m and "variant delete" in m for m in info)
    assert any("data delete ALLOWED" in m and "MyVar" in m for m in info)
    assert any("allow_data_delete CLOSED" in m for m in info)


# ----------------------------------------------------------------------
# The pure check, and its cost
# ----------------------------------------------------------------------


def test_check_append_only_without_a_connection_skips_ddl():
    check_append_only("DROP TABLE t")  # no con: nothing to ask
    with pytest.raises(AppendOnlyViolation):
        check_append_only("delete from t")


def test_prefilter_cost_is_small():
    sql = "INSERT INTO t (k, v, updated_at) SELECT k, v, updated_at FROM _insert_frame"
    n = 20000
    t0 = time.perf_counter()
    for _ in range(n):
        check_append_only(sql)
    per_call_us = (time.perf_counter() - t0) / n * 1e6
    print(f"check_append_only pre-filter miss: {per_call_us:.2f} us/statement")
    assert per_call_us < 50


# ----------------------------------------------------------------------
# The env var switch (run existing files under the guard, unedited)
# ----------------------------------------------------------------------


def test_env_var_runs_unedited_tests_under_the_guard(tmp_path):
    (tmp_path / "conftest.py").write_text(
        "from sciduckdb.testing import append_only_guard, append_only_guard_from_env  # noqa\n"
    )
    (tmp_path / "test_inner.py").write_text(textwrap.dedent("""
        from sciduckdb import DuckConnection

        def test_update():
            d = DuckConnection(":memory:")
            d.execute("CREATE TABLE t (x INTEGER)")
            d.execute("UPDATE t SET x = 1")
    """))
    src = str(Path(__file__).resolve().parent.parent / "src")
    base_env = {**os.environ, "PYTHONPATH": src + os.pathsep + os.environ.get("PYTHONPATH", "")}

    # One run only (a pytest subprocess is slow to start); the env-unset path
    # is test_guard_is_off_without_the_fixture, in this process.
    env = {**base_env, "SCISTACK_APPEND_ONLY_GUARD": "1"}
    on = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", str(tmp_path)],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=180,
    )
    assert on.returncode == 1, on.stdout + on.stderr
    assert "AppendOnlyViolation" in on.stdout
