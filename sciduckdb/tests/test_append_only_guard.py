"""The append-only guard (plan WP A2, always on since A11; D1, D3, D4,
D10, D11).

Every statement that reaches DuckDB through a ``DuckConnection`` is
checked: UPDATE, DELETE, TRUNCATE, upserts, data-modifying CTEs and
data-dropping DDL are refused with ``AppendOnlyViolation``. The one
allowance is ``duck.allow_data_delete(reason, tables)``.
"""

import logging
import threading
import time

import pandas as pd
import pytest

from sciduckdb import AppendOnlyViolation, DuckConnection, check_append_only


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
def test_refuses_each_form_through_each_method(duck, method, form):
    before = _rows(duck)
    with pytest.raises(AppendOnlyViolation, match="append-only"):
        METHODS[method](duck, FORBIDDEN[form])
    assert _rows(duck) == before
    # The connection is still usable afterwards.
    assert duck.fetchone("SELECT 1") == (1,)


def test_bulk_update_is_gone(duck):
    """WP A6 removed bulk_update (an UPDATE); nothing writes in place."""
    assert not hasattr(duck, "bulk_update")


# A conflict "column" that turns insert_frame's DO NOTHING into DO UPDATE:
# stands in for a patched or future ``conflict=`` option.
_UPSERT_CONFLICT = ['k") DO UPDATE SET v = excluded.v --']


def test_insert_frame_checks_the_statement_it_builds(duck):
    frame = pd.DataFrame({"k": [1], "v": ["z"], "updated_at": [None]})
    with pytest.raises(AppendOnlyViolation, match="DO UPDATE"):
        duck.insert_frame("t", frame, conflict=_UPSERT_CONFLICT)
    assert _rows(duck)[0][1] == "a"


def test_bulk_insert_checks_the_statement_it_builds(duck):
    with pytest.raises(AppendOnlyViolation, match="DO UPDATE"):
        duck.bulk_insert("t", ["k", "v"], [(1, "z")], conflict_cols=_UPSERT_CONFLICT)
    assert _rows(duck)[0][1] == "a"


def test_frame_insert_with_do_nothing_passes(duck):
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
def test_allows(duck, sql):
    duck.execute(sql)


def test_drop_view_is_not_checked(duck):
    duck.execute("CREATE VIEW v_t AS SELECT * FROM t")
    duck.execute("DROP VIEW v_t")


def test_guard_is_always_on(tmp_path):
    """WP A11: every DuckConnection is guarded from the moment it opens;
    there is no switch, fixture or environment variable (D3)."""
    db = DuckConnection(tmp_path / "on.duckdb")
    try:
        db.execute("CREATE TABLE t (x INTEGER)")
        db.execute("INSERT INTO t VALUES (1)")
        with pytest.raises(AppendOnlyViolation):
            db.execute("UPDATE t SET x = 2")
        assert db.fetchall("SELECT x FROM t") == [(1,)]
    finally:
        db.close()


def test_a_cursor_of_the_connection_is_guarded_too(duck):
    cur = duck.con.cursor()
    with pytest.raises(AppendOnlyViolation):
        cur.execute("DELETE FROM t")
    assert len(_rows(duck)) == 2


def test_reopen_keeps_the_guard(tmp_path):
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


def test_drop_table_with_rows_refused_empty_allowed(duck):
    with pytest.raises(AppendOnlyViolation, match="DROP TABLE"):
        duck.execute("DROP TABLE t")
    with pytest.raises(AppendOnlyViolation, match="DROP TABLE"):
        duck.execute('DROP TABLE IF EXISTS main."MyVar"')
    duck.execute("CREATE TABLE empty_t (x INTEGER)")
    duck.execute("DROP TABLE empty_t")
    duck.execute("DROP TABLE IF EXISTS never_existed")
    assert duck.table_exists("t") and duck.table_exists("MyVar")
    assert not duck.table_exists("empty_t")


def test_create_or_replace_table_with_rows_refused(duck):
    with pytest.raises(AppendOnlyViolation, match="CREATE OR REPLACE TABLE"):
        duck.execute("CREATE OR REPLACE TABLE t (x INTEGER)")
    duck.execute("CREATE TABLE empty_t (x INTEGER)")
    duck.execute("CREATE OR REPLACE TABLE empty_t (y INTEGER)")
    duck.execute("CREATE OR REPLACE TABLE brand_new (y INTEGER)")
    assert len(_rows(duck)) == 2


def test_alter_drop_column_with_values_refused_all_null_allowed(duck):
    with pytest.raises(AppendOnlyViolation, match="DROP COLUMN"):
        duck.execute("ALTER TABLE t DROP COLUMN v")
    duck.execute("ALTER TABLE t DROP COLUMN updated_at")  # all NULL
    duck.execute("ALTER TABLE t DROP COLUMN IF EXISTS not_a_column")
    assert duck.fetch_table("SELECT * FROM t")[0] == ["k", "v"]


def test_ddl_check_inside_a_transaction_does_not_abort_it(duck):
    with duck.transaction("ddl"):
        duck.execute("CREATE TABLE empty_t (x INTEGER)")
        duck.execute("DROP TABLE empty_t")
        duck.execute("DROP TABLE IF EXISTS never_existed")
        duck.execute("INSERT INTO t VALUES (3, 'c', NULL)")
    assert len(_rows(duck)) == 3


def test_read_only_connection_skips_ddl_queries(tmp_path):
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


def test_allowance_permits_delete_on_its_tables_only(duck):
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


def test_allowance_ends_at_exit(duck):
    with duck.allow_data_delete("variant delete", "MyVar"):
        pass
    with pytest.raises(AppendOnlyViolation):
        duck.execute('DELETE FROM "MyVar"')


def test_allowance_is_per_thread(duck):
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


def test_allowance_is_per_connection(duck):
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


def test_refusal_inside_a_transaction_leaves_the_database_unchanged(duck):
    before = _rows(duck)
    with pytest.raises(AppendOnlyViolation):
        with duck.transaction("mixed"):
            duck.execute("INSERT INTO t VALUES (3, 'c', NULL)")
            duck.execute("UPDATE t SET v = 'z'")
    assert _rows(duck) == before
    assert duck._tx_depth == 0


def test_refusal_logs_error(duck, caplog):
    with caplog.at_level(logging.DEBUG, logger="sciduck"):
        with pytest.raises(AppendOnlyViolation):
            duck.execute("UPDATE t SET v = 'z'")
    refused = [r for r in caplog.records
               if r.levelno == logging.ERROR and "append-only: REFUSED" in r.getMessage()]
    assert len(refused) == 1
    msg = refused[0].getMessage()
    assert "UPDATE" in msg and "thread=" in msg and "tx_owner=" in msg


def test_allowed_delete_logs_info(duck, caplog):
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

