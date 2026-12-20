"""``DuckConnection.table_exists`` asks the database once per name, until a
statement that may add or remove a table runs.

Why: one GUI canvas build asked "does this table exist" about 80 times, from
some 20 callers, for tables that had not changed (scistack-debug.log
2026-12-18: 1,818 of these in four minutes, each waiting its turn on the one
connection behind 22 queued builds). Plan: .claude/plan-get-pipeline-pileup.md.
"""

import logging

import pytest

from sciduckdb import DuckConnection, statement_tally
from sciduckdb.append_only import may_change_tables


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    yield db
    db.close()


def _asks(duck, name):
    with statement_tally("t") as tally:
        answer = duck.table_exists(name)
    return answer, tally.count


def test_a_repeated_question_is_asked_once(duck):
    duck.execute("CREATE TABLE t (a INTEGER)")
    assert _asks(duck, "t") == (True, 1)
    assert _asks(duck, "t") == (True, 0)
    assert _asks(duck, "missing") == (False, 1)
    assert _asks(duck, "missing") == (False, 0)


def test_reads_and_row_writes_keep_the_answers(duck):
    duck.execute("CREATE TABLE t (a INTEGER)")
    duck.table_exists("t")
    duck.execute("INSERT INTO t VALUES (1)")
    duck.fetchall("SELECT * FROM t")
    with duck.transaction("rows"):
        duck.execute("INSERT INTO t VALUES (2)")
    assert _asks(duck, "t") == (True, 0)


def test_creating_a_table_is_seen_at_once(duck, caplog):
    assert duck.table_exists("t") is False
    with caplog.at_level(logging.DEBUG, logger="sciduck"):
        duck.execute("CREATE TABLE t (a INTEGER)")
    assert "table_exists: forgot 1 remembered answer(s) before: CREATE TABLE t" in caplog.text
    assert _asks(duck, "t") == (True, 1)


def test_dropping_a_table_is_seen_at_once(duck):
    duck.execute("CREATE TABLE t (a INTEGER)")
    assert duck.table_exists("t") is True
    duck.execute("DROP TABLE t")
    assert duck.table_exists("t") is False


def test_a_view_counts_and_its_creation_is_seen(duck):
    duck.execute("CREATE TABLE t (a INTEGER)")
    assert duck.table_exists("v") is False
    duck.execute("CREATE VIEW v AS SELECT * FROM t")
    assert duck.table_exists("v") is True


def test_a_rolled_back_create_is_not_remembered(duck):
    with pytest.raises(RuntimeError):
        with duck.transaction("doomed"):
            duck.execute("CREATE TABLE t (a INTEGER)")
            assert duck.table_exists("t") is True
            raise RuntimeError("undo")
    assert duck.table_exists("t") is False


def test_reopening_the_file_asks_again(tmp_path):
    duck = DuckConnection(str(tmp_path / "f.duckdb"))
    try:
        assert duck.table_exists("t") is False
        duck.close()
        other = DuckConnection(str(tmp_path / "f.duckdb"))
        other.execute("CREATE TABLE t (a INTEGER)")
        other.close()
        duck.reopen()
        assert duck.table_exists("t") is True
    finally:
        duck.close()


def test_an_answer_read_before_a_create_is_not_stored_after_it(duck):
    """Thread A reads "absent", thread B creates the table, A stores: A's
    answer must not outlive B's statement."""
    real = duck.fetchall

    def fetchall_then_create(sql, params=None):
        rows = real(sql, params)
        duck.fetchall = real
        duck.execute("CREATE TABLE t (a INTEGER)")
        return rows

    duck.fetchall = fetchall_then_create
    assert duck.table_exists("t") is False  # true when it was read
    assert duck.table_exists("t") is True


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT 1", False),
        ("  with x AS (SELECT 1) SELECT * FROM x", False),
        ("INSERT INTO t VALUES (1)", False),
        ("DELETE FROM t", False),
        ("BEGIN TRANSACTION", False),
        ("COMMIT", False),
        ("SELECT 1;", False),
        ("CREATE TABLE t (a INTEGER)", True),
        ("create view v as select 1", True),
        ("DROP TABLE t", True),
        ("ALTER TABLE t RENAME TO u", True),
        ("ROLLBACK", True),
        ("ATTACH 'x.duckdb' AS x", True),
        ("SELECT 1; CREATE TABLE t (a INTEGER)", True),
        ("-- note\nCREATE TABLE t (a INTEGER)", True),
        (None, True),
    ],
)
def test_which_statements_may_change_tables(sql, expected):
    assert may_change_tables(sql) is expected


def test_raw_table_exists_on_a_bare_connection():
    """The pre-open readers (scidb's schema_keys_from_db / tree_from_db) have
    only a bare duckdb connection; they ask through raw_table_exists."""
    import duckdb

    from sciduckdb import raw_table_exists

    con = duckdb.connect()
    assert raw_table_exists(con, "t") is False
    con.execute("CREATE TABLE t (a INTEGER)")
    con.execute("CREATE VIEW v AS SELECT * FROM t")
    assert raw_table_exists(con, "t") is True
    assert raw_table_exists(con, "v") is True


def test_one_owner_of_the_table_exists_query():
    """NOTE 4: "does this table exist?" is spelled once, in
    sciduckdb/connection.py (TABLE_EXISTS_SQL). 2026-12-18 cached
    DuckConnection.table_exists; 2026-12-20 found three more hand-written
    copies in scidb (tree_from_db, schema_keys_from_db). Ask through
    DuckConnection.table_exists or sciduckdb.raw_table_exists instead."""
    import re
    from pathlib import Path

    repo = Path(__file__).resolve().parents[2]
    roots = ["scidb/src", "sciduckdb/src", "scifor/src", "scimatlab/src",
             "scistackplotdb/src", "scistackstatsdb/src", "scistack-gui/scistack_gui"]
    pattern = re.compile(
        r"SELECT\s+COUNT\(\*\)\s+FROM\s+information_schema\.tables", re.I
    )
    owner = repo / "sciduckdb/src/sciduckdb/connection.py"
    hits = [
        f"{path.relative_to(repo)}"
        for root in roots if (repo / root).is_dir()
        for path in (repo / root).rglob("*.py")
        if path != owner and pattern.search(
            " ".join(path.read_text(encoding="utf-8").split())
        )
    ]
    assert hits == [], f"table-exists query spelled outside its owner: {hits}"
