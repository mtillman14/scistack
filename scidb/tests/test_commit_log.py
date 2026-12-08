"""The commit log (G2): one ``_commit_log`` row per committed write.

sciduckdb's commit path appends the rows (``sciduckdb.commit_log``); scidb
declares the table. The VS Code extension reads them through the GUI's
``get_db_revision`` to decide whether a ``.duckdb`` change was its own
server's write (no refresh) or another process's (refresh), replacing the
1-second timing guess (``OWN_WRITE_WINDOW_MS``, GitHub #23).
"""

import logging
import os
import subprocess
import sys
import textwrap

import pytest

from sciduckdb import DuckConnection, commit_revisions, set_writer_kind, writer_kind
from scidb import configure_database
from sciduckdb.append_only import guard_enabled


@pytest.fixture
def db(tmp_path):
    """A project database, opened once to create it (its first open seeds a
    few rows: the key order, the schema tree, the variable types) and then
    reopened, so the tests start from an existing project."""
    path = tmp_path / "commit.duckdb"
    configure_database(path, ["subject"]).close()
    database = configure_database(path, ["subject"])
    database._duck.execute("CREATE TABLE IF NOT EXISTS scratch (x INTEGER PRIMARY KEY)")
    # The commit-log insert is append-only: every test on this database runs
    # under the A2 guard. Set-up stays outside it (configure_database still
    # has unconverted writes until A5).
    with guard_enabled():
        yield database
    database.close()


@pytest.fixture(autouse=True)
def _restore_writer_kind():
    before = writer_kind()
    yield
    set_writer_kind(before)


def _log(duck) -> list[tuple]:
    """The rows written after the fixture's set-up."""
    return duck.fetchall(
        "SELECT revision, writer, pid FROM _commit_log WHERE revision > ? ORDER BY revision",
        [_SETUP_REVISION.get(duck.db_path, 0)],
    )


_SETUP_REVISION: dict[str, int] = {}


@pytest.fixture(autouse=True)
def _mark_setup(request):
    if "db" in request.fixturenames:
        duck = request.getfixturevalue("db")._duck
        _SETUP_REVISION[duck.db_path] = duck.fetchone(
            "SELECT coalesce(max(revision), 0) FROM _commit_log"
        )[0]
    yield


def test_reopening_an_existing_database_logs_no_commit(tmp_path):
    """The ~40 CREATE ... IF NOT EXISTS of a writable open are not writes:
    the GUI opens per request, and each would otherwise bump the revision."""
    path = tmp_path / "reopen.duckdb"
    configure_database(path, ["subject"]).close()
    db = configure_database(path, ["subject"])
    before = db._duck.fetchall("SELECT revision FROM _commit_log")
    db.close()
    db = configure_database(path, ["subject"])
    assert db._duck.fetchall("SELECT revision FROM _commit_log") == before
    db.close()


def test_an_autocommitted_write_is_logged(db, caplog):
    caplog.set_level(logging.DEBUG, logger="sciduck")
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    rows = _log(db._duck)
    assert len(rows) == 1
    revision, writer, pid = rows[0]
    assert (writer, pid) == ("script", os.getpid())
    assert f"[commit_log] revision={revision} writer=script" in caplog.text
    assert "via=autocommit execute" in caplog.text


def test_a_transaction_that_wrote_logs_one_row(db):
    with db._duck.transaction("two inserts"):
        db._duck.execute("INSERT INTO scratch VALUES (1)")
        with db._duck.transaction("nested"):
            db._duck.execute("INSERT INTO scratch VALUES (2)")
    assert len(_log(db._duck)) == 1


def test_reads_rollbacks_and_no_op_writes_log_nothing(db):
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    before = _log(db._duck)
    with db._duck.transaction("read only"):
        db._duck.fetchall("SELECT * FROM scratch")
    with pytest.raises(RuntimeError):
        with db._duck.transaction("rolled back"):
            db._duck.execute("INSERT INTO scratch VALUES (2)")
            raise RuntimeError("boom")
    # ON CONFLICT DO NOTHING that inserts nothing changed no row.
    db._duck.execute("INSERT INTO scratch VALUES (1) ON CONFLICT DO NOTHING")
    assert _log(db._duck) == before


def test_bulk_writes_are_logged(db):
    import pandas as pd

    db._duck.insert_frame("scratch", pd.DataFrame({"x": [10, 11]}))
    db._duck.bulk_insert("scratch", ["x"], [(12,)], conflict_cols=["x"])
    assert len(_log(db._duck)) == 2


def test_append_log_writes_and_new_locations_are_logged(db):
    """Regression (B1): append_log writes go through _fetchall_with_frame,
    which did not note writes, so a group change in autocommit moved no
    revision. A new location is logged too; an existing one and an
    unchanged group membership log nothing."""
    duck = db._duck
    duck.add_to_group("g", ["A"])
    assert len(_log(duck)) == 1
    duck.add_to_group("g", ["A"])  # unchanged: skipped
    assert len(_log(duck)) == 1
    duck.get_or_create_schema_id({"subject": "S01"})
    assert len(_log(duck)) == 2
    duck.get_or_create_schema_id({"subject": "S01"})  # exists: a read
    assert len(_log(duck)) == 2


def test_writer_kind_is_stamped(db):
    set_writer_kind("gui")
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    assert _log(db._duck)[-1][1] == "gui"
    with pytest.raises(ValueError, match="not a writer kind"):
        set_writer_kind("robot")


def test_a_file_without_the_table_and_a_read_only_connection_log_nothing(tmp_path, db):
    bare = DuckConnection(tmp_path / "bare.duckdb")
    bare.execute("CREATE TABLE t (x INTEGER)")
    bare.execute("INSERT INTO t VALUES (1)")  # no _commit_log: skipped, no error
    with bare.transaction("tx"):
        bare.execute("INSERT INTO t VALUES (2)")
    assert bare.fetchall("SELECT count(*) FROM t") == [(2,)]
    assert commit_revisions(bare)["revision"] is None
    bare.close()

    path = db._duck.db_path
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    db.close()
    ro = DuckConnection(path, read_only=True)
    assert len(_log(ro)) == 1
    ro.close()
    db.reopen()


def _external_write(path: str) -> None:
    """Write the file from ANOTHER process, as a script or MATLAB would."""
    code = textwrap.dedent(
        f"""
        from sciduckdb import DuckConnection
        duck = DuckConnection({path!r})
        duck.execute("INSERT INTO scratch VALUES (100)")
        duck.close()
        """
    )
    subprocess.run([sys.executable, "-c", code], check=True, env=os.environ.copy())


def test_gui_write_alone_is_not_foreign(db):
    set_writer_kind("gui")
    baseline = commit_revisions(db._duck)
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    after = commit_revisions(db._duck)
    assert after["revision"] is not None and after["writer"] == "gui"
    assert after["foreign_revision"] == baseline["foreign_revision"] is None


def test_gui_write_then_external_write_is_foreign(db):
    """The regression the timing guess got wrong: a GUI write next to an
    external one must still refresh. The newest row may even be the GUI's."""
    set_writer_kind("gui")
    db._duck.execute("INSERT INTO scratch VALUES (1)")
    path = db._duck.db_path
    db.close()
    _external_write(path)
    db.reopen()
    db._duck.execute("INSERT INTO scratch VALUES (2)")  # the GUI writes again

    rows = _log(db._duck)
    assert [r[1] for r in rows] == ["gui", "script", "gui"], rows
    state = commit_revisions(db._duck)
    assert state["revision"] == rows[2][0] and state["writer"] == "gui"
    assert state["foreign_revision"] == rows[1][0]
    assert state["foreign_writer"] == "script"
    assert state["foreign_pid"] != os.getpid()
