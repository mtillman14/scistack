"""The commit log: one row per committed write, so readers can tell what
changed the database and who did it (G2, docs/claude/duckdb-owned-state.md).

THE owner of the concept. ``DuckConnection``'s commit path appends the rows
(``DuckConnection._note_write`` / ``_append_commit_log``); this module holds
what those rows say (the writer kind, the process id), which statements count
as writes, and the one reader, :func:`commit_revisions`. scidb declares the
table (``scidb.store.tables``, ``_commit_log``), because scidb owns every
table of a project database; a connection on a file without the table (a bare
sciduckdb file, an older project) appends nothing.

The log is append-only: one plain ``INSERT`` per commit, the revision from a
sequence. "The current revision" is the largest one; nothing is ever
updated.

Why: the VS Code extension used to decide whether a ``.duckdb`` change was
the GUI's own write by timing (a change within 1 s of the server's push),
and every branch of that guess misfired somewhere (GitHub #23). With the log
the rule is a fact: "the revision moved, and the writer was not my server".
"""

from __future__ import annotations

import logging
import os

logger = logging.getLogger("sciduck")

#: The table the commit path appends to (declared in ``scidb.store.tables``).
COMMIT_LOG_TABLE = "_commit_log"

#: Who wrote: the GUI server process, a MATLAB session, or anything else.
WRITER_GUI = "gui"
WRITER_SCRIPT = "script"
WRITER_MATLAB = "matlab"
WRITER_KINDS = (WRITER_GUI, WRITER_SCRIPT, WRITER_MATLAB)

#: The insert the commit path runs. Plain INSERT (append-only); the revision
#: comes from the table's sequence default and is returned for the log line.
INSERT_SQL = f"INSERT INTO {COMMIT_LOG_TABLE} (writer, pid) VALUES (?, ?) RETURNING revision"

#: Whether the table exists on a connection (checked once per connection).
EXISTS_SQL = "SELECT 1 FROM duckdb_tables() WHERE table_name = ? LIMIT 1"

#: First keywords of a statement that changes rows. DDL is not counted: a
#: writable open runs ~40 ``CREATE ... IF NOT EXISTS`` no-ops (and the GUI
#: opens per request), which would bump the revision on every click.
_WRITE_KEYWORDS = frozenset({"INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE"})

# A process property, not a per-call one: the GUI server, a MATLAB session
# and a script are different processes. Not an environment variable: MATLAB
# started by the GUI inherits the GUI's environment, and MATLAB's ``setenv``
# is invisible to an already-started embedded Python.
_writer_kind = WRITER_SCRIPT


def set_writer_kind(kind: str) -> str:
    """Label every later commit of this process as written by *kind*
    (``gui`` / ``script`` / ``matlab``). The GUI server calls it at start-up,
    MATLAB's ``scidb.configure_database`` before opening the database;
    anything else stays ``script``. Returns the previous kind."""
    global _writer_kind
    if kind not in WRITER_KINDS:
        raise ValueError(f"{kind!r} is not a writer kind ({', '.join(WRITER_KINDS)})")
    previous, _writer_kind = _writer_kind, kind
    logger.info("[commit_log] writer kind %s -> %s (pid %d)", previous, kind, os.getpid())
    return previous


def writer_kind() -> str:
    """The writer kind this process stamps on its commits."""
    return _writer_kind


def is_write_sql(sql: str) -> bool:
    """Whether *sql* is a statement that changes rows (by its first keyword)."""
    head = sql.lstrip().split(None, 1)
    return bool(head) and head[0].upper().rstrip("(;") in _WRITE_KEYWORDS


def changed_rows(cursor) -> int:
    """The row count DuckDB reports for an INSERT / UPDATE / DELETE, or 1
    when it reports none (a write we cannot measure counts as a write)."""
    try:
        row = cursor.fetchone()
    except Exception:
        return 1
    if not row or not isinstance(row[0], int):
        return 1
    return row[0]


def current_revision(duck) -> int | None:
    """The newest commit's revision, or None when the file has no log or no
    commit yet. One small query: it is how a cache that read data decides
    whether anything was committed since (a rolled-back write never moves
    it). Cheaper than :func:`commit_revisions`, which also looks up writers."""
    if not duck.commit_log_present():
        return None
    row = duck.fetchone(f"SELECT max(revision) FROM {COMMIT_LOG_TABLE}")
    return row[0] if row else None


def commit_revisions(duck, own_pid: int | None = None) -> dict:
    """The latest revision, and the latest one written by another process.

    ``{"revision", "writer", "pid", "foreign_revision", "foreign_writer",
    "foreign_pid"}``; ``foreign_*`` is the newest row whose pid is not
    *own_pid* (default: this process). Every value is None when the table is
    absent or empty. The reader the GUI's ``get_db_revision`` serves.
    """
    own_pid = os.getpid() if own_pid is None else own_pid
    empty = {
        "revision": None, "writer": None, "pid": None,
        "foreign_revision": None, "foreign_writer": None, "foreign_pid": None,
    }
    if not duck.table_exists(COMMIT_LOG_TABLE):
        logger.debug("[commit_log] no %s table: no revisions", COMMIT_LOG_TABLE)
        return empty
    latest = duck.fetchone(
        f"SELECT revision, writer, pid FROM {COMMIT_LOG_TABLE} ORDER BY revision DESC LIMIT 1"
    )
    foreign = duck.fetchone(
        f"SELECT revision, writer, pid FROM {COMMIT_LOG_TABLE} WHERE pid <> ? "
        "ORDER BY revision DESC LIMIT 1",
        [own_pid],
    )
    out = dict(empty)
    if latest:
        out.update(revision=latest[0], writer=latest[1], pid=latest[2])
    if foreign:
        out.update(foreign_revision=foreign[0], foreign_writer=foreign[1], foreign_pid=foreign[2])
    return out
