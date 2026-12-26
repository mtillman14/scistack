"""The locked DuckDB connection every SciStack layer shares.

``DuckConnection`` serialises every statement under one lock, groups paired
work with the re-entrant ``transaction()`` context manager, and offers the
locked execute/fetch and vectorized bulk methods listed in the README. It
knows nothing about which tables exist.
"""

import logging
import os
import re
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pandas as pd

from . import commit_log, read_memo, statement_timing
from .append_only import GuardedConnection

logger = logging.getLogger("sciduck")


class TransactionRolledBackError(RuntimeError):
    """The outermost ``_commit`` found that an inner level had rolled back.

    DuckDB has no savepoints, so a rollback at any nesting level dooms the
    whole transaction: the outermost level rolls back instead of committing,
    and raises this so a caller that swallowed the inner failure cannot
    report a save that never happened.
    """

class TransactionWaitTimeout(RuntimeError):
    """Another thread's transaction stayed open longer than
    :data:`TX_WAIT_LIMIT_S`, so this thread's BEGIN or write gave up waiting
    for its turn on the connection. The message names the owner and its
    transaction label (see ``DuckConnection._wait_for_tx_turn``)."""


# While one thread has a transaction open, other threads' BEGINs and writes
# wait for it to end (DuckConnection._wait_for_tx_turn): a WARN every
# TX_WAIT_LOG_EVERY_S names who they wait on, and after TX_WAIT_LIMIT_S they
# raise TransactionWaitTimeout instead of hanging forever.
TX_WAIT_LOG_EVERY_S = 10.0
TX_WAIT_LIMIT_S = 600.0

# A lock wait at least this long is logged by _log_contended; shorter,
# uncontended statements are not (they flooded the debug log and the GUI output).
_SLOW_LOCK_WAIT_S = 0.1


class DatabaseFileTooNewError(duckdb.IOException):
    """The database file was written by a newer DuckDB than the one installed.

    Subclasses ``duckdb.IOException`` (what DuckDB itself raises here), so a
    caller that already catches that keeps working; the message adds the
    installed version, the version that wrote the file, and the upgrade
    command for *this* interpreter. Seen when a database made on one machine
    (DuckDB 2.x) is opened on another whose venv kept an old DuckDB 1.x,
    because upgrading scistack does not upgrade an already-satisfied duckdb.
    """


def _check_duckdb_version(version: str) -> None:
    """Refuse a DuckDB older than 2.0, the floor in sciduckdb/pyproject.toml.

    SciStack's SQL uses DuckDB 2.0 syntax (an aggregate in a recursive CTE's
    ``USING KEY``, modifying CTEs). On 1.x each query fails on its own as a
    ParserException far from the cause. pip installs 1.x when the floor is
    bypassed (``--no-deps``) or when Python is 3.10, which DuckDB 2 does not
    support, so this checks once at import and says which.
    """
    import sys

    try:
        major = int(version.split(".", 1)[0])
    except ValueError:
        logger.warning("Unparseable DuckDB version %r; skipping the 2.0 check", version)
        return
    if major >= 2:
        return
    logger.error(
        "DuckDB too old: installed_duckdb=%s python=%s (%s)",
        version, sys.version.split()[0], sys.executable,
    )
    raise ImportError(
        f"SciStack needs DuckDB 2.0 or newer, but this Python environment has "
        f"DuckDB {version}. DuckDB 2 needs Python 3.11 or newer; this is "
        f"Python {sys.version.split()[0]}. Upgrade DuckDB:\n"
        f'    "{sys.executable}" -m pip install -U "duckdb>=2.0"'
    )


_check_duckdb_version(duckdb.__version__)


# DuckDB's main header (first block of the file): 8-byte checksum, b"DUCK",
# uint64 storage version, flags, then the writer's version string (32 bytes
# at offset 52) and source id (32 bytes at offset 84).
_HEADER_MAGIC = b"DUCK"
_HEADER_WRITER_VERSION = slice(52, 84)
_HEADER_WRITER_SOURCE = slice(84, 116)


def _read_writer_version(db_path: str) -> str | None:
    """Best effort: the DuckDB version recorded in a database file's header."""
    try:
        with open(db_path, "rb") as f:
            head = f.read(128)
    except OSError:
        return None
    if head[8:12] != _HEADER_MAGIC:
        return None
    version = head[_HEADER_WRITER_VERSION].split(b"\0", 1)[0].decode("ascii", "replace")
    source = head[_HEADER_WRITER_SOURCE].split(b"\0", 1)[0].decode("ascii", "replace")
    if not version:
        return None
    return f"{version} ({source})" if source else version


# ---------------------------------------------------------------------------
# Lock conflicts: another process has the file open.
#
# The one owner of "is this DuckDB error a lock conflict, and who holds it".
# DuckDB's wording is PLATFORM-SPECIFIC and both forms must be recognized:
#
# POSIX:
#   "Could not set lock on file ...: Conflicting lock is held in
#    /path/to/python (PID 12345)"
#
# Windows (shares no phrase with the POSIX form):
#   'Cannot open file "...": The process cannot access the file because it
#    is being used by another process.
#
#    File is already open in
#    C:\\Program Files\\MATLAB\\R2023b\\bin\\win64\\MATLAB.exe (PID 53772)'
#
# The Windows message does not always carry the "File is already open in"
# tail (scistack-debug.log 2026-12-08: MATLAB's configure_database got only
# the first sentence while the GUI held the file), so holder and PID are
# optional.
# ---------------------------------------------------------------------------

_LOCK_PID_RE = re.compile(r"\(PID (\d+)\)")
# The holder runs up to its "(PID n)", the end of its line, or the end of the
# message. It used to stop at the first ".", so "python3.11" was reported as
# "python3" and "MATLAB.exe" as "MATLAB".
_LOCK_HOLDER_RE = re.compile(
    r"(?:Conflicting lock is held in|File is already open in)\s*"
    r"(.*?)\s*(?:\(PID \d+\)|\n|$)"
)
_LOCK_CONFLICT_MARKERS = (
    "Conflicting lock",  # POSIX
    "set lock on file",  # POSIX
    "File is already open in",  # Windows
    "being used by another process",  # Windows
)

# How often connect_file retries a lock conflict while lock_wait_s lasts.
OPEN_LOCK_RETRY_INTERVAL_S = 0.25

# How long DuckConnection's FIRST open waits out another process's lock.
# The GUI and a MATLAB run share one file, and each takes it for a request
# or a run: the GUI's request bursts last a second or two (11:29:14.1-14.9
# in the 2026-12-08 log), so a MATLAB configure_database that lands inside
# one used to fail outright. Ten seconds outlasts a burst; a holder that
# keeps the file longer (a whole MATLAB run) is reported, not waited out.
OPEN_LOCK_WAIT_S = 10.0


@dataclass(frozen=True)
class LockConflict:
    """A DuckDB open refused because another process holds the file."""

    holder: "str | None"
    pid: "int | None"
    raw: str

    def describe(self) -> str:
        who = self.holder or "another process"
        return f"{who} (PID {self.pid})" if self.pid else who


def lock_conflict(exc: BaseException) -> "LockConflict | None":
    """Classify a DuckDB error as a lock conflict, or ``None``.

    Matches on the message, not the type: DuckDB reports a lock conflict as
    a plain ``IOException`` shared with genuine I/O errors, which must not be
    retried or blamed on another process.
    """
    text = str(exc)
    if not any(marker in text for marker in _LOCK_CONFLICT_MARKERS):
        return None
    pid_match = _LOCK_PID_RE.search(text)
    holder_match = _LOCK_HOLDER_RE.search(text)
    return LockConflict(
        holder=(holder_match.group(1).strip().rstrip(".") or None) if holder_match else None,
        pid=int(pid_match.group(1)) if pid_match else None,
        raw=text,
    )


# The one spelling of "does a table or view called ? exist". Asked through
# DuckConnection.table_exists (cached) on an open project, or through
# raw_table_exists on a bare connection before one exists.
TABLE_EXISTS_SQL = (
    "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?"
)


def raw_table_exists(con: duckdb.DuckDBPyConnection, name: str) -> bool:
    """Whether a table or view called *name* exists, asked of a bare duckdb
    connection: the short-lived read-only one a tool opens to read a file's
    keys before any :class:`DuckConnection` exists (``scidb``'s
    ``schema_keys_from_db`` / ``tree_from_db``). Uncached, and it takes no
    lock: nothing else uses that connection. Anything holding a
    DuckConnection asks ``DuckConnection.table_exists`` instead."""
    return con.execute(TABLE_EXISTS_SQL, [name]).fetchone()[0] > 0


def connect_file(
    db_path: str | Path, read_only: bool = False, lock_wait_s: float = 0.0
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB database file. Every SciStack layer opens files through this.

    Identical to ``duckdb.connect`` except that:

    * "file written by a newer DuckDB" becomes ``DatabaseFileTooNewError``
      with an actionable message;
    * a lock conflict (see :func:`lock_conflict`) is retried every
      ``OPEN_LOCK_RETRY_INTERVAL_S`` for up to *lock_wait_s* seconds, each
      attempt logged with the holder, then re-raised unchanged. The default
      0 makes exactly one attempt: a caller with its own backoff (the GUI's
      acquire loop) or one that must not wait (the GUI's lock probe) keeps
      that behaviour.
    """
    db_path = str(db_path)
    start = time.monotonic()
    attempt = 0
    while True:
        attempt += 1
        try:
            con = _connect_once(db_path, read_only)
        except duckdb.IOException as exc:
            conflict = lock_conflict(exc)
            if conflict is None:
                raise
            waited = time.monotonic() - start
            if waited + OPEN_LOCK_RETRY_INTERVAL_S > lock_wait_s:
                (logger.warning if lock_wait_s > 0 else logger.debug)(
                    "DuckDB open gave up: %s is held by %s; %d attempt(s) over "
                    "%.2fs (lock_wait_s=%.1f, read_only=%s)",
                    db_path, conflict.describe(), attempt, waited, lock_wait_s,
                    read_only,
                )
                raise
            logger.info(
                "DuckDB open attempt %d: %s is held by %s; retrying in %.2fs "
                "(waited %.2fs of %.1fs, read_only=%s)",
                attempt, db_path, conflict.describe(), OPEN_LOCK_RETRY_INTERVAL_S,
                waited, lock_wait_s, read_only,
            )
            time.sleep(OPEN_LOCK_RETRY_INTERVAL_S)
            continue
        if attempt > 1:
            logger.info(
                "DuckDB open succeeded on attempt %d after %.2fs: %s",
                attempt, time.monotonic() - start, db_path,
            )
        return con


def _connect_once(db_path: str, read_only: bool) -> duckdb.DuckDBPyConnection:
    """One ``duckdb.connect``; a too-new file becomes DatabaseFileTooNewError."""
    try:
        return duckdb.connect(db_path, read_only=read_only)
    except duckdb.IOException as exc:
        if "created with an newer version of DuckDB" not in str(exc) and (
            "but we can only read versions" not in str(exc)
        ):
            raise
        import sys

        writer = _read_writer_version(db_path) or "unknown"
        logger.error(
            "DuckDB file too new: path=%s written_by=%s installed_duckdb=%s python=%s",
            db_path, writer, duckdb.__version__, sys.executable,
        )
        raise DatabaseFileTooNewError(
            f"{db_path} was written by DuckDB {writer}, but this Python "
            f"environment has DuckDB {duckdb.__version__}, which cannot read it. "
            f"Upgrade DuckDB in this environment:\n"
            f'    "{sys.executable}" -m pip install -U "duckdb>=2.0"\n'
            f"(Upgrading scistack alone does not upgrade an already-installed "
            f"DuckDB.)\n\nDuckDB said: {exc}"
        ) from exc


def _truncate_sql(sql: str, limit: int = 200) -> str:
    """Collapse whitespace and cap length for log lines."""
    flat = " ".join(sql.split())
    if len(flat) > limit:
        return flat[:limit] + "...(truncated)"
    return flat


class DuckConnection:
    """One DuckDB connection, safe to share across threads.

    Parameters
    ----------
    db_path : str or Path
        Path to the DuckDB database file.  Use ":memory:" for in-memory.
    read_only : bool
        Open the connection read-only; DuckDB then rejects every write, so a
        read-only connection never contends for the write lock beyond
        DuckDB's shared read lock.
    """

    def __init__(
        self,
        db_path: str | Path,
        read_only: bool = False,
        lock_wait_s: float = OPEN_LOCK_WAIT_S,
    ):
        self.db_path = str(db_path)
        self.read_only = bool(read_only)
        self._lock = threading.Lock()
        # Thread id currently holding an open BEGIN...COMMIT/ROLLBACK transaction
        # on `self.con`, or None. DuckDB connections have exactly one transaction
        # context, so while it is open, other threads' BEGINs and writes wait
        # on `_tx_free` until it ends (`_wait_for_tx_turn`; before 2026-12-08
        # a second BEGIN failed with "cannot start a transaction within a
        # transaction" and a second thread's write landed inside the open
        # transaction). Reads still run between statements and see its
        # uncommitted rows; they are logged as foreign_tx.
        self._tx_owner: int | None = None
        self._tx_label: str = ""
        self._tx_free = threading.Condition(self._lock)
        # Nesting depth of the open transaction (0 = none). Only the outermost
        # _begin/_commit/_rollback issues SQL: DuckDB cannot nest BEGIN, and a
        # for_each save wraps save_batch + record_run (each of which opens its
        # own level) in one transaction. ``_tx_doomed``: an inner level rolled
        # back, so the outermost must roll back too (no savepoints in DuckDB).
        self._tx_depth: int = 0
        self._tx_doomed: bool = False
        # Per-thread change id opened by ``change()``; stamped onto log rows
        # by ``append_log.append``/``remove``.
        self._change = threading.local()
        # Commit log (sciduckdb.commit_log): whether the open transaction ran
        # a statement that changed rows, and whether this file has the
        # ``_commit_log`` table (None = not checked yet on this connection).
        self._tx_wrote: bool = False
        self._commit_log_ready: bool | None = None
        # Statements run since the file was last (re)opened; the first one
        # after a reopen runs on a cold buffer cache (statement_timing).
        self._n_since_open: int = 0
        # What layers above remember about the file for as long as this open
        # lasts (see ``open_memo``); a fresh dict on every reopen().
        self._open_memo: dict = {}
        # Statements through this connection that changed rows (see
        # ``write_count``).
        self._write_count: int = 0
        # Transactions ended: a rollback undoes rows without lowering
        # ``write_count``.
        self._tx_ends: int = 0
        # ``table_exists`` answers, kept until a statement that may add or
        # remove a table runs (``_forget_known_tables``); the generation
        # stops an answer read before such a statement being stored after it.
        self._known_tables: dict[str, bool] = {}
        self._tables_generation: int = 0
        # Every statement that reaches DuckDB through this connection is
        # checked against the append-only rule (plan D1, D10, D11; owner:
        # sciduckdb.append_only). There is no switch to turn it off (D3).
        self.con = GuardedConnection(
            self._open_file(lock_wait_s, reopen=False), self
        )
        self._open = True

    def _open_file(self, lock_wait_s: float, *, reopen: bool):
        """Open the file, logging ACQUIRED only once DuckDB has granted it.

        The ACQUIRED line used to be written before the open, so a failed
        open still logged it (scistack-debug.log 2026-12-08 11:29:14.620:
        MATLAB "ACQUIRED" the lock it was then refused).
        """
        how = "reopen, " if reopen else ""
        try:
            con = connect_file(
                self.db_path,
                read_only=getattr(self, "read_only", False),
                lock_wait_s=lock_wait_s,
            )
        except Exception as exc:
            # A lock conflict is routine on reopen (the GUI retries it while
            # MATLAB holds the file) and connect_file already logged its
            # give-up; anything else is a real failure.
            (logger.debug if lock_conflict(exc) else logger.warning)(
                "DuckDB open FAILED (%sread_only=%s): %s: %s",
                how, getattr(self, "read_only", False), self.db_path,
                str(exc).splitlines()[0] if str(exc) else type(exc).__name__,
            )
            raise
        logger.debug(
            "DuckDB lock ACQUIRED (%sread_only=%s): %s",
            how, getattr(self, "read_only", False), self.db_path,
        )
        return con

    # ------------------------------------------------------------------
    # Locked statements
    # ------------------------------------------------------------------

    def _recover_from_autocommit_failure(self) -> None:
        """Best-effort ROLLBACK after a failed autocommit statement.

        DuckDB requires an explicit ROLLBACK once any statement fails —
        even a plain autocommit call outside an explicit BEGIN/COMMIT —
        or every later statement on this connection fails with "Current
        transaction is aborted", regardless of what it does. Observed in
        production: a migration's ``ALTER TABLE ... ADD COLUMN`` failed
        with CatalogException (column already existed) on every restart;
        the exception was caught by the caller, but the connection stayed
        aborted, so the next *unguarded* statement — a completely
        unrelated ``CREATE TABLE IF NOT EXISTS`` — failed too, and the
        shared connection was stuck that way for the rest of the process.
        Must be called only while still holding ``_lock``, and only skips
        the rollback when an explicit transaction is open (``_tx_owner``
        set) — that transaction's rollback is the owning caller's call,
        not ours to issue out from under them.
        """
        if self._tx_owner is not None:
            return
        try:
            self.con.execute("ROLLBACK")
            logger.debug("auto-ROLLBACK issued after autocommit statement failure")
        except Exception:
            pass

    def _unregister_frame(self, view: str) -> None:
        """Drop a registered pandas view without masking the caller's error.

        The one owner of the ``finally`` cleanup for every register/unregister
        site. Inside an explicit transaction a failed statement leaves the
        transaction aborted, and DuckDB then refuses ``unregister`` too
        ("Current transaction is aborted"). Raised from a ``finally``, that
        second error REPLACES the real one: on 2026-10-22 a save failed with
        ConversionException ('Y' -> DOUBLE) but every scidb log line and the
        GUI only said TransactionException. A leaked view is harmless — the
        next ``register`` of the same name replaces it — so the failure is
        logged and swallowed.
        """
        try:
            self.con.unregister(view)
        except Exception as exc:
            logger.debug(
                "unregister(%s) failed (%s: %s); the view is replaced on next "
                "register", view, type(exc).__name__, exc,
            )

    def _wait_for_tx_turn(self, thread: int, op: str) -> None:
        """Block until no OTHER thread has a transaction open. Call with
        ``_lock`` held; waiting releases it, so the owner can finish.

        The one rule for sharing the connection's single transaction context:
        a BEGIN or a write from another thread waits for the open transaction
        to commit or roll back, instead of failing ("cannot start a
        transaction within a transaction") or joining it (and being rolled
        back with it)."""
        if self._tx_owner is None or self._tx_owner == thread:
            return
        owner, label = self._tx_owner, self._tx_label
        start = time.monotonic()
        while self._tx_owner is not None and self._tx_owner != thread:
            waited = time.monotonic() - start
            if waited >= TX_WAIT_LIMIT_S:
                logger.error(
                    "%s thread=%d gave up after %.1fs waiting for transaction(%s) "
                    "of thread=%d to end", op, thread, waited, label, owner,
                )
                raise TransactionWaitTimeout(
                    f"{op}: waited {waited:.0f}s for another thread's transaction "
                    f"({label or 'unlabelled'}, thread {owner}) to end; it is still open"
                )
            self._tx_free.wait(timeout=min(TX_WAIT_LOG_EVERY_S, TX_WAIT_LIMIT_S - waited))
            if self._tx_owner is not None and self._tx_owner != thread:
                owner, label = self._tx_owner, self._tx_label
                logger.warning(
                    "%s thread=%d still waiting (%.1fs) for transaction(%s) of "
                    "thread=%d to end", op, thread, time.monotonic() - start, label, owner,
                )
        logger.info(
            "%s thread=%d waited %.3fs for transaction(%s) of thread=%d to end",
            op, thread, time.monotonic() - start, label, owner,
        )

    def _log_contended(
        self, op: str, thread: int, waited: float, foreign_tx: bool, sql: str,
        detail: str = "",
    ) -> None:
        """Debug-log a locked statement only when it was contended.

        Every routine statement used to log here (~90% of scistack-debug.log
        on 2026-10-27, flooding the GUI output too). Only the cases these
        lines were added to catch remain: a lock wait of at least
        ``_SLOW_LOCK_WAIT_S``, or a statement run inside another thread's
        open transaction. Callers log failures separately, regardless.
        Call with ``_lock`` held.
        """
        if not (foreign_tx or waited >= _SLOW_LOCK_WAIT_S):
            return
        logger.debug(
            "%s thread=%d waited=%.4fs tx_owner=%s foreign_tx=%s %ssql=%s",
            op, thread, waited, self._tx_owner, foreign_tx, detail,
            _truncate_sql(sql),
        )

    def _note_statement(self, op: str, sql, waited: float, started: float) -> None:
        """Hand one statement's time to ``statement_timing`` (its owner).
        Call with ``_lock`` held, from the statement's ``finally``; never
        raises, so it cannot mask the statement's own error."""
        try:
            self._n_since_open += 1
            statement_timing.record(
                op, sql, time.perf_counter() - started, waited,
                n_since_open=self._n_since_open, db_path=self.db_path,
            )
        except Exception:  # noqa: BLE001 — a diagnostic must not fail a statement
            logger.debug("statement timing failed for %s", op, exc_info=True)

    def execute(self, sql: str, params=None) -> None:
        """Run one statement that returns no rows (DDL, INSERT; a DELETE only inside ``allow_data_delete``).

        Returns nothing, on purpose. DuckDB's connection returns itself from
        ``execute()``, and fetching from it after this method releases
        ``_lock`` lets a concurrent statement tear the pending result down
        mid-fetch ("INTERNAL Error: Attempted to dereference shared_ptr that
        is NULL!"; a GUI graph build, 2026-08-25). Queries that return rows
        use ``fetchall`` / ``fetchone`` / ``fetchdf``, which hold the lock
        across execute and fetch.
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            self._wait_for_tx_turn(thread, "execute")
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("execute", thread, waited, foreign_tx, sql)
            started = time.perf_counter()
            try:
                if params:
                    cur = self.con.execute(sql, params)
                else:
                    cur = self.con.execute(sql)
                if commit_log.is_write_sql(sql):
                    self._note_write(commit_log.changed_rows(cur), "execute")
            except Exception:
                logger.exception(
                    "execute FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("execute", sql, waited, started)

    def fetch_table(self, sql: str, params=None) -> tuple[list[str], list[tuple]]:
        """``(column_names, rows)`` with SQL NULL preserved as ``None``.

        ``fetchdf`` goes through pandas, which has no NULL for a float column:
        every NULL DOUBLE arrives as NaN and becomes indistinguishable from a
        stored NaN. That is fine for computation and wrong for a diagnostic —
        the `scidb sql` renderer printed `nan` for a NULL and sent an
        investigation chasing a save-path difference that did not exist
        (2026-09-15). Callers that must report what the database actually holds
        use this instead.
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("fetch_table", thread, waited, foreign_tx, sql)
            started = time.perf_counter()
            try:
                cur = self.con.execute(sql, params) if params else self.con.execute(sql)
                columns = [d[0] for d in (cur.description or [])]
                return columns, cur.fetchall()
            except Exception:
                logger.exception(
                    "fetch_table FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("fetch_table", sql, waited, started)

    def _executemany(self, sql: str, params_list):
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            self._wait_for_tx_turn(thread, "_executemany")
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            logger.debug(
                "_executemany thread=%d waited=%.4fs tx_owner=%s foreign_tx=%s "
                "rows=%d sql=%s",
                thread, waited, self._tx_owner, foreign_tx, len(params_list),
                _truncate_sql(sql),
            )
            started = time.perf_counter()
            try:
                result = self.con.executemany(sql, params_list)
                if params_list and commit_log.is_write_sql(sql):
                    # DuckDB reports only the last row's count here.
                    self._note_write(1, "executemany")
                return result
            except Exception:
                logger.exception(
                    "_executemany FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("executemany", sql, waited, started)

    def insert_frame(self, table: str, frame, *, conflict=None) -> int:
        """Insert every row of *frame* (a pandas DataFrame or a pyarrow Table)
        into *table* with one ``INSERT ... SELECT``, under the lock.

        THE one way to insert a frame: register, insert, unregister on this
        connection, with the same contention log and autocommit-failure
        recovery as :meth:`execute`. Before 2026-11-02 scidb's bulk Arrow
        inserts (``RecordStore``) reached past the connection to the raw
        ``duckdb`` handle and skipped both (design review F14). Columns are
        the frame's, by name. ``conflict`` (column names) appends
        ``ON CONFLICT (...) DO NOTHING``. Safe inside an open transaction.
        Returns the number of rows handed in.
        """
        columns = list(getattr(frame, "column_names", None) or frame.columns)
        n_rows = frame.num_rows if hasattr(frame, "num_rows") else len(frame)
        if n_rows == 0:
            return 0
        view = "_insert_frame"
        col_str = ", ".join(f'"{c}"' for c in columns)
        sql = f'INSERT INTO "{table}" ({col_str}) SELECT {col_str} FROM {view}'
        if conflict:
            conflict_str = ", ".join(f'"{c}"' for c in conflict)
            sql += f" ON CONFLICT ({conflict_str}) DO NOTHING"
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            self._wait_for_tx_turn(thread, "insert_frame")
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("insert_frame", thread, waited, foreign_tx, sql,
                                detail=f"table={table} rows={n_rows} ")
            t0 = time.perf_counter()
            self.con.register(view, frame)
            try:
                cur = self.con.execute(sql)
                self._note_write(commit_log.changed_rows(cur), "insert_frame")
            except Exception:
                logger.exception(
                    "insert_frame FAILED thread=%d tx_owner=%s foreign_tx=%s "
                    "table=%s rows=%d",
                    thread, self._tx_owner, foreign_tx, table, n_rows,
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._unregister_frame(view)
                self._note_statement("insert_frame", sql, waited, t0)
            logger.debug(
                "[insert_frame] table=%s rows=%d ms=%.1f", table, n_rows,
                (time.perf_counter() - t0) * 1000.0,
            )
        return n_rows

    def bulk_insert(self, table: str, columns, rows, conflict_cols=None) -> None:
        """Insert many rows with a single vectorized ``INSERT ... SELECT``.

        DuckDB's ``executemany`` re-runs the prepared single-row statement once
        per row; against a PRIMARY-KEY / indexed table that is pathologically
        slow (per-row index probe + maintenance), e.g. ~497s for 8k rows into
        ``_record``. This builds the rows into one DataFrame and inserts it
        through :meth:`insert_frame` (sub-second for the same data).

        ``rows`` is an iterable of value tuples in ``columns`` order. When
        ``conflict_cols`` is given, appends ``ON CONFLICT (...) DO NOTHING`` so
        the insert stays idempotent. Safe to call inside an open transaction.
        """
        rows = list(rows)
        if not rows:
            return
        self.insert_frame(
            table, pd.DataFrame(rows, columns=list(columns)), conflict=conflict_cols
        )

    def allow_data_delete(self, reason: str, tables):
        """``with duck.allow_data_delete(reason, tables):`` — the append-only
        guard's one allowance (plan D1/D4): ``DELETE FROM`` on ``tables``
        (variable-data tables only, D2), on this thread, until the block
        exits. UPDATE, TRUNCATE and upserts stay refused. The state and the
        check are owned by :mod:`sciduckdb.append_only`."""
        from .append_only import allow_data_delete

        return allow_data_delete(self, reason, tables)

    @property
    def open_memo(self) -> dict:
        """A dict for facts a layer above learned about the file through this
        connection, kept until the file is reopened (a fresh, empty dict
        then). The one owner of "remember this for as long as the file is
        open": ``scidb.store.tables`` keeps the tables it already ensured
        here, the GUI's ``pipeline_store`` that the root rows exist. Key it
        by the consumer's module name. A consumer must remember only what
        cannot be undone while the file stays open; in particular nothing
        learned inside a transaction, which may roll back (``in_transaction``).
        """
        return self._open_memo

    @property
    def write_count(self) -> int:
        """How many statements through this connection have changed rows, in
        this process (committed or not; a rollback does not lower it). A
        reader that holds an answer for the length of one task compares it to
        tell "nothing was written since" (``scidb.provenance.query.
        current_record_snapshot``). While this process has the file open no
        other process can write it (DuckDB's file lock), so this sees every
        write."""
        return self._write_count

    @property
    def read_version(self) -> tuple:
        """Differs whenever a read could answer differently than before: a
        write, the end of a transaction, or a statement that may add or remove a table
        (``read_memo`` keeps answers only while it stands still)."""
        return self._write_count, self._tx_ends, self._tables_generation

    @property
    def in_transaction(self) -> bool:
        """Whether an explicit transaction is open on this connection. A layer
        above that caches what it read uses it to tell "committed" from "may
        still roll back" (see :func:`sciduckdb.commit_log.current_revision`)."""
        return self._tx_owner is not None

    def _reset_tx_state(self) -> None:
        """The transaction ended. Call with ``_lock`` held: wakes the threads
        waiting in ``_wait_for_tx_turn``."""
        self._tx_ends += 1
        self._tx_owner = None
        self._tx_label = ""
        self._tx_free.notify_all()
        self._tx_depth = 0
        self._tx_doomed = False
        self._tx_wrote = False

    # ------------------------------------------------------------------
    # Commit log (sciduckdb.commit_log owns what the rows say)
    # ------------------------------------------------------------------

    def _note_write(self, rows: int, op: str) -> None:
        """A statement changed *rows* rows. Inside an explicit transaction,
        mark it as having written (``_commit`` appends the log row); in
        autocommit, append the log row now. Call with ``_lock`` held, after
        the statement succeeded."""
        if rows <= 0 or self.read_only:
            return
        self._write_count += 1
        if self._tx_owner is not None:
            self._tx_wrote = True
            return
        try:
            self._append_commit_log(f"autocommit {op}")
        except Exception:
            # The write itself has committed; a missing log row costs one
            # skipped canvas refresh, not the user's data.
            logger.exception("[commit_log] append after autocommit %s FAILED", op)
            self._recover_from_autocommit_failure()

    def commit_log_present(self) -> bool:
        """Whether this file has the ``_commit_log`` table (checked once per
        connection, on the raw connection so it never marks a write).

        Takes ``_lock``. Until 2026-12-21 it did not, so the check after each
        reopen ran beside other threads' statements, and either side failed
        with "connection is busy with another call" (16 GUI requests in three
        days, mostly the refreshes right after a run)."""
        if self._commit_log_ready is None:
            with self._lock:
                return self._commit_log_present_locked()
        return self._commit_log_ready

    def _commit_log_present_locked(self) -> bool:
        """:meth:`commit_log_present` for a caller that holds ``_lock``."""
        if self._commit_log_ready is None:
            try:
                rows = self.con.execute(
                    commit_log.EXISTS_SQL, [commit_log.COMMIT_LOG_TABLE]
                ).fetchall()
            except Exception:
                logger.exception(
                    "commit_log_present FAILED thread=%d tx_owner=%s",
                    threading.get_ident(), self._tx_owner,
                )
                raise
            self._commit_log_ready = bool(rows)
            logger.debug(
                "[commit_log] %s table %s on %s",
                commit_log.COMMIT_LOG_TABLE,
                "present" if self._commit_log_ready else "absent: commits not logged",
                self.db_path,
            )
        return self._commit_log_ready

    def _append_commit_log(self, via: str) -> None:
        """Append one ``_commit_log`` row on the raw connection (never through
        ``execute``, so the append does not mark a write itself). Skipped on a
        file without the table. Call with ``_lock`` held."""
        if not self._commit_log_present_locked():
            return
        writer, pid = commit_log.writer_kind(), os.getpid()
        row = self.con.execute(commit_log.INSERT_SQL, [writer, pid]).fetchone()
        logger.debug(
            "[commit_log] revision=%s writer=%s pid=%d via=%s",
            row[0] if row else None, writer, pid, via,
        )

    @contextmanager
    def change(self, change_id: str | None):
        """Stamp *change_id* onto every append-only log row this thread
        writes inside the block (``append_log.append`` / ``remove``).

        Per thread: another thread's writes are not stamped. Nested blocks
        use the innermost id and restore the outer one on exit. sciduckdb
        does not know what a change is; the caller (the GUI's undo
        recording) chooses the id. Opens no transaction."""
        previous = getattr(self._change, "id", None)
        self._change.id = change_id
        logger.debug("change(%s) open thread=%d", change_id, threading.get_ident())
        try:
            yield change_id
        finally:
            self._change.id = previous

    def current_change(self) -> str | None:
        """The change id ``change()`` opened on this thread, or ``None``."""
        return getattr(self._change, "id", None)

    @contextmanager
    def transaction(self, label: str = ""):
        """One transaction around the block; re-entrant on the owning thread.

        Only the outermost level issues BEGIN/COMMIT/ROLLBACK. An exception
        at any level rolls back the outermost (DuckDB has no savepoints); an
        inner level that rolled back while the outer one finishes normally
        makes the outer commit raise :class:`TransactionRolledBackError`.
        """
        self._begin(label)
        depth = self._tx_depth
        logger.debug("transaction(%s) BEGIN depth=%d", label, depth)
        try:
            yield self
        except BaseException as exc:
            logger.debug(
                "transaction(%s) ROLLBACK depth=%d: %s: %s",
                label, depth, type(exc).__name__, exc,
            )
            try:
                self._rollback()
            except Exception:
                logger.exception("transaction(%s) ROLLBACK failed", label)
            raise
        else:
            self._commit()
            logger.debug("transaction(%s) COMMIT depth=%d", label, depth)

    def _begin(self, label: str = ""):
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            self._wait_for_tx_turn(thread, f"_begin({label})")
            waited = time.monotonic() - wait_start
            if self._tx_depth > 0 and self._tx_owner == thread:
                self._tx_depth += 1
                logger.debug(
                    "_begin thread=%d nested depth=%d (no SQL)",
                    thread, self._tx_depth,
                )
                return
            logger.debug("_begin(%s) thread=%d waited=%.4fs", label, thread, waited)
            started = time.perf_counter()
            try:
                self.con.execute("BEGIN TRANSACTION")
            finally:
                self._note_statement("begin", "BEGIN TRANSACTION", waited, started)
            self._tx_owner = thread
            self._tx_label = label
            self._tx_depth = 1
            self._tx_doomed = False

    def _commit(self):
        thread = threading.get_ident()
        rolled_back = False
        with self._lock:
            logger.debug(
                "_commit thread=%d tx_owner=%s depth=%d doomed=%s",
                thread, self._tx_owner, self._tx_depth, self._tx_doomed,
            )
            if self._tx_owner is not None and self._tx_owner != thread:
                logger.warning(
                    "_commit thread=%d committing a transaction opened by "
                    "thread=%d — statements from either thread may have been "
                    "interleaved into it",
                    thread, self._tx_owner,
                )
            if self._tx_depth > 1:
                self._tx_depth -= 1
                return
            if self._tx_doomed:
                logger.warning(
                    "_commit thread=%d: an inner level rolled back; rolling "
                    "back the whole transaction instead of committing",
                    thread,
                )
                try:
                    self.con.execute("ROLLBACK")
                finally:
                    self._reset_tx_state()
                rolled_back = True
            else:
                logged = False
                try:
                    if self._tx_wrote and not self.read_only:
                        self._append_commit_log("transaction")
                    logged = True
                    started = time.perf_counter()
                    try:
                        self.con.execute("COMMIT")
                    finally:
                        self._note_statement("commit", "COMMIT", 0.0, started)
                except Exception:
                    logger.exception(
                        "_commit FAILED thread=%d tx_owner=%s (%s)",
                        thread, self._tx_owner,
                        "at COMMIT" if logged else "appending the commit log row",
                    )
                    if not logged:
                        # The failed append aborted the transaction: end it.
                        try:
                            self.con.execute("ROLLBACK")
                        except Exception:
                            pass
                    raise
                finally:
                    self._reset_tx_state()
        if rolled_back:
            raise TransactionRolledBackError(
                "an inner level of this transaction rolled back; nothing was committed"
            )

    def _rollback(self):
        thread = threading.get_ident()
        with self._lock:
            logger.debug(
                "_rollback thread=%d tx_owner=%s depth=%d",
                thread, self._tx_owner, self._tx_depth,
            )
            if self._tx_depth > 1:
                # No savepoints: mark the transaction doomed; the outermost
                # level issues the ROLLBACK.
                self._tx_depth -= 1
                self._tx_doomed = True
                logger.debug(
                    "_rollback thread=%d inner level; outermost (depth=1) "
                    "will roll back",
                    thread,
                )
                return
            try:
                self.con.execute("ROLLBACK")
            finally:
                self._reset_tx_state()

    def fetchall(self, sql: str, params=None) -> list:
        """All result rows as tuples, with execute and fetch under one lock.

        Right for results with few rows (metadata, aggregates). For many rows
        use ``fetchdf``: it skips building one Python object per value.
        """
        return read_memo.answer(self, "fetchall", sql, params, lambda: self._fetchall(sql, params))

    def _fetchall(self, sql: str, params=None) -> list:
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("fetchall", thread, waited, foreign_tx, sql)
            started = time.perf_counter()
            try:
                if params:
                    return self.con.execute(sql, params).fetchall()
                return self.con.execute(sql).fetchall()
            except Exception:
                logger.exception(
                    "fetchall FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("fetchall", sql, waited, started)

    def _fetchall_with_frame(
        self, sql: str, frame, *, view: str = "_query_frame", params=None
    ) -> list:
        """``fetchall`` with a pandas DataFrame visible to the query as ``view``.

        The read-side twin of ``bulk_insert``'s register/unregister idiom: the
        frame is registered under the lock, the query runs against it, and it is
        unregistered in ``finally`` so a failing query cannot leak a view into
        the next caller's namespace.

        Exists so a caller can hand DuckDB a small mapping it holds in memory —
        which rows belong to which group, say — and have DuckDB do the heavy
        reduction against the stored columns by joining to it. The alternative,
        pulling the stored columns OUT to reduce them next to the mapping, is
        exactly the pattern that boxed 174 million floats into Python on
        2026-09-13 (scistackplot's ``.claude/plan-duckdb-native-reduction.md``).

        ``view`` is a plain identifier; callers that could run concurrently
        against one connection should pick distinct names, though the lock
        already serialises them.
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended(
                "_fetchall_with_frame", thread, waited, foreign_tx, sql,
                detail=f"view={view} rows={len(frame)} ",
            )
            started = time.perf_counter()
            self.con.register(view, frame)
            try:
                if params:
                    rows = self.con.execute(sql, params).fetchall()
                else:
                    rows = self.con.execute(sql).fetchall()
                if commit_log.is_write_sql(sql):
                    # append_log writes through here (an INSERT ... SELECT
                    # whose one result row is the inserted count): the commit
                    # log must see it like an ``execute`` write (B1 found
                    # _variable_groups appends were not logged).
                    count = rows[0][0] if len(rows) == 1 and isinstance(rows[0][0], int) else len(rows)
                    self._note_write(count, "_fetchall_with_frame")
                return rows
            except Exception:
                logger.exception(
                    "_fetchall_with_frame FAILED thread=%d tx_owner=%s foreign_tx=%s "
                    "view=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, view, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._unregister_frame(view)
                self._note_statement("fetchall_with_frame", sql, waited, started)

    def _fetchdf_with_frame(
        self, sql: str, frame, *, view: str = "_query_frame", params=None
    ) -> "pd.DataFrame":
        """``_fetchall_with_frame``, returning a DataFrame instead of rows.

        **The difference is the whole point, not a convenience.** ``fetchall()``
        materialises one Python object per value — a boxed float per sample —
        which is the cost this exists to avoid: on 2026-09-13, exploding 174
        million samples into Python took 153 s
        (``.claude/plan-duckdb-native-reduction.md`` §2). ``.df()`` goes through
        Arrow into numpy, so a numeric column arrives as one contiguous buffer
        and never passes through a Python float at all. Use this for any query
        whose result has many ROWS; ``fetchall`` remains right for results with
        few rows (metadata, aggregates).
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended(
                "_fetchdf_with_frame", thread, waited, foreign_tx, sql,
                detail=f"view={view} rows={len(frame)} ",
            )
            started = time.perf_counter()
            self.con.register(view, frame)
            try:
                if params:
                    return self.con.execute(sql, params).df()
                return self.con.execute(sql).df()
            except Exception:
                logger.exception(
                    "_fetchdf_with_frame FAILED thread=%d tx_owner=%s foreign_tx=%s "
                    "view=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, view, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._unregister_frame(view)
                self._note_statement("fetchdf_with_frame", sql, waited, started)

    def fetchone(self, sql: str, params=None):
        """First result row, or ``None`` — the locked counterpart to
        ``fetchall`` for single-row lookups.

        Exists so callers never have to write ``execute(...).fetchone()``,
        which fetches after the lock has already been released. See the NOTE
        on ``execute``.
        """
        return read_memo.answer(self, "fetchone", sql, params, lambda: self._fetchone(sql, params))

    def _fetchone(self, sql: str, params=None):
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("fetchone", thread, waited, foreign_tx, sql)
            started = time.perf_counter()
            try:
                result = self.con.execute(sql, params) if params else self.con.execute(sql)
                row = result.fetchone()
                if row is not None:
                    # Drain the rest: a half-read result stays OPEN on the
                    # shared connection, and newer DuckDB refuses the next
                    # register() (``bulk_insert``) with "connection has an
                    # unfinished result from execute()" (CI, Python
                    # 3.12/3.13, 2026-10-23). Callers ask single-row
                    # questions, so this is at most a few rows.
                    result.fetchall()
                return row
            except Exception:
                logger.exception(
                    "fetchone FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("fetchone", sql, waited, started)

    def fetchdf(self, sql: str, params=None) -> pd.DataFrame:
        """The result as a DataFrame, with execute and fetch under one lock.

        Goes through Arrow into numpy, so numeric columns never pass through
        Python objects. NULL in a float column arrives as NaN; use
        ``fetch_table`` when a NULL must stay distinguishable.
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            self._log_contended("fetchdf", thread, waited, foreign_tx, sql)
            started = time.perf_counter()
            try:
                if params:
                    return self.con.execute(sql, params).fetchdf()
                return self.con.execute(sql).fetchdf()
            except Exception:
                logger.exception(
                    "fetchdf FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("fetchdf", sql, waited, started)

    def fetchdf_if_open(self, sql: str, params=None) -> pd.DataFrame | None:
        """``fetchdf``, or None when the connection is closed.

        The open check runs under ``_lock`` — the same lock ``close()``
        takes — so check and query are atomic. Checking ``is_open`` and
        then calling ``fetchdf`` leaves a window a concurrent close can
        hit, which ``fetchdf`` then logs as an ERROR with a traceback.
        """
        thread = threading.get_ident()
        with self._lock:
            if not self._open:
                logger.debug(
                    "fetchdf_if_open thread=%d: connection closed, skipped sql=%s",
                    thread, _truncate_sql(sql),
                )
                return None
            foreign_tx = self._tx_owner is not None and self._tx_owner != thread
            started = time.perf_counter()
            try:
                if params:
                    return self.con.execute(sql, params).fetchdf()
                return self.con.execute(sql).fetchdf()
            except Exception:
                logger.exception(
                    "fetchdf_if_open FAILED thread=%d tx_owner=%s foreign_tx=%s sql=%s",
                    thread, self._tx_owner, foreign_tx, _truncate_sql(sql),
                )
                self._recover_from_autocommit_failure()
                raise
            finally:
                self._note_statement("fetchdf_if_open", sql, 0.0, started)

    def table_exists(self, name: str) -> bool:
        """Whether a table or view called ``name`` exists.

        Asked of the database once per name, then remembered until a
        statement that may add or remove a table runs on this connection
        (``sciduckdb.append_only.may_change_tables``; every statement passes
        that check) or the file is reopened. While this process has the file
        open no other process can change it. 2026-12-18: one canvas build
        asked about 80 times, from some 20 callers, for tables that had not
        changed; with 22 builds queued on the connection each ask waited its
        turn.
        """
        known = self._known_tables.get(name)
        if known is not None:
            return known
        generation = self._tables_generation
        rows = self.fetchall(TABLE_EXISTS_SQL, [name])
        exists = rows[0][0] > 0
        if generation == self._tables_generation:
            self._known_tables[name] = exists
        return exists

    def _forget_known_tables(self, why) -> None:
        """A statement that may add or remove a table is about to run (or the
        file was reopened): ``table_exists`` asks the database again."""
        self._tables_generation += 1
        if self._known_tables:
            logger.debug(
                "table_exists: forgot %d remembered answer(s) before: %s",
                len(self._known_tables), _truncate_sql(why) if isinstance(why, str) else why,
            )
            self._known_tables = {}

    # ------------------------------------------------------------------
    # Direct query access
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # Context manager / cleanup
    # ------------------------------------------------------------------

    @property
    def is_open(self) -> bool:
        """Whether the connection is open: False after close(), True again
        after reopen(). The one owner of that state. A caller that can do
        without the database (a best-effort read) asks this rather than
        querying a closed connection, which fetchdf would log as an ERROR."""
        return getattr(self, "_open", False)

    def close(self):
        """Close the DuckDB connection.

        Takes ``_lock`` so a close never lands between another thread's
        is-open check and its statement (see ``fetchdf_if_open``): two
        overlapping GUI requests sharing one refcounted connection hit that
        window on 2026-10-19 (scistack.log 15:08:27, "Connection already
        closed!" 4 ms after ``is_open`` said True).
        """
        thread = threading.get_ident()
        wait_start = time.monotonic()
        with self._lock:
            waited = time.monotonic() - wait_start
            self.con.close()
            self._open = False
        logger.debug(
            "DuckDB lock RELEASED: %s (thread=%d waited=%.4fs for in-flight statement)",
            self.db_path, thread, waited,
        )

    def reopen(self):
        """Reopen the DuckDB connection after close(), preserving read_only mode.

        One attempt, no lock wait: the GUI's acquire loop
        (``scistack_gui.runtime.db``) owns the backoff for reopens and tunes
        it to whether a MATLAB run is in flight.
        """
        with self._lock:
            self.con = GuardedConnection(
                self._open_file(0.0, reopen=True),
                self,
            )
            self._open = True
            self._commit_log_ready = None
            self._n_since_open = 0
            self._open_memo = {}
            self._forget_known_tables("reopen")

    def __enter__(self):
        """Enter context manager."""
        return self

    def __exit__(self, *args):
        """Exit context manager, closing the DuckDB connection."""
        self.close()

