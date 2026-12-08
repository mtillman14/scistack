"""Undo/redo for the GUI: change records read from the append-only tables.

Conceptual reference: ``docs/claude/undo-redo.md``. Plans:
``.claude/plan-undo-redo.md``, ``.claude/plan-duckdb-owned-state.md`` WP A10.

Undo records **what state changed**, never how to reverse an operation, so
no feature writes inverse code. :func:`recording` wraps one undoable handler
call (``api/handlers.py:Handler.invoke``) and keeps:

* **rows** — nothing is copied. Every undoable GUI table is an append-only
  log (``sciduckdb.append_log``), and the recording opens
  ``duck.change(change_id)``, so every log row the call appends carries the
  change id. The record notes only which tables gained such rows. The
  previous state of a key is still in its log (the row before the change's
  first row for it), so the logs ARE the record (:func:`row_changes`);
* **files** — every project file the call wrote. Writers call
  :func:`note_write` *before* writing; the after-bytes are read when the
  recording closes.

:func:`undo` appends, for each key the change touched, the row that was
current before it (or a tombstone, if the key did not exist); :func:`redo`
appends the change's own rows again. Both write under a new change id
(``undo:<id>`` / ``redo:<id>``) and never update or delete a row (plan D1).
Both are idempotent (a record is ``applied`` or ``undone``; asking for the
state it is already in is a ``noop``) and both refuse — writing nothing —
when any touched row or file no longer holds the value the record left
there (``conflict``).

This module is storage-agnostic about meaning: it never interprets a row.
"""

from __future__ import annotations

import contextvars
import logging
import os
import tempfile
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from sciduckdb import append_log

from scidb.store import tables
from scidb.store.tables import TableDecl

logger = logging.getLogger(__name__)

#: How many change records are kept; the oldest are forgotten first.
MAX_RECORDS = 500

#: Serialises undoable handlers and undo/redo, so no recording's window ever
#: contains another undoable call's writes, and the conflict check and the
#: write of an undo see the same rows. Reentrant because an undoable service
#: may call another undoable service in-process.
_lock = threading.RLock()

_records: "OrderedDict[str, ChangeRecord]" = OrderedDict()

_active: contextvars.ContextVar["_Recording | None"] = contextvars.ContextVar(
    "scistack_history_recording", default=None
)


# ---------------------------------------------------------------------------
# What is tracked
# ---------------------------------------------------------------------------


def tracked_tables() -> tuple[str, ...]:
    """Every undoable GUI table, from the module that creates it.

    Each owner lists its own tables beside its declaration; this module
    only reads the lists (one owner per table). The guard test
    ``test_every_gui_table_is_tracked`` fails when a new table is missed, and
    ``test_every_tracked_table_is_a_keyed_log`` when one is not an
    append-only log (undo reads the logs).
    """
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import layout
    from scistack_gui.stores import node_wiring
    from scistack_gui.stores import pipeline_store

    return (
        *pipeline_store.UNDOABLE_TABLES,
        *layout.UNDOABLE_TABLES,
        *intent_store.UNDOABLE_TABLES,
        *node_wiring.UNDOABLE_TABLES,
    )


def _log_of(table: str):
    """The ``LogTable`` of an append-only declared *table*, else None."""
    decl = next((d for d in tables.declared() if d.name == table), None)
    return decl.log if decl is not None else None


def _tracked_logs() -> "dict[str, Any]":
    """``{table: LogTable}`` for every tracked table. A tracked table that is
    not a keyed log cannot be undone from the logs: it is left out and logged
    (the guard test fails first)."""
    out = {}
    for table in tracked_tables():
        log = _log_of(table)
        if log is None or not log.keys:
            logger.error(
                "[history] tracked table %s is not a keyed append-only log; "
                "its changes are not undoable", table,
            )
            continue
        out[table] = log
    return out


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------

Row = tuple
#: ``{table: {key: (before_row | None, after_row | None)}}``
RowChanges = dict[str, dict[tuple, tuple["Row | None", "Row | None"]]]


@dataclass
class FileChange:
    before: "bytes | None"
    after: "bytes | None"
    #: Whether restoring this file changes what the registries discover
    #: (source, config) — False for the layout file, which is cosmetic.
    reload: bool = True


@dataclass
class ChangeRecord:
    change_id: str
    label: str
    method: str
    files: dict[str, FileChange] = field(default_factory=dict)
    state: str = "applied"  # "applied" | "undone"
    created_at: float = field(default_factory=time.time)
    #: The client's undo stack ("page", "plot"), so a restarted surface seeds
    #: its own stack only (:func:`recent_changes`). Empty: not known (a
    #: script, a test).
    surface: str = ""
    #: scidb deletes this call made, as tombstone ids in the order made
    #: (:func:`note_trash`). Undo restores their data from scidb's trash and
    #: redo deletes it again (GitHub #26). Data is not in a GUI log (it is
    #: scidb's, and large), so scidb owns its inverse:
    #: ``variant_delete.restore_deleted`` / ``delete_again``.
    trash: list[str] = field(default_factory=list)
    #: This change's rows are the log rows stamped ``change_id`` with ``seq``
    #: above this. 0, except when an undone change is recorded again under
    #: the same id: the new recording starts after everything before it.
    since_seq: int = 0
    #: ``{table: log rows stamped with this change}``, counted when the
    #: recording closed: which logs :func:`row_changes` reads, and the summary.
    tables: dict[str, int] = field(default_factory=dict)

    @property
    def empty(self) -> bool:
        return not self.tables and not self.files and not self.trash

    @property
    def rows(self) -> RowChanges:
        """The net row changes, read from the logs now (nothing is copied):
        ``{table: {key: (before, after)}}``, keys whose before equals their
        after left out. Needs the database."""
        from scistack_gui.runtime.db import db_connection

        with db_connection("history rows"):
            changes = row_changes(_duck(), self)
        return {
            table: {k: (b, a) for k, (b, a, _now) in diff.items()}
            for table, diff in changes.items()
        }

    def summary(self) -> str:
        n_rows = sum(self.tables.values())
        names = ",".join(sorted(self.tables)) or "-"
        files = ",".join(Path(p).name for p in sorted(self.files)) or "-"
        trash = f" data_deletes={len(self.trash)}" if self.trash else ""
        return f"rows={n_rows} tables={names} files={files}{trash}"


@dataclass
class _Recording:
    change_id: str
    #: path -> (before bytes | None, reload)
    files: dict[str, tuple["bytes | None", bool]] = field(default_factory=dict)
    trash: list[str] = field(default_factory=list)


def _read_bytes(path: str) -> "bytes | None":
    try:
        return Path(path).read_bytes()
    except FileNotFoundError:
        return None


def note_write(path: "str | Path", *, reload: bool = True) -> None:
    """Call immediately BEFORE writing *path* (create or overwrite).

    Inside an undoable handler this records the file's current bytes the
    first time it is touched; outside one it does nothing. Every project
    file write in ``scistack_gui`` must call this (guard test
    ``test_every_file_write_notes_history``). ``reload=False`` marks a file
    whose restoration needs no registry reload (the layout positions).
    """
    rec = _active.get()
    if rec is None:
        return
    key = str(Path(path).resolve())
    if key not in rec.files:
        rec.files[key] = (_read_bytes(key), reload)


def note_trash(tombstone_id: str) -> bool:
    """Call right AFTER a scidb ``delete_variant`` that saved its rows to the
    trash (``DeleteResult.undoable``). Inside an undoable handler the delete
    becomes part of this change record, so Ctrl Z restores the data too;
    outside one it does nothing. Returns whether it was recorded."""
    rec = _active.get()
    if rec is None:
        logger.info("[history] note_trash(%s): not inside an undoable call; not undoable from the GUI", tombstone_id)
        return False
    rec.trash.append(str(tombstone_id))
    return True


def get_record(change_id: str) -> "ChangeRecord | None":
    with _lock:
        _ensure_loaded()
        return _records.get(change_id)


def clear() -> None:
    """Forget every record held in memory (tests; a database switch). The
    persisted log is untouched: the next read reloads from it."""
    global _loaded_for
    with _lock:
        _records.clear()
        _loaded_for = None


# ---------------------------------------------------------------------------
# Reading a change's rows from the logs
# ---------------------------------------------------------------------------


def _undo_stamp(direction: str, change_id: str) -> str:
    """The change id undo / redo writes its rows under: never *change_id*
    itself, so the change's own rows stay exactly the ones it made."""
    return f"{direction}:{change_id}"


def _existing_logs(duck) -> set[str]:
    return {
        r[0]
        for r in duck.fetchall(
            "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main'"
        )
    }


def _stamped_tables(duck, change_id: str, since_seq: int) -> dict[str, int]:
    """``{table: rows}`` of every tracked log holding rows stamped
    *change_id* above *since_seq*. One statement for all logs."""
    existing = _existing_logs(duck)
    logs = {t: log for t, log in _tracked_logs().items() if log.log_name in existing}
    if not logs:
        return {}
    parts, params = [], []
    for table, log in logs.items():
        parts.append(
            f'SELECT ? AS t, count(*) AS n FROM "{log.log_name}" '
            f"WHERE change_id = ? AND seq > ?"
        )
        params += [table, change_id, since_seq]
    rows = duck.fetchall(" UNION ALL ".join(parts), params)
    return {t: int(n) for t, n in rows if n}


def _key_match(log, left: str, right: str) -> str:
    return " AND ".join(
        f'{left}."{k}" IS NOT DISTINCT FROM {right}."{k}"' for k in log.keys
    )


def _cols(log, prefix: str) -> str:
    return ", ".join(f'{prefix}"{c}"' for c in log.column_names)


def row_changes(duck, rec: ChangeRecord) -> dict[str, dict[tuple, tuple]]:
    """``{table: {key: (before, after, now)}}`` for every key *rec* touched
    with a net change (before != after). Each value is the key's row as a
    tuple of the declared columns, or None (absent or tombstoned):

    * **after** — the key's latest row stamped ``rec.change_id`` (above
      ``rec.since_seq``): what the change left;
    * **before** — the key's latest row before the change's first row for
      it: what the change replaced (a merged gesture keeps the earliest);
    * **now** — the key's latest row: what undo / redo must find there.

    One statement per table touched, reading only the keys the change
    touched."""
    out: dict[str, dict[tuple, tuple]] = {}
    for table in rec.tables:
        log = _log_of(table)
        if log is None or not log.keys:
            logger.error("[history] %s: table %s has no log to read; skipped", rec.change_id, table)
            continue
        if not rec.tables[table] and not duck.table_exists(log.log_name):
            continue  # count unknown (see _stamped_guarded) and no log yet
        keys = ", ".join(f'"{k}"' for k in log.keys)
        l_keys = ", ".join(f'l."{k}"' for k in log.keys)
        latest = "QUALIFY row_number() OVER (PARTITION BY {p} ORDER BY {s} DESC) = 1"
        sql = (
            f'WITH c AS (SELECT * FROM "{log.log_name}" WHERE change_id = ? AND seq > ?), '
            f"k AS (SELECT {keys}, min(seq) AS first_seq FROM c GROUP BY {keys}) "
            f"SELECT 'after' AS side, {_cols(log, '')}, removed FROM c "
            f"{latest.format(p=keys, s='seq')} "
            f"UNION ALL "
            f"SELECT 'before', {_cols(log, 'l.')}, l.removed FROM \"{log.log_name}\" AS l "
            f"JOIN k ON {_key_match(log, 'l', 'k')} WHERE l.seq < k.first_seq "
            f"{latest.format(p=l_keys, s='l.seq')} "
            f"UNION ALL "
            f"SELECT 'now', {_cols(log, 'l.')}, l.removed FROM \"{log.log_name}\" AS l "
            f"JOIN k ON {_key_match(log, 'l', 'k')} "
            f"{latest.format(p=l_keys, s='l.seq')}"
        )
        names = log.column_names
        idx = [names.index(k) for k in log.keys]
        found: dict[tuple, list] = {}
        for side, *values, removed in duck.fetchall(sql, [rec.change_id, rec.since_seq]):
            row = None if removed else tuple(values)
            key = tuple(values[i] for i in idx)
            found.setdefault(key, [None, None, None])[("before", "after", "now").index(side)] = row
        diff = {k: tuple(v) for k, v in found.items() if v[0] != v[1]}
        if diff:
            out[table] = diff
    return out


# ---------------------------------------------------------------------------
# The persisted change log (plan-canvas-as-document Q5)
# ---------------------------------------------------------------------------
#
# Every non-empty record is also written to ``_canvas_change`` in the
# project's .duckdb, so (a) there is an audit trail of GUI edits that outlives
# the process, and (b) undo/redo of a change made before a restart works: the
# first read after a restart reloads the newest MAX_RECORDS. Replaying an old
# record is safe for the same reason replaying a recent one is: the conflict
# check refuses when any touched row or file no longer holds what the record
# left there (a script run in between, say).
#
# ``_canvas_change`` is itself an append-only log keyed on ``change_id``
# (plan D1, WP A10): each event (created, merged, undone, redone; adoption
# events) appends a row, and the view shows each change's latest state. It is
# NOT itself undoable (it is the undo log) and is never pruned: memory holds
# MAX_RECORDS, the table holds everything. No user identity
# (feedback_no_user_identity).

AUDIT_TABLE = "_canvas_change"

#: GUI tables deliberately NOT in ``tracked_tables`` (guard:
#: ``test_every_gui_table_is_tracked``), and why.
UNTRACKED_TABLES: dict[str, str] = {
    AUDIT_TABLE: "the undo log itself",
    "_adopted": "canvas adoption markers: written by graph builds, never by an undoable edit",
    # Write-once facts (plain tables, never updated): undo cannot take a row
    # back without deleting it (plan D1), and leaving one is harmless.
    "_pipeline_path_input_history": (
        "write-once fact 'this name was declared with this template': only "
        "consulted for a template no current declaration matches"
    ),
    "_pipeline_node_redirects": (
        "write-once fact 'manual node X was folded into Y': written by graph "
        "builds (graduation), never by an undoable edit, and only followed for "
        "an id that is no longer a stored node"
    ),
    "_pipeline_path_input_renames": (
        "write-once fact 'A was renamed to B': only followed for a name not "
        "declared now, so after an undone rename (A declared again) it is inert"
    ),
}

#: How the table travels on export (see ``pipeline_store.PORTABILITY``).
PORTABILITY: dict[str, str] = {AUDIT_TABLE: "history"}

#: The database path the in-memory records were loaded for (None: not yet).
_loaded_for: "str | None" = None


# The table this module owns, declared through scidb (scidb.store.tables owns
# every table of a project database; this module creates it on first use).
# The key is ``change_ref``: ``change_id`` is every log's own bookkeeping
# column (left NULL here: the audit log is part of no change).
AUDIT = tables.declare(
    TableDecl.log_table(
        AUDIT_TABLE,
        owner="scistack_gui",
        columns={
            "change_ref": "VARCHAR",
            "created_at": "DOUBLE",
            "updated_at": "DOUBLE",
            "label": "VARCHAR",
            "method": "VARCHAR",
            "state": "VARCHAR",
            "summary": "VARCHAR",
            "record_json": "VARCHAR",
        },
        keys=("change_ref",),
    )
)


def ensure_tables(db) -> None:
    """Create ``_canvas_change`` if absent (from ``pipeline_store._ensure_tables``)."""
    tables.ensure(db._duck, AUDIT_TABLE)


def _audit_select(columns: str, where: str = "") -> str:
    """SELECT *columns* of the current audit rows, newest change first (by
    the change's first log row, so a later undo does not reorder it). Takes
    the LIMIT as the last parameter."""
    return (
        f"SELECT {columns} FROM {AUDIT_TABLE} AS v JOIN ("
        f"SELECT change_ref, min(seq) AS first_seq FROM {AUDIT.log.log_name} "
        f"GROUP BY change_ref) AS f USING (change_ref) {where} "
        f"ORDER BY f.first_seq DESC LIMIT ?"
    )


def record_to_json(rec: ChangeRecord) -> str:
    import base64
    import json

    def b64(b):
        return None if b is None else base64.b64encode(b).decode("ascii")

    return json.dumps(
        {
            "since_seq": rec.since_seq,
            "tables": dict(rec.tables),
            "files": {
                path: {"before": b64(f.before), "after": b64(f.after), "reload": f.reload}
                for path, f in rec.files.items()
            },
            "surface": rec.surface,
            "trash": list(rec.trash),
        }
    )


def record_from_json(
    change_id: str, label: str, method: str, state: str, created_at: float, text: str
) -> ChangeRecord:
    import base64
    import json

    data = json.loads(text)

    def unb64(s):
        return None if s is None else base64.b64decode(s)

    return ChangeRecord(
        change_id=change_id,
        label=label,
        method=method,
        files={
            path: FileChange(unb64(f["before"]), unb64(f["after"]), bool(f["reload"]))
            for path, f in data.get("files", {}).items()
        },
        state=state,
        created_at=created_at,
        surface=str(data.get("surface") or ""),
        trash=[str(t) for t in data.get("trash") or ()],
        since_seq=int(data.get("since_seq") or 0),
        tables={str(t): int(n) for t, n in (data.get("tables") or {}).items()},
    )


def _db_key() -> "str | None":
    from scistack_gui.runtime.db import get_db_path, is_loaded

    if not is_loaded():
        return None
    return str(get_db_path())


def _ensure_loaded() -> None:
    """Load the newest persisted records once per open database. Never raises:
    an unreadable log costs undo of old changes, not the edit at hand."""
    global _loaded_for
    key = _db_key()
    if key is None or _loaded_for == key:
        return
    _loaded_for = key
    from scistack_gui.runtime.db import db_connection

    t0 = time.monotonic()
    try:
        with db_connection("history load"):
            duck = _duck()
            if not duck.table_exists(AUDIT_TABLE):
                return
            rows = duck.fetchall(
                _audit_select("v.change_ref, v.label, v.method, v.state, v.created_at, v.record_json"),
                [MAX_RECORDS],
            )
    except Exception:
        logger.exception("[history] loading the persisted change log failed")
        return
    loaded = 0
    for change_id, label, method, state, created_at, text in reversed(rows):
        if change_id in _records or state == EVENT_STATE:
            # An event (adoption) is audit only: nothing to undo.
            continue
        try:
            _records[change_id] = record_from_json(
                change_id, label, method, state, created_at, text
            )
            loaded += 1
        except Exception:
            logger.exception("[history] persisted change %s is unreadable; skipped", change_id)
    # Records made in this process before the load stay newest.
    for change_id in [c for c in _records if c not in {r[0] for r in rows}]:
        _records.move_to_end(change_id)
    logger.info(
        "[history] loaded %d persisted change(s) for %s (%.1fms)",
        loaded,
        key,
        (time.monotonic() - t0) * 1000,
    )


def _append_audit(duck, rec: ChangeRecord, summary: str) -> None:
    """Append one ``_canvas_change`` row for *rec*'s current state. Never
    stamped with a change id: the audit log is not part of any change."""
    with duck.change(None):
        append_log.append(
            duck,
            AUDIT.log,
            [
                {
                    "change_ref": rec.change_id,
                    "created_at": rec.created_at,
                    "updated_at": time.time(),
                    "label": rec.label,
                    "method": rec.method,
                    "state": rec.state,
                    "summary": summary,
                    "record_json": record_to_json(rec),
                }
            ],
        )


def _persist(rec: ChangeRecord) -> None:
    """Append *rec*'s current state to the log. Never raises."""
    if rec.empty or _db_key() is None:
        return
    from scistack_gui.runtime.db import DatabaseLockedError, db_connection, get_db

    t0 = time.monotonic()
    try:
        with db_connection("history persist"):
            duck = _duck()
            if not duck.table_exists(AUDIT_TABLE):
                ensure_tables(get_db())
            _append_audit(duck, rec, rec.summary())
    except DatabaseLockedError as exc:
        logger.warning("[history] change %s not persisted — database locked (%s)", rec.change_id, exc)
        return
    except Exception:
        logger.exception("[history] persisting change %s failed", rec.change_id)
        return
    logger.debug(
        "[history] persisted change %s state=%s (%.1fms)",
        rec.change_id,
        rec.state,
        (time.monotonic() - t0) * 1000,
    )


def list_changes(limit: int = 50) -> list[dict]:
    """The persisted audit trail, newest first:
    ``[{change_id, created_at, updated_at, label, method, state, summary}]``."""
    from scistack_gui.runtime.db import db_connection

    if _db_key() is None:
        return []
    with db_connection("history list"):
        duck = _duck()
        if not duck.table_exists(AUDIT_TABLE):
            return []
        rows = duck.fetchall(
            _audit_select(
                "v.change_ref, v.created_at, v.updated_at, v.label, v.method, v.state, v.summary"
            ),
            [int(limit)],
        )
    keys = ("change_id", "created_at", "updated_at", "label", "method", "state", "summary")
    return [dict(zip(keys, r)) for r in rows]


def recent_changes(surface: str, limit: int = 200) -> dict:
    """What a restarted *surface* should put back on its undo stack:
    ``{"past": [{change_id, label}], "future": [...]}``, each oldest first
    (the frontend's stack order: the last element is the next undo / redo).

    Plan-canvas-as-document Q5: undo survives a restart. The records are the
    persisted ``_canvas_change`` rows (never events); a record is replayed
    exactly as one made before the restart would be, and ``undo`` refuses on
    a conflict, so seeding is safe even if something changed in between.

    * **past**: records in state ``applied``, in the order they were made.
    * **future**: records in state ``undone`` that are still redoable: undone
      AFTER the newest applied record was made. An undone record followed by
      a new edit was dropped from the redo side when that edit was made, and
      stays dropped.

    Only records whose surface is *surface* are returned. A record without
    one is left out: it may belong to another stack.
    """
    import json

    from scistack_gui.runtime.db import db_connection

    out: dict = {"past": [], "future": []}
    if _db_key() is None:
        return out
    with db_connection("history recent"):
        duck = _duck()
        if not duck.table_exists(AUDIT_TABLE):
            return out
        rows = duck.fetchall(
            _audit_select(
                "v.change_ref, v.label, v.state, v.created_at, v.updated_at, v.record_json",
                "WHERE v.state != ?",
            ),
            [EVENT_STATE, int(limit) * 4],
        )
    mine = []
    for change_id, label, state, created_at, updated_at, text in rows:
        try:
            rec_surface = (json.loads(text) or {}).get("surface") or ""
        except ValueError:
            continue
        if rec_surface == surface:
            mine.append((change_id, label, state, created_at, updated_at))
    mine.reverse()  # oldest first
    applied = [m for m in mine if m[2] == "applied"]
    newest_applied = max((m[3] for m in applied), default=0.0)
    out["past"] = [{"change_id": m[0], "label": m[1]} for m in applied][-int(limit):]
    undone = sorted(
        (m for m in mine if m[2] == "undone" and m[4] > newest_applied), key=lambda m: m[4]
    )
    out["future"] = [{"change_id": m[0], "label": m[1]} for m in undone][-int(limit):]
    logger.info(
        "[history] recent_changes surface=%s: %d to undo, %d to redo (of %d persisted for it)",
        surface,
        len(out["past"]),
        len(out["future"]),
        len(mine),
    )
    return out


#: ``_canvas_change.state`` of a row that records something the GUI did on
#: its own (canvas adoption) rather than an undoable edit. Never loaded as an
#: undo record (``_ensure_loaded``).
EVENT_STATE = "event"


def is_recording() -> bool:
    """Whether an undoable handler's recording window is open in this context.

    Canvas adoption checks this: a write made inside the window would become
    part of the user's undo step, and undoing that step would then remove the
    adopted rows while the adoption marker says they were adopted, so they
    would never come back (plan-canvas-as-document §8b: adoption is not an
    undo step)."""
    return _active.get() is not None


def log_event(db, label: str, method: str, summary: str) -> "str | None":
    """Append an audit-only row to ``_canvas_change`` (state
    :data:`EVENT_STATE`) and return its id. Never raises: losing an audit line
    must not fail the graph build that wrote it."""
    import uuid

    change_id = f"{method}-{uuid.uuid4().hex[:12]}"
    event = ChangeRecord(change_id, label, method, state=EVENT_STATE)
    try:
        duck = db._duck
        if not duck.table_exists(AUDIT_TABLE):
            ensure_tables(db)
        _append_audit(duck, event, summary)
    except Exception:
        logger.exception("[history] audit event %s (%s) not written", method, label)
        return None
    logger.info("[history] audit event id=%s method=%s %s", change_id, method, summary)
    return change_id


# ---------------------------------------------------------------------------
# Recording
# ---------------------------------------------------------------------------


def _duck():
    """The open SciDuck, or None when this process has no database."""
    from scistack_gui.runtime.db import get_db, is_loaded

    if not is_loaded():
        return None
    return get_db()._duck


@contextmanager
def exclusive():
    """Hold the history lock without recording — for an undoable handler
    called with no change id, so it still cannot land inside another
    call's recording window."""
    with _lock:
        yield


def _since_seq_for(change_id: str) -> int:
    """Where a new recording under *change_id* starts reading its rows: the
    existing record's start for a merge, now for an undone record recorded
    again (its old rows belong to the replaced record), else 0."""
    old = _records.get(change_id)
    if old is None:
        return 0
    if old.state == "applied":
        return old.since_seq
    from scistack_gui.runtime.db import db_connection

    with db_connection("history since"):
        (seq,) = _duck().fetchone(f"SELECT nextval('{append_log.SEQUENCE}')")
    return int(seq)


def _stamped_guarded(change_id: str, since_seq: int) -> dict[str, int]:
    """:func:`_stamped_tables` under the connection policy. When the
    database cannot be read, every tracked table is assumed touched (the
    rows are in the logs either way; undo reads them then), and logged."""
    from scistack_gui.runtime.db import DatabaseLockedError, db_connection

    try:
        with db_connection("history stamped"):
            return _stamped_tables(_duck(), change_id, since_seq)
    except DatabaseLockedError as exc:
        logger.warning(
            "[history] %s: database locked (%s); assuming every tracked table changed",
            change_id, exc,
        )
    except Exception:
        logger.exception("[history] %s: counting the change's rows failed", change_id)
    return {t: 0 for t in _tracked_logs()}


@contextmanager
def recording(change_id: str, *, label: str, method: str, surface: "str | None" = None):
    """Record one undoable call under *change_id*.

    Opens ``duck.change(change_id)`` around the call, so every append-only
    row it writes on this thread is stamped with the id; afterwards counts
    which logs gained such rows. Nothing is stored if the block raises (its
    stamped rows, if any outlived a rollback, stay in the logs as history).
    A second recording under the same id MERGES into the first (earliest
    before, latest after), which is how a multi-request gesture becomes one
    undo step and why a retried request is harmless.
    """
    with _lock:
        _ensure_loaded()
        duck = _duck()
        since_seq = 0
        if duck is not None:
            try:
                since_seq = _since_seq_for(change_id)
            except Exception:
                # Only a re-recording of an undone id reads the database here;
                # 0 then also counts the replaced record's rows, whose values
                # the undo already put back. Never worth failing the edit.
                logger.exception("[history] %s: reading the start seq failed; using 0", change_id)
        rec = _Recording(change_id)
        token = _active.set(rec)
        try:
            with duck.change(change_id) if duck is not None else nullcontext():
                yield
        finally:
            _active.reset(token)
        t0 = time.monotonic()
        stamped = _stamped_guarded(change_id, since_seq) if duck is not None else {}
        t_stamped = time.monotonic() - t0
        files = {
            path: FileChange(b, _read_bytes(path), reload)
            for path, (b, reload) in rec.files.items()
        }
        files = {p: f for p, f in files.items() if f.before != f.after}
        new = ChangeRecord(
            change_id, label, method, files,
            surface=surface or "", trash=list(rec.trash),
            since_seq=since_seq, tables=stamped,
        )
        stored = _store(new)
        _persist(stored)
        logger.info(
            "[history] history_record id=%s method=%s label=%r %s merged=%s "
            "since_seq=%d count_ms=%.1f",
            change_id,
            method,
            label,
            stored.summary(),
            stored is not new,
            since_seq,
            t_stamped * 1000,
        )


def _store(new: ChangeRecord) -> ChangeRecord:
    _ensure_loaded()
    old = _records.get(new.change_id)
    if old is None or old.state != "applied":
        if old is not None:
            logger.warning(
                "[history] change %s re-recorded after it was undone — the "
                "old record is replaced (its rows: seq <= %d)",
                new.change_id,
                new.since_seq,
            )
        _records[new.change_id] = new
        _records.move_to_end(new.change_id)
        while len(_records) > MAX_RECORDS:
            gone, rec = _records.popitem(last=False)
            logger.debug("[history] forgot oldest record %s", gone)
            if rec.trash:
                _purge_aged_out(rec)
        return new
    # Merge. Rows need nothing: both recordings stamped the same id from the
    # same since_seq, so the logs already give earliest before, latest after,
    # and the new count covers both. Files: earliest before, latest after.
    old.surface = old.surface or new.surface
    old.trash.extend(t for t in new.trash if t not in old.trash)
    old.tables = {**old.tables, **new.tables}
    for path, f in new.files.items():
        prev = old.files.get(path)
        old.files[path] = FileChange(prev.before if prev else f.before, f.after, f.reload)
    old.files = {p: f for p, f in old.files.items() if f.before != f.after}
    _records.move_to_end(old.change_id)
    return old


def _purge_aged_out(rec: ChangeRecord) -> None:
    """A record that can no longer be undone from the GUI takes its data
    deletes' trash with it (``scidb.store.trash.purge_trash``). Never raises:
    a failed purge costs disk space, which ``scidb purge-trash`` recovers."""
    from scistack_gui.runtime.db import db_connection, get_db, is_loaded

    if not is_loaded():
        return
    try:
        from scidb.store.trash import purge_trash

        with db_connection("history purge"):
            purged = purge_trash(get_db(), list(rec.trash))
        logger.info(
            "[history] record %s aged out of the undo window; purged trash of %s",
            rec.change_id,
            purged,
        )
    except Exception:
        logger.exception("[history] purging the trash of aged-out record %s failed", rec.change_id)


# ---------------------------------------------------------------------------
# Undo / redo
# ---------------------------------------------------------------------------


def _trash_conflicts(rec: ChangeRecord, direction: str) -> list[str]:
    """scidb's own precondition for each data delete in *rec* (read-only)."""
    if not rec.trash:
        return []
    from scistack_gui.runtime.db import db_connection, get_db, is_loaded
    from scidb.store.variant_delete import redo_conflicts, restore_conflicts

    if not is_loaded():
        return ["the database is not open"]
    check = restore_conflicts if direction == "undo" else redo_conflicts
    out: list[str] = []
    with db_connection("history trash check"):
        db = get_db()
        for tid in rec.trash:
            out.extend(check(db, tid))
    return out


def _apply_trash(rec: ChangeRecord, direction: str) -> None:
    """Restore (undo) or re-delete (redo) the data of *rec*'s deletes: undo
    newest first, redo in the order made."""
    from scistack_gui.runtime.db import db_connection, get_db
    from scidb.store.variant_delete import delete_again, restore_deleted

    order = list(reversed(rec.trash)) if direction == "undo" else list(rec.trash)
    with db_connection("history trash"):
        db = get_db()
        for tid in order:
            if direction == "undo":
                result = restore_deleted(db, tid)
                logger.info("[history] undo %s: restored data of delete %s: %s", rec.change_id, tid, result.restored_rows)
            else:
                result = delete_again(db, tid)
                logger.info("[history] redo %s: deleted data of delete %s again: %s", rec.change_id, tid, result.plan.by_variable)


def undo(change_id: str) -> dict:
    """Restore the before side of *change_id*. Idempotent."""
    return _apply(change_id, "undo")


def redo(change_id: str) -> dict:
    """Restore the after side of *change_id*. Idempotent."""
    return _apply(change_id, "redo")


def _side(pair: tuple, direction: str, *, target: bool):
    """The value a row/file must hold now (``target=False``) or will hold
    after the operation (``target=True``). *pair* starts ``(before, after)``."""
    before, after = pair[0], pair[1]
    if direction == "undo":
        return before if target else after
    return after if target else before


def _read_changes(rec: ChangeRecord) -> "dict | None":
    """:func:`row_changes` under the connection policy; None when the
    database is not open."""
    if not rec.tables:
        return {}
    from scistack_gui.runtime.db import db_connection, is_loaded

    if not is_loaded():
        return None
    # The connection is fetched INSIDE the hold: under the per-request
    # policy the manager's connection is closed between holds.
    with db_connection("history check"):
        return row_changes(_duck(), rec)


def _apply(change_id: str, direction: str) -> dict:
    goal = "undone" if direction == "undo" else "applied"
    with _lock:
        _ensure_loaded()
        rec = _records.get(change_id)
        if rec is None:
            logger.info("[history] %s id=%s -> unknown", direction, change_id)
            return {"status": "unknown", "change_id": change_id}
        base = {"change_id": change_id, "label": rec.label, "method": rec.method}
        if rec.state == goal:
            logger.info("[history] %s id=%s -> noop (already %s)", direction, change_id, goal)
            return {**base, "status": "noop"}

        t0 = time.monotonic()
        changes = _read_changes(rec) if not rec.empty else {}
        t_read = time.monotonic() - t0
        if changes is not None and not changes and not rec.files and not rec.trash:
            # Nothing stamped, or a merged gesture that ended where it began.
            rec.state = goal
            _persist(rec)
            logger.info("[history] %s id=%s -> empty", direction, change_id)
            return {**base, "status": "empty"}

        conflicts = (
            ["the database is not open"] if changes is None else _conflicts(changes, direction)
        )
        conflicts += _file_conflicts(rec, direction) + _trash_conflicts(rec, direction)
        if conflicts:
            logger.warning(
                "[history] %s id=%s method=%s -> conflict, nothing written: %s",
                direction,
                change_id,
                rec.method,
                "; ".join(conflicts),
            )
            return {**base, "status": "conflict", "conflicts": conflicts}

        back = "redo" if direction == "undo" else "undo"
        t1 = time.monotonic()
        if changes:
            _write_rows(rec, changes, direction)
        t_write = time.monotonic() - t1
        try:
            _write_files(rec, direction)
        except Exception:
            logger.exception(
                "[history] %s id=%s: a file write failed — putting the rows back",
                direction,
                change_id,
            )
            if changes:
                _write_rows(rec, changes, back)
            raise
        if rec.trash:
            # Last: scidb's restore/redo is all or nothing on its own, so a
            # failure here leaves the data as it was, and the rows and files
            # just written are put back too.
            try:
                _apply_trash(rec, direction)
            except Exception:
                logger.exception(
                    "[history] %s id=%s: restoring the deleted data failed — "
                    "putting the rows and files back",
                    direction,
                    change_id,
                )
                if changes:
                    _write_rows(rec, changes, back)
                _write_files(rec, back)
                raise
        rec.state = goal
        _persist(rec)
        reload = any(f.reload for f in rec.files.values())
        logger.info(
            "[history] %s id=%s method=%s -> ok %s keys=%d reload=%s "
            "(read %.1fms, write %.1fms, total %.1fms)",
            direction,
            change_id,
            rec.method,
            rec.summary(),
            sum(len(d) for d in (changes or {}).values()),
            reload,
            t_read * 1000,
            t_write * 1000,
            (time.monotonic() - t0) * 1000,
        )
        return {
            **base,
            "status": "ok",
            "reload": reload,
            "files": sorted(rec.files),
        }


def _describe_key(table: str, key: tuple) -> str:
    log = _log_of(table)
    cols = log.keys if log is not None else ()
    if len(cols) == len(key) and len(cols) <= 5:
        parts = ", ".join(f"{c}={v!r}" for c, v in zip(cols, key))
    else:
        parts = repr(key)[:120]
    return f"{table}({parts})"


def _conflicts(changes: dict, direction: str) -> list[str]:
    """Every key whose current row is not the side being replaced: a later
    change (another id, or a write outside any change) left something else
    there. Compared by value, so a later change that put the same value back
    does not block."""
    return [
        f"{_describe_key(table, key)} changed since"
        for table, diff in changes.items()
        for key, (before, after, now) in diff.items()
        if now != _side((before, after), direction, target=False)
    ]


def _file_conflicts(rec: ChangeRecord, direction: str) -> list[str]:
    return [
        f"{path} was edited since"
        for path, f in rec.files.items()
        if _read_bytes(path) != _side((f.before, f.after), direction, target=False)
    ]


def _write_rows(rec: ChangeRecord, changes: dict, direction: str) -> None:
    """Append, under ``<direction>:<change id>``, each touched key's target
    row (or a tombstone where the target is absent), in one transaction.
    Appends only (plan D1)."""
    from scistack_gui.runtime.db import db_connection

    stamp = _undo_stamp(direction, rec.change_id)
    with db_connection("history write"):
        duck = _duck()
        with duck.transaction("history write"), duck.change(stamp):
            for table, diff in changes.items():
                log = _log_of(table)
                gone, back = [], []
                for key, pair in diff.items():
                    target = _side(pair, direction, target=True)
                    if target is None:
                        gone.append(dict(zip(log.keys, key)))
                    else:
                        back.append(dict(zip(log.column_names, target)))
                removed = append_log.remove(duck, log, gone) if gone else 0
                appended = append_log.append(duck, log, back) if back else 0
                logger.debug(
                    "[history] %s table=%s appended=%d tombstoned=%d stamp=%s",
                    direction, table, appended, removed, stamp,
                )


def _write_files(rec: ChangeRecord, direction: str) -> None:
    for path, f in rec.files.items():
        target = _side((f.before, f.after), direction, target=True)
        p = Path(path)
        if target is None:
            p.unlink(missing_ok=True)
            continue
        p.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(p.parent), prefix=f".{p.name}.")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(target)
            os.replace(tmp, p)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise


def status() -> dict[str, Any]:
    """Counts for diagnostics."""
    with _lock:
        return {
            "records": len(_records),
            "max_records": MAX_RECORDS,
            "undone": sum(1 for r in _records.values() if r.state == "undone"),
        }
