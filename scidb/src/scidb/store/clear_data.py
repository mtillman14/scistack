"""Clear every variable's data from a project database, keeping the pipeline
and the lineage.

The second sanctioned data delete in scidb, beside ``variant_delete`` (user
request 2026-10-21, ``.claude/plan-clear-data.md``): while debugging, wipe the
data, then re-run from a clean slate.

Two steps, like ``variant_delete``:

1. :func:`clear_plan` is a dry run. It counts what would go, per variable
   and per table, and writes nothing.
2. :func:`clear_data` re-plans inside one transaction, refuses if the counts
   differ from the plan the user saw (``expect_fingerprint``), deletes the
   data, writes a tombstone and the cleared marker, releases every active pin
   and commits. Any failure rolls the whole thing back.

**What goes** (plan ``.claude/plan-duckdb-owned-state.md`` D8, 2026-12-07;
it supersedes the earlier lists here and the 2026-11-17 decision to empty
``_schema``): only the variables' data. That is every ``<Type>_data`` table's
rows (the tables and their views stay, and an empty table takes a new column
set on the next save: ``DatabaseManager._check_column_set``) and the save
events ``_record_save``, the one declared table with ``TableDecl.cleared``
(:data:`CLEARED_TABLES`). The deletes run inside
``duck.allow_data_delete(...)`` naming exactly these tables, the append-only
guard's one allowance.

**What stays:** everything else, because the database never deletes a row
(D1) and lineage is kept (D2): ``_record``, ``_invocation*``, ``_constant``,
``_function_source``, ``_schema`` (the locations), the run log and run
history (``_run*``, ``_run_outcome``, ``_run_summary``), pins (released,
rows kept), tombstones, the trash state, exclusions, key types and the key
tree, expectation settings and marks, variable registrations. Each kept
table says why where it is declared (:data:`KEPT_TABLES`). Saved plots/stats
and every GUI table are not scidb's and are untouched.

**The cleared marker.** A clear appends one row to ``_data_clear``
(``deleted_records.write_clear_marker``; its ``seq`` is from
``_append_seq``). It is the one owner of "cleared": every record saved
before it is gone (its save events went with its data, so load, node state
and "current" no longer see it), and run outcomes and run summaries recorded
before it are history, not status. A location counts again only once
something is saved there (D16, ``deleted_records.live_locations_sql``), so
``for_each(subject=[])`` and expected locations forget the old subjects.
Lineage views show a kept record as "deleted on <date> (data cleared: <reason>)"
(``deleted_records.deleted_on_batch``). A variant delete made before the
clear can no longer be restored (``variant_delete._restore_conflicts``).

**Which tables** is decided by ONE classification, on each table's
``scidb.store.tables.TableDecl`` (``cleared=True``, or ``kept_reason``), where the
table is declared. :data:`CLEARED_TABLES` and :data:`KEPT_TABLES` are read
from it, and ``tables.declare`` refuses a scidb table with neither. The guard
test ``test_every_scidb_table_is_classified`` fails when a table a used
database holds is in neither list.

**A GUI project is refused** unless ``allow_canvas=True``. The GUI's clear
(``scistack_gui.services.clear_service``) passes it after canvas adoption has
stored every node and edge that came from history
(plan-canvas-as-document Stage 2). Since lineage is kept, history no longer
disappears on a clear; the refusal stays until the GUI flow is revisited.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from scidb.store import tables as table_registry
from scidb.model.log import Log
from scidb.store.emptiness import variable_record_counts

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager
    from scidb.store.variant_delete import Tombstone

#: Emptied by a clear, besides every variable's own data table
#: (``TableDecl.cleared``): the variables' data, ``_record_save``.
CLEARED_TABLES: tuple[str, ...] = table_registry.cleared_tables()

#: Every other scidb table, and why a clear leaves it alone
#: (``TableDecl.kept_reason``). Other owners' tables (GUI, saved plots and
#: stats) are not scidb's and are never touched.
KEPT_TABLES: dict[str, str] = table_registry.kept_tables()

#: Tables whose presence means the GUI has a canvas on this database.
CANVAS_TABLES: tuple[str, ...] = ("_pipelines", "_pipeline_nodes")


class ClearRefused(ValueError):
    """A clear that must not run, with the reason (shown as one line)."""


@dataclass
class ClearPlan:
    #: ``{variable: records}`` that would be deleted.
    by_variable: dict[str, int]
    #: ``{table: rows}`` that would be deleted (data tables included).
    table_rows: dict[str, int]
    total_records: int
    #: Runs in the kept run log.
    runs_kept: int
    pins_to_release: list[str]
    has_canvas: bool
    fingerprint: str
    warnings: list[str] = field(default_factory=list)


@dataclass
class ClearResult:
    tombstone: "Tombstone"
    deleted_rows: dict[str, int]
    released_pins: list[str]
    plan: ClearPlan
    backup_path: "Path | None" = None


def _data_tables(duck) -> list[str]:
    if not duck.table_exists("_registered_types"):
        return []
    return sorted(
        t
        for (t,) in duck.fetchall("SELECT DISTINCT table_name FROM _registered_types")
        if duck.table_exists(t)
    )


def _count(duck, table: str) -> int:
    return int(duck.fetchone(f'SELECT COUNT(*) FROM "{table}"')[0])


def clear_plan(db: "DatabaseManager") -> ClearPlan:
    """What :func:`clear_data` would delete. Writes nothing."""
    from scidb.store.variant_pins import active_pins

    duck = db._duck
    t0 = time.perf_counter()
    table_rows: dict[str, int] = {}
    for table in list(CLEARED_TABLES) + _data_tables(duck):
        if duck.table_exists(table):
            table_rows[table] = _count(duck, table)

    by_variable = variable_record_counts(db)
    runs_kept = _count(duck, "_run") if duck.table_exists("_run") else 0
    pins = sorted(active_pins(db))
    has_canvas = any(duck.table_exists(t) for t in CANVAS_TABLES)

    fingerprint = hashlib.sha1(
        json.dumps([sorted(table_rows.items()), runs_kept, pins]).encode()
    ).hexdigest()[:16]
    plan = ClearPlan(
        by_variable=by_variable,
        table_rows=dict(sorted(table_rows.items())),
        total_records=sum(by_variable.values()),
        runs_kept=runs_kept,
        pins_to_release=pins,
        has_canvas=has_canvas,
        fingerprint=fingerprint,
    )
    if has_canvas:
        plan.warnings.append(
            "this database has a GUI canvas: clear it from the GUI, which first "
            "stores every canvas node and edge that came from run history "
            "(canvas adoption), so the clear keeps them"
        )
    Log.info(
        f"clear_plan: {plan.total_records} record(s) by variable={by_variable}; "
        f"rows by table={plan.table_rows}; {runs_kept} run(s) kept; "
        f"pins to release={pins}; canvas={has_canvas}; fingerprint={fingerprint} "
        f"({(time.perf_counter() - t0) * 1000:.1f} ms)"
    )
    return plan


def backup_path_for(db_path: "Path | str", now: "datetime | None" = None) -> Path:
    """``<name>.duckdb.bak-<YYYYmmdd-HHMMSS>`` beside the database. Not a
    ``.duckdb`` suffix, so project discovery never mistakes it for one."""
    p = Path(db_path)
    stamp = (now or datetime.now()).strftime("%Y%m%d-%H%M%S")
    return p.with_name(f"{p.name}.bak-{stamp}")


_BACKUP_ALIAS = "__scidb_clear_backup"


def backup_database(duck, db_path: "Path | str", backup_path: "Path | str") -> None:
    """Write a complete copy of the open database to ``backup_path`` through
    the connection that already holds it.

    Not a file copy: on Windows DuckDB locks its file exclusively, so even
    this process cannot open it for reading while the connection is open
    (``PermissionError: [Errno 13]``, 2026-11-17). ``COPY FROM DATABASE``
    goes through DuckDB itself, works the same on every OS, and copies the
    committed state including the write-ahead log, so no CHECKPOINT first.
    """
    t0 = time.perf_counter()
    target = str(backup_path).replace("'", "''")
    source = duck.fetchone("SELECT current_database()")[0]
    Log.info(f"clear_data: backing up {db_path} (catalog {source!r}) -> {backup_path}")
    attached = False
    try:
        duck.execute(f"ATTACH '{target}' AS {_BACKUP_ALIAS}")
        attached = True
        duck.execute(f'COPY FROM DATABASE "{source}" TO {_BACKUP_ALIAS}')
    except Exception as exc:
        Log.warn(
            f"clear_data: backup to {backup_path} failed ({type(exc).__name__}: {exc}); "
            f"nothing was deleted. A partial backup file may be left at that path."
        )
        raise
    finally:
        if attached:
            duck.execute(f"DETACH {_BACKUP_ALIAS}")
    size = Path(backup_path).stat().st_size
    Log.info(
        f"clear_data: backed up {db_path} -> {backup_path} ({size} bytes, "
        f"{(time.perf_counter() - t0) * 1000:.1f} ms)"
    )


def clear_data(
    db: "DatabaseManager",
    reason: str,
    *,
    expect_fingerprint: "str | None" = None,
    backup: bool = False,
    allow_canvas: bool = False,
) -> ClearResult:
    """Delete every variable's data; keep the pipeline, the lineage, the run
    history and every declaration. Cannot be undone (except from ``backup``);
    leaves a tombstone and the cleared marker."""
    from scidb.store.deleted_records import write_clear_marker
    from scidb.store.variant_delete import write_tombstone
    from scidb.store.variant_pins import forget_type_graph, release_pin

    if not reason or not str(reason).strip():
        raise ValueError("clear_data needs a reason; it goes on the tombstone")
    duck = db._duck
    t0 = time.perf_counter()

    preview = clear_plan(db)
    if preview.has_canvas and not allow_canvas:
        raise ClearRefused(
            "this database has a GUI canvas, and part of it may still come only "
            "from the run history a clear deletes. Clear it from the GUI "
            "(SciStack: Clear All Data), which stores the canvas first. Nothing "
            "was deleted."
        )

    backup_path = None
    if backup:
        backup_path = backup_path_for(db.dataset_db_path)
        backup_database(duck, db.dataset_db_path, backup_path)

    try:
        with duck.transaction("clear_data"):
            plan = clear_plan(db)
            if expect_fingerprint is not None and plan.fingerprint != expect_fingerprint:
                raise ValueError(
                    f"clear_data: the database changed since the plan was shown "
                    f"(fingerprint {expect_fingerprint} -> {plan.fingerprint}); "
                    f"nothing was deleted. Re-plan and confirm again."
                )
            deleted: dict[str, int] = {}
            with duck.allow_data_delete(f"clear data: {reason}", list(plan.table_rows)):
                for table, n in plan.table_rows.items():
                    t_table = time.perf_counter()
                    duck.execute(f'DELETE FROM "{table}"')
                    deleted[table] = n
                    Log.info(
                        f"clear_data: emptied {table} ({n} row(s), "
                        f"{(time.perf_counter() - t_table) * 1000:.1f} ms)"
                    )
            tomb = write_tombstone(
                duck,
                reason,
                [{"all": True}],
                plan.by_variable,
                [],  # every record: listing them would only copy the database
            )
            marker = write_clear_marker(duck, tomb.tombstone_id, reason)
            released = []
            for variable in plan.pins_to_release:
                if release_pin(db, variable, f"database cleared (tombstone {tomb.tombstone_id})"):
                    released.append(variable)
    except Exception:
        Log.warn("clear_data: failed; rolled back, nothing was deleted")
        raise
    forget_type_graph(duck)
    # `_trash` and `_schema` are kept now (D1, D8): no orphan sweep and no
    # schema-key-kind reset. A delete made before this clear is refused on
    # restore (`variant_delete._restore_conflicts`); `trash.purge_trash`
    # frees its files.
    Log.info(
        f"clear_data: tombstone {tomb.tombstone_id}, cleared marker seq={marker.seq}: "
        f"deleted the data of {plan.total_records} "
        f"record(s) {plan.by_variable}; rows={deleted}; kept {plan.runs_kept} run(s); "
        f"released pins={released}; backup={backup_path}; reason={reason!r} "
        f"({(time.perf_counter() - t0) * 1000:.1f} ms)"
    )
    return ClearResult(
        tombstone=tomb,
        deleted_rows=deleted,
        released_pins=released,
        plan=plan,
        backup_path=backup_path,
    )
