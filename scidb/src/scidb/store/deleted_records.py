"""THE owner of "record kept, data gone" (plan-duckdb-owned-state D2, D8, D9).

The database is append-only. Its one exception deletes a variable's **data**
(plan D1), and the two modules allowed to do it (``variant_delete`` and
``clear_data``) keep every lineage row: ``_record``, ``_invocation*``,
``_run*``, ``_constant``, ``_function_source``, ``_schema``. What they delete,
under ``DuckConnection.allow_data_delete``, is exactly :func:`data_tables`:

* every ``<Type>_data`` table's rows of the deleted records;
* their ``_record_save`` rows (the save events: when the data was written).
  ``_record_save`` is classified as data where it is declared (its bundle
  section is ``data``, beside the ``<Type>_data`` tables, and it is the only
  table a clear empties: ``TableDecl.cleared``).

So **a variable record has data exactly when it has a save event**
(:func:`has_data_sql`). Every "which records exist" reader (load, the skip
gate, ``current_record_ids`` and its callers, variant cards) already starts
from ``_record_save``, so a record whose data is gone is absent there with no
reader change. The readers that start from ``_record`` or the graph instead
(node completeness ``present_invocation_schema_pairs``, ``emptiness``,
``_any_records_exist``) ask :func:`has_data_sql`.

Internal record types (constants, PathInput specs, glue, selections:
``graph.INTERNAL_RECORD_TYPES``) never have data or save events; they always
count as present.

**Why it went** is read from the audit trail, for lineage and history views
("deleted on <date>", D9; :func:`deleted_on_batch`):

* a variant delete's tombstone lists its record ids (``_variant_tombstone``);
* a clear's tombstone has the target ``{"all": True}`` and applies to every
  record. A clear also appends one **cleared marker** row to ``_data_clear``
  (:func:`write_clear_marker`), with a ``seq`` from ``_append_seq``. That
  marker is the one owner of "cleared": run outcomes and run summaries
  recorded before it are history, not status (:func:`last_clear`), and a
  location counts as existing only if something was saved there after it
  (:func:`live_locations_sql`, plan D16).
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

from scidb.model.log import Log
from scidb.store.tables import DATA_CLEAR, LOCATION_REMOVAL, cleared_tables

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

CLEAR_TABLE = DATA_CLEAR.name
LOCATION_REMOVAL_TABLE = LOCATION_REMOVAL.name


def _internal_types_sql() -> str:
    from scidb.provenance.graph import INTERNAL_RECORD_TYPES

    return ", ".join("'" + t.replace("'", "''") + "'" for t in INTERNAL_RECORD_TYPES)


def has_data_sql(alias: str = "r") -> str:
    """A SQL predicate over a ``_record`` row aliased *alias*: true when the
    record's data is present (an internal type, or a variable with a save
    event). False for a record a delete or a clear kept as lineage only."""
    return (
        f"({alias}.type IN ({_internal_types_sql()}) OR EXISTS "
        f"(SELECT 1 FROM _record_save _has_data WHERE _has_data.record_id = {alias}.record_id))"
    )


def data_tables(duck, types) -> list[str]:
    """The tables a data delete of records of *types* removes rows from:
    each existing ``<Type>_data`` table plus the declared data tables
    (``TableDecl.cleared``: ``_record_save``). Callers pass exactly this to
    ``duck.allow_data_delete``, so the guard refuses any lineage table."""
    from scidb.provenance.graph import INTERNAL_RECORD_TYPES

    out = [
        f"{t}_data"
        for t in sorted(set(types))
        if t not in INTERNAL_RECORD_TYPES and duck.table_exists(f"{t}_data")
    ]
    return out + [t for t in cleared_tables() if duck.table_exists(t)]


def with_data(duck, record_ids, *, variables_only: bool = False) -> set:
    """The subset of *record_ids* whose data is present (see the module).
    ``variables_only`` leaves out the internal types (which have no data to
    delete): what a data delete can still remove."""
    from scidb.provenance.query import _chunked_in

    ids = sorted({str(r) for r in record_ids if r is not None})
    if not ids:
        return set()
    predicate = (
        "EXISTS (SELECT 1 FROM _record_save s WHERE s.record_id = r.record_id) "
        f"AND r.type NOT IN ({_internal_types_sql()})"
        if variables_only
        else has_data_sql("r")
    )
    return {
        rid
        for (rid,) in _chunked_in(
            duck,
            f"SELECT r.record_id FROM _record r WHERE r.record_id IN ({{ph}}) AND {predicate}",
            ids,
        )
    }


# ---------------------------------------------------------------------------
# The cleared marker (D8)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ClearMarker:
    seq: int
    tombstone_id: str
    #: Naive UTC, the clock ``_run_outcome.recorded_at`` and
    #: ``_run_summary.started_at`` use.
    cleared_at: datetime
    reason: str


def write_clear_marker(duck, tombstone_id: str, reason: str) -> ClearMarker:
    """Append the one "cleared" marker row of a clear. The caller holds the
    transaction."""
    at = datetime.now(timezone.utc).replace(tzinfo=None)
    (seq,) = duck.fetchone(
        f"INSERT INTO {CLEAR_TABLE} (tombstone_id, cleared_at, reason) "
        "VALUES (?, ?, ?) RETURNING seq",
        [tombstone_id, at, str(reason)],
    )
    Log.info(
        f"[deleted_records] cleared marker seq={seq} tombstone={tombstone_id} "
        f"at={at.isoformat()} (UTC) reason={reason!r}"
    )
    return ClearMarker(seq=int(seq), tombstone_id=tombstone_id, cleared_at=at, reason=str(reason))


def last_clear(duck) -> ClearMarker | None:
    """The newest cleared marker, or None (never cleared, or a database from
    before the marker table existed)."""
    if not duck.table_exists(CLEAR_TABLE):
        return None
    row = duck.fetchone(
        f"SELECT seq, tombstone_id, cleared_at, reason FROM {CLEAR_TABLE} "
        "ORDER BY seq DESC LIMIT 1"
    )
    if row is None:
        return None
    return ClearMarker(seq=int(row[0]), tombstone_id=row[1], cleared_at=row[2], reason=row[3])


def live_locations_sql(duck, alias: str = "_schema") -> str | None:
    """THE rule for "which locations exist" (plan D16; removed locations
    2026-12-08).

    A SQL predicate over a ``_schema`` row aliased *alias*::

        a record with data sits there
        OR (the database was never cleared AND the location was not removed)

    ``None`` when the database was never cleared and no location was ever
    removed: then every ``_schema`` row counts, exactly as before D16.

    A clear deletes every save event (``_record_save``), and only a save (or
    restoring a delete made after the clear) writes one, so "a record with
    data at the location" is "something was saved there after the latest
    clear". A location delete (``variant_delete`` target ``{"location": …}``)
    marks the ``_schema`` rows it matched in ``_location_removal``
    (:func:`write_location_removal`), so they stop counting even though
    nothing was cleared; saving there again (or undoing the delete) brings
    the location back. The ``_schema`` rows themselves stay (D1, D2): lineage
    still points at them. Consumers: ``DatabaseManager.distinct_schema_values``
    and ``distinct_schema_combinations``, which ``for_each(key=[])``,
    ``expectation``, the Data view and the GUI's level lists read.

    Known edge: data saved after the clear and then removed by a variant
    delete no longer marks its location (it is absent, D9). Likewise data
    saved at a removed location and later deleted again leaves it removed.
    """
    marker = last_clear(duck)
    removed = _any_location_removed(duck)
    if marker is None and not removed:
        return None
    has_data = (
        "EXISTS (SELECT 1 FROM _record _loc_r JOIN _record_save _loc_s "
        "ON _loc_s.record_id = _loc_r.record_id "
        f"WHERE _loc_r.schema_id = {alias}.schema_id)"
    )
    if marker is not None:
        return has_data
    return (
        f"({has_data} OR {alias}.schema_id NOT IN "
        f"(SELECT schema_id FROM {LOCATION_REMOVAL_TABLE}))"
    )


# ---------------------------------------------------------------------------
# Removed locations (Data popup "Delete <location> everywhere…", 2026-12-08)
# ---------------------------------------------------------------------------


def _any_location_removed(duck) -> bool:
    if not duck.table_exists(LOCATION_REMOVAL_TABLE):
        return False
    return duck.fetchone(f"SELECT 1 FROM {LOCATION_REMOVAL_TABLE} LIMIT 1") is not None


def write_location_removal(duck, tombstone_id: str, schema_ids) -> int:
    """Mark *schema_ids* as removed locations (the one writer of
    ``_location_removal``). The caller (``variant_delete``) holds the
    transaction of the delete that removed their data. Returns the rows
    written."""
    ids = sorted({int(s) for s in schema_ids if s is not None})
    if not ids:
        return 0
    at = datetime.now().isoformat(timespec="seconds")
    for start in range(0, len(ids), 500):
        chunk = ids[start : start + 500]
        duck.execute(
            f"INSERT INTO {LOCATION_REMOVAL_TABLE} (tombstone_id, schema_id, removed_at) VALUES "
            + ", ".join(["(?, ?, ?)"] * len(chunk)),
            [v for sid in chunk for v in (tombstone_id, sid, at)],
        )
    Log.info(
        f"[deleted_records] location removal: tombstone={tombstone_id} "
        f"{len(ids)} schema row(s) no longer count as locations "
        f"(schema_ids {ids[:10]}{' …' if len(ids) > 10 else ''})"
    )
    return len(ids)


def cleared_since(duck, local_iso: str) -> ClearMarker | None:
    """The newest cleared marker made after *local_iso* (a tombstone's
    ``deleted_at``: local-clock ISO text), or None."""
    marker = last_clear(duck)
    if marker is None:
        return None
    try:
        then = datetime.fromisoformat(str(local_iso))
    except ValueError:
        return marker
    if then.tzinfo is None:
        then = then.astimezone()
    then_utc = then.astimezone(timezone.utc).replace(tzinfo=None)
    return marker if marker.cleared_at > then_utc else None


# ---------------------------------------------------------------------------
# "Deleted on <date>" for lineage and history views (D9)
# ---------------------------------------------------------------------------


def _when(local_iso: str) -> str:
    return str(local_iso)[:16].replace("T", " ")


def deleted_on_batch(db: "DatabaseManager", record_ids) -> dict[str, str]:
    """``{record_id: "deleted on YYYY-MM-DD HH:MM (<reason>)"}`` for every
    record of *record_ids* that is kept as lineage but whose data is gone.
    The newest delete that applies explains it: a tombstone listing the
    record, or a clear (which applies to every record). A record whose data is
    gone with no delete on record (an import without the data section) reads
    ``"data not in this database"``. Records with data are absent."""
    from scidb.store.variant_delete import tombstones

    t0 = time.perf_counter()
    duck = db._duck
    ids = sorted({str(r) for r in record_ids if r is not None})
    if not ids:
        return {}
    from scidb.provenance.query import _chunked_in

    known = {rid for (rid,) in _chunked_in(duck, "SELECT record_id FROM _record WHERE record_id IN ({ph})", ids)}
    gone = known - with_data(duck, known)
    if not gone:
        return {}
    newest: dict[str, tuple[str, str]] = {}  # rid -> (deleted_at, label)
    for stone in tombstones(db):
        if stone.trash_state == "restored":
            continue  # undone: the data came back then
        applies_to_all = any(t.get("all") for t in stone.targets)
        hit = gone if applies_to_all else gone & set(stone.record_ids)
        label = f"deleted on {_when(stone.deleted_at)} ({'data cleared: ' if applies_to_all else ''}{stone.reason})"
        for rid in hit:
            if rid not in newest or stone.deleted_at > newest[rid][0]:
                newest[rid] = (stone.deleted_at, label)
    out = {rid: newest[rid][1] if rid in newest else "data not in this database" for rid in gone}
    Log.debug(
        f"[deleted_records] deleted_on_batch: {len(ids)} record(s), {len(gone)} kept "
        f"without data ({(time.perf_counter() - t0) * 1000:.1f} ms)"
    )
    return out
