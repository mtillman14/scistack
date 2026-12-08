"""THE owner of "this record is excluded" (``_record_exclusion``).

``db.exclude_variant`` / ``db.include_variant`` hide a record from every load,
``for_each`` and status count (named or not; a variant PIN is different, see
``scidb.store.variant_pins``). Until 2026-12-07 this was a flag on the
``_record`` row, toggled with ``UPDATE``. The database is append-only
(``.claude/plan-duckdb-owned-state.md`` D1, WP A5), so ``_record`` is now
write-once and the flag lives here:

* ``_record_exclusion__log`` gains a row per exclude, and a tombstone per
  re-include (``sciduckdb.append_log``). The history of who was excluded
  when stays in the log.
* The view ``_record_exclusion`` holds exactly the record ids excluded NOW.

Readers never restate the rule: they put :func:`excluded_sql` (or
:func:`not_excluded_sql`) into their SQL, so there is one spelling of
"excluded" (CLAUDE.md NOTE 4). A record with no row is included.
"""

from __future__ import annotations

from collections.abc import Iterable

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import RECORD_EXCLUSION

TABLE = RECORD_EXCLUSION.name


def excluded_sql(alias: str = "r") -> str:
    """A SQL boolean: the ``_record`` row aliased *alias* is excluded now.
    Never NULL."""
    return (
        f"EXISTS (SELECT 1 FROM {TABLE} AS _rx "
        f"WHERE _rx.record_id = {alias}.record_id)"
    )


def not_excluded_sql(alias: str = "r") -> str:
    """A SQL boolean: the ``_record`` row aliased *alias* is included."""
    return f"NOT {excluded_sql(alias)}"


def _rows(record_ids: Iterable[str]) -> list[dict]:
    return [{"record_id": str(rid)} for rid in dict.fromkeys(record_ids)]


def exclude(duck, record_ids: Iterable[str]) -> int:
    """Exclude *record_ids*. One appended row per id not already excluded;
    returns how many were appended."""
    rows = _rows(record_ids)
    appended = append_log.append(duck, RECORD_EXCLUSION.log, rows)
    Log.debug(
        f"[record_exclusion] exclude {len(rows)} record(s): {appended} appended, "
        f"{len(rows) - appended} already excluded"
    )
    return appended


def include(duck, record_ids: Iterable[str]) -> int:
    """Re-include *record_ids*. One tombstone per id that is excluded now;
    returns how many were appended."""
    rows = _rows(record_ids)
    appended = append_log.remove(duck, RECORD_EXCLUSION.log, rows)
    Log.debug(
        f"[record_exclusion] include {len(rows)} record(s): {appended} tombstone(s), "
        f"{len(rows) - appended} were not excluded"
    )
    return appended
