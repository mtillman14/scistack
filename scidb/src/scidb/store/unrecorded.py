"""THE owner of "not recorded": a schema key that some records of a variable
name and others leave blank.

Plan: ``.claude/plan-planning-keys-ragged-unrecorded.md``. Doc:
``docs/claude/planning-keys.md``.

A NULL in a key column means "this record does not name this key"
(``schema-hierarchy-contiguity.md``). For one variable there are two cases:

* the key is blank in EVERY record: the variable does not have that key (the
  coarse-input rule, ``coarse-level-inputs.md``); nothing here applies;
* the key is blank in SOME records (P3 recorded no shoes value while P1 did):
  those records sit at the value **not recorded**, ``None`` in a combo or a
  location, rendered ``—``. It is iterated, matched (``scifor.keys``: a
  missing combo value selects the missing cells) and saved blank, never as
  text.

Before 2026-12-06 such records matched no iterated value and silently never
ran, and planned locations never listed them.

Only records whose data is present count (``deleted_records.has_data_sql``):
a deleted record keeps its lineage row, and on 2026-12-21 twenty deleted
``SegmentedXSENS`` records with no cycle still put 11 locations in the plan and
11 empty calls in every run.

Consumers: ``scidb.run.foreach_prepare`` (adds ``None`` to a key's values and
keeps the blank combos that exist), ``scidb.run.bindings.RecordPool``,
``scidb.provenance.status.planned_locations`` and
``scidb.provenance.inventory.strata_of``.
"""

from __future__ import annotations

import math
import time
from typing import TYPE_CHECKING, Any, Iterable

from scidb.model.log import Log

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

#: How a not-recorded value is shown (data view, CLI). Never stored.
UNRECORDED_TEXT = "—"


def is_unrecorded(value: Any) -> bool:
    """True for a blank key value: ``None``, NaN, ``pd.NA``/``NaT``."""
    if value is None:
        return True
    if isinstance(value, float):
        return math.isnan(value)
    try:
        return bool(value != value)  # NaN-like scalars (pd.NA raises; NaT is !=)
    except (TypeError, ValueError):
        return False


def location_text(value: Any) -> str:
    """THE spelling of one key value in a run's location tuples: ``""`` for
    not recorded (the same ``""`` a coarse input's unpopulated positions
    carry), ``str(value)`` otherwise."""
    return "" if is_unrecorded(value) else str(value)


def _quoted(names: Iterable[str]) -> str:
    return ", ".join("'" + str(n).replace("'", "''") + "'" for n in names)


def _type_filter(variables: Iterable[str] | None) -> str | None:
    """The ``WHERE`` condition on ``_record.type``: the given variables, or
    every variable (internal record types excluded) for ``None``. ``None``
    back when the given list is empty."""
    if variables is None:
        from scidb.store.emptiness import _internal_types_sql

        return f"r.type NOT IN ({_internal_types_sql()})"
    names = [v for v in dict.fromkeys(variables) if v]
    return f"r.type IN ({_quoted(names)})" if names else None


def _blank_and_named(
    db: "DatabaseManager", variables: Iterable[str] | None, keys: Iterable[str] | None
) -> dict[str, dict[str, tuple[int, int]]]:
    """``{variable: {key: (records leaving it blank, records naming it)}}``,
    keys in dataset order. Variables with no data are absent. One query."""
    order = list(db.dataset_schema_keys)
    wanted = order if keys is None else [k for k in order if k in set(keys)]
    duck = getattr(db, "_duck", None)
    where = _type_filter(variables)
    if where is None or not wanted or duck is None:
        return {}
    if not (duck.table_exists("_record") and duck.table_exists("_schema")):
        return {}
    from scidb.store.deleted_records import has_data_sql

    sums = ", ".join(
        f'SUM(CASE WHEN s."{k}" IS NULL THEN 1 ELSE 0 END), COUNT(s."{k}")' for k in wanted
    )
    from scidb.provenance.query import _shared_read

    sql = (
        f"SELECT r.type, {sums} FROM _record r JOIN _schema s ON r.schema_id = s.schema_id "
        f"WHERE {where} AND {has_data_sql('r')} GROUP BY r.type"
    )
    rows = _shared_read(duck, "partial_keys", sql, lambda: duck.fetchall(sql))
    return {
        row[0]: {
            k: (int(row[1 + 2 * i] or 0), int(row[2 + 2 * i] or 0)) for i, k in enumerate(wanted)
        }
        for row in rows
    }


def partial_keys(
    db: "DatabaseManager",
    variables: Iterable[str] | None,
    keys: Iterable[str] | None = None,
) -> dict[str, list[str]]:
    """``{variable: [keys]}``: for each variable, the schema keys (in dataset
    order) that some of its records name and some leave blank. Variables with
    no such key are left out. ``variables=None``: every variable. One query."""
    started = time.perf_counter()
    out: dict[str, list[str]] = {}
    for variable, counts in _blank_and_named(db, variables, keys).items():
        partial = [k for k, (blank, named) in counts.items() if blank and named]
        if partial:
            out[variable] = partial
    if out:
        Log.debug(
            f"[unrecorded] partial keys (blank in some records): {out} "
            f"({(time.perf_counter() - started) * 1000:.1f} ms)"
        )
    return out


def named_keys(
    db: "DatabaseManager", variables: Iterable[str], keys: Iterable[str]
) -> set[str]:
    """Those of *keys* that some record of *variables* names: a new record
    leaving one blank would be "not recorded" beside them."""
    return {
        k
        for counts in _blank_and_named(db, variables, keys).values()
        for k, (_blank, named) in counts.items()
        if named
    }


def blank_combinations(
    db: "DatabaseManager", variables: Iterable[str] | None, keys: list[str]
) -> set[tuple]:
    """The distinct combinations of *keys* (``None`` where blank) that the
    given variables' records sit at with at least one key NOT RECORDED.

    A record contributes only when every blank position is a key that is
    partial for its own variable (:func:`partial_keys`). A blank at a key the
    variable never names means the record is coarser there, not unrecorded,
    so it is not reported (a task-level variable never adds ``None`` rows).
    A record that names none of *keys* is not reported either.
    ``variables=None``: every variable.
    """
    duck = getattr(db, "_duck", None)
    if not keys or duck is None or not duck.table_exists("_record"):
        return set()
    partial = partial_keys(db, variables, keys)
    if not partial:
        return set()
    from scidb.store.deleted_records import has_data_sql

    cols = ", ".join(f's."{k}"' for k in keys)
    rows = duck.fetchall(
        f"SELECT DISTINCT r.type, {cols} FROM _record r JOIN _schema s ON r.schema_id = s.schema_id "
        f"WHERE r.type IN ({_quoted(partial)}) AND {has_data_sql('r')}"
    )
    out: set[tuple] = set()
    for row in rows:
        variable, values = row[0], row[1:]
        p = set(partial.get(variable, ()))
        blanks = [k for k, v in zip(keys, values) if v is None]
        if not blanks or len(blanks) == len(keys) or any(k not in p for k in blanks):
            continue
        out.add(tuple(None if v is None else str(v) for v in values))
    return out


def mixed_groups(
    db: "DatabaseManager",
    variables: Iterable[str] | None,
    keys: list[str],
    planning: list[str],
    *,
    limit: int = 3,
) -> list[str]:
    """Warnings, one sentence each: a planning group (an existing combination
    of *planning*; the whole dataset when there are none) where a variable's
    records leave a key blank AND name it. Usually the same trials saved twice
    (once without the key, once with: a correction) or new sessions that added
    a condition. Nothing changes what runs; this only says so. At most *limit*
    sentences, then a count of the rest."""
    duck = getattr(db, "_duck", None)
    if duck is None or not keys:
        return []
    partial = partial_keys(db, variables, [k for k in keys if k not in planning])
    if not partial:
        return []
    from scidb.store.deleted_records import has_data_sql

    group_cols = ", ".join(f's."{k}"' for k in planning)
    select_group = f"{group_cols}, " if planning else ""
    group_by = f"GROUP BY {group_cols}" if planning else ""
    out: list[str] = []
    for variable, pkeys in partial.items():
        for k in pkeys:
            rows = duck.fetchall(
                f"SELECT {select_group}SUM(CASE WHEN s.\"{k}\" IS NULL THEN 1 ELSE 0 END), "
                f"COUNT(s.\"{k}\") FROM _record r JOIN _schema s ON r.schema_id = s.schema_id "
                f"WHERE r.type = ? AND {has_data_sql('r')} {group_by}",
                [variable],
            )
            for row in rows:
                group, blank, named = row[: len(planning)], int(row[-2] or 0), int(row[-1] or 0)
                if not (blank and named):
                    continue
                where = ", ".join(f"{p}={v}" for p, v in zip(planning, group)) or "the dataset"
                out.append(
                    f"{variable} at {where}: {blank} record(s) have no {k} value and "
                    f"{named} do. If the earlier ones were one {k} value, re-save them "
                    f"with {k} or exclude them."
                )
    if len(out) > limit:
        out = out[:limit] + [f"... and {len(out) - limit} more group(s) mixing blank and named keys"]
    if out:
        Log.info(f"[unrecorded] mixed groups: {out}")
    return out
