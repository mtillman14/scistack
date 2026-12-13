"""THE owner of a project's DERIVED KEYS (``_derived_key``).

A derived key is a key the data does not store but a reader can state once:
its levels are read off another key's levels, or off the column names of a
table-valued variable::

    Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
    MuscleSide  from column names: {LHAM: L,   RHAM: R,   LRF: L,  RRF: R}
    Cohort      from subject:      {s01: young, s02: young, s03: old}

``source`` is the key whose levels are mapped, or ``None`` for column names.
A column-name key belongs to no one variable: it applies to every variable
that has one of the columns it names.

Display and analysis only (plots, statistics). Nothing a record means and no
pipeline step's identity depends on a derived key; ``for_each`` does not
know them. The consumer that applies a definition to a table is
``scistackplot.reduce.derived_keys``; this module only stores them.

Rules (they live here and nowhere else):

* a name is not empty, is not a schema key, and is not its own source;
* a mapping names at least one level, and no level or derived level is empty;
* a source, when given, is any key name (a schema key, or a variable a plot
  groups by): it is not checked against the schema, because a plot may
  group by a recorded variable this module cannot see.

Storage is append-only (``.claude/plan-duckdb-owned-state.md`` D1):
``_derived_key__log`` holds one logical row per ``(key_name, level)``; the
view ``_derived_key`` shows the current rows.

Log lines start with ``[derived_keys]``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Mapping

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import DERIVED_KEY

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

TABLE = DERIVED_KEY.name


class DerivedKeyRefused(ValueError):
    """A derived key was refused: the message names the reason."""


def _duck_of(db) -> "SciDuck":
    """The SciDuck of *db* (a ``DatabaseManager``; the configured one when None)."""
    if db is None:
        from scidb.store.database import get_database

        db = get_database()
    return getattr(db, "_duck", db)


def _rows(duck: "SciDuck", name: "str | None" = None) -> "list[tuple[str, str | None, str, str]]":
    """``[(key_name, source, level, derived)]``, in the order written."""
    if not duck.table_exists(TABLE):
        return []
    where, params = ("WHERE key_name = ? ", [name]) if name is not None else ("", [])
    return duck.fetchall(
        f'SELECT key_name, source, "level", derived FROM {TABLE} {where}ORDER BY key_name, position',  # noqa: S608
        params,
    )


def derived_keys(db=None) -> "list[dict]":
    """Every stored derived key: ``[{name, source, levels}]`` by name.
    ``levels`` is ``{source level (or column name): derived level}`` in the
    order it was written; ``source`` is None for column names."""
    by_name: dict = {}
    for name, source, level, derived in _rows(_duck_of(db)):
        entry = by_name.setdefault(name, {"name": name, "source": source, "levels": {}})
        entry["levels"][level] = derived
    out = sorted(by_name.values(), key=lambda entry: entry["name"])
    Log.debug(f"[derived_keys] read {len(out)} key(s): {[e['name'] for e in out]}")
    return out


def derived_key(name: str, db=None) -> "dict | None":
    """The stored key *name*, or None."""
    for entry in derived_keys(db):
        if entry["name"] == name:
            return entry
    return None


def _schema_keys(duck: "SciDuck") -> list[str]:
    from scidb.store.key_orders import stored_default

    return stored_default(duck) or []


def set_derived_key(
    name: str,
    levels: "Mapping[str, str]",
    *,
    source: "str | None" = None,
    db=None,
) -> dict:
    """Store derived key *name*: *levels* maps each level of *source* (or
    each column name when *source* is None) to the derived level. Replaces
    the whole definition; returns it as stored."""
    duck = _duck_of(db)
    name = str(name).strip()
    source = str(source).strip() if source is not None else None
    if not name:
        raise _refused("A derived key needs a name.")
    if name in _schema_keys(duck):
        raise _refused(f"{name!r} is a schema key: a derived key needs a name of its own.")
    if source == "":
        raise _refused("A derived key's source is a key name, or nothing for column names.")
    if source == name:
        raise _refused(f"{name!r} cannot be derived from itself.")
    mapping = {str(level).strip(): str(derived).strip() for level, derived in dict(levels).items()}
    if not mapping:
        raise _refused(f"{name!r} needs at least one level.")
    empty = [level for level, derived in mapping.items() if not level or not derived]
    if empty:
        raise _refused(
            f"{name!r}: every level needs a derived level (leave a level out to give it none): {empty}."
        )
    wanted = [
        {"key_name": name, "source": source, "level": level, "derived": derived, "position": i}
        for i, (level, derived) in enumerate(mapping.items())
    ]
    gone = [
        {"key_name": name, "level": level}
        for _name, _source, level, _derived in _rows(duck, name)
        if level not in mapping
    ]
    with duck.transaction("set_derived_key"):
        appended = append_log.append(duck, DERIVED_KEY.log, wanted)
        removed = append_log.remove(duck, DERIVED_KEY.log, gone) if gone else 0
    Log.info(
        f"[derived_keys] set {name} from {source or 'column names'}: {len(mapping)} level(s) -> "
        f"{sorted(set(mapping.values()))} ({appended} row(s) appended, {removed} removed)"
    )
    return {"name": name, "source": source, "levels": mapping}


def delete_derived_key(name: str, db=None) -> int:
    """Delete derived key *name*; returns how many levels it had (0 when it
    was not stored)."""
    duck = _duck_of(db)
    rows = [{"key_name": name, "level": level} for _n, _s, level, _d in _rows(duck, name)]
    if not rows:
        Log.debug(f"[derived_keys] delete {name}: not stored")
        return 0
    with duck.transaction("delete_derived_key"):
        removed = append_log.remove(duck, DERIVED_KEY.log, rows)
    Log.info(f"[derived_keys] deleted {name}: {removed} level(s)")
    return removed


def _refused(msg: str) -> DerivedKeyRefused:
    Log.warn(f"[derived_keys] refused: {msg}")
    return DerivedKeyRefused(msg)
