"""THE owner of a KEY SCOPE: schema key values a group of steps runs within.

``{"task": ["ROM"]}`` stated on a scope (the GUI: one hypothesis tab) means
every step run from it reads and writes only at ``task = ROM``, and its
status counts only locations there. Optional: a scope with none behaves as
before. Plan: ``.claude/plan-tab-scope-and-conditional-keys.md`` stage 2.

Three things live here and nowhere else:

* **The store**, ``_key_scope`` (append-only): :func:`key_scope`,
  :func:`set_key_scope`. A key rename follows (:func:`rename_keys`); a deleted
  key leaves every scope (:func:`drop_keys`).
* **The rule**, :func:`matches`: a location is inside a scope when every
  scoped key it NAMES holds one of the scope's values. A location that leaves
  a scoped key out (a subject-level record under ``task = ROM``) is inside:
  the same broadcast rule a coarse input follows. :func:`sql_predicate` is
  the same rule for a query.
* **The scope a run is in**, :func:`within` / :func:`current`: ambient, like
  ``run_origin``. ``for_each`` reads it in one place
  (``foreach_prepare``) and gives each scoped key it iterates the scope's
  values, where it would otherwise ask the database. A value the database
  has never seen is legal: it exists after the first save, which is how a
  loader whose path names no task files its records under a new one.

Values are text, trimmed; they pass through ``for_each``'s own value
canonicalizer like values written in a call.
"""

from __future__ import annotations

import contextvars
import json
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import KEY_SCOPE

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

TABLE = KEY_SCOPE.name

Scope = dict[str, list[str]]


class KeyScopeRefused(ValueError):
    """A key scope was refused: the message names the reason."""


def _refused(msg: str) -> KeyScopeRefused:
    Log.warn(f"[scope] refused: {msg}")
    return KeyScopeRefused(msg)


def _duck_of(db) -> "SciDuck":
    if db is None:
        from scidb.store.database import get_database

        db = get_database()
    return getattr(db, "_duck", db)


def normalize(values: "Mapping[str, Any] | None") -> Scope:
    """``{key: [text, ...]}``: one value or several per key, trimmed, no
    repeats, a key with no value left out. Pure (no database)."""
    out: Scope = {}
    for key, raw in (values or {}).items():
        items = [raw] if isinstance(raw, (str, int, float)) else list(raw or [])
        texts = list(dict.fromkeys(str(v).strip() for v in items))
        texts = [t for t in texts if t]
        if texts:
            out[str(key)] = texts
    return out


def describe(values: "Mapping[str, Sequence[str]]") -> str:
    """``task = ROM; session = E01, E02`` (empty: ``no scope``)."""
    if not values:
        return "no scope"
    return "; ".join(f"{key} = {', '.join(map(str, vals))}" for key, vals in values.items())


# -- the store ---------------------------------------------------------------


def _rows(duck: "SciDuck", scope: "str | None" = None) -> list[tuple[str, str, str]]:
    if not duck.table_exists(TABLE):
        return []
    where, params = ("WHERE scope = ? ", [scope]) if scope is not None else ("", [])
    return duck.fetchall(f'SELECT scope, "key", "values" FROM {TABLE} {where}ORDER BY scope, "key"', params)


def key_scopes(db=None) -> dict[str, Scope]:
    """Every stored scope: ``{scope: {key: [values]}}``."""
    out: dict[str, Scope] = {}
    for scope, key, values in _rows(_duck_of(db)):
        out.setdefault(scope, {})[key] = list(json.loads(values))
    return out


def key_scope(scope: str, db=None) -> Scope:
    """The key values stated on *scope*; empty when it has none."""
    duck = _duck_of(db)
    keys = _schema_keys(duck)
    stored = {key: list(json.loads(values)) for _s, key, values in _rows(duck, str(scope))}
    # In the dataset's key order, so every reader lists them the same way.
    return {key: stored[key] for key in sorted(stored, key=lambda k: keys.index(k) if k in keys else len(keys))}


def _schema_keys(duck: "SciDuck") -> list[str]:
    from scidb.store.key_orders import stored_default

    return list(stored_default(duck) or [])


def set_key_scope(scope: str, values: "Mapping[str, Any] | None", db=None) -> Scope:
    """Make *scope*'s key values exactly *values* (``None`` / empty: no
    scope). Refused: a name that is not a schema key. Returns it as stored."""
    duck = _duck_of(db)
    scope = str(scope).strip()
    if not scope:
        raise _refused("A key scope belongs to a named scope (a tab).")
    wanted = normalize(values)
    keys = _schema_keys(duck)
    unknown = [k for k in wanted if k not in keys]
    if unknown:
        raise _refused(f"Not schema keys: {unknown} (schema keys: {keys}).")
    before = key_scope(scope, duck)
    with duck.transaction("set_key_scope"):
        gone = [{"scope": scope, "key": k} for k in before if k not in wanted]
        if gone:
            append_log.remove(duck, KEY_SCOPE.log, gone)
        if wanted:
            append_log.append(
                duck,
                KEY_SCOPE.log,
                [{"scope": scope, "key": k, "values": json.dumps(v)} for k, v in wanted.items()],
            )
    new = [f"{k} = {v}" for k, vals in wanted.items() for v in vals if v not in known_values(k, duck)]
    Log.info(
        f"[scope] {scope}: {describe(wanted)} (was: {describe(before)})"
        + (f"; not in the database yet: {new}" if new else "")
    )
    return key_scope(scope, duck)


def known_values(key: str, db=None) -> list[str]:
    """The values *key* holds in any stored location, as text."""
    duck = _duck_of(db)
    if key not in _schema_keys(duck):
        return []
    rows = duck.fetchall(f'SELECT DISTINCT CAST("{key}" AS VARCHAR) FROM _schema WHERE "{key}" IS NOT NULL')
    return sorted(r[0] for r in rows)


def rename_keys(duck: "SciDuck", renames: "Mapping[str, str]") -> None:
    """Follow key renames in every scope. The caller owns the transaction."""
    if not renames or not duck.table_exists(TABLE):
        return
    moved = [(scope, key, values) for scope, key, values in _rows(duck) if key in renames]
    if not moved:
        return
    append_log.remove(duck, KEY_SCOPE.log, [{"scope": s, "key": k} for s, k, _v in moved])
    append_log.append(
        duck, KEY_SCOPE.log, [{"scope": s, "key": renames[k], "values": v} for s, k, v in moved]
    )
    Log.info(f"[scope] renamed keys in {len(moved)} scope statement(s): {dict(renames)}")


def drop_keys(duck: "SciDuck", known: Sequence[str]) -> None:
    """Remove statements about keys that no longer exist. The caller owns the
    transaction."""
    if not duck.table_exists(TABLE):
        return
    gone = [(scope, key) for scope, key, _v in _rows(duck) if key not in set(known)]
    if gone:
        append_log.remove(duck, KEY_SCOPE.log, [{"scope": s, "key": k} for s, k in gone])
        Log.info(f"[scope] removed statements about deleted key(s): {gone}")


# -- the rule ----------------------------------------------------------------


def matches(location: "Mapping[str, Any]", values: "Mapping[str, Sequence[str]]") -> bool:
    """Is *location* inside the scope *values*? Every scoped key the location
    names holds one of the scope's values; a key it leaves out (or blank)
    does not exclude it."""
    for key, allowed in values.items():
        value = location.get(key)
        if value is None or value == "":
            continue
        if str(value) not in allowed:
            return False
    return True


def sql_predicate(values: "Mapping[str, Sequence[str]]", alias: str = "s") -> tuple[str, list]:
    """:func:`matches` as SQL over ``_schema`` aliased *alias*:
    ``(sql, params)``; ``("TRUE", [])`` for no scope."""
    parts: list[str] = []
    params: list = []
    for key, allowed in values.items():
        marks = ", ".join("?" for _ in allowed)
        parts.append(f'({alias}."{key}" IS NULL OR CAST({alias}."{key}" AS VARCHAR) IN ({marks}))')
        params.extend(allowed)
    return (" AND ".join(parts) or "TRUE"), params


def current_records_within(
    type_names: Sequence[str], values: "Mapping[str, Sequence[str]] | None" = None, db=None
) -> dict[str, set[str]]:
    """``{name: ids of its current records inside the scope}`` for each of *type_names*
    (*values* none: anywhere). "Current" is ``scidb_current_record()``'s rule:
    a cleared or excluded record is no data (docs/claude/live-vs-history.md).
    A record saved without a scoped key is inside every scope of it."""
    from scidb.provenance.query import CURRENT_RECORD_MACRO

    names = sorted({str(t) for t in type_names if t})
    found: dict[str, set[str]] = {n: set() for n in names}
    duck = _duck_of(db)
    if not names or not (duck.table_exists("_record") and duck.table_exists("_schema")):
        return found
    where, params = sql_predicate(normalize(values))
    rows = duck.fetchall(
        f"SELECT r.type, r.record_id FROM {CURRENT_RECORD_MACRO}(types := ?::VARCHAR[]) r "  # noqa: S608
        f"LEFT JOIN _schema s ON s.schema_id = r.schema_id WHERE r.is_current AND {where}",
        [names, *params],
    )
    for type_name, record_id in rows:
        found[type_name].add(record_id)
    return found


def live_key_sets(key: str, types: "Sequence[str] | None" = None, db=None) -> dict[str, list[frozenset]]:
    """``{value of *key*: [the distinct sets of keys its CURRENT records name]}``,
    of the variables *types* (None: every variable).

    Current records only. ``_schema`` keeps a location after its data is gone
    (the user's 2026-12-27 database: 26 6MWT locations at group / joint /
    movement, none with data), so it cannot say what a task uses."""
    from scidb.provenance.query import CURRENT_RECORD_MACRO
    from scidb.store.key_orders import stored_default

    duck = _duck_of(db)
    keys = stored_default(duck) or []
    if key not in keys or not (duck.table_exists("_record") and duck.table_exists("_schema")):
        return {}
    flags = ", ".join(f's."{k}" IS NOT NULL' for k in keys)
    rows = duck.fetchall(
        f'SELECT DISTINCT CAST(s."{key}" AS VARCHAR), {flags} '  # noqa: S608
        f"FROM {CURRENT_RECORD_MACRO}(types := ?::VARCHAR[]) r "
        f'JOIN _schema s ON s.schema_id = r.schema_id WHERE r.is_current AND s."{key}" IS NOT NULL',
        [None if types is None else sorted({str(t) for t in types})],
    )
    found: dict[str, list[frozenset]] = {}
    for value, *named in rows:
        found.setdefault(value, []).append(frozenset(k for k, n in zip(keys, named, strict=True) if n))
    return {v: sorted(sets, key=lambda s: (len(s), sorted(s))) for v, sets in sorted(found.items())}


def types_without_data(
    type_names: Sequence[str], values: "Mapping[str, Sequence[str]] | None" = None, db=None
) -> list[str]:
    """The names in *type_names* with nothing to read inside the scope
    (:func:`current_records_within`). A step reading one has nothing to run on there,
    so a run is refused before it starts rather than finishing with every
    place "no data" (2026-12-21: RawEMG within task=6MWT)."""
    missing = [n for n, found in current_records_within(type_names, values, db).items() if not found]
    Log.debug(f"[key_scope] types_without_data within {describe(normalize(values))}: {missing}")
    return missing


def with_scope(locations: Any = None, values: "Mapping[str, Sequence[str]] | None" = None) -> Any:
    """*locations* (a ``for_each`` / ``step_status`` ``locations=`` selection)
    narrowed to the scope *values* (default: the ambient one). No scope:
    *locations* unchanged.

    The scope is spelled as ``include`` prefixes of ``scifor.LocationFilter``,
    whose rule is the same as :func:`matches` (a key a combination does not
    name is ignored), so combos, loaded rows and status are narrowed by the
    one existing mechanism. Applying it twice changes nothing.
    """
    from itertools import product

    from scifor.locations import LocationFilter

    scope = current() if values is None else normalize(values)
    if not scope:
        return locations
    flt = LocationFilter.of(locations)
    scope_prefixes = [tuple(zip(scope, combo)) for combo in product(*scope.values())]
    merged: list[tuple] = []
    for own in flt.include or ((),):
        named = dict(own)
        for prefix in scope_prefixes:
            if any(key in named and str(named[key]) != str(value) for key, value in prefix):
                continue  # this selection is for another value of a scoped key
            merged.append(tuple(step for step in prefix if step[0] not in named) + tuple(own))
    if not merged:
        # The step's own selection lies wholly outside the scope. A prefix
        # that contradicts itself matches no location that names the key.
        key, vals = next(iter(scope.items()))
        merged = [((key, vals[0]), (key, f"{vals[0]}\x00outside the scope"))]
        Log.warn(
            f"[scope] the step's own location selection lies outside {describe(scope)}: "
            "nothing in it can run here"
        )
    return LocationFilter.build(include=merged, exclude_levels=dict(flt.exclude_levels))


# -- the scope a run is in -----------------------------------------------------

_current: contextvars.ContextVar[Scope] = contextvars.ContextVar("scidb_key_scope", default={})


def current() -> Scope:
    """The scope the calling code runs in (empty: none)."""
    return dict(_current.get())


@contextmanager
def within(values: "Mapping[str, Any] | None"):
    """Run the body inside the key scope *values*: every ``for_each`` in it
    gives each scoped key it iterates the scope's values."""
    scope = normalize(values)
    token = _current.set(scope)
    if scope:
        Log.info(f"[scope] running within {describe(scope)}")
    try:
        yield scope
    finally:
        _current.reset(token)


def set_ambient(values: "Mapping[str, Any] | str | None") -> Scope:
    """Set (or, with ``None`` / empty, clear) the scope for later runs on
    this thread: the cross-language entry point (MATLAB cannot use ``with``;
    a generated command sets it before its runs and clears it after).
    *values* may be the JSON text of the mapping."""
    if isinstance(values, (str, bytes)):
        values = json.loads(values) if values else None
    scope = normalize(values)
    _current.set(scope)
    Log.info(f"[scope] ambient scope: {describe(scope)}")
    return scope


def apply_to_iterables(metadata_iterables: dict, explicit: "set[str]") -> Scope:
    """Give each scoped key the run iterates the scope's values, in place of
    asking the database. Returns the keys it set (``{key: values}``).

    A key the call itself gives values keeps those of them the scope holds
    (the scope narrows, it never widens); none left is said in a WARN.
    A scoped key the step does not iterate is left to :func:`with_scope`,
    which narrows the rows the step reads.
    """
    scope = current()
    applied: Scope = {}
    for key, values in scope.items():
        if key not in metadata_iterables:
            Log.info(
                f"[scope] this step does not iterate {key!r}: the rows it reads are narrowed to "
                f"{key} = {', '.join(values)} instead"
            )
            continue
        if key in explicit:
            own = list(metadata_iterables[key])
            kept = [v for v in own if str(v) in values]
            metadata_iterables[key] = kept
            (Log.info if kept else Log.warn)(
                f"[scope] {key!r}: the call gives {own}; inside {key} = {', '.join(values)} that leaves {kept}"
                + ("" if kept else ": nothing to run")
            )
            applied[key] = [str(v) for v in kept]
            continue
        metadata_iterables[key] = list(values)
        applied[key] = list(values)
    if applied:
        Log.info(f"[scope] within {describe(applied)}: those keys take the scope's values, not the database's")
    return applied
