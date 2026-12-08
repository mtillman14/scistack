"""THE owner of stored schema key ORDERS (``_schema_key_order``).

Since 2026-12-06 (``.claude/plan-order-free-keys.md`` stage D) the order of the
schema keys is data, not the physical column order of ``_schema``. After stages
A-C nothing a record means and no step's identity depends on it; it decides
display only (columns, sorting, location trees, nesting depth).

Several orders can be stored:

* ``"default"`` always exists. It is ``DatabaseManager.dataset_schema_keys``.
  Written by database creation, ``change_schema_keys`` and
  ``extend_schema_keys``, and filled from ``_schema``'s columns the first time a
  database without it opens.
* A **scoped** order (``scope`` = planning-key values, e.g. ``{"task": "10MWT"}``)
  is the order that planning group shows in: one preset per group.
* An unscoped non-default order is a named preset the user picks.

An order may list any subset of the keys; the keys it leaves out follow, in the
default order. Rules (known keys, no repeats, the default cannot be deleted)
live here and nowhere else.

Storage is append-only (``.claude/plan-duckdb-owned-state.md`` D1, WP A5):
``_schema_key_order__log`` holds one logical row per ``(order_name,
position)``; the view ``_schema_key_order`` shows the current rows. Every
write goes through :func:`_write_order` / :func:`_remove_order`, which append
only the positions whose key or scope changed and a tombstone per position
that is gone.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Mapping, Sequence

from sciduckdb import append_log

from scidb.model.log import Log
from scidb.store.tables import SCHEMA_KEY_ORDER

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

TABLE = SCHEMA_KEY_ORDER.name
DEFAULT = "default"
#: The default order's keys; also read by ``sciduck.schema_keys_from_db`` on a
#: bare connection.
DEFAULT_ORDER_SQL = f'SELECT "key" FROM {TABLE} WHERE order_name = \'{DEFAULT}\' ORDER BY position'


class KeyOrderRefused(ValueError):
    """A stored key order was refused: the message names the reason."""


def _scope_text(scope: "Mapping[str, Any] | None") -> "str | None":
    if not scope:
        return None
    return json.dumps({str(k): str(v) for k, v in sorted(scope.items())}, sort_keys=True)


def _rows(duck: "SciDuck") -> "list[tuple[str, str | None, int, str]]":
    if not duck.table_exists(TABLE):
        return []
    return duck.fetchall(
        f'SELECT order_name, scope, position, "key" FROM {TABLE} ORDER BY order_name, position'
    )


def stored_default(duck: "SciDuck") -> "list[str] | None":
    """The stored default order, or None when nothing is stored yet."""
    if not duck.table_exists(TABLE):
        return None
    keys = [r[0] for r in duck.fetchall(DEFAULT_ORDER_SQL)]
    return keys or None


def _order_rows(duck: "SciDuck", name: str) -> "list[tuple[int, str, str | None]]":
    """``[(position, key, scope)]`` of order *name*, by position."""
    return duck.fetchall(
        f'SELECT position, "key", scope FROM {TABLE} WHERE order_name = ? ORDER BY position',
        [name],
    )


def _write_order(duck: "SciDuck", name: str, scope: "str | None", keys: Sequence[str]) -> None:
    """Make order *name* exactly *keys* (positions 0..n-1) with *scope*.
    Appends only the positions whose key or scope changed (``append_log``
    skips an unchanged row) and a tombstone per position past the end."""
    keys = list(keys)
    extra = [
        {"order_name": name, "position": pos}
        for pos, _key, _scope in _order_rows(duck, name)
        if pos >= len(keys)
    ]
    appended = append_log.append(
        duck,
        SCHEMA_KEY_ORDER.log,
        [{"order_name": name, "scope": scope, "position": i, "key": k} for i, k in enumerate(keys)],
    )
    removed = append_log.remove(duck, SCHEMA_KEY_ORDER.log, extra) if extra else 0
    Log.debug(
        f"[key_orders] wrote {name} scope={scope} keys={keys}: {appended} position(s) "
        f"appended, {len(keys) - appended} unchanged, {removed} removed"
    )


def _remove_order(duck: "SciDuck", name: str) -> int:
    """Tombstone every position of order *name*; returns how many."""
    rows = [{"order_name": name, "position": pos} for pos, _k, _s in _order_rows(duck, name)]
    removed = append_log.remove(duck, SCHEMA_KEY_ORDER.log, rows) if rows else 0
    Log.debug(f"[key_orders] removed {name}: {removed} position(s) tombstoned")
    return removed


def write_default(duck: "SciDuck", keys: Sequence[str]) -> None:
    """Replace the default order. The caller owns the transaction. Used by
    creation, ``change_schema_keys`` and ``extend_schema_keys``; scoped and
    named orders keep only the keys that still exist."""
    keys = list(keys)
    if not duck.table_exists(TABLE):
        Log.debug("[key_orders] no order table (read-only or old open): default not written")
        return
    _write_order(duck, DEFAULT, None, keys)
    placeholders = ", ".join("?" for _ in keys) or "NULL"
    gone = duck.fetchall(
        f'SELECT DISTINCT order_name FROM {TABLE} WHERE order_name <> ? AND "key" NOT IN ({placeholders})',  # noqa: S608
        [DEFAULT, *keys],
    )
    # A scoped order whose scope names a key that is gone can never match.
    for name, scope in duck.fetchall(
        f"SELECT DISTINCT order_name, scope FROM {TABLE} WHERE scope IS NOT NULL"
    ):
        if any(k not in keys for k in json.loads(scope)):
            _remove_order(duck, name)
            Log.info(f"[key_orders] {name}: its scope names a deleted key; removed")
    _renumber(duck, keys)
    Log.info(
        f"[key_orders] default order: {keys}"
        + (f" (dropped deleted keys from {[g[0] for g in gone]})" if gone else "")
    )


def _renumber(duck: "SciDuck", known: Sequence[str]) -> None:
    """Drop keys not in *known* from every other order and close the gaps
    (positions stay 0..n-1). Only positions whose key changed are appended."""
    known_set = set(known)
    for (name,) in duck.fetchall(
        f"SELECT DISTINCT order_name FROM {TABLE} WHERE order_name <> ?", [DEFAULT]
    ):
        rows = _order_rows(duck, name)
        kept = [key for _pos, key, _scope in rows if key in known_set]
        if [r[0] for r in rows] == list(range(len(rows))) and len(kept) == len(rows):
            continue
        _write_order(duck, name, rows[0][2] if rows else None, kept)


def rename_keys(duck: "SciDuck", renames: "Mapping[str, str]") -> None:
    """Follow key renames in every stored order and scope. The caller owns
    the transaction; ``write_default`` then writes the new default."""
    if not renames or not duck.table_exists(TABLE):
        return
    for (name,) in duck.fetchall(f"SELECT DISTINCT order_name FROM {TABLE}"):
        rows = _order_rows(duck, name)
        scope = rows[0][2] if rows else None
        if scope is not None:
            values = json.loads(scope)
            if any(k in renames for k in values):
                scope = _scope_text({renames.get(k, k): v for k, v in values.items()})
        _write_order(duck, name, scope, [renames.get(key, key) for _p, key, _s in rows])
    Log.info(f"[key_orders] renamed keys in stored orders: {dict(renames)}")


def complete(order: Sequence[str], default: Sequence[str]) -> list[str]:
    """*order*'s keys first, then the default's other keys in default order."""
    listed = [k for k in order if k in default]
    return listed + [k for k in default if k not in listed]


def _duck_of(db) -> "SciDuck":
    """The SciDuck of *db* (a ``DatabaseManager``; the configured one when None)."""
    if db is None:
        from scidb.store.database import get_database

        db = get_database()
    return getattr(db, "_duck", db)


def key_orders(db=None) -> "list[dict]":
    """Every stored order: ``[{name, scope, keys}]``, the default first.
    *keys* are as stored (an order may list a subset)."""
    duck = _duck_of(db)
    by_name: dict = {}
    for name, scope, _pos, key in _rows(duck):
        entry = by_name.setdefault(
            name, {"name": name, "scope": json.loads(scope) if scope else None, "keys": []}
        )
        entry["keys"].append(key)
    return sorted(by_name.values(), key=lambda e: (e["name"] != DEFAULT, e["name"]))


def key_order(name: str = DEFAULT, db=None) -> list[str]:
    """The named order, completed with the default's other keys."""
    duck = _duck_of(db)
    default = stored_default(duck) or []
    if name == DEFAULT:
        return list(default)
    for entry in key_orders(duck):
        if entry["name"] == name:
            return complete(entry["keys"], default)
    raise KeyOrderRefused(f"No key order named {name!r}.")


def _order_for(location: "Mapping[str, Any]", orders: "list[dict]", default: list) -> list[str]:
    best: "tuple[int, list[str]] | None" = None
    for entry in orders:
        scope = entry["scope"]
        if not scope:
            continue
        if all(k in location and str(location[k]) == str(v) for k, v in scope.items()):
            if best is None or len(scope) > best[0]:
                best = (len(scope), entry["keys"])
    return complete(best[1], default) if best else list(default)


def key_order_for(location: "Mapping[str, Any]", db=None) -> list[str]:
    """The order a location shows in: the scoped order whose every scope value
    matches *location* (the most specific one wins), else the default. THE
    matching rule; :func:`key_orders_for` applies it to many locations."""
    return key_orders_for([location], db)[0]


def key_orders_for(locations: "Sequence[Mapping[str, Any]]", db=None) -> "list[list[str]]":
    """:func:`key_order_for` for each of *locations*, reading the orders once."""
    duck = _duck_of(db)
    default = stored_default(duck) or []
    orders = key_orders(duck)
    out = [_order_for(loc, orders, default) for loc in locations]
    scoped = sum(1 for o in out if o != default)
    Log.debug(f"[key_orders] {len(out)} location(s): {scoped} in a scoped order, the rest default")
    return out


def set_key_order(
    name: str,
    keys: Sequence[str],
    *,
    scope: "Mapping[str, Any] | None" = None,
    db=None,
) -> list[str]:
    """Store a named order, or with *scope* (planning-key values, e.g.
    ``{"task": "10MWT"}``) the order that group shows in. It may list a subset
    of the keys; the rest follow in the default order. Returns it completed.

    The default order is the dataset's key list and is changed through
    ``change_schema_keys``, never here."""
    duck = _duck_of(db)
    name = str(name).strip()
    if not name:
        raise _refused("A key order needs a name.")
    if name == DEFAULT:
        raise _refused(
            "The default order is the dataset's key list: change it with "
            "change_schema_keys (or the Schema Keys dialog)."
        )
    default = stored_default(duck) or []
    keys = [str(k) for k in keys]
    unknown = [k for k in keys if k not in default]
    if unknown:
        raise _refused(f"Not schema keys: {unknown} (schema keys: {default}).")
    if len(set(keys)) != len(keys):
        raise _refused(f"A key is listed twice in {keys}.")
    if not keys:
        raise _refused("A key order needs at least one key.")
    if scope:
        bad = [k for k in scope if k not in default]
        if bad:
            raise _refused(f"The scope names keys that are not schema keys: {bad}.")
    with duck.transaction("set_key_order"):
        _write_order(duck, name, _scope_text(scope), keys)
    Log.info(f"[key_orders] set {name} scope={_scope_text(scope)}: {keys}")
    return complete(keys, default)


def delete_key_order(name: str, db=None) -> None:
    """Delete a stored order. The default cannot be deleted."""
    duck = _duck_of(db)
    if name == DEFAULT:
        raise _refused("The default order cannot be deleted.")
    with duck.transaction("delete_key_order"):
        _remove_order(duck, name)
    Log.info(f"[key_orders] deleted {name}")


def _refused(msg: str) -> KeyOrderRefused:
    Log.warn(f"[key_orders] refused: {msg}")
    return KeyOrderRefused(msg)
