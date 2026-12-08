"""THE owner of the stored schema key tree (``_schema_key_parent``).

``scidb.store.key_orders`` owns key ORDER; this table owns each key's PARENT.
The tree itself, and every rule about it, is ``scifor.schema.SchemaTree``;
this module only stores it and reconciles a declared tree with the stored one.
See docs/claude/branched-schema-keys.md.

* A new database gets the declared tree (and default order) written when it
  is created.
* A database that has no rows yet (created before trees, or with the table
  just added) is given the declared tree on its first writable open: a plain
  list is a linear tree, which is what it always meant.
* Since 2026-12-06 (plan-order-free-keys.md stage D) opening with the same
  key SET in another order or with other parents is accepted: the STORED
  order and tree are the dataset's, and the difference is logged at INFO. A
  different key set is refused by ``SciDuck`` (``SchemaKeysMismatchError``).
* Written ONLY by creation, ``change_schema_keys`` and ``extend_schema_keys``.

**Stored, not derived** (``.claude/plan-duckdb-owned-state.md`` WP A5). The
parents are a declaration: a record may name any set of keys (the tree is a
default, never a firewall), so no data implies them, and the order
(``key_orders``) holds no parent. So the tree is stored, append-only (D1):
``_schema_key_parent__log`` has one logical row per key, :func:`write_tree`
appends only the keys whose parent changed and a tombstone per key that left
the tree, and the view ``_schema_key_parent`` shows the current tree.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from scifor.schema import SchemaTree
from sciduckdb import connect_file

from sciduckdb import append_log

from scidb.model.exceptions import SchemaKeysMismatchError
from scidb.model.log import Log
from scidb.store import key_orders
from scidb.store.tables import SCHEMA_KEY_PARENT

if TYPE_CHECKING:
    from scidb.store.sciduck import SciDuck

TABLE = SCHEMA_KEY_PARENT.name


def read_parents(duck: "SciDuck") -> "dict[str, str | None] | None":
    """``{key: parent}`` as stored, or None when nothing is stored yet."""
    if not duck.table_exists(TABLE):
        return None
    rows = duck.fetchall(f'SELECT "key", parent FROM {TABLE}')
    return {k: p for k, p in rows} if rows else None


def write_tree(duck: "SciDuck", tree: SchemaTree) -> None:
    """Make the stored parents *tree*'s. The caller owns the transaction.
    Appends only the keys whose parent changed, and a tombstone per stored
    key not in *tree*."""
    rows = [
        {"key": key, "parent": parent}
        for key, parent in zip(tree.keys, tree.parents, strict=True)
    ]
    appended = append_log.append(duck, SCHEMA_KEY_PARENT.log, rows)
    gone = [
        {"key": key}
        for (key,) in duck.fetchall(f'SELECT "key" FROM {TABLE}')
        if key not in set(tree.keys)
    ]
    removed = append_log.remove(duck, SCHEMA_KEY_PARENT.log, gone) if gone else 0
    Log.info(
        f"[schema_tree] stored: {tree.describe()} ({appended} key(s) changed, "
        f"{removed} removed, {len(rows) - appended} unchanged)"
    )


def reconcile(duck: "SciDuck", tree: SchemaTree, *, db_path=None) -> SchemaTree:
    """The dataset's tree: the stored order and parents, *tree*'s where
    nothing is stored yet (then written, on a writable open). Sets
    ``duck.dataset_schema`` to the order. The caller has already checked
    that *tree* names the same key SET as the database."""
    writable = not duck.read_only
    order = key_orders.stored_default(duck)
    if order is None or sorted(order) != sorted(tree.keys):
        if order is not None:
            Log.warn(f"[schema_tree] stored order {order} names other keys; using {list(tree.keys)}")
        order = list(tree.keys)
        if writable and duck.table_exists(key_orders.TABLE):
            key_orders.write_default(duck, order)
    stored = read_parents(duck)
    if stored is None or set(stored) != set(tree.keys):
        parents = tree.parent_of
        if writable and duck.table_exists(TABLE):
            write_tree(duck, tree)
    else:
        parents = stored
    try:
        effective = SchemaTree.from_parents(order, parents)
    except ValueError as exc:
        Log.warn(f"[schema_tree] stored order {order} and parents {parents} disagree on {db_path}: {exc}")
        raise SchemaKeysMismatchError(
            list(tree.keys), order, db_path,
            passed_parents=tree.parent_of, existing_parents=parents,
        ) from exc
    if effective != tree:
        Log.info(
            f"[schema_tree] {db_path}: opened with {tree.describe()}; "
            f"the database's is {effective.describe()} (the stored one is used)"
        )
    duck.dataset_schema = list(effective.keys)
    return effective


def tree_from_db(db_path: "str | Path") -> SchemaTree:
    """The tree stored in an existing database (read-only), keys in the
    stored default order (``schema_keys_from_db``). A database with no stored parents is a
    linear tree. Replaces "read the key list" wherever a tool opens a
    database without knowing its keys in advance."""
    from scidb.store.sciduck import schema_keys_from_db

    keys = schema_keys_from_db(db_path)
    con = connect_file(db_path, read_only=True)
    try:
        has = con.execute(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [TABLE]
        ).fetchone()[0]
        rows = con.execute(f'SELECT "key", parent FROM {TABLE}').fetchall() if has else []
    finally:
        con.close()
    if not rows:
        return SchemaTree.linear(keys)
    return SchemaTree.from_parents(keys, {k: p for k, p in rows})
