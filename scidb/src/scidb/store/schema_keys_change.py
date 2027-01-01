"""Change the schema keys of a dataset, linearly (GitHub issue #10;
``.claude/plan-change-schema-keys.md``, docs/claude/changing-schema-keys.md;
plan-duckdb-owned-state.md D12, WP A8).

Schema keys are the ``_schema`` columns, fixed when a database is created. A
change is allowed only when it **removes nothing** (the database is
append-only, D1):

* adding a key (existing rows read NULL = "does not name it");
* renaming a key no record or run stores the NAME of (``key_usage``); the
  values in key columns follow ``RENAME COLUMN`` (D15);
* deleting a key whose column is NULL in every schema-keyed table;
* moving / re-parenting any key (the order and the tree are data).

Every change takes ONE path (plan-schema-keys-one-path.md, D15): column
ALTERs in one transaction. Each keyed table's derived objects are dropped
first and re-created from their one owner under the new keys: its declared
indexes (``TableDecl.derived_sql``; :func:`_drop_indexes`,
:func:`_create_indexes`) and the variable views (:func:`_views_dropped`).
Anything
else is refused with :data:`EXPORT_IMPORT`: export the project and import it
into a new one with the new keys (``scidb.project.bundle.import_project``
takes ``schema_keys`` and ``key_map``).

Owners here: :func:`validate_schema_keys` (a valid key list),
:func:`propose_schema_keys` (the default proposal) and
:func:`change_schema_keys` (the change). Which tables are keyed comes from
``scidb.store.tables.schema_keyed_tables``.
"""

from __future__ import annotations

import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Sequence

from scidb.model.log import Log
from scifor.schema import SchemaTree, as_tree
from scidb.store import tables as table_registry
from scidb.store import key_orders, key_scope, schema_tree_store
from scidb.store.key_names import same_name

if TYPE_CHECKING:
    from pathlib import Path

    from scidb.store.database import DatabaseManager

RESERVED_KEYS = ("schema_id", "schema_level")


class SchemaKeysChangeRefused(ValueError):
    """A change that must not run, with the reason (shown as one line)."""


#: The way out when a change would remove something (D12). The GUI's refusal
#: can offer it: ``import_project(..., schema_keys=, key_map=)``.
EXPORT_IMPORT = (
    "This project already has history under its current keys. Export it and "
    "import it into a new project with the new keys."
)


@dataclass
class SchemaKeysChange:
    old_keys: list[str]
    new_keys: list[str]
    renames: dict[str, str]
    #: Old keys that no longer exist (not renamed), with their declarations dropped.
    deleted_keys: list[str] = field(default_factory=list)
    #: Keys added by this change (anywhere in the order).
    added_keys: list[str] = field(default_factory=list)
    #: The key ORDER changed (only the stored order rows; no table moves).
    reordered: bool = False
    #: Things the user may still have to update by hand (references to a
    #: deleted key, kept as written; ``scidb.project.key_rename``).
    leftovers: list[str] = field(default_factory=list)
    #: What renaming the references did, ``{place: changed, ..., "flagged": []}``
    #: (``scidb.project.key_rename.rename_key_references``).
    references: dict = field(default_factory=dict)


def validate_schema_keys(keys: Sequence[str]) -> list[str]:
    """The keys as a list, or ``ValueError`` naming the bad one: non-empty,
    unique, text, not ``schema_id``/``schema_level``, no ``__`` prefix."""
    keys = list(keys)
    if not keys:
        raise ValueError("A dataset needs at least one schema key")
    seen: set[str] = set()
    for key in keys:
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"Schema key {key!r} must be a non-empty name")
        if key in RESERVED_KEYS:
            raise ValueError(f"Schema key {key!r} is reserved")
        if key.startswith("__"):
            raise ValueError(f"Schema key {key!r} may not start with '__'")
        if '"' in key:
            raise ValueError(f"Schema key {key!r} may not contain a double quote")
        if key in seen:
            raise ValueError(f"Schema key {key!r} is listed twice")
        twin = next((other for other in seen if same_name(other, key)), None)
        if twin is not None:
            raise ValueError(
                f"Schema keys {twin!r} and {key!r} differ only by case: the database reads them as one name"
            )
        seen.add(key)
    return keys


def _refuse_taken_names(duck, old_keys: Sequence[str], new_keys: Sequence[str], root) -> None:
    """A new (added or renamed-to) schema key that a derived key or a
    Parameter already has is refused, naming the owner (``key_names.name_owners``)."""
    from scidb.store import key_names

    parameters = key_names.parameter_names_at(root)
    for key in new_keys:
        if key in old_keys:
            continue
        taken = [o for o in key_names.name_owners(duck, key, parameters=parameters) if o[0] != key_names.SCHEMA_KEY]
        if taken:
            raise ValueError(
                f"{key!r} is already {key_names.owner_text(taken)}. Rename that first: "
                "a name means one thing across schema keys, derived keys and parameters."
            )


def propose_schema_keys(
    path_input_keys: Sequence[Sequence[str]], data_columns: Sequence[str]
) -> list[dict]:
    """The default new keys: each PathInput's placeholder keys in template
    order (path nesting = coarse to fine), then each data column not already
    listed, in column order. Pure.

    Returns ``[{"key", "source"}]``, source ``"path_input"`` or ``"data_column"``.
    """
    proposed: list[dict] = []
    seen: set[str] = set()
    for keys in path_input_keys:
        for key in keys:
            if key not in seen:
                seen.add(key)
                proposed.append({"key": key, "source": "path_input"})
    for column in data_columns:
        if column not in seen:
            seen.add(column)
            proposed.append({"key": column, "source": "data_column"})
    return proposed


def _qi(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _plan_columns(old_keys, new_keys, renames) -> "tuple[list[tuple[str | None, str]], list[str]]":
    """``([(source old key or None, new key)], deleted old keys)``."""
    source_of = {new: old for old, new in renames.items()}
    mapping = []
    for new in new_keys:
        if new in source_of:
            mapping.append((source_of[new], new))
        elif new in old_keys and new not in renames:
            mapping.append((new, new))
        else:
            mapping.append((None, new))
    kept_old = {old for old, _ in mapping if old is not None}
    return mapping, [k for k in old_keys if k not in kept_old]


def change_schema_keys(
    db: "DatabaseManager",
    new_keys: "Sequence[str] | Sequence[Sequence[str]] | SchemaTree",
    *,
    renames: "dict[str, str] | None" = None,
    reason: str = "",
    root: "Path | str | None" = None,
    providers: Sequence = (),
) -> SchemaKeysChange:
    """Give the dataset *new_keys*, in one transaction, if that removes
    nothing (D12; module docstring).

    *new_keys* is a plain list (one branch), one list per branch, or a
    ``SchemaTree``; the stored parents (``_schema_key_parent``) are rewritten
    with the keys.

    *renames* is ``{old key: new key}`` for existing keys the user renamed.
    Refuses (:class:`SchemaKeysChangeRefused`) when the keys are invalid, and
    with :data:`EXPORT_IMPORT` when a renamed or deleted key's NAME is stored
    by a record or run (``key_usage``), or a deleted key's column holds a
    value in any keyed table (rule rows included): the change would remove
    something.

    One path, empty dataset or not (:func:`_change_in_place`): columns are
    added, renamed (values follow) or dropped (only all-NULL ones). Every
    row is kept (a new key reads NULL = every value); key types and
    expectations follow a rename by appended rows. Derived objects (indexes,
    variable views) are re-created under the new keys.

    Then every reference OUTSIDE the key tables follows a rename
    (``scidb.project.key_rename``): the project config and entities file at
    *root* (default ``scifor.project.root.project_root()``), and whatever each
    of *providers* (bundle sections: the GUI canvas, saved plots, saved
    stats) owns. References to a deleted key are kept and reported in
    ``leftovers``.

    **The database is closed afterwards**: the caller's in-memory keys are
    stale. Reopen through the normal open path with ``new_keys``.
    """
    started = time.perf_counter()
    old_keys = list(db.dataset_schema_keys)
    renames = {o: n for o, n in (renames or {}).items() if o != n}
    try:
        new_tree = as_tree(new_keys)
        new_keys = validate_schema_keys(new_tree.keys)
        for old, new in renames.items():
            if old not in old_keys:
                raise ValueError(f"Cannot rename {old!r}: it is not a current schema key")
            if new not in new_keys:
                raise ValueError(f"Renamed key {new!r} is not in the new keys")
        if len(set(renames.values())) != len(renames):
            raise ValueError("Two keys are renamed to the same name")
        for new in renames.values():
            if new in old_keys and new not in renames:
                raise ValueError(f"Cannot rename a key to {new!r}: it is an existing key")
        _refuse_taken_names(db._duck, old_keys, new_keys, root)
    except ValueError as exc:
        Log.warn(f"[schema_keys_change] refused: {exc}")
        raise SchemaKeysChangeRefused(str(exc)) from exc

    _, deleted = _plan_columns(old_keys, new_keys, renames)
    duck = db._duck
    result = SchemaKeysChange(old_keys, list(new_keys), renames, deleted_keys=deleted)
    Log.info(
        f"[schema_keys_change] {old_keys} -> {new_keys}"
        + (f", renames {renames}" if renames else "")
        + (f", deleted {deleted}" if deleted else "")
        + (f", reason: {reason}" if reason else "")
    )

    keyed = _keyed_tables(duck)
    _drop_indexes(duck, keyed)  # committed first: see _drop_indexes
    try:
        with duck.transaction("change_schema_keys"):
            _change_in_place(db, keyed, new_tree, renames, deleted, result, reason)
    except BaseException:
        _create_indexes(duck, keyed, old_keys, "restored after the change failed")
        raise
    return _finish(db, result, started, root, providers)


def _counts_text(counts: dict[str, int]) -> str:
    return ", ".join(f"{table}: {n} row(s)" for table, n in counts.items() if n)


def _ddl(duck, sql: str) -> None:
    """Run one allowed DDL statement, logged (each allowed change logs its DDL)."""
    Log.info(f"[schema_keys_change] DDL: {' '.join(sql.split())}")
    duck.execute(sql)


def _indexes_on(duck, table: str) -> list[str]:
    return [r[0] for r in duck.fetchall(
        "SELECT index_name FROM duckdb_indexes() WHERE schema_name = 'main' AND table_name = ?",
        [table],
    )]


def _keyed_tables(duck) -> list[str]:
    """The schema-keyed tables this database has (``schema_keyed_tables``)."""
    return [d.name for d in table_registry.schema_keyed_tables() if duck.table_exists(d.name)]


def _drop_indexes(duck, tables: Sequence[str]) -> list[str]:
    """Drop every index on the keyed *tables*, each in its own commit, BEFORE
    the change's transaction.

    RENAME / DROP COLUMN fail on an indexed table, and DuckDB 2.0.1 checks
    DROP COLUMN against the COMMITTED catalog: ``DROP INDEX`` then ``DROP
    COLUMN`` in one transaction still fails ("an index depends on it"). An
    index holds no rows, so dropping it removes nothing (D11), and the
    declaration re-creates it (:func:`_create_indexes`): on success under the
    new keys inside the change's transaction, on failure under the old keys."""
    t0 = time.perf_counter()
    dropped = []
    for table in tables:
        for index in _indexes_on(duck, table):
            _ddl(duck, f"DROP INDEX {_qi(index)}")
            dropped.append(index)
    Log.info(
        f"[schema_keys_change] dropped indexes {dropped} "
        f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
    )
    return dropped


def _create_indexes(duck, tables: Sequence[str], keys: Sequence[str], why: str) -> None:
    """Create the keyed *tables*' declared indexes (``TableDecl.derived_sql``,
    the one owner; a registry test checks no other index exists) under *keys*."""
    t0 = time.perf_counter()
    decls = {d.name: d for d in table_registry.schema_keyed_tables()}
    created = 0
    for table in tables:
        for statement in decls[table].derived_sql(list(keys)):
            _ddl(duck, statement)
            created += 1
    Log.info(
        f"[schema_keys_change] {why}: {created} index statement(s) under {list(keys)} "
        f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
    )


@contextmanager
def _views_dropped(duck, new_keys: Sequence[str]):
    """Inside the change's transaction: drop every variable view (it selects
    ``_schema``'s key columns, so it would break on a rename), then re-create
    each with ``variable_view_sql`` (its one owner) under *new_keys*. A view
    holds no rows (D11)."""
    from scidb.store.db_save import variable_view_sql

    t0 = time.perf_counter()
    views = []
    if duck.table_exists("_registered_types"):
        views = list(duck.fetchall("SELECT type_name, table_name FROM _registered_types"))
    for view, _ in views:
        duck.execute(f"DROP VIEW IF EXISTS {_qi(view)}")
    Log.info(
        f"[schema_keys_change] dropped {len(views)} variable view(s) {[v for v, _ in views]} "
        f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
    )
    yield
    t0 = time.perf_counter()
    for view, table in views:
        if duck.table_exists(table):
            duck.execute(variable_view_sql(duck, view, table, list(new_keys)))
    Log.info(
        f"[schema_keys_change] re-created {len(views)} variable view(s) "
        f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
    )


def _finish(db, result: SchemaKeysChange, started: float, root, providers) -> SchemaKeysChange:
    """After the transaction: rename the references outside the key tables
    (``scidb.project.key_rename``), report what still names a deleted key,
    and CLOSE the database (the caller's in-memory keys are stale).

    The references are renamed AFTER the key tables committed: a failure
    there leaves the keys changed and is reported, never undoes the change."""
    from scidb.project.key_rename import rename_key_references

    if root is None:
        from scifor.project.root import project_root

        root = project_root()
    try:
        result.references = rename_key_references(
            db, root, result.renames, result.deleted_keys, providers=providers
        )
    except Exception as exc:  # the keys are committed; say what was not renamed
        Log.warn(f"[schema_keys_change] renaming references failed: {exc!r}")
        result.references = {"error": str(exc), "dropped": [], "flagged": []}
        result.leftovers.append(
            f"The keys changed, but references to them could not all be renamed: {exc}"
        )
    for where, why in result.references.get("flagged", []):
        result.leftovers.append(f"{where}: {why}")
    for line in result.leftovers:
        Log.warn(f"[schema_keys_change] {line}")
    db.close()
    Log.info(
        f"[schema_keys_change] done in {(time.perf_counter() - started) * 1000:.0f} ms; "
        f"database closed, reopen with {result.new_keys}"
    )
    return result


def _rows_naming(duck, key: str, tables: Sequence[str]) -> dict[str, int]:
    """``{table: rows with a value under key}``, tables with none left out."""
    out = {}
    for table in tables:
        if not duck.table_exists(table):
            continue
        n = int(duck.fetchone(f"SELECT COUNT(*) FROM {_qi(table)} WHERE {_qi(key)} IS NOT NULL")[0])
        if n:
            out[table] = n
    return out


def _refuse_rows_naming(duck, keys: Sequence[str], tables: Sequence[str], what: str) -> None:
    """Refuse (naming the key, the tables and the counts) when a row of
    *tables* holds a value under one of *keys*, which would be *what*
    (``"deleted"``: the value would go)."""
    for key in keys:
        named = _rows_naming(duck, key, tables)
        if named:
            raise _refuse(
                f"{key!r} can't be {what}: rows name it ({_counts_text(named)}). "
                + EXPORT_IMPORT
            )


def _carry_declarations(duck, renames: dict, deleted: list, source: str) -> None:
    """Key types and expectations are keyed by name and append-only: a renamed
    key's newest row is appended under its new name, and the old name (renamed
    or deleted) gets a NULL row that ends its declaration."""
    from datetime import datetime, timezone

    # UTC, like schema_types and expectation: rows are ordered by this string.
    now = datetime.now(timezone.utc).isoformat()
    if duck.table_exists("_schema_key_type"):
        for old in list(renames) + list(deleted):
            row = duck.fetchone(
                "SELECT key_type FROM _schema_key_type WHERE key = ? "
                "ORDER BY declared_at DESC LIMIT 1", [old]
            )
            if row is None or row[0] is None:
                continue
            if old in renames:
                duck.execute(
                    "INSERT INTO _schema_key_type (key, key_type, declared_at, source) VALUES (?, ?, ?, ?)",
                    [renames[old], row[0], now, source],
                )
            duck.execute(
                "INSERT INTO _schema_key_type (key, key_type, declared_at, source) VALUES (?, NULL, ?, ?)",
                [old, now, source],
            )
    if duck.table_exists("_schema_key_role"):
        # Key roles (scidb.store.key_roles) are keyed by name too: a renamed
        # key keeps its role, a renamed or deleted old name goes back to crossed.
        for old in list(renames) + list(deleted):
            row = duck.fetchone(
                "SELECT role FROM _schema_key_role WHERE key = ? "
                "ORDER BY declared_at DESC LIMIT 1", [old]
            )
            if row is None or row[0] in (None, "crossed"):
                continue
            if old in renames:
                duck.execute(
                    "INSERT INTO _schema_key_role (key, role, declared_at, source) VALUES (?, ?, ?, ?)",
                    [renames[old], row[0], now, source],
                )
            duck.execute(
                "INSERT INTO _schema_key_role (key, role, declared_at, source) VALUES (?, 'crossed', ?, ?)",
                [old, now, source],
            )
    if duck.table_exists("_schema_key_expectation"):
        for old in list(renames) + list(deleted):
            row = duck.fetchone(
                "SELECT sharing, declared_values FROM _schema_key_expectation "
                "WHERE key = ? ORDER BY declared_at DESC LIMIT 1", [old]
            )
            if row is None or (row[0] is None and row[1] is None):
                continue
            if old in renames:
                duck.execute(
                    "INSERT INTO _schema_key_expectation (key, sharing, declared_values, declared_at, source) "
                    "VALUES (?, ?, ?, ?, ?)",
                    [renames[old], row[0], row[1], now, source],
                )
            duck.execute(
                "INSERT INTO _schema_key_expectation (key, sharing, declared_values, declared_at, source) "
                "VALUES (?, NULL, NULL, ?, ?)",
                [old, now, source],
            )


# ---------------------------------------------------------------------------
# The one path (plan-branched-schema-keys.md, stage extend_tree;
# plan-duckdb-owned-state.md D12, D15; plan-schema-keys-one-path.md)
# ---------------------------------------------------------------------------
#
# A record's key set is the truth; the tree and the key ORDER only pick
# defaults (docs/claude/branched-schema-keys.md, "Direction"). So, empty
# dataset or not:
#
# * a key no record or run stores the NAME of can be renamed; the values in
#   its columns follow RENAME COLUMN (D15);
# * a key can be deleted only when its column is NULL in every keyed table
#   (records, runs, history rows and rule rows all keep it): dropping an
#   all-NULL column removes nothing (D11), and nothing is ever deleted first;
# * any key, used or not, can be re-parented or moved, and a new key can go
#   anywhere: nothing a record says changes (2026-12-06; until then used keys
#   kept their parent and position, because under the old ancestor-padded
#   key sets a move made records "skip a level").
#
# Anything else is refused with EXPORT_IMPORT. A move writes the default
# order's rows (``scidb.store.key_orders``) and rewrites no table: column
# order means nothing since 2026-12-06 (stage D of plan-order-free-keys.md),
# and locations are looked up by key SET. Records and runs are counted by
# ``scidb.store.emptiness.key_usage``.


def _refuse(msg: str) -> "SchemaKeysChangeRefused":
    Log.warn(f"[schema_keys_change] refused: {msg}")
    return SchemaKeysChangeRefused(msg)


def _plan_in_place(old_tree: SchemaTree, new_tree: SchemaTree, renames: dict, deleted: list, usage: dict):
    """Validate a change (the one owner of the rules). Returns the added keys.
    Raises SchemaKeysChangeRefused naming the key and the reason.

    Only a used key's NAME is protected (renamed or deleted); its parent and
    position may change, and new keys may go anywhere."""
    old_keys = list(old_tree.keys)
    new_keys = list(new_tree.keys)
    added = [k for k in new_keys if k not in old_keys and k not in renames.values()]

    for key in sorted({*deleted, *renames}, key=old_keys.index):
        u = usage[key]
        if u.used:
            what = "deleted" if key in deleted else "renamed"
            raise _refuse(
                f"{key!r} is in use ({_used_by(u)}), so it can't be {what}. It can still be "
                "moved or given a new parent, and new keys can be added anywhere. "
                + EXPORT_IMPORT
            )
    return added


def _used_by(u) -> str:
    parts = []
    if u.records:
        parts.append(f"{u.records} record(s)")
    if u.run_levels:
        parts.append(f"{u.run_levels} run level(s)")
    return ", ".join(parts)


def _change_in_place(db, keyed: list, new_tree: SchemaTree, renames: dict, deleted: list, result, reason: str) -> None:
    """Rename keys no record or run names, delete all-NULL keys, move any
    key and add new ones, in the caller's transaction. No row is removed;
    a rename moves a column's values under the new name."""
    from scidb.provenance.save import rename_run_scope_keys
    from scidb.store.emptiness import key_usage

    duck = db._duck
    old_tree = db.schema_tree
    old_keys = list(old_tree.keys)
    new_keys = list(new_tree.keys)
    usage = key_usage(db)
    added = _plan_in_place(old_tree, new_tree, renames, deleted, usage)

    # A deleted key's column must be NULL everywhere (rule rows included).
    # A renamed key's values follow RENAME COLUMN, so rows don't block it (D15).
    _refuse_rows_naming(duck, deleted, keyed, "deleted")

    with _views_dropped(duck, new_keys):
        for table in keyed:
            t0 = time.perf_counter()
            for key in deleted:
                _ddl(duck, f"ALTER TABLE {_qi(table)} DROP COLUMN {_qi(key)}")  # all NULL (checked)
            for old, new in renames.items():
                _ddl(duck, f"ALTER TABLE {_qi(table)} RENAME COLUMN {_qi(old)} TO {_qi(new)}")
            for key in added:
                _ddl(duck, f"ALTER TABLE {_qi(table)} ADD COLUMN {_qi(key)} VARCHAR")
            Log.info(
                f"[schema_keys_change] {table}: dropped {deleted}, renamed {renames}, added {added} "
                f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
            )
        _create_indexes(duck, keyed, new_keys, "re-created indexes")

    # The order is data: a move rewrites only the order rows, no table.
    current_order = [renames.get(k, k) for k in old_keys if k not in deleted] + added
    reordered = current_order != new_keys
    key_orders.rename_keys(duck, renames)
    key_orders.write_default(duck, new_keys)
    key_scope.rename_keys(duck, renames)
    rename_run_scope_keys(duck, renames)
    key_scope.drop_keys(duck, new_keys)
    result.reordered = reordered

    _carry_declarations(duck, renames, deleted, reason or "change_schema_keys")
    schema_tree_store.write_tree(duck, new_tree)
    result.added_keys = added
    Log.info(
        f"[schema_keys_change] changed: {old_keys} -> {new_keys} "
        f"(added {added}, deleted {deleted}, renamed {renames}, reordered {reordered})"
    )


def extend_schema_keys(db: "DatabaseManager", paths, *, reason: str = "") -> SchemaKeysChange:
    """Add new keys (a branch, or a deeper level) to a dataset, whether or not
    it holds data. Everything that exists keeps its meaning: the old keys, their
    order and their parents must be unchanged and the new keys go after them,
    each under an existing key or another new one. Anything else is refused
    with the reason; use :func:`change_schema_keys` for renames, re-parenting
    and deletes of UNUSED keys.

    **The database is closed afterwards** (see :func:`change_schema_keys`).
    """
    new_tree = as_tree(paths)
    old_tree = db.schema_tree
    n = len(old_tree.keys)
    if new_tree.keys[:n] != old_tree.keys:
        raise _refuse(
            f"Extending keeps the existing keys {list(old_tree.keys)} in order and adds new "
            f"ones after them; got {list(new_tree.keys)}."
        )
    changed = [
        k for k in old_tree.keys if new_tree.parent_of[k] != old_tree.parent_of[k]
    ]
    if changed:
        raise _refuse(f"Extending can't change the parent of existing key(s) {changed}.")
    if len(new_tree.keys) == n:
        raise _refuse("No new keys to add.")
    return change_schema_keys(db, new_tree, reason=reason or "extend_schema_keys")
