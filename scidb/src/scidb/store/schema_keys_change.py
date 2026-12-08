"""Change the schema keys of a dataset, linearly (GitHub issue #10;
``.claude/plan-change-schema-keys.md``, docs/claude/changing-schema-keys.md;
plan-duckdb-owned-state.md D12, WP A8).

Schema keys are the ``_schema`` columns, fixed when a database is created. A
change is allowed only when it **removes nothing** (the database is
append-only, D1):

* adding a key (existing rows read NULL = "does not name it");
* renaming a key that no row names (rule rows follow the rename);
* deleting a key whose column is NULL in every schema-keyed table;
* moving / re-parenting any key (the order and the tree are data).

While the history tables (``_schema``, ``_run_outcome``) are empty the keyed
tables are rebuilt for the new keys instead (:func:`_rebuild`). Anything else
is refused with :data:`EXPORT_IMPORT`: export the project and import it into a
new one with the new keys (``scidb.project.bundle.import_project`` takes
``schema_keys`` and ``key_map``).

Owners here: :func:`validate_schema_keys` (a valid key list),
:func:`propose_schema_keys` (the default proposal) and
:func:`change_schema_keys` (the change). Which tables are keyed comes from
``scidb.store.tables.schema_keyed_tables``.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Sequence

from scidb.model.log import Log
from scifor.schema import SchemaTree, as_tree
from scidb.store import tables as table_registry
from scidb.store import key_orders, schema_tree_store
from sciduckdb.append_log import SEQUENCE as APPEND_SEQ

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
    #: ``{table: rows carried into the new shape}`` (intent tables).
    rows_carried: dict[str, int] = field(default_factory=dict)
    #: Old keys that no longer exist (not renamed), with their declarations dropped.
    deleted_keys: list[str] = field(default_factory=list)
    #: Keys added by this change (anywhere in the order).
    added_keys: list[str] = field(default_factory=list)
    #: The key ORDER changed in a dataset that holds data: the keyed tables
    #: were rebuilt in the new column order.
    reordered: bool = False
    #: The keyed tables were rebuilt for the new keys (history was empty).
    rebuilt: bool = False
    #: ``{rule table: the old table it was copied from}`` (a rebuild never
    #: drops a table that holds rows; the old one is kept under this name).
    kept_as: dict[str, str] = field(default_factory=dict)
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
        seen.add(key)
    return keys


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


def _ql(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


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
    with :data:`EXPORT_IMPORT` when a renamed key is named by a record, a run
    or a history row, or a deleted key's column holds a value in any keyed
    table (rule rows included): the change would remove something.

    While ``_schema`` and ``_run_outcome`` are empty the keyed tables are
    rebuilt (:func:`_rebuild`); otherwise columns are added, renamed or
    dropped (only all-NULL ones) in place (:func:`_change_in_place`). Rule
    tables (exclusions, expectation marks) keep their rows either way (a new
    key reads NULL = every value); key types and expectations follow a rename
    by appended rows. Every variable view is re-created.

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
    except ValueError as exc:
        Log.warn(f"[schema_keys_change] refused: {exc}")
        raise SchemaKeysChangeRefused(str(exc)) from exc

    mapping, deleted = _plan_columns(old_keys, new_keys, renames)
    duck = db._duck
    result = SchemaKeysChange(old_keys, list(new_keys), renames, deleted_keys=deleted)
    Log.info(
        f"[schema_keys_change] {old_keys} -> {new_keys}"
        + (f", renames {renames}" if renames else "")
        + (f", deleted {deleted}" if deleted else "")
        + (f", reason: {reason}" if reason else "")
    )

    history = _history_rows(duck)
    if any(history.values()):
        # History exists: change columns in place, refusing whatever would
        # remove something. (Empty history takes the rebuild below.)
        Log.info(f"[schema_keys_change] in place: history {_counts_text(history)}")
        with duck.transaction("change_schema_keys"):
            _change_in_place(db, new_tree, renames, deleted, result, reason)
        return _finish(db, result, started, root, providers)

    with duck.transaction("change_schema_keys"):
        # Re-checked inside the transaction: the popup's answer can be stale.
        history = _history_rows(duck)
        if any(history.values()):
            raise _refuse(
                "This dataset gained history while the change was being prepared "
                f"({_counts_text(history)}), so nothing was changed. Try again."
            )
        _rebuild(db, new_tree, list(new_keys), mapping, renames, deleted, result, reason)

    return _finish(db, result, started, root, providers)


def _history_rows(duck) -> dict[str, int]:
    """``{history table: rows}`` for the keyed tables that are not rules
    (``_schema``, ``_run_outcome``). A missing table counts as empty."""
    out = {}
    for decl in table_registry.schema_keyed_tables():
        if decl.bundle == table_registry.BUNDLE_INTENT or not duck.table_exists(decl.name):
            continue
        out[decl.name] = int(duck.fetchone(f"SELECT COUNT(*) FROM {_qi(decl.name)}")[0])
    return out


def _counts_text(counts: dict[str, int]) -> str:
    return ", ".join(f"{table}: {n} row(s)" for table, n in counts.items() if n)


def _ddl(duck, sql: str) -> None:
    """Run one allowed DDL statement, logged (each allowed change logs its DDL)."""
    Log.info(f"[schema_keys_change] DDL: {' '.join(sql.split())}")
    duck.execute(sql)


def _rebuild(db, new_tree: SchemaTree, new_keys: list, mapping, renames: dict, deleted: list,
             result: SchemaKeysChange, reason: str) -> None:
    """Rebuild every keyed table for *new_keys*, in the caller's transaction.
    Only while ``_schema`` and ``_run_outcome`` are empty (the caller checked),
    so dropping them deletes nothing.

    A rule table that holds rows is never dropped: it is renamed aside (kept,
    ``result.kept_as``), the new-shape table is created under the old name,
    and the rows are copied into it. An empty rule table is dropped and
    re-created. ``_record`` is never changed: a record with a location refuses."""
    from scidb.store.db_save import variable_view_sql

    duck = db._duck
    if duck.table_exists("_record"):
        located = int(duck.fetchone("SELECT COUNT(*) FROM _record WHERE schema_id IS NOT NULL")[0])
        if located:
            raise _refuse(
                f"_record has {located} record(s) with a location, but _schema is empty. "
                + EXPORT_IMPORT
            )
    intent = [d for d in table_registry.schema_keyed_tables() if d.bundle == table_registry.BUNDLE_INTENT]
    history = [d for d in table_registry.schema_keyed_tables() if d.bundle != table_registry.BUNDLE_INTENT]
    old_keys = [old for old, _ in mapping if old is not None] + list(deleted)

    # Refuse before changing anything: rule rows under a deleted key.
    _refuse_rows_naming(duck, deleted, [d.name for d in intent], "deleted")

    # Views reference _schema's columns: drop, rebuild after.
    views = []
    if duck.table_exists("_registered_types"):
        views = list(duck.fetchall("SELECT type_name, table_name FROM _registered_types"))
    for view, _ in views:
        duck.execute(f"DROP VIEW IF EXISTS {_qi(view)}")

    for decl in intent:
        if not duck.table_exists(decl.name):
            continue
        t0 = time.perf_counter()
        rows = int(duck.fetchone(f"SELECT COUNT(*) FROM {_qi(decl.name)}")[0])
        if not rows:
            _ddl(duck, f"DROP TABLE {_qi(decl.name)}")  # empty: deletes nothing (D11)
            for statement in decl.sql(new_keys):
                duck.execute(statement)
            result.rows_carried[decl.name] = 0
            Log.info(f"[schema_keys_change] {decl.name}: empty, re-created for {new_keys}")
            continue
        cols = [r[0] for r in duck.fetchall(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name = ? ORDER BY ordinal_position", [decl.name]
        )]
        duck.execute(f"CREATE SEQUENCE IF NOT EXISTS {APPEND_SEQ}")
        n = int(duck.fetchone(f"SELECT nextval({_ql(APPEND_SEQ)})")[0])
        kept = f"{decl.name}__before_keys_{n}"
        _ddl(duck, f"ALTER TABLE {_qi(decl.name)} RENAME TO {_qi(kept)}")
        for statement in decl.sql(new_keys):
            _ddl(duck, statement)
        others = [c for c in cols if c not in old_keys]
        targets = [new for _, new in mapping] + others
        sources = [_qi(old) if old is not None else "NULL" for old, _ in mapping]
        sources += [_qi(c) for c in others]
        duck.execute(
            f"INSERT INTO {_qi(decl.name)} ({', '.join(_qi(c) for c in targets)}) "
            f"SELECT {', '.join(sources)} FROM {_qi(kept)}"
        )
        result.rows_carried[decl.name] = rows
        result.kept_as[decl.name] = kept
        Log.info(
            f"[schema_keys_change] {decl.name}: {rows} row(s) copied into the new shape; "
            f"the old table is kept as {kept} ({(time.perf_counter() - t0) * 1000:.0f} ms)"
        )

    # History tables: empty (checked by the caller), so dropping deletes nothing.
    for decl in history:
        if not duck.table_exists(decl.name):
            continue
        t0 = time.perf_counter()
        _ddl(duck, f"DROP TABLE {_qi(decl.name)}")
        for statement in decl.sql(new_keys):
            duck.execute(statement)
        Log.info(
            f"[schema_keys_change] {decl.name}: empty, re-created for {new_keys} "
            f"({(time.perf_counter() - t0) * 1000:.0f} ms)"
        )

    for view, table in views:
        if duck.table_exists(table):
            duck.execute(variable_view_sql(view, table, new_keys))

    schema_tree_store.write_tree(duck, new_tree)
    key_orders.rename_keys(duck, renames)
    key_orders.write_default(duck, new_keys)
    _carry_declarations(duck, renames, deleted, reason or "change_schema_keys")
    result.added_keys = [new for old, new in mapping if old is None]
    result.rebuilt = True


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
    ("deleted": the value would go; "renamed": history names it)."""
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
# A dataset with history (plan-branched-schema-keys.md, stage extend_tree;
# plan-duckdb-owned-state.md D12)
# ---------------------------------------------------------------------------
#
# A record's key set is the truth; the tree and the key ORDER only pick
# defaults (docs/claude/branched-schema-keys.md, "Direction"). So in a dataset
# with history:
#
# * a key no record, run or history row names can be renamed;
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
# ``scidb.store.emptiness.key_usage``; empty history takes the rebuild in
# :func:`change_schema_keys`.


def _refuse(msg: str) -> "SchemaKeysChangeRefused":
    Log.warn(f"[schema_keys_change] refused: {msg}")
    return SchemaKeysChangeRefused(msg)


def _plan_in_place(old_tree: SchemaTree, new_tree: SchemaTree, renames: dict, deleted: list, usage: dict):
    """Validate a change to a dataset with history. Returns the added keys.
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


def _change_in_place(db, new_tree: SchemaTree, renames: dict, deleted: list, result, reason: str) -> None:
    """Rename keys no row names, delete all-NULL keys, move any key and add
    new ones, in the caller's transaction. No row is changed or removed."""
    from scidb.store.db_save import variable_view_sql
    from scidb.store.emptiness import key_usage

    duck = db._duck
    old_tree = db.schema_tree
    old_keys = list(old_tree.keys)
    new_keys = list(new_tree.keys)
    usage = key_usage(db)
    added = _plan_in_place(old_tree, new_tree, renames, deleted, usage)

    keyed = [d.name for d in table_registry.schema_keyed_tables() if duck.table_exists(d.name)]
    history = [
        d.name for d in table_registry.schema_keyed_tables()
        if d.bundle != table_registry.BUNDLE_INTENT and duck.table_exists(d.name)
    ]
    # A deleted key's column must be NULL everywhere (rule rows included);
    # a renamed key must not be named by a history row (rule rows follow it).
    _refuse_rows_naming(duck, deleted, keyed, "deleted")
    _refuse_rows_naming(duck, list(renames), history, "renamed")

    views = []
    if duck.table_exists("_registered_types"):
        views = list(duck.fetchall("SELECT type_name, table_name FROM _registered_types"))
    for view, _ in views:
        duck.execute(f"DROP VIEW IF EXISTS {_qi(view)}")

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

    # The order is data: a move rewrites only the order rows, no table.
    current_order = [renames.get(k, k) for k in old_keys if k not in deleted] + added
    reordered = current_order != new_keys
    key_orders.rename_keys(duck, renames)
    key_orders.write_default(duck, new_keys)
    result.reordered = reordered

    for view, table in views:
        if duck.table_exists(table):
            duck.execute(variable_view_sql(view, table, new_keys))

    _carry_declarations(duck, renames, deleted, reason or "change_schema_keys")
    schema_tree_store.write_tree(duck, new_tree)
    result.added_keys = added
    Log.info(
        f"[schema_keys_change] in place: {old_keys} -> {new_keys} "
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
