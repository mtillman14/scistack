"""THE registry of the project database's fixed tables (D3: scidb owns the DDL).

Every table in a project ``.duckdb`` that is not a per-variable
``<Type>_data`` table is declared here as a :class:`TableDecl`: scidb's own
tables in this module, every other package's through :func:`declare` (the
GUI's stores, scistackplotdb's and scistackstatsdb's ``VersionedStore``s).
:func:`declared` is therefore the one list of what a project database holds.

Creating them:

* :func:`ensure_core` creates scidb's own tables (owner ``"scidb"``), in
  declaration order, whenever a writable ``SciDuck`` opens. They are what a
  database IS, so they never wait for first use. sciduckdb creates none.
* :func:`ensure` creates named tables, for an owner whose table is made on
  its first write (a saved plot, a canvas edit). Their owners may be
  imported after the database opened, and a read must never create one.

Every statement is ``CREATE ... IF NOT EXISTS`` (or another idempotent
form), so opening an existing database runs them as no-ops. Read-only
connections run none: DuckDB refuses DDL there and the tables already exist.
A table already ensured on the connection's current open (and outside a
transaction) is skipped: see :data:`_ENSURED`.

Classifying them (plan P3 stage 6 step 7): each scidb table also says which
bundle section carries its rows (history, intent, data, or none) and whether
``clear_data`` empties it or keeps it, and why. The bundle's and the clear's
table lists are read from here (:func:`history_tables`,
:func:`intent_tables`, :func:`data_tables`, :func:`cleared_tables`,
:func:`kept_tables`), so a new table is classified once, where it is
declared, and :func:`declare` refuses one that is neither cleared nor kept
with a reason.

Guard: ``tests/test_table_registry.py`` fails on a ``CREATE TABLE`` anywhere
else in scidb, sciduckdb, scistackplotdb, scistackstatsdb or the GUI.
"""

from __future__ import annotations

import time
import weakref
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass

from sciduckdb import LogTable, append_log
from scistacklog import Log

from scidb.model.exceptions import TableDeclarationError
from scidb.provenance.graph import CONSTANT_TYPE, PATHINPUT_TYPE

#: A statement, or a function of the dataset schema keys returning one (a
#: table with one column per schema key).
Statement = str | Callable[[Sequence[str]], str]


#: ``TableDecl.bundle``: the rows travel in a bundle's history section.
BUNDLE_HISTORY = "history"
#: ``TableDecl.bundle``: history rows that are dataset INTENT, not facts.
#: They govern a re-run, so they go live in the new project even when the
#: rest of the history is only kept as files.
BUNDLE_INTENT = "intent"
#: ``TableDecl.bundle``: the rows travel in a bundle's (opt-in) data section,
#: beside every variable's ``<Type>_data`` table.
BUNDLE_DATA = "data"

#: The owner whose tables carry a bundle/clear classification. Every other
#: owner's rows travel in its own bundle section and a clear never touches
#: them, so a flag there would be silently ignored, and it is refused.
CORE_OWNER = "scidb"


@dataclass(frozen=True)
class TableDecl:
    """One fixed table: its name, the statements that create it, who
    declared it (a package name, for logs), and, for scidb's own tables,
    what a bundle and ``clear_data`` do with its rows.

    This is THE classification of scidb's tables. ``scidb.project.bundle``
    (``HISTORY_TABLES`` / ``INTENT_TABLES``) and ``scidb.store.clear_data``
    (``CLEARED_TABLES`` / ``KEPT_TABLES``) are read from it via
    :func:`history_tables`, :func:`intent_tables`, :func:`cleared_tables`
    and :func:`kept_tables`, never restated."""

    name: str
    statements: tuple[Statement, ...]
    owner: str
    #: :data:`BUNDLE_HISTORY`, :data:`BUNDLE_INTENT`, :data:`BUNDLE_DATA`, or None (no bundle carries it).
    bundle: str | None = None
    #: ``clear_data`` empties the table.
    cleared: bool = False
    #: Why ``clear_data`` leaves the table alone (scidb tables not cleared).
    kept_reason: str = ""
    #: An append-only table (plan D1): its shape, the one owner of its key
    #: columns. The table is then created as ``<name>__log`` plus a view
    #: ``<name>`` of the current rows (``sciduckdb.append_log``), and
    #: ``statements`` holds only extra statements run after that DDL.
    #: Build one with :meth:`log_table`; write with
    #: ``append_log.append(duck, decl.log, rows)`` / ``append_log.remove``.
    log: LogTable | None = None
    #: Objects derived from the table that hold no rows: today its indexes
    #: (``CREATE [UNIQUE] INDEX IF NOT EXISTS ...``), rendered with the
    #: schema keys like ``statements``. The one owner of the table's indexes:
    #: a schema-key change drops every index on a keyed table and re-creates
    #: these under the new keys (RENAME / DROP COLUMN fail on an indexed
    #: table; plan-schema-keys-one-path.md, D15).
    derived: tuple[Statement, ...] = ()

    def __post_init__(self) -> None:
        if self.log is not None and self.log.name != self.name:
            raise TableDeclarationError(
                f"Table {self.name!r}: its LogTable is named {self.log.name!r}"
            )

    @classmethod
    def log_table(
        cls,
        name: str,
        *,
        owner: str,
        columns: Mapping[str, str] | Sequence[tuple[str, str]],
        keys: Sequence[str],
        statements: Sequence[Statement] = (),
        bundle: str | None = None,
        cleared: bool = False,
        kept_reason: str = "",
    ) -> "TableDecl":
        """An append-only table's declaration (pass it to :func:`declare`):
        ``columns`` ``{name: definition}`` in order, ``keys`` the columns
        that identify a row (may hold NULL). See ``sciduckdb.LogTable``."""
        return cls(
            name=name,
            statements=tuple(statements),
            owner=owner,
            bundle=bundle,
            cleared=cleared,
            kept_reason=kept_reason,
            log=LogTable(name, columns, keys),
        )

    @property
    def append_only(self) -> bool:
        """Whether rows are only ever appended (a log table plus a view)."""
        return self.log is not None

    def sql(self, schema_keys: Sequence[str]) -> list[str]:
        """The statements to run, with schema-keyed ones rendered. An
        append-only table's log DDL comes first."""
        rendered = [s(schema_keys) if callable(s) else s for s in self.statements]
        return (self.log.ddl() if self.log is not None else []) + rendered + self.derived_sql(schema_keys)

    def derived_sql(self, schema_keys: Sequence[str]) -> list[str]:
        """The derived objects' statements (:attr:`derived`), rendered."""
        return [s(schema_keys) if callable(s) else s for s in self.derived]


_DECLS: dict[str, TableDecl] = {}

#: ``(id(connection), table)`` already logged as ensured. The GUI ensures its
#: tables on every request, so only the first time per connection is logged.
_LOGGED: set[tuple[int, str]] = set()


def declare(decl: TableDecl) -> TableDecl:
    """Register *decl*. Declaring the same table again is a no-op; declaring
    a different one under a taken name raises :class:`TableDeclarationError`
    (two owners for one table is the bug this registry exists to stop).
    A classification that contradicts itself is refused too (see
    :func:`_check_classification`)."""
    _check_classification(decl)
    existing = _DECLS.get(decl.name)
    if existing is not None:
        if existing == decl:
            return existing
        raise TableDeclarationError(
            f"Table {decl.name!r} is declared by {existing.owner} and again, "
            f"differently, by {decl.owner}. One table has one owner."
        )
    _DECLS[decl.name] = decl
    Log.debug("[tables] declared %s (owner %s)", decl.name, decl.owner)
    return decl


def _check_classification(decl: TableDecl) -> None:
    """A scidb table is either emptied by a clear or kept with a reason,
    never both or neither; another owner's table carries no flags."""
    if decl.bundle not in (None, BUNDLE_HISTORY, BUNDLE_INTENT, BUNDLE_DATA):
        raise TableDeclarationError(
            f"Table {decl.name!r}: bundle={decl.bundle!r}; expected "
            f"{BUNDLE_HISTORY!r}, {BUNDLE_INTENT!r}, {BUNDLE_DATA!r} or None"
        )
    if decl.owner != CORE_OWNER:
        if decl.bundle is not None or decl.cleared or decl.kept_reason:
            raise TableDeclarationError(
                f"Table {decl.name!r} (owner {decl.owner}): only {CORE_OWNER}'s "
                f"tables are classified for bundles and clear_data; this "
                f"owner's rows travel in its own bundle section and a clear "
                f"never touches them"
            )
        return
    if decl.cleared == bool(decl.kept_reason):
        raise TableDeclarationError(
            f"Table {decl.name!r}: a scidb table is either cleared=True or "
            f"kept with a kept_reason, exactly one "
            f"(cleared={decl.cleared}, kept_reason={decl.kept_reason!r})"
        )


def declared() -> list[TableDecl]:
    """Every declared table, in declaration order."""
    return list(_DECLS.values())


def _core_decls() -> list[TableDecl]:
    return [d for d in _DECLS.values() if d.owner == CORE_OWNER]


def history_tables() -> tuple[str, ...]:
    """scidb tables a bundle's history section carries (intent included),
    in declaration order."""
    return tuple(d.name for d in _core_decls() if d.bundle in (BUNDLE_HISTORY, BUNDLE_INTENT))


def intent_tables() -> tuple[str, ...]:
    """History tables that go live even when the history is only kept as files."""
    return tuple(d.name for d in _core_decls() if d.bundle == BUNDLE_INTENT)


def data_tables() -> tuple[str, ...]:
    """scidb tables a bundle's data section carries, besides the dynamic
    ``<Type>_data`` tables."""
    return tuple(d.name for d in _core_decls() if d.bundle == BUNDLE_DATA)


def cleared_tables() -> tuple[str, ...]:
    """scidb tables ``clear_data`` empties (besides every ``<Type>_data``)."""
    return tuple(d.name for d in _core_decls() if d.cleared)


def kept_tables() -> dict[str, str]:
    """``{table: reason}``: scidb tables ``clear_data`` leaves alone."""
    return {d.name: d.kept_reason for d in _core_decls() if not d.cleared}


def ensure(duck, *names: str, schema_keys: Sequence[str] = ()) -> int:
    """Create the declared tables *names* on *duck* if absent; returns how
    many were ensured. Nothing runs on a read-only connection. An undeclared
    name raises :class:`TableDeclarationError`."""
    missing = [n for n in names if n not in _DECLS]
    if missing:
        raise TableDeclarationError(f"No table declaration for {missing}")
    return _run(duck, [_DECLS[n] for n in names], schema_keys)


def ensure_core(duck, schema_keys: Sequence[str]) -> int:
    """Create every table scidb itself declares, in declaration order.
    Called by ``SciDuck`` on every writable open."""
    decls = [d for d in _DECLS.values() if d.owner == "scidb"]
    started = time.perf_counter()
    count = _run(duck, decls, schema_keys)
    ensure_macros(duck)  # after the tables their bodies read
    if count:
        Log.info(
            "[tables] ensured %d tables from %d owner(s) in %.0f ms",
            count,
            len({d.owner for d in decls}),
            (time.perf_counter() - started) * 1000,
        )
    return count


#: Connection -> append-only table names whose shape was checked on it.
#: Weak, so a closed and collected connection's entry goes with it.
_SHAPE_CHECKED: "weakref.WeakKeyDictionary[object, set[str]]" = weakref.WeakKeyDictionary()


def _check_log_shapes(duck, decls: list[TableDecl]) -> None:
    """Refuse an older project file (plan D5): a declared append-only table
    that exists as a plain table raises ``sciduckdb.OldTableShapeError``.
    Checked once per connection and table, read-only connections included."""
    try:
        checked = _SHAPE_CHECKED.setdefault(duck, set())
    except TypeError:  # not weak-referenceable (a test double): check every time
        checked = set()
    for decl in decls:
        if decl.log is not None and decl.name not in checked:
            append_log.check_shape(duck, decl.log)
            checked.add(decl.name)


def ensure_macros(duck) -> int:
    """Create scidb's table macros (``scidb.provenance.graph.provenance_macros``
    owns the lineage ones, ``scidb.provenance.query.current_record_macros``
    the "which result is current" ones, which read the lineage ones); returns
    how many. ``CREATE OR REPLACE`` every time,
    so the definition in the file always matches this code (no stale body
    after an upgrade). A writable connection stores them in the database,
    where raw-SQL readers (MATLAB, ``scidb sql``) find them too. A read-only
    connection cannot store anything, so it gets ``TEMP`` copies of the same
    bodies (they shadow any older stored ones for this connection)."""
    from scidb.provenance.graph import provenance_macros
    from scidb.provenance.query import current_record_macros

    read_only = getattr(duck, "read_only", False)
    kind = "TEMP MACRO" if read_only else "MACRO"
    macros = [(name, "", body) for name, body in provenance_macros()]
    macros += current_record_macros()
    for name, params, body in macros:
        duck.execute(f"CREATE OR REPLACE {kind} {name}({params}) AS TABLE {body}")
    if (id(duck), "__macros__") not in _LOGGED:
        _LOGGED.add((id(duck), "__macros__"))
        Log.debug(
            "[tables] ensured %d macro(s) %s (%s)",
            len(macros), [m[0] for m in macros], kind.lower(),
        )
    return len(macros)


#: Key in ``DuckConnection.open_memo`` of the ``{(table, schema keys)}``
#: already ensured on the connection's current open. The GUI's stores ensure
#: their tables on nearly every read: on 2026-12-08 one canvas build ran 1140
#: ``CREATE ... IF NOT EXISTS`` no-ops, 47% of its time
#: (.claude/plan-get-pipeline-perf.md). A table this connection created or
#: found is there until the file is reopened: no declared table is ever
#: dropped, and a CREATE is remembered only when it ran outside a
#: transaction, so a rollback can never undo one remembered.
_ENSURED = "scidb.store.tables.ensured"


def _ensured_on_this_open(duck) -> "set | None":
    """The ``(table, keys)`` already ensured on *duck*'s current open, or
    None for a connection without ``open_memo`` (a test double). Everything
    in it was created outside a transaction, so it may be USED inside one;
    :func:`_run` adds to it only outside (a CREATE may roll back)."""
    memo = getattr(duck, "open_memo", None)
    if not isinstance(memo, dict):
        return None
    return memo.setdefault(_ENSURED, set())


def _run(duck, decls: Iterable[TableDecl], schema_keys: Sequence[str]) -> int:
    decls = list(decls)
    _check_log_shapes(duck, decls)
    if getattr(duck, "read_only", False):
        Log.debug("[tables] read-only connection: no DDL run")
        return 0
    ensured = _ensured_on_this_open(duck)
    may_remember = ensured is not None and not getattr(duck, "in_transaction", True)
    keys = tuple(schema_keys)
    count = 0
    for decl in decls:
        if ensured is not None and (decl.name, keys) in ensured:
            count += 1
            continue
        for statement in decl.sql(schema_keys):
            duck.execute(statement)
        if may_remember:
            ensured.add((decl.name, keys))
        if (id(duck), decl.name) not in _LOGGED:
            _LOGGED.add((id(duck), decl.name))
            Log.debug("[tables] ensured %s (owner %s)", decl.name, decl.owner)
        count += 1
    return count


def _core(
    name: str,
    *statements: Statement,
    bundle: str | None = None,
    cleared: bool = False,
    kept: str = "",
    derived: Sequence[Statement] = (),
) -> TableDecl:
    return declare(
        TableDecl(
            name=name,
            statements=tuple(statements),
            owner=CORE_OWNER,
            bundle=bundle,
            cleared=cleared,
            kept_reason=kept,
            derived=tuple(derived),
        )
    )


def _core_log(
    name: str,
    *,
    columns: Mapping[str, str],
    keys: Sequence[str],
    bundle: str | None = None,
    cleared: bool = False,
    kept: str = "",
) -> TableDecl:
    """A scidb append-only table (plan D1): ``<name>__log`` plus the view
    ``<name>`` of the current rows. Write it only with ``append_log``."""
    return declare(
        TableDecl.log_table(
            name,
            owner=CORE_OWNER,
            columns=columns,
            keys=keys,
            bundle=bundle,
            cleared=cleared,
            kept_reason=kept,
        )
    )


#: Why an append-only table is not emptied by ``clear_data`` (plan D1, D8):
#: nothing is deleted from it; its rows are superseded by appended ones.
_APPEND_ONLY_KEPT = "append-only (plan D1): never emptied; later rows supersede"

#: The run log a clear keeps (user decision 2026-10-21).
_RUN_LOG = "the run log: that a run happened, when, and its origin (user decision 2026-10-21)"
#: Lineage a data delete keeps (plan-duckdb-owned-state D2; D8 for a clear).
_LINEAGE = "lineage: kept when variables' data is deleted (plan D2, D8)"
#: Locations a clear keeps (D8 supersedes the 2026-11-17 decision to empty them).
_LOCATIONS = "locations: kept records point at them, and no row is ever deleted (plan D1, D8)"
#: Run history a clear keeps; its cleared marker (``_data_clear``) makes rows
#: recorded before it history rather than status.
_RUN_HISTORY = "run history: kept, and read as status only after the last clear marker (plan D8)"


def _schema_columns(schema_keys: Sequence[str]) -> str:
    return ", ".join(f'"{k}" VARCHAR' for k in schema_keys)


# ---------------------------------------------------------------------------
# Schema locations and variables (formerly sciduckdb's SciDuck)
# ---------------------------------------------------------------------------

#: ``_schema``'s location index: one row per location, enforced by the
#: database (plan-duckdb-owned-state.md B1). A plain ``UNIQUE`` over the key
#: columns treats NULLs as distinct, and a location leaves keys NULL, so the
#: index is over each key ``COALESCE``d to :data:`NULL_KEY`. It is a safety
#: net: the one writer (``SciDuck.batch_get_or_create_schema_ids``) inserts
#: only locations that do not exist (``WHERE NOT EXISTS``), so a duplicate
#: here raises loudly. Declared in ``derived`` so a schema-key change drops
#: and re-creates it (D15).
SCHEMA_LOCATION_INDEX = "_schema_location"
#: What an unnamed (NULL) key reads as in :data:`SCHEMA_LOCATION_INDEX`;
#: ``chr(0)``, which no ``schema_str`` spelling produces.
NULL_KEY = "chr(0)"


def _schema_location_index_sql(schema_keys: Sequence[str]) -> str:
    """THE location index of ``_schema``, built from the declared keys."""
    exprs = ", ".join(f'(COALESCE("{k}", {NULL_KEY}))' for k in schema_keys)
    return f'CREATE UNIQUE INDEX IF NOT EXISTS "{SCHEMA_LOCATION_INDEX}" ON _schema ({exprs})'


SCHEMA = _core(
    "_schema",
    # Ids come from the database's own counter (B1), never "highest + 1".
    # Gaps are harmless. No generated column (D15): a keyed table's columns
    # must survive RENAME / DROP COLUMN.
    "CREATE SEQUENCE IF NOT EXISTS _schema_id_seq START 1",
    lambda keys: f"""
    CREATE TABLE IF NOT EXISTS _schema (
        schema_id INTEGER PRIMARY KEY DEFAULT nextval('_schema_id_seq'),
        {_schema_columns(keys)}
    )
    """,
    # Kept by a clear since 2026-12-07 (plan-duckdb-owned-state D8, which
    # supersedes the 2026-11-17 decision to empty it): kept `_record` rows
    # point at these locations, and the database never deletes a row (D1).
    # Which of them still COUNT after a clear (for_each(key=[]) levels,
    # expected locations, the location picker) is D16:
    # `deleted_records.live_locations_sql`. A file made before B1
    # (schema_id without the counter default, or with the old schema_level
    # column) is refused on open (``SciDuck._check_schema_shape``, D5).
    bundle=BUNDLE_HISTORY, kept=_LOCATIONS,
    derived=(_schema_location_index_sql,),
)

# Append-only (plan D1, WP A6): a log keyed by variable_name. A save whose
# dtype changed appends one row; the earlier dtype stays in the log. The one
# writer is ``scidb.store.record_store.record_variable_dtype``. ``created_at``
# is the first log row's ``written_at`` (``SciDuck.list_variables``).
VARIABLES = declare(
    TableDecl.log_table(
        "_variables",
        owner=CORE_OWNER,
        columns={
            "variable_name": "VARCHAR",
            "dtype": "VARCHAR",
            "description": "VARCHAR DEFAULT ''",
        },
        keys=("variable_name",),
        bundle=BUNDLE_DATA,
        kept_reason="variable registrations and dtype metadata",
    )
)

#: Append-only (plan D1, B1): ``SciDuck.add_to_group`` appends a membership,
#: ``remove_from_group`` appends a tombstone; readers query the view.
VARIABLE_GROUPS = _core_log(
    "_variable_groups",
    columns={"group_name": "VARCHAR NOT NULL", "variable_name": "VARCHAR NOT NULL"},
    keys=("group_name", "variable_name"),
    bundle=BUNDLE_DATA,
    kept="variable groups (declarations)",
)

# ---------------------------------------------------------------------------
# Type registration and the save-event log (DatabaseManager)
# ---------------------------------------------------------------------------

# Only type_name is unique (PRIMARY KEY). table_name is not unique, to avoid
# DuckDB's ON CONFLICT ambiguity with multiple unique constraints.
_core(
    "_registered_types",
    """
    CREATE TABLE IF NOT EXISTS _registered_types (
        type_name VARCHAR PRIMARY KEY,
        table_name VARCHAR NOT NULL,
        schema_version INTEGER NOT NULL,
        registered_at TIMESTAMP DEFAULT current_timestamp
    )
    """,
    bundle=BUNDLE_DATA, kept="variable registrations (which classes exist)",
)

# The append-only save-event audit log: one row per save event
# ``(record_id, timestamp)``, nothing else. Everything else about a record
# lives on the content-addressed ``_record`` row. The only thing this table
# uniquely provides is per-save recency for the "latest" variant collapse
# (``_record`` is inserted ON CONFLICT DO NOTHING, so its ``created_at`` is
# frozen at the first save).
#
# DATA, not lineage (its bundle section is `data`, beside the `<Type>_data`
# tables): a data delete (`variant_delete`, `clear_data`) removes a record's
# save events with its data rows, and keeps the `_record` row and the graph.
# So a variable record has data exactly when it has a save event
# (`scidb.store.deleted_records`, the owner of "record kept, data gone"). The
# only table a clear empties (`cleared=True`), besides every `<Type>_data`.
_core(
    "_record_save",
    """
    CREATE TABLE IF NOT EXISTS _record_save (
        record_id VARCHAR NOT NULL,
        timestamp VARCHAR NOT NULL,
        PRIMARY KEY (record_id, timestamp)
    )
    """,
    bundle=BUNDLE_DATA, cleared=True,
)

# What a saved figure looked like (scidb.run.pictures, the owner): one row per
# save, so a redraw can be compared with the picture it replaced. `saved_at` is
# on `_record_save.timestamp`'s clock. NULL: a type that cannot be compared.
FIGURE_PICTURE = _core(
    "_figure_picture",
    """
    CREATE TABLE IF NOT EXISTS _figure_picture (
        record_id   VARCHAR NOT NULL,
        saved_at    VARCHAR NOT NULL,
        fingerprint VARCHAR,
        PRIMARY KEY (record_id, saved_at)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# Persistent schema-level exclusions (scidb.store.exclusions), one column per key.
SCHEMA_OVERRIDES = _core(
    "__scidb_schema_overrides",
    lambda keys: f"""
    CREATE TABLE IF NOT EXISTS __scidb_schema_overrides (
        {_schema_columns(keys)},
        status     BOOLEAN   NOT NULL,
        reason     TEXT      NOT NULL,
        changed_at TIMESTAMP NOT NULL,
        scoped_to  VARCHAR
    )
    """,
    # The variable an exclusion is scoped to (NULL = everything): added
    # 2026-11-20 with GitHub #28 (scidb.store.exclusions, "Scoped exclusions").
    # Not named `variable`: a schema key may be, and it is a column here too.
    "ALTER TABLE __scidb_schema_overrides ADD COLUMN IF NOT EXISTS scoped_to VARCHAR",
    bundle=BUNDLE_INTENT, kept="dataset intent: governs a re-run",
)

# ---------------------------------------------------------------------------
# The bipartite provenance graph (scidb.provenance.graph; see
# docs/claude/lineage-simplification.md §4 for bipartite vs a flat edge table)
# ---------------------------------------------------------------------------

# Entities: variables AND constants. Variables have a schema_id + a type
# (class name) and their data lives in the per-type "<Type>_data" tables.
# Constants have schema_id NULL, type '__constant__', value in _constant.
# Content-addressed and immutable → ONE row, ON CONFLICT DO NOTHING.
_core(
    "_record",
    f"""
    CREATE TABLE IF NOT EXISTS _record (
        record_id      VARCHAR PRIMARY KEY,
        created_at     VARCHAR NOT NULL,
        type           VARCHAR NOT NULL,
        schema_id      INTEGER,
        content_hash   VARCHAR,
        schema_version INTEGER,
        CHECK (type <> ''),
        -- Constants and PathInput specs are schema-global: no location.
        CHECK (type NOT IN ('{CONSTANT_TYPE}', '{PATHINPUT_TYPE}') OR schema_id IS NULL)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# Which records are excluded NOW (scidb.store.record_exclusion, the one owner):
# `exclude_variant` appends a row, `include_variant` a tombstone. `_record` is
# write-once (plan D1, WP A5); its `excluded` column moved here. Kept by a
# clear: an exclusion names a content-addressed record id, and a re-run that
# reproduces the record is the same record.
RECORD_EXCLUSION = _core_log(
    "_record_exclusion",
    columns={"record_id": "VARCHAR NOT NULL"},
    keys=("record_id",),
    bundle=BUNDLE_HISTORY, kept=_APPEND_ONLY_KEPT,
)

# Constant values (parallel to a variable's "<Type>_data" table).
_core(
    "_constant",
    """
    CREATE TABLE IF NOT EXISTS _constant (
        record_id    VARCHAR PRIMARY KEY,
        value_repr   VARCHAR,
        value_type   VARCHAR,
        content_hash VARCHAR
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# A PathInput's stored SPEC (template, root_folder, ...) follows its files:
# its record is keyed by the NAME, so a run over moved files hits the
# write-once ``_constant`` row, and the spec it used is appended here
# (append-if-changed: an unchanged spec appends nothing). The old spec stays
# in the log. ``_constant_current`` is THE read of a constant's value: the
# latest PathInput spec over ``_constant``'s first one (plan D1, WP A6).
PATHINPUT_SPEC = declare(
    TableDecl.log_table(
        "_pathinput_spec",
        owner=CORE_OWNER,
        columns={"record_id": "VARCHAR", "value_repr": "VARCHAR"},
        keys=("record_id",),
        statements=(
            """
            CREATE OR REPLACE VIEW _constant_current AS
            SELECT c.record_id,
                   COALESCE(s.value_repr, c.value_repr) AS value_repr,
                   c.value_type,
                   c.content_hash
            FROM _constant c
            LEFT JOIN _pathinput_spec s ON s.record_id = c.record_id
            """,
        ),
        bundle=BUNDLE_HISTORY,
        kept_reason=(
            "append-only log (plan D1): readers start from _constant, which "
            "a clear empties, so a kept spec is never read on its own"
        ),
    )
)

# Activities: one row per UNIQUE function call (content-addressed).
# as_table/distribute are identity-bearing and stored as queryable columns.
# where is NOT here — it is batch-level (see _run).
#
# ``for_columns``: which params ran once per column. Purely DESCRIPTIVE —
# derived from the edges' selectors and NOT folded into invocation_id (the
# selector already is, so adding it would count the same fact twice). It
# exists so a run-option query does not have to parse selector JSON.
#
# ``across_variants``: which params pooled every variant group into the
# one call. NOT derivable from the edges (a pooled call and a one-group
# split call write the same edges), so it is the stored fact the call id
# and the expected-invocation predictor rebuild from; it IS folded into
# invocation_id (only when non-empty).
#
# ``iteration_level``: the schema keys the call ITERATED (``[]`` = one
# call; NULL for glue hops and ``__save__``). Folded into invocation_id
# (2026-10-01) because nothing else records it: a PathInput-only loader run
# per subject and run once write identical edges. Stored so the run-option
# label, the predictor and the skip gate can rebuild it
# (docs/claude/iteration-level-identity.md).
#
# ``distribute_to``: the stated distribute target (``distribute="trial"``), NULL
# for ``distribute=True`` or off. Folded into invocation_id only when set
# (2026-12-06, plan-structure-from-data.md), the same way as iteration_level.
#
# ``glue_whole_table``: on a variable-headed glue hop only (NULL elsewhere), whether
# the chain read the WHOLE loaded table. That decides whether the virtual record id
# folds in the whole input set (glue.glue_set_signature), and node-state
# prediction cannot recompute the id without it. Not derivable from the edges
# (2026-12-10, plan-glue-per-iteration-default-26-12-10.md).
_core(
    "_invocation",
    """
    CREATE TABLE IF NOT EXISTS _invocation (
        invocation_id VARCHAR PRIMARY KEY,
        function_name VARCHAR NOT NULL,
        function_hash VARCHAR NOT NULL,
        as_table      VARCHAR[],
        distribute    BOOLEAN DEFAULT FALSE,
        for_columns   VARCHAR[],
        across_variants VARCHAR[],
        iteration_level VARCHAR[],
        distribute_to VARCHAR,
        glue_whole_table BOOLEAN
    )
    """,
    "ALTER TABLE _invocation ADD COLUMN IF NOT EXISTS distribute_to VARCHAR",
    "ALTER TABLE _invocation ADD COLUMN IF NOT EXISTS glue_whole_table BOOLEAN",
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# Which inputs of an invocation pooled whatever its location held, with no
# ``where=`` choosing among them. Their consumed locations then say nothing about
# which computation this is (a selection's own axis does, when there is one), so
# they stay out of the variant key and added data updates the result instead of
# coexisting with it. NOT identity. Its own table so an existing database gains it
# on open; an invocation with no row keeps the older rule.
_core(
    "_invocation_pooled",
    """
    CREATE TABLE IF NOT EXISTS _invocation_pooled (
        invocation_id VARCHAR NOT NULL,
        param_name    VARCHAR NOT NULL,
        PRIMARY KEY (invocation_id, param_name)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# The NAME of each PathOutput an invocation wrote (scidb.model.figure_identity):
# which named figure or report it is. Identity: folded into invocation_id
# (``path_outputs``), the call id, the wiring id and the latest-collapse key, so
# two named instances of one function never supersede each other. Stored so
# every backward reader rebuilds the same ids. Its own table so an existing
# database gains it on open.
_core(
    "_invocation_path_output",
    """
    CREATE TABLE IF NOT EXISTS _invocation_path_output (
        invocation_id VARCHAR NOT NULL,
        param_name    VARCHAR NOT NULL,
        name          VARCHAR NOT NULL,
        PRIMARY KEY (invocation_id, param_name)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# The code behind a ``function_hash``. Purely additive: the hash is already
# the key, so nothing about identity changes and an absent row means only
# "not captured", never "different code".
#
# One row per *unit*, not per function, because the Python hash is recursive
# over user-defined callees (``scicanonicalhash.functions._hash_source``): a helper's
# body is part of what the hash identifies, so the entry point alone would
# not reconstitute the hashed code. ``is_entry`` marks the function the hash
# is named for; the rest are its closure.
#
# Deliberately NOT content-addressed with a separate unit table. A shared
# helper is therefore stored once per calling hash rather than once
# globally, which is duplication — but source is kilobytes, the dedup would
# cost a second table and a join on every read, and nothing in the read path
# is hot. Revisit only if a real database shows the size mattering.
_core(
    "_function_source",
    """
    CREATE TABLE IF NOT EXISTS _function_source (
        function_hash VARCHAR NOT NULL,
        unit_name     VARCHAR NOT NULL,
        unit_source   VARCHAR NOT NULL,
        is_entry      BOOLEAN NOT NULL DEFAULT FALSE,
        PRIMARY KEY (function_hash, unit_name)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# What was fed into a call, and the argument slot it filled. ``selector``
# qualifies wrappers that change which data is consumed without changing the
# record (ColumnSelection: JSON like {"columns": [...]}); NULL otherwise.
# It is folded into invocation_id so different selections don't collide.
#
# ``declared_name`` names the declared Parameter that filled a CONSTANT's
# slot when it differs from, or is merely unknown from, ``param_name``
# (a Parameter declared ``gaitrite_config`` feeding ``gaitRiteConfig``).
# Descriptive only, NOT part of invocation_id: the value is the identity,
# the name is what the canvas calls it. NULL = not recorded (older rows,
# a bare value in a script); readers fall back to ``param_name``.
_core(
    "_invocation_input",
    """
    CREATE TABLE IF NOT EXISTS _invocation_input (
        invocation_id   VARCHAR NOT NULL,
        param_name      VARCHAR NOT NULL,
        input_record_id VARCHAR NOT NULL,
        selector        VARCHAR,
        declared_name   VARCHAR,
        PRIMARY KEY (invocation_id, param_name, input_record_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_inv_input_inv ON _invocation_input (invocation_id)",
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# The latest run's declared name for an edge an EARLIER run wrote: the edge
# row is write-once (its declared_name is the first run's), and a later run
# that names it differently appends here (plan D1, WP A6).
# ``_invocation_input_current`` is THE read of an edge's declared name.
INVOCATION_INPUT_NAME = declare(
    TableDecl.log_table(
        "_invocation_input_name",
        owner=CORE_OWNER,
        columns={
            "invocation_id": "VARCHAR",
            "param_name": "VARCHAR",
            "input_record_id": "VARCHAR",
            "declared_name": "VARCHAR",
        },
        keys=("invocation_id", "param_name", "input_record_id"),
        statements=(
            """
            CREATE OR REPLACE VIEW _invocation_input_current AS
            SELECT ii.invocation_id, ii.param_name, ii.input_record_id, ii.selector,
                   COALESCE(n.declared_name, ii.declared_name) AS declared_name
            FROM _invocation_input ii
            LEFT JOIN _invocation_input_name n
              ON n.invocation_id = ii.invocation_id
             AND n.param_name = ii.param_name
             AND n.input_record_id = ii.input_record_id
            """,
        ),
        bundle=BUNDLE_HISTORY,
        kept_reason=(
            "append-only log (plan D1): readers start from _invocation_input, "
            "which a clear empties, so a kept name is never read on its own"
        ),
    )
)

# What a call produced. Multiple rows for multi-output functions.
_core(
    "_invocation_output",
    """
    CREATE TABLE IF NOT EXISTS _invocation_output (
        invocation_id    VARCHAR NOT NULL,
        output_num       INTEGER NOT NULL,
        output_record_id VARCHAR NOT NULL,
        PRIMARY KEY (invocation_id, output_num),
        CHECK (output_num >= 0)
    )
    """,
    # Indexes for upward/downward traversal: the recursive CTEs join
    # output_record_id -> invocation_id -> input_record_id repeatedly.
    "CREATE INDEX IF NOT EXISTS idx_inv_output_rid ON _invocation_output (output_record_id)",
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# Audit log: one row per for_each EXECUTION (fresh row every run, even when
# it reproduces existing invocations). Captures when/where (never who: docs/claude/decisions.md, no user identity).
# ``origin`` on _run — which surfaces the run read (rule 3 of
# docs/claude/intent-and-fact.md): ``gui`` / ``script`` / ``replay``. NULL
# is treated by every consumer as "unknown", never as any origin.
_core(
    "_run",
    """
    CREATE TABLE IF NOT EXISTS _run (
        run_id        VARCHAR PRIMARY KEY,
        timestamp     VARCHAR NOT NULL,
        function_name VARCHAR NOT NULL,
        where_clause  VARCHAR,
        origin        VARCHAR
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_RUN_LOG,
)

# The step name a run was given (`for_each(..., step="filter")`), when it
# was given one. Its own table rather than a `_run` column: an existing
# database gains it on open, with no migration (beta rule). Not identity.
_core(
    "_run_step",
    """
    CREATE TABLE IF NOT EXISTS _run_step (
        run_id VARCHAR PRIMARY KEY,
        step   VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_HISTORY, kept="part of the run log: the step name a run was given (for_each(step=...))",
)

# The real folder each PathInput was read from in a run, as this machine
# resolved it (``PathInput.data_folder``): the recorded spec holds only the
# root's name (``{lab_data}``). For the run report; never identity, and nothing
# judges or skips a run by it. Data in the project folder has no row.
_core(
    "_run_path_folder",
    """
    CREATE TABLE IF NOT EXISTS _run_path_folder (
        run_id     VARCHAR NOT NULL,
        path_input VARCHAR NOT NULL,
        folder     VARCHAR NOT NULL,
        PRIMARY KEY (run_id, path_input, folder)
    )
    """,
    bundle=BUNDLE_HISTORY, kept="part of the run log: the folder a run read each PathInput from",
)

# The key scope a run was in (``scidb.store.key_scope``: a tab stated
# ``task = ROM``), one row per scoped key; a run in no scope has none. A run
# replaces older results only inside it (``scidb.provenance.query``,
# ``scidb_run_option_stale``). Its own table like `_run_step`. Not identity.
_core(
    "_run_scope",
    """
    CREATE TABLE IF NOT EXISTS _run_scope (
        run_id   VARCHAR NOT NULL,
        "key"    VARCHAR NOT NULL,
        "values" VARCHAR[] NOT NULL,
        PRIMARY KEY (run_id, "key")
    )
    """,
    bundle=BUNDLE_HISTORY, kept="part of the run log: the key scope a run was in",
)

# The output variable types a run wrote, in its ``outputs=`` ORDER (the
# function's return order; a for_columns split's group pairing). Its own
# table like `_run_step`: an existing database gains it on open. NOT
# identity, and per RUN rather than per invocation: outputs are not part
# of invocation_id, so a re-run listing them in another order reuses the
# invocations and only a run row can say what that run's order was.
# `_invocation_output.output_num` cannot answer this: slots append across
# runs and a distributed run's slot is the slice index
# (.claude/plan-output-order-owner.md). Reader:
# provenance_query.recorded_output_orders.
#
# ``output_params``: a MATLAB run's signature output NAMES at run time,
# position for position with ``outputs`` (``function [time, force] = f``
# wrote ``[Time, Force]``). Maps each output name to the variable it saved
# to, which survives a later reordering of the signature; NULL for Python
# (its functions declare no outputs). Added the same day as the table, so
# an ADD COLUMN IF NOT EXISTS keeps a store opened in between working.
_core(
    "_run_outputs",
    """
    CREATE TABLE IF NOT EXISTS _run_outputs (
        run_id        VARCHAR PRIMARY KEY,
        outputs       VARCHAR[] NOT NULL,
        output_params VARCHAR[]
    )
    """,
    "ALTER TABLE _run_outputs ADD COLUMN IF NOT EXISTS output_params VARCHAR[]",
    bundle=BUNDLE_HISTORY, kept="part of the run log: the order a run listed its outputs (outputs=)",
)

# Many-to-many: which invocations a run (re)produced.
_core(
    "_run_invocation",
    """
    CREATE TABLE IF NOT EXISTS _run_invocation (
        run_id        VARCHAR NOT NULL,
        invocation_id VARCHAR NOT NULL,
        PRIMARY KEY (run_id, invocation_id)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# A function RENAMED (Share as library / Make my own copy:
# ``scidb.store.rename.rename_functions``, plan-library-fork-chain R2). The
# recorded name is identity, so after a rename the old name's records are
# a different variant from the new name's; this fact is what makes the
# old name's records saved before ``renamed_at`` stale for "current"
# (``scidb_current_record()``, rule 3: ``provenance_query.current_record_ids``) -- kept, never latest.
_core(
    "_function_rename",
    """
    CREATE TABLE IF NOT EXISTS _function_rename (
        old_name   VARCHAR NOT NULL,
        new_name   VARCHAR NOT NULL,
        renamed_at VARCHAR NOT NULL,
        PRIMARY KEY (old_name, new_name, renamed_at)
    )
    """,
    bundle=BUNDLE_HISTORY, kept=_LINEAGE,
)

# ---------------------------------------------------------------------------
# Variant pins, delete tombstones, schema-key types, intent
# ---------------------------------------------------------------------------

# One logical row per pin (scidb.store.variant_pins). Append-only (plan D1,
# WP A5): releasing a pin appends the pin's row again with `released_at` and
# `release_reason` set; the view `_variant_pin` shows each pin's newest row.
VARIANT_PIN = _core_log(
    "_variant_pin",
    columns={
        "pin_id": "VARCHAR NOT NULL",
        "variable": "VARCHAR",
        "selection_json": "VARCHAR",
        "reason": "VARCHAR",
        "pinned_at": "VARCHAR",
        "released_at": "VARCHAR",
        # Spelled without "NOT NULL": LogTable reads that phrase as a column constraint.
        "release_reason": "VARCHAR CHECK (release_reason IS NULL OR released_at IS DISTINCT FROM NULL)",
    },
    keys=("pin_id",),
    bundle=BUNDLE_HISTORY, kept="audit trail; active pins are RELEASED, rows kept",
)

VARIANT_TOMBSTONE = _core(
    "_variant_tombstone",
    """
    CREATE TABLE IF NOT EXISTS _variant_tombstone (
        tombstone_id    VARCHAR PRIMARY KEY,
        deleted_at      VARCHAR NOT NULL,
        reason          VARCHAR NOT NULL,
        targets_json    VARCHAR NOT NULL,
        counts_json     VARCHAR NOT NULL,
        record_ids_json VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_HISTORY, kept="the audit trail of every real delete, this clear included",
)

# The undo trash of a variant delete (GitHub #26): one row per tombstone whose
# deleted rows were saved as Parquet files beside the database
# (``scidb.store.trash``), so the delete can be undone. Its own table rather
# than tombstone columns: an existing database gains it on open, with no
# migration (beta rule). No bundle carries it (the files stay on this machine).
#
# Append-only (plan D1; WP A9 converted it because the restore path writes it,
# overlapping WP A5): a log keyed by tombstone_id plus a view `_trash` of the
# current row; a state change appends a row. A clear keeps it; a delete made
# before a clear is refused on restore instead
# (`variant_delete._restore_conflicts`).
TRASH = declare(
    TableDecl.log_table(
        "_trash",
        owner=CORE_OWNER,
        columns={
            "tombstone_id": "VARCHAR",
            "state": "VARCHAR CHECK (state IN ('trashed', 'restored', 'purged'))",
            "trash_dir": "VARCHAR",
            "files_json": "VARCHAR",
            "ids_json": "VARCHAR",
            "pins_json": "VARCHAR",
            "fingerprint": "VARCHAR",
            "bytes": "BIGINT CHECK (bytes >= 0)",
            "updated_at": "VARCHAR",
        },
        keys=("tombstone_id",),
        kept_reason="the undo state of variant deletes (append-only; plan D1)",
    )
)

# The "cleared" marker (plan-duckdb-owned-state D8; scidb.store.deleted_records,
# the one owner of "cleared"): one row per clear, write-once. Run outcomes and
# run summaries recorded before the newest marker are history, not status.
# `cleared_at` is naive UTC like `_run_outcome.recorded_at`. Bundled with the
# history it governs; its `seq` is renumbered from the importing project's
# `_append_seq` on load (table_copy, plan D13).
DATA_CLEAR = _core(
    "_data_clear",
    "CREATE SEQUENCE IF NOT EXISTS _append_seq",
    """
    CREATE TABLE IF NOT EXISTS _data_clear (
        seq          BIGINT DEFAULT nextval('_append_seq') PRIMARY KEY,
        tombstone_id VARCHAR NOT NULL,
        cleared_at   TIMESTAMP NOT NULL,
        reason       VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_HISTORY,
    kept="the cleared markers: the one owner of 'cleared' (plan D8)",
)

# Locations a location delete removed (Data popup "Delete <location>
# everywhere…", 2026-12-08): one row per `_schema` row the deleted location
# matched. The one owner of "removed location"; read only by
# `deleted_records.live_locations_sql`. Write-once: the `_schema` rows stay
# (lineage), this says they no longer count as locations unless data is saved
# there again. Bundled with the history whose `_schema` ids it names (they
# travel verbatim). No `seq`, so nothing to renumber on import.
LOCATION_REMOVAL = _core(
    "_location_removal",
    """
    CREATE TABLE IF NOT EXISTS _location_removal (
        tombstone_id VARCHAR NOT NULL,
        schema_id    INTEGER NOT NULL,
        removed_at   VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_HISTORY,
    kept="the removed-location markers: the one owner of 'removed location'",
)

# Schema key types are dataset INTENT (user decision 2026-11-01): the type
# defines stored identity ("1" vs "001"), so an imported project needs them
# live even when the history is only kept as files. They ride in the history
# section for now; plan-dataset-intent-section.md gives them their own.
SCHEMA_KEY_TYPE = _core(
    "_schema_key_type",
    """
    CREATE TABLE IF NOT EXISTS _schema_key_type (
        key         VARCHAR NOT NULL,
        key_type    VARCHAR,
        declared_at VARCHAR NOT NULL,
        source      VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_INTENT, kept="schema key types (declarations)",
)

# Key roles (scidb.store.key_roles, the one owner; docs/claude/planning-keys.md):
# each schema key is crossed (default), planning or ragged when planned
# locations are built. Declared explicitly, never worked out from the data.
# Append-only: the newest row per key is current. Stored with the key types,
# in the dataset intent. Replaced `_schema_key_between` on 2026-12-06 (beta:
# no migration; a declaration there is simply no longer read).
SCHEMA_KEY_ROLE = _core(
    "_schema_key_role",
    """
    CREATE TABLE IF NOT EXISTS _schema_key_role (
        key         VARCHAR NOT NULL,
        role        VARCHAR NOT NULL,
        declared_at VARCHAR NOT NULL,
        source      VARCHAR NOT NULL,
        CHECK (role IN ('crossed', 'planning', 'ragged'))
    )
    """,
    bundle=BUNDLE_INTENT, kept="key roles: planning / ragged (declarations)",
)

# Whether a ragged value found in one variable is expected in all of them
# (scidb.store.key_roles, the one owner; append-only, newest row is current).
RAGGED_SHARED = _core(
    "_ragged_shared",
    """
    CREATE TABLE IF NOT EXISTS _ragged_shared (
        shared      BOOLEAN NOT NULL,
        declared_at VARCHAR NOT NULL,
        source      VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_INTENT, kept="ragged values shared across variables or not (declaration)",
)

# Each schema key's PARENT (scidb.store.schema_tree_store, the one owner;
# scifor.schema.SchemaTree holds the rules). One row per key, the whole tree,
# replaced as a unit. The tree is a default, never a firewall: a record may
# name any set of keys. Not bundled: an import builds its database from the
# manifest's `schema_parents` (a key map could otherwise rename a parent
# out from under these rows).
#
# Stored, not derived (WP A5 decision): the parents are DECLARED by the user
# (a record may name any key set, so no data implies the tree). Append-only
# (plan D1): one logical row per key; a key no longer in the tree gets a
# tombstone.
SCHEMA_KEY_PARENT = _core_log(
    "_schema_key_parent",
    columns={"key": "VARCHAR NOT NULL", "parent": "VARCHAR"},
    keys=("key",),
    kept="the dataset's key tree: it goes with the keys, not with the data",
)

# Stored schema key ORDERS (scidb.store.key_orders, the one owner). Since
# 2026-12-06 key order is data, not _schema's column order: "default" is the
# dataset's key list; scoped rows (scope = planning-key values as JSON) are one
# preset per planning group; other unscoped names are presets. Display only.
# Not bundled yet: an import writes the default from the manifest's keys.
# Append-only (plan D1, WP A5): one logical row per (order_name, position).
SCHEMA_KEY_ORDER = _core_log(
    "_schema_key_order",
    columns={
        "order_name": "VARCHAR NOT NULL",
        "scope": "VARCHAR",
        "position": "INTEGER NOT NULL CHECK (position >= 0)",
        "key": "VARCHAR",
    },
    keys=("order_name", "position"),
    kept="the dataset's key orders: they go with the keys, not with the data",
)

# Key scopes (scidb.store.key_scope, THE owner): the schema key values a group
# of steps runs within, e.g. scope = a hypothesis tab's pipeline id, key =
# "task", values = '["ROM"]'. Append-only: one logical row per (scope, key).
KEY_SCOPE = _core_log(
    "_key_scope",
    columns={
        "scope": "VARCHAR NOT NULL",
        "key": "VARCHAR NOT NULL",
        "values": "VARCHAR",
    },
    keys=("scope", "key"),
    kept="what each tab is scoped to: a statement about the pipeline, not data",
)

# The project's derived keys (scidb.store.derived_keys, THE owner): a key
# read off another key's levels, or off a table-valued variable's column
# names (``source`` NULL). Plots and statistics only; no record and no
# pipeline step depends on one. Append-only: one logical row per
# (key_name, level).
DERIVED_KEY = _core_log(
    "_derived_key",
    columns={
        "key_name": "VARCHAR NOT NULL",
        "source": "VARCHAR",
        "level": "VARCHAR NOT NULL",
        "derived": "VARCHAR",
        "position": "INTEGER CHECK (position >= 0)",
    },
    keys=("key_name", "level"),
    kept="the project's derived keys: how its plots and statistics read keys the data does not store",
)

# The second half of a COMPARISON key (a named ``where=``): the key its
# ``source`` is compared with, and the variable column that key is read from
# when it is not a key of the data (``SegmentedEMG.side``), so a plot that
# uses the key can join it. Its outcome names are rows of ``_derived_key``
# (levels ``equal`` / ``differ``). A table of its own rather than new columns
# on ``_derived_key``: a project file made before 2026-12-13 keeps opening.
# One logical row per key_name. Owner: scidb.store.derived_keys.
DERIVED_KEY_COMPARISON = _core_log(
    "_derived_key_comparison",
    columns={
        "key_name": "VARCHAR NOT NULL",
        "compare_with": "VARCHAR",
        "join_variable": "VARCHAR",
        "join_column": "VARCHAR",
    },
    keys=("key_name",),
    kept="the project's named comparisons (where=): the second key of a comparison key",
)

# A WHERE key (a named ``where=``: a formula, two outcome names) and a
# VARIABLE key (a recorded categorical variable used as a key), one logical
# row per key_name. ``definition`` is JSON; its shape per ``kind`` is
# scidb.store.derived_keys' (the owner). Since 2026-12-14 this replaces
# ``_derived_key_comparison``, which is declared above only so a project
# file that has it keeps opening: nothing writes it any more.
DERIVED_KEY_DEFINITION = _core_log(
    "_derived_key_definition",
    columns={
        "key_name": "VARCHAR NOT NULL",
        "kind": "VARCHAR",
        "definition": "VARCHAR",
    },
    keys=("key_name",),
    kept="the project's where= keys and categorical-variable keys",
)

# Why a location got no output in a run: one row per location that failed
# or had no data (scidb.provenance.outcomes). Successes are already recorded
# by the graph, so they are not repeated here. Not tied to ``_run``: a run
# that saved nothing writes no ``_run`` row. Newest row per (function,
# location) is current; a later save at the location supersedes it.
RUN_OUTCOME = _core(
    "_run_outcome",
    lambda keys: f"""
    CREATE TABLE IF NOT EXISTS _run_outcome (
        function_name VARCHAR   NOT NULL,
        output_types  VARCHAR[],
        {_schema_columns(keys)},
        outcome       VARCHAR   NOT NULL,
        blame         VARCHAR,
        probable      BOOLEAN,
        reason        TEXT,
        recorded_at   TIMESTAMP NOT NULL,
        run_id        VARCHAR
    )
    """,
    # The run that saw it (`_run_summary.run_id`): added 2026-11-15, NULL on
    # rows written before it.
    "ALTER TABLE _run_outcome ADD COLUMN IF NOT EXISTS run_id VARCHAR",
    # Anomaly findings (scidb.provenance.findings, GitHub #28): outcome
    # 'finding', the record it is about, and its kind. Added 2026-11-20.
    "ALTER TABLE _run_outcome ADD COLUMN IF NOT EXISTS record_id VARCHAR",
    "ALTER TABLE _run_outcome ADD COLUMN IF NOT EXISTS finding VARCHAR",
    bundle=BUNDLE_HISTORY, kept=_RUN_HISTORY,
)

# What only the run itself knows (scidb.provenance.run_summary, the one
# owner; .claude/plan-run-report-popup.md): its counts, timing, and the
# options that are not identity. One row per for_each execution, INCLUDING a
# run that saved nothing, which writes no `_run` row; `run_id` is the `_run`
# row's when there is one. `group_id` is the journal run (one user-visible
# call; the alternatives of an EachOf share it, and the debug log carries it
# as `run=<id>`). `settings` and `notes` are JSON. Everything else a run
# report shows is read from the graph.
RUN_SUMMARY = _core(
    "_run_summary",
    """
    CREATE TABLE IF NOT EXISTS _run_summary (
        run_id        VARCHAR PRIMARY KEY,
        group_id      VARCHAR,
        function_name VARCHAR   NOT NULL,
        output_types  VARCHAR[],
        started_at    TIMESTAMP NOT NULL,
        duration_ms   BIGINT,
        total         INTEGER,
        computed      INTEGER,
        up_to_date    INTEGER,
        failed        INTEGER,
        no_data       INTEGER,
        saved_records INTEGER,
        cancelled     BOOLEAN,
        stopped       BOOLEAN,
        language      VARCHAR,
        settings      TEXT,
        notes         TEXT,
        CHECK (coalesce(total, 0) >= 0 AND coalesce(computed, 0) >= 0
               AND coalesce(up_to_date, 0) >= 0 AND coalesce(failed, 0) >= 0
               AND coalesce(no_data, 0) >= 0 AND coalesce(saved_records, 0) >= 0)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_run_summary_fn ON _run_summary (function_name)",
    bundle=BUNDLE_HISTORY, kept=_RUN_HISTORY,
)

# "Is a run going, and how did it end?" (G3, plan-duckdb-owned-state C2).
# Write-once: a "started" row when a run begins (its process id and host),
# an "ended" row (finished / failed / cancelled) when it ends; nothing is
# ever updated (plan D1). A started run with no ended row is running if its
# process is alive, else crashed. Owner: scidb.provenance.run_lifecycle.
# No bundle carries it: a process id means nothing in another project.
RUN_EVENT = _core(
    "_run_event",
    """
    CREATE TABLE IF NOT EXISTS _run_event (
        run_id        VARCHAR   NOT NULL,
        event         VARCHAR   NOT NULL,
        status        VARCHAR,
        function_name VARCHAR   NOT NULL,
        language      VARCHAR,
        pid           INTEGER,
        host          VARCHAR,
        written_at    TIMESTAMP NOT NULL,
        PRIMARY KEY (run_id, event),
        CHECK (event IN ('started', 'ended')),
        CHECK ((event = 'started') = (status IS NULL)),
        CHECK (status IS NULL OR status IN ('finished', 'failed', 'cancelled'))
    )
    """,
    kept=_RUN_LOG,
)

# Which schema-key values a variable is expected to have
# (scidb.provenance.expectation; .claude/plan-variable-expected-locations.md).
# Dataset INTENT like the key types: what the study should contain travels
# with it. Both tables are append-only; the newest row per key / per
# (variable, exact keyset) is current, so the history stays answerable.
#
# ``sharing``: 'shared' (every parent has the same values), 'per_parent'
# (only the values found under each parent), or NULL (automatic).
# ``declared_values``: the values a shared key must have, or NULL (every
# value found in the database).
SCHEMA_KEY_EXPECTATION = _core(
    "_schema_key_expectation",
    """
    CREATE TABLE IF NOT EXISTS _schema_key_expectation (
        key             VARCHAR NOT NULL,
        sharing         VARCHAR,
        declared_values VARCHAR[],
        declared_at     VARCHAR NOT NULL,
        source          VARCHAR NOT NULL
    )
    """,
    bundle=BUNDLE_INTENT, kept="dataset intent: how each schema key's values are expected",
)

# An Expected / Not-expected mark on one variable at a schema-key
# combination (NULL columns = every value, as in __scidb_schema_overrides).
# ``active = FALSE`` is an unmark; nothing is ever deleted.
EXPECTATION_MARK = _core(
    "_expectation_mark",
    lambda keys: f"""
    CREATE TABLE IF NOT EXISTS _expectation_mark (
        variable_name VARCHAR   NOT NULL,
        {_schema_columns(keys)},
        expected      BOOLEAN   NOT NULL,
        active        BOOLEAN   NOT NULL,
        reason        TEXT      NOT NULL,
        changed_at    TIMESTAMP NOT NULL
    )
    """,
    bundle=BUNDLE_INTENT, kept="dataset intent: which locations each variable is expected to have",
)

# Statements about runs (scidb.provenance.intent; docs/claude/intent-and-fact.md). The
# GUI writes most of them, scidb reads them, so scidb declares the table
# (design review 07, G4). Append-only (plan D1, WP A4): ``_intent__log`` plus
# the view ``_intent``; the GUI's ``stores.intent_store`` is the one writer.
INTENT = declare(
    TableDecl.log_table(
        "_intent",
        owner=CORE_OWNER,
        columns={
            "subject_kind": "VARCHAR NOT NULL",
            "subject_ref": "VARCHAR NOT NULL",
            "scope": "VARCHAR NOT NULL DEFAULT 'global'",
            "aspect": "VARCHAR NOT NULL",
            "aspect_key": "VARCHAR NOT NULL DEFAULT ''",
            "value_json": "VARCHAR NOT NULL DEFAULT 'null'",
            "origin": "VARCHAR NOT NULL DEFAULT 'store'",
            "stated_at": "VARCHAR NOT NULL DEFAULT ''",
        },
        keys=("subject_kind", "subject_ref", "scope", "aspect", "aspect_key"),
        kept_reason="statements about runs (what the canvas asks for): intent, not results",
    )
)


# One row per committed write (G2, docs/claude/duckdb-owned-state.md): the
# revision, who wrote it (gui / script / matlab) and the process id.
# sciduckdb's commit path appends the rows and reads them
# (``sciduckdb.commit_log``, the owner of the concept); scidb only declares
# the table, as it does every table. Append-only: the current revision is
# the largest one. Not in a bundle: revisions belong to this file.
COMMIT_LOG = _core(
    "_commit_log",
    "CREATE SEQUENCE IF NOT EXISTS _commit_log_seq START 1",
    """
    CREATE TABLE IF NOT EXISTS _commit_log (
        revision BIGINT    PRIMARY KEY DEFAULT nextval('_commit_log_seq'),
        writer   VARCHAR   NOT NULL CHECK (writer IN ('gui', 'script', 'matlab')),
        pid      INTEGER   NOT NULL,
        committed_at TIMESTAMP NOT NULL DEFAULT current_timestamp
    )
    """,
    kept="the database's commit log: which process wrote each change, so the "
    "VS Code canvas can tell its own writes from others' (G2)",
)


def schema_keyed_tables() -> tuple[TableDecl, ...]:
    """scidb tables built from the schema keys (their DDL is a function of
    them), in declaration order. THE list ``change_schema_keys`` alters.
    Keyed tables have no generated columns, and their indexes come only
    from :meth:`TableDecl.derived_sql` (D15)."""
    return tuple(d for d in _core_decls() if any(callable(s) for s in d.statements))
