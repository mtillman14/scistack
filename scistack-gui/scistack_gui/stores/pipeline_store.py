"""
DuckDB-backed store for manually-declared pipeline nodes and edges.

DuckDB is the single source of truth for pipeline structure. Node positions,
the Parameter palette and notes live in the same file too, in tables owned
by `layout`.

Tables created in the user's .duckdb file:

    _pipelines      (pipeline_id, name)
    _pipeline_nodes (node_id, node_type, label, pipeline_id)
    _pipeline_edges (edge_id, source, target, source_handle, target_handle)
    _pipeline_uses  (use_id, parent_pipeline_id, child_pipeline_id, binding_json)
    _hypotheses     (pipeline_id, research_question, hypothesis_statement,
                      evidence_for, evidence_against)
    _library_pipelines (pipeline_id, library, pipeline_name, doc_pipeline_id,
                        definition_hash) -- which pipelines a LIBRARY owns
                        (portability Stage 10; services/library_service)

These tables are created lazily on first access so they are always present
regardless of whether init_db() or configure_database() was used to open the DB.

Append-only (plan-duckdb-owned-state D1, WP A3): every table above except
the two PathInput history tables is a log ``<name>__log`` read through a
view ``<name>`` of its current rows. Nothing here UPDATEs or DELETEs: a
change appends a row (``_append``), a removal appends a tombstone
(``_remove``), and a rekey is both in one transaction. See
``sciduckdb.append_log`` and docs/claude/duckdb-owned-state.md.

Nested pipelines (GUI stage, plan-gui-nested-pipelines.md)
----------------------------------------------------------
Every node belongs to exactly one pipeline SCOPE (``pipeline_id``); the
reserved root scope is ``main`` and always exists.  A pipeline placed as a
node on a parent canvas is one ``_pipeline_uses`` row: the canvas node's
``node_id`` IS the ``use_id`` (``node_type='pipelineNode'``), so the same
child pipeline placed twice — with different bindings = two backend
variants — is two nodes.  ``binding_json`` holds ``{key_map, params,
iterate}`` (empty = identity), mirroring scidb's ``Pipeline.bind()``.

These tables are the GUI's DOCUMENT (what the user drew) — NOT backend
spec persistence, which is deliberately unbuilt: at run time the GUI
constructs in-session ``scidb.Pipeline`` objects from this document.

Hypothesis tabs
---------------
A "hypothesis" is not a separate structure — it is a top-level pipeline
scope (a row in ``_pipelines``) tagged with a row in ``_hypotheses``
(research question, hypothesis statement, evidence for/against). The
reserved root scope (``main``) is tagged as a hypothesis too, the same as
any other — it is simply the default one, not a special "scratch" scope.
A pipeline used purely as a submodule (placed via ``_pipeline_uses`` and
never tagged) has no ``_hypotheses`` row and does not appear as a tab.

Edges carry no scope column: an edge lives in the scope of the nodes it
connects (both endpoints are always in one scope; service-level queries
filter edges via node membership).

No migrations
-------------
``_ensure_tables`` creates every table with its final schema directly, and
nothing upgrades an older database: beta, no installed base (decision
2026-09-23; see ``feedback_beta_no_deprecation``). Execution intent (hides,
wiring, pending values, node settings) lives in ``_intent``
(``intent_store``), not in per-aspect tables.
"""

import json
import logging
import uuid

from sciduckdb import append_log

from scidb.store import tables
from scidb.store.tables import TableDecl

from scistack_gui.stores import library_lock as _library_lock
from scistack_gui.ids import ROOT_SCOPE

logger = logging.getLogger(__name__)

# The reserved root scope is ``scistack_gui.ids.ROOT_SCOPE``.


def _duck(db):
    """Return the SciDuck instance from a DatabaseManager."""
    return db._duck


def transaction(db, label: str):
    """A transaction over the document tables: a failure inside leaves nothing
    half-written. For a service changing several rows as one edit."""
    return _duck(db).transaction(label)


#: Every table `_ensure_tables` creates here, for undo (`scistack_gui.stores.history`).
#: A new table must be added, or `test_every_gui_table_is_tracked` fails.
#: These are the LOGICAL names: an append-only table is listed by its view
#: (``_pipeline_nodes``), never by its ``__log`` table. Undo reads the logs
#: (WP A10), so each is a keyed log. The two write-once PathInput fact tables
#: are not undone (``history.UNTRACKED_TABLES`` says why).
UNDOABLE_TABLES: tuple[str, ...] = (
    "_pipeline_nodes",
    "_node_config",
    "_pipeline_builtin_functions",
    "_pipeline_parameter_value_groups",
    "_pipelines",
    "_pipeline_uses",
    "_hypotheses",
    "_library_pipelines",
)

#: How each table here travels when a project or pipeline is exported
#: (docs/claude/portability.md; guard: `test_every_gui_table_is_classified`):
#:
#: * ``canvas`` -- captured per pipeline by ``services.canvas_snapshot`` (the
#:   one owner of copying a canvas: duplicate, paste, export, import);
#: * ``global`` -- project-wide rows exported beside the canvas, filtered to
#:   what the exported nodes use, added on import only where absent;
#: * ``history`` -- facts about past runs; they travel only with run history
#:   (portability Stage 7), never with a canvas alone.
PORTABILITY: dict[str, str] = {
    "_pipeline_nodes": "canvas",
    "_node_config": "canvas",
    "_pipeline_builtin_functions": "global",
    "_pipeline_parameter_value_groups": "global",
    "_pipeline_path_input_history": "history",
    "_pipeline_path_input_renames": "history",
    # Only bridges the seconds between a fold and the canvas seeing it.
    "_pipeline_node_redirects": "history",
    "_pipelines": "canvas",
    "_pipeline_uses": "canvas",
    "_hypotheses": "canvas",
    # Re-derived from the installed library on import (re-seeded), or copied
    # verbatim with the rest of the GUI tables when history goes live.
    "_library_pipelines": "canvas",
}

#: The writes here that bypass the intent store and so must check the
#: library lock themselves (``library_lock``; the intent store's own writes
#: are checked at its choke point). Guard test:
#: ``test_every_guarded_write_checks_the_lock``.
GUARDED_WRITES: tuple[str, ...] = (
    "write_manual_node",
    "update_node_config",
    "delete_node",
    "move_pipeline_use_parent",
    "move_node_scope",
    "add_pipeline_use",
    "remove_pipeline_use",
    "update_use_binding",
    "rename_pipeline",
)


# The tables this module owns, declared through scidb (scidb.store.tables owns
# every table of a project database; this module creates them on first use).
#
# The document tables are APPEND-ONLY (.claude/plan-duckdb-owned-state.md D1,
# WP A3): each is a log ``<name>__log`` plus a view ``<name>`` of the current
# rows, declared with ``TableDecl.log_table`` -- the one owner of its key
# columns (what was the primary key). Readers query ``<name>`` as before;
# every write goes through ``_append`` / ``_remove`` below
# (``sciduckdb.append_log``), never UPDATE, DELETE or an upsert. A value
# column that must not be NULL carries a DEFAULT, because a tombstone row
# writes only the key columns.
NODES = tables.declare(
    TableDecl.log_table(
        "_pipeline_nodes",
        owner="scistack_gui",
        columns={
            "node_id": "VARCHAR NOT NULL",
            "node_type": "VARCHAR NOT NULL DEFAULT ''",
            "label": "VARCHAR NOT NULL DEFAULT ''",
            "pipeline_id": "VARCHAR NOT NULL DEFAULT 'main'",
        },
        keys=("node_id",),
    )
)
NODE_CONFIG = tables.declare(
    TableDecl.log_table(
        "_node_config",
        owner="scistack_gui",
        columns={
            "node_id": "VARCHAR NOT NULL",
            "config": "VARCHAR NOT NULL DEFAULT '{}'",
        },
        keys=("node_id",),
    )
)
BUILTIN_FUNCTIONS = tables.declare(
    TableDecl.log_table(
        "_pipeline_builtin_functions",
        owner="scistack_gui",
        columns={
            "name": "VARCHAR NOT NULL",
            "language": "VARCHAR NOT NULL DEFAULT ''",
        },
        keys=("name",),
    )
)
VALUE_GROUPS = tables.declare(
    TableDecl.log_table(
        "_pipeline_parameter_value_groups",
        owner="scistack_gui",
        columns={
            "param_name": "VARCHAR NOT NULL",
            "kind": "VARCHAR NOT NULL DEFAULT ''",
            "spec": "VARCHAR NOT NULL DEFAULT '{}'",
            "member_values": "VARCHAR NOT NULL DEFAULT '[]'",
        },
        keys=("param_name",),
    )
)
tables.declare(
    TableDecl(
        "_pipeline_path_input_history",
        (
            """
            CREATE TABLE IF NOT EXISTS _pipeline_path_input_history (
                name        VARCHAR NOT NULL,
                template    VARCHAR NOT NULL,
                root_folder VARCHAR NOT NULL DEFAULT '',
                PRIMARY KEY (name, template, root_folder)
            )
            """,
        ),
        owner="scistack_gui",
    )
)
tables.declare(
    TableDecl(
        "_pipeline_path_input_renames",
        (
            """
            CREATE TABLE IF NOT EXISTS _pipeline_path_input_renames (
                old_name   VARCHAR NOT NULL,
                new_name   VARCHAR NOT NULL,
                renamed_at TIMESTAMP NOT NULL DEFAULT current_timestamp
            )
            """,
        ),
        owner="scistack_gui",
    )
)
tables.declare(
    TableDecl(
        "_pipeline_node_redirects",
        (
            """
            CREATE TABLE IF NOT EXISTS _pipeline_node_redirects (
                old_id        VARCHAR NOT NULL,
                new_id        VARCHAR NOT NULL,
                redirected_at TIMESTAMP NOT NULL DEFAULT current_timestamp
            )
            """,
        ),
        owner="scistack_gui",
    )
)
PIPELINES = tables.declare(
    TableDecl.log_table(
        "_pipelines",
        owner="scistack_gui",
        columns={
            "pipeline_id": "VARCHAR NOT NULL",
            "name": "VARCHAR NOT NULL DEFAULT ''",
            "hidden": "BOOLEAN NOT NULL DEFAULT FALSE",
        },
        keys=("pipeline_id",),
    )
)
USES = tables.declare(
    TableDecl.log_table(
        "_pipeline_uses",
        owner="scistack_gui",
        columns={
            "use_id": "VARCHAR NOT NULL",
            "parent_pipeline_id": "VARCHAR NOT NULL DEFAULT ''",
            "child_pipeline_id": "VARCHAR NOT NULL DEFAULT ''",
            "binding_json": "VARCHAR DEFAULT '{}'",
        },
        keys=("use_id",),
    )
)
HYPOTHESES = tables.declare(
    TableDecl.log_table(
        "_hypotheses",
        owner="scistack_gui",
        columns={
            "pipeline_id": "VARCHAR NOT NULL",
            "research_question": "VARCHAR DEFAULT ''",
            "hypothesis_statement": "VARCHAR DEFAULT ''",
            "evidence_for": "VARCHAR DEFAULT '[]'",
            "evidence_against": "VARCHAR DEFAULT '[]'",
        },
        keys=("pipeline_id",),
    )
)
LIBRARY_PIPELINES = tables.declare(
    TableDecl.log_table(
        "_library_pipelines",
        owner="scistack_gui",
        columns={
            "pipeline_id": "VARCHAR NOT NULL",
            "library": "VARCHAR NOT NULL DEFAULT ''",
            "pipeline_name": "VARCHAR NOT NULL DEFAULT ''",
            "doc_pipeline_id": "VARCHAR NOT NULL DEFAULT ''",
            "definition_hash": "VARCHAR NOT NULL DEFAULT ''",
        },
        keys=("pipeline_id",),
    )
)


def _append(db, decl: TableDecl, rows: "list[dict]", op: str) -> int:
    """Append *rows* (each a full row of *decl*) to its log; a row equal to
    its key's current row is skipped. The one writer of this module's
    append-only tables. Returns rows appended."""
    if not rows:
        return 0
    assert decl.log is not None
    n = append_log.append(_duck(db), decl.log, rows)
    logger.debug(
        "[pipeline_store] %s: append %s rows=%d appended=%d skipped_unchanged=%d "
        "change_id=%s",
        op, decl.name, len(rows), n, len(rows) - n, _duck(db).current_change(),
    )
    return n


def _remove(db, decl: TableDecl, keys: "list[dict]", op: str) -> int:
    """Tombstone *keys* (dicts of *decl*'s key columns) in its log; an absent
    key is skipped. The rows' history stays. Returns tombstones appended."""
    if not keys:
        return 0
    assert decl.log is not None
    if decl in (PIPELINES, HYPOTHESES):
        memo = getattr(_duck(db), "open_memo", None)
        if isinstance(memo, dict):
            memo.pop(_ROOT_SEEDED, None)  # _seed_root checks again
    n = append_log.remove(_duck(db), decl.log, keys)
    logger.debug(
        "[pipeline_store] %s: remove %s keys=%d tombstoned=%d change_id=%s",
        op, decl.name, len(keys), n, _duck(db).current_change(),
    )
    return n


def _current(db, decl: TableDecl, where: str = "", params: "list | None" = None) -> "list[dict]":
    """The current rows of *decl* (its view) matching *where*, as full-row
    dicts -- what a read-modify-append starts from."""
    assert decl.log is not None
    cols = decl.log.column_names
    sql = f'SELECT {", ".join(cols)} FROM "{decl.name}"'
    if where:
        sql += f" WHERE {where}"
    return [dict(zip(cols, r)) for r in _duck(db).fetchall(sql, params or [])]


def _add_if_absent(db, decl: TableDecl, rows: "list[dict]", op: str) -> int:
    """Append each row whose key has no current row (what ``INSERT ... ON
    CONFLICT DO NOTHING`` did): an existing row is left as it is."""
    if not rows:
        return 0
    assert decl.log is not None
    keys = decl.log.keys
    where = " OR ".join(
        "(" + " AND ".join(f"{k} = ?" for k in keys) + ")" for _ in rows
    )
    params = [r[k] for r in rows for k in keys]
    present = {tuple(r[k] for k in keys) for r in _current(db, decl, where, params)}
    return _append(
        db, decl, [r for r in rows if tuple(r[k] for k in keys) not in present], op
    )


def _set_columns(
    db, decl: TableDecl, where: str, params: list, values: dict, op: str
) -> int:
    """What ``UPDATE <decl> SET values WHERE where`` did: append each matching
    current row with *values* in place. No match, no write. Returns rows
    appended (an unchanged row is skipped)."""
    rows = _current(db, decl, where, params)
    return _append(db, decl, [{**r, **values} for r in rows], op)


def _pipeline_row(pipeline_id: str, name: str, hidden: bool = False) -> dict:
    return {"pipeline_id": pipeline_id, "name": name, "hidden": bool(hidden)}


def _hypothesis_row(pipeline_id: str) -> dict:
    """A freshly tagged hypothesis: every field at its empty value."""
    return {
        "pipeline_id": pipeline_id,
        "research_question": "",
        "hypothesis_statement": "",
        "evidence_for": "[]",
        "evidence_against": "[]",
    }


#: Key in ``DuckConnection.open_memo``: the root pipeline and hypothesis
#: rows are known to exist on this open (``_seed_root``).
_ROOT_SEEDED = "scistack_gui.pipeline_store.root_seeded"


def _seed_root(db) -> None:
    """The starter rows: the root scope always exists, and is the default
    hypothesis, tagged the same as any other. Skipped for a database opened
    to receive a bundle import (``db.starter_rows`` False, owned by
    ``scidb.configure_database``; plan D13): the bundle carries its own
    root pipeline, and ``table_copy.load`` refuses a table holding rows.
    One read for both; a write only on first use (append-only, WP A3)."""
    if not getattr(db, "starter_rows", True):
        logger.debug("[pipeline_store] root seed skipped: database opened for an import")
        return
    duck = _duck(db)
    # Once both rows are seen, they stay for as long as the file is open:
    # remembered in the connection's open_memo (its one owner) and forgotten
    # by _remove on any pipeline or hypothesis removal. Before 2026-12-08 this
    # read ran on every _ensure_tables call, 19 times per canvas build
    # (.claude/plan-get-pipeline-perf.md).
    memo = getattr(duck, "open_memo", None)
    if isinstance(memo, dict) and memo.get(_ROOT_SEEDED):
        return
    seeded = duck.fetchone(
        "SELECT (SELECT count(*) FROM _pipelines WHERE pipeline_id = ?), "
        "(SELECT count(*) FROM _hypotheses WHERE pipeline_id = ?)",
        [ROOT_SCOPE, ROOT_SCOPE],
    )
    if not seeded[0]:
        _append(db, PIPELINES, [_pipeline_row(ROOT_SCOPE, ROOT_SCOPE)], "seed root")
    if not seeded[1]:
        _append(db, HYPOTHESES, [_hypothesis_row(ROOT_SCOPE)], "seed root")
    if isinstance(memo, dict) and not duck.in_transaction:
        memo[_ROOT_SEEDED] = True


def _ensure_tables(db) -> None:
    """Create pipeline tables if they don't already exist, each with its
    final schema (no migrations — see the module docstring)."""
    tables.ensure(_duck(db), "_pipeline_nodes")
    # Node config (schemaSelection / schemaLevel / whereFilters / runOptions)
    # keyed by node_id, deliberately NOT a column on _pipeline_nodes.
    #
    # _pipeline_nodes holds MANUALLY PLACED nodes, and merge_manual_nodes
    # graduates those rows into DB-derived nodes as functions acquire history.
    # Config stored there is therefore reachable only while a node has never
    # run; writing config for a graduated node (id `fn__{fn}__{call_id}`)
    # either updates nothing or manufactures a manual-node row that
    # merge_manual_nodes then renders as a duplicate. Before 2026-09-14 it was
    # the former: a bare UPDATE matching zero rows, reported as success, which
    # is why a distribute checkbox never survived a refresh.
    #
    # A table with no lifecycle coupling to node placement has neither
    # problem. See docs/claude/gui-run-options-flow.md.
    tables.ensure(_duck(db), "_node_config")
    tables.ensure(_duck(db), "_pipeline_builtin_functions")
    # Values written in one go by ParameterSettingsPanel's Generate section
    # ("Replace values"), as opposed to added one at a time ("Add value").
    # Purely a DISPLAY grouping: the set collapses to a single compact row,
    # with one checkbox, in both the sidebar list and the canvas node.
    #
    # It lives here rather than in source because source is the flat list of
    # values in three languages, and grouping is not something a pipeline
    # means -- keeping it out of the declaration is what leaves
    # render_parameter/render_parameter_value/render_matlab_parameter,
    # version_keys and MATLAB parity untouched by this feature (CLAUDE.md
    # NOTE 3: only the GUI concern lives in the GUI layer).
    #
    # ONE group per Parameter: "Replace values" replaces every value, so a
    # generation always defines the whole set. Values added afterwards sit
    # alongside it as ordinary rows, which is why param_name is the PK.
    #
    # ``member_values`` holds the members as RENDERED STRINGS -- the same
    # form build_parameter_nodes puts on a node and
    # the hidden-value statements store -- so membership, hidden state
    # and history rows all key alike. (Named ``member_values`` and not
    # ``values`` because VALUES is a SQL keyword and would need quoting at
    # every reference.) ``spec`` is kept as well as the members so the
    # compact repr can be rendered from the generation itself, and so
    # reopening Generate can re-seed its start/end/step inputs.
    #
    # Not scoped by pipeline_id: what a Parameter's values ARE does not vary
    # by scope, the same reasoning as _pipeline_path_input_history below.
    tables.ensure(_duck(db), "_pipeline_parameter_value_groups")
    # Templates a PathInput has been declared with and the GUI has since
    # overwritten. Append-only, never deleted.
    #
    # Run history is attributed to a canvas node by CONTENT-matching the
    # recorded template against the registry (graph_builder.
    # resolve_path_input_name), because PathInput.to_key() serialises only
    # template/root_folder and never the bound name. That content-addressing
    # is CORRECT for provenance and must not change -- it is what keeps two
    # different templates from collapsing into one provenance node. But it
    # means a GUI template edit would otherwise detach every run recorded
    # against the old value. This table is the attribution index for exactly
    # that, written from ONE place: target_file_service, just before a
    # write-back overwrites a template. A template edited directly in source
    # still detaches -- unchanged, pre-existing behaviour for a deliberate
    # hand-edit, and not what this table set out to fix.
    # See docs/claude/entity-editability-model.md Rule 2 (D7).
    #
    # Deliberately NOT scoped by pipeline_id: what a recorded template MEANT
    # does not vary by scope.
    #
    # ``root_folder`` is stored as '' rather than NULL when unset: it is part
    # of the primary key, and a NULL in a PK is both rejected by some engines
    # and never equal to itself, which would silently defeat the ON CONFLICT
    # dedup. Normalised in record_path_input_value/lookup_path_input_name.
    tables.ensure(_duck(db), "_pipeline_path_input_history")
    # PathInput renames — the NAME counterpart of the template history
    # above. Runs record the declared name they were given
    # (_invocation_input.declared_name, F38) and that recorded name wins over
    # a content match, so after a GUI rename every earlier run would name a
    # PathInput that is no longer declared and draw as a ghost node beside
    # the renamed one. Written from ONE place (layout_service.
    # rename_path_input); read through path_input_rename_index and resolved
    # only by graph_builder.resolve_renamed_path_input. Append-only.
    tables.ensure(_duck(db), "_pipeline_path_input_renames")
    # Node redirects: "manual node X was folded into Y" (graduation). The
    # canvas can still hold X for a few seconds after the fold (the build
    # that folded it has not reached the screen), and an edge drawn from X
    # then must land on Y (scistack-debug.log 2026-12-08 11:41:15). Written
    # by graduate_manual_node and rebase_node; followed by resolve_node_redirect.
    tables.ensure(_duck(db), "_pipeline_node_redirects")
    # --- Nested-pipeline scoping (GUI stage) ---
    tables.ensure(_duck(db), "_pipelines")
    tables.ensure(_duck(db), "_pipeline_uses")
    # --- Hypothesis tabs (a hypothesis is a tagged top-level pipeline) ---
    tables.ensure(_duck(db), "_hypotheses")
    _seed_root(db)

    # --- Library-owned pipelines (portability Stage 10) ---
    tables.ensure(_duck(db), "_library_pipelines")

    # The intent store (`_intent`): one table, one shape, for every
    # statement about runs. See docs/claude/intent-and-fact.md and
    # scistack_gui/stores/intent_store.py.
    from scistack_gui.stores import intent_store

    intent_store.ensure_tables(db)

    # `_node_wiring`: which canvas node has run as which wiring — the table
    # that lets a function node's id be ALLOCATED once instead of re-derived
    # from its recorded bindings on every build. Beside `_intent` and never in
    # provenance (intent-and-fact.md §8); see docs/claude/node-identity.md.
    from scistack_gui.stores import node_wiring

    node_wiring.ensure_tables(db)
    # `_adopted`: which recorded nodes/edges/values canvas adoption already
    # stored, so a removed one is never adopted back (services/adoption.py).
    node_wiring.ensure_adopted_table(db)

    # Node positions, the Parameter palette and item notes (formerly the
    # `<name>.layout.json` sidecar; plan-canvas-as-document.md Stage 0a).
    from scistack_gui.stores import layout

    layout.ensure_tables(db)

    # The persisted undo/audit log of GUI edits (history.AUDIT_TABLE).
    from scistack_gui.stores import history

    history.ensure_tables(db)


# ---------------------------------------------------------------------------
# Nodes
# ---------------------------------------------------------------------------


def manual_node_scope(db, node_id: str) -> "str | None":
    """The canvas a manual node was dragged onto, or ``None`` if *node_id*
    is not a manual node. One row, not the whole manual-node map — this is
    on the path of every config read (``intent_store.scope_of_node``).

    Deliberately NOT ``_ensure_tables``: that runs the intent store's one-time
    import, whose node-config importer asks this very question for each
    legacy row — the import would re-enter itself. A database with no
    ``_pipeline_nodes`` yet has no manual nodes, which is the ``None`` answer.
    """
    # Check first rather than catch: DuckDB 2.0 aborts an explicit transaction
    # on any statement error, and this runs inside the scope services' ones.
    if not _duck(db).table_exists("_pipeline_nodes"):
        return None
    row = _duck(db).fetchone(
        "SELECT pipeline_id FROM _pipeline_nodes WHERE node_id = ?", [node_id]
    )
    if row is None:
        return None
    return row[0] or ROOT_SCOPE


def get_manual_nodes(db, pipeline_id: "str | None" = None) -> dict[str, dict]:
    """Return {node_id: {"type", "label", "pipeline_id"[, "config"]}}.

    ``pipeline_id=None`` returns ALL scopes (pre-scoping behavior — every
    existing caller keeps working); pass a scope to filter to one canvas.
    """
    _ensure_tables(db)
    if pipeline_id is None:
        rows = _duck(db).fetchall(
            "SELECT node_id, node_type, label, pipeline_id FROM _pipeline_nodes"
        )
    else:
        rows = _duck(db).fetchall(
            "SELECT node_id, node_type, label, pipeline_id "
            "FROM _pipeline_nodes WHERE pipeline_id = ?",
            [pipeline_id],
        )
    # A manual node's "config" is its _node_config blob plus its intent
    # statements. Overlaying here rather than at each call site keeps every
    # existing consumer (export, copy/paste, graph build) reading one
    # "config" key that means the same thing everywhere -- otherwise each
    # would have to learn about the split and one of them would be missed.
    # Resolved per scope: a manual node's statements are made on the canvas
    # it was dragged onto (intent_store.scope_of_node), so its config is the
    # overlay for THAT scope — one overlay per scope, not one per node.
    overrides_by_scope: dict[str, dict] = {}

    def _overrides(scope: str) -> dict:
        if scope not in overrides_by_scope:
            overrides_by_scope[scope] = get_node_configs(db, scope)
        return overrides_by_scope[scope]

    result = {}
    for row in rows:
        entry: dict = {
            "type": row[1],
            "label": row[2],
            "pipeline_id": row[3] or ROOT_SCOPE,
        }
        overrides = _overrides(entry["pipeline_id"])
        override = overrides.get(row[0])
        if override:
            entry["config"] = override
        result[row[0]] = entry
    return result


def write_builtin_function(db, name: str, language: str) -> None:
    """Persist a manually-declared built-in/library function reference
    (e.g. ``numpy.mean``, MATLAB ``mean``) so it survives registry
    refreshes and server restarts — unlike file-based functions, there's
    no source file on disk to rediscover it from."""
    logger.info(
        "[pipeline_store] write_builtin_function called (name=%r, language=%r)",
        name,
        language,
    )
    _ensure_tables(db)
    _append(
        db, BUILTIN_FUNCTIONS, [{"name": name, "language": language}],
        "write_builtin_function",
    )


def get_builtin_functions(db) -> list[dict]:
    """Return every persisted built-in/library function reference as
    ``[{"name": ..., "language": ...}, ...]``."""
    _ensure_tables(db)
    rows = _duck(db).fetchall("SELECT name, language FROM _pipeline_builtin_functions")
    return [{"name": row[0], "language": row[1]} for row in rows]


def write_manual_node(
    db, node_id: str, node_type: str, label: str, pipeline_id: str = ROOT_SCOPE
) -> None:
    logger.info(
        "[pipeline_store] write_manual_node called (node_id=%r, type=%r, "
        "label=%r, pipeline_id=%r)",
        node_id,
        node_type,
        label,
        pipeline_id,
    )
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    library_lock.check_scope(db, pipeline_id, "adding a node")
    library_lock.check_node(db, node_id, "changing a node")
    logger.info("[pipeline_store] Upserting node into _pipeline_nodes table")
    _upsert_node(db, node_id, node_type, label, pipeline_id)
    logger.info("[pipeline_store] Node written to DuckDB successfully")


def update_node_config(db, node_id: str, config: dict) -> None:
    """Write a node's saved config (schemaSelection, schemaLevel, whereFilters,
    runOptions), keyed by ``node_id``.

    An **upsert** into ``_node_config``, for any node id -- manual
    (``fn__{fn}``) or DB-derived (``fn__{fn}__{call_id}``) alike. It used to be
    a bare ``UPDATE _pipeline_nodes ... WHERE node_id = ?``, which matched zero
    rows for every node that had ever run and reported success anyway; the
    frontend cleared its dirty flag and the setting was gone on the next
    rebuild. See docs/claude/gui-run-options-flow.md.
    """
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    library_lock.check_node(db, node_id, "changing a node's settings")
    logger.info(
        "[pipeline_store] update_node_config (node_id=%r, keys=%s)",
        node_id,
        sorted(config),
    )
    # Aspects that have graduated to the intent store are written THERE and
    # stripped from the blob, so there is exactly one owner per aspect and
    # the two can never disagree. The read paths below put them back for
    # display. See scistack_gui/stores/intent_store.py.
    from scistack_gui.stores import intent_store

    config = intent_store.split_node_config(db, node_id, dict(config))
    _append_config_row(db, node_id, config)


def write_config_blob(db, node_id: str, blob: dict) -> None:
    """Store *blob* as *node_id*'s ``_node_config`` row, as it is: no lock
    check and no intent split. The one writer of ``_node_config`` rows
    (``update_node_config`` and ``step_names.set_step_name`` call it)."""
    _ensure_tables(db)
    _append_config_row(db, node_id, blob)


def _append_config_row(db, node_id: str, blob: dict) -> None:
    """The ``_node_config`` append itself; the caller has ensured the tables
    (``_ensure_tables`` costs ~15 ms, so a save runs it once, not twice)."""
    _append(
        db, NODE_CONFIG, [{"node_id": node_id, "config": json.dumps(blob)}],
        "write_config_blob",
    )


def get_node_config(db, node_id: str) -> dict:
    """One node's saved config, or ``{}``."""
    _ensure_tables(db)
    row = _duck(db).fetchone(
        "SELECT config FROM _node_config WHERE node_id = ?", [node_id]
    )
    config: dict = {}
    if row is not None and row[0]:
        try:
            config = json.loads(row[0]) or {}
        except (ValueError, TypeError):
            logger.warning(
                "[pipeline_store] node %r has unparseable config JSON — ignoring it",
                node_id,
            )
            config = {}
    return _with_graduated_aspects(db, node_id, config)


def _with_graduated_aspects(db, node_id: str, config: dict) -> dict:
    """*config* plus the aspects now stored in ``_intent``.

    The panel reads a node's settings as one blob, and it still does. What
    changed is where each part is kept: an aspect that has graduated is read
    from the intent store and put back here for DISPLAY only — the blob is
    never the source of truth for it again, and nothing writes it back (see
    ``update_node_config``, which strips it on the way in).
    """
    from scistack_gui.stores import intent_store
    from scistack_gui.ids import strip_placement

    # Resolved for the scope the id names (a hypothesis's own statements over
    # root's) — one overlay for one node; the whole-graph readers ask for
    # the whole overlay once (`get_node_configs`).
    scope = intent_store.scope_of_node(db, node_id)
    out = dict(config)
    out.update(intent_store.node_config_overlay(db, scope).get(strip_placement(node_id), {}))
    return out


def get_saved_configs(db, node_ids) -> dict[str, dict]:
    """``{node_id: config}`` for *node_ids*, the stored blob only (no
    graduated aspects). For readers that need a key that never graduates,
    such as an input node's default, without building the intent overlay on
    every edge view."""
    node_ids = list(node_ids)
    if not node_ids:
        return {}
    _ensure_tables(db)
    marks = ", ".join("?" for _ in node_ids)
    out: dict[str, dict] = {}
    for node_id, raw in _duck(db).fetchall(
        f"SELECT node_id, config FROM _node_config WHERE node_id IN ({marks})", node_ids
    ):
        try:
            parsed = json.loads(raw) if raw else {}
        except (ValueError, TypeError):
            logger.warning(
                "[pipeline_store] node %r has unparseable config JSON — ignoring it", node_id
            )
            continue
        if parsed:
            out[node_id] = parsed
    return out


def get_node_configs(db, pipeline_id: "str | None" = None) -> dict[str, dict]:
    """``{node_id: config}`` for every node that has one.

    With *pipeline_id*, the graduated aspects are RESOLVED for that scope
    and keyed by the bare id — what a canvas build wants. Without it they
    come for every scope at once, a hypothesis's own rows keyed
    ``bare::scope`` (``intent_store.node_config_overlay_every_scope``) — for
    the readers that match by function name across the project.
    """
    _ensure_tables(db)
    configs: dict[str, dict] = {}
    for node_id, raw in _duck(db).fetchall("SELECT node_id, config FROM _node_config"):
        if not raw:
            continue
        try:
            parsed = json.loads(raw)
        except (ValueError, TypeError):
            logger.warning(
                "[pipeline_store] node %r has unparseable config JSON — ignoring it",
                node_id,
            )
            continue
        if parsed:
            configs[node_id] = parsed

    # Graduated aspects, merged back in for display — including for nodes
    # that have NO `_node_config` row at all, which is the normal case once
    # an aspect has moved out of the blob entirely.
    from scistack_gui.stores import intent_store

    overlay_by_node = (
        intent_store.node_config_overlay(db, pipeline_id)
        if pipeline_id
        else intent_store.node_config_overlay_every_scope(db)
    )
    for node_id, overlay in overlay_by_node.items():
        configs.setdefault(node_id, {}).update(overlay)

    logger.debug("[pipeline_store] loaded config for %d node(s)", len(configs))
    return configs


def delete_node(db, node_id: str) -> None:
    logger.info("[pipeline_store] delete_node called (node_id=%r)", node_id)
    from scistack_gui.stores import library_lock

    library_lock.check_node(db, node_id, "removing a node")
    _remove(db, NODES, [{"node_id": node_id}], "delete_node")
    logger.info("[pipeline_store] Node removed from _pipeline_nodes (tombstoned)")


def manual_node_row(db, node_id: str) -> "tuple[str, str] | None":
    """``(node_type, pipeline_id)`` of the row stored under exactly *node_id*.

    A folded entity's row is under its bare id while the canvas calls it
    ``{bare}::{scope}`` (:func:`graduate_manual_node`), so a caller holding a
    placed id must ask for the bare one too.
    """
    row = _duck(db).fetchone(
        "SELECT node_type, pipeline_id FROM _pipeline_nodes WHERE node_id = ?",
        [node_id],
    )
    return None if row is None else (row[0], row[1] or ROOT_SCOPE)


def move_pipeline_use_parent(db, use_id: str, new_parent_pipeline_id: str) -> None:
    """Move an existing pipeline-node PLACEMENT to a new parent scope
    (extract-to-submodule regrouping a selection that includes one).

    A placed pipeline node's rendering scope is ``_pipeline_uses.
    parent_pipeline_id`` (see services/graph_service.py's ``build_graph`` docstring
    — pipelineNode entries come from ``scope_service.build_pipeline_nodes``,
    driven by this column), NOT its ``_pipeline_nodes.pipeline_id`` — the
    two must move together (pair with move_node_scope) or the node ends up
    inconsistent: present in the new scope's node list but still rendered
    as a use of the old parent.
    """
    from scistack_gui.stores import library_lock

    library_lock.check_scope(db, _use_parent(db, use_id), "moving a submodule out")
    library_lock.check_scope(db, new_parent_pipeline_id, "moving a submodule in")
    _set_columns(
        db, USES, "use_id = ?", [use_id],
        {"parent_pipeline_id": new_parent_pipeline_id}, "move_pipeline_use_parent",
    )


def move_node_scope(db, node_id: str, new_pipeline_id: str) -> None:
    """Move an existing node's scope (extract-to-submodule).

    A no-op if ``node_id`` has no ``_pipeline_nodes`` row (a pure
    DB-derived node whose scope is entirely position-based — the caller
    also moves its saved position, which is what actually re-scopes it).
    """
    from scistack_gui.stores import library_lock

    library_lock.check_node(db, node_id, "moving a node out")
    library_lock.check_scope(db, new_pipeline_id, "moving a node in")
    _set_columns(
        db, NODES, "node_id = ?", [node_id], {"pipeline_id": new_pipeline_id},
        "move_node_scope",
    )


@_library_lock.internal
def rename_edge_endpoints(db, old_id: str, new_id: str) -> None:
    """Rewrite any manual edges referencing old_id to point to new_id
    instead of becoming dangling — shared by graduation and by re-keying
    an already-placement-qualified node moved to a new scope (extraction).
    """
    from scistack_gui.stores import intent_store

    intent_store.rename_edge_endpoints(db, old_id, new_id)


@_library_lock.internal
def migrate_node_config(db, old_id: str, new_id: str) -> dict:
    """Move a node's saved settings from *old_id* to *new_id* — the third
    thing graduation has to carry across, beside position and edges.

    Sources: the ``_node_config`` rows whose bare id is *old_id*'s (a fresh
    node's config is usually keyed bare, sometimes ``::scope``-qualified).
    The merged result is written OVER whatever *new_id* already has — the
    fresh node's settings win: the realistic route to a conflict is a wired
    fresh node the user configured and ran, whose settings produced the very
    history it graduates into, so after graduation the node must run the way
    it just ran (``.claude/plan-graduation-config-migration.md``). Values
    that get replaced are logged verbatim, so nothing is silently gone.

    The migrated ``_node_config`` row(s) are renamed away: this is a move —
    the content lives on under *new_id* — and leaving the source row would
    keep ``apply_placement_configs``' orphan WARN firing forever for a
    setting that did rehydrate.

    Returns ``{"moved": [keys], "replaced": {key: previous_value}}``; both
    empty when there was nothing to move.
    """
    from scistack_gui.ids import strip_placement

    _ensure_tables(db)
    old_bare = strip_placement(old_id)

    def _parse(raw, label):
        if not raw:
            return {}
        try:
            return json.loads(raw) or {}
        except (ValueError, TypeError):
            logger.warning(
                "[pipeline_store] %s has unparseable config JSON — not migrated", label
            )
            return {}

    merged: dict = {}
    source_rows: list[str] = []
    for nid, raw in _duck(db).fetchall("SELECT node_id, config FROM _node_config"):
        if strip_placement(nid) != old_bare:
            continue
        source_rows.append(nid)
    # Bare first, qualified after, so a scope-specific save wins over a bare one.
    for nid in sorted(source_rows, key=lambda n: (n != old_bare, n)):
        raw = _duck(db).fetchone(
            "SELECT config FROM _node_config WHERE node_id = ?", [nid]
        )
        merged.update(_parse(raw[0] if raw else None, f"config row {nid!r}"))

    if not merged:
        logger.debug(
            "[pipeline_store] graduation %s -> %s: no saved config to move",
            old_id,
            new_id,
        )
        return {"moved": [], "replaced": {}}

    target = get_node_config(db, new_id)
    replaced = {k: target[k] for k in merged if k in target and target[k] != merged[k]}
    update_node_config(db, new_id, {**target, **merged})
    _remove(db, NODE_CONFIG, [{"node_id": nid} for nid in source_rows], "migrate_node_config")

    logger.info(
        "[pipeline_store] graduation: config keys %s moved from %s to %s",
        sorted(merged),
        old_id,
        new_id,
    )
    if replaced:
        logger.info(
            "[pipeline_store] graduation: %s's previous values replaced by the "
            "fresh node's — previous: %s",
            new_id,
            replaced,
        )
    return {"moved": sorted(merged), "replaced": replaced}


@_library_lock.internal
def graduate_manual_node(db, old_id: str, new_id: str) -> None:
    """Remove the manual node entry for old_id (the DB-derived node takes over).

    Also rewrites any manual edges that reference old_id so they point to
    new_id instead of becoming dangling, and moves the node's saved config
    across (migrate_node_config — before the row delete, which would take
    the legacy config column with it).
    """
    migrate_node_config(db, old_id, new_id)
    # The same move, for every aspect that has graduated to the intent store
    # — ONE call rather than one migration per table, which is the point of
    # keying statements by a subject rather than by whatever id a table
    # happened to use.
    from scistack_gui.stores import intent_store

    intent_store.rekey_subject(db, old_id, new_id)
    # …and for the wiring associations, which are keyed by node id too. A
    # manual node that was RUN before it graduated has a dispatch record
    # (D-2026-09-22-2); leaving it behind would strand the one row that says
    # which wiring this node means, and the next build would re-mint a second
    # node for it (docs/claude/node-identity.md).
    from scistack_gui.stores import node_wiring

    node_wiring.rekey_node(db, old_id, new_id)
    # The canvas is a document (plan-canvas-as-document Stage 3): a node is
    # drawn only if it is a stored row. Folding a hand-placed entity box into
    # its canonical node must therefore leave the canonical node a row of its
    # own, or the fold would take the node off the canvas. An existing row
    # (adopted, or folded into before) is left as it is.
    from scistack_gui.ids import strip_placement

    row = _duck(db).fetchone(
        "SELECT node_type, label, pipeline_id FROM _pipeline_nodes WHERE node_id = ?",
        [old_id],
    )
    canonical = str(strip_placement(new_id))
    if row is not None:
        created = _duck(db).fetchone(
            "SELECT 1 FROM _pipeline_nodes WHERE node_id = ?", [canonical]
        ) is None
        if created:
            _upsert_node(db, canonical, row[0], row[1], row[2] or ROOT_SCOPE)
        logger.info(
            "[pipeline_store] folded %s into %s (%s)",
            old_id,
            canonical,
            "canonical row created" if created else "canonical row already stored",
        )
    _remove(db, NODES, [{"node_id": old_id}], "graduate_manual_node")
    rename_edge_endpoints(db, old_id, new_id)
    # The edges stored so far now name new_id; one drawn from old_id by a
    # canvas that has not seen this fold yet is re-pointed when it arrives.
    record_node_redirect(db, old_id, new_id)


def record_node_redirect(db, old_id: str, new_id: str) -> None:
    """Remember that node *old_id* is now *new_id*. Called from the two places
    a stored node changes id: :func:`graduate_manual_node` (folded into
    another) and :func:`rebase_node` (re-keyed)."""
    _ensure_tables(db)
    _duck(db).execute(
        "INSERT INTO _pipeline_node_redirects (old_id, new_id) VALUES (?, ?)",
        [old_id, new_id],
    )
    logger.info("[pipeline_store] recorded node redirect %s -> %s", old_id, new_id)


#: Redirect hops followed before giving up (a cycle would be a bug).
_MAX_REDIRECT_HOPS = 10


def resolve_node_redirect(db, node_id: str) -> str:
    """*node_id*, or the node it was folded into or re-keyed to when it is no
    longer a stored node. Follows a chain (X folded into Y, Y into Z); the latest
    redirect of an id wins. An id that is a stored node now is never
    redirected, so a redirect can never take an edge off a live node."""
    _ensure_tables(db)
    current = node_id
    seen = [current]
    for _ in range(_MAX_REDIRECT_HOPS):
        if _duck(db).fetchone(
            "SELECT 1 FROM _pipeline_nodes WHERE node_id = ?", [current]
        ) is not None:
            break
        row = _duck(db).fetchone(
            "SELECT new_id FROM _pipeline_node_redirects WHERE old_id = ? "
            "ORDER BY redirected_at DESC, rowid DESC LIMIT 1",
            [current],
        )
        if row is None:
            break
        current = row[0]
        if current in seen:
            logger.warning("[pipeline_store] node redirect cycle: %s", seen + [current])
            return node_id
        seen.append(current)
    if current != node_id:
        logger.info(
            "[pipeline_store] node %s has another id now; following redirect(s) %s",
            node_id,
            " -> ".join(seen),
        )
    return current


def removed_node_ids(db, node_ids) -> set:
    """The ids in *node_ids* whose node row was stored and then removed
    (graduation, glue removal, a cleared pipeline...). A placement suffix is
    ignored: ``x::main`` is removed when the row ``x`` is. A node never
    stored (or stored again since) is not in the result."""
    from scistack_gui.ids import strip_placement

    _ensure_tables(db)
    ids = list(node_ids)
    bare = {nid: str(strip_placement(nid)) for nid in ids if nid}
    assert NODES.log is not None
    gone = append_log.removed_keys(_duck(db), NODES.log, sorted(set(bare.values())))
    return {nid for nid, b in bare.items() if b in gone}


@_library_lock.internal
def rebase_node(db, old_bare: str, new_bare: str, new_label: "str | None" = None) -> dict:
    """Move every piece of DB-held GUI state keyed by the canonical node id
    *old_bare* — at EVERY placement — onto *new_bare*, keeping each
    ``::scope`` suffix. What a rename needs, because a PathInput's node id
    embeds its declared name (``ids.path_input_node_id``).

    Not graduation: graduation folds ONE manual placement into a DB-derived
    node and merges configs (:func:`graduate_manual_node`); this renames a
    canonical id, so each placement keeps its own rows as they are.

    ``new_label`` also rewrites the label of the ``_pipeline_nodes`` rows
    it moves (and of still-ungraduated manual rows — ``pathInput__OLD__abc``
    — whose label is the old name, so they graduate onto the new node).
    Layout positions are moved by ``layout.rebase_node_positions``. Returns per-store counts, for the log.

    Each moved node leaves a redirect: a canvas drawn before the move still
    names the old id until it refreshes. (A placed ``plot_`` node opened in
    Plot Studio right after its first Run was "not a function node this GUI
    recognises", 2026-12-16.)
    """
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import node_wiring
    from scistack_gui.domain.graph_builder import connection_id
    from scistack_gui.ids import strip_placement

    _ensure_tables(db)
    old_bare, new_bare = str(strip_placement(old_bare)), str(strip_placement(new_bare))
    counts = {"nodes": 0, "configs": 0, "statements": 0, "wiring": 0,
              "edges": 0, "hidden_edges": 0}
    if old_bare == new_bare:
        return counts

    def _rebased(nid: str) -> "str | None":
        return intent_store._rebase(nid, old_bare, new_bare)

    # A rekey is remove(old key) + append(new key), in one transaction. A new
    # id that already has a row keeps it (the old ON CONFLICT DO NOTHING).
    def _rekey(decl: TableDecl, relabel: bool) -> int:
        current = {r["node_id"]: r for r in _current(db, decl)}
        final = dict(current)
        moved = 0
        for nid, row in current.items():
            new_id = _rebased(nid)
            if new_id is None:
                continue
            final.pop(nid, None)
            if new_id not in final:
                new_row = {**row, "node_id": new_id}
                if relabel and new_label:
                    new_row["label"] = new_label
                final[new_id] = new_row
            moved += 1
        with _duck(db).transaction(f"rebase {decl.name}"):
            _remove(db, decl, [{"node_id": k} for k in current if k not in final], "rebase_node")
            _append(
                db, decl, [r for k, r in final.items() if current.get(k) != r], "rebase_node"
            )
        return moved

    moved = [(r["node_id"], _rebased(r["node_id"])) for r in _current(db, NODES)]
    counts["nodes"] = _rekey(NODES, relabel=True)
    for old_id, new_id in moved:
        if new_id is not None:
            record_node_redirect(db, old_id, new_id)
    counts["configs"] = _rekey(NODE_CONFIG, relabel=False)

    counts["statements"] = intent_store.rekey_subject(db, old_bare, new_bare)
    counts["wiring"] = node_wiring.rekey_node(db, old_bare, new_bare)
    counts["edges"] = intent_store.rebase_edge_endpoints(db, old_bare, new_bare)
    manual_nodes = get_manual_nodes(db)
    counts["hidden_edges"] = intent_store.rebase_hidden_edges(
        db,
        old_bare,
        new_bare,
        lambda source, target, target_handle: connection_id(
            source, target, target_handle, manual_nodes
        ),
    )
    logger.info("[pipeline_store] rebase_node %s -> %s: %s", old_bare, new_bare, counts)
    return counts


@_library_lock.internal
def relabel_manual_nodes(db, node_type: str, old_label: str, new_label: str) -> int:
    """Rewrite the label of manual rows of *node_type* still labelled
    *old_label* — the ungraduated ``{prefix}__{label}__{rand}`` rows
    :func:`rebase_node` cannot find by id. Their label is what graduation
    matches on (``graph_builder.merge_manual_nodes``)."""
    _ensure_tables(db)
    rows = _current(db, NODES, "node_type = ? AND label = ?", [node_type, old_label])
    _append(db, NODES, [{**r, "label": new_label} for r in rows], "relabel_manual_nodes")
    return len(rows)


# ---------------------------------------------------------------------------
# Edges
# ---------------------------------------------------------------------------


def get_manual_edges(db) -> list[dict]:
    """Return all manual edges as a list of dicts (the `wiring` aspect of the
    intent store — `_pipeline_edges` no longer owns them)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.manual_edges(db)


def write_manual_edge(db, edge: dict) -> None:
    logger.info(
        "[pipeline_store] write_manual_edge called (edge_id=%r, source=%r, target=%r, source_handle=%r, target_handle=%r)",
        edge.get("id"),
        edge.get("source"),
        edge.get("target"),
        edge.get("sourceHandle") or edge.get("source_handle"),
        edge.get("targetHandle") or edge.get("target_handle"),
    )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.write_manual_edge(db, edge)
    logger.info("[pipeline_store] Edge written as a wiring statement")


def delete_manual_edge(db, edge_id: str) -> None:
    logger.info("[pipeline_store] delete_manual_edge called (edge_id=%r)", edge_id)
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.delete_manual_edge(db, edge_id)
    logger.info("[pipeline_store] Edge statement deleted")


# ---------------------------------------------------------------------------
# Pending constants
# ---------------------------------------------------------------------------


def add_pending_constant(db, const_name: str, value: str) -> None:
    logger.info(
        "[pipeline_store] add_pending_constant called (const_name=%r, value=%r)",
        const_name,
        value,
    )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.add_pending_constant(db, const_name, value)
    logger.info("[pipeline_store] Pending constant added as a constants statement")


def remove_pending_constant(db, const_name: str, value: str) -> None:
    logger.info(
        "[pipeline_store] remove_pending_constant called (const_name=%r, value=%r)",
        const_name,
        value,
    )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.remove_pending_constant(db, const_name, value)
    logger.info("[pipeline_store] Pending constant statement removed")


def get_pending_constants(db) -> dict[str, set[str]]:
    """Return {constant_name: {value, ...}} for all pending constant values
    (the `constants` aspect of the intent store)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.pending_constants(db)


def get_stated_constants(db) -> dict[str, set[str]]:
    """``{Parameter: {value}}`` that are part of the canvas document but no
    longer pending (``intent_store.CONSTANT_STATED``)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.stated_constants(db)


def promote_pending_constant(db, const_name: str, value: str) -> None:
    """Pending → stated, once the value has run everywhere it is used."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.promote_pending_constant(db, const_name, value)
    logger.info(
        "[pipeline_store] pending value %s=%s has run everywhere it is used; "
        "it is now a stated value of the Parameter",
        const_name,
        value,
    )


# ---------------------------------------------------------------------------
# Pipelines (nested-pipeline scopes)
# ---------------------------------------------------------------------------


def list_pipelines(db) -> list[dict]:
    """All VISIBLE pipeline scopes: [{"pipeline_id", "name"}], root first.
    Hidden pipelines (see hide_pipeline) are excluded — use
    list_hidden_pipelines for those."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT pipeline_id, name FROM _pipelines WHERE NOT hidden "
        "ORDER BY (pipeline_id != ?), name",
        [ROOT_SCOPE],
    )
    return [{"pipeline_id": r[0], "name": r[1]} for r in rows]


def list_all_pipelines(db) -> list[dict]:
    """Every pipeline scope regardless of hidden state:
    [{"pipeline_id", "name", "hidden"}], root first. Used where a name
    collision must be avoided against hidden pipelines too (see
    ``list_pipelines``'s docstring and ``create_pipeline``'s uniqueness
    check, which already does this)."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT pipeline_id, name, hidden FROM _pipelines "
        "ORDER BY (pipeline_id != ?), name",
        [ROOT_SCOPE],
    )
    return [{"pipeline_id": r[0], "name": r[1], "hidden": bool(r[2])} for r in rows]


def get_pipeline(db, pipeline_id: str) -> "dict | None":
    """Single pipeline scope by id, regardless of hidden state —
    {"pipeline_id", "name", "hidden"}, or None if no such pipeline
    exists locally."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT pipeline_id, name, hidden FROM _pipelines WHERE pipeline_id = ?",
        [pipeline_id],
    )
    if not rows:
        return None
    r = rows[0]
    return {"pipeline_id": r[0], "name": r[1], "hidden": bool(r[2])}


def create_pipeline(db, name: str, pipeline_id: "str | None" = None) -> str:
    """Create a new (empty) pipeline scope; returns its pipeline_id.

    ``pipeline_id``: explicit id to use instead of minting a fresh one —
    used by pipeline import to PRESERVE a document's portable identity
    (see ``portability_service._resolve_pipeline``) rather than always
    generating a new one. Defaults to minting fresh, as before.
    """
    _ensure_tables(db)
    name = str(name).strip()
    if not name:
        raise ValueError("pipeline name must be non-empty")
    # Names are NOT unique (user decision 2026-10-01). A pipeline is keyed by
    # its pipeline_id everywhere (edges, placements, hides, config, compiled
    # pipelines, export file names carry a timestamp), so the name is only a
    # label. Reserving names, hidden ones included, meant "main copy" could
    # never be made again after it was deleted. rename_pipeline never checked.
    pipeline_id = pipeline_id or f"pipe_{uuid.uuid4().hex[:12]}"
    # An id is created once: the old primary key refused a second row, and
    # an append would silently overwrite the first.
    if _current(db, PIPELINES, "pipeline_id = ?", [pipeline_id]):
        raise ValueError(f"pipeline {pipeline_id!r} already exists")
    _append(db, PIPELINES, [_pipeline_row(pipeline_id, name)], "create_pipeline")
    logger.info("[pipeline_store] create_pipeline: '%s' -> %s", name, pipeline_id)
    return pipeline_id


def rename_pipeline(db, pipeline_id: str, name: str) -> None:
    """Rename any pipeline scope, including the root — 'main' is just the
    default hypothesis, not a special scratch scope (see module docstring)."""
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    library_lock.check_scope(db, pipeline_id, "renaming")
    name = str(name).strip()
    if not name:
        raise ValueError("pipeline name must be non-empty")
    with _duck(db).transaction("rename pipeline"):
        _set_columns(
            db, PIPELINES, "pipeline_id = ?", [pipeline_id], {"name": name},
            "rename_pipeline",
        )
        # Pipeline-node labels on parent canvases display the child's name.
        _set_columns(
            db, NODES,
            "node_id IN (SELECT use_id FROM _pipeline_uses WHERE child_pipeline_id = ?)",
            [pipeline_id], {"label": name}, "rename_pipeline",
        )


def _hard_delete_pipeline(db, pipeline_id: str) -> None:
    """Internal-only, REAL delete of a pipeline scope and its contents.

    Not the user-facing "delete" operation (see hide_pipeline for that —
    per project ethos, user-facing removal never deletes data). This exists
    only to roll back a pipeline that never became valid, e.g.
    duplicate_pipeline's post-copy compile-sanity-check failure: there is no
    user-visible content to preserve, so a real delete is correct here.
    """
    _ensure_tables(db)
    node_rows = _duck(db).fetchall(
        "SELECT node_id FROM _pipeline_nodes WHERE pipeline_id = ?",
        [pipeline_id],
    )
    node_ids = [r[0] for r in node_rows]
    from scistack_gui.stores import intent_store

    for nid in node_ids:
        intent_store.delete_edges_touching(db, nid)
    # Tombstones, not deletes: the rows' history stays (plan D1).
    op = "_hard_delete_pipeline"
    with _duck(db).transaction("hard delete pipeline"):
        _remove(db, NODES, [{"node_id": nid} for nid in node_ids], op)
        uses = _current(db, USES, "parent_pipeline_id = ?", [pipeline_id])
        _remove(db, USES, [{"use_id": u["use_id"]} for u in uses], op)
        _remove(db, PIPELINES, [{"pipeline_id": pipeline_id}], op)
    logger.info(
        "[pipeline_store] _hard_delete_pipeline: %s (%d node(s) removed)",
        pipeline_id,
        len(node_ids),
    )


def hide_pipeline(db, pipeline_id: str) -> None:
    """Hide a pipeline scope (user-facing "delete") without touching its
    contents — never delete data, per project ethos (see hide_node/
    hide_edge/hide_combo for the same pattern at node/edge granularity).

    Refuses any pipeline still placed on another canvas (remove those
    pipeline nodes first — fail fast beats a canvas silently pointing at
    invisible content) and refuses to hide the last remaining VISIBLE
    pipeline — 'main' has no special protection beyond that; it is simply
    the default hypothesis (see module docstring). Positions are left
    intact so unhide_pipeline fully restores the canvas.
    """
    _ensure_tables(db)
    consumers = _duck(db).fetchall(
        "SELECT p.name FROM _pipeline_uses u JOIN _pipelines p "
        "ON p.pipeline_id = u.parent_pipeline_id WHERE u.child_pipeline_id = ?",
        [pipeline_id],
    )
    if consumers:
        names = sorted({r[0] for r in consumers})
        raise ValueError(
            f"pipeline is still used by {names} — remove those pipeline nodes first"
        )
    visible_count = _duck(db).fetchall(
        "SELECT COUNT(*) FROM _pipelines WHERE NOT hidden"
    )[0][0]
    if visible_count <= 1:
        raise ValueError("cannot hide the last remaining pipeline")
    _set_columns(
        db, PIPELINES, "pipeline_id = ?", [pipeline_id], {"hidden": True}, "hide_pipeline"
    )
    logger.info("[pipeline_store] hide_pipeline: %s", pipeline_id)


def unhide_pipeline(db, pipeline_id: str) -> None:
    _ensure_tables(db)
    _set_columns(
        db, PIPELINES, "pipeline_id = ?", [pipeline_id], {"hidden": False},
        "unhide_pipeline",
    )
    logger.info("[pipeline_store] unhide_pipeline: %s", pipeline_id)


def list_hidden_pipelines(db) -> list[dict]:
    """Hidden pipelines: [{"pipeline_id", "name", "is_hypothesis"}] — the
    restore panel's data (both the hypothesis-tab strip and the plain
    Submodules list draw from this same set)."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT p.pipeline_id, p.name, h.pipeline_id IS NOT NULL "
        "FROM _pipelines p LEFT JOIN _hypotheses h ON h.pipeline_id = p.pipeline_id "
        "WHERE p.hidden ORDER BY p.name"
    )
    return [
        {"pipeline_id": r[0], "name": r[1], "is_hypothesis": bool(r[2])}
        for r in rows
    ]


# ---------------------------------------------------------------------------
# Pipeline uses (pipeline-as-node edges between scopes)
# ---------------------------------------------------------------------------


def pipelines_inside(db, start_id: str) -> set:
    """Pipeline ids reachable from start_id through _pipeline_uses edges: every
    submodule placed on it, at any depth (start_id itself not included). The
    one owner of "what a pipeline contains": the placement cycle check and the
    left panel's pipeline membership (scope_service.pipeline_members)."""
    reachable: set = set()
    frontier = [start_id]
    while frontier:
        current = frontier.pop()
        rows = _duck(db).fetchall(
            "SELECT child_pipeline_id FROM _pipeline_uses WHERE parent_pipeline_id = ?",
            [current],
        )
        for (child,) in rows:
            if child not in reachable:
                reachable.add(child)
                frontier.append(child)
    return reachable


def add_pipeline_use(
    db,
    parent_pipeline_id: str,
    child_pipeline_id: str,
    binding: "dict | None" = None,
    *,
    use_id: "str | None" = None,
) -> str:
    """Place ``child`` as a pipeline NODE on ``parent``'s canvas.

    One _pipeline_uses row + one canvas node whose node_id IS the use_id
    (same child twice = two nodes; bindings live on the use edge — G1).
    Rejects cycles at creation (mirrors scidb's PipelineCycleError).
    Returns the use_id. *use_id*: a derived id instead of a fresh one (a
    library pipeline's own submodules, ``ids.library_use_id``).
    """
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    library_lock.check_scope(db, parent_pipeline_id, "placing a submodule")
    known = {p["pipeline_id"] for p in list_pipelines(db)}
    for pid in (parent_pipeline_id, child_pipeline_id):
        if pid not in known:
            raise ValueError(f"unknown pipeline_id '{pid}'")
    if child_pipeline_id == parent_pipeline_id or parent_pipeline_id in pipelines_inside(
        db, child_pipeline_id
    ):
        raise ValueError(
            f"placing this pipeline would create a dependency cycle "
            f"('{child_pipeline_id}' already reaches '{parent_pipeline_id}')"
        )
    use_id = use_id or f"use_{uuid.uuid4().hex[:12]}"
    # A use id is placed once (the old primary key refused a second row).
    if _current(db, USES, "use_id = ?", [use_id]):
        raise ValueError(f"pipeline use {use_id!r} already exists")
    _append(
        db, USES,
        [{
            "use_id": use_id,
            "parent_pipeline_id": parent_pipeline_id,
            "child_pipeline_id": child_pipeline_id,
            "binding_json": json.dumps(binding or {}),
        }],
        "add_pipeline_use",
    )
    child_name = next(
        p["name"] for p in list_pipelines(db) if p["pipeline_id"] == child_pipeline_id
    )
    _upsert_node(db, use_id, "pipelineNode", child_name, parent_pipeline_id)
    logger.info(
        "[pipeline_store] add_pipeline_use: '%s' placed on '%s' "
        "(use_id=%s, binding=%s)",
        child_pipeline_id,
        parent_pipeline_id,
        use_id,
        binding or {},
    )
    return use_id


def remove_pipeline_use(db, use_id: str) -> None:
    """Remove a pipeline node: the use row, its canvas node, its edges."""
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    library_lock.check_scope(db, _use_parent(db, use_id), "removing a submodule")
    _remove(db, USES, [{"use_id": use_id}], "remove_pipeline_use")
    _remove(db, NODES, [{"node_id": use_id}], "remove_pipeline_use")
    from scistack_gui.stores import intent_store

    intent_store.delete_edges_touching(db, use_id)
    logger.info("[pipeline_store] remove_pipeline_use: %s", use_id)


def _use_parent(db, use_id: str) -> "str | None":
    row = _duck(db).fetchone(
        "SELECT parent_pipeline_id FROM _pipeline_uses WHERE use_id = ?", [use_id]
    )
    return row[0] if row else None


def get_pipeline_uses(db, parent_pipeline_id: "str | None" = None) -> list[dict]:
    """Use edges: [{"use_id", "parent_pipeline_id", "child_pipeline_id",
    "binding"}] — all of them, or one parent's."""
    _ensure_tables(db)
    if parent_pipeline_id is None:
        rows = _duck(db).fetchall(
            "SELECT use_id, parent_pipeline_id, child_pipeline_id, "
            "binding_json FROM _pipeline_uses"
        )
    else:
        rows = _duck(db).fetchall(
            "SELECT use_id, parent_pipeline_id, child_pipeline_id, "
            "binding_json FROM _pipeline_uses WHERE parent_pipeline_id = ?",
            [parent_pipeline_id],
        )
    result = []
    for use_id, parent_id, child_id, binding_json in rows:
        try:
            binding = json.loads(binding_json) if binding_json else {}
        except (json.JSONDecodeError, TypeError):
            binding = {}
        result.append(
            {
                "use_id": use_id,
                "parent_pipeline_id": parent_id,
                "child_pipeline_id": child_id,
                "binding": binding,
            }
        )
    return result


def set_use_child(db, use_id: str, child_pipeline_id: str, child_name: str) -> None:
    """Point a placement at another pipeline. Same use id, so its position,
    binding and outer edges stay."""
    _ensure_tables(db)
    from scistack_gui.stores import library_lock

    parent = _use_parent(db, use_id)
    library_lock.check_scope(db, parent, "changing a submodule")
    _set_columns(
        db, USES, "use_id = ?", [use_id], {"child_pipeline_id": child_pipeline_id},
        "set_use_child",
    )
    _upsert_node(db, use_id, "pipelineNode", child_name, parent)
    logger.info("[pipeline_store] set_use_child: %s -> %s", use_id, child_pipeline_id)


def update_use_binding(db, use_id: str, binding: dict) -> None:
    """Replace a use edge's binding ({key_map, params, iterate} subset)."""
    _ensure_tables(db)
    allowed = {"key_map", "params", "iterate"}
    unknown = set(binding) - allowed
    if unknown:
        raise ValueError(
            f"unknown binding key(s) {sorted(unknown)} — allowed: {sorted(allowed)}"
        )
    from scistack_gui.stores import library_lock

    # The binding of a placement ON the project's canvas is the project's to
    # set; only a submodule placed INSIDE a library pipeline is refused.
    library_lock.check_scope(db, _use_parent(db, use_id), "changing a submodule binding")
    _set_columns(
        db, USES, "use_id = ?", [use_id], {"binding_json": json.dumps(binding)},
        "update_use_binding",
    )
    logger.info("[pipeline_store] update_use_binding: %s -> %s", use_id, binding)


# ---------------------------------------------------------------------------
# Hypotheses (tagged top-level pipelines, rendered as tabs)
# ---------------------------------------------------------------------------


def _loads_list(raw: "str | None") -> list:
    try:
        return json.loads(raw) if raw else []
    except (json.JSONDecodeError, TypeError):
        return []


def list_hypotheses(db) -> list[dict]:
    """VISIBLE hypothesis-tagged pipelines, root first: [{"pipeline_id",
    "name", "research_question", "hypothesis_statement", "evidence_for",
    "evidence_against"}]. Hidden ones (see hide_pipeline) are excluded —
    their _hypotheses metadata row is left untouched so unhide_pipeline
    brings the tab back with research question/evidence intact."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT p.pipeline_id, p.name, h.research_question, "
        "h.hypothesis_statement, h.evidence_for, h.evidence_against "
        "FROM _hypotheses h JOIN _pipelines p ON p.pipeline_id = h.pipeline_id "
        "WHERE NOT p.hidden ORDER BY (p.pipeline_id != ?), p.name",
        [ROOT_SCOPE],
    )
    return [
        {
            "pipeline_id": pipeline_id,
            "name": name,
            "research_question": question or "",
            "hypothesis_statement": statement or "",
            "evidence_for": _loads_list(ev_for),
            "evidence_against": _loads_list(ev_against),
        }
        for pipeline_id, name, question, statement, ev_for, ev_against in rows
    ]


def tag_as_hypothesis(db, pipeline_id: str) -> None:
    """Tag an EXISTING pipeline as a hypothesis (e.g. after duplicating
    one) — a no-op if it's already tagged."""
    _ensure_tables(db)
    _add_if_absent(db, HYPOTHESES, [_hypothesis_row(pipeline_id)], "tag_as_hypothesis")
    logger.info("[pipeline_store] tag_as_hypothesis: %s", pipeline_id)


def create_hypothesis(db, name: str) -> str:
    """Create a new pipeline and tag it as a hypothesis; returns its pipeline_id."""
    _ensure_tables(db)
    pipeline_id = create_pipeline(db, name)
    _append(db, HYPOTHESES, [_hypothesis_row(pipeline_id)], "create_hypothesis")
    logger.info("[pipeline_store] create_hypothesis: '%s' -> %s", name, pipeline_id)
    return pipeline_id


def update_hypothesis(
    db,
    pipeline_id: str,
    research_question: "str | None" = None,
    hypothesis_statement: "str | None" = None,
    evidence_for: "list | None" = None,
    evidence_against: "list | None" = None,
) -> None:
    """Update whichever fields are provided; ``None`` leaves a field unchanged."""
    _ensure_tables(db)
    known = _current(db, HYPOTHESES, "pipeline_id = ?", [pipeline_id])
    if not known:
        raise ValueError(f"'{pipeline_id}' is not a hypothesis pipeline")
    values: dict = {}
    if research_question is not None:
        values["research_question"] = research_question
    if hypothesis_statement is not None:
        values["hypothesis_statement"] = hypothesis_statement
    if evidence_for is not None:
        values["evidence_for"] = json.dumps(evidence_for)
    if evidence_against is not None:
        values["evidence_against"] = json.dumps(evidence_against)
    if not values:
        return
    _append(db, HYPOTHESES, [{**known[0], **values}], "update_hypothesis")
    logger.info("[pipeline_store] update_hypothesis: %s", pipeline_id)


def hide_hypothesis(db, pipeline_id: str) -> None:
    """Hide a hypothesis tab (reuses hide_pipeline's consumer/last-visible
    guards). Its _hypotheses metadata row is left untouched — unhiding
    brings the tab back with research question/evidence intact."""
    _ensure_tables(db)
    hide_pipeline(db, pipeline_id)
    logger.info("[pipeline_store] hide_hypothesis: %s", pipeline_id)


# ---------------------------------------------------------------------------
# Hidden nodes (user-deleted DB-derived nodes)
# ---------------------------------------------------------------------------


def hide_node(db, node_id: str, pipeline_id: str = ROOT_SCOPE) -> None:
    """Mark a DB-derived node as hidden IN ``pipeline_id`` so that scope's
    build_graph won't recreate it — a canonical id shared by another
    pipeline scope's independent placement of the same wiring (see
    graph_builder.wiring_id) is untouched (plan-scope-hidden-nodes-edges.md).
    """
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.hide_node(db, node_id, pipeline_id)


def unhide_node(db, node_id: str, pipeline_id: str = ROOT_SCOPE) -> None:
    """Remove a node from ``pipeline_id``'s hidden list (e.g. re-added there)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.unhide_node(db, node_id, pipeline_id)


def unhide_history_fn_nodes(
    db, fn_name: str, pipeline_id: str = ROOT_SCOPE
) -> list[str]:
    """Bring back *fn_name*'s removed history nodes on ``pipeline_id``: the
    ones a run made (``fn__{fn}__{16-hex token}``). Returns their ids.

    Called when the user places the function again, the gesture that restores
    nodes built from its recorded runs. A node the user placed by hand (a short
    random suffix) and then removed stays removed: it is an occurrence of its
    own, and placing a new one says nothing about it. Until 2026-12-16 this
    matched every node of the function, and since a removed node keeps its
    stored row, each re-placement brought all earlier removed ones back.
    """
    from scistack_gui.ids import fn_nodes_prefix, parse_fn_node_id

    restored, left = [], []
    for nid in sorted(get_hidden_node_ids(db, pipeline_id)):
        if not str(nid).startswith(fn_nodes_prefix(fn_name)):
            continue
        parsed = parse_fn_node_id(nid)
        if parsed is not None and parsed[0] == fn_name:
            unhide_node(db, nid, pipeline_id)
            restored.append(nid)
        else:
            left.append(nid)
    if restored or left:
        logger.info(
            "[pipeline_store] '%s' placed on %s: history node(s) brought back %s; "
            "removed hand-placed node(s) left removed %s",
            fn_name,
            pipeline_id,
            restored,
            left,
        )
    return restored


def get_hidden_node_ids(db, pipeline_id: str = ROOT_SCOPE) -> set[str]:
    """The node ids hidden ON canvas ``pipeline_id`` (raw statements), plus
    the hidden combos, which are global by design.

    A canvas is required. What a hide means for anything another canvas draws
    (a submodule's port lines, a Parameter feeding a step inside a submodule,
    a run with no canvas) is ``domain.visibility.Visibility``'s to say, and
    readers ask it, not this (docs/claude/visibility-model.md). The every-canvas
    union this used to return for ``None`` is gone: it let a hide in one
    hypothesis or submodule reach another.
    """
    if pipeline_id is None:
        raise ValueError(
            "get_hidden_node_ids needs a canvas; ask domain.visibility.Visibility "
            "about hides across canvases"
        )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.hidden_node_ids(db, pipeline_id)


# ---------------------------------------------------------------------------
# Hidden combos (one specific constant-value row of a function's Cartesian
# product, never a whole node) — never deletes data, only hides it. Reuses
# hide_node/unhide_node for the shared node_id space (fn__{fn}__{call_id}) so
# a combo hidden before it's ever run and later actually run land on the
# same id; the structural variant_key is kept alongside so a hidden combo
# can be shown back (a call_id hash can't be reversed) for the restore UI.
# ---------------------------------------------------------------------------


def hide_combo(db, node_id: str, function_name: str, variant_key: dict) -> None:
    """Hide one call-site's Cartesian-product row without deleting anything."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    hide_node(db, node_id)
    intent_store.hide_combo(db, node_id, function_name, variant_key)


def unhide_combo(db, node_id: str) -> None:
    """Restore a previously hidden combo."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    unhide_node(db, node_id)
    intent_store.unhide_combo(db, node_id)


def list_hidden_combos(db, function_name: str) -> list[dict]:
    """Return hidden combos for one function as {"node_id", "variant_key"}."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.hidden_combos(db, function_name)


# ---------------------------------------------------------------------------
# PathInput name history — see _pipeline_path_input_history above (D7).
# ---------------------------------------------------------------------------


def record_path_input_value(
    db, name: str, template: str, root_folder: "str | None" = None
) -> None:
    """Remember that *name* has been declared with this template.

    Idempotent and append-only. Called from exactly one place —
    ``target_file_service``, immediately before a GUI write-back overwrites
    a template.
    """
    _ensure_tables(db)
    _duck(db).execute(
        "INSERT INTO _pipeline_path_input_history "
        "(name, template, root_folder) VALUES (?, ?, ?) "
        "ON CONFLICT DO NOTHING",
        [name, template, root_folder or ""],
    )


def lookup_path_input_name(
    db, template: str, root_folder: "str | None" = None
) -> "str | None":
    """The PathInput name historically declared with this template, or
    ``None`` — the fallback ``resolve_path_input_name`` consults when a
    recorded template matches no CURRENT declaration."""
    _ensure_tables(db)
    row = _duck(db).fetchone(
        "SELECT name FROM _pipeline_path_input_history "
        "WHERE template = ? AND root_folder = ? LIMIT 1",
        [template, root_folder or ""],
    )
    return row[0] if row else None


def path_input_history_index(db) -> dict:
    """``{(template, root_folder): name}`` — the lookup shape
    ``graph_builder.resolve_path_input_name`` consults as its fallback.

    ``root_folder`` comes back as ``None`` (not ``''``) so the key matches
    what DB history records, which stores a genuine NULL when unset.
    """
    return {
        (row["template"], row["root_folder"]): row["name"]
        for row in list_path_input_history(db)
    }


def list_path_input_history(db, name: "str | None" = None) -> list[dict]:
    """Every recorded (name, template, root_folder), optionally for one
    name — the rows a PathInput node renders as its historical values."""
    _ensure_tables(db)
    sql = (
        "SELECT name, template, root_folder FROM _pipeline_path_input_history"
    )
    params: list = []
    if name is not None:
        sql += " WHERE name = ?"
        params.append(name)
    sql += " ORDER BY name, template"
    return [
        {"name": r[0], "template": r[1], "root_folder": r[2] or None}
        for r in _duck(db).fetchall(sql, params)
    ]


def record_path_input_rename(db, old_name: str, new_name: str) -> None:
    """Remember that the PathInput *old_name* is now called *new_name*.

    Called from exactly one place — ``layout_service.rename_path_input``,
    after the entities file has been rewritten.
    """
    _ensure_tables(db)
    _duck(db).execute(
        "INSERT INTO _pipeline_path_input_renames (old_name, new_name) VALUES (?, ?)",
        [old_name, new_name],
    )
    logger.info(
        "[pipeline_store] recorded PathInput rename %r -> %r", old_name, new_name
    )


def path_input_rename_index(db) -> dict[str, str]:
    """``{old_name: new_name}``, the latest rename of each old name winning —
    the shape ``graph_builder.resolve_renamed_path_input`` follows."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT old_name, new_name FROM _pipeline_path_input_renames "
        "ORDER BY renamed_at, rowid"
    )
    return {old: new for old, new in rows}


# ---------------------------------------------------------------------------
# Hidden constant values — stored as `hidden` statements in the intent store.
# ---------------------------------------------------------------------------


def hide_parameter_value(
    db, const_name: str, value: str, pipeline_id: str = ROOT_SCOPE
) -> None:
    """Mark one constant value as excluded from future runs, without
    deleting anything (per-value analog of ``hide_node``)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.hide_parameter_values(db, const_name, [value], pipeline_id)


def unhide_parameter_value(
    db, const_name: str, value: str, pipeline_id: str = ROOT_SCOPE
) -> None:
    """Restore a previously hidden constant value."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.unhide_parameter_values(db, const_name, [value], pipeline_id)


def hide_parameter_values(
    db, const_name: str, values: "list[str]", pipeline_id: str = ROOT_SCOPE
) -> None:
    """Hide several values of one Parameter in a single statement.

    The bulk form exists for the generated-set checkbox, which toggles every
    member of a range at once: one round-trip instead of one per value
    (``project_batched_provenance_hot_paths`` — a 50-value range is exactly
    the N+1 shape that memory is about).
    """
    if not values:
        return
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.hide_parameter_values(db, const_name, values, pipeline_id)
    logger.info(
        "[pipeline_store] hid %d value(s) of parameter %r", len(values), const_name
    )


def unhide_parameter_values(
    db, const_name: str, values: "list[str]", pipeline_id: str = ROOT_SCOPE
) -> None:
    """Restore several hidden values of one Parameter in a single statement.
    Bulk counterpart to :func:`hide_parameter_values`."""
    if not values:
        return
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.unhide_parameter_values(db, const_name, values, pipeline_id)
    logger.info(
        "[pipeline_store] unhid %d value(s) of parameter %r", len(values), const_name
    )


def list_hidden_parameter_values(
    db, pipeline_id: "str | None" = ROOT_SCOPE
) -> list[dict]:
    """Return hidden constant values as [{"const_name", "value"}, ...].

    ``pipeline_id=None`` returns every scope's hidden values unioned — same
    fail-open convention as ``get_hidden_node_ids``.
    """
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.hidden_parameter_values(db, pipeline_id)


# ---------------------------------------------------------------------------
# Generated value sets — see _pipeline_parameter_value_groups above.
# ---------------------------------------------------------------------------


def set_parameter_value_group(
    db, param_name: str, *, kind: str, spec: dict, values: "list[str]"
) -> None:
    """Record *values* as one generated set for *param_name*, replacing any
    previous one (one group per Parameter — see the table comment)."""
    _ensure_tables(db)
    _append(
        db, VALUE_GROUPS,
        [{
            "param_name": param_name,
            "kind": kind,
            "spec": json.dumps(spec),
            "member_values": json.dumps(list(values)),
        }],
        "set_parameter_value_group",
    )
    logger.debug(
        "[pipeline_store] recorded generated set for %r: kind=%s, %d member(s)",
        param_name,
        kind,
        len(values),
    )


def clear_parameter_value_group(db, param_name: str) -> None:
    """Forget the generated set for *param_name*, if any. The values
    themselves live in source and are untouched — only the grouping goes."""
    _ensure_tables(db)
    _remove(db, VALUE_GROUPS, [{"param_name": param_name}], "clear_parameter_value_group")


def get_parameter_value_groups(db) -> dict:
    """``{param_name: {"kind", "spec", "values"}}`` for every recorded
    generated set.

    A row whose JSON no longer parses is skipped with a warning rather than
    raised: the grouping is cosmetic, and a corrupt one must not be able to
    take down the whole graph build.
    """
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT param_name, kind, spec, member_values "
        "FROM _pipeline_parameter_value_groups"
    )
    out: dict = {}
    for param_name, kind, spec, member_values in rows:
        try:
            out[param_name] = {
                "kind": kind,
                "spec": json.loads(spec),
                "values": list(json.loads(member_values)),
            }
        except (ValueError, TypeError) as e:
            logger.warning(
                "[pipeline_store] unreadable value group for %r (%s) — the "
                "values still render individually",
                param_name,
                e,
            )
    return out


# ---------------------------------------------------------------------------
# Hidden edges (user-deleted DB-derived edges) — never deletes data, only
# hides it, same ethos as hide_node/hide_combo. Hiding an INBOUND edge
# (variable/constant/pathInput -> function) additionally makes the target
# function's wiring "disconnected" for run-state and execution purposes
# (see domain.graph_builder.hidden_wirings) — hiding an OUTBOUND edge
# (function -> variable) is purely cosmetic. Manual (``manual__``) edges
# are hard-deleted instead of hidden (see layout_service.delete_edge);
# this table is for DB-derived edges only.
# ---------------------------------------------------------------------------


def hide_edge(
    db,
    edge_id: str,
    source: str = "",
    target: str = "",
    source_handle: "str | None" = None,
    target_handle: "str | None" = None,
    pipeline_id: str = ROOT_SCOPE,
) -> None:
    """Mark a DB-derived edge as hidden IN ``pipeline_id`` so that scope's
    build_edges won't recreate it — an edge id shared by another pipeline
    scope's independent placement of the same wiring is untouched (see
    hide_node and plan-scope-hidden-nodes-edges.md)."""
    logger.info(
        "[pipeline_store] hide_edge called (edge_id=%r, source=%r, target=%r, "
        "pipeline_id=%r)",
        edge_id,
        source,
        target,
        pipeline_id,
    )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.hide_edge(
        db, edge_id, source, target, source_handle, target_handle, pipeline_id
    )


def unhide_edge(db, edge_id: str, pipeline_id: str = ROOT_SCOPE) -> None:
    """Restore a previously hidden edge in ``pipeline_id``."""
    logger.info(
        "[pipeline_store] unhide_edge called (edge_id=%r, pipeline_id=%r)",
        edge_id,
        pipeline_id,
    )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    intent_store.unhide_edge(db, edge_id, pipeline_id)


def _hidden_connection_id(hide: dict, manual_nodes: dict) -> str:
    """The connection a hide statement hides.

    - Stored with endpoints AND a target port (every hide the GUI makes; the
      frontend has sent both since 2026-08-09): graph_builder.connection_id of
      them, so it matches every edge over that connection, history or drawn,
      whatever id the edge had when it was hidden.
    - Otherwise (an API delete with no port, or an output edge, which has no
      port): the id it was saved under. Since step 3 (D-2026-10-01-1) a history
      edge's id IS its connection id, so this still matches. A port-less hide
      cannot be recomputed from its endpoints, because the argument is part of
      the connection."""
    from scistack_gui.domain.graph_builder import connection_id

    if hide.get("source") and hide.get("target") and hide.get("target_handle"):
        return connection_id(
            hide["source"], hide["target"], hide["target_handle"], manual_nodes
        )
    return hide["edge_id"]


def get_hidden_edge_ids(db, pipeline_id: str = ROOT_SCOPE) -> set[str]:
    """The CONNECTION ids hidden ON canvas ``pipeline_id`` (see
    _hidden_connection_id). A canvas is required, as for get_hidden_node_ids:
    across canvases, ask ``domain.visibility.Visibility``."""
    if pipeline_id is None:
        raise ValueError(
            "get_hidden_edge_ids needs a canvas; ask domain.visibility.Visibility "
            "about hides across canvases"
        )
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    manual_nodes = get_manual_nodes(db)
    return {
        _hidden_connection_id(e, manual_nodes)
        for e in intent_store.hidden_edges(db, pipeline_id)
    }


def unhide_connection(db, connection: str, pipeline_id: str = ROOT_SCOPE) -> int:
    """Remove every hide in ``pipeline_id`` whose connection is *connection*.
    Drawing a connection whose history edge is hidden restores it
    (layout_service.put_edge), whatever id the hide was saved under."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    manual_nodes = get_manual_nodes(db)
    removed = 0
    for e in intent_store.hidden_edges(db, pipeline_id):
        if _hidden_connection_id(e, manual_nodes) == connection:
            removed += intent_store.unhide_edge(db, e["edge_id"], pipeline_id) or 0
    logger.info(
        "[pipeline_store] unhide_connection(%r, scope=%r): %d hide(s) removed",
        connection,
        pipeline_id,
        removed,
    )
    return removed


def list_hidden_edges(db, pipeline_id: "str | None" = None) -> list[dict]:
    """Hidden edges with enough context to label a restore-list entry.

    ``pipeline_id=None`` (default) lists every scope's hidden edges; pass a
    scope to restrict to just that pipeline's own hidden edges (the restore
    panel — see plan-scope-hidden-nodes-edges.md)."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    return intent_store.hidden_edges(db, pipeline_id)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _upsert_node(
    db, node_id: str, node_type: str, label: str, pipeline_id: str = ROOT_SCOPE
) -> None:
    _append(db, NODES, [_node_row(node_id, node_type, label, pipeline_id)], "_upsert_node")


def _node_row(node_id: str, node_type: str, label: str, pipeline_id: str) -> dict:
    return {
        "node_id": node_id,
        "node_type": node_type,
        "label": label,
        "pipeline_id": pipeline_id,
    }


def add_nodes_if_absent(db, nodes: "list[tuple[str, str, str, str]]") -> int:
    """Store each ``(node_id, node_type, label, pipeline_id)`` that has no
    ``_pipeline_nodes`` row yet; a stored node is left as it is (canvas
    adoption, ``services/adoption``). Returns rows added."""
    _ensure_tables(db)
    return _add_if_absent(
        db, NODES, [_node_row(*n) for n in nodes], "add_nodes_if_absent"
    )


# ---------------------------------------------------------------------------
# Library-owned pipelines (portability Stage 10; services/library_service)
# ---------------------------------------------------------------------------


def library_owner(db, pipeline_id: str) -> "dict | None":
    """``{"library", "pipeline_name", "doc_pipeline_id", "definition_hash"}``
    when *pipeline_id* is owned by a library, else ``None``."""
    _ensure_tables(db)
    row = _duck(db).fetchone(
        "SELECT library, pipeline_name, doc_pipeline_id, definition_hash "
        "FROM _library_pipelines WHERE pipeline_id = ?",
        [pipeline_id],
    )
    if row is None:
        return None
    return {
        "library": row[0],
        "pipeline_name": row[1],
        "doc_pipeline_id": row[2],
        "definition_hash": row[3],
    }


def list_library_pipelines(db) -> list[dict]:
    """Every library-owned pipeline: ``[{"pipeline_id", "name", "library",
    "pipeline_name", "doc_pipeline_id", "definition_hash", "hidden"}]``."""
    _ensure_tables(db)
    rows = _duck(db).fetchall(
        "SELECT l.pipeline_id, p.name, l.library, l.pipeline_name, l.doc_pipeline_id, "
        "l.definition_hash, p.hidden FROM _library_pipelines l "
        "JOIN _pipelines p ON p.pipeline_id = l.pipeline_id "
        "ORDER BY l.library, l.pipeline_name, p.name"
    )
    return [
        {
            "pipeline_id": r[0],
            "name": r[1],
            "library": r[2],
            "pipeline_name": r[3],
            "doc_pipeline_id": r[4],
            "definition_hash": r[5],
            "hidden": bool(r[6]),
        }
        for r in rows
    ]


def set_library_owner(
    db, pipeline_id: str, library: str, pipeline_name: str, doc_pipeline_id: str,
    definition_hash: str,
) -> None:
    """Record that *library*'s *pipeline_name* owns *pipeline_id*."""
    _ensure_tables(db)
    _append(
        db, LIBRARY_PIPELINES,
        [{
            "pipeline_id": pipeline_id,
            "library": library,
            "pipeline_name": pipeline_name,
            "doc_pipeline_id": doc_pipeline_id,
            "definition_hash": definition_hash,
        }],
        "set_library_owner",
    )


def release_library_owner(db, pipeline_id: str) -> None:
    """*pipeline_id* is no longer library-owned (Make my own copy, 10c): it
    becomes an ordinary, editable pipeline. Its content is untouched."""
    _ensure_tables(db)
    _remove(db, LIBRARY_PIPELINES, [{"pipeline_id": pipeline_id}], "release_library_owner")
    logger.info("[pipeline_store] release_library_owner: %s is editable now", pipeline_id)


def clear_pipeline_content(db, pipeline_id: str) -> dict:
    """Empty one pipeline's OWN canvas -- its nodes (and their settings and
    drawn edges), the submodules placed in it, every statement made at its
    scope, its hidden ports -- keeping the pipeline row and every placement
    OF it elsewhere. A library pipeline's re-sync, which then re-seeds it
    (``services/library_service``). Never a user-facing operation."""
    _ensure_tables(db)
    from scistack_gui.stores import intent_store

    node_ids = [
        r[0]
        for r in _duck(db).fetchall(
            "SELECT node_id FROM _pipeline_nodes WHERE pipeline_id = ?", [pipeline_id]
        )
    ]
    use_ids = [
        r[0]
        for r in _duck(db).fetchall(
            "SELECT use_id FROM _pipeline_uses WHERE parent_pipeline_id = ?", [pipeline_id]
        )
    ]
    # Edges by their endpoints' CANVAS, not by this pipeline's manual rows: a
    # seeded node that graduated onto its history twin has no manual row any
    # more, and its edges name the placed id (`bare::pipeline_id`).
    from scidb.provenance.intent import ASPECT_WIRING, SUBJECT_EDGE

    n_edges = 0
    for st in intent_store.load_statements(db, aspect=ASPECT_WIRING, subject_kind=SUBJECT_EDGE):
        v = st.value or {}
        ends = [v.get("source") or "", v.get("target") or ""]
        if any(e in use_ids or intent_store.scope_of_node(db, e) == pipeline_id for e in ends if e):
            n_edges += intent_store.delete_manual_edge(db, st.subject_ref)
    op = "clear_pipeline_content"
    _remove(db, NODE_CONFIG, [{"node_id": nid} for nid in node_ids], op)
    n_statements = intent_store.delete_scope(db, pipeline_id)
    _remove(db, NODES, [{"node_id": nid} for nid in node_ids], op)
    _remove(db, USES, [{"use_id": uid} for uid in use_ids], op)
    out = {
        "nodes": len(node_ids),
        "uses": len(use_ids),
        "edges": n_edges,
        "statements": n_statements,
    }
    logger.info("[pipeline_store] clear_pipeline_content %s: %s", pipeline_id, out)
    return out
