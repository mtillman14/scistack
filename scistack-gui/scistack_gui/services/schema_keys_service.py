"""Change the schema keys of an empty dataset: the GUI half (GitHub issue #10).

scidb owns the rules (``scidb.store.schema_keys_change``: validation, the
proposal's union and order, the change itself, and "empty" in
``scidb.store.emptiness``). This module only (1) finds the PathInputs wired
into the failed node and asks scidb for the proposal, and (2) after scidb has
changed the keys and closed the database, reopens it through the normal
startup path (``runtime.db``) so the keys are read fresh.

``.claude/plan-change-schema-keys.md``; docs/claude/changing-schema-keys.md.
"""

from __future__ import annotations

import logging
import time

from scistack_gui.ids import PATH_INPUT_ID_PREFIX, strip_placement

logger = logging.getLogger(__name__)


def _path_input_names_wired_into(db, node_id: str) -> list[str]:
    """Names of the PathInputs with an edge into *node_id* (any scope)."""
    from scistack_gui.domain.edge_view import effective_edges

    target = str(strip_placement(node_id))
    names: list[str] = []
    # The edge view, not the stored rows: a hidden edge or an edge on a hidden
    # node binds nothing, so it must not offer its PathInput's keys.
    view = effective_edges(db, None, caller="schema_keys_proposal")
    for edge in view.wiring_list:
        source = str(strip_placement(edge.get("source") or ""))
        if str(strip_placement(edge.get("target") or "")) == target and source.startswith(
            PATH_INPUT_ID_PREFIX
        ):
            name = source[len(PATH_INPUT_ID_PREFIX):]
            if name not in names:
                names.append(name)
    return names


def _placeholder_keys(path_input) -> list[str]:
    """A PathInput's placeholder keys (an ``EachOf``: each alternative's, in order)."""
    alternatives = getattr(path_input, "alternatives", None)
    if alternatives is not None:
        keys: list[str] = []
        for alt in alternatives:
            for key in _placeholder_keys(alt):
                if key not in keys:
                    keys.append(key)
        return keys
    getter = getattr(path_input, "placeholder_keys", None)
    return list(getter()) if getter else []


def schema_key_proposal(db, node_id: "str | None", data_columns: list[str]) -> dict:
    """``{existing, proposed: [{key, source}], dataset_empty, path_inputs}``.

    *node_id* is the failed node when the dialog opens from a run's remedy
    popup. With no node (the header's "Schema keys…" button) there is
    nothing to guess from, so the proposal is the current keys."""
    from scidb.store.emptiness import is_empty
    from scidb.store.schema_keys_change import propose_schema_keys
    from scistack_gui.project import registry

    started = time.perf_counter()
    names = _path_input_names_wired_into(db, node_id) if node_id else []
    # No node: the current keys are the proposal (and no data columns).
    key_lists = [] if node_id else [list(db.dataset_schema_keys)]
    data_columns = list(data_columns) if node_id else []
    for name in names:
        path_input = registry.get_path_input(name)
        if path_input is None:
            logger.warning("[schema_keys] PathInput %r wired into %s is not registered", name, node_id)
            continue
        key_lists.append(_placeholder_keys(path_input))
    proposed = propose_schema_keys(key_lists, list(data_columns))
    from scidb.store.emptiness import key_usage, usage_by_branch

    result = {
        "existing": list(db.dataset_schema_keys),
        # The keys a record or run names: they keep their name and cannot be
        # deleted (scidb's rule; the schema canvas shows a lock on them).
        "used_keys": [key for key, usage in key_usage(db).items() if usage.used],
        # The tree as one list per branch, and which branches hold data: the
        # dialog edits the tree; scidb refuses renaming or deleting a used key.
        "existing_branches": db.schema_tree.paths(),
        "usage": [
            {"branch": branch, "used": used, "records": records}
            for branch, used, records in usage_by_branch(db)
        ],
        "proposed": proposed,
        "dataset_empty": is_empty(db),
        "path_inputs": names,
    }
    logger.info(
        "[schema_keys] proposal for %s: existing=%s proposed=%s (path inputs %s, %d data column(s), %.1f ms)",
        node_id, result["existing"], [p["key"] for p in proposed], names,
        len(data_columns), (time.perf_counter() - started) * 1000,
    )
    return result


def change_schema_keys(db, keys: list, renames: "dict[str, str] | None" = None) -> dict:
    """Change the keys, then reopen the database so this process uses the new
    keys. *keys* is a plain list (one branch) or one list per branch. A change
    must remove nothing: new keys anywhere, moves and re-parents, renames of
    keys no row names, deletes of keys whose columns are empty; scidb
    (``scidb.store.schema_keys_change``) says which, and a refusal (which
    points to export / import into a new project) is returned as
    ``{ok: False, error}`` with the database still open."""
    from scidb.store.schema_keys_change import SchemaKeysChangeRefused, change_schema_keys as change
    from scistack_gui.headless import bundle_providers
    from scistack_gui.project import registry
    from scistack_gui.project.config import resolve_project_root
    from scistack_gui.runtime import db as runtime_db

    path = runtime_db.get_db_path()
    # The GUI's one owner of "which folder is the project" (the config the
    # alias / colour editors write is found from here too).
    root = resolve_project_root(None, path)
    logger.info(
        "[schema_keys] change requested: keys=%s renames=%s (project root %s)",
        keys, renames or {}, root,
    )
    try:
        # The bundle sections rename what they own (canvas, saved plots,
        # saved stats); scidb renames the config and entities file.
        change_result = change(
            db, keys, renames=renames, reason="changed from the GUI",
            root=root, providers=bundle_providers(),
        )
    except SchemaKeysChangeRefused as exc:
        logger.warning("[schema_keys] refused: %s", exc)
        return {"ok": False, "error": str(exc)}
    runtime_db.close_db()
    runtime_db.init_db(path)
    logger.info("[schema_keys] database reopened with keys %s", change_result.new_keys)

    references = change_result.references or {}
    if references.get("entities"):
        # The renamed PathInput templates must reach the registry now, not at
        # the next Refresh Code (a run would use the old placeholders).
        error = registry.reload_entities_file()
        if error:
            change_result.leftovers.append(error)
    leftovers = list(change_result.leftovers) + _code_path_inputs_naming(
        list(change_result.renames) + list(change_result.deleted_keys)
    )
    for line in leftovers:
        logger.warning("[schema_keys] leftover: %s", line)
    return {
        "ok": True,
        "old_keys": change_result.old_keys,
        "new_keys": change_result.new_keys,
        "renames": change_result.renames,
        "deleted_keys": change_result.deleted_keys,
        "added_keys": change_result.added_keys,
        "references": {k: v for k, v in references.items() if k not in ("dropped", "flagged")},
        "leftovers": leftovers,
    }


def save_schema_drawing(
    db,
    keys: "list | None",
    renames: "dict[str, str] | None",
    remove: list[str],
    chains: list[dict],
    planning: list[str],
    ragged: list[str],
    ragged_shared: "bool | None" = None,
) -> dict:
    """The schema canvas's one save (``.claude/plan-schema-canvas-first.md``):
    the keys, then the key chains, then the key roles. Each part has its own
    owner in scidb; this only orders the three writes.

    *keys* is None when the drawing declares the keys that are stored (no
    key change, and the database is not reopened). A refused key change
    writes nothing at all. The chains are one transaction. A refusal after
    the keys changed says so in ``error`` and still returns ``change``,
    so the caller knows the keys are new.

    Returns ``{ok, change, orders, roles}`` or ``{ok: False, error, change}``.
    """
    from scidb import assign_lanes, delete_key_order, key_orders, set_key_order
    from scidb.store.key_roles import key_roles, set_key_roles, set_ragged_shared

    from scistack_gui.runtime import db as runtime_db

    started = time.perf_counter()
    change = None
    if keys is not None:
        change = change_schema_keys(db, keys, renames)
        if not change["ok"]:
            logger.info("[schema_drawing] keys refused, nothing written")
            return {"ok": False, "error": change["error"], "change": None}
        db = runtime_db.get_db()  # the key change reopened the database

    def refused(step: str, exc: Exception) -> dict:
        after = " The schema keys were changed." if change else ""
        logger.warning("[schema_drawing] %s refused: %s (keys changed: %s)", step, exc, bool(change))
        return {"ok": False, "error": f"{exc}{after}", "change": change}

    try:
        with db.transaction("save_schema_drawing"):
            # A deleted key already took the orders scoped by it with it.
            stored = {entry["name"] for entry in key_orders(db)}
            for name in remove:
                if name in stored:
                    delete_key_order(name, db=db)
                else:
                    logger.info("[schema_drawing] order %r is already gone", name)
            for order in chains:
                set_key_order(order["name"], order["keys"], scope=order.get("scope"), db=db)
    except ValueError as exc:
        return refused("chains", exc)
    # Data loaded before its lane was drawn finds it now (scidb owns the rule).
    assigned = assign_lanes(db) if chains or remove else []
    try:
        roles_changed = set_key_roles(db, planning=list(planning), ragged=list(ragged), source="gui")
        if ragged_shared is not None:
            set_ragged_shared(db, ragged_shared, source="gui")
    except ValueError as exc:
        return refused("roles", exc)
    logger.info(
        "[schema_drawing] saved: keys %s, %d order(s) removed, %d stored, roles changed for %s, "
        "%d value(s) given a lane (%.1f ms)",
        "changed" if change else "unchanged", len(remove), len(chains), roles_changed, len(assigned),
        (time.perf_counter() - started) * 1000,
    )
    return {"ok": True, "change": change, "orders": key_orders(db), "roles": key_roles(db)}


def _code_path_inputs_naming(old_keys: list[str]) -> list[str]:
    """One line per PathInput declared in CODE (not the entities file, not a
    library) whose template still names one of *old_keys*. Code is never
    edited, so these are for the user to fix."""
    from scistack_gui.project import registry

    if not old_keys:
        return []
    lines = []
    for name, (pi, source) in sorted(registry.code_declared_path_inputs().items()):
        named = [k for k in _placeholder_keys(pi) if k in old_keys]
        if named:
            lines.append(
                f"PathInput {name} in {source or 'code'} still names "
                f"{', '.join('{' + k + '}' for k in named)}; edit its template there."
            )
    return lines


# --- Suggested key orders (.claude/plan-suggest-key-order.md stage D) ------------
# scidb owns the rule, the groups and the apply (scidb.store.key_order_suggest).
# The GUI only adds the PathInputs it knows that no run has recorded yet, and
# reopens the database when the default order changed (it closes it).


def _declared_templates() -> "dict[str, list[str]]":
    """``{name: [template, ...]}`` of every PathInput the registry knows (an
    ``EachOf``: one per alternative)."""
    from scistack_gui.project import registry

    out: dict[str, list[str]] = {}
    for name, pi in registry.get_path_inputs_registry().items():
        alternatives = getattr(pi, "alternatives", None) or [pi]
        texts = [str(getattr(a, "path_template", "") or "") for a in alternatives]
        texts = [t for t in texts if t]
        if texts:
            out[str(name)] = texts
    return out


def suggest_key_orders(db) -> dict:
    from scidb import suggest_key_orders as suggest

    declared = _declared_templates()
    result = suggest(db, declared)
    logger.info(
        "[schema_keys] key order suggestion: %d declared PathInput(s), %d group(s)",
        len(declared), len(result["groups"]),
    )
    return result


def apply_key_order_suggestion(db, default: "list[str] | None", groups: list[dict]) -> dict:
    """``{ok, groups, default}``, or ``{ok: False, error}`` with scidb's
    refusal. A changed default closes the database; it is reopened here."""
    from scidb import apply_key_order_suggestion as apply
    from scidb import KeyOrderRefused
    from scidb.store.schema_keys_change import SchemaKeysChangeRefused
    from scistack_gui.runtime import db as runtime_db

    path = runtime_db.get_db_path()
    try:
        result = apply(db, default=default, groups=groups)
    except (KeyOrderRefused, SchemaKeysChangeRefused) as exc:
        logger.warning("[schema_keys] suggestion refused: %s", exc)
        return {"ok": False, "error": str(exc)}
    if result["closed"]:
        runtime_db.close_db()
        runtime_db.init_db(path)
        logger.info("[schema_keys] database reopened with key order %s", result["default"])
    return {"ok": True, "groups": result["groups"], "default": result["default"]}
