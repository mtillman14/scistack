"""
Database metadata — the handler table for both transports (``api/handlers.py``).

    GET  /api/info              get_info        — metadata about the open database (header)
    GET  /api/schema            get_schema      — schema keys and every key's distinct values
    GET  /api/variables         get_variables_list
    POST /api/inventory         schema_inventory        — missing schema-key combinations
    POST /api/inventory/export  export_schema_inventory — the same table as CSV
    POST /api/inventory/row-override  inventory_row_override — what decides one row
    POST /api/inventory/exclude       exclude_schema_combo   — exclude one row
    POST /api/inventory/include       include_schema_combo   — re-include one row
    POST /api/expectation          variable_expectation   — expected locations of one variable
    POST /api/expectation/badges   expectation_badges     — canvas badges (cached)
    POST /api/expectation/coverage expectation_coverage   — variables x values of keys
    POST /api/expectation/follow   follow_location        — one location through the pipeline
    POST /api/expectation/key      set_key_expectation    — shared / per parent, declared values
    POST /api/expectation/mark     mark_expectation       — Expected / Not expected
    POST /api/expectation/unmark   unmark_expectation
    GET  /api/schema/key-types          get_schema_key_types   — declared numeric/string types
    POST /api/schema/key-types/impact   schema_key_type_impact — what a change would re-spell
    PUT  /api/schema/key-types/{key}    set_schema_key_type    — the Numeric checkbox
    GET  /api/schema/key-orders         get_key_orders    — stored key orders + planning keys
    POST /api/schema/key-orders         set_key_order     — store a named / per-group order
    POST /api/schema/key-orders/delete  delete_key_order  — delete one (never the default)
    POST /api/schema/key-chains         save_key_chains   — the schema canvas's save: deletes + stores, one transaction
    GET  /api/schema/derived-keys         get_derived_keys   — the project's derived keys + what the dialog lists
    POST /api/schema/derived-keys         set_derived_key    — store one (replaces it whole)
    POST /api/schema/derived-keys/delete  delete_derived_key — delete one
    POST /api/schema/derived-keys/rename  rename_derived_key — rename one, definition unchanged
    POST /api/schema/name-conflicts       get_name_conflicts — derived keys named like a schema key

The inventory statuses, the two views ("missing only" / "all") and the CSV
layout are owned by ``scidb.provenance.inventory``; these handlers only cap the rows the
popup is sent (docs/claude/data-inventory.md). A row becomes schema keys in
``scidb.provenance.inventory.row_keyset`` and the exclusion rules are
``scidb.store.exclusions``; the row handlers only wire them together.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel
from scidb.model.exceptions import NotFoundError

from scistack_gui.api.handlers import Handler, install_routes

logger = logging.getLogger(__name__)

router = APIRouter()

#: Rows the popup is sent at most; the CSV export always writes them all.
INVENTORY_ROW_LIMIT = 5000


def _get_info() -> dict:
    """Metadata about the open database (used by the frontend header)."""
    from scistack_gui.services.pipeline_service import get_info

    return get_info()


def _get_schema(db) -> dict:
    """Schema keys and all distinct values for each key."""
    from scistack_gui.services.pipeline_service import get_schema

    return get_schema(db)


def _get_variables_list() -> list:
    """All registered variable type names."""
    from scistack_gui.services.pipeline_service import get_variables_list

    return get_variables_list()


class InventoryRequest(BaseModel):
    #: Schema keys to cross; None = every schema key not in ``planning``.
    keys: list[str] | None = None
    #: Planning keys: the inventory runs separately for each combination.
    planning: list[str] | None = None
    missing_only: bool = True
    #: Fold uniform blocks into one row with "(all)" (scidb.provenance.inventory).
    collapse: bool = True
    limit: int = INVENTORY_ROW_LIMIT


class ExportInventory(BaseModel):
    keys: list[str] | None = None
    planning: list[str] | None = None
    missing_only: bool = True
    #: Fold uniform blocks into one row with "(all)" (scidb.provenance.inventory).
    collapse: bool = True
    out_path: str


def _schema_inventory(db, req: InventoryRequest) -> dict:
    """The popup's table: at most ``limit`` rows, plus the full counts.

    A size-guard refusal is a ValueError and reaches the popup as an RPC error.
    """
    from scidb.provenance.inventory import schema_inventory

    inv = schema_inventory(db, req.keys, req.planning)
    out = inv.to_dict(
        missing_only=req.missing_only, limit=max(0, req.limit), collapse=req.collapse
    )
    logger.info(
        "[schema] schema_inventory keys=%s planning=%s strata=%d missing_only=%s collapse=%s -> %d/%d row(s) sent%s",
        out["keys"], out["planning"], len(out["strata"]), req.missing_only, req.collapse, len(out["rows"]), out["total_rows"],
        " (truncated)" if out["truncated"] else "",
    )
    return out


def _export_schema_inventory(db, req: ExportInventory) -> dict:
    """Write the whole inventory (never truncated) as CSV to ``out_path``."""
    from scidb.provenance.inventory import schema_inventory, write_inventory_csv

    out = Path(req.out_path).expanduser()
    if not out.is_absolute():
        raise ValueError(f"export path must be absolute, got {req.out_path!r}")
    inv = schema_inventory(db, req.keys, req.planning)
    n = write_inventory_csv(
        inv, out, missing_only=req.missing_only, collapse=req.collapse
    )
    logger.info(
        "[schema] export_schema_inventory collapse=%s -> %s (%d row(s))", req.collapse, out, n
    )
    return {"path": str(out), "rows": n}


class InventoryRow(BaseModel):
    #: One view's header and row, exactly as ``schema_inventory`` sent them;
    #: ``scidb.provenance.inventory.row_keyset`` turns them into schema keys.
    columns: list[str]
    row: list[str]


class InventoryRowChange(InventoryRow):
    reason: str
    #: Scope the exclusion / include to one variable (GitHub #28: "Exclude
    #: for this variable", "Mark missing / present as expected"); None =
    #: everything.
    variable: str | None = None


def _inventory_row_override(db, req: InventoryRow) -> dict:
    """The keys a row stands for and the override that decides it (the
    popup's confirm panel)."""
    from scidb.store.exclusions import governing_overrides
    from scidb.provenance.inventory import row_keyset

    keys = row_keyset(req.columns, req.row)
    (governing,) = governing_overrides([keys], db.dataset_schema_keys, db)
    effective = "excluded" if governing is not None and not governing.included else "included"
    logger.info(
        "[schema] inventory_row_override keys=%s -> %s (governed by %s)",
        keys, effective, governing.keys if governing else None,
    )
    return {
        "keys": keys,
        "effective": effective,
        "governed_by": governing.to_dict() if governing else None,
    }


def _change_row(db, req: InventoryRowChange, *, exclude: bool) -> dict:
    from scidb.store.exclusions import exclude_schema_dict, include_schema_dict
    from scidb.provenance.inventory import row_keyset

    reason = req.reason.strip()
    if not reason:
        raise ValueError("A reason is required.")
    keys = row_keyset(req.columns, req.row)
    (exclude_schema_dict if exclude else include_schema_dict)(
        keys, reason, db=db, variable=req.variable or None
    )
    logger.info(
        "[schema] %s keys=%s variable=%s reason=%r",
        "exclude_schema_combo" if exclude else "include_schema_combo", keys,
        req.variable or "(everything)", reason,
    )
    return {"keys": keys, "variable": req.variable or None}


def _exclude_schema_combo(db, req: InventoryRowChange) -> dict:
    """Exclude the combination(s) one inventory row stands for."""
    return _change_row(db, req, exclude=True)


def _include_schema_combo(db, req: InventoryRowChange) -> dict:
    """Re-include the combination(s) one inventory row stands for."""
    return _change_row(db, req, exclude=False)


class DataViewQuery(BaseModel):
    # "view" | "step" | "outdated" | "cleanup_plan" | "roles" | "cell"
    # (services/step_status_service.data_view).
    part: str
    variables: list[str] | None = None
    #: {variable: branch_params_filter}: a column's chosen variant.
    variants: dict[str, dict[str, Any]] | None = None
    function_name: str | None = None
    outputs: list[str] | None = None
    call_id: str | None = None
    variable: str | None = None
    #: With "cell": the cell's record ids.
    record_ids: list[str] | None = None


def _data_view(db, req: DataViewQuery) -> dict:
    from scistack_gui.services.step_status_service import data_view

    return data_view(
        db, req.part, variables=req.variables, variants=req.variants,
        function_name=req.function_name, outputs=req.outputs, call_id=req.call_id,
        variable=req.variable, record_ids=req.record_ids,
    )


class CleanupOutdatedRequest(BaseModel):
    #: The ticked candidates' ``target`` dicts (``data_view`` part
    #: ``cleanup_plan``), deleted in one call: one Ctrl Z.
    targets: list[dict[str, Any]]
    reason: str = ""


def _cleanup_outdated(db, req: CleanupOutdatedRequest) -> dict:
    from scistack_gui.services.step_status_service import cleanup_outdated

    return cleanup_outdated(db, req.targets, req.reason)


class RestoreFunctionCode(BaseModel):
    name: str


def _restore_function_code(db, req: RestoreFunctionCode) -> dict:
    from scistack_gui.services.step_status_service import restore_function_code

    return restore_function_code(db, req.name)


class KeyRolesUpdate(BaseModel):
    #: Exactly the planning keys and the ragged keys; every other key is
    #: crossed (scidb.store.key_roles).
    planning: list[str] = []
    ragged: list[str] = []


def _set_key_roles(db, req: KeyRolesUpdate) -> dict:
    from scistack_gui.services.step_status_service import set_key_roles

    return set_key_roles(db, req.planning, req.ragged)


class SchemaKeyTypeQuery(BaseModel):
    key: str
    #: "numeric" | "string", or None to clear the declaration.
    key_type: str | None = None


class SchemaKeyTypeUpdate(BaseModel):
    key: str
    key_type: str | None = None
    #: Accept a change that re-spells stored values (the confirm dialog).
    confirm_respelling: bool = False


def _get_schema_key_types(db) -> dict:
    """Every schema key's declared type (stored in the database)."""
    from scistack_gui.services.schema_key_type_service import get_schema_key_types

    return get_schema_key_types(db)


def _schema_key_type_impact(db, req: SchemaKeyTypeQuery) -> dict:
    from scistack_gui.services.schema_key_type_service import schema_key_type_impact

    return schema_key_type_impact(db, req.key, req.key_type)


def _set_schema_key_type(db, req: SchemaKeyTypeUpdate) -> dict:
    from scistack_gui.services.schema_key_type_service import set_schema_key_type

    return set_schema_key_type(db, req.key, req.key_type, req.confirm_respelling)


# --- Stored key orders (scidb.store.key_orders owns every rule; display only) --


class KeyOrderUpdate(BaseModel):
    name: str
    keys: list[str]
    #: Planning-key values the order is for ({"task": "10MWT"}; several values
    #: of a key as a list, {"task": ["6MWT", "10MWT"]}), or None for a named
    #: preset.
    scope: dict[str, str | list[str]] | None = None


class KeyOrderDelete(BaseModel):
    name: str


def _get_key_orders(db) -> dict:
    """Every stored order (the default first) and the planning keys a
    per-group order may be scoped by."""
    from scidb import key_orders
    from scidb.store.key_roles import planning_keys

    return {"orders": key_orders(db), "planning_keys": planning_keys(db)}


def _set_key_order(db, req: KeyOrderUpdate) -> dict:
    from scidb import set_key_order

    logger.info("[schema] set_key_order %r scope=%r: %r", req.name, req.scope, req.keys)
    keys = set_key_order(req.name, req.keys, scope=req.scope, db=db)
    return {"keys": keys, **_get_key_orders(db)}


def _delete_key_order(db, req: KeyOrderDelete) -> dict:
    from scidb import delete_key_order

    logger.info("[schema] delete_key_order %r", req.name)
    delete_key_order(req.name, db=db)
    return _get_key_orders(db)


class KeyChainsSave(BaseModel):
    """What the schema canvas saves: the scoped orders to delete and to
    store, as one change."""

    remove: list[str] = []
    set: list[KeyOrderUpdate] = []


def _save_key_chains(db, req: KeyChainsSave) -> dict:
    """Every write of one canvas save, in one transaction: a refused order
    leaves the stored orders exactly as they were (never half a drawing)."""
    from scidb import delete_key_order, set_key_order

    logger.info(
        "[schema] save_key_chains: delete %r, set %r",
        req.remove, [(o.name, o.scope, o.keys) for o in req.set],
    )
    try:
        with db.transaction("save_key_chains"):
            for name in req.remove:
                delete_key_order(name, db=db)
            for order in req.set:
                set_key_order(order.name, order.keys, scope=order.scope, db=db)
    except ValueError as exc:
        logger.info("[schema] save_key_chains refused, nothing written: %s", exc)
        raise
    return _get_key_orders(db)


# --- Derived keys (scidb.store.derived_keys owns every rule; plots and
# statistics only: .claude/plan-derived-keys-and-group-by-structure.md) --------


class DerivedKeyUpdate(BaseModel):
    """One derived key as the window saves it. ``kind`` says which fields
    are read (``scidb.store.derived_keys`` owns every rule)."""

    #: ``columns`` (read off column names), ``typed`` (a key's levels mapped
    #: by hand), ``where`` (a formula) or ``variable`` (a recorded variable).
    kind: str = "columns"
    #: ``variable``: empty names the key after its column (or its variable).
    name: str = ""
    #: The name the key was stored under, when this edit renames it.
    rename_from: str | None = None
    #: typed: the key whose levels are mapped. columns: None.
    source: str | None = None
    #: columns / typed: {source level or column name: derived level}.
    levels: dict[str, str] = {}
    #: where: ``MuscleSide == side``, and what each outcome's rows are called.
    formula: str | None = None
    true: str | None = "True"
    false: str | None = "False"
    #: variable: the variable, the column of a table-valued one, its variant.
    variable: str | None = None
    column: str | None = None
    variant: dict | None = None


class DerivedKeyDelete(BaseModel):
    name: str


class DerivedKeyRename(BaseModel):
    name: str
    new_name: str
    #: Schema keys a pending change would add (the dialog's draft), so the
    #: reply also lists conflicts that change would cause.
    proposed: list[str] = []


class NameConflictsQuery(BaseModel):
    proposed: list[str] = []


def _get_name_conflicts(db, req: NameConflictsQuery) -> dict:
    """Derived keys named like a schema key (scidb.store.key_names owns the
    rule): what the Schema Keys dialog offers to rename."""
    from scidb import derived_key_name_conflicts

    return {"derived": derived_key_name_conflicts(db, req.proposed)}


def _rename_derived_key(db, req: DerivedKeyRename) -> dict:
    """Rename one derived key, definition unchanged (scidb refuses a taken
    name), and answer with the conflicts that remain."""
    from scidb import DerivedKeyRefused, rename_derived_key

    logger.info("[schema] rename_derived_key %r -> %r", req.name, req.new_name)
    try:
        rename_derived_key(req.name, req.new_name, db=db)
    except DerivedKeyRefused as exc:
        logger.info("[schema] rename_derived_key %r refused: %s", req.name, exc)
        raise
    _keys_changed(f"renamed {req.name!r} to {req.new_name.strip()!r}")
    return _get_name_conflicts(db, NameConflictsQuery(proposed=req.proposed))


def _get_derived_keys(db) -> dict:
    from scistack_gui.services.derived_keys_service import describe

    return describe(db)


#: Pushed to every open panel after the project's derived keys change. The
#: Derived keys window may be open in the pipeline's webview while a Plot
#: Studio tab is its own webview: only a push reaches both
#: (docs/claude/gui-notification-routing.md). The frontend's one listener is
#: ``useProjectDerivedKeys``.
DERIVED_KEYS_CHANGED = "derived_keys_changed"


def _keys_changed(what: str) -> None:
    from scistack_gui.runtime.ws_hub import push_message

    logger.info("[schema] derived keys changed (%s): telling every open panel", what)
    push_message({"type": DERIVED_KEYS_CHANGED})


def _set_derived_key(db, req: DerivedKeyUpdate) -> dict:
    from scidb import (
        DerivedKeyRefused, rename_derived_key, set_derived_key, set_variable_key, set_where_key,
    )

    logger.info(
        "[schema] set_derived_key %s %r%s: source=%r levels=%d formula=%r variable=%r column=%r",
        req.kind, req.name, f" (was {req.rename_from!r})" if req.rename_from else "",
        req.source, len(req.levels), req.formula, req.variable, req.column,
    )
    try:
        # One transaction: a rename that is then refused leaves the old name.
        with db.transaction("set_derived_key"):
            if req.rename_from and req.rename_from != req.name.strip():
                rename_derived_key(req.rename_from, req.name, db=db)
            if req.kind == "where":
                set_where_key(req.name, req.formula or "", true=req.true, false=req.false, db=db)
            elif req.kind == "variable":
                set_variable_key(req.variable or "", req.column, variant=req.variant, name=req.name, db=db)
            elif req.kind in ("columns", "typed"):
                set_derived_key(req.name, req.levels, source=req.source if req.kind == "typed" else None, db=db)
            else:
                raise DerivedKeyRefused(f"{req.kind!r} is not a kind of derived key.")
    except DerivedKeyRefused as exc:
        logger.info("[schema] set_derived_key %r refused: %s", req.name, exc)
        raise
    _keys_changed(f"set {req.name or req.column or req.variable!r}")
    return _get_derived_keys(db)


def _delete_derived_key(db, req: DerivedKeyDelete) -> dict:
    from scidb import delete_derived_key

    logger.info("[schema] delete_derived_key %r", req.name)
    try:
        delete_derived_key(req.name, db=db)
    except ValueError as exc:  # DerivedKeyRefused: a where key's formula uses it
        logger.info("[schema] delete_derived_key %r refused: %s", req.name, exc)
        raise
    _keys_changed(f"deleted {req.name!r}")
    return _get_derived_keys(db)


# --- Expected locations (scistack_gui.services.expectation_service; every rule
# is scidb's: docs/claude/expected-locations.md) ------------------------------


class ExpectationQuery(BaseModel):
    variable: str
    problems_only: bool = False
    limit: int = 5000


class KeyExpectationUpdate(BaseModel):
    key: str
    #: "shared" | "per_parent", or None for automatic.
    sharing: str | None = None
    #: Declared values as typed ("1..5, 7"); None/empty = every value found.
    values_text: str | None = None


class ExpectationMark(BaseModel):
    variable: str
    #: The schema keys the mark names (the rest are every value).
    keys: dict[str, str]
    expected: bool
    reason: str


class ExpectationUnmark(BaseModel):
    variable: str
    keys: dict[str, str]
    reason: str = ""


class BadgeQuery(BaseModel):
    variables: list[str]


class CoverageQuery(BaseModel):
    by: list[str]
    variables: list[str] | None = None


class FollowQuery(BaseModel):
    location: dict[str, str]
    variables: list[str] | None = None


def _variable_expectation(db, req: ExpectationQuery) -> dict:
    from scistack_gui.services.expectation_service import variable_expectation

    return variable_expectation(db, req.variable, req.problems_only, req.limit)


def _set_key_expectation(db, req: KeyExpectationUpdate) -> dict:
    from scistack_gui.services.expectation_service import set_key_expectation

    return set_key_expectation(db, req.key, req.sharing, req.values_text)


def _mark_expectation(db, req: ExpectationMark) -> dict:
    from scistack_gui.services.expectation_service import mark

    return mark(db, req.variable, req.keys, req.expected, req.reason)


def _unmark_expectation(db, req: ExpectationUnmark) -> dict:
    from scistack_gui.services.expectation_service import unmark

    return unmark(db, req.variable, req.keys, req.reason)


def _expectation_badges(db, req: BadgeQuery) -> dict:
    from scistack_gui.services.expectation_service import badges

    return badges(db, req.variables)


def _expectation_coverage(db, req: CoverageQuery) -> dict:
    from scistack_gui.services.expectation_service import coverage

    return coverage(db, req.by, req.variables)


def _follow_location(db, req: FollowQuery) -> dict:
    from scistack_gui.services.expectation_service import follow

    return follow(db, req.location, req.variables)


_BAD_REQUEST = {ValueError: 400}

#: An unknown variable is a 404, a bad request a 400.
_EXPECTATION_ERRORS = {ValueError: 400, NotFoundError: 404}

SCHEMA_HANDLERS: tuple[Handler, ...] = (
    Handler("get_schema_key_types", "/schema/key-types", None, _get_schema_key_types, http_method="GET"),
    Handler("schema_key_type_impact", "/schema/key-types/impact", SchemaKeyTypeQuery, _schema_key_type_impact, http_errors=_BAD_REQUEST, undoable=False),
    # Not undoable: a database write, like every other DB-owned fact. Unticking
    # the checkbox is the way back.
    Handler("set_schema_key_type", "/schema/key-types/{key}", SchemaKeyTypeUpdate, _set_schema_key_type, http_method="PUT", http_errors=_BAD_REQUEST, undoable=False),
    # Key orders: display only. Not undoable: database writes; set / delete
    # again is the way back. KeyOrderRefused is a ValueError (a 400).
    Handler("get_key_orders", "/schema/key-orders", None, _get_key_orders, http_method="GET"),
    Handler("set_key_order", "/schema/key-orders", KeyOrderUpdate, _set_key_order, http_errors=_BAD_REQUEST, undoable=False),
    Handler("delete_key_order", "/schema/key-orders/delete", KeyOrderDelete, _delete_key_order, http_errors=_BAD_REQUEST, undoable=False),
    Handler("save_key_chains", "/schema/key-chains", KeyChainsSave, _save_key_chains, http_errors=_BAD_REQUEST, undoable=False),
    Handler("get_derived_keys", "/schema/derived-keys", None, _get_derived_keys, http_method="GET"),
    Handler("set_derived_key", "/schema/derived-keys", DerivedKeyUpdate, _set_derived_key, http_errors=_BAD_REQUEST, undoable=False),
    Handler("delete_derived_key", "/schema/derived-keys/delete", DerivedKeyDelete, _delete_derived_key, http_errors=_BAD_REQUEST, undoable=False),
    Handler("rename_derived_key", "/schema/derived-keys/rename", DerivedKeyRename, _rename_derived_key, http_errors=_BAD_REQUEST, undoable=False),
    Handler("get_name_conflicts", "/schema/name-conflicts", NameConflictsQuery, _get_name_conflicts, undoable=False),
    Handler("get_info", "/info", None, _get_info, needs_db=False, http_method="GET"),
    Handler("get_schema", "/schema", None, _get_schema, http_method="GET"),
    Handler("get_variables_list", "/variables", None, _get_variables_list, needs_db=False, http_method="GET"),
    Handler("schema_inventory", "/inventory", InventoryRequest, _schema_inventory, http_errors=_BAD_REQUEST, undoable=False),
    Handler("export_schema_inventory", "/inventory/export", ExportInventory, _export_schema_inventory, http_errors=_BAD_REQUEST, undoable=False),
    Handler("inventory_row_override", "/inventory/row-override", InventoryRow, _inventory_row_override, http_errors=_BAD_REQUEST, undoable=False),
    # Not undoable: database writes (the overrides table is its own audit
    # trail; Include/Exclude on the same row is the way back). dag_updated so
    # the canvas re-reads run state.
    Handler("exclude_schema_combo", "/inventory/exclude", InventoryRowChange, _exclude_schema_combo, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    Handler("include_schema_combo", "/inventory/include", InventoryRowChange, _include_schema_combo, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    # The data view and step verdicts (GitHub #28): one read endpoint with parts.
    Handler("data_view", "/data-view", DataViewQuery, _data_view, http_errors=_BAD_REQUEST, undoable=False),
    Handler("cleanup_outdated", "/data-view/cleanup-outdated", CleanupOutdatedRequest, _cleanup_outdated, http_errors=_BAD_REQUEST, notify_dag_updated=True, undoable=True, undo_label="clean up outdated"),
    # A MATLAB function's .m put back to the version that last ran (a checkout
    # that is behind the database). It writes a source file, not the
    # database, so it is not on the undo stack (a never-run file is kept .bak).
    Handler("restore_function_code", "/function/{name}/restore-code", RestoreFunctionCode, _restore_function_code, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    Handler("set_key_roles", "/schema/roles", KeyRolesUpdate, _set_key_roles, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    Handler("variable_expectation", "/expectation", ExpectationQuery, _variable_expectation, http_errors=_EXPECTATION_ERRORS, undoable=False),
    Handler("expectation_badges", "/expectation/badges", BadgeQuery, _expectation_badges, http_errors=_BAD_REQUEST, undoable=False),
    Handler("expectation_coverage", "/expectation/coverage", CoverageQuery, _expectation_coverage, http_errors=_BAD_REQUEST, undoable=False),
    Handler("follow_location", "/expectation/follow", FollowQuery, _follow_location, http_errors=_BAD_REQUEST, undoable=False),
    # Not undoable: database writes with their own history (append-only
    # tables; unmark / set back is the way back). dag_updated so the canvas
    # badges refetch.
    Handler("set_key_expectation", "/expectation/key", KeyExpectationUpdate, _set_key_expectation, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    Handler("mark_expectation", "/expectation/mark", ExpectationMark, _mark_expectation, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
    Handler("unmark_expectation", "/expectation/unmark", ExpectationUnmark, _unmark_expectation, http_errors=_BAD_REQUEST, undoable=False, notify_dag_updated=True),
)

install_routes(router, SCHEMA_HANDLERS)
