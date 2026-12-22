"""
Project config panel: the handler table for both transports
(``api/handlers.py``; ``PROJECT_HANDLERS`` at the bottom).

    GET    /api/project/code           get_project_code   — scanned exports from src/{project}/
    GET    /api/project/paths          get_project_paths  — resolved scistack.toml paths (Paths popup)
    POST   /api/project/paths          add_project_path   — add a discovery path (loose-script projects)
    DELETE /api/project/paths          remove_project_path
    POST   /api/project/entities-file  set_entities_file
    DELETE /api/project/entities-file  clear_entities_file
    POST   /api/project/output-folder   set_output_folder  — [outputs] folder (blank clears)
    POST   /api/project/refresh        refresh_project    — re-run both scans
    GET    /api/project/clear-data/plan clear_data_plan — what a clear would delete
    POST   /api/project/clear-data     clear_data         — delete records, keep the canvas
    POST   /api/project/schema-keys/proposal schema_key_proposal — the keys to offer for an empty dataset
    POST   /api/project/schema-keys   change_schema_keys — change an EMPTY dataset's keys
    POST   /api/project/schema-keys/drawing save_schema_drawing — the schema canvas's save: keys, chains, roles
    GET    /api/project/schema-keys/order-suggestion  suggest_key_orders — orders from PathInputs
    POST   /api/project/schema-keys/order-suggestion  apply_key_order_suggestion — store the ticked ones
    (RPC only)                     get_db_revision    — the commit log's latest revisions (extension watcher)

Every mutation notifies ``dag_updated`` on success (the row says so), on
both transports alike. The scan logic is ``services/project_service.py``.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter
from pydantic import BaseModel

from scistack_gui.api.handlers import Handler, install_routes
from scistack_gui.services import project_service

logger = logging.getLogger(__name__)

router = APIRouter(tags=["project"])


# ---------------------------------------------------------------------------
# The handler table
# ---------------------------------------------------------------------------


class PathBody(BaseModel):
    path: str | None = ""


def _get_project_code() -> dict:
    return project_service.get_project_code()


def _get_project_paths() -> dict:
    return project_service.get_project_paths()


def _add_project_path(req: PathBody) -> dict:
    return project_service.add_project_path(req.path or "")


def _remove_project_path(req: PathBody) -> dict:
    return project_service.remove_project_path(req.path or "")


def _set_output_folder(req: PathBody) -> dict:
    return project_service.set_project_output_folder(req.path or None)


def _set_entities_file(req: PathBody) -> dict:
    return project_service.set_project_entities_file(req.path or None)


def _clear_entities_file() -> dict:
    return project_service.clear_project_entities_file()


def _refresh_project() -> dict:
    return project_service.refresh_project_sync()


class ClearDataRequest(BaseModel):
    #: The plan's fingerprint the user confirmed (clear_data_plan).
    fingerprint: str
    reason: str = "cleared from the GUI"
    backup: bool = False


class SchemaDrawingOrder(BaseModel):
    name: str
    keys: list[str]
    scope: dict[str, str | list[str]] | None = None


class SchemaDrawingSave(BaseModel):
    """What the schema canvas saves (``schema_keys_service.save_schema_drawing``)."""

    #: The declaration the drawing makes (a list, or one list per branch);
    #: None when it is the stored one.
    keys: list[str] | list[list[str]] | None = None
    #: {old key: new key} for keys renamed on the canvas.
    renames: dict[str, str] = {}
    #: Scoped orders (key chains) to delete and to store.
    remove: list[str] = []
    chains: list[SchemaDrawingOrder] = []
    #: Every other key is crossed.
    planning: list[str] = []
    ragged: list[str] = []
    #: Whether a ragged value found in any variable is expected in every one
    #: (``scidb.store.key_roles.ragged_shared``); None leaves it as it is.
    ragged_shared: bool | None = None


def _save_schema_drawing(db, req: SchemaDrawingSave) -> dict:
    from scistack_gui.services import schema_keys_service

    return schema_keys_service.save_schema_drawing(
        db, req.keys, req.renames, req.remove,
        [order.model_dump() for order in req.chains], req.planning, req.ragged,
        req.ragged_shared,
    )


def _clear_data_plan(db) -> dict:
    from scistack_gui.services.clear_service import clear_data_plan

    return clear_data_plan(db)


def _clear_data(db, req: ClearDataRequest) -> dict:
    from scistack_gui.services.clear_service import clear_data

    return clear_data(db, req.reason, req.fingerprint, backup=req.backup)


class SchemaKeyProposalRequest(BaseModel):
    #: The failed node (remedy popup), or None (the header's "Schema keys…").
    node_id: str | None = None
    #: The loaded data's columns (the failed save's `remedy.data_columns`).
    data_columns: list[str] = []


class ChangeSchemaKeysRequest(BaseModel):
    #: The new keys, coarse to fine.
    keys: list[str] | list[list[str]]
    #: {old key: new key} for existing keys renamed in the dialog.
    renames: dict[str, str] = {}


def _schema_key_proposal(db, req: SchemaKeyProposalRequest) -> dict:
    from scistack_gui.services import schema_keys_service

    return schema_keys_service.schema_key_proposal(db, req.node_id, req.data_columns)


def _change_schema_keys(db, req: ChangeSchemaKeysRequest) -> dict:
    from scistack_gui.services import schema_keys_service

    return schema_keys_service.change_schema_keys(db, req.keys, req.renames)


class KeyOrderPick(BaseModel):
    #: Planning-key values the order is for ({"task": "10MWT"}).
    scope: dict[str, str]
    #: The order as the user left it (the suggestion, or their edit).
    keys: list[str]


class ApplyKeyOrderSuggestion(BaseModel):
    #: The new default order, or None to leave it.
    default: list[str] | None = None
    groups: list[KeyOrderPick] = []


def _suggest_key_orders(db) -> dict:
    from scistack_gui.services import schema_keys_service

    return schema_keys_service.suggest_key_orders(db)


def _apply_key_order_suggestion(db, req: ApplyKeyOrderSuggestion) -> dict:
    from scistack_gui.services import schema_keys_service

    return schema_keys_service.apply_key_order_suggestion(
        db, req.default, [g.model_dump() for g in req.groups]
    )


def _get_db_revision(db) -> dict:
    """The database's latest commit revision and the latest one written by
    another process (``sciduckdb.commit_revisions``, the commit log's one
    reader). The extension's file watcher asks this to decide whether a
    ``.duckdb`` change needs a canvas refresh (G2): refresh only when the
    foreign revision moved past the one it last drew."""
    from sciduckdb import commit_revisions

    result = commit_revisions(db._duck)
    logger.debug(
        "[db_revision] revision=%s writer=%s foreign_revision=%s foreign_writer=%s foreign_pid=%s",
        result["revision"], result["writer"], result["foreign_revision"],
        result["foreign_writer"], result["foreign_pid"],
    )
    return result


_NO_DB = {"needs_db": False}

PROJECT_HANDLERS: tuple[Handler, ...] = (
    Handler("get_project_code", "/project/code", None, _get_project_code, http_method="GET", **_NO_DB),
    Handler("get_project_paths", "/project/paths", None, _get_project_paths, http_method="GET", **_NO_DB),
    Handler("add_project_path", "/project/paths", PathBody, _add_project_path, notify_dag_updated=True, **_NO_DB, undoable=True, undo_label="add path"),
    # The browser sends the path as a query parameter (DELETE without a body).
    Handler("remove_project_path", "/project/paths", PathBody, _remove_project_path, http_method="DELETE", body=False, notify_dag_updated=True, **_NO_DB, undoable=True, undo_label="remove path"),
    Handler("set_entities_file", "/project/entities-file", PathBody, _set_entities_file, notify_dag_updated=True, **_NO_DB, undoable=True, undo_label="set entities file"),
    Handler("clear_entities_file", "/project/entities-file", None, _clear_entities_file, http_method="DELETE", notify_dag_updated=True, **_NO_DB, undoable=True, undo_label="clear entities file"),
    Handler("set_output_folder", "/project/output-folder", PathBody, _set_output_folder, **_NO_DB, undoable=True, undo_label="set output folder"),
    Handler("refresh_project", "/project/refresh", None, _refresh_project, notify_dag_updated=True, **_NO_DB, undoable=False),
    # Clear all data, keep the pipeline (plan-clear-data.md, GUI half).
    # Not undoable: it deletes records (a tombstone and the optional backup
    # are the way back).
    Handler("clear_data_plan", "/project/clear-data/plan", None, _clear_data_plan, http_method="GET", undoable=False),
    Handler("clear_data", "/project/clear-data", ClearDataRequest, _clear_data, notify_dag_updated=True, undoable=False),
    # Change an EMPTY dataset's schema keys (GitHub issue #10). Not undoable:
    # it rebuilds the schema-keyed tables and reopens the database.
    Handler("schema_key_proposal", "/project/schema-keys/proposal", SchemaKeyProposalRequest, _schema_key_proposal, undoable=False),
    Handler("change_schema_keys", "/project/schema-keys", ChangeSchemaKeysRequest, _change_schema_keys, notify_dag_updated=True, undoable=False),
    Handler("save_schema_drawing", "/project/schema-keys/drawing", SchemaDrawingSave, _save_schema_drawing, notify_dag_updated=True, undoable=False),
    # Display only; not undoable (applying the previous order is the way back).
    Handler("suggest_key_orders", "/project/schema-keys/order-suggestion", None, _suggest_key_orders, http_method="GET"),
    Handler("apply_key_order_suggestion", "/project/schema-keys/order-suggestion", ApplyKeyOrderSuggestion, _apply_key_order_suggestion, notify_dag_updated=True, undoable=False),
    # RPC only: the VS Code extension's .duckdb watcher asks it (session.ts);
    # the browser build has no file watcher.
    Handler("get_db_revision", None, None, _get_db_revision, http_method="GET", undoable=False),
)

install_routes(router, PROJECT_HANDLERS)
