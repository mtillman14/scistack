"""
Layout, notes, Parameters, PathInputs, edges and node config — the handler
table for both transports (``api/handlers.py``).

    GET    /api/layout                          get_layout
    PUT    /api/layout/{node_id}                put_layout
    DELETE /api/layout/{node_id}                delete_layout
    PUT    /api/layout/{node_id}/config         put_node_config
    PUT    /api/layout/{node_id}/arguments      set_shown_argument
    PUT    /api/layout/{node_id}/outputs        set_output_ports
    PUT    /api/layout/{node_id}/where          set_where_filters
    PUT    /api/layout/{node_id}/distribute     set_distribute
    GET    /api/notes                           get_notes
    PUT    /api/notes/{key}                     set_note
    GET    /api/parameters                      get_parameters
    POST   /api/parameters                      create_parameter
    PUT    /api/parameters/{name}               update_parameter
    DELETE /api/parameters/{name}               delete_parameter
    POST   /api/parameters/{name}/refresh-source refresh_parameter_source
    GET    /api/path-inputs                     get_path_inputs
    POST   /api/path-inputs                     create_path_input
    PUT    /api/path-inputs/{name}              update_path_input
    POST   /api/path-inputs/{name}/rename       rename_path_input
    DELETE /api/path-inputs/{name}              delete_path_input
    POST   /api/path-inputs/{node_id}/deep-copy deep_copy_path_input
    GET    /api/entities/{kind}/{name}/editability get_entity_editability
    POST   /api/entities/delete-plan            delete_entity_plan
    POST   /api/entities/delete                 delete_entity
    PUT    /api/edges/{edge_id}                 put_edge
    DELETE /api/edges/{edge_id}                 delete_edge
    POST   /api/edges/{edge_id}/unhide          unhide_edge
    GET    /api/edges/hidden                    get_hidden_edges

Every mutation here notifies through the service itself
(``layout_service._notify_dag_updated`` — wiring changes only, never a
position-only write), so no row needs ``notify_dag_updated``.
"""

import logging

from fastapi import APIRouter
from typing import Any, Literal

from pydantic import BaseModel

from scistack_gui.api.handlers import Handler, install_routes
from scistack_gui.ids import ROOT_SCOPE
from scistack_gui.services import layout_service

logger = logging.getLogger(__name__)

router = APIRouter()


class ScopeQuery(BaseModel):
    pipeline_id: str | None = ROOT_SCOPE


class HiddenEdgesQuery(BaseModel):
    #: None = every scope's hidden edges.
    pipeline_id: str | None = None


class NodeRef(BaseModel):
    node_id: str


class PositionUpdate(BaseModel):
    node_id: str
    x: float
    y: float
    # Present only when the node was just dragged from the sidebar palette.
    node_type: str | None = None
    label: str | None = None
    # Scope the node lives on (nested pipelines); default = root canvas.
    pipeline_id: str | None = ROOT_SCOPE


class NodeConfigUpdate(BaseModel):
    node_id: str
    config: dict = {}


class ShownArgument(BaseModel):
    node_id: str
    argument: str
    shown: bool = True


class WhereFiltersUpdate(BaseModel):
    node_id: str
    #: The node's whole filter list, dict form (`scidb.filter_from_dict`).
    filters: list[dict[str, Any]] = []


class DistributeOption(BaseModel):
    node_id: str
    #: True, False, or a schema key name (the stated target).
    value: bool | str


class OutputPorts(BaseModel):
    node_id: str
    #: Port names in return order; [] clears the declaration.
    ports: list[str] = []
    #: {old name: new name}, so the node's output edges follow a rename.
    renames: dict[str, str] = {}


class NoteUpdate(BaseModel):
    key: str
    text: str


class ParameterCreate(BaseModel):
    name: str
    # One list whatever the count. Numbers stay int-or-float rather than
    # being coerced to float: the hidden-value store keys on the RENDERED
    # string, so silently turning 20 into 20.0 makes an unchecked '20' stop
    # matching (see domain.parameter_values.is_one_of, which tolerates
    # both spellings precisely because this field preserves the difference).
    values: list[float | int | str | bool] | None = None


class ParameterUpdate(BaseModel):
    name: str
    values: list[float | int | str | bool] = []
    description: str | None = ""
    # {"kind": "range"|"list", "spec": {...}} when these values were written
    # in one go by the panel's Generate section; absent for a value added one
    # at a time. Display grouping only — never written to source.
    group: dict | None = None
    # What to do with `values` in ONE tab, the asking one
    # (parameter_service.ACTIONS); every edit in the GUI says one. Absent:
    # `values` is the whole declaration, and no tab's choice changes.
    action: str | None = None
    #: The value an "edit" changes.
    old: float | int | str | bool | None = None
    #: The canvas it is edited on; absent: the asking tab's own.
    pipeline_id: str | None = None


class NamedInScope(BaseModel):
    name: str
    pipeline_id: str | None = ROOT_SCOPE


class ParameterName(BaseModel):
    name: str | None = None


class PathInputCreate(BaseModel):
    name: str
    template: str | None = ""


class PathInputAliasChange(BaseModel):
    """One alias row. No ``spellings`` removes it."""

    key: str
    canonical: str
    spellings: list[str] = []


class PathInputPatternChange(BaseModel):
    """One key pattern. ``pattern`` None removes it."""

    key: str
    pattern: str | None = None


class PathInputLocations(BaseModel):
    name: str
    pipeline_id: str | None = None


class PathInputFolder(BaseModel):
    """Where a PathInput's files are on this computer. ``folder`` None is the
    project folder. ``only_this`` leaves the PathInputs sharing its folder."""

    name: str
    folder: str | None = None
    only_this: bool = False


class PathInputName(BaseModel):
    name: str


class PathInputUpdate(BaseModel):
    """A field left out keeps its declared value, so a panel sends only what
    the user changed. ``alias`` / ``pattern`` change ONE entry. The data folder
    has its own request (:class:`PathInputFolder`)."""

    name: str
    template: str | None = None
    alternate_templates: list[dict] | None = None
    aliases: dict[str, dict[str, list[str]]] | None = None
    key_regex: dict[str, str] | None = None
    alias: PathInputAliasChange | None = None
    pattern: PathInputPatternChange | None = None


class PathInputRename(BaseModel):
    name: str
    new_name: str


class EntityRef(BaseModel):
    kind: Literal["parameter", "path_input", "variable"]
    name: str


class EntityDeleteRequest(BaseModel):
    """The sidebar's Delete (``entity_delete_service``). ``name`` is a
    pipeline id for a submodule. ``values``: a Parameter's chosen values;
    None = the whole entity."""

    kind: Literal["variable", "parameter", "path_input", "function", "submodule"]
    name: str
    values: list[Any] | None = None
    fingerprint: str | None = None
    reason: str | None = None


class EdgeCreate(BaseModel):
    edge_id: str
    source: str
    target: str
    source_handle: str | None = None
    target_handle: str | None = None


class EdgeDelete(BaseModel):
    edge_id: str
    # Optional: the frontend already has the removed edge's endpoints in
    # local React Flow state — passed through so a hidden DB-derived edge
    # keeps a readable record of its endpoints. Absent for edges deleted some
    # other way (defaults keep the DELETE body optional).
    source: str | None = ""
    target: str | None = ""
    source_handle: str | None = None
    target_handle: str | None = None


class EdgeInScope(BaseModel):
    edge_id: str
    pipeline_id: str | None = ROOT_SCOPE


# --- the calls ---------------------------------------------------------------


def _get_layout(req: ScopeQuery) -> dict:
    return layout_service.get_layout(req.pipeline_id or ROOT_SCOPE)


def _put_layout(req: PositionUpdate) -> dict:
    return layout_service.put_layout(
        req.node_id, req.x, req.y, req.node_type, req.label, req.pipeline_id or ROOT_SCOPE
    )


def _delete_layout(req: NodeRef) -> dict:
    return layout_service.delete_layout(req.node_id)


def _put_node_config(db, req: NodeConfigUpdate) -> dict:
    return layout_service.put_node_config(db, req.node_id, req.config or {})


def _set_shown_argument(db, req: ShownArgument) -> dict:
    return layout_service.set_shown_argument(db, req.node_id, req.argument, req.shown)


def _set_where_filters(db, req: WhereFiltersUpdate) -> dict:
    return layout_service.set_where_filters(db, req.node_id, req.filters)


def _set_distribute(db, req: DistributeOption) -> dict:
    return layout_service.set_distribute(db, req.node_id, req.value)


def _set_output_ports(db, req: OutputPorts) -> dict:
    return layout_service.set_output_ports(db, req.node_id, req.ports, req.renames)


def _get_notes() -> dict:
    return layout_service.get_notes()


def _set_note(req: NoteUpdate) -> dict:
    return layout_service.set_note(req.key, req.text)


def _get_parameters() -> list:
    return layout_service.get_parameters()


def _create_parameter(req: ParameterCreate) -> dict:
    """Create a Parameter. ``values`` is the final, already-computed flat
    list -- range generation (start/end/step) is a frontend concern. Empty
    creates a Parameter with NO values, matching the 'New parameter' form,
    which only collects a name; it used to scaffold a placeholder ``0``,
    which is indistinguishable from a declared value once written."""
    return layout_service.create_parameter(req.name, req.values)


def _update_parameter(req: ParameterUpdate) -> dict:
    """Rewrite an existing Parameter's declaration in source.

    One route whatever the value count -- adding a value is adding an
    argument, not a change of kind (D6).

    Returns ``{"ok": False, "reason": "read_only", "file", "line"}`` when the
    Parameter is declared outside the configured entities file, so the
    frontend can render "declared in foo.py:42" rather than a generic hint.
    An empty ``values`` is accepted -- a Parameter's value set may be empty at
    any time, not only at creation -- and anything wired to it then fails
    loudly at run rather than running with an invented value.

    ``group`` marks the list as one generated set, for display only.
    """
    if req.action:
        return layout_service.edit_parameter_values(
            req.name, req.action, req.values, req.pipeline_id, req.old, req.group
        )
    return layout_service.update_parameter(
        req.name, req.values, req.description or "", req.group
    )


def _delete_parameter(req: NamedInScope) -> dict:
    """Hides the node only — the source declaration is untouched."""
    return layout_service.delete_parameter(req.name, req.pipeline_id or ROOT_SCOPE)


def _refresh_parameter_source(req: ParameterName) -> dict:
    """Re-read the entities file so an externally hand-edited value (e.g. a
    dict/struct too complex for the sidebar's add-value form) shows up
    without the full "Refresh Code" rescan. *name* scopes nothing server-side
    (the reload is whole-file) — it is here for REST-consistency with the
    other single-name parameter routes and for logging only."""
    return layout_service.refresh_parameter_source(req.name)


def _get_path_inputs() -> list:
    result = layout_service.get_path_inputs()
    logger.info("get_path_inputs → %s", result)
    return result


def _create_path_input(req: PathInputCreate) -> dict:
    return layout_service.create_path_input(req.name, req.template or "")


def _path_input_locations(req: PathInputLocations) -> dict:
    """The files a PathInput finds, and the location each is saved at."""
    from scistack_gui.services import path_input_service

    return path_input_service.save_locations(req.name, req.pipeline_id)


def _get_path_input_folder(req: PathInputName) -> dict:
    from scistack_gui.services import path_input_service

    return path_input_service.data_folder(req.name)


def _set_path_input_folder(req: PathInputFolder) -> dict:
    return layout_service.set_path_input_folder(req.name, req.folder, req.only_this)


def _update_path_input(req: PathInputUpdate) -> dict:
    """Rewrite an existing PathInput's declaration in source.

    ``alternate_templates`` re-renders it as ``EachOf(PathInput(...), ...)``
    under the same name — that is what "multiple templates" is, not a
    separate concept. ``aliases`` belong to the primary template (each
    alternate dict carries its own). ``key_regex`` likewise.
    """
    from scistack_gui.services.path_input_service import merged_declaration

    sent = req.model_dump(exclude_unset=True, exclude={"name"})
    return layout_service.update_path_input(req.name, **merged_declaration(req.name, sent))


def _rename_path_input(req: PathInputRename) -> dict:
    """Rename a PathInput's declaration in the entities file, and move every
    canvas placement, edge and note keyed by its name
    (``layout_service.rename_path_input``). The template is unchanged, so
    its run history stays attached."""
    return layout_service.rename_path_input(req.name, req.new_name)


def _delete_path_input(req: NamedInScope) -> dict:
    """Hides the node only — the source declaration is untouched (never
    delete, mark hidden). To CHANGE a template, use ``update_path_input``."""
    return layout_service.delete_path_input(req.name, req.pipeline_id or ROOT_SCOPE)


def _deep_copy_path_input(req: NodeRef) -> dict:
    """Opt-in fork: give this ONE PathInput node placement an independent
    named definition, leaving every other placement of the original name
    untouched (see layout_service.deep_copy_path_input)."""
    return layout_service.deep_copy_path_input(req.node_id)


def _get_entity_editability(req: EntityRef) -> dict:
    """Whether the GUI may edit this entity's declaration -- asked up front
    so a panel can grey its controls out instead of accepting input the
    write then refuses. Same answer the write path uses
    (``target_file_service.entity_editability``, the one owner)."""
    from scistack_gui.services.target_file_service import entity_editability

    result = entity_editability(req.kind, req.name)
    logger.info(
        "get_entity_editability: %s '%s' -> editable=%s reason=%s file=%s line=%s",
        req.kind,
        req.name,
        result["editable"],
        result["reason"],
        result["file"],
        result["line"],
    )
    return result


def _delete_entity_plan(db, req: EntityDeleteRequest) -> dict:
    """The sidebar Delete's dry run: the data (downstream included), the
    declaration, the canvas placements, and anything that blocks it. Writes
    nothing (``entity_delete_service.delete_entity_plan``)."""
    from scistack_gui.services.entity_delete_service import delete_entity_plan

    return delete_entity_plan(db, req.kind, req.name, req.values)


def _delete_entity(db, req: EntityDeleteRequest) -> dict:
    """The sidebar's Delete: data + downstream, canvas nodes, declaration.
    One undoable call, so one Ctrl Z restores all of it (the data from scidb's
    trash). Refused if the data changed since the plan (``fingerprint``)."""
    from scistack_gui.services.entity_delete_service import delete_entity

    return delete_entity(
        db, req.kind, req.name, req.values, fingerprint=req.fingerprint, reason=req.reason
    )


def _put_edge(db, req: EdgeCreate) -> dict:
    return layout_service.put_edge(
        db, req.edge_id, req.source, req.target, req.source_handle, req.target_handle
    )


def _delete_edge(db, req: EdgeDelete) -> dict:
    return layout_service.delete_edge(
        db,
        req.edge_id,
        req.source or "",
        req.target or "",
        req.source_handle,
        req.target_handle,
    )


def _unhide_edge(db, req: EdgeInScope) -> dict:
    return layout_service.unhide_edge(db, req.edge_id, req.pipeline_id or ROOT_SCOPE)


def _get_hidden_edges(db, req: HiddenEdgesQuery) -> list:
    return layout_service.get_hidden_edges(db, req.pipeline_id)


_BAD_REQUEST = {ValueError: 400}

LAYOUT_HANDLERS: tuple[Handler, ...] = (
    Handler("get_layout", "/layout", ScopeQuery, _get_layout, needs_db=False, http_method="GET"),
    Handler("put_layout", "/layout/{node_id}", PositionUpdate, _put_layout, needs_db=False, http_method="PUT", undoable=True, undo_label="move node"),
    Handler("delete_layout", "/layout/{node_id}", NodeRef, _delete_layout, needs_db=False, http_method="DELETE", undoable=True, undo_label="remove node"),
    Handler("put_node_config", "/layout/{node_id}/config", NodeConfigUpdate, _put_node_config, http_method="PUT", undoable=True, undo_label="node settings"),
    Handler("set_shown_argument", "/layout/{node_id}/arguments", ShownArgument, _set_shown_argument, http_method="PUT", undoable=True, undo_label="show argument"),
    Handler("set_output_ports", "/layout/{node_id}/outputs", OutputPorts, _set_output_ports, http_method="PUT", undoable=True, undo_label="output ports"),
    Handler("set_where_filters", "/layout/{node_id}/where", WhereFiltersUpdate, _set_where_filters, http_method="PUT", undoable=True, undo_label="where= filters"),
    Handler("set_distribute", "/layout/{node_id}/distribute", DistributeOption, _set_distribute, http_method="PUT", http_errors=_BAD_REQUEST, undoable=True, undo_label="distribute rows"),
    Handler("get_notes", "/notes", None, _get_notes, needs_db=False, http_method="GET"),
    Handler("set_note", "/notes/{key:path}", NoteUpdate, _set_note, needs_db=False, http_method="PUT", undoable=True, undo_label="edit note"),
    Handler("get_parameters", "/parameters", None, _get_parameters, needs_db=False, http_method="GET"),
    Handler("create_parameter", "/parameters", ParameterCreate, _create_parameter, needs_db=False, undoable=True, undo_label="add parameter"),
    Handler("update_parameter", "/parameters/{name}", ParameterUpdate, _update_parameter, needs_db=False, http_method="PUT", undoable=True, undo_label="edit parameter"),
    Handler("delete_parameter", "/parameters/{name}", NamedInScope, _delete_parameter, needs_db=False, http_method="DELETE", body=True, undoable=True, undo_label="remove parameter"),
    Handler("refresh_parameter_source", "/parameters/{name}/refresh-source", ParameterName, _refresh_parameter_source, needs_db=False, body=False, undoable=False),
    Handler("get_path_inputs", "/path-inputs", None, _get_path_inputs, needs_db=False, http_method="GET"),
    Handler("create_path_input", "/path-inputs", PathInputCreate, _create_path_input, needs_db=False, undoable=True, undo_label="add path input"),
    Handler("update_path_input", "/path-inputs/{name}", PathInputUpdate, _update_path_input, needs_db=False, http_method="PUT", undoable=True, undo_label="edit path input"),
    Handler("path_input_locations", "/path-inputs/{name}/locations", PathInputLocations, _path_input_locations, needs_db=False, holds_db_lock=False, undoable=False, http_errors=_BAD_REQUEST),
    Handler("get_path_input_folder", "/path-inputs/{name}/folder", PathInputName, _get_path_input_folder, needs_db=False, holds_db_lock=False, http_method="GET", http_errors={KeyError: 404}),
    Handler("set_path_input_folder", "/path-inputs/{name}/folder", PathInputFolder, _set_path_input_folder, needs_db=False, http_method="PUT", undoable=True, undo_label="choose data folder"),
    Handler("rename_path_input", "/path-inputs/{name}/rename", PathInputRename, _rename_path_input, needs_db=False, undoable=True, undo_label="rename path input"),
    Handler("delete_path_input", "/path-inputs/{name}", NamedInScope, _delete_path_input, needs_db=False, http_method="DELETE", body=True, undoable=True, undo_label="remove path input"),
    Handler("deep_copy_path_input", "/path-inputs/{node_id}/deep-copy", NodeRef, _deep_copy_path_input, needs_db=False, http_errors=_BAD_REQUEST, body=False, undoable=True, undo_label="copy path input"),
    Handler("get_entity_editability", "/entities/{kind}/{name}/editability", EntityRef, _get_entity_editability, needs_db=False, http_method="GET"),
    Handler("delete_entity_plan", "/entities/delete-plan", EntityDeleteRequest, _delete_entity_plan, http_errors=_BAD_REQUEST, undoable=False),
    Handler("delete_entity", "/entities/delete", EntityDeleteRequest, _delete_entity, http_errors=_BAD_REQUEST, undoable=True, undo_label="delete"),
    Handler("put_edge", "/edges/{edge_id}", EdgeCreate, _put_edge, http_method="PUT", http_errors=_BAD_REQUEST, undoable=True, undo_label="connect"),
    Handler("delete_edge", "/edges/{edge_id}", EdgeDelete, _delete_edge, http_method="DELETE", body=True, undoable=True, undo_label="disconnect"),
    Handler("unhide_edge", "/edges/{edge_id}/unhide", EdgeInScope, _unhide_edge, body=True, undoable=True, undo_label="show edge"),
    Handler("get_hidden_edges", "/edges/hidden", HiddenEdgesQuery, _get_hidden_edges, http_method="GET"),
)

install_routes(router, LAYOUT_HANDLERS)
