"""
Nested-pipeline scopes and hypotheses — the handler table for both
transports (``api/handlers.py``; plan-gui-nested-pipelines.md Part A).

    GET    /api/pipelines                      list_pipelines — scopes (closed too) + use edges
    POST   /api/pipelines                      create_pipeline
    PUT    /api/pipelines/{pipeline_id}        rename_pipeline (root included)
    DELETE /api/pipelines/{pipeline_id}        delete_pipeline — remove a submodule (guards apply;
                                               never deletes data — pipeline_store.hide_pipeline)
    POST   /api/pipelines/{pipeline_id}/unhide unhide_pipeline
    GET    /api/pipelines/hidden               get_hidden_pipelines (restore panel)
    GET    /api/pipelines/{pipeline_id}/interface    get_pipeline_interface — the scope's ports
    POST   /api/pipelines/{pipeline_id}/extract      extract_to_submodule — a move, not a copy
    POST   /api/ports/rename                         rename_port
    POST   /api/ports/default                        set_port_default — an input port's default
    GET    /api/ports/{node_id}/default              get_port_default_info — its sidebar panel
    POST   /api/pipeline-uses/{use_id}/duplicate     duplicate_placement
    POST   /api/pipelines/{pipeline_id}/duplicate    duplicate_pipeline — fork its own nodes
    POST   /api/pipelines/{pipeline_id}/paste-nodes  paste_nodes
    GET    /api/pipelines/{pipeline_id}/export       export_pipeline
    GET    /api/pipelines/{pipeline_id}/export-code  export_pipeline_code
    POST   /api/pipelines/import                     import_pipeline
    GET    /api/pipelines/{pipeline_id}/plan         get_pipeline_plan
    POST   /api/pipelines/{pipeline_id}/run          start_pipeline_run
    POST   /api/pipelines/{pipeline_id}/uses         add_pipeline_use
    PUT    /api/pipeline-uses/{use_id}/binding       update_use_binding
    DELETE /api/pipeline-uses/{use_id}               remove_pipeline_use
    GET    /api/hypotheses                     list_hypotheses (top-level pipelines, open or closed)
    POST   /api/hypotheses                     create_hypothesis
    PUT    /api/hypotheses/{pipeline_id}       update_hypothesis (research question,
                                               statement, evidence)
    POST   /api/hypotheses/{pipeline_id}/open  set_pipeline_open — open or close its tab
    POST   /api/hypotheses/{pipeline_id}/duplicate  duplicate_hypothesis (new tab)
    GET    /api/variables/{variable}/origins   variable_origins — the steps that make it, on any canvas

Store-level ValueErrors (cycles, duplicate
names, unknown ids, binding-key whitelist) map to HTTP 400 with the store's
message; the RPC transport reports them through its one error frame.
"""

import logging
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from scistack_gui.api.handlers import Handler, install_routes
from scistack_gui.services import scope_service

logger = logging.getLogger(__name__)

router = APIRouter()


class PipelineRef(BaseModel):
    pipeline_id: str


class PipelineCreate(BaseModel):
    name: str


class VariableRef(BaseModel):
    variable: str


class PipelineRename(BaseModel):
    pipeline_id: str
    name: str


class HypothesisUpdate(BaseModel):
    pipeline_id: str
    research_question: str | None = None
    hypothesis_statement: str | None = None
    evidence_for: list | None = None
    evidence_against: list | None = None
    #: The tab's key scope, ``{key: [values]}`` (scidb.store.key_scope).
    #: Omitted: unchanged. ``{}``: no scope.
    key_scope: dict | None = None


class ExtractToSubmodule(BaseModel):
    pipeline_id: str
    node_ids: list[str]
    name: str


class PasteNodes(BaseModel):
    pipeline_id: str
    source_pipeline_id: str
    node_ids: list[str]
    x: float | None = 0.0
    y: float | None = 0.0


class PipelineOpen(BaseModel):
    pipeline_id: str
    open: bool
    #: What asked, for the log: strip, list, start, link.
    source: str = "api"


class ImportPipeline(BaseModel):
    document: dict
    #: False: a top-level pipeline arrives closed ("Open after import").
    open: bool = True


class PortRename(BaseModel):
    node_id: str
    name: str


class PortRef(BaseModel):
    node_id: str


class PortDefault(BaseModel):
    node_id: str
    #: Any plain (JSON) value; None is a valid default. ``clear`` removes it.
    value: Any = None
    clear: bool = False


class PlacementDuplicate(BaseModel):
    use_id: str
    name: str


class PipelinePlanQuery(BaseModel):
    pipeline_id: str
    target: str | None = ""


class PipelineRunRequest(BaseModel):
    pipeline_id: str
    mode: str | None = "all"  # all | until | endpoints
    target: str | None = ""  # step/fn name (mode="until")
    skip_computed: bool | None = True
    run_id: str | None = None


class UseCreate(BaseModel):
    parent_pipeline_id: str
    child_pipeline_id: str
    binding: dict | None = None
    x: float | None = 0.0
    y: float | None = 0.0


class BindingUpdate(BaseModel):
    use_id: str
    binding: dict


class UseRef(BaseModel):
    use_id: str


# --- the calls ---------------------------------------------------------------


def _list_pipelines() -> dict:
    return scope_service.list_pipelines()


def _create_pipeline(req: PipelineCreate) -> dict:
    return scope_service.create_pipeline(req.name)


def _rename_pipeline(req: PipelineRename) -> dict:
    return scope_service.rename_pipeline(req.pipeline_id, req.name)


def _delete_pipeline(req: PipelineRef) -> dict:
    """Hides the pipeline (never deletes data) — see scope_service.hide_pipeline."""
    return scope_service.hide_pipeline(req.pipeline_id)


def _unhide_pipeline(req: PipelineRef) -> dict:
    return scope_service.unhide_pipeline(req.pipeline_id)


def _get_hidden_pipelines() -> dict:
    return scope_service.list_hidden_pipelines()


def _variable_origins(req: VariableRef) -> dict:
    from scistack_gui.services.origin_service import variable_origins

    return variable_origins(req.variable)


def _list_hypotheses() -> dict:
    return scope_service.list_hypotheses()


def _create_hypothesis(req: PipelineCreate) -> dict:
    return scope_service.create_hypothesis(req.name)


def _update_hypothesis(req: HypothesisUpdate) -> dict:
    return scope_service.update_hypothesis(
        req.pipeline_id,
        research_question=req.research_question,
        hypothesis_statement=req.hypothesis_statement,
        evidence_for=req.evidence_for,
        evidence_against=req.evidence_against,
        key_scope=req.key_scope,
    )


def _set_pipeline_open(req: PipelineOpen) -> dict:
    return scope_service.set_pipeline_open(req.pipeline_id, req.open, req.source)


def _get_pipeline_interface(req: PipelineRef) -> dict:
    return scope_service.pipeline_interface(req.pipeline_id)


def _rename_port(req: PortRename) -> dict:
    return scope_service.rename_port(req.node_id, req.name)


def _set_port_default(req: PortDefault) -> dict:
    return scope_service.set_port_default(req.node_id, req.value, req.clear)


def _get_port_default_info(req: PortRef) -> dict:
    return scope_service.port_default_info(req.node_id)


def _duplicate_placement(req: PlacementDuplicate) -> dict:
    return scope_service.duplicate_placement(req.use_id, req.name)


def _extract_to_submodule(req: ExtractToSubmodule) -> dict:
    return scope_service.extract_to_submodule(req.pipeline_id, req.node_ids, req.name)


def _duplicate_pipeline(req: PipelineRename) -> dict:
    return scope_service.duplicate_pipeline(req.pipeline_id, req.name)


def _duplicate_hypothesis(req: PipelineRename) -> dict:
    return scope_service.duplicate_hypothesis(req.pipeline_id, req.name)


def _paste_nodes(req: PasteNodes) -> dict:
    """Copy/paste a node selection into this scope (to-do #5) — may be the
    same scope as ``source_pipeline_id`` (duplicate in place) or a
    different one (paste between hypotheses)."""
    return scope_service.paste_nodes(
        req.source_pipeline_id, req.node_ids, req.pipeline_id, req.x or 0.0, req.y or 0.0
    )


def _export_pipeline(req: PipelineRef) -> dict:
    """Portable document for the pipeline + everything it uses (to-do #7)
    — writes to exports/ and returns {"path", "document"}."""
    return scope_service.export_pipeline(req.pipeline_id)


def _export_pipeline_code(req: PipelineRef) -> dict:
    """Standalone Python/MATLAB script for the pipeline + everything it
    uses (to-do #6) — writes to exports/ and returns {"path", "language",
    "script", "warnings"}. 400 for a mixed-language closure (unsupported)."""
    return scope_service.export_pipeline_code(req.pipeline_id)


def _import_pipeline(req: ImportPipeline) -> dict:
    """Recreate an exported document with fresh ids (to-do #7)."""
    return scope_service.import_pipeline(req.document, is_open=req.open)


def _get_pipeline_plan(db, req: PipelinePlanQuery) -> list:
    """The plan-preview dialog's data (R2): every canvas step of the scope,
    with its language, plus skipped steps with a ``skip_reason``; nothing
    executes. ``execution_service.plan_pipeline`` owns what Run will do."""
    from scistack_gui.services.execution_service import plan_pipeline

    return plan_pipeline(db, req.pipeline_id, req.target or "")


def _start_pipeline_run(req: PipelineRunRequest, *, transport: str) -> dict:
    """Execute the scope through the backend verbs in a background run
    thread (same relay/cancel machinery as per-node runs).

    The extension's dagPanel.ts is a privileged host that can itself
    generate + dispatch a MATLAB script to the MathWorks terminal (Stage 2);
    the browser has no such host and gets the standalone sidecar instead
    (Stage 3) — see start_pipeline_run's docstring. That is the one thing
    the transport decides.
    """
    from scistack_gui.services.run_service import start_pipeline_run

    return start_pipeline_run(
        req.pipeline_id,
        req.mode or "all",
        req.target or "",
        True if req.skip_computed is None else req.skip_computed,
        req.run_id,
        host_can_dispatch_matlab=(transport == "rpc"),
    )


def _add_pipeline_use(req: UseCreate) -> dict:
    return scope_service.add_pipeline_use(
        req.parent_pipeline_id, req.child_pipeline_id, req.binding, req.x or 0.0, req.y or 0.0
    )


def _update_use_binding(req: BindingUpdate) -> dict:
    return scope_service.update_use_binding(req.use_id, req.binding)


def _remove_pipeline_use(req: UseRef) -> dict:
    return scope_service.remove_pipeline_use(req.use_id)


_BAD_REQUEST = {ValueError: 400}
_NO_DB = {"needs_db": False}

SCOPE_HANDLERS: tuple[Handler, ...] = (
    Handler("list_pipelines", "/pipelines", None, _list_pipelines, http_method="GET", **_NO_DB),
    Handler("create_pipeline", "/pipelines", PipelineCreate, _create_pipeline, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="new pipeline", notify_pipelines_changed=True),
    Handler("rename_pipeline", "/pipelines/{pipeline_id}", PipelineRename, _rename_pipeline, http_method="PUT", http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="rename pipeline", notify_pipelines_changed=True),
    Handler("delete_pipeline", "/pipelines/{pipeline_id}", PipelineRef, _delete_pipeline, http_method="DELETE", http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="remove pipeline"),
    Handler("unhide_pipeline", "/pipelines/{pipeline_id}/unhide", PipelineRef, _unhide_pipeline, http_errors=_BAD_REQUEST, body=False, **_NO_DB, undoable=True, undo_label="restore pipeline"),
    Handler("get_hidden_pipelines", "/pipelines/hidden", None, _get_hidden_pipelines, http_method="GET", **_NO_DB),
    Handler("list_hypotheses", "/hypotheses", None, _list_hypotheses, http_method="GET", **_NO_DB),
    Handler("variable_origins", "/variables/{variable}/origins", VariableRef, _variable_origins, http_method="GET", **_NO_DB),
    Handler("create_hypothesis", "/hypotheses", PipelineCreate, _create_hypothesis, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="new pipeline", notify_pipelines_changed=True),
    Handler("update_hypothesis", "/hypotheses/{pipeline_id}", HypothesisUpdate, _update_hypothesis, http_method="PUT", http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="edit pipeline description or keys", notify_pipelines_changed=True),
    Handler("set_pipeline_open", "/hypotheses/{pipeline_id}/open", PipelineOpen, _set_pipeline_open, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="open or close pipeline", notify_pipelines_changed=True),
    Handler("get_pipeline_interface", "/pipelines/{pipeline_id}/interface", PipelineRef, _get_pipeline_interface, http_method="GET", **_NO_DB),
    Handler("rename_port", "/ports/rename", PortRename, _rename_port, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="rename port"),
    Handler("get_port_default_info", "/ports/{node_id}/default", PortRef, _get_port_default_info, http_method="GET", http_errors=_BAD_REQUEST, **_NO_DB),
    Handler("set_port_default", "/ports/default", PortDefault, _set_port_default, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="set port default"),
    Handler("duplicate_placement", "/pipeline-uses/{use_id}/duplicate", PlacementDuplicate, _duplicate_placement, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="duplicate submodule"),
    Handler("extract_to_submodule", "/pipelines/{pipeline_id}/extract", ExtractToSubmodule, _extract_to_submodule, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="extract to submodule"),
    Handler("duplicate_pipeline", "/pipelines/{pipeline_id}/duplicate", PipelineRename, _duplicate_pipeline, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="duplicate pipeline"),
    Handler("duplicate_hypothesis", "/hypotheses/{pipeline_id}/duplicate", PipelineRename, _duplicate_hypothesis, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="copy pipeline", notify_pipelines_changed=True),
    Handler("paste_nodes", "/pipelines/{pipeline_id}/paste-nodes", PasteNodes, _paste_nodes, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="paste"),
    Handler("export_pipeline", "/pipelines/{pipeline_id}/export", PipelineRef, _export_pipeline, http_method="GET", http_errors=_BAD_REQUEST, **_NO_DB),
    Handler("export_pipeline_code", "/pipelines/{pipeline_id}/export-code", PipelineRef, _export_pipeline_code, http_method="GET", http_errors=_BAD_REQUEST, **_NO_DB),
    Handler("import_pipeline", "/pipelines/import", ImportPipeline, _import_pipeline, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="import pipeline", notify_pipelines_changed=True),
    Handler("get_pipeline_plan", "/pipelines/{pipeline_id}/plan", PipelinePlanQuery, _get_pipeline_plan, http_method="GET", http_errors=_BAD_REQUEST, shares_reads=True),
    Handler("start_pipeline_run", "/pipelines/{pipeline_id}/run", PipelineRunRequest, _start_pipeline_run, http_errors=_BAD_REQUEST, wants_transport=True, **_NO_DB, undoable=False),
    Handler("add_pipeline_use", "/pipelines/{parent_pipeline_id}/uses", UseCreate, _add_pipeline_use, http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="place pipeline"),
    Handler("update_use_binding", "/pipeline-uses/{use_id}/binding", BindingUpdate, _update_use_binding, http_method="PUT", http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="edit binding"),
    Handler("remove_pipeline_use", "/pipeline-uses/{use_id}", UseRef, _remove_pipeline_use, http_method="DELETE", http_errors=_BAD_REQUEST, **_NO_DB, undoable=True, undo_label="remove pipeline node"),
)

install_routes(router, SCOPE_HANDLERS)
