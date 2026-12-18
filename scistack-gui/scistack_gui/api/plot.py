"""
Plot Studio — the handler table for both transports.

Each :class:`~scistack_gui.api.handlers.Handler` below is one Plot Studio
operation, declared ONCE: ``server.py`` takes its JSON-RPC method from
:func:`rpc_methods` and its lock policy from :func:`self_managed`;
:func:`install_routes` builds the HTTP route (mounted under ``/api``). The
frontend's route map (``frontend/src/api.ts``) names the same paths, and
``tests/test_api_handlers.py`` checks that it does.

    POST /api/plot/describe                 plot_describe
    POST /api/plot/describe-function        plot_describe_function
    POST /api/plot/node-figure              plot_node_figure
    POST /api/plot/node-save                plot_node_save
    POST /api/plot/capabilities             plot_capabilities
    POST /api/plot/mark-members             plot_mark_members
    POST /api/plot/variant-graph            plot_variant_graph
    POST /api/plot/grouping-graph           plot_grouping_graph
    POST /api/plot/grouping-columns         plot_grouping_columns
    POST /api/plot/grouping-default-variant plot_grouping_default_variant
    POST /api/plot/locations                plot_location_tree
    POST /api/plot/resolve                  plot_resolve
    POST /api/plot/export                   plot_export
    POST /api/plot/add-to-pipeline          plot_add_to_pipeline
    POST /api/plot/save                     plot_save_start
    POST /api/plot/invalidate               plot_invalidate
    POST /api/plot/saved/list               plot_saved_list
    POST /api/plot/saved/save               plot_saved_save
    POST /api/plot/saved/open               plot_saved_open
    POST /api/plot/saved/rename             plot_saved_rename
    POST /api/plot/saved/hide               plot_saved_hide
    POST /api/plot/saved/history            plot_saved_history
    POST /api/plot/saved/follow-latest      plot_saved_follow_latest
    POST /api/plot/presets/list             plot_preset_list
    POST /api/plot/presets/save             plot_preset_save
    POST /api/plot/presets/apply            plot_preset_apply
    POST /api/plot/presets/rename           plot_preset_rename
    POST /api/plot/presets/hide             plot_preset_hide
    POST /api/plot/presets/history          plot_preset_history
    POST /api/plot/project-alias            plot_project_alias_set
    POST /api/plot/project-color            plot_project_color_set
    POST /api/plot/new-file                 plot_new_file
    POST /api/plot/figure-hooks             plot_figure_hooks
    POST /api/client-error                  report_client_error
    POST /api/client-build                  report_client_build
    POST /api/client-timing                 report_client_timing
    POST /api/client-canvas-refresh         report_canvas_refresh
    POST /api/client-studio-open            report_studio_open

Lock policy (``holds_db_lock``): a plot resolve spends nearly all of its
time in pandas and matplotlib, with the database touched only while the
variable frames load. Holding the file lock for the rest of it blocked
MATLAB for the full duration — the 2026-09-11 log shows one 31-second hold
for work that needed the database for well under a second of it. So every
handler whose service takes the connection itself declares
``holds_db_lock=False``; a handler declared so that then forgets to wrap
its own access fails with a closed connection rather than silently working,
because the JSON-RPC server closes the connection whenever the refcount
hits zero. The two that keep the blanket hold: ``plot_add_to_pipeline``
writes source files and reloads the registry through services that reach
the database by their own routes; ``plot_invalidate`` only drops a dict.
"""

import logging
from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel

from scistack_gui.api.handlers import Handler, install_routes
from scistack_gui.api.spec_params import DerivedParam, PlotSpecParam
from scistack_gui.services import plot_preset_service, plot_service, saved_plot_service
from scistack_gui.services.client_build import report_client_build
from scistack_gui.services.client_canvas import (
    report_canvas_refresh,
    report_scope_navigation,
)
from scistack_gui.services.client_errors import report_client_error
from scistack_gui.services.client_timing import report_client_timing

logger = logging.getLogger(__name__)

router = APIRouter()

_BAD_REQUEST = {ValueError: 400, KeyError: 400}
#: The plotting packages are optional; a missing one is "not implemented".
_NOT_INSTALLED = {RuntimeError: 501}


class DescribeRequest(BaseModel):
    variable: str | None = None
    refresh: bool | None = False
    # Set to plot a CSV instead of the project database (the standalone path).
    csv_path: str | None = None
    #: Open the studio EMPTY (no variable; layers are added from the rail),
    #: instead of on the first plottable measure.
    empty: bool | None = False


class DescribeFunctionRequest(BaseModel):
    #: The plot_ node Plot Studio opens on (placement-qualified id).
    node_id: str
    refresh: bool | None = False


class NodeFigureRequest(BaseModel):
    """One figure of a ``plot_`` node (``node_figure_service``)."""

    node_id: str
    #: Which of the node's figures; past the end means the last one.
    figure_index: int = 0


class NodeSaveRequest(NodeFigureRequest):
    #: The file to write; its extension is the format.
    path: str


class SpecRequest(BaseModel):
    spec: PlotSpecParam
    max_points: int | None = None
    #: Which figure of an ITERATE fan-out to render; None renders all of them.
    figure_index: int | None = None
    #: Open ON this location (`{"subject": "3"}`): the figure it names wins
    #: over `figure_index` (scistackplot `resolve_one(at=)`). Sent once, by a
    #: panel the Data view opened (`initialFigure`).
    figure_at: dict[str, str] | None = None
    csv_path: str | None = None
    #: The preview's size for label/legend decisions: {"mode": "export"} or
    #: {"mode": "pane", "width_px", "height_px"} (plot_service._render_preview).
    preview: dict | None = None
    #: Re-render the last resolve of this exact request (a pane resize).
    reuse_resolved: bool = False
    #: The Plot Studio panel sending this and its request number: a newer
    #: request from the same panel stops this one (plot_service._LATEST_SEQ).
    view_id: str | None = None
    seq: int | None = None
    #: Facts derived by a layer above (test brackets, panel notes, a caption),
    #: merged for this request only through `scistackplot.reduce.diffbars.with_derived`.
    derived: DerivedParam | None = None


class ExportRequest(BaseModel):
    spec: PlotSpecParam
    csv_path: str | None = None
    function_name: str | None = None
    #: Ignored since 2026-12-03: a plot_ step declares no output variable (its
    #: figure is recorded under its PathOutput name). Kept so an older panel
    #: build's request still validates.
    output_variable: str | None = None
    path_template: str | None = None
    derived: DerivedParam | None = None


class VariantGraphRequest(BaseModel):
    variable: str
    # Every function node on the canvas, so nodes outside this variable's chain
    # can still list the versions they have run.
    functions: list[str] | None = None
    csv_path: str | None = None
    #: The canvas the picker is drawing: the root, or a submodule opened in
    #: it. ``node_bindings`` names nodes of this canvas.
    pipeline_id: str | None = None


class GroupingGraphRequest(BaseModel):
    variable: str
    csv_path: str | None = None
    #: "group" (default: Plot Studio's grouping) or "covariate" (StatStudio's
    #: model formula: numeric variables, the mirror offer).
    purpose: str | None = None


class GroupingColumnsRequest(BaseModel):
    #: The figure's measure — what is being grouped.
    variable: str
    #: The variable whose columns are being listed — what it is grouped BY.
    group_variable: str
    csv_path: str | None = None
    purpose: str | None = None


class GroupingDefaultVariantRequest(BaseModel):
    group_variable: str
    csv_path: str | None = None


class LocationTreeRequest(BaseModel):
    variable: str
    # The plotting layer's column-keyed variant selection ({"Code:bandpass":
    # "3f9c2ab"}). Omitted on the canvas path, where no spec is open: the service
    # falls back to the same default a panel opens on.
    selection: dict | None = None
    problems_only: bool | None = False
    csv_path: str | None = None


class SaveRequest(BaseModel):
    spec: PlotSpecParam
    path: str
    dpi: int | None = 200
    #: Which figure of an ITERATE fan-out to save; None saves all of them.
    #: This also decides what `path` means — one file, or the folder N files
    #: go into. See `plot_service.save_figure`.
    figure_index: int | None = None
    #: png / svg / pdf / eps — validated against what matplotlib can write.
    image_format: str | None = None
    csv_path: str | None = None
    #: Client-chosen job id, so the panel can adopt it before the request
    #: leaves; None lets the server mint one.
    job_id: str | None = None
    #: "image" (the figure) or "data" (the plot's long table as CSV).
    what: str | None = "image"
    #: For "data": a key from the capability report's `data_export.depths`;
    #: None is the plotted sample.
    depth: str | None = None
    #: For "data": one column per struct field (default) or a ColName column.
    fields_as_columns: bool | None = True
    derived: DerivedParam | None = None


class SlotCandidatesRequest(BaseModel):
    """Which variables one slot of one layer may take (plot_service.slot_candidates)."""

    spec: PlotSpecParam | None = None
    #: The layer's name; None for a layer not added yet.
    layer: str | None = None
    #: The slot: `value` / `y` / `x` / a plot type's parameter.
    slot: str = "y"


def _slot_candidates(db, req: SlotCandidatesRequest) -> dict:
    return plot_service.slot_candidates(db, req.spec, req.layer, req.slot)


class LayerLabelRequest(BaseModel):
    """The words telling a new layer's variant apart from the plot's other
    layers of the same variable (plot_service.layer_label)."""

    spec: PlotSpecParam | None = None
    variable: str
    #: The new slot's explicit variant, `{column: level}`; empty = default.
    variant: dict[str, str] = {}


def _layer_label(db, req: LayerLabelRequest) -> dict:
    return plot_service.layer_label(db, req.spec, req.variable, req.variant)


class SavedListRequest(BaseModel):
    #: Only the plots drawing this variable in any slot; None lists them all
    #: (saved plots are per project since layers, 2026-12-09).
    variable: str | None = None


class SavedSaveRequest(BaseModel):
    #: Unique in the project (`scistackplotdb.unique_plot_name` offers one).
    name: str
    spec: PlotSpecParam
    #: The panel's own view settings (preview mode, aspect choice, figure
    #: index), stored verbatim; the frontend owns their meaning.
    view: dict | None = None
    #: False: saving onto a DIFFERENT plot's name comes back as a question
    #: (`{"ok": False, "exists": ...}`) instead of adding a version to it.
    overwrite: bool | None = True
    #: The plot the panel has open. Saving under its own name is never a question.
    current_plot_id: str | None = None
    #: The table's test settings, saved WITH the figure (one record per tab):
    #: a `StatsSpec.to_dict()` without its design. Read strictly on save.
    stats: dict | None = None
    #: Also place the saved plot (and its statistics) on the canvas as permanent
    #: plot_/stat_ nodes (issue #19); the reply's `pipeline` says what was placed.
    add_to_pipeline: bool | None = False
    #: The canvas scope to place them on; None = the root canvas.
    pipeline_id: str | None = None
    #: The instance node Plot Studio was opened from: re-saving updates THAT
    #: node (plan F4). None = the only instance, or a new one.
    node_id: str | None = None


class DuplicateInstanceRequest(BaseModel):
    """Plot Studio's Duplicate: copy the instance node Plot Studio was opened
    from (plot_instance_service.duplicate_instance)."""

    node_id: str
    pipeline_id: str | None = None


def _duplicate_instance(db, req: DuplicateInstanceRequest) -> dict:
    from scistack_gui.ids import ROOT_SCOPE
    from scistack_gui.services import plot_instance_service

    return {"ok": True, **plot_instance_service.duplicate_instance(
        db, req.node_id, req.pipeline_id or ROOT_SCOPE
    )}


class SavedOpenRequest(BaseModel):
    plot_id: str
    #: None opens the newest version.
    version: int | None = None


class SavedRenameRequest(BaseModel):
    plot_id: str
    name: str


class ProjectAliasRequest(BaseModel):
    """One edit to the project's ``[aliases]`` (scistack.toml)."""

    #: The alias key: a schema key, a variable, ``Variable.Column``, ColName…
    thing: str
    #: When True, ``name`` replaces the thing's name alias ("" / None clears).
    set_name: bool = False
    name: str | None = None
    #: When given, ``alias`` replaces that level's alias ("" / None clears).
    level: str | None = None
    alias: str | None = None


class NewFileRequest(BaseModel):
    """"New plot type" / "New hook": write a starting template into a code folder."""

    #: ``"plot_function"`` or ``"hook"`` (plot_code_service).
    kind: str
    #: The function's name (``plot_raincloud``, ``apply_branding``).
    name: str
    #: One of the folders ``plot_figure_hooks`` lists.
    folder: str


class FigureHooksRequest(BaseModel):
    """The project's ``[[figure_hooks]]``: read it (no ``hooks``), or replace it."""

    #: ``[{"function": name, <option>: value, ...}]`` in order; absent = read.
    hooks: list[dict] | None = None


class ProjectColorRequest(BaseModel):
    """One edit to the project's ``[colors]`` (scistack.toml)."""

    #: The colour key (a schema key, variable, ``Variable.Column``…), or
    #: None for the single mark colour (``[colors] default``).
    thing: str | None = None
    #: The level whose colour is set; required with a ``thing``.
    level: str | None = None
    #: Colour text (``#rrggbb``, ``rgb(r, g, b)``, a name); "" / None clears.
    color: str | None = None


class SavedHideRequest(BaseModel):
    plot_id: str
    #: False un-hides. "Remove" never deletes (feedback_never_delete_mark_hidden).
    hidden: bool | None = True


class SavedHistoryRequest(BaseModel):
    plot_id: str


class SavedFollowLatestRequest(BaseModel):
    plot_id: str


class PresetListRequest(BaseModel):
    #: The panel's raw shape ("scalar", "1d", ...), for each preset's
    #: shape warning. None = no warnings.
    shape: str | None = None


class PresetSaveRequest(BaseModel):
    name: str
    #: The panel's full spec; the data is taken out by scistackplot.model.presets.
    spec: PlotSpecParam
    #: The panel's raw shape, recorded as "made on ... (shape)".
    made_on_shape: str | None = None
    overwrite: bool | None = True
    current_preset_id: str | None = None


class PresetApplyRequest(BaseModel):
    preset_id: str
    #: The panel's CURRENT spec: its data and variable text are kept.
    spec: PlotSpecParam
    version: int | None = None


class PresetRenameRequest(BaseModel):
    preset_id: str
    name: str
    shape: str | None = None


class PresetHideRequest(BaseModel):
    preset_id: str
    hidden: bool | None = True
    shape: str | None = None


class PresetHistoryRequest(BaseModel):
    preset_id: str


class ClientErrorRequest(BaseModel):
    where: str | None = "webview"
    message: str | None = ""
    stack: str | None = None
    component_stack: str | None = None


class ClientBuildRequest(BaseModel):
    """A webview's bundle build (frontend/src/bundleBuild.ts), plus what the
    VS Code host added (extension/src/webviewBuild.ts) — absent in the
    standalone browser build."""

    version: str | None = None
    commit: str | None = None
    built_at: str | None = None
    target: str | None = None
    view: str | None = None
    extension_version: str | None = None
    extension_path: str | None = None
    extension_mode: str | None = None
    verdict: str | None = None
    verdict_detail: str | None = None


class ClientTimingRequest(BaseModel):
    """One timed webview step (frontend PlotStudio/figureStepTiming.ts)."""

    where: str | None = "webview"
    label: str | None = None
    figure_index: int | None = None
    clicks: int | None = None
    queued_ms: float | None = None
    round_trip_ms: float | None = None
    draw_ms: float | None = None
    total_ms: float | None = None


class CanvasRefreshRequest(BaseModel):
    """One applied canvas refresh (frontend components/DAG/canvasRefreshLog.ts)."""

    seq: int | None = None
    trigger: str | None = None
    scope: str | None = None
    nodes: int | None = None
    edges: int | None = None
    get_pipeline_ms: float | None = None
    get_layout_ms: float | None = None
    total_ms: float | None = None
    superseded_by: int | None = None
    # Earlier refresh requests this one stood in for (frontend latestOnly.ts).
    coalesced: int | None = None
    settled: int | None = None
    folded: int | None = None
    dropped: list[dict] | None = None
    # Sent by canvasRefreshLog all along, dropped here until 2026-11-19 (the
    # model ignores unknown fields), so the kept/left-out lines never logged.
    kept: list[dict] | None = None
    suppressed: list[dict] | None = None
    returned: list[dict] | None = None
    discarded: str | None = None
    # Where node positions came from (frontend positionSources.ts).
    placed_on_screen: int | None = None
    placed_saved: int | None = None
    placed_dagre: list[str] | None = None
    saved_unmatched: list[str] | None = None


class ScopeNavigationRequest(BaseModel):
    """One step into a submodule (frontend context/descendInto.ts)."""

    pipeline_id: str | None = None
    before: list[str] | None = None
    after: list[str] | None = None


# --- the calls ---------------------------------------------------------------


def _describe(db, req: DescribeRequest) -> dict:
    return plot_service.describe(
        db,
        req.variable,
        refresh=bool(req.refresh),
        csv_path=req.csv_path,
        empty=bool(req.empty),
    )


def _node_figure(db, req: NodeFigureRequest) -> dict:
    from scistack_gui.services import node_figure_service

    return node_figure_service.draw(db, req.node_id, figure_index=req.figure_index)


def _node_save(db, req: NodeSaveRequest) -> dict:
    from scistack_gui.services import node_figure_service

    return node_figure_service.save(db, req.node_id, req.path, figure_index=req.figure_index)


def _describe_function(db, req: DescribeFunctionRequest) -> dict:
    from scistack_gui.services import custom_plot_service

    return custom_plot_service.describe_function(db, req.node_id, refresh=bool(req.refresh))


def _capabilities(db, req: SpecRequest) -> dict:
    return plot_service.capabilities_for(db, req.spec, csv_path=req.csv_path)


class MarkMembersRequest(BaseModel):
    """The key board's "What is in each line?": which records each mark of
    ``layer`` averages, in the figure named by ``figure`` (its key values;
    the first figure when omitted)."""

    spec: PlotSpecParam
    layer: str
    figure: dict[str, Any] | None = None
    csv_path: str | None = None


def _mark_members(db, req: MarkMembersRequest) -> dict:
    return plot_service.mark_members_for(db, req.spec, req.layer, req.figure, csv_path=req.csv_path)


def _variant_graph(db, req: VariantGraphRequest) -> dict:
    return plot_service.variant_graph(
        db,
        req.variable,
        functions=req.functions or [],
        csv_path=req.csv_path,
        pipeline_id=req.pipeline_id,
    )


def _grouping_graph(db, req: GroupingGraphRequest) -> dict:
    return plot_service.grouping_graph(db, req.variable, csv_path=req.csv_path, purpose=req.purpose or "group")


def _grouping_columns(db, req: GroupingColumnsRequest) -> dict:
    return plot_service.grouping_columns(
        db, req.variable, req.group_variable, csv_path=req.csv_path,
        purpose=req.purpose or "group",
    )


def _grouping_default_variant(db, req: GroupingDefaultVariantRequest) -> dict:
    return plot_service.grouping_default_variant(
        db, req.group_variable, csv_path=req.csv_path
    )


def _location_tree(db, req: LocationTreeRequest) -> dict:
    return plot_service.location_tree(
        db,
        req.variable,
        selection=req.selection,
        problems_only=bool(req.problems_only),
        csv_path=req.csv_path,
    )


def _with_derived(spec: dict, derived: dict | None) -> dict:
    """The request's spec with derived facts joined, for this request only.

    The merge is `scistackplot.reduce.diffbars.with_derived` (manual bars win a
    duplicate pair). The panel keeps saving its own spec, so derived bars are
    never stored. Resolve, export and save all go through here, so the
    exported figure draws the brackets the preview drew.
    """
    if not derived:
        return spec
    from scistackplot.reduce.diffbars import Derived, with_derived

    from scistack_gui.services.plot_service import _spec_from_payload

    merged = with_derived(_spec_from_payload(spec), Derived.from_dict(derived))
    return merged.to_dict()


def _resolve(db, req: SpecRequest) -> dict:
    return plot_service.resolve_figures(
        db,
        _with_derived(req.spec, req.derived),
        max_points=req.max_points,
        figure_index=req.figure_index,
        figure_at=req.figure_at,
        csv_path=req.csv_path,
        preview=req.preview,
        reuse_resolved=req.reuse_resolved,
        view_id=req.view_id,
        seq=req.seq,
    )


def _export(db, req: ExportRequest) -> dict:
    return plot_service.export_code(
        db,
        _with_derived(req.spec, req.derived),
        function_name=req.function_name,
        path_template=req.path_template,
        csv_path=req.csv_path,
    )


def _add_to_pipeline(db, req: ExportRequest) -> dict:
    return plot_service.add_to_pipeline(
        db,
        _with_derived(req.spec, req.derived),
        function_name=req.function_name,
        path_template=req.path_template,
    )


def _save_start(db, req: SaveRequest) -> dict:
    """Start a save job. Returns a job id immediately; progress arrives as
    ``plot_save_progress`` / ``plot_save_complete`` / ``plot_save_failed``
    notifications.

    One method for one figure and for all of them — ``figure_index`` is the
    only difference, and neither fits a request/response budget: a single
    full-resolution figure is ~12 minutes of work (scistack.log 2026-09-11). The
    separate ``save-all`` is gone with the synchronous save it complemented.
    See ``plot_service.start_save_job``.
    """
    return plot_service.start_save_job(
        db,
        _with_derived(req.spec, req.derived),
        req.path,
        dpi=req.dpi if req.dpi is not None else 200,
        figure_index=req.figure_index,
        image_format=req.image_format,
        csv_path=req.csv_path,
        # The client may name the job so it can adopt the id before the request
        # leaves — a fast save can finish before the response arrives, and a
        # panel that learns the id from the response drops those messages.
        job_id=req.job_id,
        # "image" (default) or "data" — the plot's long table as CSV, at
        # `depth` (a key from the capability report's data_export.depths).
        what=req.what or "image",
        depth=req.depth,
        # "One column per field" for a struct variable; the panel's checkbox
        # defaults to on.
        fields_as_columns=req.fields_as_columns is not False,
    )


def _invalidate(db) -> dict:
    return plot_service.invalidate(db)


def _saved_list(db, req: SavedListRequest) -> dict:
    return saved_plot_service.list_plots(db, variable=req.variable)


def _saved_save(db, req: SavedSaveRequest) -> dict:
    return saved_plot_service.save(
        db,
        req.name,
        req.spec,
        req.view,
        overwrite=req.overwrite is not False,
        current_plot_id=req.current_plot_id,
        stats=req.stats,
        add_to_pipeline=bool(req.add_to_pipeline),
        pipeline_id=req.pipeline_id,
        node_id=req.node_id,
    )


def _saved_open(db, req: SavedOpenRequest) -> dict:
    return saved_plot_service.open_plot(db, req.plot_id, req.version)


def _saved_rename(db, req: SavedRenameRequest) -> dict:
    return saved_plot_service.rename(db, req.plot_id, req.name)


def _saved_hide(db, req: SavedHideRequest) -> dict:
    return saved_plot_service.hide(db, req.plot_id, req.hidden is not False)


def _saved_history(db, req: SavedHistoryRequest) -> dict:
    return saved_plot_service.history(db, req.plot_id)


def _saved_follow_latest(db, req: SavedFollowLatestRequest) -> dict:
    return saved_plot_service.follow_latest(db, req.plot_id)


def _preset_list(db, req: PresetListRequest) -> dict:
    return plot_preset_service.list_presets(db, req.shape)


def _preset_save(db, req: PresetSaveRequest) -> dict:
    return plot_preset_service.save(
        db,
        req.name,
        req.spec,
        made_on_shape=req.made_on_shape,
        overwrite=req.overwrite is not False,
        current_preset_id=req.current_preset_id,
    )


def _preset_apply(db, req: PresetApplyRequest) -> dict:
    return plot_preset_service.apply(db, req.preset_id, req.spec, req.version)


def _preset_rename(db, req: PresetRenameRequest) -> dict:
    return plot_preset_service.rename(db, req.preset_id, req.name, req.shape)


def _preset_hide(db, req: PresetHideRequest) -> dict:
    return plot_preset_service.hide(db, req.preset_id, req.hidden is not False, req.shape)


def _preset_history(db, req: PresetHistoryRequest) -> dict:
    return plot_preset_service.history(db, req.preset_id)


def _project_alias_set(req: ProjectAliasRequest) -> dict:
    return plot_service.set_project_alias(
        req.thing,
        set_name=req.set_name,
        name=req.name,
        level=req.level,
        alias=req.alias,
    )


def _new_file(req: NewFileRequest) -> dict:
    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.services import plot_code_service

    return plot_code_service.new_file(get_db_path(), req.kind, req.name, req.folder)


def _figure_hooks(req: FigureHooksRequest) -> dict:
    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.services import plot_code_service

    return plot_code_service.figure_hooks(get_db_path(), req.hooks)


def _project_color_set(req: ProjectColorRequest) -> dict:
    return plot_service.set_project_color(req.thing, level=req.level, color=req.color)


def _client_error(req: ClientErrorRequest) -> dict:
    """The webview caught a render error; write it into the shared log."""
    return report_client_error(req.model_dump())


def _client_build(req: ClientBuildRequest) -> dict:
    """A webview says which bundle it runs; write it into the shared log."""
    return report_client_build(req.model_dump())


class StudioOpenRequest(BaseModel):
    """Which studio opened, and from which entry point (studio-unification
    Stage 0): so scistack.log says which ways in people actually use."""

    kind: str
    opened_from: str | None = None
    variable: str | None = None
    detail: str | None = None


def _studio_open(req: StudioOpenRequest) -> dict:
    logger.info(
        "[Studio] open kind=%s from=%s variable=%s%s",
        req.kind,
        req.opened_from or "unknown",
        req.variable or "-",
        f" {req.detail}" if req.detail else "",
    )
    return {"ok": True}


def _client_timing(req: ClientTimingRequest) -> dict:
    """A webview timed a step (click to drawn); write it into the shared log."""
    return report_client_timing(req.model_dump())


def _canvas_refresh(req: CanvasRefreshRequest) -> dict:
    """The canvas applied a refresh; write it (and anything it wiped) into the log."""
    return report_canvas_refresh(req.model_dump())


def _scope_navigation(req: ScopeNavigationRequest) -> dict:
    """The breadcrumb took a step into a submodule; write it into the log."""
    return report_scope_navigation(req.model_dump())


# ``db_optional=True`` on every row whose request model carries a
# ``csv_path``: with one set, the service builds a ``CsvSource`` and the
# database is never opened (each entry point is already written as
# ``db_connection(..., needed=not csv_path)``). That declaration is what lets
# a **plot-only** server — started with no ``--db`` for Explorer ▸ Plot CSV —
# serve these methods at all: the dispatch would otherwise call ``get_db()``
# and raise before the handler ever saw the request saying it needed none.
#
# ``plot_add_to_pipeline`` and ``plot_invalidate`` are deliberately NOT
# marked: writing an endpoint into the project and dropping the cache are
# things a CSV has nowhere to put.
PLOT_HANDLERS: tuple[Handler, ...] = (
    Handler(
        "plot_describe", "/plot/describe", DescribeRequest, _describe,
        holds_db_lock=False, http_errors=_NOT_INSTALLED, db_optional=True, undoable=False,
    ),
    # A canvas plot_ node, shown one figure at a time (node_figure_service).
    # They take the connection themselves, like describe.
    Handler(
        "plot_node_figure", "/plot/node-figure", NodeFigureRequest, _node_figure,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    Handler(
        "plot_node_save", "/plot/node-save", NodeSaveRequest, _node_save,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    Handler(
        "plot_describe_function", "/plot/describe-function", DescribeFunctionRequest,
        _describe_function, holds_db_lock=False,
        http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    Handler(
        "plot_capabilities", "/plot/capabilities", SpecRequest, _capabilities,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    # On demand (a click on the key board), never with every edit.
    Handler(
        "plot_mark_members", "/plot/mark-members", MarkMembersRequest, _mark_members,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_variant_graph", "/plot/variant-graph", VariantGraphRequest,
        _variant_graph, holds_db_lock=False, http_errors=_BAD_REQUEST,
        db_optional=True, undoable=False,
    ),
    # Read-only picker calls that take the connection inside the service for
    # exactly as long as the query needs it. `plot_grouping_columns` is the
    # one that can cost real time (one DISTINCT per column of a wide sheet).
    Handler(
        "plot_grouping_graph", "/plot/grouping-graph", GroupingGraphRequest,
        _grouping_graph, holds_db_lock=False, http_errors=_BAD_REQUEST,
        db_optional=True, undoable=False,
    ),
    Handler(
        "plot_grouping_columns", "/plot/grouping-columns",
        GroupingColumnsRequest, _grouping_columns,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_grouping_default_variant", "/plot/grouping-default-variant",
        GroupingDefaultVariantRequest, _grouping_default_variant,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_location_tree", "/plot/locations", LocationTreeRequest,
        _location_tree, holds_db_lock=False,
        http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_resolve", "/plot/resolve", SpecRequest, _resolve,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_export", "/plot/export", ExportRequest, _export,
        holds_db_lock=False, http_errors=_BAD_REQUEST, db_optional=True, undoable=False,
    ),
    Handler(
        "plot_add_to_pipeline", "/plot/add-to-pipeline", ExportRequest,
        _add_to_pipeline, http_errors=_BAD_REQUEST, undoable=True, undo_label="add plot to pipeline",
    ),
    Handler(
        "plot_duplicate_instance", "/plot/duplicate-instance", DuplicateInstanceRequest,
        _duplicate_instance, http_errors=_BAD_REQUEST, undoable=True,
        undo_label="duplicate plot instance",
    ),
    # Spawns a thread and returns; the HANDLER touches nothing. Its worker
    # takes the connection through `save_figure` -> `_load` on its own
    # schedule, which is the point — a save must not hold the DuckDB file
    # for the minutes it spends in pandas and matplotlib.
    Handler(
        "plot_save_start", "/plot/save", SaveRequest, _save_start,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, OSError: 400},
        db_optional=True, undoable=False,
    ),
    Handler("plot_invalidate", "/plot/invalidate", None, _invalidate, undoable=False),
    # The rail's slot pickers (layers plan, S4). Takes the connection itself.
    Handler(
        "plot_slot_candidates", "/plot/slot-candidates", SlotCandidatesRequest, _slot_candidates,
        holds_db_lock=False, http_errors=_BAD_REQUEST, undoable=False,
    ),
    # A duplicate layer's default name suffix. Takes the connection itself.
    Handler(
        "plot_layer_label", "/plot/layer-label", LayerLabelRequest, _layer_label,
        holds_db_lock=False, http_errors=_BAD_REQUEST, undoable=False,
    ),
    # Saved plots (.claude/plan-saved-plots.md). Not db_optional: a CSV has
    # nowhere to keep them. The quick reads/writes keep the blanket hold;
    # `plot_saved_open` loads the plot's data frames too, so it takes the
    # connection itself for just that window (the 2026-09-11 rule above).
    # `SavedPlotError` is a ValueError, so a refused name is a 400.
    Handler(
        "plot_saved_list", "/plot/saved/list", SavedListRequest, _saved_list,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_saved_save", "/plot/saved/save", SavedSaveRequest, _saved_save,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_saved_open", "/plot/saved/open", SavedOpenRequest, _saved_open,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    Handler(
        "plot_saved_rename", "/plot/saved/rename", SavedRenameRequest,
        _saved_rename, http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_saved_hide", "/plot/saved/hide", SavedHideRequest, _saved_hide,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_saved_history", "/plot/saved/history", SavedHistoryRequest,
        _saved_history, http_errors=_BAD_REQUEST, undoable=False,
    ),
    # "Switch to latest?" answered Yes: appends a saved version that follows
    # latest, then reopens it (loads frames), so it takes the connection itself
    # like `plot_saved_open`.
    Handler(
        "plot_saved_follow_latest", "/plot/saved/follow-latest",
        SavedFollowLatestRequest, _saved_follow_latest,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    # Plot presets (.claude/plan-plot-presets.md): the same policy as saved
    # plots. `plot_preset_apply` loads the target's data frames, so it takes
    # the connection itself; `PresetError` is a ValueError (a 400).
    Handler(
        "plot_preset_list", "/plot/presets/list", PresetListRequest, _preset_list,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_preset_save", "/plot/presets/save", PresetSaveRequest, _preset_save,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_preset_apply", "/plot/presets/apply", PresetApplyRequest, _preset_apply,
        holds_db_lock=False, http_errors={**_BAD_REQUEST, **_NOT_INSTALLED}, undoable=False,
    ),
    Handler(
        "plot_preset_rename", "/plot/presets/rename", PresetRenameRequest,
        _preset_rename, http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_preset_hide", "/plot/presets/hide", PresetHideRequest, _preset_hide,
        http_errors=_BAD_REQUEST, undoable=False,
    ),
    Handler(
        "plot_preset_history", "/plot/presets/history", PresetHistoryRequest,
        _preset_history, http_errors=_BAD_REQUEST, undoable=False,
    ),
    # Writes scistack.toml, never the database: the project's display aliases
    # (scifor.project.aliases). A refusal (packaged project, no config) is an
    # {ok: false, error} answer the Labels section shows, not an HTTP error.
    Handler(
        "plot_project_alias_set", "/plot/project-alias", ProjectAliasRequest,
        _project_alias_set, holds_db_lock=False, needs_db=False, undoable=True, undo_label="edit alias",
    ),
    # The same for the project's mark colours (scifor.project.colors); the Colours
    # section shows a refusal (packaged project, no config, not a colour).
    Handler(
        "plot_project_color_set", "/plot/project-color", ProjectColorRequest,
        _project_color_set, holds_db_lock=False, needs_db=False, undoable=True, undo_label="edit colour",
    ),
    # Plot types and figure hooks (.claude/plan-plot-types-first-class.md):
    # write a starting template, and read / replace the project's hook list.
    # Files and scistack.toml only; no database.
    Handler(
        "plot_new_file", "/plot/new-file", NewFileRequest, _new_file,
        holds_db_lock=False, needs_db=False, undoable=True, undo_label="new plot code file",
        http_errors={ValueError: 400, FileExistsError: 409, FileNotFoundError: 404},
    ),
    Handler(
        "plot_figure_hooks", "/plot/figure-hooks", FigureHooksRequest, _figure_hooks,
        holds_db_lock=False, needs_db=False, undoable=True, undo_label="edit figure hooks",
        http_errors={ValueError: 400, FileNotFoundError: 404},
    ),
    # Touches no database at all — it only writes a log line, and must still
    # work while MATLAB holds the file (that is exactly when a webview crash
    # is worth hearing about).
    Handler(
        "report_client_error", "/client-error", ClientErrorRequest,
        _client_error, holds_db_lock=False, needs_db=False, undoable=False,
    ),
    # Same shape: a log line, no database, works in a plot-only server and
    # while MATLAB holds the file.
    Handler(
        "report_client_build", "/client-build", ClientBuildRequest,
        _client_build, holds_db_lock=False, needs_db=False, undoable=False,
    ),
    # Same shape again: one timing line, no database.
    Handler(
        "report_client_timing", "/client-timing", ClientTimingRequest,
        _client_timing, holds_db_lock=False, needs_db=False, undoable=False,
    ),
    # And again: one canvas-refresh line (+ a WARN per wiped item), no database.
    Handler(
        "report_canvas_refresh", "/client-canvas-refresh", CanvasRefreshRequest,
        _canvas_refresh, holds_db_lock=False, needs_db=False, undoable=False,
    ),
    # And again: one breadcrumb line, no database.
    Handler(
        "report_scope_navigation", "/client-scope-navigation", ScopeNavigationRequest,
        _scope_navigation, holds_db_lock=False, needs_db=False, undoable=False,
    ),
    # One line per studio opened (Plot or Stat), naming its entry point.
    Handler(
        "report_studio_open", "/client-studio-open", StudioOpenRequest,
        _studio_open, holds_db_lock=False, needs_db=False, undoable=False,
    ),
)

install_routes(router, PLOT_HANDLERS)
