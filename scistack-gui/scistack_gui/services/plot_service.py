"""
Plot Studio backend.

One service, two transports, ONE declaration: ``api/plot.py``'s handler
table (``api/handlers.py``) builds both the FastAPI routes and the JSON-RPC
methods in ``server.py`` from the same rows, so the web GUI and the VS Code
extension cannot drift apart — ``tests/test_api_handlers.py`` checks the
table against both transports and the frontend's route map.

Everything plot-related that is *policy* — which kinds are available, what the
default roles are, how data is reduced — lives in ``scistackplot`` /
``scistackplotdb`` (CLAUDE.md NOTE 3). This module only adapts: it turns JSON
payloads into specs, holds the source cache, and hands results back JSON-safe.

The database handle is the ONE the GUI already owns. A second DuckDB
connection would reintroduce the write-lock contention the MATLAB
run-ownership work resolved — see docs/claude/matlab-run-database-ownership.md.
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import replace
from typing import Any

from scistack_gui.services import custom_plot_service, figure_finish

# The Parameter input-port handle prefix (``param__{argument}``): the same
# constant graph_builder writes edges with, so the two cannot drift.
from scistack_gui.ids import PARAM_ID_PREFIX, ROOT_SCOPE, handle_name, strip_placement

logger = logging.getLogger(__name__)

#: Cached sources, keyed by ``("db", <database file path>)`` or
#: ``("csv", <path>)``.
#:
#: A run that writes records makes a db source stale — it caches whole frames,
#: so a stale one serves PRE-RUN data and the user plots the wrong thing. That
#: is what ``invalidate()`` is for; ``run_service.notify_records_changed`` calls it
#: wherever a run announces ``dag_updated``.
#:
#: Keyed by path rather than by ``id(db)``: CPython reuses ids after garbage
#: collection, so a freshly-opened DatabaseManager could land on a dead entry's
#: key and inherit another database's cached frames.
_sources: dict[tuple, Any] = {}

#: The last figure resolved per source: ``source key -> (request key, spec,
#: figure, labels, index)``. Read ONLY for ``reuse_resolved`` requests — a
#: pane resize or preview-mode toggle, where the panel knows the spec did not
#: change — so it can never serve data the panel was not already showing.
#: Dropped with the source by :func:`invalidate`.
_last_resolved: dict[tuple, tuple] = {}

#: The preview is drawn at 1 pt = 1 px (the text.base convention), so a pane
#: of N px is N / 72 inches of saved figure.
PREVIEW_PX_PER_IN = 72.0


def _resolved_keys(db, spec_payload, figure_index, budget, csv_path) -> tuple:
    """``(source key, request key)`` naming one resolve request."""
    import json

    source = ("csv", csv_path) if csv_path else ("db", _database_path(db))
    request = (
        json.dumps(spec_payload, sort_keys=True, default=str),
        figure_index,
        budget,
    )
    return source, request


def _preview(figure, preview: dict | None, render_plotly, finish) -> dict:
    """The preview fields of one figure: the interactive plotly figure, or,
    when the project's figure hooks finish it, the finished file as an image
    (``figure_finish.preview_fields``).

    ``preview["autosize_text"]`` (the "Auto-size text" button,
    plan-plot-render-time Stage 3) searches an auto spec's text size first,
    at the size the preview is drawn at, so both paths draw the searched
    size; the result is returned as ``auto_text`` (``AutoTextSize.to_dict``)
    and the panel writes its ``reference`` into ``base``. Without it an auto
    spec is drawn at ``textsize.DEFAULT_REFERENCE``, with no search."""
    auto_text = None
    if preview and preview.get("autosize_text"):
        figure = _search_text_size(figure, preview)
        auto_text = figure.auto_text.to_dict() if figure.auto_text is not None else None
    if finish is not None:
        fields = figure_finish.preview_fields(figure, preview, finish)
    else:
        fields = {"figure": _render_preview(figure, preview, render_plotly)}
    if auto_text is not None:
        fields["auto_text"] = auto_text
    return fields


def _search_text_size(figure, preview: dict):
    """``figure`` with its auto text size searched at the preview's size
    (``autosize.settle(search=True)``). A fixed ``base`` comes back as is."""
    from scistackplot.text.autosize import settle

    from scistack_gui.services.custom_plot_service import _preview_size

    width_in, height_in, mode = _preview_size(figure.spec, preview)
    started = time.perf_counter()
    searched = settle(figure, width_in=width_in, height_in=height_in, search=True)
    auto = searched.auto_text
    logger.info(
        "[plot] auto-size text (%s) for %s: %s in %.1fs",
        mode,
        figure.figure_label or "the figure",
        auto.describe() if auto is not None else "fixed size, nothing to search",
        time.perf_counter() - started,
    )
    return searched


def _render_preview(figure, preview: dict | None, render_plotly) -> dict:
    """The plotly payload for one figure, with the EXPORT's label and legend
    decisions applied (``scistackplot.layout_decisions``).

    ``preview`` is what the panel asked for:

    * ``{"mode": "export"}``: decided at ``style.width x height`` and drawn at
      that size, so the preview shows what Save writes;
    * ``{"mode": "pane", "width_px", "height_px"}``: decided at the pane's
      size (px / 72 in) and left to fill the pane. ``meta.preview`` then states
      the export size that would reproduce this view.

    ``None`` (library callers, older panels) renders as before, undecided.
    If the decisions fail, the preview still renders, undecided, and the
    failure is logged; a preview never breaks over its labels.
    """
    if preview is None:
        return render_plotly(figure)
    from scistackplot import layout_decisions

    style = figure.spec.style
    mode = preview.get("mode", "export")
    width_px, height_px = preview.get("width_px"), preview.get("height_px")
    if mode == "pane" and width_px and height_px:
        width_in = float(width_px) / PREVIEW_PX_PER_IN
        height_in = float(height_px) / PREVIEW_PX_PER_IN
        fixed = None
    else:
        mode = "export"
        width_in, height_in = float(style.width), float(style.height)
        fixed = (width_in * PREVIEW_PX_PER_IN, height_in * PREVIEW_PX_PER_IN)
    try:
        decisions = layout_decisions(figure, width_in=width_in, height_in=height_in)
    except Exception:
        logger.exception("[plot] label/legend decisions failed — preview drawn undecided")
        decisions = None
    payload = render_plotly(figure, decisions=decisions, fixed_size_px=fixed)
    payload["layout"]["meta"]["preview"] = {
        "mode": mode,
        "width_in": round(width_in, 2),
        "height_in": round(height_in, 2),
    }
    ticks = (decisions or {}).get("ticks")
    logger.info(
        "[plot] preview (%s) decided at %.2f x %.2f in: ticks %s; legend %s",
        mode,
        width_in,
        height_in,
        ticks.describe() if ticks is not None else "n/a",
        "below" if ((decisions or {}).get("legend") or {}).get("below") else "right/none",
    )
    return payload


def _database_path(db) -> str:
    """The database file a source is keyed on.

    Accepts a ``DatabaseManager`` or a plain path, so callers that hold no
    connection (the MATLAB run threads release it to the sidecar) can still
    name the cache entry.
    """
    return str(getattr(db, "dataset_db_path", None) or db)


def _require_scistackplot():
    """Import the plotting packages, with an actionable message if missing."""
    try:
        import scistackplot  # noqa: F401
        import scistackplotdb  # noqa: F401
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise RuntimeError(
            "Plotting needs the scistackplot and scistackplotdb packages: "
            "pip install scistackplot scistackplotdb"
        ) from exc


def get_source(db, *, refresh: bool = False, csv_path: str | None = None):
    """
    The cached source for this request.

    ``csv_path`` selects the standalone CSV implementation instead of the
    scidb one. Both satisfy the same ``DataSource`` protocol, so nothing below
    this line changes — which is the point: the CSV path stays a first-class
    entry point (right-click a .csv in the Explorer, no project, no database)
    rather than a degraded mode, and keeps the standalone claim exercised.
    """
    _require_scistackplot()

    if csv_path:
        from scistackplot import CsvSource

        key = ("csv", csv_path)
        if refresh or key not in _sources:
            _sources[key] = CsvSource(csv_path)
            logger.info("[plot] built CsvSource for %s", csv_path)
        return _sources[key]

    from scistackplotdb import ScidbSource

    key = ("db", _database_path(db))
    if refresh or key not in _sources:
        _sources[key] = ScidbSource(db)
        logger.info("[plot] built ScidbSource for %s (refresh=%s)", key[1], refresh)
    return _sources[key]


def forget_resolved() -> None:
    """Drop kept resolves (their text was drawn under the config of the
    time) without dropping cached frames — for a config file restored by
    undo, which changes labels and colours but no data."""
    _last_resolved.clear()


def invalidate(db=None) -> dict:
    """Drop cached frames — call after a run may have written records.

    ``db`` may be a ``DatabaseManager`` or a plain path; None drops every
    cached source. Dropping a source that was never built is a no-op, so this
    is safe to call unconditionally after any run.
    """
    if db is None:
        dropped = len(_sources)
        _sources.clear()
        _last_resolved.clear()
    else:
        dropped = 1 if _sources.pop(("db", _database_path(db)), None) else 0
        _last_resolved.pop(("db", _database_path(db)), None)
    logger.info(
        "[plot] source cache invalidated (%s, %d source(s) dropped)",
        "all" if db is None else _database_path(db),
        dropped,
    )
    # Deliberately NOT clearing scidb's discovery cache here. It is TTL-based
    # (a few seconds) by a documented decision — the filesystem changes behind
    # our back, so an event hook would only guess when — and that TTL already
    # expires well inside any run. See ``scidb.provenance.state.DISCOVERY_CACHE_SECONDS``.
    return {"ok": True}


def set_project_alias(
    thing: str,
    *,
    set_name: bool = False,
    name: "str | None" = None,
    level: "str | None" = None,
    alias: "str | None" = None,
) -> dict:
    """Write one PROJECT display alias (``[aliases]`` in scistack.toml).

    The write is ``scistack_gui.project.config.set_project_alias`` (the one writer of
    the file; the grammar is ``scifor.project.aliases``'). No table is dropped: a
    built table reads the project's aliases live
    (``LongTable.aliases_source``), so the next resolve shows the edit. Only
    the kept resolve used for resize re-renders is forgotten, because it
    holds text drawn before the edit.

    A refusal — no config — is ``{ok: False, error}``:
    a state to show beside the box, not a fault.
    """
    from scistack_gui.project.config import _UNCHANGED
    from scistack_gui.project.config import set_project_alias as write_alias
    from scistack_gui.runtime.db import get_db_path

    try:
        table = write_alias(
            get_db_path(),
            thing,
            name=name if set_name else _UNCHANGED,
            level=level,
            alias=alias,
        )
    except (ValueError, FileNotFoundError, OSError) as exc:
        logger.warning("[plot] project alias not written: %s", exc)
        return {"ok": False, "error": str(exc)}
    _last_resolved.clear()
    return {"ok": True, "aliases": table}


def set_project_color(
    thing: "str | None",
    *,
    level: "str | None" = None,
    color: "str | None" = None,
) -> dict:
    """Write one PROJECT mark colour (``[colors]`` in scistack.toml).

    ``thing=None`` is the single mark colour (``[colors] default``). The
    write is ``scistack_gui.project.config.set_project_color`` (which canonicalises
    the colour through ``scistackplot.text.colors.parse_color``). As with
    :func:`set_project_alias`, no table is dropped — a built table reads the
    project's colours live (``LongTable.colors_source``) — and a refusal
    (no config, text that is not a colour) is
    ``{ok: False, error}``.
    """
    from scistack_gui.project.config import set_project_color as write_color
    from scistack_gui.runtime.db import get_db_path

    try:
        table = write_color(get_db_path(), thing, level=level, color=color)
    except (ValueError, FileNotFoundError, OSError) as exc:
        logger.warning("[plot] project colour not written: %s", exc)
        return {"ok": False, "error": str(exc)}
    _last_resolved.clear()
    return {"ok": True, "colors": table}


# ---------------------------------------------------------------------------
# Describe
# ---------------------------------------------------------------------------


def opening_spec(db, table, variable: str):
    """The design a fresh figure OR a fresh stats table opens on, for
    *variable*: the one owner (docs/claude/studio-unification.md), so Plot
    Studio and StatStudio opened on the same variable start from the same
    design. ``default_spec`` owns roles + kind + facet wrap together, and the
    layer's slot starts at the variable's default variant (nothing is
    remembered per variable since 2026-12-09). *db* is unused, kept for the
    callers' signature."""
    from scistackplot import default_spec

    return default_spec(table, variable)


def describe(
    db,
    variable: str | None = None,
    *,
    refresh: bool = False,
    csv_path: str | None = None,
    empty: bool = False,
) -> dict:
    """
    Everything the panel needs to open on a variable.

    ``empty`` opens the studio with NO variable (``PlotSpec.empty``): the
    catalog and the panel's vocabularies, an empty spec and its empty
    capability report. A variable is then added as a layer.

    With no ``variable``, returns just the catalog (what is plottable at all).
    With one, adds that variable's factors, a default spec, and the capability
    report — one round trip from "user right-clicked a node" to a rendered
    panel.
    """
    from contextlib import ExitStack

    from scidb.model.log import Log
    from scistack_gui.runtime.db import db_connection

    # live=True: each phase logs as it starts, so a panel that never opens
    # leaves the step it is stuck in as the last line of scistack.log. Before
    # this, a hang (scistack.log 2026-10-20 10:25:21) was one "reopened
    # connection" line and then silence, naming no step.
    with Log.timer(
        "plot_describe",
        layer="scistack_gui",
        extra=f"variable={variable or '(default)'}",
        live=True,
    ) as timing:
        # The first describe in a process imports pandas + matplotlib (font
        # cache build on a fresh install). Do it before taking the hold, so a
        # slow import never keeps MATLAB out of the database.
        with timing.phase("import_plot_packages"):
            _require_scistackplot()
        # Unlike the spec-driven entry points there is no clean load/compute
        # split here — `describe` interleaves source queries (catalog,
        # stackable, groupable, joinable) with cheap in-memory work, and it
        # runs once when the panel opens rather than on every control change.
        # So the whole body takes the hold; there is nothing worth narrowing
        # further.
        with ExitStack() as hold:
            with timing.phase("acquire_connection"):
                hold.enter_context(db_connection("plot_describe", needed=not csv_path))
            return _describe(
                db,
                variable,
                refresh=refresh,
                csv_path=csv_path,
                timing=timing,
                empty=empty,
            )


def _describe(
    db, variable, *, refresh, csv_path, timing=None, empty=False
) -> dict:
    """:func:`describe`'s body, run with the database connection held.

    ``timing`` is :func:`describe`'s live timer; callers without one (the
    custom-plot layout probe) run the same steps untimed.
    """
    from contextlib import nullcontext

    from scistackplot import presets_payload

    def phase(name: str):
        return timing.phase(name) if timing is not None else nullcontext()

    with phase("build_source"):
        source = get_source(db, refresh=refresh, csv_path=csv_path)
    with phase("catalog"):
        catalog = source.describe()
    _remember_dataset_keys(db, csv_path, catalog.get("schema_keys") or [])
    _remember_dataset_columns(db, csv_path, catalog.get("measures") or [])

    if empty:
        from scistackplot import PlotSpec, capabilities
        from scistackplot.model.design import design_paths

        spec = PlotSpec.empty()
        logger.info("[empty_spec] describe: the studio opens with no variable")
        return {
            "catalog": catalog, "variable": None, "eligible": True, "reason": None,
            "table": None, "spec": spec.to_dict(),
            "capabilities": capabilities(spec, None, schema_keys=dataset_keys(db, csv_path)),
            "design_fields": design_paths(), "joinable_with": [], "stackable_with": [],
            "stackable_refused": {}, "groupable_variables": [], "groupable_refused": {},
            "image_formats": supported_formats(), "figure_presets": presets_payload(),
        }

    # Entry points that name no variable (the CSV command, the palette with an
    # empty box) open on the first plottable measure rather than on nothing.
    if not variable:
        variable = source.default_measure()
    if not variable:
        return {"catalog": catalog, "variable": None}

    with phase("load_table"):
        table = source.get_table([variable])
    reason = _ineligible_reason(table, variable)
    if reason is not None:
        return {
            "catalog": catalog,
            "variable": variable,
            "eligible": False,
            "reason": reason,
            "table": table.describe(),
        }

    with phase("opening_spec"):
        spec = opening_spec(db, table, variable)

    # Offers AND refusals: the variant picker draws every variable node on the
    # canvas, so one it cannot offer has to say why in place.
    with phase("stackable"):
        stacking = (
            source.stackable_report(variable)
            if hasattr(source, "stackable_report")
            else {"offered": source.stackable_with(variable), "rejected": {}}
        )
    stackable = stacking["offered"]
    # Which VARIABLES may group this figure — never their columns.
    #
    # `groupable_report` used to answer both here, which meant every wide
    # variable's per-column work ran on every panel open whether or not anyone
    # looked: 4.2 s for FilteredDelsys and 5.4 s for RawEMG on the user's
    # project (scistack.log 2026-09-15), both offering nothing. The columns are now
    # `plot_grouping_columns`, asked once per variable the user opens.
    with phase("groupable"):
        grouping = source.groupable_variables(variable)
    groupable = grouping["offered"]
    with phase("joinable"):
        joinable = source.joinable_with(variable)
    with phase("capabilities"):
        report = capability_report(spec, table, db=db, csv_path=csv_path)
    # Which optional sections the panel can show, and why. Each of these gates a
    # control that is simply absent when the list is empty, so an empty list has
    # to be visible somewhere — otherwise "no other variable qualifies" and "the
    # feature is missing" look identical from the outside.
    logger.info(
        "[plot] describe(%s): %d stackable %s, %d groupable variable(s) %s "
        "(no column query), %d joinable",
        variable,
        len(stackable),
        stackable,
        len(groupable),
        [(offer["label"], offer["kind"]) for offer in groupable],
        len(joinable),
    )

    from scistackplot.model.design import design_paths

    return {
        "catalog": catalog,
        "variable": variable,
        "eligible": True,
        "reason": None,
        "table": table.describe(),
        "spec": spec.to_dict(),
        "capabilities": report,
        # The fields that decide which rows a figure is made of
        # (`scistackplot.model.design.design_paths`, the one owner): a consumer
        # re-requests test results only when one of these (or `stat_marks`)
        # changes, never for a colour edit.
        "design_fields": design_paths(),
        # Two different offers, deliberately kept apart: variables that can
        # STACK with this one (another series — a variant row) and variables
        # that can be JOINED as its x axis (a relational plot).
        "joinable_with": joinable,
        "stackable_with": stackable,
        # Why each remaining variable is NOT offered, so the picker can draw it
        # refused-with-a-reason instead of leaving it inert and unexplained.
        "stackable_refused": stacking["rejected"],
        # VARIABLES usable as a grouping — one recorded at or above this
        # variable's schema level, so each row gets exactly one of its values.
        # One entry per variable, never per column: a wide sheet arrives with
        # `kind: "columns"` and a count, and WHICH of its columns qualify is
        # `plot_grouping_columns`, asked when the user opens that variable.
        "groupable_variables": groupable,
        "groupable_refused": grouping["rejected"],
        # What this matplotlib can write, so the format dropdown offers exactly
        # what the save will accept rather than a second list that can drift.
        "image_formats": supported_formats(),
        # The aspect-ratio dropdown, in order. Owned by scistackplot (one
        # vocabulary with `aspect_name`, which is what the renderer logs), so
        # the GUI cannot carry a second list that drifts from it.
        "figure_presets": presets_payload(),
    }


def _ineligible_reason(table, variable: str) -> str | None:
    """Why the panel cannot draw ``variable`` at all, or None. The shape rule
    is `scistackplot.is_plottable` (the one owner); free text — a text
    measure with too many distinct values to be categories — is
    `scistackplot.reduce.categorical`'s."""
    from scistackplot import is_plottable
    from scistackplot.reduce.categorical import free_text_reason

    if len(table.frame) == 0:
        # The empty state the design doc insists on naming explicitly: a
        # variable whose pipeline has never run must say so, not draw blank axes.
        return "This variable has no records yet — run the pipeline first."
    shape = table.shape_of(variable)
    if not is_plottable(shape):
        return f"Not plottable: values classify as {shape}."
    reason = free_text_reason(table, variable)
    if reason is not None:
        logger.info("[plot] describe(%s): refused as free text — %s", variable, reason)
    return reason


# ---------------------------------------------------------------------------
# Capabilities and resolution
# ---------------------------------------------------------------------------


def capabilities_for(db, spec_payload: dict, *, csv_path: str | None = None) -> dict:
    """Recompute available plot kinds after the user moves a factor's role."""

    if custom_plot_service.is_custom(spec_payload):
        return custom_plot_service.capabilities_for(db, spec_payload)

    _, spec, table = _load(
        db, spec_payload, csv_path=csv_path, label="plot_capabilities"
    )
    return capability_report(spec, table, db=db, csv_path=csv_path)


def mark_members_for(
    db, spec_payload: dict, layer: str, figure: dict | None = None, *, csv_path: str | None = None,
) -> dict:
    """Which records each mark of ``layer`` averages in one figure
    (``scistackplot.mark_members``, the owner): the key board's "What is in
    each line?". Loaded like the capability report, so it lists the rows the
    figure is drawn from."""
    import scistackplot

    if custom_plot_service.is_custom(spec_payload):
        return {"available": False, "reason": "A plot_ function draws this figure its own way.", "layer": layer, "marks": []}
    started = time.perf_counter()
    _, spec, table = _load(db, spec_payload, csv_path=csv_path, label="plot_mark_members")
    members = scistackplot.mark_members(spec, table, layer, figure)
    logger.info(
        "[plot] mark_members(%s, figure %s): %d mark(s)%s in %.0f ms",
        layer, members.get("figure"), len(members["marks"]),
        "" if members["available"] else f" ({members['reason']})", 1000 * (time.perf_counter() - started),
    )
    return members


#: ``{source key: the dataset's schema keys, outermost first}``, as the
#: catalog last listed them (``_describe``). The capability report needs them
#: for "One figure per" (a key the plotted data lacks is offered greyed, a
#: blank plot is offered every key), and a blank plot has no table and takes
#: no connection, so they cannot be read where the report is built.
_DATASET_KEYS: dict[tuple, list[str]] = {}


def _keys_key(db, csv_path: str | None) -> tuple:
    return ("csv", csv_path) if csv_path else ("db", _database_path(db))


def _remember_dataset_keys(db, csv_path: str | None, keys: list[str]) -> None:
    _DATASET_KEYS[_keys_key(db, csv_path)] = [str(k) for k in keys]


#: ``{dataset: {variable: [column]}}``: the columns of each table-valued
#: variable as the catalog last listed them (``describe()["measures"][]
#: .columns``, the owner), for the Layer pane's column picker. Remembered
#: beside the schema keys for the same reason: the report is built where no
#: catalog is at hand.
_DATASET_COLUMNS: dict[tuple, dict[str, list[str]]] = {}


def _remember_dataset_columns(db, csv_path: str | None, measures: list[dict]) -> None:
    _DATASET_COLUMNS[_keys_key(db, csv_path)] = {
        str(m["name"]): [str(c) for c in m.get("columns") or []] for m in measures if m.get("name")
    }


def with_slot_columns(report: dict, db, csv_path: str | None = None) -> dict:
    """``report`` with every layer slot's ``all_columns``: the columns its
    variable has to choose from (empty for a single-column variable, or
    before any catalog was read). The slot's own choice is ``columns``
    (``Slot.columns``); what choosing means is ``reduce.layers
    .select_columns``."""
    try:
        known = _DATASET_COLUMNS.get(_keys_key(db, csv_path), {})
    except Exception:  # no database open: nothing remembered either
        known = {}
    for layer in report.get("layers") or []:
        for slot in (layer.get("slots") or {}).values():
            columns = known.get(str(slot.get("variable")), [])
            slot["all_columns"] = columns if len(columns) > 1 else []
    return report


def dataset_keys(db, csv_path: str | None = None) -> list[str] | None:
    """The dataset's schema keys as the catalog last listed them, or None
    before any catalog was read (the report then falls back to the keys of
    the plotted table)."""
    try:
        return _DATASET_KEYS.get(_keys_key(db, csv_path))
    except Exception:  # no database open: nothing remembered either
        return None


def capability_report(spec, table, *, db=None, csv_path: str | None = None) -> dict:
    """``scistackplot.capabilities`` with the project's plot types in the kind
    list: the ONE way the GUI builds a built-in figure's report (the panel's
    request, describe, a saved plot opening, a preset applied), so the Chart
    grid never shows the plot types on one path and not another. ``db`` /
    ``csv_path`` name the dataset whose schema keys "One figure per" lists
    (:func:`dataset_keys`)."""
    from scistackplot import capabilities

    from scistack_gui.project.plot_types import plot_type_signatures

    keys = dataset_keys(db, csv_path) if (db is not None or csv_path) else None
    report = capabilities(spec, table, plot_types=plot_type_signatures(), schema_keys=keys)
    if db is not None and not csv_path:
        report["project_keys"] = project_key_relevance(db, spec, table)
    return with_slot_columns(report, db, csv_path) if (db is not None or csv_path) else report


def project_key_relevance(db, spec, table) -> dict:
    """``{key: reason or None}`` for each of the project's derived keys: why
    it cannot mean anything for THIS plot (a per-muscle key beside joint
    angles), or None when it applies. The rule is
    ``scistackplot.model.derived.relevance``; this gathers what it reads:
    the columns of every variable the plot draws (the catalog's, as
    remembered) and the keys of its rows. Recomputed with every report, so
    it follows the layers as they are added and removed. A read that fails
    rules nothing out."""
    from scistackplot.model.derived import relevance

    from scistack_gui.runtime.db import db_connection

    try:
        with db_connection("plot_project_keys"):
            project = get_source(db).project_keys()
        if not project:
            return {}
        known = _DATASET_COLUMNS.get(_keys_key(db, None))
        layered = getattr(spec, "source", None) or spec
        variables = [] if layered.is_empty else list(layered.plotted_variables())
        columns: "set[str] | None" = None
        if known is not None and variables and all(v in known for v in variables):
            columns = {c for v in variables for c in known[v] if len(known[v]) > 1}
        keys = None if table is None else {f.name for f in table.factors if not f.is_field} | set(table.schema_levels)
        out = relevance(project, columns, keys)
    except Exception as exc:  # noqa: BLE001 - a readout; every key is then offered
        logger.warning("[derived_keys] which keys apply to this plot is not known: %s", exc)
        return {}
    left_out = {name: why for name, why in out.items() if why}
    logger.info(
        "[derived_keys] plot of %s (columns %s, keys %s): %d of %d project key(s) do not apply: %s",
        variables, "unknown" if columns is None else len(columns),
        "unknown" if keys is None else sorted(keys), len(left_out), len(out), left_out,
    )
    return out


def variant_graph(
    db,
    variable: str,
    *,
    functions: list[str] | None = None,
    csv_path: str | None = None,
    pipeline_id: str | None = None,
) -> dict:
    """
    Variant axes and per-function versions, for the variant-selection popup.

    ``pipeline_id`` is the canvas the popup is drawing (the root when not
    given, or a submodule the user opened in it): ``node_bindings`` names nodes of that
    canvas. Everything else in the reply is the variable's, whatever the canvas.

    ``functions`` is every function node currently on the canvas: the popup
    mirrors the whole pipeline, so a node outside this variable's chain still
    has to be able to say what versions it has run (and, by their absence, that
    selecting one would not affect this figure).

    A CSV has no provenance and therefore no variants — it returns the empty
    graph rather than an error, so the popup can open and say so.
    """
    from scistack_gui.runtime.db import db_connection

    # The hold spans the whole body: `axis_node_bindings` below builds the
    # pipeline graph, which is its own set of database reads.
    with db_connection("plot_variant_graph", needed=not csv_path):
        return _variant_graph(
            db,
            variable,
            functions=functions,
            csv_path=csv_path,
            pipeline_id=pipeline_id or ROOT_SCOPE,
        )


def default_variant(source, variable: str) -> dict:
    """``{variant column: level}`` a NEW slot of *variable* draws: the one
    rule, ``scistackplot.reduce.variants.slot_selection`` of a slot naming no
    variant (latest code, first parameter values), so the canvas popup, the
    location picker and a panel's new layer cannot disagree.

    Over ``variant_table``, never ``get_table``: the answer reads variant
    levels only, and loading the payload for it once meant 174 M samples
    (2026-09-13, ``.claude/plot-at-scale-plan.md`` §7). In-memory sources
    without it fall back to their (already loaded) table."""
    from scistackplot import Slot
    from scistackplot.reduce.variants import slot_selection

    return slot_selection(_variant_levels(source, variable), Slot(variable))


def _variant_levels(source, variable: str):
    """*variable*'s variant structure without its payload (``variant_table``),
    or the loaded table for a source without one."""
    if hasattr(source, "variant_table"):
        return source.variant_table(variable)
    return source.get_table([variable])


def _variant_graph(db, variable, *, functions, csv_path, pipeline_id=ROOT_SCOPE) -> dict:
    """:func:`variant_graph`'s body, run with the database connection held."""
    source = get_source(db, csv_path=csv_path)
    if csv_path or not hasattr(source, "variant_graph"):
        return {
            "variable": variable,
            "axes": [],
            "versions": {},
            "chain_functions": [],
            # Present-but-empty, not absent: the picker reads this key on every
            # reply, and a CSV having no variants is an answer, not a gap.
            "default_selection": {},
            "combinations": [],
        }
    graph = source.variant_graph(variable, functions or [])

    # What a NEW row for this variable should open on. Sent with the graph
    # because the picker needs it at exactly the moment it has the graph: a row
    # created by "+ Add variant" must arrive already pinned to one variant, or
    # clicking + silently adds every variant of that variable to the figure.
    #
    # Read from scistackplot rather than recomputed here (CLAUDE.md NOTE 3) —
    # the panel's opening pin and a row added later must be the same rule, or
    # the two disagree about what "one variant" means.
    # Over `variant_table` (`default_variant`), never a payload load.
    graph["default_selection"] = default_variant(source, variable)
    # Which combinations have records, so the ⋔ picker can grey a level that
    # would draw nothing with the slot's other choices
    # (`variants.recorded_combinations`, the one owner). Same payload-free table.
    from scistackplot.reduce.variants import recorded_combinations

    graph["combinations"] = recorded_combinations(_variant_levels(source, variable))

    logger.info(
        "[plot] variant_graph(%s): %d axes, %d function(s) with versions, "
        "default selection %s, %d recorded combination(s)",
        variable,
        len(graph["axes"]),
        len(graph["versions"]),
        graph["default_selection"] or "none",
        len(graph["combinations"]),
    )
    graph["node_bindings"] = axis_node_bindings(db, graph["axes"], pipeline_id)
    return graph


def _offers(source, purpose: str, method: str):
    """The source's offer method for ``purpose``: "group" (Plot Studio's
    grouping: ``groupable_*``) or "covariate" (StatStudio's model formula:
    ``covariate_*``, numeric offered). A source without covariate offers (a
    CSV) offers nothing, honestly."""
    if purpose == "group":
        return getattr(source, f"groupable_{method}")
    if purpose == "covariate":
        found = getattr(source, f"covariate_{method}", None)
        return found or (lambda *_: {"offered": [], "rejected": {}})
    raise ValueError(f"purpose must be 'group' or 'covariate', got {purpose!r}")


def grouping_graph(db, variable: str, *, csv_path: str | None = None, purpose: str = "group") -> dict:
    """Which variable nodes may group ``variable``'s figure, and why not.

    The canvas half of the Grouping picker, and the reason it is its own call:
    drawing it must cost no value read and no ``DISTINCT`` on a wide table
    (``ScidbSource.groupable_variables``). Its companion
    :func:`grouping_columns` is the expensive half, asked once per variable the
    user opens rather than once per panel.

    Read-only, like every other picker call. Nothing here touches execution
    state, which is the property ``test_plot_service`` asserts for the variant
    popup and which this one has to keep: a dialog about what to LOOK at must
    never change what a run does.
    """
    from scistack_gui.runtime.db import db_connection

    with db_connection("plot_grouping_graph", needed=not csv_path):
        source = get_source(db, csv_path=csv_path)
        report = _offers(source, purpose, "variables")(variable)
        logger.info(
            "[plot] grouping_graph(%s, %s): %d offered %s, %d refused",
            variable,
            purpose,
            len(report["offered"]),
            [(o["label"], o["kind"]) for o in report["offered"]],
            len(report["rejected"]),
        )
        return report


def grouping_columns(
    db, variable: str, group_variable: str, *, csv_path: str | None = None, purpose: str = "group"
) -> dict:
    """Which columns of ``group_variable`` may group ``variable``'s figure.

    The click half (see :func:`grouping_graph`). One ``SELECT DISTINCT … LIMIT``
    per candidate column, so it is paid for the variable the user actually
    opened and for no other.
    """
    from scistack_gui.runtime.db import db_connection

    with db_connection("plot_grouping_columns", needed=not csv_path):
        source = get_source(db, csv_path=csv_path)
        report = _offers(source, purpose, "columns")(variable, group_variable)
        logger.info(
            "[plot] grouping_columns(%s of %s, %s): %d offered %s, %d refused %s",
            group_variable,
            variable,
            purpose,
            len(report["offered"]),
            [o["label"] for o in report["offered"]],
            len(report["rejected"]),
            report["rejected"] or "",
        )
        return report


def grouping_default_variant(
    db, group_variable: str, *, csv_path: str | None = None
) -> dict:
    """The variant a grouping by ``group_variable`` should open on: latest.

    Separate from the graph so it is asked once per variable the user picks,
    not once per variable drawn — and answered by
    ``ScidbSource.default_variant_for``: what a new slot of that variable
    draws (:func:`default_variant`). One rule for "latest" (CLAUDE.md NOTE 3).
    """
    from scistack_gui.runtime.db import db_connection

    with db_connection("plot_grouping_default_variant", needed=not csv_path):
        source = get_source(db, csv_path=csv_path)
        if not hasattr(source, "default_variant_for"):
            # A CSV has no provenance and so no variants. An empty selection is
            # the honest answer and is inert everywhere downstream.
            return {"variable": group_variable, "selection": {}}
        selection = source.default_variant_for(group_variable)
        logger.info(
            "[plot] grouping_default_variant(%s): %s",
            group_variable,
            selection or "none",
        )
        return {"variable": group_variable, "selection": selection}


def location_tree(
    db,
    variable: str,
    *,
    selection: dict | None = None,
    problems_only: bool = False,
    csv_path: str | None = None,
) -> dict:
    """Per-location status for one variable under one variant — the picker's data.

    ``selection`` is the plotting layer's **column-keyed** variant selection
    (``{"Code:bandpass": "v1"}``), exactly as a ``Slot.variant`` holds it,
    because that is what both callers already have: Plot Studio has the open
    slot, and the canvas popup has ``default_selection``. It is translated to scidb's
    ``branch_params_filter`` by ``scistackplotdb.branch_params_for`` — the layer
    that knows both vocabularies — so the dots and a ``Variant(...).load()``
    cannot disagree about which records a selection names.

    ``selection=None`` on the **canvas** path means "no spec is open": the
    default is :func:`default_variant`, what a new slot draws, so the two entry
    points cannot show different variants of the same variable.

    A CSV has no provenance, so it has no locations to verify: the empty tree is
    returned with a note, rather than an error, so the popup can open and say so.
    """
    from scistack_gui.runtime.db import db_connection

    with db_connection("plot_location_tree", needed=not csv_path):
        return _location_tree(
            db,
            variable,
            selection=selection,
            problems_only=problems_only,
            csv_path=csv_path,
        )


def _location_tree(db, variable, *, selection, problems_only, csv_path) -> dict:
    """:func:`location_tree`'s body, run with the database connection held."""
    _require_scistackplot()
    if csv_path:
        return {
            "variable": variable,
            "schema_keys": [],
            "variant": {},
            "counts": {"green": 0, "amber": 0, "red": 0, "grey": 0},
            "total": 0,
            "green": 0,
            "verdict": "grey",
            "basis": "present_only",
            "notes": [
                "A CSV carries no provenance, so there is nothing to verify "
                "here — schema locations and their status come from the "
                "project database."
            ],
            "roots": [],
            "selection": {},
        }

    from scidb.provenance.locations import location_states, prune_to_problems
    from scistackplotdb import branch_params_for

    source = get_source(db)
    if selection is None:
        selection = default_variant(source, variable)

    tree = location_states(
        variable, variant=branch_params_for(selection) or None, db=db
    )
    if problems_only:
        tree = prune_to_problems(tree)

    payload = tree.to_dict()
    # Echoed back so the picker can label itself with the variant it is
    # describing without having to re-derive the default it did not send.
    payload["selection"] = dict(selection)
    logger.info(
        "[plot] location_tree(%s): %d/%d green (amber=%d, red=%d, excluded=%d) "
        "basis=%s selection=%s%s",
        variable,
        payload["green"],
        payload["total"],
        payload["counts"].get("amber", 0),
        payload["counts"].get("red", 0),
        payload["counts"].get("grey", 0),
        payload["basis"],
        selection or "none",
        " [problems only]" if problems_only else "",
    )
    for note in payload["notes"]:
        logger.warning("[plot] location_tree(%s): %s", variable, note)
    return payload



def axis_node_bindings(db, axes: list[dict], pipeline_id: str = ROOT_SCOPE) -> dict:
    """Which canvas node supplies each variant axis — ``{column: node_id}``.

    **Bound by PORT, never by name.** An edge into a function carries
    ``targetHandle = "in__<the function's own argument name>"``
    (``graph_builder.build_edges``, both the DB-derived and the manual path),
    and that argument name is exactly ``VariantAxis.param``. So the node feeding
    that port is the node holding the axis — whatever the node is called, and
    whatever type it is.

    The popup used to do this itself by comparing ``axis.param`` against a
    node's **label**, which is the Parameter ENTITY's name. Those are two
    different namespaces and they coincide only until someone renames a
    Parameter or wires a port from a glue node; after that the axis silently
    dropped out of the dialog, its node dimmed to "not a variant here", and the
    axis was listed as living in a nested pipeline. Measured on a real project
    2026-09-11 — see ``.claude/plan-plot-studio-variant-axis-fixes.md``
    Finding 2.

    It lives here, not in the webview, because it is a rule about what scidb's
    namespacing means (CLAUDE.md NOTE 3) — and because a rule in TSX has no
    test. Code axes are absent from the result: they bind to a function node by
    function NAME, one namespace, no port involved.

    **Submodules** (2026-12-10; until then a function inside one bound nothing
    on any canvas). ``pipeline_id`` is the canvas being drawn, and the same
    port rule holds on each: inside a submodule, the INPUT node feeding the
    function's port holds the axis; on a canvas where the submodule is placed,
    the Parameter feeding the placement's port does
    (:func:`_bindings_through_placements`).

    Failure-tolerant: a dialog that cannot bind its axes is still worth opening
    with everything inert, and the caller sees an empty mapping.
    """
    if not axes:
        return {}
    try:
        from scistack_gui.services.pipeline_service import get_pipeline_graph

        t0 = time.perf_counter()
        # Without run states: a binding reads nodes and edges only, and the
        # state check is most of what a graph build costs.
        built = get_pipeline_graph(db, pipeline_id, run_states=False)
        nodes = built.get("nodes") or []
        edges = built.get("edges") or []
        label_of = {n["id"]: (n.get("data") or {}).get("label", "") for n in nodes}
        type_of = {n["id"]: n.get("type") for n in nodes}

        params = [a for a in axes if a.get("kind") == "param"]
        bindings: dict[str, str] = {}
        for edge in edges:
            source = edge.get("source") or ""
            if not _supplies_a_parameter(source, type_of):
                continue
            argument = handle_name(edge.get("targetHandle"))
            if argument is None:
                continue
            function = label_of.get(edge.get("target"), "")
            for axis in params:
                if axis.get("function") == function and axis.get("param") == argument:
                    bindings[axis["column"]] = edge.get("source")
                    break

        through = _bindings_through_placements(
            db, pipeline_id, [a for a in params if a["column"] not in bindings], type_of
        )
        bindings.update(through)

        unbound = [a["column"] for a in params if a["column"] not in bindings]
        logger.info(
            "[plot] axis bindings (scope=%s, %.2fs): %s%s%s",
            pipeline_id,
            time.perf_counter() - t0,
            {
                column: f"{label_of.get(node, '?')} [{type_of.get(node, '?')}]"
                for column, node in bindings.items()
            }
            or "none",
            f" — {len(through)} through a submodule's port: {sorted(through)}"
            if through
            else "",
            f" — {len(unbound)} axis/axes feed no port on this canvas: {unbound}"
            if unbound
            else "",
        )
        return bindings
    except Exception:
        logger.exception("[plot] axis/node binding failed — axes will be inert")
        return {}


def _supplies_a_parameter(node_id: str, type_of: dict) -> bool:
    """Whether the node *node_id* can hold a param axis: a Parameter (a
    ``param__`` id, or a hand-placed parameterNode), or a submodule's INPUT
    node, which is where a Parameter kept on the parent canvas enters the
    submodule (``docs/claude/submodule-ports.md``: sources stay outside)."""
    from scistack_gui.domain.ports import INPUT_PORT_NODE

    return strip_placement(node_id).startswith(PARAM_ID_PREFIX) or type_of.get(node_id) in (
        "parameterNode",
        INPUT_PORT_NODE,
    )


def _bindings_through_placements(db, pipeline_id: str, axes: list[dict], type_of: dict) -> dict:
    """``{column: node id on this canvas}`` for the param axes whose function
    is inside a submodule placed here: the Parameter feeding the placement's
    port.

    Read from the RESOLVED connections (``edge_view.effective_edges``'s
    ``port_wiring``, the one owner of tracing an edge through ports), so a
    Parameter two submodules up binds the same way and nothing here walks a
    canvas. A project with no submodule has no port wiring and binds nothing
    here.
    """
    if not axes:
        return {}
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.ids import parse_fn_node_id

    view = effective_edges(db, pipeline_id, caller=f"axis_node_bindings({pipeline_id})")
    if view.port_wiring is None:
        return {}
    on_canvas = {strip_placement(node_id): node_id for node_id in type_of}
    bindings: dict[str, str] = {}
    traced = [w for w in view.port_wiring.wires if w.traced]
    for wire in traced:
        source = on_canvas.get(strip_placement(wire.edge.get("source") or ""))
        if source is None or not _supplies_a_parameter(source, type_of):
            continue
        argument = handle_name(wire.edge.get("targetHandle"))
        target = wire.edge.get("target") or ""
        parsed = parse_fn_node_id(target)
        meta = view.manual_nodes.get(target) or view.manual_nodes.get(strip_placement(target)) or {}
        function = parsed[0] if parsed is not None else meta.get("label", "")
        for axis in axes:
            if axis.get("function") == function and axis.get("param") == argument:
                bindings.setdefault(axis["column"], source)
                break
    logger.debug(
        "[plot] axis bindings through ports (scope=%s): %d traced connection(s), bound %s",
        pipeline_id,
        len(traced),
        bindings or "none",
    )
    return bindings


def _invalid_spec(exc) -> dict:
    """A role conflict is a user-correctable state, not a server fault.

    The panel shows the message — which names the one-line fix — instead of an
    error toast. Shared by both resolve paths so the two cannot report the same
    conflict in two shapes.
    """
    logger.info("[plot] invalid spec: %s", exc)
    return {
        "ok": False,
        "error": str(exc),
        "figures": [],
        "figure_labels": [],
        "figure_count": 0,
        "figure_index": 0,
        "notes": [],
    }


#: The newest request ``seq`` each Plot Studio panel (``view_id``) has sent.
#: The ONE owner of "is this request still wanted" (plan-plot-render-time
#: Stage 4): a resolve whose seq is older than its panel's latest stops at its
#: next cancel point (``scistackplot.render.cancel``) instead of laying out a
#: figure the panel will drop. scistack-debug.log 2026-12-10: a resolve
#: waited 372.79 s behind a figure nobody was still waiting for.
_LATEST_SEQ: dict[str, int] = {}
_LATEST_SEQ_LOCK = threading.Lock()


def _note_request(view_id: str, seq: int) -> None:
    with _LATEST_SEQ_LOCK:
        if seq > _LATEST_SEQ.get(view_id, -1):
            _LATEST_SEQ[view_id] = seq


def _stale(view_id: str, seq: int) -> str | None:
    """Why request ``seq`` of ``view_id`` is no longer wanted, or None."""
    latest = _LATEST_SEQ.get(view_id, seq)
    if latest > seq:
        return f"panel {view_id[:8]} sent request {latest} after this one ({seq})"
    return None


def spec_summary(spec_payload: dict) -> dict:
    """What a plot request says about WHERE its keys go, for the log: the
    request line itself prints ``spec=dict[19]``, so a figure that came out
    wrong (2026-12-13: ColName ticked under "One panel per", one panel drawn)
    could not be rebuilt from ``scistack-debug.log``. Only names: no data."""
    layers = spec_payload.get("layers") or []
    return {
        "figure_level": spec_payload.get("figure_level"),
        "figure_by": spec_payload.get("figure_by"),
        "uses": spec_payload.get("uses") or [],
        "set_aside": spec_payload.get("set_aside") or [],
        "roles": spec_payload.get("roles") or {},
        "groups": spec_payload.get("groups") or [],
        "key_order": spec_payload.get("key_order"),
        "layers": [
            {
                "name": layer.get("name"), "kind": layer.get("kind"),
                "group_by": layer.get("group_by"), "colour_by": layer.get("colour_by"),
                "level": layer.get("level"),
            }
            for layer in layers if isinstance(layer, dict)
        ],
        "uses": spec_payload.get("uses") or [],
        "joined": [
            f"{g.get('variable')}.{g.get('column')}" if g.get("column") else g.get("variable")
            for g in spec_payload.get("factor_variables") or [] if isinstance(g, dict)
        ],
        "hooks": spec_payload.get("hooks", True),
    }


def resolve_figures(
    db,
    spec_payload: dict,
    *,
    max_points: int | None = None,
    figure_index: int | None = None,
    figure_at: dict | None = None,
    csv_path: str | None = None,
    preview: dict | None = None,
    reuse_resolved: bool = False,
    view_id: str | None = None,
    seq: int | None = None,
) -> dict:
    """
    Reduce and render for the interactive panel.

    ``view_id`` / ``seq`` name the panel and its request number: a newer
    request from the same panel stops this one at its next cancel point
    (waiting for matplotlib, or before a layout), answered
    ``{"ok": False, "superseded": True}``, which the panel drops.

    Returns plotly.js figure dicts — plain JSON, built without the plotly
    package. Downsampling is applied here and only here: the export path
    (``export_code``) never reduces data for transport.

    ``figure_index`` selects ONE figure out of an ITERATE fan-out, for the
    panel's next/previous navigator — and now only that figure is **built**, not
    merely the only one serialized. Building a figure is where the cost is
    (panels, aggregation, downsampling over the whole group), so reducing all of
    them to show one meant a two-figure fan-out cost twice what the user was
    looking at, on every control change. The labels the navigator needs come
    from the group keys, which never required the figures
    (``reduce.resolve_one``). ``None`` returns them all, which is what a library
    caller or a test wants.

    ``preview`` sizes the label and legend decisions (see
    :func:`_render_preview`); None renders as before, with no decisions.
    ``reuse_resolved`` re-renders the last figure resolved for this exact
    request instead of resolving again: the panel sends it ONLY when the pane
    was resized or the preview mode toggled, so nothing but the size changed.

    ``figure_at`` opens the fan-out ON a location (the Data view's "Plot…"):
    the figure it names wins over ``figure_index`` (``resolve_one(at=)``).
    The re-render cache is keyed by the index actually rendered, so the
    panel's next resize (sent with the adopted index) still finds it.
    """
    if view_id is not None and seq is not None:
        from scistackplot.render.cancel import Superseded, cancel_when

        _note_request(view_id, seq)
        with cancel_when(lambda: _stale(view_id, seq)):
            try:
                return resolve_figures(
                    db, spec_payload, max_points=max_points, figure_index=figure_index,
                    figure_at=figure_at, csv_path=csv_path, preview=preview,
                    reuse_resolved=reuse_resolved,
                )
            except Superseded as exc:
                logger.info("[plot] resolve %d of panel %s superseded: %s", seq, view_id[:8], exc)
                return {
                    "ok": False, "superseded": True, "error": None, "figures": [],
                    "figure_labels": [], "figure_count": 0, "notes": [], "data_warnings": [],
                }

    from scistackplot import (
        MAX_TRANSPORT_POINTS,
        RoleError,
        render_plotly,
        resolve,
        resolve_one,
    )

    if custom_plot_service.is_custom(spec_payload):
        # The user's plot_ function draws it (custom_plot_service).
        return custom_plot_service.resolve_figures(
            db, spec_payload, max_points=max_points, figure_index=figure_index, preview=preview
        )

    budget = MAX_TRANSPORT_POINTS if max_points is None else max_points

    logger.debug("[plot] resolve asked for: %s", spec_summary(spec_payload))
    source_key, request_key = _resolved_keys(
        db, spec_payload, figure_index, budget, csv_path
    )
    cached = _last_resolved.get(source_key) if reuse_resolved else None
    if cached is not None and cached[0] == request_key:
        # A resize: same request, new size. Re-render only — resolving is the
        # 4-16 s part, and nothing it depends on changed.
        _, spec, figure, labels, index = cached
        logger.info("[plot] preview re-rendered from the last resolve (size change)")
    else:
        if reuse_resolved:
            logger.info("[plot] re-render asked for, but no matching resolve is kept — resolving")
        # The hold ends with the load (see `_load`); reducing and rendering are
        # pure memory.
        _, spec, table = _load(db, spec_payload, csv_path=csv_path, label="plot_resolve")
        if spec.is_empty:
            return {
                "ok": True, "error": None, "empty": True, "figures": [],
                "not_plotted": _not_plotted_total([]), "figure_labels": [],
                "figure_count": 0, "figure_index": 0, "notes": [], "data_warnings": [],
            }
        try:
            if figure_index is not None:
                figure, labels, index = resolve_one(
                    spec, table, figure_index, max_points=budget, at=figure_at
                )
                if index != figure_index:
                    # Seeked (figure_at) or clamped: cache under what was drawn.
                    _, request_key = _resolved_keys(db, spec_payload, index, budget, csv_path)
                _last_resolved[source_key] = (request_key, spec, figure, labels, index)
            else:
                resolved = resolve(spec, table, max_points=budget)
        except RoleError as exc:
            return _invalid_spec(exc)

    # The project's figure hooks: a figure they finish previews as the file
    # (figure_finish). A hook that cannot be found is shown, not skipped.
    from scidb import FigureHookError

    try:
        finish = figure_finish.finisher(spec, purpose="preview")
    except FigureHookError as exc:
        return _invalid_spec(exc)

    if figure_index is not None:
        rendered = [
            {
                "index": index,
                "key": figure.to_dict()["figure_key"],
                "label": figure.figure_label,
                **_preview(figure, preview, render_plotly, finish),
                "row_count": figure.row_count,
                "downsampled_from": figure.downsampled_from,
                # What this figure leaves out (scistackplot.reduce.omissions): the
                # "Not plotted" button and popup.
                "omissions": figure.omissions.to_dict() if figure.omissions is not None else None,
            }
        ]
        logger.info(
            "[plot] resolved %s: figure %d of %d rendered, %d row(s)",
            _kinds(spec),
            index,
            len(labels),
            figure.row_count,
        )
        return {
            "ok": True,
            "error": None,
            "figures": rendered,
            "not_plotted": _not_plotted_total([figure]),
            "figure_labels": labels,
            "figure_count": len(labels),
            "figure_index": index,
            "notes": list(figure.fanout_notes),
            # Shown by the panel as a popup (cell.all_nan_warning).
            "data_warnings": list(figure.data_warnings),
        }

    labels = [item.figure_label for item in resolved]
    selected = list(enumerate(resolved))
    index = 0

    figures = [
        {
            "index": position,
            "key": item.to_dict()["figure_key"],
            "label": item.figure_label,
            **_preview(item, preview, render_plotly, finish),
            "row_count": item.row_count,
            "downsampled_from": item.downsampled_from,
            "omissions": item.omissions.to_dict() if item.omissions is not None else None,
        }
        for position, item in selected
    ]
    logger.info(
        "[plot] resolved %s: %d of %d figure(s) rendered (index=%s), %d row(s)",
        _kinds(spec),
        len(figures),
        len(resolved),
        index,
        sum(f["row_count"] for f in figures),
    )
    return {
        "ok": True,
        "error": None,
        "figures": figures,
        "not_plotted": _not_plotted_total([item for _, item in selected]),
        # Every label, always: the navigator has to name the figures it is not
        # showing, and they are cheap next to the payloads.
        "figure_labels": labels,
        "figure_count": len(resolved),
        "figure_index": index,
        # Identical on every figure — it describes the fan-out, not a figure.
        "notes": list(resolved[0].fanout_notes) if resolved else [],
        "data_warnings": list(resolved[0].data_warnings) if resolved else [],
    }


# ---------------------------------------------------------------------------
# Export
# ---------------------------------------------------------------------------


def _kinds(spec) -> list[str]:
    """Every layer's plot type, for logs and the save manifest."""
    return [str(layer.kind) for layer in spec.layers]


def _lead_variable(spec) -> str:
    """``scistackplot.model.compiled.lead_variable`` (its owner)."""
    from scistackplot.model.compiled import lead_variable

    return lead_variable(spec)


def generate_code(
    db,
    spec_payload: dict,
    *,
    function_name: str | None = None,
    path_template: str | None = None,
    csv_path: str | None = None,
):
    """The ``scistackplotdb.EndpointCode`` for *spec_payload* — the one
    generation every export surface renders (Export code, Add to pipeline,
    saving onto the canvas)."""
    from scistackplotdb import generate_endpoint

    if custom_plot_service.is_custom(spec_payload):
        # A plot type's figure exports as an endpoint that calls the type
        # (custom_plot_service.generate_code); a figure-level plot_ function
        # is already a pipeline step.
        return custom_plot_service.generate_code(
            db,
            spec_payload,
            function_name=function_name,
            path_template=path_template,
        )

    _, spec, table = _load(db, spec_payload, csv_path=csv_path, label="plot_export")

    return generate_endpoint(spec, table, function_name=function_name, path_template=path_template)


def generate_pipeline_code(
    db,
    spec_payload: dict,
    *,
    function_name: str | None = None,
    path_template: str | None = None,
):
    """The ``EndpointCode`` a saved plot puts on the CANVAS: one
    variable-agnostic function (``scistackplotdb.generate_figure_endpoint``,
    plan D7) that every instance of the plot shares. A figure it cannot draw
    from one input yet falls back to the literal function of
    :func:`generate_code`, bound to its variable; the reason is logged."""
    from scistackplotdb import AgnosticExportError, generate_figure_endpoint

    if custom_plot_service.is_custom(spec_payload):
        try:
            return custom_plot_service.generate_pipeline_code(
                db, spec_payload, function_name=function_name, path_template=path_template
            )
        except AgnosticExportError as exc:
            reason = str(exc)
    else:
        _, spec, table = _load(db, spec_payload, csv_path=None, label="plot_pipeline_code")
        try:
            return generate_figure_endpoint(
                spec,
                table,
                input_variable=_lead_variable(spec),
                function_name=function_name,
                path_template=path_template,
            )
        except AgnosticExportError as exc:
            reason = str(exc)
    logger.info("[figure] %s: literal function instead (%s)", function_name, reason)
    return generate_code(
        db, spec_payload, function_name=function_name, path_template=path_template
    )


def export_code(
    db,
    spec_payload: dict,
    *,
    function_name: str | None = None,
    path_template: str | None = None,
    csv_path: str | None = None,
) -> dict:
    """Generate the ``plot_`` function and its ``for_each`` call, without writing."""
    code = generate_code(
        db,
        spec_payload,
        function_name=function_name,
        path_template=path_template,
        csv_path=csv_path,
    )
    return {
        "ok": True,
        "function_name": code.function_name,
        "function_source": code.function_source,
        "foreach_source": code.foreach_source,
        "source": code.source,
        "iterate_keys": code.iterate_keys,
        "path_template": code.path_template,
        "output_variable": code.output_variable,
    }


def save_figure(
    db,
    spec_payload: dict,
    path: str,
    *,
    dpi: int = 200,
    figure_index: int | None = None,
    image_format: str | None = None,
    csv_path: str | None = None,
    on_progress=None,
) -> dict:
    """
    Render the current spec to an image file.

    Rendered with **matplotlib**, not by asking the browser to download the
    plotly view. Two reasons: a webview cannot save a file (its download is
    blocked, which is what made plotly's camera button fail silently), and the
    matplotlib renderer is the one the pipeline uses — so the file you save by
    hand is the same figure ``for_each`` would produce from the exported code.

    Deliberately NO downsampling (``max_points=None``): the interactive view is
    reduced for transport, a saved figure must not be.

    ``figure_index`` saves ONE figure of an ITERATE fan-out — the one on screen
    — and is what "Save current figure" sends. ``None`` saves every figure.

    **``path`` may be a file or a folder**, decided by :func:`_destination`:
    an existing directory, or a path with no suffix, is a folder; anything else
    is a file. Saving a fan-out asks for a folder, because its N filenames are
    the figure labels rather than anything the user chose — offering a name
    there only raised "which of the thirty is that?". The files are then
    ``<y measure>_<figure label>.<format>``, which is what the filename-plus-
    suffix scheme produced anyway, so a caller passing a filename keeps its
    exact old behaviour.

    ``image_format`` is the extension to write (``png``, ``svg``, ``pdf``,
    ``eps``, …), validated against what this matplotlib build actually supports
    rather than a list hard-coded here. It wins over any suffix on ``path``;
    with neither, a file keeps its own suffix and a folder gets PNG.

    **Both are slow, and how slow was the thing nobody could see.** A
    full-resolution resolve of a two-figure fan-out took **1543s** (scistack.log
    2026-09-11 12:54) — ~12 minutes per figure, against a 30s client timeout in
    ``api.ts``. Everything here therefore reports itself *while it runs*:
    ``resolve`` narrates its phases (``narrate=True``), and every figure
    resolved and every file written is announced to the log and to
    ``on_progress``. The previous shape — one ``Log.timer`` summary on exit —
    produced nothing at all for a save that timed out or was still running,
    which is exactly the case worth diagnosing.

    ``on_progress(stage, done, total, detail)`` is called as the work proceeds:
    ``stage`` is ``"resolving"`` or ``"writing"``, ``detail`` is the figure
    label or the file just written. Resolving is the dominant cost, so a caller
    that only reported written files said nothing for the first twelve minutes.
    """

    from scidb.model.log import Log
    from scistackplot import CustomFunctionError, RoleError, resolve, resolve_one, write_figure
    from scidb import FigureHookError

    def report(stage: str, done: int, total: int, detail: str | None = None) -> None:
        if on_progress is not None:
            on_progress(stage, done, total, detail)

    # FIRST, before the database is touched and long before anything is drawn.
    # Neither of these needs the spec, and a destination this process cannot
    # write is the one failure worth finding instantly: discovered at `savefig`
    # it costs the twelve minutes of rendering first, and inside a save job it
    # arrives as a crashed thread rather than a message.
    directory, named = _destination(path)
    try:
        suffix = _image_suffix(image_format, path, is_folder=named is None)
    except ValueError as exc:
        logger.info("[plot] save refused a format: %s", exc)
        return {"ok": False, "error": str(exc), "files": []}

    # live=True: every phase says when it starts, not only what it cost once it
    # is over. See _Timer in scistacklog.
    with Log.timer(
        "save_figure",
        layer="scistack_gui",
        extra=f"index={'all' if figure_index is None else figure_index}",
        live=True,
    ) as timing:
        # The database is held for the load only (see `_load`); resolving and
        # rendering — the minutes of a save — leave the file free for MATLAB.
        # Resolving is timed as its own phase because it is what can outlast a
        # client, and narrated figure by figure inside it.
        custom = custom_plot_service.is_custom(spec_payload)
        if not custom:
            with timing.phase("load"):
                _, spec, table = _load(
                    db, spec_payload, csv_path=csv_path, label="plot_save_start"
                )
        with timing.phase("resolve"):
            try:
                if custom:
                    # Loads too (inside its own hold); `write_figure` below
                    # calls the user's plot_ function for each figure.
                    spec, resolved = custom_plot_service.resolve_for_save(
                        db,
                        spec_payload,
                        figure_index=figure_index,
                        narrate=True,
                        on_figure=lambda position, total, label: report(
                            "resolving", position, total, label
                        ),
                    )
                elif figure_index is None:
                    resolved = list(
                        resolve(
                            spec,
                            table,
                            narrate=True,
                            on_figure=lambda position, total, label: report(
                                "resolving", position, total, label
                            ),
                        )
                    )
                else:
                    report("resolving", 1, 1, None)
                    figure, _labels, _position = resolve_one(
                        spec, table, figure_index, narrate=True
                    )
                    resolved = [figure]
            except (RoleError, custom_plot_service.CustomPlotError) as exc:
                # A role conflict is a user-correctable state, not a fault —
                # same treatment as the resolve path (`_invalid_spec`).
                logger.info("[plot] save refused an invalid spec: %s", exc)
                return {"ok": False, "error": str(exc), "files": []}

        # The stem is the only part that needed the spec, which is why it is
        # here and the format check is at the top.
        stem = named or _slug(spec.display_name()) or "figure"
        directory.mkdir(parents=True, exist_ok=True)

        logger.info(
            "[plot] saving %d figure(s) of %s into %s as %s (dpi=%d)",
            len(resolved),
            _kinds(spec),
            directory,
            suffix.lstrip("."),
            dpi,
        )

        written: list[str] = []
        with timing.phase("render_and_write"):
            for item in resolved:
                # A spec with ITERATE roles is several figures; give each its
                # own file rather than silently saving only the first. One
                # explicitly-indexed figure is still one file, named for the
                # figure it holds — `figure_1.png` for a fan-out the user is
                # saving one frame of at a time would be a lie.
                if len(resolved) > 1 or figure_index is not None:
                    # Named for the ITERATE values that pick the figure —
                    # `CosmedData_subject=S01.png` — when they make a short
                    # name. A label that cannot (a Variant spelling out a whole
                    # `gaitRiteConfig` dict: 630 characters against Windows'
                    # 260, 2026-09-22) falls back to `_v{n}`. Either way the
                    # sidecar manifest says what each file holds.
                    key = _figure_key(spec, item.figure_label)
                    filename = _figure_filename(
                        directory,
                        stem,
                        suffix,
                        key,
                        _figure_name(item.figure_key),
                        {
                            "variables": spec.plotted_variables(),
                            "kinds": _kinds(spec),
                            "figure": item.figure_label or "",
                            "settings": spec.to_dict(),
                        },
                    )
                    out = directory / filename
                else:
                    out = directory / f"{stem}{suffix}"

                # Checked here rather than left to `savefig`, which raises
                # FileNotFoundError for a path too long and sends the reader
                # looking for a missing folder.
                too_long = _path_too_long(out)
                if too_long:
                    logger.info("[plot] save refused a path: %s", too_long)
                    return {"ok": False, "error": too_long, "files": written}

                # Announced BEFORE the work, not only after: rendering a
                # full-resolution panel grid is seconds to minutes, and a log
                # that only speaks on success cannot say which figure a save
                # died in.
                logger.info(
                    "[plot] rendering figure %d/%d (%s) to %s",
                    len(written) + 1,
                    len(resolved),
                    item.figure_label or "single figure",
                    out.name,
                )

                # scistackplot owns render-and-write (write_figure): the file is
                # exactly StyleOptions.width x height. This used to savefig with
                # bbox_inches="tight", which cropped or grew every file around
                # whatever stuck out. Rendering and writing are still timed apart.
                try:
                    # The project's figure hooks finish the figure before it
                    # is written, by the same call the preview makes.
                    finish = figure_finish.finisher(spec, purpose="save", path=str(out))
                    done = write_figure(item, out, dpi=dpi, finish=finish)
                except (CustomFunctionError, FigureHookError) as exc:
                    # The user's plot_ function or a figure hook raised (its
                    # traceback is in scistack.log); the files already
                    # written stay.
                    logger.info("[plot] save stopped: %s", exc)
                    return {"ok": False, "error": str(exc), "files": written}

                written.append(str(out))
                logger.info(
                    "[plot] saved figure %d/%d: %s — %d row(s), %.2f x %.2f in = "
                    "%d x %d px, render=%.3fs savefig=%.3fs",
                    len(written),
                    len(resolved),
                    out.name,
                    item.row_count,
                    done.width_in,
                    done.height_in,
                    *done.pixels,
                    done.render_s,
                    done.write_s,
                )
                report("writing", len(written), len(resolved), str(out))

    logger.info("[plot] saved %d figure(s): %s", len(written), written)
    # `directory` alongside `files`: a thirty-figure save has thirty paths that
    # all share one folder, and the folder is what the user wants told back.
    return {
        "ok": True,
        "error": None,
        "files": written,
        "directory": str(directory),
    }


def save_plot_data(
    db,
    spec_payload: dict,
    path: str,
    *,
    depth: str | None = None,
    fields_as_columns: bool = True,
    csv_path: str | None = None,
    on_progress=None,
) -> dict:
    """Write the long table the plot is drawn from to a CSV file.

    ``fields_as_columns`` (default on, as the panel's checkbox) writes a
    struct variable's fields one column each instead of a ``ColName``
    column; inert for a variable with no fields.

    The rows are ``scistackplot.plot_data`` — the SAME plan and the same
    sample frame the figure is built from, every figure of an ITERATE fan-out
    in one file with the figure keys as columns — so the statistics run on
    exactly what the plot shows (docs/claude/plot-data-export.md). ``depth``
    is a key from the capability report's ``data_export.depths``; None is
    the plotted sample.

    ``path`` is the file to write. An existing folder gets
    ``<measure>_data.csv`` inside it, and a path with no suffix gets
    ``.csv`` — the same file-or-folder reading as :func:`save_figure`.

    Returns ``{"ok", "error", "files", "directory", "rows", "columns"}``;
    a spec that cannot be exported (a raw 1-D measure, an invalid role
    assignment, an unknown depth) is ``ok: False`` with the reason, never
    a raised exception — it is a user-correctable state.
    """
    import time
    from pathlib import Path

    from scidb.model.log import Log
    from scistackplot import plot_data

    def report(stage: str, done: int, total: int, detail: str | None = None) -> None:
        if on_progress is not None:
            on_progress(stage, done, total, detail)

    if custom_plot_service.is_custom(spec_payload):
        # What each slot of the plot type received (custom_plot_service).
        return custom_plot_service.save_data(db, spec_payload, path)

    # The destination FIRST, before the database is touched — the same order
    # as save_figure, for the same reason: an unwritable folder found after
    # the load is a wasted load.
    target = Path(path)
    if target.is_dir():
        out = None  # named after the measure once the spec is parsed
        directory = target
    else:
        out = target if target.suffix else target.with_suffix(".csv")
        directory = out.parent

    started = time.perf_counter()
    with Log.timer("save_plot_data", layer="scistack_gui", extra=f"depth={depth or 'sample'}") as timing:
        report("resolving", 0, 1, None)
        with timing.phase("load"):
            _, spec, table = _load(
                db, spec_payload, csv_path=csv_path, label="plot_save_start"
            )
        with timing.phase("plot_data"):
            try:
                frame = plot_data(
                    spec, table, depth=depth, fields_as_columns=fields_as_columns
                )
            except ValueError as exc:
                # RoleError is a ValueError too: an invalid spec, a non-scalar
                # measure, or a depth the spec does not offer.
                logger.info("[plot] data save refused: %s", exc)
                return {"ok": False, "error": str(exc), "files": []}
        if out is None:
            out = directory / f"{_slug(spec.display_name()) or 'plot'}_data.csv"
        with timing.phase("write"):
            directory.mkdir(parents=True, exist_ok=True)
            frame.to_csv(out, index=False)

    logger.info(
        "[plot] saved data of %s to %s: %d row(s) x %d column(s) %s, depth=%s, "
        "fields_as_columns=%s, %.3fs",
        spec.display_name(),
        out,
        len(frame),
        len(frame.columns),
        list(frame.columns),
        depth or "sample",
        fields_as_columns,
        time.perf_counter() - started,
    )
    report("writing", 1, 1, str(out))
    return {
        "ok": True,
        "error": None,
        "files": [str(out)],
        "directory": str(directory),
        "rows": len(frame),
        "columns": [str(c) for c in frame.columns],
    }


#: Longest a generated name fragment may be. Windows caps a whole path at 260
#: characters, and a slug built from a figure label blew straight through it —
#: a variant label carries the constants that define it, so one
#: ``gaitRiteConfig`` dict produced a 630-character path and three saves died
#: with ``FileNotFoundError``, which reads like a missing folder (2026-09-22).
#: Figure files are named from the figure's ITERATE values only when those are
#: short, else numbered (see :func:`_figure_filename`); this cap is the belt to
#: that pair of braces, and applies to every remaining generated fragment.
MAX_SLUG = 48

#: Longest ``key=value_key=value`` part a figure file may be named with. Past
#: it the name stops being something a reader scans, and the file is numbered.
MAX_FIGURE_NAME = 96


def _slug(text: str, limit: int = MAX_SLUG) -> str:
    """A filename-safe fragment, never longer than *limit*.

    A truncated slug keeps a short digest of the full text so two long names
    that share a prefix cannot collapse onto one filename.
    """
    import re

    cleaned = re.sub(r"[^0-9A-Za-z]+", "_", text).strip("_")
    if len(cleaned) <= limit:
        return cleaned
    from hashlib import sha256

    digest = sha256(text.encode("utf-8")).hexdigest()[:6]
    return f"{cleaned[: limit - 7].rstrip('_')}_{digest}"


#: Windows refuses a path over 260 characters unless long-path support is
#: switched on, and refuses a single name component over 255 everywhere.
#: POSIX has no total-path cap worth enforcing but caps a component at 255 too.
MAX_PATH_WINDOWS = 260
MAX_NAME_COMPONENT = 255


def _path_too_long(out) -> "str | None":
    """A message if *out* cannot be written on this platform, else ``None``.

    ``savefig`` raises ``FileNotFoundError`` for an over-long path, which reads
    as "the folder is missing" and sends the reader to check a directory that
    is fine. Three saves died that way on 2026-09-22 before anyone read the
    traceback far enough to see a 630-character filename.
    """
    import os

    if len(out.name) > MAX_NAME_COMPONENT:
        return (
            f"the file name is {len(out.name)} characters, over this "
            f"platform's {MAX_NAME_COMPONENT}-character limit for one name"
        )
    if os.name == "nt" and len(str(out)) > MAX_PATH_WINDOWS:
        return (
            f"the full path is {len(str(out))} characters, over Windows' "
            f"{MAX_PATH_WINDOWS}-character limit — save into a folder with a "
            f"shorter path, or enable long-path support"
        )
    return None


#: Sidecar recording what each figure file in a directory actually holds.
#: A JSON file beside the images rather than a row in the database,
#: deliberately: these figures go into a talk or a paper directory and get
#: copied around, and "what is v2?" has to be answerable six months later
#: without the right database open. One manifest per (directory, stem).
FIGURE_MANIFEST_SUFFIX = ".figures.json"


def _manifest_path(directory, stem: str):
    return directory / f"{stem}{FIGURE_MANIFEST_SUFFIX}"


def _read_manifest(directory, stem: str) -> dict:
    import json

    path = _manifest_path(directory, stem)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"version": 1, "entries": []}
    except (ValueError, OSError) as exc:
        # Never start renumbering from 1 on an unreadable manifest: that would
        # overwrite figures already in someone's talk. `_figure_filename` also
        # never takes a file actually present, so a lost manifest costs the
        # LABELS, not the figures.
        logger.warning(
            "[plot] could not read %s (%s) — numbering will continue past the "
            "files already in that folder, but their descriptions are lost",
            path,
            exc,
        )
        return {"version": 1, "entries": []}
    if not isinstance(raw, dict) or not isinstance(raw.get("entries"), list):
        logger.warning("[plot] %s is not a figure manifest — ignoring it", path)
        return {"version": 1, "entries": []}
    return raw


def _figure_key(spec, figure_label: str) -> str:
    """What makes two saved figures *the same figure*.

    The variable's variant AND the settings that drew it — a figure is only
    the same one if both match, so changing a y-limit or a grouping produces a
    new number rather than silently replacing the figure already in a talk.
    ``PlotSpec.to_dict`` is the normalised settings form, and
    ``scicanonicalhash`` is the project's one hasher.
    """
    from scicanonicalhash import canonical_hash

    return canonical_hash(
        {"settings": spec.to_dict(), "figure": figure_label or ""}
    )[:16]


def _figure_name(figure_key: dict) -> str | None:
    """``subject=S01_session=2``: the ITERATE values that pick a figure, as a
    filename part — or None when they do not make a short, readable one.

    None for a figure with no ITERATE values, for a key or value with nothing
    filename-safe in it, and for anything past :data:`MAX_FIGURE_NAME` — a
    Variant whose value spells out a constants dict. The caller numbers those.
    Two values that slug alike (``S 01``, ``S_01``) are told apart by
    :func:`_figure_filename`, not here.
    """
    import re

    parts = []
    for key, value in (figure_key or {}).items():
        k = re.sub(r"[^0-9A-Za-z]+", "_", str(key)).strip("_")
        v = re.sub(r"[^0-9A-Za-z]+", "_", str(value)).strip("_")
        if not k or not v:
            return None
        parts.append(f"{k}={v}")
    name = "_".join(parts)
    if not name or len(name) > MAX_FIGURE_NAME:
        if name:
            logger.info(
                "[plot] figure name is %d characters (cap %d) — numbering it "
                "instead: %s…",
                len(name),
                MAX_FIGURE_NAME,
                name[:60],
            )
        return None
    return name


def _existing_numbers(directory, stem: str, suffix: str) -> set:
    """``_v{n}`` numbers already on disk for this stem, manifest or not."""
    import re

    pattern = re.compile(rf"^{re.escape(stem)}_v(\d+){re.escape(suffix)}$")
    found = set()
    try:
        for child in directory.iterdir():
            m = pattern.match(child.name)
            if m:
                found.add(int(m.group(1)))
    except OSError:
        pass
    return found


def _is_named_file(file: str, stem: str, name: str, suffix: str) -> bool:
    """Whether ``file`` is one of the names :func:`_figure_filename` gives
    ``name``: ``{stem}_{name}{suffix}`` or ``{stem}_{name}_v{n}{suffix}``."""
    import re

    return bool(
        re.fullmatch(
            rf"{re.escape(stem)}_{re.escape(name)}(_v\d+)?{re.escape(suffix)}", file
        )
    )


def _figure_filename(
    directory, stem: str, suffix: str, key: str, name: str | None, entry: dict
) -> str:
    """The file this figure is saved as, stable across saves.

    Named ``{stem}_{name}{suffix}`` when the figure has a readable ``name``
    (:func:`_figure_name`), else numbered ``{stem}_v{n}{suffix}``.

    Same key — same variant, same settings — returns the same file, so
    re-rendering after a tweak updates the file already referenced elsewhere
    instead of littering the folder. A key not seen before never takes a file
    the manifest gave another figure or one already on disk: a named figure
    goes to ``{stem}_{name}_v2{suffix}`` (then v3…), and a numbered one to the
    next number above everything known, so a deleted or unreadable manifest
    can never cause an overwrite.

    Writes the manifest back as a side effect; a figure that then fails to
    render leaves a claimed file, which is the harmless direction.
    """
    import json
    import re
    from datetime import datetime, timezone

    manifest = _read_manifest(directory, stem)
    entries = manifest["entries"]
    numbered = re.compile(rf"^{re.escape(stem)}_v(\d+){re.escape(suffix)}$")

    def reusable(e) -> bool:
        if not isinstance(e, dict) or e.get("key") != key:
            return False
        file = e.get("file")
        if not isinstance(file, str):
            return False
        # Only a file this scheme would give this figure today: an older
        # numbered save of a figure that now has a name is left where it is.
        if name is not None:
            return _is_named_file(file, stem, name, suffix)
        return bool(numbered.match(file))

    existing = next((e for e in entries if reusable(e)), None)
    if existing is not None:
        filename = existing["file"]
        entries.remove(existing)
        logger.info("[plot] figure file %s: same figure and settings, re-saved in place", filename)
    else:
        claimed = {e.get("file") for e in entries if isinstance(e, dict)}

        def taken(file: str) -> bool:
            return file in claimed or (directory / file).exists()

        if name is not None:
            filename = f"{stem}_{name}{suffix}"
            n = 2
            while taken(filename):
                filename = f"{stem}_{name}_v{n}{suffix}"
                n += 1
        else:
            known = {
                int(m.group(1))
                for e in entries
                if isinstance(e, dict) and isinstance(e.get("file"), str)
                for m in [numbered.match(e["file"])]
                if m
            }
            n = max(known | _existing_numbers(directory, stem, suffix) | {0}) + 1
            filename = f"{stem}_v{n}{suffix}"
        logger.info(
            "[plot] figure file %s: new (%s)",
            filename,
            "named" if name is not None else "numbered — no short figure name",
        )

    entries.append(
        {
            "file": filename,
            "key": key,
            "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            **entry,
        }
    )
    entries.sort(key=lambda e: str(e.get("file", "")))
    try:
        _manifest_path(directory, stem).write_text(
            json.dumps(manifest, indent=2, default=str) + "\n", encoding="utf-8"
        )
    except OSError as exc:
        # A figure written without its description beats no figure at all.
        logger.warning("[plot] could not write the figure manifest: %s", exc)
    return filename


def supported_formats() -> list[str]:
    """The file types this matplotlib build can actually write, sorted.

    Asked of matplotlib rather than hard-coded, so the GUI's dropdown and the
    backend's validation cannot disagree, and neither can go stale when a
    backend gains or loses a writer. (``.fig`` will never appear here — it is
    MATLAB's own format and matplotlib has no writer for it.)
    """
    import matplotlib

    matplotlib.use("Agg", force=False)
    from matplotlib.backend_bases import FigureCanvasBase

    return sorted(FigureCanvasBase.get_supported_filetypes())


def _destination(path: str) -> tuple:
    """``(directory, stem_or_None)`` — whether ``path`` names a file or a folder.

    An existing directory is a folder, and so is a path with no suffix;
    anything else is a file whose stem the caller chose.

    The existence check comes FIRST and is not redundant: a real folder can
    carry a dot (``~/analysis.v2``), and reading ``.v2`` as an image format
    would turn a chosen destination into a guess. A folder that does not exist
    yet cannot be told apart that way, which is why the suffix rule backs it up
    — and why the GUI's folder picker only ever returns existing directories.
    """
    from pathlib import Path

    target = Path(path)
    if target.is_dir() or not target.suffix:
        return target, None
    return target.parent, target.stem


def _image_suffix(image_format: str | None, path: str, *, is_folder: bool) -> str:
    """``.png`` and friends — what to write, or ValueError naming the choices.

    Order of authority: an explicit ``image_format``, then the suffix the caller
    put on ``path``, then PNG. A folder skips the middle one on purpose — there
    is no filename to read a format off, and ``~/analysis.v2`` must not be
    mistaken for one.
    """
    from pathlib import Path

    allowed = supported_formats()
    chosen = (image_format or "").strip().lstrip(".").lower()
    if not chosen and not is_folder:
        chosen = Path(path).suffix.lstrip(".").lower()
    if not chosen:
        chosen = "png"

    if chosen not in allowed:
        raise ValueError(
            f"Cannot save as {chosen!r} — this matplotlib writes: "
            f"{', '.join(allowed)}."
        )
    return f".{chosen}"


def start_save_job(
    db,
    spec_payload: dict,
    path: str,
    *,
    dpi: int = 200,
    figure_index: int | None = None,
    image_format: str | None = None,
    csv_path: str | None = None,
    job_id: str | None = None,
    what: str = "image",
    depth: str | None = None,
    fields_as_columns: bool = True,
) -> dict:
    """Save on a background thread — one figure of a fan-out, or all of them;
    or, with ``what="data"``, the plot's long table as CSV
    (:func:`save_plot_data`, ``depth`` passed through).

    The data save rides the same job and the same three messages: its load can
    outlast the RPC clock just as a figure's resolve can, and one progress
    readout in the panel is simpler than two.

    ``figure_index`` is passed straight through to :func:`save_figure`: an
    index saves that one figure, ``None`` saves every figure.

    **Both go through a job. Neither is answerable in one round trip.** The
    single-figure save used to be a request/response RPC on the theory that one
    figure is cheap next to a fan-out. It is not: a full-resolution figure of a
    1-D measure took ~12 minutes (scistack.log 2026-09-11, 1543s for two of them)
    against a 30s client timeout in ``api.ts``, so "Save current figure" failed
    exactly as reliably as "Save all" ever did — with the backend still working
    on a file nobody was waiting for any more. There is no timeout value that
    fixes that; the shape has to change.

    Returns ``{"job_id": ...}`` at once; the work reports itself through three
    messages, delivered over whichever transport is active
    (``ws_hub.push_message`` picks):

    * ``plot_save_progress`` — ``job_id``, ``stage``, ``done``, ``total``,
      ``path`` (the file just written, or the figure label while resolving)
    * ``plot_save_complete`` — ``job_id``, ``files``, ``directory``, ``elapsed``
    * ``plot_save_failed``   — ``job_id``, ``error``

    Exactly one of ``plot_save_complete`` / ``plot_save_failed`` is always sent,
    on every path including an unhandled exception — the panel disables its save
    buttons for the duration and has no other way to learn it is over.

    ``stage`` distinguishes ``"resolving"`` from ``"writing"`` because the two
    are not comparable: resolving is minutes and writing is seconds, so a panel
    that showed only "0 of 2 saved" for twelve minutes was reporting the cheap
    half of the job.

    **Why a thread rather than a longer timeout.** Saving N figures at full
    resolution is N times the work of the interactive resolve, and one figure of
    it is already minutes. No timeout value makes "save 30 subjects" — or, as it
    turns out, "save this one" — a request/response operation; the only honest
    shape is a job that reports progress.

    **The database is not held while this runs.** ``save_figure`` takes the
    connection only to load the frames (``_load``) and releases it before
    anything is reduced or rendered, so a long save leaves the ``.duckdb``
    file free for MATLAB — which is the whole reason the user asked for a
    background job rather than a spinner.

    Modelled on ``server._h_start_run``: a daemon thread, an id returned
    immediately, and every outcome announced. Deliberately NOT cancellable —
    a save is bounded and the run service's cancel machinery is heavier than
    this needs. If that changes, it gets a real cancel rather than a flag.
    """
    import threading
    import time
    import uuid

    from scistack_gui.runtime.ws_hub import push_message

    if what not in ("image", "data"):
        raise ValueError(f"Unknown save kind {what!r}; expected 'image' or 'data'.")
    job = job_id or str(uuid.uuid4())[:8]

    def _worker() -> None:
        started = time.monotonic()

        def progress(stage, done, total, detail) -> None:
            push_message(
                {
                    "type": "plot_save_progress",
                    "job_id": job,
                    "stage": stage,
                    "done": done,
                    "total": total,
                    "path": detail,
                }
            )

        try:
            if what == "data":
                result = save_plot_data(
                    db,
                    spec_payload,
                    path,
                    depth=depth,
                    fields_as_columns=fields_as_columns,
                    csv_path=csv_path,
                    on_progress=progress,
                )
            else:
                result = save_figure(
                    db,
                    spec_payload,
                    path,
                    dpi=dpi,
                    figure_index=figure_index,
                    image_format=image_format,
                    csv_path=csv_path,
                    on_progress=progress,
                )
        except Exception as exc:  # noqa: BLE001 — a thread announces its own death
            # Without this the thread dies silently and the panel waits for a
            # completion that can never arrive. Same reasoning as
            # `_handle_request`'s outer safety net.
            logger.exception("[plot] save job %s failed", job)
            push_message(
                {"type": "plot_save_failed", "job_id": job, "error": str(exc)}
            )
            return

        elapsed = time.monotonic() - started
        if not result.get("ok"):
            # An invalid spec is a refusal, not a crash, but it still has to
            # end the job — the panel cannot tell the two apart from silence.
            push_message(
                {
                    "type": "plot_save_failed",
                    "job_id": job,
                    "error": result.get("error") or "Could not save.",
                }
            )
            return

        logger.info(
            "[plot] save job %s complete: %d file(s) in %.1fs",
            job,
            len(result["files"]),
            elapsed,
        )
        push_message(
            {
                "type": "plot_save_complete",
                "job_id": job,
                "files": result["files"],
                # The one folder they all share — thirty full paths is not a
                # message anyone reads.
                "directory": result.get("directory"),
                "elapsed": elapsed,
                # A data save's row count, for "Saved … — 48 row(s)"; absent
                # for an image save.
                **({"rows": result["rows"]} if "rows" in result else {}),
            }
        )

    logger.info(
        "[plot] starting save job %s (%s) -> %s",
        job,
        f"data, depth={depth or 'sample'}"
        if what == "data"
        else ("every figure" if figure_index is None else f"figure {figure_index}"),
        path,
    )
    threading.Thread(target=_worker, daemon=True, name=f"plot-save-{job}").start()
    return {"job_id": job}


def add_to_pipeline(
    db,
    spec_payload: dict,
    *,
    function_name: str | None = None,
    path_template: str | None = None,
) -> dict:
    """
    Write the generated endpoint into the project and refresh the registry.

    The function is appended to ``scistack_plots.py`` beside the entities file
    — the project root, which is inside the discovery scope — and the output
    variable type is declared through the normal entity-creation path, so a
    generated endpoint never references an undeclared type. The writing is
    ``endpoint_node_service``'s (shared with saving a plot onto the canvas).

    The ``for_each`` call itself is returned rather than written: the GUI
    builds pipelines from the DAG, so the user wires the newly discovered
    function up on the canvas (or pastes the snippet into a script). Saving
    the plot with "Add to pipeline" ticked places and wires the node instead
    (``endpoint_node_service.save_onto_canvas``).
    """
    from scistack_gui.services import endpoint_node_service as _endpoints

    generated = export_code(
        db,
        spec_payload,
        function_name=function_name,
        path_template=path_template,
    )
    try:
        if generated.get("output_variable"):
            _endpoints.declare_output(generated["output_variable"])
        written = _endpoints.write_function(
            "plot", generated["function_name"], generated["function_source"]
        )
    except _endpoints.EndpointWriteRefused as exc:
        return {**generated, "ok": False, "error": str(exc)}
    logger.info(
        "[plot] wrote %s to %s (output=%s)",
        generated["function_name"],
        written["file"],
        generated["output_variable"],
    )
    return {**generated, "file": written["file"]}


# ---------------------------------------------------------------------------
# Payload helpers
# ---------------------------------------------------------------------------


def _table_for(source, spec):
    """The table *spec* draws: every layer's slots narrowed to their one
    variant and stacked, its groupings joined and its axis lines attached
    (``source.layer_table``, the one owner, ``scistackplot.reduce.layers``)."""
    return source.layer_table(spec)


def _load(db, spec_payload: dict, *, csv_path: str | None, label: str):
    """``(source, spec, table)``, holding the database only while it loads.

    **This is the whole DuckDB-touching phase of a plot request.** Everything
    after it — reducing, faceting, downsampling, rendering — runs on the
    in-memory frame the table holds (its cells are ndarrays; the reducer is
    ``scistackplot.NumpyReducer``) and never reaches back to the source. That
    is what makes the narrow hold correct rather than merely shorter, and it is
    the window MATLAB gets back under the per-request policy.

    History, because this went back and forth in one day (2026-09-13): a
    DuckDB-SQL reducer briefly ran queries from inside ``resolve``; released
    first, it found the connection closed and silently fell back to pandas for
    375 s, so the hold was widened to cover the reduction. The SQL reducer then
    lost every measurement to numpy over the loaded cells and was removed
    (.claude/plan-plot-minimal-load-examples.md §8), which returns the hold to
    the load only. Keep it that way: a lazy field added to ``LongTable`` that
    queried on access would fail here with a closed connection, and it would
    fail in the render path where it is hardest to read.
    ``test_plot_service.py::test_resolve_drops_the_connection_before_reducing``
    pins it.

    The connection is only taken under the ``per_request`` policy, so the
    standalone process is unaffected (:func:`scistack_gui.runtime.db.db_connection`).
    A CSV spec takes no connection at all — there is no database in that path.
    """
    from scistack_gui.runtime.db import db_connection

    spec = _spec_from_payload(spec_payload)
    if spec.is_empty:
        # Nothing to load: no connection taken, no table (every consumer of an
        # empty spec answers without one: capabilities, resolve).
        return None, spec, None
    with db_connection(label, needed=not csv_path):
        source = get_source(db, csv_path=csv_path)
        # The project's derived keys this plot uses, written in as what the
        # engine reads (the source owns which: ``BaseSource.spec_in_use``).
        # Everything after the load compiles, captions and exports THIS spec;
        # it is never sent back as what the plot stores.
        spec = source.spec_in_use(spec)
        table = _table_for(source, spec)
    return source, spec, table


def _spec_from_payload(payload: dict):
    from scistackplot import PlotSpec

    _require_scistackplot()
    if not payload:
        logger.info("[empty_spec] plot request with no spec: an empty figure")
        return PlotSpec.empty()
    spec = PlotSpec.from_dict(payload)
    if not spec.layers:
        # An empty studio (every layer removed, or opened blank) is a valid
        # figure with nothing in it, never an error.
        logger.info("[empty_spec] plot request with no layer: an empty figure")
    return spec


def slot_candidates(db, spec_payload: dict | None, layer: str | None, slot: str) -> dict:
    """``{"offered": [variable], "rejected": {variable: reason}}``: the
    variables slot *slot* of layer *layer* may take (``None``: a new layer).

    The one owner of the rail's slot pickers (layers plan, S4); the source
    answers each question (CLAUDE.md NOTE 3):

    * any layer's value / y slot: every plottable variable (since
      2026-12-10 a layer that cannot stack with the lead is reduced apart
      and overlaid, ``compiled.reduction_groups``);
    * an ``x`` slot: what can supply an x axis for that layer's y
      (``joinable_with``);
    * an axis line's value (or ``slot="axis_line"``: a NEW axis line, the
      add-layer picker's "Event / axis lines"): every variable of an
      ``AXIS_LINE_SHAPES`` shape (it broadcasts onto the panels,
      ``reduce.layers._attach_axis_lines`` checks the levels).
    """
    from scistackplot.model.compiled import slot_of
    from scistackplot.model.slots import is_axis_line

    from scistack_gui.runtime.db import db_connection

    spec = _spec_from_payload(spec_payload or {})
    with db_connection("plot_slot_candidates"):
        source = get_source(db)
        catalog = source.describe()
        plottable = [m["name"] for m in catalog.get("measures", []) if m.get("plottable")]
        target = next((l for l in spec.layers if l.name == layer), None)
        rejected: dict[str, str] = {}
        if slot == "axis_line" or (target is not None and is_axis_line(target)):
            from scistackplot.model.slots import AXIS_LINE_SHAPES

            offered = [m["name"] for m in catalog.get("measures", []) if m.get("shape") in AXIS_LINE_SHAPES]
            why = f"axis line: {'/'.join(AXIS_LINE_SHAPES)} variables"
        elif slot == "x":
            y = slot_of(target, "y") if target is not None else None
            offered = list(source.joinable_with(y.variable)) if y is not None else []
            why = f"x for {y.variable if y else '(no y yet)'}: joinable_with"
        else:
            # Every layer, lead or not (plan-plot-per-layer-reduction, Stage
            # 7): a layer that cannot stack with the lead is reduced in its
            # own group and overlaid, so nothing is filtered here. One that
            # cannot join its group's table says why on its row
            # (`LongTable.layer_notes`).
            offered = plottable
            why = "every plottable variable"
    logger.info(
        "[layers] slot candidates for %s.%s (%s): %d offered, %d rejected",
        layer or "(new layer)", slot, why, len(offered), len(rejected),
    )
    return {"offered": offered, "rejected": rejected}


def layer_label(db, spec_payload: dict | None, variable: str, variant: dict | None) -> dict:
    """What a layer needs when *variable* at *variant* is chosen for it:

    ``label``
        The words telling it apart from the plot's layers already drawing
        that variable (``variants.distinguishing_label``, its one owner).
        Empty when no layer draws it yet or the variants resolve the same.
        The panel composes it into the default name, ``"<variable> ·
        <label>"`` (``layers.ts uniqueLayerName``), once, at creation.
    ``kind`` / ``slots``
        The plot type a layer with none yet takes, and that type's inputs
        (``roles.default_layer_kind``, the one owner; ``slots.slots_of``). A
        blank layer ("+ Add layer") has no type until its variable is chosen.
    """
    from scistackplot.model.compiled import lead_layer
    from scistackplot.model.roles import default_layer_kind
    from scistackplot.model.slots import slots_of
    from scistackplot.model.spec import Slot
    from scistackplot.reduce.variants import distinguishing_label

    from scistack_gui.runtime.db import db_connection

    spec = _spec_from_payload(spec_payload or {})
    others = [
        slot for layer in spec.layers for slot in layer.slots.values() if slot.variable == variable
    ]
    lead = lead_layer(spec)
    with db_connection("plot_layer_label"):
        table = get_source(db).get_table([variable])
        label = (
            distinguishing_label(table, Slot(variable, variant=dict(variant or {})), others)
            if others else ""
        )
        kind = default_layer_kind(table, variable, lead.kind if lead is not None else None)
    logger.info(
        "[layers] label for another %s at %s: %r (%d layer(s) already draw it); default type %s",
        variable, variant or "(default)", label, len(others), kind,
    )
    return {"label": label, "kind": str(kind), "slots": list(slots_of(kind))}


def _not_plotted_total(resolved: list) -> dict:
    """The "Not plotted" toolbar button for the figures sent: their reports
    combined (``scistackplot.reduce.omissions.combine``, which also owns the
    wording). Each figure's own report rides on its payload for the popup."""
    from scistackplot.reduce.omissions import combine

    total = combine([getattr(figure, "omissions", None) for figure in resolved])
    return {
        "button": total.button_text(),
        "sentence": total.sentence(),
        "lost": total.lost,
        "offered": total.offered,
        "counts": total.counts(),
    }
