"""
scistackplot — spec-driven plotting for long-format scientific data.

Standalone: point it at a CSV or a DataFrame and it works, with no database
and no configuration. Compatible: the object it is built around, ``PlotSpec``,
is exactly what the body of a scidb ``plot_`` endpoint needs, so an interactive
exploration can be frozen into a lineage-tracked pipeline step.

Typical standalone use::

    import pandas as pd
    from scistackplot import DataFrameSource, Layer, PlotSpec, PlotKind, Role, Slot, render

    source = DataFrameSource(pd.read_csv("gait.csv"))
    spec = PlotSpec(
        layers=[Layer("StepLength", PlotKind.BOX, {"value": Slot("StepLength")})],
        roles={"session": Role.GROUP, "limb": Role.GROUP, "subject": Role.COLLAPSE},
        groups=["limb", "session"],
        color="limb",
    )
    figure = render(source, spec)

Typical pipeline use (as a scidb endpoint body)::

    def plot_step_length(df, filename):
        return render(df, spec)     # framework saves + closes the Figure

See ``docs/claude/plotting-library-design.md`` for the architecture.
"""

from __future__ import annotations

from typing import Any

from .model.board import board_report, mark_members
from .model.capability import (
    available_plots,
    capabilities,
    default_plot,
    factors_menu,
    grouping_hint,
    grouping_refusal,
    grouping_summary,
    role_hint,
    role_label,
    role_options,
    layer_summary,
    why_unavailable,
)
from .reduce.categorical import (
    LEVEL_FACTOR,
    MAX_CATEGORY_LEVELS,
    apply_categorical,
    categorical_mode,
    mode_for_kind,
)
from .reduce.stacking import stack_bases, stacks
from .reduce.cell import apply_cell_collapse, cell_collapse_note, cell_collapses, effective_shape
from .export.codegen import (
    default_function_name,
    extract_spec,
    generate_plot_function,
    generate_script,
)
from .export.plot_data import (
    DataDepth,
    DataExportOptions,
    data_export_options,
    data_unavailable,
    plot_data,
)
from .reduce.resolve import MAX_TRANSPORT_POINTS, resolve, resolve_one
from .export.figure_file import WrittenFigure, canvas_overflow, write_figure
from .render import layout_decisions, render_matplotlib, render_plotly
from .reduce.resolved import Encoding, Labels, Panel, ResolvedPlot
from .model.roles import (
    Assignment,
    GroupingLayers,
    OverlayJoin,
    OverlaySteps,
    RoleError,
    collapse_order,
    complete_assignment,
    complete_roles,
    default_assignment,
    default_roles,
    default_spec,
    fanout_keys,
    grouping_layers,
    has_sample,
    kind_requirement,
    overlay_granularity,
    overlay_color,
    overlay_join,
    overlay_steps,
    overlay_unavailable,
    overlay_is_rug,
    role_for_new_grouping,
    roles_for_kind,
    sample_key,
    series_layers,
    tick_layers,
    validate,
    with_requirements_for,
)
from .model.derived import DerivedKey, ProjectKey, in_use as derived_keys_in_use, where_key
from .model.restore import NoteKind, RestoreError, RestoreNote, Restored, reconcile, restore_spec
from .model.presets import FieldClass, apply_preset, make_template, shape_warning
from .model import CANVAS_TEXT_FIELDS
from .reduce.compare import CompareMode, Comparison
from .export.custom import (
    Accepts,
    CustomCall,
    CustomFunctionError,
    CustomSignature,
    OptionInfo,
    PlotContext,
    custom_capabilities,
    custom_requirement,
    plot_type_data,
    inspect_function,
    option_values,
    find_plot_type,
    plot_type_entries,
    plot_type_problem,
    figure_payload,
    preview_payload as custom_preview,
    resolve_custom,
    resolve_custom_one,
    template_source,
)
from .reduce.diffbars import (
    Derived,
    DifferenceBar,
    PanelNote,
    StatMarks,
    bars_for_panel,
    slot_endpoints,
    with_derived,
)
from .reduce.panels import PanelOverride, override_for
from .model.shape import Shape, classify_column, classify_value, is_plottable
from .sources import BaseSource, CsvSource, DataFrameSource, DataSource, UnknownMeasureError
from .model.spec import (
    BarOptions,
    CategoricalOptions,
    CategoricalStat,
    Aggregation,
    BinMode,
    CONTINUOUS_X_KINDS,
    WHOLE_DATASET,
    FitBy,
    HistMultiple,
    HistStat,
    HistogramOptions,
    KdeOptions,
    UNIVARIATE_KINDS,
    RegressionOptions,
    StatsCorner,
    LegacySpecError,
    ErrorBand,
    FacetOptions,
    FactorVariable,
    Filter,
    LocationFilter,
    MatchOp,
    Matcher,
    BUILTIN_KINDS,
    CustomPlot,
    PlotKind,
    PlotSpec,
    Role,
    BAR_KINDS,
    HORIZONTAL_KINDS,
    OVERLAY_KINDS,
    SCALAR_KINDS,
    Statistic,
    Alias,
    StyleOptions,
    TEXT_ELEMENTS,
    TEXT_TARGETS,
    TextSizes,
    Layer,
    Slot,
    YAxis,
    grid_shape_for,
    is_horizontal,
)
from .model.slots import is_axis_line, slots_of, stack_group
from .reduce.bins import BinEdges, BinError, bin_edges
from .reduce.fits import PanelFit, annotation_text
from .text.textsize import (
    BANDS,
    DEFAULT_TEXT_RATIOS,
    ResolvedSizes,
    drawn_sizes,
    rc_params,
    resolve_sizes,
    sizes_for,
)
from .text.autosize import AutoTextSize, settle as settle_text_size
from .text.aliases import AliasError, DisplayText, display_text
from .text.colors import ColorError, MarkColors, mark_colors, parse_color
from .text.figsize import (
    ASPECT_PRESETS,
    CUSTOM as CUSTOM_ASPECT,
    AspectPreset,
    aspect_name,
    describe_size,
    height_for,
    presets_payload,
)
from .text.ticklabels import (
    BRACKET_POLICY,
    TICK_POLICY,
    LabelFit,
    LabelPolicy,
    LabelRow,
    fit_labels,
    slot_row,
)
from .text.xaxis import XGroup, XPlan, leaf_key, plan_x_axis
from .reduce.ylimits import describe as describe_y_limits
from .reduce.ylimits import eligible_scope, limits_by_scope
from .model.table import (
    CODE_FACTOR_PREFIX,
    MISSING_LEVEL,
    RUN_FACTOR_PREFIX,
    FactorInfo,
    LongTable,
    MeasureInfo,
    natural_sort_key,
)
from .reduce.variants import (
    LATEST,
    narrow_slot,
    narrowed_table,
    pin_latest,
    selection_mask,
    short_label,
    slot_selection,
)
from .reduce.layers import build_layer_table
from .model.compiled import LAYER_FACTOR, X_MEASURE, Y_MEASURE, CompiledSpec, compile_spec

__all__ = [
    # "Save data": the long table behind a plot
    "plot_data",
    "data_export_options",
    "data_unavailable",
    "DataDepth",
    "DataExportOptions",
    # spec
    "PlotSpec",
    "Role",
    "PlotKind",
    "BUILTIN_KINDS",
    "CustomPlot",
    "Statistic",
    "ErrorBand",
    "Aggregation",
    "LegacySpecError",
    # restoring a stored spec whose shape may have drifted
    "restore_spec",
    "reconcile",
    "Restored",
    "RestoreNote",
    "RestoreError",
    "NoteKind",
    # presets: settings without the data (docs/claude/plot-presets.md)
    "make_template",
    "CANVAS_TEXT_FIELDS",
    "apply_preset",
    "shape_warning",
    "FieldClass",
    "FacetOptions",
    "YAxis",
    "BinMode",
    "CONTINUOUS_X_KINDS",
    "WHOLE_DATASET",
    "FitBy",
    "HistMultiple",
    "BarOptions",
    "CategoricalOptions",
    "CategoricalStat",
    "LEVEL_FACTOR",
    "MAX_CATEGORY_LEVELS",
    "apply_categorical",
    "categorical_mode",
    "mode_for_kind",
    "stack_bases",
    "stacks",
    "HistStat",
    "HistogramOptions",
    "KdeOptions",
    "UNIVARIATE_KINDS",
    "RegressionOptions",
    "StatsCorner",
    "BinEdges",
    "BinError",
    "bin_edges",
    "PanelFit",
    "annotation_text",
    # per-panel overrides (docs/claude/per-panel-overrides.md)
    "PanelOverride",
    "override_for",
    # difference bars (.claude/plan-difference-bars.md)
    "CompareMode",
    "Comparison",
    # plot types: a user plot_ function draws the marks (or the whole figure)
    "Accepts",
    "OptionInfo",
    "option_values",
    "find_plot_type",
    "plot_type_entries",
    "plot_type_problem",
    "template_source",
    "plot_type_data",
    "CustomCall",
    "CustomFunctionError",
    "CustomSignature",
    "PlotContext",
    "custom_capabilities",
    "custom_requirement",
    "inspect_function",
    "custom_preview",
    "figure_payload",
    "resolve_custom",
    "resolve_custom_one",
    "Derived",
    "DifferenceBar",
    "PanelNote",
    "StatMarks",
    "with_derived",
    "bars_for_panel",
    "slot_endpoints",
    "eligible_scope",
    "limits_by_scope",
    "describe_y_limits",
    "grid_shape_for",
    "Matcher",
    "MatchOp",
    "Alias",
    "AliasError",
    "DisplayText",
    "display_text",
    "ColorError",
    "MarkColors",
    "mark_colors",
    "parse_color",
    "StyleOptions",
    "TextSizes",
    # text sizes (docs/claude/plot-text-and-labels.md)
    "ResolvedSizes",
    "resolve_sizes",
    "sizes_for",
    "drawn_sizes",
    "DEFAULT_TEXT_RATIOS",
    "rc_params",
    # automatic text size (autosize)
    "TEXT_TARGETS",
    "TEXT_ELEMENTS",
    "BANDS",
    "AutoTextSize",
    "settle_text_size",
    # figure size presets
    "ASPECT_PRESETS",
    "CUSTOM_ASPECT",
    "AspectPreset",
    "aspect_name",
    "describe_size",
    "height_for",
    "presets_payload",
    "Filter",
    "FactorVariable",
    "DerivedKey",
    "ProjectKey",
    "derived_keys_in_use",
    "where_key",
    "LocationFilter",
    "Layer",
    "Slot",
    "slots_of",
    "stack_group",
    "is_axis_line",
    "SCALAR_KINDS",
    "OVERLAY_KINDS",
    "BAR_KINDS",
    "HORIZONTAL_KINDS",
    "is_horizontal",
    # 1-D -> scalar collapse
    "cell_collapses",
    "effective_shape",
    "apply_cell_collapse",
    "cell_collapse_note",
    # data
    "LongTable",
    "FactorInfo",
    "MISSING_LEVEL",
    "MeasureInfo",
    "Shape",
    "classify_value",
    "classify_column",
    "is_plottable",
    "natural_sort_key",
    # sources
    "DataSource",
    "UnknownMeasureError",
    "BaseSource",
    "CsvSource",
    "DataFrameSource",
    # policy
    "available_plots",
    "layer_summary",
    "CODE_FACTOR_PREFIX",
    "RUN_FACTOR_PREFIX",
    # layers: each slot one variant, the layers stacked
    "LATEST",
    "LAYER_FACTOR",
    "X_MEASURE",
    "Y_MEASURE",
    "CompiledSpec",
    "build_layer_table",
    "compile_spec",
    "layer_table",
    "narrow_slot",
    "narrowed_table",
    "pin_latest",
    "selection_mask",
    "short_label",
    "slot_selection",
    "default_plot",
    "why_unavailable",
    "role_options",
    "role_label",
    "role_hint",
    "grouping_hint",
    "grouping_refusal",
    "grouping_summary",
    "factors_menu",
    "capabilities",
    "board_report",
    "mark_members",
    "Assignment",
    "GroupingLayers",
    "default_assignment",
    "default_roles",
    "default_spec",
    "complete_assignment",
    "complete_roles",
    "collapse_order",
    "sample_key",
    "has_sample",
    "OverlaySteps",
    "OverlayJoin",
    "overlay_unavailable",
    "overlay_is_rug",
    "overlay_steps",
    "overlay_join",
    "overlay_color",
    "overlay_granularity",
    "grouping_layers",
    "tick_layers",
    "series_layers",
    "kind_requirement",
    "fanout_keys",
    "role_for_new_grouping",
    "roles_for_kind",
    "with_requirements_for",
    "validate",
    "RoleError",
    # resolution + rendering
    "resolve",
    "resolve_one",
    "XPlan",
    "XGroup",
    "plan_x_axis",
    "LabelFit",
    "LabelPolicy",
    "LabelRow",
    "fit_labels",
    "slot_row",
    "TICK_POLICY",
    "BRACKET_POLICY",
    "leaf_key",
    "ResolvedPlot",
    "Panel",
    "Encoding",
    "Labels",
    "render",
    "render_all",
    "render_matplotlib",
    "write_figure",
    "layout_decisions",
    "WrittenFigure",
    "canvas_overflow",
    "render_plotly",
    "MAX_TRANSPORT_POINTS",
    # export
    "generate_plot_function",
    "generate_script",
    "default_function_name",
    "extract_spec",
]

# The release tag owns the version (hatch-vcs writes it into the installed
# metadata); "0.0.0" marks a source tree that was never installed.
from importlib import metadata as _metadata  # noqa: E402

try:
    __version__ = _metadata.version("scistackplot")
except _metadata.PackageNotFoundError:
    __version__ = "0.0.0"


def as_table(data: Any) -> LongTable:
    """
    Coerce whatever the caller has into a :class:`LongTable`.

    Accepts a LongTable, a DataSource, or a plain DataFrame — the last being
    what a scidb ``plot_`` endpoint receives, so ``render(df, spec)`` just works
    inside a pipeline step.
    """
    if isinstance(data, LongTable):
        return data
    if hasattr(data, "describe") and hasattr(data, "get_table"):  # DataSource
        # A scidb source needs to be told which variable to load; a flat source
        # already holds one table. default_measure() answers both.
        measure = getattr(data, "default_measure", lambda: None)()
        return data.get_table([measure] if measure else [])
    return LongTable.from_frame(data)


def layer_table(data: Any, spec: PlotSpec) -> LongTable:
    """The ONE stacked table ``spec``'s layers draw from
    (``reduce.layers.build_layer_table``).

    ``data`` is a DataSource (each slot's variable loaded and narrowed to its
    variant), or a LongTable / DataFrame whose measure columns are the
    variables the slots name (one implicit variant, like a CSV).
    """
    if hasattr(data, "layer_table"):
        return data.layer_table(spec)
    return DataFrameSource(data if isinstance(data, LongTable) else LongTable.from_frame(data)).layer_table(spec)


def render(data: Any, spec: PlotSpec, *, backend: str = "matplotlib", plot_types=()):
    """
    Resolve and render a single figure.

    Raises if the spec fans out into several figures — in a pipeline that
    fan-out belongs to ``for_each``'s iteration keys, not to one endpoint call,
    and silently returning only the first figure would hide the mistake.
    Use :func:`render_all` when you deliberately want the whole set.

    ``plot_types`` are your own plot type functions: a layer of
    ``kind=PlotKind.CUSTOM`` draws with the one its ``custom.function`` names,
    each data parameter a slot::

        spec = PlotSpec(layers=[Layer(
            "StepLength", PlotKind.CUSTOM, {"y": Slot("StepLength")},
            custom=CustomPlot("plot_raincloud", options={"bandwidth": 0.2}),
        )], ...)
        render(source, spec, plot_types=[plot_raincloud])
    """
    figures = render_all(data, spec, backend=backend, plot_types=plot_types)
    if len(figures) > 1:
        raise ValueError(
            f"This spec produces {len(figures)} figures (iterating over "
            f"{', '.join(compile_spec(spec).iterate_factors)}). Inside a pipeline, pass those "
            f"as for_each iteration keys instead of Role.ITERATE; outside one, "
            f"call render_all()."
        )
    return figures[0]


def render_all(
    data: Any, spec: PlotSpec, *, backend: str = "matplotlib", plot_types=()
) -> list:
    """Resolve and render every figure in the fan-out."""
    if compile_spec(spec).kind is PlotKind.CUSTOM:
        from .export.custom import draw, plot_type_call

        if backend != "matplotlib":
            raise ValueError(
                "A plot type draws with matplotlib; render it with backend='matplotlib'."
            )
        call = plot_type_call(data, spec, plot_types)
        return [draw(item) for item in resolve_custom(spec, call)]
    resolved = resolve(spec, layer_table(data, spec))
    renderer = render_plotly if backend == "plotly" else render_matplotlib
    return [renderer(item) for item in resolved]
