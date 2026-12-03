"""
scistackplotdb — plot scidb variables.

Loads variables into the long format ``scistackplot`` consumes, adds the four
things a flat table never needed (shape classification, schema-depth joins,
variants as factors, and a transport budget), and generates pipeline endpoints
from a finished spec.

::

    from scidb import configure_database
    from scistackplot import PlotSpec, Role, PlotKind, render
    from scistackplotdb import ScidbSource

    db = configure_database("experiment.duckdb", ["subject", "session", "trial"])
    source = ScidbSource(db)

    table = source.get_table(["StepLength"])
    spec = PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
    )
    figure = render(table, spec)

Everything about recording a figure — artifact stamping,
``scidb report`` — belongs to scidb's existing ``plot_`` endpoint machinery and
is unchanged. See ``docs/claude/plotting-library-design.md``.
"""

from __future__ import annotations

from .endpoint import (
    EndpointCode,
    EndpointInput,
    why_not_wireable,
    default_output_variable,
    default_path_template,
    generate_endpoint,
    generate_plot_type_endpoint,
    PlotTypeExportError,
    EndpointExportError,
    endpoint_iterate_keys,
    output_name_for,
)
from .figure_endpoint import (
    AgnosticExportError,
    generate_figure_endpoint,
)
from .hierarchy import join_frames, join_kind, joinable, joined_levels
from .load import (
    LATEST_COLUMN,
    MISSING_VERSION_LEVEL,
    VERSION_FACTOR_PREFIX,
    VariableFrame,
    attach_variants,
    data_column_types_for,
    data_columns_for,
    is_container_type,
    load_variable,
    registered_variables,
    sample_value,
    schema_keys,
)
from .saved import (
    SavedPlot,
    SavedPlotError,
    SavedPlotExists,
    SavedPlotInfo,
    check_name,
    follow_latest_saved_plot,
    hide_saved_plot,
    list_saved_plots,
    load_saved_plot,
    rename_saved_plot,
    save_plot,
    saved_plot_history,
)
from .presets import (
    AppliedPreset,
    Preset,
    PresetError,
    PresetExists,
    PresetInfo,
    apply_preset_to,
    check_preset_name,
    find_preset,
    hide_preset,
    list_presets,
    load_preset,
    preset_history,
    rename_preset,
    save_preset,
)
from .source import ScidbSource
from .text_fields import TEXT_SUFFIX, base_variable, is_text_measure, text_measure_name
from .variants import (
    branch_params_for,
    selection_for,
    variant_graph,
    variant_set,
)

__all__ = [
    "ScidbSource",
    # a wide variable's text fields as their own measure
    "TEXT_SUFFIX",
    "base_variable",
    "is_text_measure",
    "text_measure_name",
    # saved plots
    "save_plot",
    "list_saved_plots",
    "load_saved_plot",
    "rename_saved_plot",
    "hide_saved_plot",
    "saved_plot_history",
    "follow_latest_saved_plot",
    "check_name",
    "SavedPlot",
    "SavedPlotInfo",
    "SavedPlotError",
    "SavedPlotExists",
    # plot presets (docs/claude/plot-presets.md)
    "save_preset",
    "list_presets",
    "load_preset",
    "apply_preset_to",
    "rename_preset",
    "hide_preset",
    "preset_history",
    "find_preset",
    "check_preset_name",
    "Preset",
    "PresetInfo",
    "AppliedPreset",
    "PresetError",
    "PresetExists",
    "variant_set",
    "variant_graph",
    "selection_for",
    "branch_params_for",
    "VariableFrame",
    "VERSION_FACTOR_PREFIX",
    "MISSING_VERSION_LEVEL",
    "LATEST_COLUMN",
    "load_variable",
    "attach_variants",
    "registered_variables",
    "schema_keys",
    "data_columns_for",
    "data_column_types_for",
    "is_container_type",
    "sample_value",
    "join_kind",
    "joinable",
    "join_frames",
    "joined_levels",
    "generate_endpoint",
    "generate_plot_type_endpoint",
    "PlotTypeExportError",
    "EndpointExportError",
    "endpoint_iterate_keys",
    "EndpointCode",
    "EndpointInput",
    "why_not_wireable",
    "default_output_variable",
    "output_name_for",
    "AgnosticExportError",
    "generate_figure_endpoint",
    "default_path_template",
]

# The release tag owns the version (hatch-vcs writes it into the installed
# metadata); "0.0.0" marks a source tree that was never installed.
from importlib import metadata as _metadata  # noqa: E402

try:
    __version__ = _metadata.version("scistackplotdb")
except _metadata.PackageNotFoundError:
    __version__ = "0.0.0"
