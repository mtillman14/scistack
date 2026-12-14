"""
``ResolvedPlot`` â a spec plus data, reduced to exactly what a renderer draws.

This intermediate is the reason the interactive plotly view and the exported
matplotlib figure cannot drift apart. Compiling ``PlotSpec`` straight to each
renderer would mean writing the aggregation, the error-band definition, and the
facet ordering twice, in two libraries, and discovering the divergence in a
figure rather than in a test. Here all of that happens once, above the renderer
split; the renderers become dumb translators of panel frames plus encodings,
and the semantics are tested against golden ``ResolvedPlot`` fixtures with no
rendering involved.

It is also the integration point for a future MATLAB renderer: a third backend
is a new leaf, not a redesign.
"""

from __future__ import annotations

import hashlib
import pickle
from dataclasses import dataclass, field, fields
from typing import Any

import pandas as pd
from scistacklog import Log

from ..text.aliases import DisplayText
from ..text.colors import MarkColors
from ..model.spec import PlotKind, PlotSpec
from .reduction import ReductionPlan

#: Canonical column names inside a panel frame. Renderers address these, never
#: the user's original column names, so a renderer never needs the spec to know
#: which column is the x axis.
X = "__x"
Y = "__y"
Y_LOW = "__y_low"
Y_HIGH = "__y_high"
COLOR = "__color"
SERIES = "__series"
#: The layer a row belongs to, set only when the figure's layers draw
#: DIFFERENT marks (``CompiledSpec.layer_kinds``): the renderers then draw
#: each layer's rows with its own kind (``render.base.layer_subsets``).
LAYER_ID = "__layer"
#: The UNCOLOURED part of a series identity â the grouping layers that are
#: neither the colour nor the sample. A line or band per level of these is
#: told apart by a dash style (docs/claude/grouping-and-collapse.md, D4),
#: which is what a scientist reads off a printed figure without hovering.
DASH = "__dash"
#: The overlay's own colour level (``PlotSpec.sample_color``): the shown key
#: that colours a "Show sample" point, beside ``__color`` â the MARK's level,
#: which paints the point when it has no colour of its own. Two columns
#: because the two colourings are independent by construction (a shown key
#: is collapsed, a coloured layer groups; no factor is both).
SAMPLE_COLOR = "__sample_color"
#: On a spaghetti figure, the id of the LINE an overlay point belongs to â
#: the marks' ``__series`` (the lines layer, plus the units when a collapsed
#: key is drawn one line each) recomposed on the overlay rows, so the point
#: is placed at its line's ``series_offsets`` shift rather than on the tick.
SAMPLE_LINE = "__line"
#: The RUN a joined point belongs to â the bracket a polyline stays inside.
#: A line spans the innermost tick only and never crosses a bracket (every
#: tick layer above the innermost, ``roles.GroupingLayers.brackets``; user
#: decision 2026-09-21), so a spaghetti's marks carry the brackets' values
#: composed, and a "Show sample" point the brackets plus, on a spaghetti, its
#: ``__line``. Renderers and the generated code draw one polyline per
#: ``(__series, __run)``; the OFFSET stays keyed by ``__series`` alone, so a
#: subject keeps its slot in every bracket. Empty when nothing splits the runs.
RUN = "__run"
Z = "__z"
#: A GRID heatmap (two grouping layers, `reduce._grid_frame`): the factor
#: names along x and down y, and their levels in drawn order, beside the
#: matrix in `__z` (row i is GRID_ROWS[i], column j GRID_COLUMNS[j]). Absent
#: on a 2-D measure's heatmap, whose axes are the matrix's own indices.
GRID_COLUMNS = "__grid_columns"
GRID_ROWS = "__grid_rows"
GRID_COLUMN_FACTOR = "__grid_column_factor"
GRID_ROW_FACTOR = "__grid_row_factor"
#: A histogram bar's left and right edges along x (``bins.bin_table``), after
#: any dodge, and the stack base its height starts from (0 unless stacked).
#: ``__x`` is the bar's centre and ``__y`` its TOP (base + height), so the y
#: limits and hover read a histogram like any other frame.
X_LOW = "__x_lo"
X_HIGH = "__x_hi"
Y_BASE = "__y_base"
#: A histogram bar's raw count, whatever ``HistogramOptions.stat`` draws.
COUNT = "__count"
#: A histogram bar's slot (``bins.BARS_SOURCE``): "range" for a regular bin,
#: "exact" for a single-value bin, "nan" for the NaN bar; and the special
#: slot's label ("= 0", "NaN"; empty for a regular bin). Renderers hatch the
#: special ones and name them in the hover.
BIN_KIND = "__bin_kind"
BIN_LABEL = "__bin_label"
#: A rug tick's (``bins.rug_tables``) shade index (0 lightest .. RUG_SHADES - 1
#: darkest: the crowding) and its row, one per colour level in colour order,
#: stacked upward from the bottom of the panel.
RUG_SHADE = "__shade"
RUG_ROW = "__rug_row"
#: The one x level a categorical figure has when NO tick layer was chosen â
#: a scalar measure grouped by its colour alone, or not grouped at all. The
#: mark frame and the overlay frame both write it as their ``__x``
#: (``reduce._panel_frame`` / ``reduce._overlay_frame``), and
#: ``ResolvedPlot.x_order`` lists it as the axis' single level so both
#: renderers read the axis as categorical (``render.base.is_categorical_x``)
#: â a "Show sample" overlay only draws on a categorical axis, and
#: ``x_positions`` would coerce the label to NaN on a numeric one.
UNLABELLED_X = ""

#: The dash cycle, in plotly's names; :data:`MPL_DASHES` is the matplotlib
#: spelling of the same six. One owner for both renderers and for the
#: generated seaborn code (``codegen``), which restates it as ``dashes=``.
#: Six is what stays distinguishable; past that the figure warns and
#: suggests Separate panels (``reduce._dash_styles``).
DASH_CYCLE: tuple[str, ...] = (
    "solid",
    "dash",
    "dot",
    "dashdot",
    "longdash",
    "longdashdot",
)
MPL_DASHES: dict[str, Any] = {
    "solid": "-",
    "dash": "--",
    "dot": ":",
    "dashdot": "-.",
    "longdash": (0, (8, 3)),
    "longdashdot": (0, (8, 3, 2, 3)),
}


@dataclass(frozen=True)
class Encoding:
    """Which canonical columns are populated, and what they mean."""

    x: str | None = X
    y: str | None = Y
    color: str | None = None
    y_low: str | None = None
    y_high: str | None = None
    series: str | None = None
    #: The dash-style key column (:data:`DASH`), when uncoloured grouping
    #: layers split a line or a band.
    dash: str | None = None
    z: str | None = None

    @property
    def has_error(self) -> bool:
        return self.y_low is not None and self.y_high is not None


@dataclass(frozen=True)
class Labels:
    x: str = ""
    y: str = ""
    color: str | None = None
    #: What the dash styles tell apart â the uncoloured series layers'
    #: display names, outermost first â for the legend's second block.
    dash: str | None = None
    #: The overlay's own colour key (``PlotSpec.sample_color``), display
    #: name, for the legend's block of overlay levels.
    sample: str | None = None
    title: str | None = None
    #: What a heatmap's colour scale is — the measure. Set for a GRID
    #: heatmap (`reduce._grid_frame`), whose x and y titles name its two
    #: grouping layers instead; empty otherwise.
    z: str = ""


@dataclass
class Panel:
    """One subplot: a tidy frame plus the facet values that identify it."""

    frame: pd.DataFrame
    #: Where this panel sits in the grid. Assigned once, in ``reduce``, so the
    #: renderers never have to re-derive a layout (and never disagree about it).
    grid_row: int = 0
    grid_col: int = 0
    #: All facet values keyed by factor name (empty when unfaceted).
    key: dict[str, Any] = field(default_factory=dict)
    #: This panel's y range, or None to autoscale.
    #:
    #: **The authority** â ``ResolvedPlot.y_limits`` is derived from these and
    #: exists only for the case where they all agree. Per panel rather than per
    #: figure because ``PlotSpec.y_axis.scope`` may separate limits by a FACET
    #: factor, which is what "autoscale each panel" means.
    y_limits: tuple[float, float] | None = None
    #: "Show sample" overlay rows for this panel, or None: ``__x`` (the
    #: same leaf key the marks use), ``__y``, ``__color`` when coloured,
    #: ``__series`` (the shown keys composed, outermost first â one line's
    #: identity when joined) and the shown key columns themselves, for hover.
    #: Built by ``reduce._overlay_frame``; drawn after the marks.
    sample: pd.DataFrame | None = None
    #: HISTOGRAM / KDE "Show sample": the rug (``bins.rug_tables``) in place of
    #: ``sample`` — ``__x`` (tick x), ``__y`` (the value), ``__count`` (crowding),
    #: ``__shade``, ``__rug_row``, ``__color``. Drawn after the marks.
    rug: pd.DataFrame | None = None
    #: REGRESSION only: one ``fits.PanelFit`` per fit group (colour level, or
    #: the pooled panel), in colour order. Built by ``reduce`` from the
    #: panel's own points; drawn as the line, band and annotation.
    fits: list = field(default_factory=list)
    #: Axis lines from scalar variables (``PlotSpec.references``): one
    #: ``reference.ReferenceMark`` each, built by ``reduce.reference`` from
    #: this panel's rows; drawn over the marks.
    references: list = field(default_factory=list)
    #: Set only on a COMPOSED figure (``reduce.compose``, a plot whose layers
    #: reduce in two or more groups): each group's own panel drawn here, as a
    #: :class:`PanelPart`, in group order (the lead's first, drawn lowest).
    #: Empty otherwise: the panel's own fields are what is drawn
    #: (``render.base.panel_parts`` is the one reader of both cases).
    parts: list = field(default_factory=list)

    @property
    def layers(self) -> list["PanelLayer"]:
        """The drawn layers in this panel, each with its own rows and mark,
        in layer order. Read from :attr:`parts`; a panel that was not
        composed has none to report (its rows are all one group's)."""
        out: list[PanelLayer] = []
        for part in self.parts:
            out.extend(part.layers)
        return out

    @property
    def title(self) -> str:
        """
        What names this panel: the facet VALUES only.

        The key is already obvious from the figure â every panel in a grid is
        faceted by the same factor, so repeating "ColName=" on all 13 subplots
        is noise. (``ResolvedPlot.figure_label`` keeps ``key=value``: there the
        figures are separate files and the key is not otherwise visible.)

        Renderers draw this as the panel's **y-axis title**, not as a caption
        above it (``render.base.panel_y_title``) â the axis title is room the
        panel already spends, so the name costs the grid no height. The property
        keeps its name because it is also the panel's identity in logs, in
        ``to_dict`` and in the GUI.
        """
        return " \u00b7 ".join(str(v) for v in self.key.values())


@dataclass
class PanelPart:
    """One reduction group's own panel, drawn inside a composed panel
    (``reduce.compose``). ``figure`` is that group's own figure, so a
    renderer draws the part exactly as it draws a one-group figure."""

    panel: Panel
    figure: "ResolvedPlot"

    @property
    def layer_names(self) -> list[str]:
        return list(getattr(self.figure.spec, "drawn_layer_names", None) or [])

    @property
    def layers(self) -> list["PanelLayer"]:
        """Each drawn layer of the group, with the rows it owns here: told
        apart by ``LAYER_ID`` when the group's layers draw differently, by
        their colour level when coloured by ``Layer``, else (one layer, or
        layers drawn alike and not coloured apart) every row."""
        from ..model.compiled import LAYER_FACTOR

        frame = self.panel.frame
        names = self.layer_names
        kinds = getattr(self.figure.spec, "layer_kinds", None) or {}
        out = []
        for name in names:
            rows = frame
            if len(names) > 1:
                if LAYER_ID in frame.columns:
                    rows = frame[frame[LAYER_ID] == name]
                elif self.figure.color_factor == LAYER_FACTOR and COLOR in frame.columns:
                    rows = frame[frame[COLOR].astype(str) == name]
            out.append(PanelLayer(name=name, kind=kinds.get(name, self.figure.kind), frame=rows))
        return out


@dataclass(frozen=True)
class PanelLayer:
    """One layer's rows in one panel (:attr:`Panel.layers`): what a test or
    a caller asks of a composed figure, "what did layer X draw here"."""

    name: str
    kind: PlotKind
    frame: pd.DataFrame


#: Fields ``ResolvedPlot.layout_key`` leaves out (its docstring says why each).
_LAYOUT_KEY_SKIPPED = frozenset({"auto_text", "reduction", "custom", "difference_siblings"})
#: Reasons a layout key could not be taken, WARNed once each.
_LAYOUT_KEY_FAILURES: set[str] = set()


@dataclass
class ResolvedPlot:
    """
    One figure, fully reduced.

    ``resolve()`` returns a LIST of these â one per combination of the spec's
    ITERATE factors, which is the interactive equivalent of the pipeline's
    ``for_each`` fan-out over iterated schema keys.
    """

    kind: PlotKind
    panels: list[Panel]
    encoding: Encoding
    labels: Labels
    spec: PlotSpec
    #: The ITERATE factor values that select this figure out of the fan-out.
    figure_key: dict[str, Any] = field(default_factory=dict)
    x_order: list[Any] | None = None
    #: Set when several factors share the x axis: the composed leaf order plus
    #: the spans each higher layer covers. ``x_order`` mirrors ``x_plan.order``
    #: so every existing consumer keeps working; renderers read this only to
    #: draw the group labels and brackets beneath the ticks.
    x_plan: Any = None
    #: x levels of the plot (its filtered data, every figure of the fan-out)
    #: this figure has no data for, in axis order â a nested leaf as its
    #: layer values joined by ``reduce.MISSING_X_JOIN``. Listed whether or not
    #: ``PlotSpec.show_missing_levels`` draws them, so the GUI can offer the
    #: toggle exactly when it would change something.
    missing_x: list[str] = field(default_factory=list)
    #: The factors sharing the x axis, outermost first: ``x_plan`` depth ``d``
    #: is ``x_layers[d]`` and the last entry is the tick labels' own layer.
    #: With ``color_factor``, how a renderer knows which labelled row repeats
    #: the legend (``StyleOptions.hide_legend_ticks``).
    x_layers: list[str] = field(default_factory=list)
    #: The factor the marks are painted by, as resolved, or None.
    color_factor: str | None = None
    color_order: list[Any] | None = None
    #: In a figure whose layers are coloured by DIFFERENT keys
    #: (``reduce.compose``): where this part's levels start in the palette,
    #: and how many levels the figure paints in all, so two keys never share
    #: a colour. 0 / None for every other figure. Read by
    #: ``render.base.palette_for`` alone.
    color_offset: int = 0
    color_total: int | None = None
    #: Subplot grid shape, decided in ``reduce`` from FacetOptions.
    grid_rows: int = 1
    grid_cols: int = 1
    #: Headers for rule-defined rows/columns (empty when the panels just flow).
    row_labels: list[str] = field(default_factory=list)
    col_labels: list[str] = field(default_factory=list)
    #: Human-readable notes about placement decisions the user did not ask for â
    #: a panel that spilled out of its ruled cell, a grid that had to grow, a
    #: panel that matched no rule. The layout never silently disobeys a rule;
    #: it says what it did instead. Surfaced in the GUI's Layout section.
    layout_notes: list[str] = field(default_factory=list)
    #: The whole figure's y range â set only when every panel shares it, and
    #: ``None`` when they differ. Derived from the panels in ``reduce``, never
    #: computed separately, so the two can never disagree. A renderer reads the
    #: None as "give each panel its own axis" (``render.base.shares_y_axis``).
    y_limits: tuple[float, float] | None = None
    #: The factors that separated the limits, after ineligible ones were
    #: dropped. Echoed back so the GUI can say WHY the axis reads as it does.
    y_scope: list[str] = field(default_factory=list)
    #: Every factor that separates PANELS, as resolved: the figure's ITERATE
    #: keys in fan-out order, then its FACET factors. The factors a y-limit
    #: scope may name â offered by the GUI from HERE rather than from
    #: `spec.roles`, because a schema key promoted to ITERATE or a facet the
    #: table defaulted is a panel factor the spec never mentions.
    panel_factors: list[str] = field(default_factory=list)
    #: Set when the data was reduced for transport (see reduce.MAX_TRANSPORT_POINTS).
    downsampled_from: int | None = None
    #: Notes about the FIGURE SET rather than about this figure's layout â at
    #: present, schema keys promoted to ITERATE because a nested key iterates.
    #: Identical on every figure of a fan-out (it describes the fan-out), which
    #: is why the GUI reads it from the first one.
    fanout_notes: list[str] = field(default_factory=list)
    #: Problems with the DATA the user should see even if the canvas is out
    #: of view — the GUI shows each as a popup. Like `fanout_notes`, about the
    #: whole figure set; at present only `cell.all_nan_warning`.
    data_warnings: list[str] = field(default_factory=list)
    #: SPAGHETTI only: the horizontal shift each series (subject) keeps at every
    #: x position, keyed by its ``SERIES`` id. Decided once per FIGURE, not per
    #: panel, so a subject sits at the same offset in every facet â and by one
    #: function (:func:`scistackplot.reduce.spaghetti.series_offsets`) so both
    #: renderers and the generated code place the same marker in the same spot.
    series_offsets: dict[str, float] = field(default_factory=dict)
    #: ``{dash id: dash name}`` for the whole figure (:data:`DASH_CYCLE`),
    #: decided once in ``reduce`` so every panel and both renderers draw the
    #: same level in the same style, and the legend can list them.
    dash_styles: dict[str, str] = field(default_factory=dict)
    #: ``{shade id: fraction}`` for the whole figure: with a plot level set
    #: (``PlotSpec.figure_level``) and ``shade="gradient"``, each individually
    #: drawn mark of the deepest key is shaded from light (0) to its colour (1)
    #: in the key's natural order, instead of being dashed. Decided once in
    #: ``reduce`` like ``dash_styles``; ``render.base.shaded_color`` applies it.
    shade_styles: dict[str, float] = field(default_factory=dict)
    #: The key a gradient shade ramps over (the deepest schema key among the
    #: uncoloured layers), or None. Names the shade's legend entry.
    shade_key: str | None = None
    #: The shade's ONE legend entry ("trial 1 → 5"), or None: a ramp is
    #: named by its ends, never one entry per level.
    shade_label: str | None = None
    #: ``role_labels.role_caption``: what each key is doing, in the user's
    #: words, for the line under the preview. Empty without a plot level.
    caption: list = field(default_factory=list)
    #: "Show sample" (``PlotSpec.show_sample``): the shown keys, outermost
    #: first â the identity of one overlay point â empty when no overlay is
    #: drawn. ``sample_join`` says whether the points sharing that identity
    #: are joined across x, ``sample_join_reason`` why (``roles.overlay_join``),
    #: and ``sample_offsets`` the per-identity horizontal shift inside its
    #: mark's slot (``spaghetti.overlay_offsets``), decided once per figure
    #: like ``series_offsets`` so a subject sits in the same place in every
    #: panel and both renderers and the generated code agree.
    sample_shown: list[str] = field(default_factory=list)
    #: The keys a mark's ``__series`` id is composed of, in the order it
    #: reads (outermost first, as ``resolve._series_key`` joins them): what
    #: ``render.base.mark_hover`` pairs the id's parts with to write
    #: ``trial=1; side=R``. Empty when the figure composes no series id.
    series_keys: list[str] = field(default_factory=list)
    sample_join: bool = False
    sample_join_reason: str = ""
    sample_offsets: dict[str, float] = field(default_factory=dict)
    #: The shown key colouring the overlay (``roles.overlay_color``), None
    #: when a point takes its mark's colour; and that key's levels in
    #: declared order across the WHOLE figure â the same rule as
    #: ``color_order``, so subject 03 is the same colour in every panel
    #: (``render.base.sample_palette_for`` indexes it, never a panel's own
    #: enumeration).
    sample_color: str | None = None
    sample_color_order: list[Any] = field(default_factory=list)
    #: Compare to reference as applied to this figure
    #: (``compare.comparison_meta``: plan in words, paired or not and why, the
    #: units dropped), or None when no comparison applies. Shipped as
    #: ``layout.meta.comparison``; the panel never derives it.
    comparison: dict | None = None
    #: How every level and name READS in this figure (``aliases.DisplayText``:
    #: the plot's aliases over the project's). Renderers draw text through
    #: this and never stringify a level themselves; every identity above
    #: (keys, orders, offsets) stays raw. Empty reads everything raw.
    text: DisplayText = field(default_factory=DisplayText)
    #: The colour pins of this figure (``colors.MarkColors``: the plot's over
    #: the project's), told which factor paints the marks and which the
    #: overlay. ``render.base.palette_for`` / ``sample_palette_for`` read it
    #: before the palette; empty pins nothing.
    colors: MarkColors = field(default_factory=MarkColors)
    #: ``{factor: {level text: #rrggbb}}`` for axis lines coloured by a
    #: factor of their own (``Layer.colour_by``), decided once in ``reduce``
    #: (``reference.reference_colours``). ``render.base.reference_color`` and
    #: ``reference_legend`` are the readers.
    reference_colors: dict[str, dict[str, str]] = field(default_factory=dict)
    #: What the GUI's Labels section offers for this figure (``aliases.labelable``):
    #: the measure and every factor drawn as text, each with its alias key,
    #: name and levels as ``{raw, text, origin}``. Shipped as
    #: ``layout.meta.labelable``; the panel never derives the list.
    labelable: list[dict] = field(default_factory=list)
    #: The reduction steps this figure's rows went through, in order
    #: (``reduction.ReductionPlan``). Codegen prints the same steps; the
    #: renderers ignore it. Not serialised.
    reduction: ReductionPlan = field(default_factory=ReductionPlan, repr=False)
    #: Other figures of the fan-out that carry difference bars and may draw a
    #: y range this figure shares, attached by ``reduce`` so the renderer can
    #: raise this figure to the top THEIR bars need (``diffbars.sibling_floors``,
    #: plan D7). Only figures a bar names are built; a sibling's own list is
    #: empty, so nothing recurses. Not serialised.
    difference_siblings: list["ResolvedPlot"] = field(
        default_factory=list, repr=False, compare=False
    )
    #: The AUTO text sizes this plot is drawn at (``autosize.AutoTextSize``),
    #: set by ``autosize.settle`` (spec ``text.base`` None). None when the size
    #: is fixed or not settled yet. Renderers read it through
    #: ``textsize.sizes_for``; ``layout.meta.text_sizes.auto`` reports it.
    auto_text: Any = field(default=None, repr=False, compare=False)
    #: A ``PlotKind.CUSTOM`` figure's draw (``custom.CustomDraw``): the user's
    #: ``plot_`` function, ready to be called per panel or for the whole
    #: figure. None for every built-in kind. ``kind`` above is then the
    #: LAYOUT's kind (``custom.layout_kind``), which places the panels, ticks
    #: and legend; the renderer calls the function instead of drawing that
    #: kind's marks. Not serialised.
    custom: Any = field(default=None, repr=False, compare=False)
    #: A datetime y measure (``temporal.TemporalAxis``): the y values are
    #: wall-clock ms since 1970 in its mode, and every renderer draws them as
    #: dates (plotly ``type: "date"``; matplotlib
    #: ``temporal.apply_mpl_date_axis``; codegen the same source). None for a
    #: numeric axis. Set by ``reduce._attach_temporal``.
    temporal: Any = None
    #: The same for the X axis (``temporal.TemporalAxis``): a datetime x
    #: measure, or a histogram of a datetime measure (its values are binned
    #: along x). None for a numeric or categorical x.
    temporal_x: Any = None
    #: A text measure drawn as its categories (`categorical`, VALUE mode): the
    #: y values are positions 0..n-1 and these are the category each one is,
    #: in order. Every renderer labels the y ticks with them; None for a
    #: numeric y. Set by `reduce._attach_categories`.
    y_categories: list[str] | None = None
    #: HISTOGRAM only: the figure's bin edges (``bins.BinEdges``), decided
    #: once per figure from every panel's values so the panels compare, and
    #: restated by the generated code (``bins.EDGES_SOURCE``).
    bins: Any = None
    #: KDE only: the figure's x range, exactly the curves' extent over every
    #: panel (`kde.x_range`), so the panels share one axis.
    kde_range: tuple[float, float] | None = None
    #: The rug's darkest shade per colour level (``{level: count}``, the most
    #: values in 1/``bins.RUG_SLOTS`` of the axis): the GUI's scale note.
    rug_scale: dict = field(default_factory=dict)
    #: What the figure leaves out (``omissions.OmissionReport``): the "Not
    #: plotted" button, its popup and the optional footnote read this.
    omissions: Any = None

    def layout_key(self) -> str | None:
        """A digest of everything a layout of this figure reads, or None when
        one cannot be taken (then nothing is cached: the old behaviour).

        The ONE owner of "same layout". ``autosize.settle`` (the chosen text
        size) and ``render.mpl.layout_decisions`` (the export's decisions)
        key their caches on it, so the two cannot disagree about when a
        figure is the same.

        Why content, not ``id()``: a GUI request rebuilds the figure from the
        plan cache every time, so an ``id()`` key never matched across
        requests, and an identical request ran the whole auto-size search
        again (scistack-debug.log 2026-11-03: 22 s after a plan-cache HIT).

        Why a digest of EVERY field rather than a list of the fields thought
        to move text: a hand-picked list is a second owner of "what a layout
        reads" and goes stale when a field is added. A digest of everything
        can only miss too often (a colour change re-lays out), never hit
        wrongly.

        Left out, each for a stated reason:
        ``auto_text``: a layout reads only its ``reference`` (added back);
        ``reduction``: renderers never read it;
        ``custom``: the user's function is not called by an auto-size trial
        (``custom.measuring``), and ``layout_decisions`` never caches a
        custom kind;
        ``difference_siblings``: enter through their own keys.
        """
        try:
            siblings = []
            for sibling in self.difference_siblings:
                key = sibling.layout_key()
                if key is None:
                    return None
                siblings.append(key)
            state = [
                (f.name, getattr(self, f.name))
                for f in fields(self)
                if f.name not in _LAYOUT_KEY_SKIPPED
            ]
            state.append(("auto_reference", getattr(self.auto_text, "reference", None)))
            state.append(("difference_siblings", siblings))
            blob = pickle.dumps(state, protocol=pickle.HIGHEST_PROTOCOL)
        except Exception as exc:  # noqa: BLE001 — reported, and only disables caching
            reason = f"{type(exc).__name__}: {exc}"
            if reason not in _LAYOUT_KEY_FAILURES:
                _LAYOUT_KEY_FAILURES.add(reason)
                # WARN once per reason: silently never caching IS the slow bug.
                Log.warn(
                    "layout key: cannot digest %s figure (%s); its layouts are "
                    "not cached and every request lays it out again",
                    self.kind,
                    reason,
                    layer="scistackplot",
                )
            return None
        return hashlib.blake2b(blob, digest_size=16).hexdigest()

    @property
    def figure_label(self) -> str:
        """Human-readable identifier for this figure within the fan-out."""
        if not self.figure_key:
            return self.labels.title or ""
        return ", ".join(f"{k}={v}" for k, v in self.figure_key.items())

    @property
    def row_count(self) -> int:
        return sum(len(p.frame) for p in self.panels)

    def to_dict(self) -> dict:
        """JSON-serializable form â used by the GUI transport and by tests."""
        # Lazily: render.base imports this module. The panel's drawn y title
        # comes from the renderers' own rule, so the GUI shows what is drawn.
        from .panels import override_for, unmatched
        from ..render.base import panel_y_title, shows_y_labels

        return {
            "kind": str(self.kind),
            "figure_key": {k: _jsonable(v) for k, v in self.figure_key.items()},
            "figure_label": self.figure_label,
            "encoding": {
                "x": self.encoding.x,
                "y": self.encoding.y,
                "color": self.encoding.color,
                "y_low": self.encoding.y_low,
                "y_high": self.encoding.y_high,
                "series": self.encoding.series,
                "dash": self.encoding.dash,
                "z": self.encoding.z,
            },
            "labels": {
                "x": self.labels.x,
                "y": self.labels.y,
                "color": self.labels.color,
                "dash": self.labels.dash,
                "sample": self.labels.sample,
                "title": self.labels.title,
            },
            "grid": {
                "rows": self.grid_rows,
                "cols": self.grid_cols,
                "row_labels": list(self.row_labels),
                "col_labels": list(self.col_labels),
                "layout_notes": list(self.layout_notes),
            },
            "x_order": [_jsonable(v) for v in (self.x_order or [])] or None,
            "missing_x": list(self.missing_x),
            "x_groups": [
                {
                    "label": group.label,
                    "depth": group.depth,
                    "start": group.start,
                    "end": group.end,
                }
                for group in (self.x_plan.groups if self.x_plan else [])
            ],
            "color_order": [_jsonable(v) for v in (self.color_order or [])] or None,
            "y_limits": list(self.y_limits) if self.y_limits else None,
            "y_scope": list(self.y_scope),
            "panel_factors": list(self.panel_factors),
            # Per-panel overrides that match no panel of THIS figure: kept in
            # the spec, inert (the GUI lists them as "not in this figure").
            "unmatched_overrides": [
                override.to_dict()
                for override in unmatched(self.spec, [panel.key for panel in self.panels])
            ],
            "downsampled_from": self.downsampled_from,
            "fanout_notes": list(self.fanout_notes),
            "data_warnings": list(self.data_warnings),
            "series_offsets": dict(self.series_offsets),
            "dash_styles": dict(self.dash_styles),
            "shade_styles": dict(self.shade_styles),
            "temporal_x": self.temporal_x.to_dict() if self.temporal_x is not None else None,
            "y_categories": list(self.y_categories) if self.y_categories is not None else None,
            "bins": self.bins.to_dict() if self.bins is not None else None,
            "rug": {"scale": dict(self.rug_scale)} if self.rug_scale else None,
            "omissions": self.omissions.to_dict() if self.omissions is not None else None,
            "sample": {
                "shown": list(self.sample_shown),
                "join": self.sample_join,
                "join_reason": self.sample_join_reason,
                "offsets": dict(self.sample_offsets),
                "color": self.sample_color,
                "color_order": [_jsonable(v) for v in self.sample_color_order],
            },
            "panels": [
                {
                    "key": {k: _jsonable(v) for k, v in panel.key.items()},
                    "title": panel.title,
                    # The TEXT the renderers draw; `title` above is the identity
                    # (facet layout rules and logs match it raw).
                    "display_title": self.text.panel_title(panel.key),
                    # The title actually drawn: the facet text, an override's
                    # text, or "" when hidden (StyleOptions.y_titles /
                    # PanelOverride.y_label_hidden).
                    "y_title": panel_y_title(
                        self,
                        panel,
                        leftmost=shows_y_labels(self, panel.grid_row, panel.grid_col),
                    ),
                    # The matched per-panel override, or None.
                    "override": _override_dict(override_for(self.spec, panel.key)),
                    "grid_row": panel.grid_row,
                    "grid_col": panel.grid_col,
                    # Per panel, because the figure-level value is absent
                    # exactly when the panels differ â which is the case the
                    # interactive view most needs to draw correctly.
                    "y_limits": list(panel.y_limits) if panel.y_limits else None,
                    "rows": _frame_records(panel.frame),
                    "sample": (
                        _frame_records(panel.sample) if panel.sample is not None else None
                    ),
                    "fits": [fit.to_dict() for fit in panel.fits],
                    "references": [mark.to_dict() for mark in panel.references],
                }
                for panel in self.panels
            ],
        }


def _override_dict(override) -> dict | None:
    return override.to_dict() if override is not None else None


def _frame_records(frame: pd.DataFrame) -> list[dict]:
    return [
        {key: _jsonable(value) for key, value in record.items()}
        for record in frame.to_dict(orient="records")
    ]


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool)):
        return value
    if isinstance(value, (int, float)):
        return value
    # numpy scalars and arrays, pandas NA, Timestamps, ...
    if hasattr(value, "tolist"):
        return value.tolist()
    if pd.isna(value):
        return None
    return str(value)
