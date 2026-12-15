"""A layered ``PlotSpec`` compiled to the ONE table the pipeline reduces.

The public spec is a list of layers with no "plot's variable" (plan
``.claude/plan-plot-studio-data-pane-cleanup.md``). The reduce / render
pipeline below it reduces one long table with one kind, and that model still
holds: layers of one figure share a stack group (``slots.group_problem``), so
they stack into one table (``reduce.layers.build_layer_table``) with

* the value of every layer's ``value`` / ``y`` slot in ONE column,
  :data:`Y_MEASURE`, and every ``x`` slot's in :data:`X_MEASURE`;
* a :data:`LAYER_FACTOR` column naming the layer each row belongs to.

:class:`CompiledSpec` is what the pipeline reads: the whole-plot settings,
plus the reduction settings of the LEAD layer (the first drawn one) under the
field names the pipeline has always read (``kind``, ``aggregate``,
``histogram`` …), plus what each layer draws with (:attr:`layer_kinds`,
:attr:`layer_styles`, layer colours as ``colors[LAYER_FACTOR]``).
:func:`compile_spec` is its ONLY producer; nothing constructs one by hand
outside tests, and it is never stored or sent: the stored and wire form is
always the layered ``PlotSpec``.

One table is reduced one way, so a plot's drawn layers fall into
**reduction groups** (:func:`reduction_groups`, 2026-12-10,
``.claude/plan-plot-per-layer-reduction.md``): the layers that stack and
reduce alike share one table. A plot of one group compiles exactly as it always
did. With two or more, :func:`compile_spec` compiles the LEAD group (the first
drawn layer's) as the spec every consumer reads, and carries one compiled spec
per other group in :attr:`CompiledSpec.overlays`; ``reduce.compose``
overlays their figures. A consumer not yet taught about overlays sees the lead
group only: never wrong-merged, just partial.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field, fields, is_dataclass, replace
from enum import Enum
from typing import Any

from scistacklog import Log

from ..reduce.compare import Comparison
from ..reduce.diffbars import Derived, DifferenceBar, StatMarks
from ..reduce.panels import PanelOverride
from . import partition
from . import slots as slot_rules
from .spec import (
    Aggregation,
    Alias,
    BarOptions,
    CategoricalOptions,
    CustomPlot,
    FacetOptions,
    FactorVariable,
    Filter,
    HistogramOptions,
    KdeOptions,
    Layer,
    LocationFilter,
    PlotKind,
    PlotSpec,
    RegressionOptions,
    Role,
    Slot,
    Statistic,
    StyleOptions,
    YAxis,
)

LAYER = "scistackplot"

#: The stacked table's value column: every layer's ``value`` or ``y`` slot.
#: Plain words, because Export code prints them (``y="y"``); a variable whose
#: own keys or columns already use one of these names is refused with a
#: reason (``reduce.layers``), never silently overwritten. Axis titles name
#: the variables (``variable_text``), not these.
Y_MEASURE = "y"
#: The stacked table's x column: every layer's ``x`` slot (x–y kinds only).
X_MEASURE = "x"
#: The factor naming the layer a row belongs to; its levels are the layer
#: names, in layer order. Takes a role like any factor (colour by default with
#: 2+ layers) and is what ``colors["Layer"]`` and panel sharing key on.
from .spec import LAYER_FACTOR  # noqa: E402  (owned by model.spec)


@dataclass(frozen=True)
class LayerFilter(Filter):
    """A filter on a plotted variable, as the stacked table reads it
    (2026-12-09): the same bounds and levels on the stack's ``y`` / ``x``,
    on the rows of the ``layers`` plotting ``variable`` there (None: every
    layer). It runs with the other filters, after a cell collapse, so a
    range on a 1-D variable bounds the collapsed value, as it always did.
    ``compile_spec`` is its one maker; ``reduction.ValueFilter.of`` reads
    ``layers``."""

    variable: str = ""
    layers: tuple[str, ...] | None = None


@dataclass(frozen=True)
class AxisLine:
    """An axis-line layer, as the reference code reads it: the scalar
    variable, its one variant, and the axis it crosses."""

    name: str
    variable: str
    axis: str = "x"
    variant: dict[str, str] = field(default_factory=dict)
    #: The factor its lines are coloured by and that factor's label
    #: (``slots.colour_by_of``), or None: the colour of the trace under it.
    colour_by: str | None = None
    colour_label: str | None = None
    #: Drawn as shaded regions (``Layer.span``, a ``spec.SPAN_MODES`` value)
    #: instead of lines.
    span: str | None = None
    #: The layer's own colour and opacity (``Layer.colour`` / ``alpha``),
    #: None when not set.
    colour: str | None = None
    alpha: float | None = None


@dataclass(frozen=True)
class CompiledStyle(StyleOptions):
    """The figure's style plus the LEAD layer's mark settings, under the
    names the renderers read. Per-layer values are :attr:`CompiledSpec.layer_styles`."""

    marker_size: float = 36.0
    sample_weight: float = 1.0
    line_weight: float = 1.0
    alpha: float = 0.85
    mark_color: str | None = None


@dataclass(frozen=True)
class LayerStyle:
    """What one layer draws with, read by the renderers per ``Layer`` level."""

    kind: PlotKind
    colour: str | None = None
    marker_size: float = 36.0
    line_weight: float = 1.0
    sample_weight: float = 1.0
    alpha: float = 0.85


@dataclass(frozen=True)
class CompiledSpec:
    """What the reduce / render pipeline reads (module docstring)."""

    #: Always ``[Y_MEASURE]`` for a spec with layers, ``[]`` for an empty one.
    measures: list[str]
    x_measure: str | None = None
    roles: dict[str, Role] = field(default_factory=dict)
    groups: list[str] = field(default_factory=list)
    color: str | None = None
    kind: PlotKind = PlotKind.POINT
    custom: CustomPlot | None = None
    hooks: bool = True
    aggregate: Aggregation = field(default_factory=Aggregation)
    cell_statistic: Statistic = Statistic.MEAN
    index_column: str | None = None
    show_sample: list[str] = field(default_factory=list)
    join_sample: bool | None = None
    sample_color: str | None = None
    sample_in_legend: bool = True
    show_missing_levels: bool = False
    time_zone: str = "local"
    histogram: HistogramOptions = field(default_factory=HistogramOptions)
    regression: RegressionOptions = field(default_factory=RegressionOptions)
    kde: KdeOptions = field(default_factory=KdeOptions)
    categorical: CategoricalOptions = field(default_factory=CategoricalOptions)
    bar: BarOptions = field(default_factory=BarOptions)
    facet: FacetOptions = field(default_factory=FacetOptions)
    y_axis: YAxis = field(default_factory=YAxis)
    style: CompiledStyle = field(default_factory=CompiledStyle)
    aliases: dict[str, Alias] = field(default_factory=dict)
    colors: dict[str, dict[str, str]] = field(default_factory=dict)
    panel_overrides: list[PanelOverride] = field(default_factory=list)
    difference_bars: list[DifferenceBar] = field(default_factory=list)
    stat_marks: StatMarks = field(default_factory=StatMarks)
    derived: Derived | None = None
    comparison: Comparison | None = None
    filters: list[Filter] = field(default_factory=list)
    location_filter: LocationFilter = field(default_factory=LocationFilter)
    factor_variables: list[FactorVariable] = field(default_factory=list)
    #: The axis-line layers (``reduce.reference``).
    references: list[AxisLine] = field(default_factory=list)
    figure_level: str | None = None
    #: The plot's default "one mark per" (``PlotSpec.mark_level``). Each
    #: layer's ``level`` already holds it here (``levels.inherit``).
    mark_level: str | None = None
    #: The plot's own key order (``PlotSpec.key_order``); already applied to
    #: the stacked table this spec is read with.
    key_order: list[str] = field(default_factory=list)
    #: The figure keys as a stored set (``PlotSpec.figure_by``), or None.
    #: Already lowered into ``figure_level`` / ``key_order`` above; carried
    #: so a reader can tell "chosen key by key" from a level.
    figure_by: "list[str] | None" = None
    #: Pairs of keys that must agree (``PlotSpec.key_matches``).
    key_matches: list[tuple[str, ...]] = field(default_factory=list)
    summary: bool = False
    shade: str = "mono"
    #: The lead layer's level (``Layer.level``; ``model.levels``).
    level: str | None = None
    #: The lead layer's Group by (``Layer.group_by``), or None when its level
    #: says it. ``levels.settle`` turns it into :attr:`level` where the table
    #: is known, so everything below reads the level alone.
    group_by: list[str] | None = None
    #: The lead layer's Colour by as stored (``Layer.colour_by``). Read
    #: :attr:`color` instead: it is this, resolved (``partition.colour_of``).
    colour_by: object | None = None
    #: On an overlay group: the first shown layer's Group by, for
    #: :attr:`lead_level` (settled the same way).
    lead_group_by: list[str] | None = None
    #: The table's COLUMN factor(s) (``ColName``) this group's Group by
    #: names, on a table whose column names were read as keys: the columns
    #: then split the marks instead of being averaged within each
    #: (``levels._with_group_level`` writes it, ``roles.figure_level_roles``
    #: reads it). Empty: the columns are averaged, as when no key is ticked.
    split_fields: tuple[str, ...] = ()
    #: On an overlay group: the level of the plot's FIRST shown layer, whose
    #: marks share one set of axes. A key that layer puts in panels is a
    #: panel for every layer (``levels.inside_roles``).
    lead_level: str | None = None
    # ---- the layers this was compiled from ---------------------------------
    #: The plot's name (display only).
    name: str | None = None
    #: The source layers, in order (axis lines included).
    layers: list[Layer] = field(default_factory=list)
    #: ``{layer name: LayerStyle}`` for every DRAWN layer, in layer order.
    layer_styles: dict[str, LayerStyle] = field(default_factory=dict)
    #: The original public spec (for codegen, saving and the GUI echo). It
    #: still holds the HIDDEN layers; :attr:`layers` never does.
    source: PlotSpec | None = None
    #: The names of the plot's hidden layers (``Layer.visible`` False), in
    #: order: left out of everything above, named by the rail and by the
    #: exported code's comment.
    hidden: list[str] = field(default_factory=list)
    # ---- a plot of several reduction groups (reduce.compose) ---------------
    #: The other reduction groups, compiled, in order (the lead group is this
    #: spec). Empty for a plot of one group, which is every plot that could
    #: be drawn before 2026-12-10.
    overlays: list["CompiledSpec"] = field(default_factory=list)
    #: Whether this group is one of several: then its ``Layer`` factor
    #: colours its marks even with one level (so every layer of the figure is
    #: told apart, ``roles.complete_assignment``) and its panels are named
    #: over :attr:`all_layers`.
    composed: bool = False
    #: Whether this is one of the OTHER reduction groups (an entry of the
    #: lead's :attr:`overlays`): only such a group may fan out at its own
    #: level when that is coarser than the figure's (``levels.figure_cut``).
    overlay: bool = False
    #: Every layer of the whole plot when :attr:`composed`, else empty: what
    #: panel assignment reads, so a layer of one group can share the panel of
    #: a layer of another (``reduce.panel_assignment.with_panels``).
    all_layers: list[Layer] = field(default_factory=list)

    # ---- the accessors the pipeline has always used ------------------------

    @property
    def is_empty(self) -> bool:
        return not self.measures

    @property
    def y_measure(self) -> str:
        if not self.measures:
            raise IndexError(
                "This plot has no layers, so there is nothing on y. Check "
                "spec.is_empty first."
            )
        return self.measures[0]

    @property
    def value_text(self) -> str:
        """What the value column is called in prose (messages, captions,
        generated comments): its variables, raw (``variable_text``), never
        the stack's ``y``. Aliased display names are ``display_text``'s."""
        if self.source is not None:
            text = variable_text(self.source, "y")
            if text:
                return text
        return self.y_measure or ""

    def display_name(self) -> str:
        """The plot's name as shown (``PlotSpec.display_name``, its owner)."""
        return self.source.display_name() if self.source is not None else (self.name or "")

    def plotted_variables(self) -> list[str]:
        """Every variable a SHOWN layer's slot names
        (``PlotSpec.plotted_variables`` of the plot without its hidden
        layers)."""
        return shown_spec(self.source).plotted_variables() if self.source is not None else []

    @property
    def layer_kinds(self) -> dict[str, PlotKind]:
        """``{layer name: kind}`` for every drawn layer: the mark each draws."""
        return {name: style.kind for name, style in self.layer_styles.items()}

    @property
    def layers_draw_differently(self) -> bool:
        """Whether the drawn layers differ in mark or mark settings (kind,
        marker size, line and sample weight, opacity): then each layer's rows
        are drawn on their own (``render.base.layer_subsets``). Colour is not
        part of it: a layer's colour is its ``Layer`` level's colour."""
        looks = {
            (style.kind, style.marker_size, style.line_weight, style.sample_weight, style.alpha)
            for style in self.layer_styles.values()
        }
        return len(looks) > 1

    def for_layer(self, name: str) -> "CompiledSpec":
        """This spec with ``name``'s kind and mark settings as the figure's,
        for drawing that layer's rows; itself for an unknown name."""
        style = self.layer_styles.get(name)
        if style is None:
            return self
        return replace(
            self,
            kind=style.kind,
            style=replace(
                self.style,
                marker_size=style.marker_size,
                line_weight=style.line_weight,
                sample_weight=style.sample_weight,
                alpha=style.alpha,
            ),
        )

    @property
    def drawn_layer_names(self) -> list[str]:
        return list(self.layer_styles)

    @property
    def joined_factor_variables(self) -> list[FactorVariable]:
        """Groupings joined on schema keys for EVERY layer: those that are a
        column of no plotted variable (a column of one is carried on that
        variable's rows, ``FactorVariable.is_own_column``)."""
        plotted = self.plotted_variables()
        return [
            group
            for group in self.factor_variables
            if not any(group.is_own_column(variable) for variable in plotted)
        ]

    def ordered_groups(
        self,
        roles: dict[str, Role] | None = None,
        depths: dict[str, int] | None = None,
    ) -> list[str]:
        """The grouping layers, innermost first (``PlotSpec.ordered_groups``)."""
        return PlotSpec.ordered_groups(self, roles, depths)  # type: ignore[arg-type]

    def factors_with_role(self, role: Role) -> list[str]:
        return [name for name, r in self.roles.items() if r == role]

    def first_with_role(self, role: Role) -> str | None:
        found = self.factors_with_role(role)
        return found[0] if found else None

    @property
    def iterate_factors(self) -> list[str]:
        return self.factors_with_role(Role.ITERATE)

    @property
    def collapse_factors(self) -> list[str]:
        return self.factors_with_role(Role.COLLAPSE)

    def with_roles(self, **roles: Role) -> "CompiledSpec":
        merged = dict(self.roles)
        merged.update(roles)
        return replace(self, roles=merged)

    def to_dict(self) -> dict:
        """A JSON-able dict of every field: the plan cache's key and the
        logs' view. Never stored or sent (the layered ``PlotSpec`` is)."""
        raw = {f.name: _jsonable(getattr(self, f.name)) for f in fields(self) if f.name != "source"}
        return raw


def _jsonable(value: Any) -> Any:
    if isinstance(value, Enum):
        return str(value)
    if hasattr(value, "to_dict") and not isinstance(value, type):
        return value.to_dict()
    if is_dataclass(value) and not isinstance(value, type):
        return _jsonable(asdict(value))
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items() if v is not None}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return value


# ---------------------------------------------------------------------------
# Compiling
# ---------------------------------------------------------------------------


def lead_layer(spec: PlotSpec) -> Layer | None:
    """The layer whose reduction settings the table follows: the first drawn
    layer (axis lines never lead)."""
    drawn = slot_rules.drawn_layers(spec.layers)
    return drawn[0] if drawn else None


def lead_variable(spec: PlotSpec) -> str:
    """The variable the lead layer draws (its value / y slot): what a
    one-variable caller names the plot by (a file stem, a canvas instance, an
    agnostic endpoint's sample input, the statistics' default DV). ``""`` for
    an empty plot."""
    lead = lead_layer(spec)
    slot = slot_of(lead, "y") if lead is not None else None
    return slot.variable if slot is not None else ""


def slot_for(spec: "PlotSpec | CompiledSpec", variable: str) -> Slot:
    """The slot ``spec`` draws ``variable`` with (its one variant), the lead
    layer's first, or a default slot (latest) when no slot names it: a canvas
    ``plot_`` node's input wired by an edge, or a statistics DV the figure
    does not draw. For a path that keeps each variable on its own table
    (``reduce.variants.narrowed_table``) rather than stacking layers."""
    spec = spec.source if isinstance(spec, CompiledSpec) and spec.source is not None else spec
    lead = lead_layer(spec)
    layers = [lead, *(l for l in spec.layers if l is not lead)] if lead is not None else list(spec.layers)
    for layer in layers:
        for slot in layer.slots.values():
            if slot.variable == variable:
                return slot
    return Slot(variable)


#: Layer fields that decide how one stacked table is reduced: layers that
#: differ in any of them are reduced apart (:func:`reduction_groups`).
REDUCTION_FIELDS: tuple[str, ...] = (
    "cell_statistic",
    "index_column",
    "aggregate",
    "show_sample",
    "join_sample",
    "sample_color",
    "sample_in_legend",
    "comparison",
    "histogram",
    "regression",
    "kde",
    "categorical",
    "bar",
    "custom",
    # Individual/Summary and the shade (on the layer since 2026-12-10): the
    # lead's apply until each layer is reduced on its own (plan Stage 3).
    "summary",
    "shade",
    # "Call once per": layers at different levels average different keys, or
    # fan out differently (model.levels), so they are reduced apart.
    "level",
    # "Group by": the set of keys that split the marks (model.partition).
    # Layers split differently are nested differently, so reduced apart.
    "group_by",
    # "Colour by": layers painted by different keys are split by different
    # keys (a colour key always splits the marks), so reduced apart.
    "colour_by",
)


def reduction_groups(spec: PlotSpec) -> list[list[Layer]]:
    """The drawn layers, partitioned into the groups that are reduced
    together: the ONE rule (module docstring). A layer joins the first group
    whose first layer it stacks with (same stack group, ``slots.stack_group``)
    AND reduces alike (equal :data:`REDUCTION_FIELDS`); otherwise it starts a
    group of its own. Groups keep layer order, and so do the layers in each.

    Stacking is kept wherever it can be, because it is a feature as well as a
    limit: two box layers on one categorical axis dodge side by side, and a
    comparison can be "Filtered relative to Raw", only in one table."""
    from . import levels as layer_levels

    spec = layer_levels.inherit(spec)
    groups: list[list[Layer]] = []
    for layer in slot_rules.drawn_layers(spec.layers):
        for group in groups:
            first = group[0]
            if slot_rules.stack_group(layer.kind) == slot_rules.stack_group(first.kind) and all(
                getattr(layer, name) == getattr(first, name) for name in REDUCTION_FIELDS
            ):
                group.append(layer)
                break
        else:
            groups.append([layer])
    return groups


def shown_spec(spec: PlotSpec) -> PlotSpec:
    """``spec`` without its hidden layers (``slots.shown_layers``): the plot
    the pipeline draws. The same object when nothing is hidden.

    A shown layer whose panel anchor is hidden takes the anchor's own
    placement (followed through a chain of hidden layers): sharing the panel
    of a layer that is not drawn must not become a refused "no layer called
    …" (``panel_assignment.panel_conflicts``)."""
    hidden = {layer.name: layer for layer in slot_rules.hidden_layers(spec.layers)}
    if not hidden:
        return spec
    shown = []
    for layer in slot_rules.shown_layers(spec.layers):
        panel, seen = layer.panel, set()
        while panel in hidden and panel not in seen:
            seen.add(panel)
            anchor = hidden[panel]
            # The hidden anchor had a panel of its own: this layer keeps one.
            panel = layer.name if anchor.panel == anchor.name else anchor.panel
        if panel in hidden:
            panel = None
        shown.append(layer if panel == layer.panel else replace(layer, panel=panel))
    return replace(spec, layers=shown)


def _first_drawn_any(layers) -> Layer | None:
    """The first non-axis-line layer, hidden or not (for the log only)."""
    return next((layer for layer in layers if not slot_rules.is_axis_line(layer)), None)


def group_spec(spec: PlotSpec, groups: list[list[Layer]], index: int) -> PlotSpec:
    """``spec`` narrowed to reduction group ``index``'s layers: the
    figure-wide settings unchanged. The axis lines go with the lead group
    (index 0), whose table they are joined onto, as they always were."""
    names = {layer.name for layer in groups[index]}
    layers = [
        layer
        for layer in spec.layers
        if layer.name in names or (index == 0 and slot_rules.is_axis_line(layer))
    ]
    return replace(spec, layers=layers)


def _stacked_filters(spec: PlotSpec, plotted) -> list[Filter]:
    """``spec.filters`` as the stacked table reads them: a filter on a
    plotted variable becomes one :class:`LayerFilter` per stacked column it
    is on; every other filter is kept as is."""
    drawn = slot_rules.drawn_layers(spec.layers)
    out: list[Filter] = []
    for flt in spec.filters:
        if flt.column not in plotted:
            out.append(flt)
            continue
        for role, column in (("y", Y_MEASURE), ("x", X_MEASURE)):
            on = [
                layer.name
                for layer in drawn
                if (slot := slot_of(layer, role)) is not None and slot.variable == flt.column
            ]
            if not on:
                continue
            out.append(
                LayerFilter(
                    column=column,
                    include=flt.include,
                    exclude=flt.exclude,
                    minimum=flt.minimum,
                    maximum=flt.maximum,
                    variable=flt.column,
                    layers=None if len(on) == len(drawn) else tuple(on),
                )
            )
        Log.debug("[compile] filter on plotted %r -> %s", flt.column, out[-1:], layer=LAYER)
    # A layer's own filters (``Layer.where``): the same step, on that
    # layer's rows only. A layer alone in the plot has every row.
    for layer in drawn:
        for flt in layer.where:
            out.append(
                LayerFilter(
                    column=flt.column, include=flt.include, exclude=flt.exclude,
                    minimum=flt.minimum, maximum=flt.maximum, layers=(layer.name,),
                )
            )
            Log.debug("[compile] layer %s: its own filter on %r -> %s", layer.name, flt.column, out[-1], layer=LAYER)
    return out


def compile_spec(spec: PlotSpec | CompiledSpec) -> CompiledSpec:
    """The :class:`CompiledSpec` the pipeline reduces for ``spec``.

    Idempotent: a compiled spec is returned as is, so a function called from
    both the public boundary and inside the pipeline can compile its argument
    without caring which it got."""
    if isinstance(spec, CompiledSpec):
        return spec
    # Hidden layers leave here, once: everything compiled below is the plot
    # without them. Only ``source`` (saving, the rail's rows) keeps them.
    from . import levels as layer_levels

    # Every layer's level made explicit (its own, else the plot's
    # ``mark_level``), once: everything compiled reads ``Layer.level`` only.
    original, spec = spec, layer_levels.inherit(shown_spec(spec))
    hidden = [layer.name for layer in slot_rules.hidden_layers(original.layers)]
    if hidden:
        lead_before, lead_after = _first_drawn_any(original.layers), lead_layer(spec)
        Log.info(
            "[layers] %d shown, %d hidden: %s; lead=%s%s",
            len(spec.layers),
            len(hidden),
            hidden,
            lead_after.name if lead_after else None,
            f" (the first layer {lead_before.name!r} is hidden)"
            if lead_before is not None and (lead_after is None or lead_before.name != lead_after.name)
            else "",
            layer=LAYER,
        )
    groups = reduction_groups(spec)
    if len(groups) > 1:
        parts = [
            replace(
                _compile_one(group_spec(spec, groups, index), whole=spec),
                source=original,
                hidden=hidden,
                overlay=index > 0,
            )
            for index in range(len(groups))
        ]
        parts = [
            parts[0],
            *(
                replace(part, lead_level=parts[0].level, lead_group_by=parts[0].group_by)
                for part in parts[1:]
            ),
        ]
        Log.debug(
            "[compose] %d reduction group(s): %s",
            len(groups),
            [[layer.name for layer in group] for group in groups],
            layer=LAYER,
        )
        return replace(parts[0], overlays=parts[1:])
    return replace(_compile_one(spec), source=original, hidden=hidden)


def _compile_one(spec: PlotSpec, whole: PlotSpec | None = None) -> CompiledSpec:
    """:func:`compile_spec` for ONE reduction group. ``whole`` is the plot
    the group belongs to when there are several (it becomes the ``source``,
    so saving, codegen and the GUI echo always see the whole plot)."""
    lead = lead_layer(spec)
    drawn = slot_rules.drawn_layers(spec.layers)
    from ..reduce.layers import plotted_variables

    plotted = plotted_variables(spec)
    axis_lines = [
        AxisLine(
            name=layer.name,
            variable=layer.slots[slot_rules.VALUE_SLOT].variable,
            axis=layer.axis,
            variant=dict(layer.slots[slot_rules.VALUE_SLOT].variant),
            colour_by=(slot_rules.colour_by_of(layer) or (None, None))[0],
            colour_label=(slot_rules.colour_by_of(layer) or (None, None))[1],
            span=layer.span,
            colour=layer.colour or None,
            alpha=layer.alpha,
        )
        for layer in spec.layers
        if slot_rules.is_axis_line(layer) and slot_rules.VALUE_SLOT in layer.slots
    ]
    colors = {thing: dict(levels) for thing, levels in spec.colors.items()}
    layer_colours = {layer.name: layer.colour for layer in drawn if layer.colour is not None}
    if (len(drawn) > 1 or whole is not None) and layer_colours:
        # A layer's own colour is its level's colour in the Layer factor: the
        # same lookup every factor's colours go through (colors.mark_colors).
        colors[LAYER_FACTOR] = {**colors.get(LAYER_FACTOR, {}), **layer_colours}
    style = CompiledStyle(
        **{f.name: getattr(spec.style, f.name) for f in fields(StyleOptions)},
        **(
            dict(
                marker_size=lead.marker_size,
                sample_weight=lead.sample_weight,
                line_weight=lead.line_weight,
                alpha=lead.alpha,
                # One layer: its colour is THE marks' colour.
                mark_color=lead.colour if len(drawn) == 1 else None,
            )
            if lead is not None
            else {}
        ),
    )
    lead_values = {name: getattr(lead, name) for name in REDUCTION_FIELDS} if lead else {}
    if lead is not None:
        # A panel key always splits the marks (partition.split_set, the owner).
        lead_values["group_by"] = partition.split_set(lead.group_by, spec.roles)
    compiled = CompiledSpec(
        measures=[Y_MEASURE] if lead is not None else [],
        x_measure=X_MEASURE if lead is not None and lead.kind in slot_rules.XY_KINDS else None,
        roles=dict(spec.roles),
        groups=list(spec.groups),
        # The group's own Colour by, else the figure's (the one owner).
        color=partition.colour_of(spec, lead),
        kind=lead.kind if lead is not None else PlotKind.POINT,
        hooks=spec.hooks,
        show_missing_levels=spec.show_missing_levels,
        time_zone=spec.time_zone,
        facet=spec.facet,
        y_axis=spec.y_axis,
        style=style,
        aliases=dict(spec.aliases),
        colors=colors,
        panel_overrides=list(spec.panel_overrides),
        difference_bars=list(spec.difference_bars),
        stat_marks=spec.stat_marks,
        derived=spec.derived,
        # A filter on a plotted variable reads the stack's y / x of the
        # layers plotting it (the stacked table has no column of its name).
        filters=_stacked_filters(spec, plotted),
        location_filter=spec.location_filter,
        factor_variables=list(spec.factor_variables),
        references=axis_lines,
        figure_level=spec.figure_level,
        mark_level=spec.mark_level,
        key_order=list(spec.key_order),
        figure_by=None if spec.figure_by is None else list(spec.figure_by),
        key_matches=list(spec.key_matches),
        name=spec.name,
        layers=list(spec.layers),
        layer_styles={
            layer.name: LayerStyle(
                kind=layer.kind,
                colour=layer.colour,
                marker_size=layer.marker_size,
                line_weight=layer.line_weight,
                sample_weight=layer.sample_weight,
                alpha=layer.alpha,
            )
            for layer in drawn
        },
        source=whole if whole is not None else spec,
        composed=whole is not None,
        all_layers=list(whole.layers) if whole is not None else [],
        **lead_values,
    )
    Log.debug(
        "[layers] compiled %d layer(s) (%d drawn, %d axis line(s)); lead=%s kind=%s",
        len(spec.layers),
        len(drawn),
        len(axis_lines),
        lead.name if lead else None,
        compiled.kind,
        layer=LAYER,
    )
    return compiled


def stacked_variables(spec: PlotSpec, slot_role: str) -> list[str]:
    """The variables in the drawn layers' ``slot_role`` slots (``"y"``: each
    layer's value — ``slot_of`` — ``"x"``: x slots), each once, in layer
    order: what a stacked column holds."""
    names: list[str] = []
    for layer in slot_rules.drawn_layers(spec.layers):
        slot = slot_of(layer, slot_role)
        if slot is not None and slot.variable and slot.variable not in names:
            names.append(slot.variable)
    return names


def variable_text(spec: PlotSpec, slot_role: str) -> str:
    """What a stacked column reads as, raw: :func:`stacked_variables` joined
    by " / ". Its displayed name (aliases applied) is ``text.aliases.
    display_text``'s."""
    return " / ".join(stacked_variables(spec, slot_role))


def export_names(spec: PlotSpec) -> dict[str, str]:
    """What a saved file calls the stacked columns: :data:`Y_MEASURE` /
    :data:`X_MEASURE` by the ONE variable every layer plots there
    (``{"y": "StepLength"}``), so a one-variable export reads as it did
    before layers and a consumer finds its variable by name (scistackstats'
    rows, ``sample_curves``). A column several variables share keeps its
    stack name, told apart by ``Layer``. The one owner of export headers'
    variable names (``export.plot_data._written``)."""
    names: dict[str, str] = {}
    for column, role in ((Y_MEASURE, "y"), (X_MEASURE, "x")):
        text = variable_text(spec, role)
        if text and " / " not in text and text not in (Y_MEASURE, X_MEASURE, LAYER_FACTOR):
            names[column] = text
    return names


def slot_of(layer: Layer, role: str) -> Slot | None:
    """``layer``'s slot in a stacked column: ``"y"`` is its ``value`` or ``y``
    slot, ``"x"`` its ``x`` slot."""
    if role == "x":
        return layer.slots.get(slot_rules.X_SLOT)
    found = layer.slots.get(slot_rules.Y_SLOT) or layer.slots.get(slot_rules.VALUE_SLOT)
    if found is None and layer.kind is PlotKind.CUSTOM and layer.slots:
        # A custom layer's slots are its function's data parameters. Its
        # stacked rows (the shared controls' factors and roles) are its FIRST
        # input's, the layout input `export.custom.prepare` derives the
        # panels from; the function itself gets every slot's own table.
        found = next(iter(layer.slots.values()))
    return found


__all__ = [
    "AxisLine",
    "export_names",
    "stacked_variables",
    "CompiledSpec",
    "CompiledStyle",
    "LAYER_FACTOR",
    "LayerStyle",
    "REDUCTION_FIELDS",
    "X_MEASURE",
    "Y_MEASURE",
    "compile_spec",
    "lead_layer",
    "reduction_groups",
    "slot_of",
    "variable_text",
]

_ = json  # imported for callers' convenience in logs
