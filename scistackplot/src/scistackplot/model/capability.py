"""
Which plot kinds are available, and which one to pick by default.

This is the single rule behind two of the requirements that look separate:
"different data types get different default plots", and "collapsing a factor
unlocks the summative plot types". Both fall out of one observation — a
distribution needs a SAMPLE, and a sample exists only when some factor is
collapsed: the outermost collapsed key's levels, after every inner collapse,
are what a box, a violin or an error band is drawn over
(docs/claude/grouping-and-collapse.md).

The GUI must render only what ``available_plots`` returns. Plot policy lives
here, not in TypeScript (CLAUDE.md NOTE 3).
"""

from __future__ import annotations
from . import partition
from .boundary import takes_compiled

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Sequence

from scistacklog import Log

from ..reduce.categorical import (
    CATEGORICAL_KINDS,
    categorical_mode,
    categorical_problem,
    free_text_reason,
    mode_for_kind,
)
from ..reduce.compare import comparison_summary
from .roles import (
    layer_cap_reason,
    collapse_order,
    complete_assignment,
    grouping_layers,
    has_sample,
    overlay_granularity,
    overlay_color,
    overlay_join,
    overlay_steps,
    overlay_unavailable,
    overlay_is_rug,
    kind_requirement,
    XY_NEEDS_X,
    SAMPLE_NEEDING_KINDS,
    continuous_kind_problem,
    role_for_new_grouping,
    roles_for_kind,
    sample_key,
)
from .role_labels import role_label_for
from .shape import Shape
from .spec import (
    BAR_KINDS,
    BUILTIN_KINDS,
    MAX_X_LAYERS,
    SCALAR_KINDS,
    CategoricalStat,
    PlotKind,
    PlotSpec,
    Role,
)
from .table import CODE_FACTOR_PREFIX, RUN_FACTOR_PREFIX, LongTable
from ..reduce.temporal import BAR_REASON, time_zone_summary

if TYPE_CHECKING:
    from ..export.custom import CustomSignature

#: Kinds that summarize several rows per x position into one mark.
DISTRIBUTION_KINDS = (PlotKind.BOX, PlotKind.VIOLIN, *BAR_KINDS, PlotKind.BAND)

#: Kinds that cannot be drawn without a sample — ``roles.SAMPLE_NEEDING_KINDS``,
#: read by ``roles.kind_requirement``, the one statement of what each kind
#: needs. BAR is deliberately NOT here: a bar of single values (no error bar)
#: is a legitimate figure, and the opening state of a scalar measure.
SAMPLE_KINDS = SAMPLE_NEEDING_KINDS

#: The order the Factors dropdown lists roles in: the same verb at decreasing
#: granularity — figure, panel — then the one option that removes levels
#: instead of placing them. GROUP is absent on purpose: a factor is moved into
#: the Grouping section, not assigned "group" from a dropdown (see
#: ``factors_menu``).
ROLE_ORDER: tuple[Role, ...] = (
    Role.ITERATE,
    Role.FACET,
    Role.COLLAPSE,
)

_ROLE_HINTS: dict[Role, str] = {
    Role.GROUP: "One mark per level — set in the Grouping section",
    Role.FACET: "One subplot per level — arrange them under Layout",
    Role.ITERATE: "One whole figure per level",
    Role.COLLAPSE: "Averaged away. The LAST collapsed key (outermost) is the "
    "sample: its levels are what error bars, boxes and bands are drawn over",
}

#: Only the entries that differ from the defaults need listing. A user looking
#: at 1-D data is looking at traces, so the collapse is described as one.
_ROLE_HINTS_BY_SHAPE: dict[Shape, dict[Role, str]] = {
    Shape.SERIES_1D: {
        Role.COLLAPSE: "Traces averaged together sample by sample. The LAST "
        "collapsed key (outermost) is the sample the error band is drawn over",
    },
}

#: What the Grouping section's list MEANS for each kind, in the words the
#: figure shows. The list is the user's (innermost first); the reading is the
#: kind's (``roles.grouping_layers``); this is the reading, said out loud.
_GROUPING_HINTS: dict[PlotKind, str] = {
    PlotKind.BAR: "One bar per combination — first entry innermost",
    PlotKind.HBAR: "One bar per combination, top to bottom — first entry innermost",
    PlotKind.BOX: "One box per combination — first entry innermost",
    PlotKind.VIOLIN: "One violin per combination — first entry innermost",
    PlotKind.STRIP: "One point per combination — first entry innermost",
    PlotKind.POINT: "One point per combination — first entry innermost",
    PlotKind.SCATTER: "One series of points per combination",
    PlotKind.CONNECTED: "One joined series per combination",
    PlotKind.SPAGHETTI: "First entry = the lines (one per level); the rest are "
    "the x positions each line joins across",
    PlotKind.LINE: "One line per combination",
    PlotKind.BAND: "One band per combination",
    PlotKind.HEATMAP: "A heatmap cannot be grouped — separate panels or figures",
    PlotKind.HISTOGRAM: "One histogram per level, in its own colour — one layer at most",
    PlotKind.KDE: "One density curve per level, in its own colour — one layer at most",
    PlotKind.REGRESSION: "One point set per combination; one fitted line per colour",
}


def role_label(role: Role, shape: Shape) -> str:
    """What to call this role in Plot Studio (owner: :mod:`.role_labels`)."""
    return role_label_for(role, "figure")


def role_hint(role: Role, shape: Shape) -> str:
    """The one-line explanation under the label."""
    return _ROLE_HINTS_BY_SHAPE.get(shape, {}).get(role) or _ROLE_HINTS[role]


def grouping_hint(kind: PlotKind, shape: Shape, has_x_measure: bool = False) -> str:
    """What the grouping list means for this kind, for the section header."""
    if shape is Shape.MATRIX_2D:
        return _GROUPING_HINTS[PlotKind.HEATMAP]
    if kind in (PlotKind.HISTOGRAM, PlotKind.KDE, PlotKind.REGRESSION):
        return _GROUPING_HINTS[kind]
    if has_x_measure and kind is not PlotKind.LINE:
        return "One point set per combination (x comes from the x measure)"
    if shape is Shape.SERIES_1D and kind in (PlotKind.LINE, PlotKind.BAND):
        return _GROUPING_HINTS[kind]
    return _GROUPING_HINTS.get(kind, "One mark per combination — first entry innermost")


def _validation_error(spec: PlotSpec, table: LongTable) -> str | None:
    """``validate``'s complaint about this spec, or None if it has none."""
    from .roles import RoleError, validate

    try:
        validate(spec, table)
    except RoleError as exc:
        return str(exc)
    return None


def _candidate(spec: PlotSpec, factor: str, role: Role) -> PlotSpec:
    """``spec`` with ``factor`` moved to ``role`` — and the colour dropped if
    the factor was the coloured layer and is leaving the grouping, so the
    candidate is judged on the role and not on a colour that no longer names
    a layer."""
    color = spec.color
    if role is not Role.GROUP and color == factor:
        color = None
    return replace(spec, roles={**spec.roles, factor: role}, color=color)


@takes_compiled
def role_options(
    spec: PlotSpec,
    table: LongTable,
    factor: str,
    *,
    roles: "tuple[Role, ...] | None" = None,
) -> list[dict]:
    """Every role for one factor: its label, whether it is legal, and why not.

    **Derived by asking** :func:`~scistackplot.model.roles.validate`, one candidate
    spec per role, rather than by restating its rules. That is the whole design:
    the panel used to offer every role unconditionally while ``validate``
    refused several of them, so a user could pick an option and be told it was
    impossible. Any rule expressed here in parallel would be a second copy free
    to drift from the one that actually decides. Asking cannot drift, and a
    new rule in ``validate`` reaches the panel for free.

    Cheap enough to do per factor: ``validate`` compares names, shapes and
    roles and never touches the frame.

    A spec that is ALREADY invalid for an unrelated reason (the panel shows
    that as its own error) must not make every role look forbidden, so a role
    counts as unavailable only when it fails for a reason the spec does not
    already have.

    ``roles`` limits which to report; the default is all of them in
    :data:`ROLE_ORDER`.
    """
    shape = table.shape_of(spec.y_measure)
    base_error = _validation_error(spec, table)

    options = []
    for role in roles if roles is not None else ROLE_ORDER:
        error = _validation_error(_candidate(spec, factor, role), table)
        blocked = error is not None and error != base_error
        options.append(
            {
                "role": str(role),
                "label": role_label(role, shape),
                "hint": role_hint(role, shape),
                "available": not blocked,
                # validate's own message, which always names the one-line fix.
                "reason": error if blocked else None,
            }
        )
    return options


def available_plots(
    shape: Shape,
    roles: dict[str, Role],
    *,
    has_x_measure: bool = False,
    collapsible: bool = False,
    n_groups: int = 0,
    temporal: bool = False,
) -> list[PlotKind]:
    """Plot kinds that can be rendered for this shape and role assignment.

    ``collapsible`` says a 1-D measure may be reduced to one value per record
    first (:mod:`scistackplot.reduce.cell`), which makes the scalar kinds selectable
    for it — picking one IS the request to collapse the cells.

    ``shape`` must then be the **raw** shape, not the effective one. Computing
    this from a table whose measure has already been cell-collapsed would drop
    LINE and BAND the moment a violin was selected, leaving no way back to a
    line.

    ``n_groups`` is how many grouping layers the spec has — spaghetti needs
    two (the lines, and the positions they join across).

    ``temporal``: the measure is a datetime (``MeasureInfo.temporal``). It
    follows the scalar rules, except that it offers no bar (a bar from zero is
    a bar from 1970; user, 2026-10-22).
    """
    if shape is Shape.MATRIX_2D:
        return [PlotKind.HEATMAP]

    if has_x_measure:
        # x comes from a variable (an x–y layer): its points, joined in x
        # order, or a fit (`slots.STACK_GROUPS[XY]`).
        return [PlotKind.SCATTER, PlotKind.CONNECTED, PlotKind.REGRESSION]

    def scalar_kinds() -> list[PlotKind]:
        # The x–y types last: one value per location can also be plotted
        # against another variable (picking one adds an x slot to fill;
        # `layer_summary` marks them `needs_x`).
        return [
            kind
            for kind in (
                PlotKind.POINT,
                PlotKind.STRIP,
                PlotKind.BAR,
                PlotKind.HBAR,
                PlotKind.SPAGHETTI,
                PlotKind.BOX,
                PlotKind.VIOLIN,
                PlotKind.HISTOGRAM,
                PlotKind.KDE,
                PlotKind.SCATTER,
                PlotKind.CONNECTED,
                PlotKind.REGRESSION,
            )
            if kind_requirement(kind, Shape.SCALAR, roles, n_groups) is None
            and not (temporal and kind in BAR_KINDS)
        ]

    if shape is Shape.SERIES_1D:
        kinds = [PlotKind.LINE]
        if kind_requirement(PlotKind.BAND, shape, roles, n_groups) is None:
            kinds.append(PlotKind.BAND)
        # The union, not a switch: the 1-D kinds draw the samples and the
        # scalar ones draw a summary of them, and both are legitimate views of
        # the same variable at the same time.
        if collapsible:
            kinds.extend(scalar_kinds())
        return kinds

    if shape is Shape.SCALAR:
        # The grid heatmap (two grouping layers, one cell per pair) only for a
        # measure that IS scalar: a 1-D measure's heatmap would have to say
        # whether it collapses its cells, and `cell.cell_collapses` does not.
        grid = kind_requirement(PlotKind.HEATMAP, shape, roles, n_groups) is None
        return [*scalar_kinds(), *([PlotKind.HEATMAP] if grid else [])]

    if shape is Shape.CATEGORICAL:
        # A text measure (`categorical`): counts and %s as bars or a heatmap,
        # or its categories as positions on a strip or a spaghetti. Whether a
        # % has its sample is `categorical.categorical_problem`'s, judged
        # per tile in `capabilities`.
        return [
            kind
            for kind in CATEGORICAL_KINDS
            if kind_requirement(kind, Shape.SCALAR, roles, n_groups) is None
        ]

    return []


def default_plot(
    shape: Shape,
    roles: dict[str, Role],
    *,
    has_x_measure: bool = False,
    n_groups: int = 0,
) -> PlotKind | None:
    """
    The kind to select when a table is first opened.

    scalar → one point per tick, or box once there is a sample to distribute;
    x–y (an x slot) → scatter;
    1-D → one line per observation, or a mean line with a shaded error region
    once there is a sample; 2-D → heatmap.
    A text measure → its count per category, as a bar (user, 2026-11-01).
    """
    kinds = available_plots(shape, roles, has_x_measure=has_x_measure, n_groups=n_groups)
    if not kinds:
        return None

    sample = has_sample(roles)
    if has_x_measure:
        return PlotKind.SCATTER
    if shape is Shape.SERIES_1D:
        return PlotKind.BAND if sample else PlotKind.LINE
    if shape is Shape.SCALAR:
        return PlotKind.BOX if sample else PlotKind.POINT
    return kinds[0]


def why_unavailable(
    kind: PlotKind,
    shape: Shape,
    roles: dict[str, Role],
    *,
    collapsible: bool = False,
    n_groups: int = 0,
    temporal: bool = False,
    has_x_measure: bool = False,
) -> str | None:
    """
    Explain a kind's absence, for GUI tooltips on disabled options.

    Returns None when the kind IS available. ``collapsible``, ``n_groups``
    and ``has_x_measure`` carry the same meaning as in
    :func:`available_plots` and must be passed the same way, or a kind the
    panel offers would come with a reason it is refused.
    """
    if kind in available_plots(
        shape,
        roles,
        has_x_measure=has_x_measure,
        collapsible=collapsible,
        n_groups=n_groups,
        temporal=temporal,
    ):
        return None
    if has_x_measure:
        return (
            "An x–y layer draws as scatter, connected scatter or regression; "
            "another type drops its x."
        )
    if temporal and kind in BAR_KINDS:
        return BAR_REASON
    if shape is Shape.MATRIX_2D:
        return "2-D measures render as a heatmap."
    if shape is Shape.CATEGORICAL and kind not in CATEGORICAL_KINDS:
        return (
            "A text measure is drawn as a count or % (bar, horizontal bar, "
            "heatmap) or as its categories (strip, spaghetti)."
        )
    # Shape mismatches first: a scalar band is refused for being a band on a
    # scalar, not for lacking a sample it could never use.
    if kind is PlotKind.BAND and shape is not Shape.SERIES_1D:
        return "Error bands apply to 1-D measures."
    if kind is PlotKind.LINE and shape is Shape.SCALAR:
        return (
            "A line draws a 1-D variable over its index; to join one value "
            "against another, pick Connected scatter."
        )
    requirement = kind_requirement(kind, shape, roles, n_groups)
    if requirement is not None:
        return requirement
    return f"Not available for a {shape} measure."


@takes_compiled
def capabilities(
    spec: PlotSpec,
    table: LongTable,
    *,
    plot_types: "Sequence[CustomSignature]" = (),
    schema_keys: "Sequence[str] | None" = None,
) -> dict:
    """
    The full JSON-serializable capability report for the GUI.

    ``schema_keys`` are the DATASET's schema keys, outermost first, for the
    "One figure per" list (``figure_levels``): a key the plotted data is not
    recorded at is offered greyed, with the reason. Omitted, the table's own
    are used (nothing can then be greyed).

    ``plot_types`` are the user's plot types (`custom.inspect_function` of
    each discovered panel-level `plot_` function). They join the kind list
    after the built-ins, judged by `custom.plot_type_problem`, so the grid
    renders built-in and user types from one list.

    One call gives the panel everything it needs to render its controls:
    which kinds are selectable, why the others are not, and what the default
    would be for the current role assignment.
    """
    if spec.is_empty:
        return empty_capabilities(spec, schema_keys=schema_keys)

    from ..reduce.cell import apply_cell_collapse, cell_collapses
    from ..reduce.categorical import apply_categorical
    from ..export.plot_data import data_export_options
    from ..reduce.panel_assignment import with_panels
    from .roles import drop_unknown_roles

    # The kinds and roles reported must be the ones the figure will actually be
    # built with, so the derived table (each layer's panel, level groups) is
    # what they are computed against — exactly as ``resolve`` does, unknown
    # roles dropped included, or the panel would offer a role selector for a
    # factor the render is about to reject. ``table`` is the stacked table
    # (``source.layer_table``).
    derived = with_panels(getattr(spec, "all_layers", None) or spec.layers, spec.figure_level, table)
    spec = drop_unknown_roles(spec, derived)

    # TWO tables, deliberately. ``derived`` still holds the measure as the data
    # holds it; ``collapsed`` holds it as the figure draws it. Everything about
    # the CURRENT figure — roles, factors, grouping, the reported shape — is
    # computed from ``collapsed``, and only the KIND LIST is computed from the
    # raw shape. Computing the kind list from ``collapsed`` would drop LINE and
    # BAND as soon as a violin was selected, stranding the user on the scalar
    # kinds with no way back (docs/claude/measure-shape-and-collapse.md).
    collapsed = apply_cell_collapse(spec, derived)
    # A text measure is rewritten into numbers the same way resolve rewrites
    # it (`categorical`), so the factors, roles and summaries below describe
    # the figure — the `Level` factor included. `kind_spec` keeps the spec as
    # the user holds it for the per-kind loop, which re-asks the rewrite per
    # tile (a strip has no `Level`; its tile must still be able to offer one).
    kind_spec = spec
    spec, collapsed = apply_categorical(spec, collapsed)
    assignment = complete_assignment(spec, collapsed)
    roles = assignment.roles
    raw_shape = derived.shape_of(spec.y_measure)
    shape = collapsed.shape_of(spec.y_measure)
    categorical = raw_shape is Shape.CATEGORICAL and spec.x_measure is None
    collapsing = cell_collapses(spec, derived)
    collapsible = raw_shape is Shape.SERIES_1D and spec.x_measure is None
    has_x_measure = spec.x_measure is not None
    temporal = (
        spec.y_measure in derived.measure_names and derived.measure(spec.y_measure).temporal
    )

    # Each kind is judged against THE ASSIGNMENT IT WOULD BE APPLIED WITH,
    # which is its own suggestion when it has one and the current one
    # otherwise.
    #
    # Without this the re-roll is unreachable from the state it was written for.
    # A 1-D measure opens with every key iterated, so there is no sample, so
    # box/violin are refused — and the user cannot click the kind whose
    # selection would have supplied the sample. Judging a kind by the
    # assignment it brings with it closes that loop: clicking Violin both
    # collapses a factor and draws the distribution, in one click.
    entries = []
    # Judged on the VALUE's own shape (no x): each layer picks among these,
    # and an x–y type adds an x slot while another type drops it
    # (`layer_summary`: `needs_x` / `drops_x`). The stack-group rule then
    # limits the layers after the lead.
    for kind in BUILTIN_KINDS if not categorical else ():
        suggested = roles_for_kind(spec, derived, kind)
        kind_roles = suggested.roles if suggested else roles
        kind_groups = suggested.groups if suggested else assignment.groups
        if suggested is not None and suggested.figure_level is not None:
            # A level move stores no roles: judge the kind on what the new
            # level derives (Stage 5), or Violin is refused for "no sample"
            # from the very state whose click would supply one.
            moved = complete_assignment(replace(suggested.apply(spec), kind=kind), derived)
            kind_roles, kind_groups = moved.roles, moved.groups
        allowed_here = available_plots(
            raw_shape,
            kind_roles,
            has_x_measure=False,
            collapsible=collapsible,
            n_groups=len(kind_groups),
            temporal=temporal,
        )
        reason = why_unavailable(
            kind,
            raw_shape,
            kind_roles,
            collapsible=collapsible,
            n_groups=len(kind_groups),
            temporal=temporal,
            has_x_measure=False,
        )
        if reason is None:
            # The layer cap, judged as THIS kind reads the grouping and at the
            # shape it draws (a scalar kind cell-collapses a 1-D measure, so
            # its layers are ticks). Same rule as `validate`, so the panel
            # never offers a kind the renderer then refuses.
            candidate = (suggested.apply(spec) if suggested else spec)
            drawn_shape = (
                Shape.SCALAR if collapsible and kind in SCALAR_KINDS else raw_shape
            )
            reason = layer_cap_reason(
                candidate, collapsed, kind_roles, kind, shape=drawn_shape
            )
        entries.append(
            {
                "kind": str(kind),
                "available": kind in allowed_here and reason is None,
                "reason": reason,
                # Whether picking this kind collapses the measure's CELLS, so
                # the panel can say so on the option rather than only after
                # the click.
                "collapses": collapsible and kind in SCALAR_KINDS,
                # The assignment this kind would open with, when selecting it
                # should re-default it (``roles_for_kind``). Carried on the
                # option so the GUI applies it SYNCHRONOUSLY with the click: an
                # RPC would race the panel's resolve queue and could land after
                # the user had set a role, overwriting the one decision the
                # rule promises never to touch.
                "assignment": None if suggested is None else suggested.to_dict(),
            }
        )
    if categorical:
        entries = categorical_kind_entries(kind_spec, derived, roles, assignment.groups)
    # Derived from the entries rather than computed a second time: two lists
    # that could disagree about one kind is the bug, not the saving.
    allowed = list(
        dict.fromkeys(PlotKind(entry["kind"]) for entry in entries if entry["available"])
    )
    # After `allowed`: that list names built-in kinds, and a user type is
    # told apart by its `function`, not its kind.
    if plot_types:
        from ..export.custom import plot_type_entries

        entries = [*entries, *plot_type_entries(list(plot_types), raw_shape, roles)]
    _add_slot_names(entries, plot_types)

    marks = [plan.to_dict() for plan in mark_plan(spec, collapsed, roles=roles, raw_shape=raw_shape)]
    # The other reduction groups (reduce.compose) say what THEY draw, each
    # from its own table and roles; one failing is logged, never fatal.
    for group, group_table in zip(spec.overlays, table.overlays):
        if group_table is None:
            continue
        try:
            marks += [plan.to_dict() for plan in mark_plan(group, group_table)]
        except Exception as exc:  # noqa: BLE001 - a description, never the figure
            Log.warn("[compose] marks of %s not described: %s", group.drawn_layer_names, exc, layer="scistackplot")
    panels = panel_report(spec, table)
    from ..reduce.reference import reference_problem

    references = [
        {"name": ref.name, "variable": ref.variable, "axis": ref.axis,
         "problem": reference_problem(spec, table, ref)}
        for ref in spec.references
    ]

    layers = layer_summary(spec, table, entries, roles)
    from .board import board_report

    return {
        # The key board: every key's row, and what each move would draw and
        # write (`model.board`, the one owner).
        "board": board_report(kind_spec, table, layers),
        # What the FIGURE is — scalar while a cell collapse is in effect. The
        # panel keys its scalar-only controls (the measure range filter) off
        # this, and they apply to the collapsed value, which is the only thing
        # they could mean.
        "shape": str(shape),
        # One line per layer saying how it draws (`mark_plan`); empty without
        # a plot level. The GUI shows `text` verbatim.
        "marks": marks,
        # Under a plot level: each layer's panel and, for a layer refused the
        # panel it asked for, why (reduce.panel_assignment).
        "panels": panels,
        # Axis-line layers, each with why it is not drawn, or None.
        "references": references,
        # What the DATA is. The two differ only during a cell collapse, and the
        # badge shows both so a figure never silently claims to be drawing
        # samples.
        "raw_shape": str(raw_shape),
        "cell_collapse": {
            # Whether this variable can be cell-collapsed at all — i.e. whether
            # the statistic dropdown has anything to control.
            "applies": collapsible,
            "active": collapsing,
            "statistic": str(spec.cell_statistic),
        },
        # The collapse chain as the figure will run it, and its sample — so
        # the panel can say "error bars: SD across subject" next to the
        # statistic controls instead of leaving the user to work it out.
        "collapse": {
            "order": collapse_order(roles, collapsed),
            "sample": sample_key(roles, collapsed),
            "pooled": spec.aggregate.pooled,
        },
        "has_sample": has_sample(roles),
        # "Show sample": what the checkboxes can offer (the collapsed keys, in
        # chain order, deepest first), what is ticked and what the ticks
        # imply, the sentence saying what one point is, and the join
        # decision with its reason — all decided in `roles`, so the panel
        # displays and never re-derives.
        "sample_overlay": sample_overlay_summary(spec, roles, collapsed, shape),
        # Difference bars: whether this kind and shape can carry them at all,
        # and why not (`diffbars.unavailable`). Whether the FIGURE has two
        # ticks to join is in `layout.meta`, from the drawn figure.
        "difference_bars": _difference_bars_summary(spec, shape, temporal),
        # Compare to reference: whether the figure can carry one and why not,
        # the layers + levels it may name, the default, and the current one's
        # state (`compare.comparison_summary`, the one owner).
        "comparison": comparison_summary(spec, roles, collapsed, assignment.groups, shape),
        # "Save data": whether the plot's long table can be written, why not,
        # and the depth picker's choices with the header each would write —
        # the same answer `export.plot_data` validates against.
        "data_export": data_export_options(spec, roles, collapsed, shape).to_dict(),
        # "Export code" and "Add to pipeline": always, for a plot with layers.
        "code_export": {"available": True, "reason": None},
        "default": str(
            default_plot(
                raw_shape if categorical else shape,
                roles,
                has_x_measure=has_x_measure,
                n_groups=len(assignment.groups),
            )
            or ""
        ),
        "available": [str(k) for k in allowed],
        "kinds": entries,
        "roles": {name: str(role) for name, role in roles.items()},
        "factors": factor_summary(spec, collapsed),
        # What each key is CALLED where it reads differently from its name
        # (a joined column: `Variable.column`). The rail shows a key through
        # this one map (`keyLabel` in layers.ts) and never builds the text.
        "key_labels": key_labels(table),
        "grouping": grouping_summary(spec, collapsed),
        # One entry per layer: its slots and what each resolved to, whether
        # it is drawn and why not, and the plot types it may switch to
        # (`layer_summary`, the one owner).
        "layers": layers,
        # Figure > "One panel per": every key inside the figure and whether
        # it is a panel each (`panel_key_report`, the one list the rail shows).
        "panel_keys": panel_key_report(spec, table, roles),
        "add_layer": add_layer_kinds(spec),
        **level_lists(spec, table, schema_keys),
        # The Time zone control: whether a datetime is in play, the mode, and
        # the zones the data holds (temporal.time_zone_summary).
        "time_zone": time_zone_summary(spec, derived),
        # The Histogram / Regression sections: whether they apply to this
        # kind, and the problem with the settings, if any (roles.
        # continuous_kind_problem — the message validate refuses with).
        "histogram": histogram_summary(spec, derived),
        "regression": regression_summary(spec, derived),
        "kde": kde_summary(spec, derived),
        # The Categories section (a text measure): its mode, its categories
        # for the "one category" picker, and why it cannot be drawn at all.
        "categorical": categorical_summary(kind_spec, derived),
        # Bar options: stacking, and what stacking turns off.
        "bar": bar_summary(spec),
        # Whether the figure has a numeric x from a variable (x–y layers), and
        # whether it is a datetime. Which variables a slot may take is the
        # source's question (`slot_candidates`), not this table's.
        "x_measure": {
            # The variable(s) on x, never the stack's own `x` column.
            "current": " / ".join(_stacked_variables(spec, "x")) or None,
            "temporal": bool(
                spec.x_measure is not None
                and spec.x_measure in derived.measure_names
                and derived.measure(spec.x_measure).temporal
            ),
        },
    }


@dataclass(frozen=True)
class MarkPlan:
    """How one layer draws under a plot level (``PlotSpec.figure_level``):
    the mark rule of docs/claude/plot-studio-vs-ggplot2.md, stated so the GUI
    shows it verbatim instead of re-deriving it (one owner)."""

    variable: str
    kind: str
    color: str | None
    shade: str | None
    panels: tuple[str, ...]
    averaged: tuple[str, ...]
    summary: bool
    reference: bool
    text: str

    def to_dict(self) -> dict:
        return {
            "variable": self.variable,
            "kind": self.kind,
            "color": self.color,
            "shade": self.shade,
            "panels": list(self.panels),
            "averaged": list(self.averaged),
            "summary": self.summary,
            "reference": self.reference,
            "text": self.text,
        }


@takes_compiled
def panel_report(spec: PlotSpec, table: LongTable) -> dict:
    """``{"labels": {layer: panel}, "conflicts": {layer: reason}}`` for the
    layers of a plot-level figure; both empty otherwise."""
    from ..reduce.panel_assignment import panel_conflicts, panel_labels
    from .slots import drawn_layers

    # The WHOLE plot's layers: a plot of several reduction groups is
    # compiled as its lead group, whose `layers` are only that group's
    # (found 2026-12-10: a bar on top of a line went unreported).
    layers = getattr(spec, "all_layers", None) or spec.layers
    if spec.figure_level is None or len(drawn_layers(layers)) < 2:
        return {"labels": {}, "conflicts": {}}
    return {
        "labels": panel_labels(layers, table),
        "conflicts": panel_conflicts(layers, table),
    }


@takes_compiled
def mark_plan(
    spec: PlotSpec,
    table: LongTable,
    *,
    roles: dict[str, Role] | None = None,
    raw_shape: Shape | None = None,
) -> list[MarkPlan]:
    """One :class:`MarkPlan` per drawn layer (``variable`` is the LAYER's
    name), or ``[]`` without a plot level.

    The kind is the one the layer draws (``CompiledSpec.layer_kinds``); the
    rule it follows
    is ``default_plot``"'s (1-D: a line per record, a band in Summary;
    scalars: per ``available_plots``). ``roles`` are the completed roles.
    """
    if spec.is_empty or spec.figure_level is None:
        return []
    from .roles import hierarchy_keys

    roles = roles if roles is not None else complete_assignment(spec, table).roles
    raw_shape = raw_shape or table.shape_of(spec.y_measure)
    # Colour is paint on a key that splits the marks; on any other it
    # paints nothing (`roles.colour_unpainted`).
    color = spec.color if roles.get(spec.color) is Role.GROUP else None
    inside = [k for k in hierarchy_keys(table) if roles.get(k) is not Role.ITERATE]
    # A dict's fields are panels too (figure_level_roles); named here so the
    # text says what the figure draws.
    fields = [f.name for f in table.factors if f.is_field]
    panels = tuple(k for k in [*inside, *fields] if roles.get(k) is Role.FACET)
    averaged = tuple(k for k in inside if roles.get(k) is Role.COLLAPSE)
    one_each = [k for k in inside if roles.get(k) is Role.GROUP and k != color]
    shade = one_each[-1] if one_each and raw_shape is Shape.SERIES_1D and not spec.summary else None
    numeric = raw_shape is Shape.SERIES_1D or spec.x_measure is not None

    # The text names each key as a person reads it (`LongTable.display_of`:
    # a joined column is `Variable.column`); the fields keep the raw names.
    called = table.display_of

    def listed(names) -> str:
        return ", ".join(called(name) for name in names)

    def text_for(kind: PlotKind) -> str:
        if numeric and spec.summary:
            what = f"{spec.aggregate.statistic} \u00b1 {spec.aggregate.error} over {listed(averaged) or 'nothing'}"
        elif numeric:
            what = f"one {kind} per {called(shade)}" if shade else f"one {kind}"
        else:
            what = f"{kind}"
            if averaged:
                what += f", averaged over {listed(averaged)}"
        parts = [what]
        if color:
            parts.append(f"coloured by {called(color)}")
        if shade and spec.shade == "gradient":
            parts.append(f"shaded by {called(shade)}")
        if panels:
            parts.append(f"panels by {listed(panels)}")
        return "; ".join(parts)

    plans = [
        MarkPlan(
            variable=name,
            kind=str(kind),
            color=color,
            shade=shade,
            panels=panels,
            averaged=averaged,
            summary=spec.summary,
            reference=False,
            text=text_for(kind),
        )
        for name, kind in (spec.layer_kinds or {spec.name or "": spec.kind}).items()
    ]
    Log.debug("[mark_plan] %s", [p.text for p in plans], layer="scistackplot")
    return plans


@takes_compiled
def empty_capabilities(spec: PlotSpec, *, schema_keys: "Sequence[str] | None" = None) -> dict:
    """The capability report of a figure with no data (``PlotSpec.empty``).

    The SAME keys as :func:`capabilities`, so the panel renders one shape
    either way. Every list is empty and every feature is unavailable with the
    reason "no data". ``empty`` is the one flag the panel keys its blank state
    off.
    """
    no_data = "Add a layer to plot."
    Log.info("[empty_spec] capabilities: no variable plotted", layer="scistackplot")
    return {
        "empty": True,
        "board": {"available": False, "reason": no_data, "keys": {}, "layers": {}, "moves": []},
        "marks": [],
        "panels": {"labels": {}, "conflicts": {}},
        "panel_keys": [],
        "references": [],
        "shape": "",
        "raw_shape": "",
        "cell_collapse": {
            "applies": False,
            "active": False,
            "statistic": str(spec.cell_statistic),
        },
        "collapse": {"order": [], "sample": None, "pooled": spec.aggregate.pooled},
        "has_sample": False,
        "sample_overlay": None,
        "difference_bars": {"available": False, "reason": no_data},
        "comparison": None,
        "data_export": {"available": False, "reason": no_data},
        "code_export": {"available": False, "reason": no_data},
        "default": "",
        "available": [],
        "kinds": [],
        "roles": {},
        "factors": [],
        "key_labels": {},
        "grouping": None,
        # The layers that are there but not drawn (hidden, or added and their
        # variable not chosen yet), so the rail shows their settings.
        "layers": _undrawn_layer_entries(spec),
        # Every type: the first layer goes on top of nothing (D1).
        "add_layer": add_layer_kinds(spec),
        **level_lists(spec, None, schema_keys),
        "time_zone": None,
        "histogram": None,
        "regression": None,
        "kde": None,
        "categorical": None,
        "bar": bar_summary(spec),
        "x_measure": {"current": spec.x_measure, "temporal": False},
    }


def key_labels(table: LongTable) -> dict[str, str]:
    """``{key: text}`` for every key of the plot (the first reduction
    group's table and each overlay's) that is called something other than
    its name: ``LongTable.key_labels``, the owner. The first table wins a
    name two groups share."""
    out: dict[str, str] = {}
    for part in (table, *table.overlays):
        if part is None:
            continue
        for name, text in part.key_labels.items():
            out.setdefault(name, text)
    if out:
        Log.debug("[key_names] the rail is told %s", out, layer="scistackplot")
    return out


def level_lists(spec: PlotSpec, table: "LongTable | None", schema_keys: "Sequence[str] | None") -> dict:
    """The level list of the Figure settings (``model.levels`` owns the
    rule): ``figure_levels`` for "One figure per", with the plot's key order
    and the Grouping order rows. What one mark is belongs to each layer
    (``layers[].group_by``). ``table`` is None for a plot that draws nothing
    yet: every level is possible."""
    from . import levels as layer_levels
    from .compiled import lead_variable
    from .roles import hierarchy_keys
    from .spec import WHOLE_DATASET

    source = spec.source if getattr(spec, "source", None) is not None else spec
    keys = hierarchy_keys(table) if table is not None else None
    dataset = list(schema_keys) if schema_keys is not None else list(keys or [])
    # In the plot's own key order, like the table the levels are read from.
    dataset = layer_levels.ordered_keys(dataset, getattr(source, "key_order", None))
    # The recorded variables joined in to group by are levels like any key
    # (plan-plot-grouping-variables-as-keys): each where the table nests it
    # (``reduce.layers.reorder_keys``), which is before the next key after it.
    variables = [name for name in (keys or []) if name not in dataset]
    for name in variables:
        after = next((k for k in keys[keys.index(name) + 1:] if k in dataset), None)
        dataset.insert(dataset.index(after) if after is not None else len(dataset), name)
    figure = layer_levels.figure_level_report(dataset, keys, lead_variable(source) or None)
    for entry in figure:
        entry["kind"] = "variable" if entry["level"] in variables else "key"
    # The rows of the rail's one "Grouping order" list: keys, grouping
    # variables and, when two or more layers share an axis, the layers
    # themselves (innermost unless the order says otherwise:
    # ``roles.complete_assignment``).
    rows = [{"name": name, "kind": "variable" if name in variables else "key"} for name in dataset]
    if table is not None and _layers_share_an_axis(table):
        from .compiled import LAYER_FACTOR

        order = list(getattr(source, "key_order", None) or [])
        at = len(rows)
        if LAYER_FACTOR in order:
            above = [name for name in order[: order.index(LAYER_FACTOR)] if name in dataset]
            at = (dataset.index(above[-1]) + 1) if above else 0
        rows.insert(at, {"name": LAYER_FACTOR, "kind": "layers"})
    return {"figure_levels": figure, "key_order": dataset, "nesting": rows}


def _layers_share_an_axis(table: "LongTable") -> bool:
    """Whether two or more layers are drawn together in ``table`` (one
    reduction group): their ``Layer`` factor has two or more levels."""
    from .compiled import LAYER_FACTOR

    return any(f.name == LAYER_FACTOR and len(f.levels) > 1 for f in table.factors)


def _undrawn_layer_entries(spec: PlotSpec) -> list[dict]:
    """:func:`layer_summary`'s entries for a plot that draws nothing: every
    layer is hidden or has no variable yet (``slots.shown_layers``). The same
    keys, with nothing loaded: no rows, no levels, and every built-in type
    offered (nothing is drawn underneath to refuse one)."""
    from .slots import is_axis_line, is_filled, style_settings

    source = spec.source if getattr(spec, "source", None) is not None else spec
    kinds = [
        {
            **{key: value for key, value in entry.items() if key != "style"},
            "summary": False, "level": None, "needs_x": False, "drops_x": False, "on_top": None,
        }
        for entry in add_layer_kinds(spec)
        # Under a figure level a line and its mean are one type (L2).
        if not (source.figure_level and entry["kind"] == PlotKind.BAND.value)
    ]
    out = []
    for layer in source.layers:
        filled = is_filled(layer)
        out.append(
            {
                "name": layer.name,
                "kind": str(layer.kind) if layer.kind is not None else None,
                "group": None,
                "axis_line": is_axis_line(layer),
                "visible": layer.visible,
                "filled": filled,
                "lead": False,
                "summary": layer.summary,
                "level": None,
                "group_by": None,
                "averages": [],
                "coarser_than_figure": None,
                "style": list(style_settings(layer.kind)),
                "slots": {
                    name: {
                        "variable": slot.variable, "variant": dict(slot.variant), "resolved": {}, "label": "",
                        "columns": list(slot.columns) if slot.columns else None,
                    }
                    for name, slot in layer.slots.items()
                },
                "drawn": False,
                "rows": 0,
                "notes": [] if filled else [NO_VARIABLE_YET],
                "follows": None,
                "kinds": kinds,
            }
        )
    if out:
        Log.info(
            "[empty_spec] %d layer(s) not drawn: %s",
            len(out),
            {e["name"]: "hidden" if e["filled"] else "no variable yet" for e in out},
            layer="scistackplot",
        )
    return out


#: The plot-type tiles a TEXT measure is offered, in grid order: each a kind
#: plus the stat it draws (``categorical.mode_for_kind``). Two bar types —
#: "Count" (the pooled records, no sample) and "Proportion" (the mean of
#: per-unit %s ± error, "Show sample" on) — are separate tiles (user,
#: 2026-11-01), as are the heatmap and spaghetti forms.
CATEGORICAL_TILES: tuple[tuple[PlotKind, CategoricalStat, str], ...] = (
    (PlotKind.BAR, CategoricalStat.COUNT, "Count bar"),
    (PlotKind.BAR, CategoricalStat.PROPORTION, "Proportion bar + error"),
    (PlotKind.HBAR, CategoricalStat.COUNT, "Horizontal count bar"),
    (PlotKind.HBAR, CategoricalStat.PROPORTION, "Horizontal proportion bar + error"),
    (PlotKind.HEATMAP, CategoricalStat.COUNT, "Count heatmap"),
    (PlotKind.HEATMAP, CategoricalStat.PROPORTION, "Proportion heatmap"),
    (PlotKind.STRIP, CategoricalStat.VALUE, "Strip of categories"),
    (PlotKind.SPAGHETTI, CategoricalStat.VALUE, "Spaghetti of categories"),
    (PlotKind.SPAGHETTI, CategoricalStat.PROPORTION, "Spaghetti of % per unit"),
)


@takes_compiled
def categorical_kind_entries(
    spec: PlotSpec,
    table: LongTable,
    roles: dict[str, Role],
    groups: list[str],
) -> list[dict]:
    """The kind grid for a text measure: one entry per :data:`CATEGORICAL_TILES`
    tile, then every other built-in kind, unavailable with its reason.

    Each tile is judged, like every kind, against the assignment it would
    open with (``roles.categorical_roles_for`` — only from an untouched
    default) and carries it, plus the ``categorical`` patch its click
    applies; ``selected`` says which tile the current spec IS, so the panel
    never re-derives the kind→stat rule. ``table`` is the raw derived table
    (before the text rewrite)."""
    from .roles import categorical_roles_for

    current = mode_for_kind(spec.kind, spec.categorical.stat)
    free_text = free_text_reason(table, spec.y_measure)
    entries: list[dict] = []
    for kind, stat, label in CATEGORICAL_TILES:
        candidate = replace(spec, kind=kind, categorical=replace(spec.categorical, stat=stat))
        suggested = categorical_roles_for(spec, table, kind, stat)
        if suggested is not None:
            candidate = suggested.apply(candidate)
        kind_roles = suggested.roles if suggested else roles
        kind_groups = suggested.groups if suggested else groups
        reason = free_text or why_unavailable(
            kind, Shape.CATEGORICAL, kind_roles, n_groups=len(kind_groups)
        ) or categorical_problem(candidate, table)
        entries.append(
            {
                "kind": str(kind),
                "id": f"{kind}:{stat}",
                "label": label,
                "available": reason is None,
                "reason": reason,
                "collapses": False,
                "assignment": None if suggested is None else suggested.to_dict(),
                "categorical": {"stat": str(stat)},
                "selected": spec.kind is kind and current is mode_for_kind(kind, stat),
            }
        )
    tiled = {kind for kind, _stat, _label in CATEGORICAL_TILES}
    for kind in BUILTIN_KINDS:
        if kind in tiled:
            continue
        entries.append(
            {
                "kind": str(kind),
                "available": False,
                "reason": why_unavailable(kind, Shape.CATEGORICAL, roles, n_groups=len(groups)),
                "collapses": False,
                "assignment": None,
            }
        )
    Log.debug(
        "categorical kinds for %r: %d of %d tile(s) available; current %s/%s",
        spec.value_text,
        sum(1 for e in entries if e["available"]),
        len(CATEGORICAL_TILES),
        spec.kind,
        current,
        layer="scistackplot",
    )
    return entries


@takes_compiled
def categorical_summary(spec: PlotSpec, table: LongTable) -> dict:
    """The Categories section: whether the measure is text, what it is drawn
    as, its categories (the "one category" picker) and why it cannot be
    drawn at all (free text). ``table`` is the raw derived table."""
    from ..reduce.categorical import is_categorical_measure

    applies = is_categorical_measure(table, spec.y_measure) and spec.x_measure is None
    if not applies:
        return {"applies": False}
    info = table.measure(spec.y_measure)
    mode = categorical_mode(spec, table)
    return {
        "applies": True,
        "mode": str(mode) if mode else None,
        "stat": str(spec.categorical.stat),
        "level": spec.categorical.level,
        # The one-category picker applies to a count or a %, not to positions.
        "level_applies": mode is not CategoricalStat.VALUE,
        "levels": [str(level) for level in info.levels],
        "problem": free_text_reason(table, spec.y_measure),
    }


@takes_compiled
def bar_summary(spec: PlotSpec) -> dict:
    """The bar options: whether they apply (a bar kind), whether the bars
    stack, and what stacking turns off — said once here, shown in the panel."""
    applies = spec.kind in BAR_KINDS
    return {
        "applies": applies,
        "stack": spec.bar.stack,
        "note": (
            "Stacked bars pile the colour levels on one tick; no error bars, "
            "no sample points."
            if applies and spec.bar.stack
            else None
        ),
    }


@takes_compiled
def histogram_summary(spec: PlotSpec, table: LongTable) -> dict:
    """The Histogram section's data model: whether it applies, whether the
    binned measure is a datetime (the width then takes a duration), the
    current settings and their problem (``bins.histogram_problem``)."""
    from ..reduce.bins import MAX_BINS

    temporal = spec.y_measure in table.measure_names and table.measure(spec.y_measure).temporal
    applies = spec.kind is PlotKind.HISTOGRAM
    return {
        "applies": applies,
        "temporal": bool(temporal),
        "settings": spec.histogram.to_dict(),
        "problem": continuous_kind_problem(spec, table) if applies else None,
        "max_bins": MAX_BINS,
    }


@takes_compiled
def kde_summary(spec: PlotSpec, table: LongTable) -> dict:
    """The Density curve section's data model: whether it applies, the
    current settings and their problem (``kde.kde_problem``)."""
    applies = spec.kind is PlotKind.KDE
    return {
        "applies": applies,
        "settings": spec.kde.to_dict(),
        "problem": continuous_kind_problem(spec, table) if applies else None,
    }


@takes_compiled
def regression_summary(spec: PlotSpec, table: LongTable) -> dict:
    """The Regression section's data model."""
    applies = spec.kind is PlotKind.REGRESSION
    temporal_x = (
        spec.x_measure is not None
        and spec.x_measure in table.measure_names
        and table.measure(spec.x_measure).temporal
    )
    return {
        "applies": applies,
        "temporal_x": bool(temporal_x),
        "settings": spec.regression.to_dict(),
        "problem": continuous_kind_problem(spec, table) if applies else None,
    }


def _difference_bars_summary(spec: PlotSpec, shape: Shape, temporal: bool = False) -> dict:
    from ..reduce.diffbars import STAT_LABELS, STAT_PAIRS, unavailable

    reason = unavailable(spec, shape, temporal=temporal)
    # The stat_marks vocabulary rides here, so Plot Studio holds none of its own.
    return {
        "available": reason is None,
        "reason": reason,
        "stat_pairs": list(STAT_PAIRS),
        "stat_labels": list(STAT_LABELS),
    }


@takes_compiled
def sample_overlay_summary(
    spec: PlotSpec, roles: dict[str, Role], table: LongTable, shape: Shape
) -> dict:
    """The "Show sample" section of the capability report.

    ``factors`` lists every collapsed key in collapse order (deepest first —
    the order the checkboxes read best in, raw data at the top), each with
    ``checked`` (named in ``spec.show_sample``) and ``shown`` (drawn as part
    of a point's identity, which a deeper tick implies for every shallower
    key). ``ignored`` are ticked names that are not collapsed right now.
    """
    reason = overlay_unavailable(spec, roles, shape, categorical_mode(spec, table))
    order = collapse_order(roles, table)
    steps = overlay_steps(spec, roles, table) if reason is None else None
    join = overlay_join(spec, roles, table, steps) if steps is not None else None
    layers = grouping_layers(spec, table, roles, shape=shape) if steps is not None else None
    shown = set(steps.shown) if steps is not None else set()
    color = overlay_color(spec, steps) if steps is not None else None
    return {
        "available": reason is None,
        "reason": reason,
        # "points" beside the marks, or a "rug" along x on a histogram / KDE
        # (`roles.overlay_is_rug`): the GUI hides Join and Colour points by.
        "form": "rug" if overlay_is_rug(spec) else "points",
        "factors": [
            {
                "name": name,
                "checked": name in spec.show_sample,
                "shown": name in shown,
            }
            for name in order
        ],
        "ignored": [
            name for name in spec.show_sample if name not in order and table.has_factor(name)
        ],
        "shown": list(steps.shown) if steps is not None else [],
        "averaged": list(steps.averaged) if steps is not None else [],
        "join": {
            "join": join.join if join is not None else False,
            "automatic": join.automatic if join is not None else True,
            "reason": join.reason if join is not None else "",
            "setting": spec.join_sample,
            # A joined line runs along `span` (the innermost tick) and never
            # crosses a bracket (`roles.GroupingLayers`, `line_recurrence`).
            "span": layers.span if layers is not None else None,
            "brackets": list(layers.brackets) if layers is not None else [],
        },
        "granularity": (
            overlay_granularity(steps, join, layers) if steps is not None else ""
        ),
        # The overlay's own colour: what the spec asks, whether it is active
        # right now (`roles.overlay_color`), and which keys could colour it.
        "color": {
            "setting": spec.sample_color,
            "active": color,
            "options": list(steps.shown) if steps is not None else [],
        },
    }


@takes_compiled
def factors_menu(spec: PlotSpec, table: LongTable, factor: str) -> list[dict]:
    """What the **Factors** dropdown lists for one factor.

    :func:`role_options` over :data:`ROLE_ORDER`, plus GROUP **only when this
    factor already holds it**. A ``<select>`` whose value is not among its
    options renders blank, and a factor the Grouping section holds still
    appears in this list (greyed, with the reason) so the control can display
    its own value — while *setting* GROUP belongs to the Grouping section.
    Keeping it selectable in both places is how the two controls would start
    disagreeing.
    """
    roles = (
        (Role.GROUP, *ROLE_ORDER) if spec.roles.get(factor) is Role.GROUP else ROLE_ORDER
    )
    options = role_options(spec, table, factor, roles=roles)
    for option in options:
        if option["role"] == str(Role.GROUP):
            option["available"] = False
            option["reason"] = (
                "This factor groups the marks — it is managed in the Grouping "
                "section; remove it there to give it another role."
            )
    return options


@takes_compiled
def grouping_summary(spec: PlotSpec, table: LongTable) -> dict:
    """The Grouping section's whole data model.

    ``layers`` is the user's list, innermost first, membership and order
    reconciled the same way the figure does it (``PlotSpec.ordered_groups``)
    so the control cannot show an order the renderer disagrees with.
    ``ticks`` / ``series`` are how the current kind READS that list
    (``roles.grouping_layers``: nested x ticks, outermost first, or series
    ids), and ``hint`` says so in words. ``labelled_layers`` counts against
    ``max_labelled_layers`` — every tick layer, the coloured one included
    (colour is paint: it labels a layer by legend AS WELL, never instead).
    """
    shape = table.shape_of(spec.y_measure)
    assignment = complete_assignment(spec, table)
    layers = grouping_layers(spec, table, assignment.roles)
    reason = grouping_refusal(spec, table)
    return {
        "available": reason is None,
        "reason": reason,
        "layers": list(assignment.groups),
        "color": assignment.color,
        "ticks": layers.ticks,
        "series": layers.series,
        # The sample keys a line / spaghetti draws one polyline each for
        # (`GroupingLayers.units`) — "one line per subject" in the panel.
        "units": layers.units,
        "labelled_layers": len(layers.labelled_ticks),
        "max_labelled_layers": MAX_X_LAYERS,
        "hint": grouping_hint(spec.kind, shape, spec.x_measure is not None),
        # The role a grouping ticked RIGHT NOW would take, so the panel applies
        # one rule rather than inventing a second (`roles.role_for_new_grouping`
        # says why). It does not depend on which grouping: the factor is not in
        # the table yet, so the answer is a property of the spec — which is why
        # it is published once here instead of costing a round trip per
        # checkbox.
        "new_grouping_role": str(role_for_new_grouping(spec, table)),
    }


@takes_compiled
def grouping_refusal(spec: PlotSpec, table: LongTable) -> str | None:
    """Why factors may not group this measure at all, or None when they may.

    Only a 2-D measure refuses: a heatmap's axes come from the matrix. A 1-D
    measure and an x-y plot group happily — each layer is a series rather than
    a tick, which ``grouping_summary.hint`` says.
    """
    shape = table.shape_of(spec.y_measure)
    if shape is Shape.MATRIX_2D:
        return "This measure is 2-D: a heatmap's axes come from the matrix."
    if shape not in (Shape.SCALAR, Shape.SERIES_1D):
        return f"Grouping needs a scalar or 1-D measure; this one is {shape}."
    return None


@takes_compiled
def factor_summary(spec: PlotSpec, derived: LongTable) -> list[dict]:
    """Every factor the panel renders, plus which of its levels survive filters.

    ``levels`` is what the table holds; ``selected`` is what ``spec.filters``
    leaves, measured through :func:`~scistackplot.reduce.resolve.apply_filters` — the
    function the figure itself uses. That shared rule is the point: a picker
    reading "3 of 12 selected" beside a figure built from a different 3 would be
    worse than showing no count at all.

    A filter that empties a factor is reported honestly as zero selected. It is
    a legitimate state to be in while clicking, and ``resolve`` renders the
    empty figure rather than raising.

    ``roles`` is what the panel's Factors dropdown renders: each role labelled
    for this measure's shape, flagged available or not, and carrying
    ``validate``'s own message when not (:func:`role_options`). GROUP is not
    among them — see :data:`ROLE_ORDER` — so ``group_available`` /
    ``group_reason`` report separately whether this factor may join the
    grouping, which is the Grouping section's question.
    """
    from ..reduce.resolve import apply_filters

    factors = derived.describe()["factors"]
    for entry in factors:
        name = entry["name"]
        entry["roles"] = factors_menu(spec, derived, name)
        as_group = role_options(spec, derived, name, roles=(Role.GROUP,))[0]
        entry["group_available"] = as_group["available"]
        entry["group_reason"] = as_group["reason"]

    if not spec.filters and spec.location_filter.is_empty():
        # Nothing filtered: everything is selected, and no frame scan is needed
        # on the common path. The location filter has to be checked here too —
        # it narrows rows exactly as a Filter does, and a fast path that only
        # knew about one of them would report "all 12 selected" beside a figure
        # drawing 3, which is the precise failure this readout exists to avoid.
        for entry in factors:
            entry["selected"] = list(entry["levels"])
        return factors

    kept = apply_filters(derived.frame, spec)
    for entry in factors:
        name = entry["name"]
        surviving = (
            set(kept[name].astype(str)) if name in kept.columns else set()
        )
        entry["selected"] = [
            level for level in entry["levels"] if str(level) in surviving
        ]
    return factors


@takes_compiled
def _stacked_variables(spec, role):
    from .compiled import stacked_variables  # compiled imports this module's peers

    return stacked_variables(spec, role)


def _add_slot_names(entries: list[dict], plot_types=()) -> None:
    """Each kind entry's ``slots``: the slot names a layer of that kind has
    (``slots.slots_of``, their owner; a plot type's are its data
    parameters). The rail re-keys a layer onto them when its kind changes,
    so it never hard-codes which kinds take an x."""
    from .slots import slots_of

    params = {sig.function: list(sig.data_params) for sig in plot_types}
    for entry in entries:
        try:
            kind = PlotKind(entry.get("kind"))
        except ValueError:
            continue
        if kind is PlotKind.CUSTOM:
            entry["slots"] = params.get((entry.get("custom") or {}).get("function"), [])
        else:
            entry["slots"] = list(slots_of(kind))


def add_layer_kinds(spec: PlotSpec) -> list[dict]:
    """``[{kind, slots, style, available, reason}]``: every built-in drawn
    type (its slots: ``slots.slots_of``; its style settings:
    ``slots.style_settings``, so a layer just added shows them before its own
    report arrives), and whether
    a NEW layer of it can go on top of the plot's first drawn layer (decision
    D1, 2026-12-10: a new layer goes on top; one that cannot is refused with
    the reason, never moved to a panel of its own). Judged by the axes alone
    (``slots.scale_problem``, the one owner); the variable is chosen after the
    type. With no drawn layer yet every type is available."""
    from .slots import drawn_layers, scale_problem, slots_of, style_settings

    source = spec.source if getattr(spec, "source", None) is not None else spec
    drawn = drawn_layers(source.layers)
    first = drawn[0] if drawn else None
    out = []
    for kind in PlotKind:
        if kind in (PlotKind.AXIS_LINE, PlotKind.CUSTOM):
            continue
        reason = scale_problem(kind, first.kind) if first is not None else None
        out.append(
            {
                "kind": kind.value,
                "slots": list(slots_of(kind)),
                "style": list(style_settings(kind)),
                "available": reason is None,
                "reason": reason,
            }
        )
    Log.debug(
        "[layers] add on top of %s: refused %s",
        first.name if first else None,
        [e["kind"] for e in out if not e["available"]],
        layer="scistackplot",
    )
    return out


#: The note of a layer with no variable on its value input yet
#: (``slots.is_filled``): it is not part of the figure until one is chosen.
NO_VARIABLE_YET = "No variable yet: choose one under Data. Until then this layer is not drawn."


def kinds_for_shape(shape: Shape) -> "set[PlotKind] | None":
    """The built-in types that can draw a variable of ``shape`` at all,
    whatever the roles: what a layer's "Plot type" list is cut down to when
    its variable is not shaped like the first layer's (the figure's kind list
    is judged on that one). None = no cut (a text variable's own tiles).

    A value per record cannot be a line over samples or a heatmap; a 1-D
    variable can be anything but a heatmap (a scalar type takes one value per
    record, ``reduce.cell``); a 2-D one is a heatmap only."""
    drawn = [kind for kind in BUILTIN_KINDS if kind is not PlotKind.AXIS_LINE]
    if shape is Shape.MATRIX_2D:
        return {PlotKind.HEATMAP}
    if shape is Shape.SERIES_1D:
        return {kind for kind in drawn if kind is not PlotKind.HEATMAP}
    if shape is Shape.SCALAR:
        return {kind for kind in drawn if kind not in (PlotKind.LINE, PlotKind.BAND, PlotKind.HEATMAP)}
    return None


_SHAPE_WORDS = {
    Shape.SCALAR: "one value per record",
    Shape.SERIES_1D: "a series per record",
    Shape.MATRIX_2D: "a matrix per record",
}


def axis_line_entry(layer, lead, shape: "Shape | None") -> dict:
    """The "Axis line" entry of a layer's plot types (levels-first plan,
    Stage 2: an axis / event line is a plot type like any other, so its
    variable can be changed and a layer switched to and from it). Available
    for a layer that is not the first shown one, when that one has a numeric
    axis to cross (``slots.AXIS_LINE_GROUPS``) and the variable is one number
    or a short list per record (``slots.AXIS_LINE_SHAPES``)."""
    from .slots import AXIS_LINE_GROUPS, AXIS_LINE_SHAPES, VALUE_SLOT, is_axis_line, stack_group

    reason = None
    if lead is None or lead.name == layer.name:
        reason = "An axis line is drawn across another layer's axis: it cannot be the first shown layer."
    elif stack_group(lead.kind) not in AXIS_LINE_GROUPS:
        reason = f"An axis line is drawn across a numeric axis; {lead.name!r} ({lead.kind}) has none."
    elif shape is not None and shape.value not in AXIS_LINE_SHAPES and not is_axis_line(layer):
        reason = "An axis line needs one number per record, or a short list of event positions."
    return {
        "kind": PlotKind.AXIS_LINE.value,
        "label": "Axis line (event marker)",
        "slots": [VALUE_SLOT],
        "available": reason is None,
        "reason": reason,
        "summary": False,
        "level": None,
        "needs_x": False,
        "drops_x": "x" in layer.slots,
        "on_top": None,
    }


def panel_key_report(spec: PlotSpec, table: LongTable, roles: dict) -> list[dict]:
    """Figure > "One panel per": ``[{key, panel}]`` for every key drawn
    inside a figure (the keys below the plot level, outermost first, then a
    table's column factors), and whether it is a panel each (its completed
    role is FACET). Empty without a plot level.

    The one list the rail shows. It used to work the rows out from each
    layer's Group by, so a key no layer was split by could not be made a
    panel, and a column factor could be shown ticked while it was averaged
    (2026-12-13). Ticking a key here is enough: a panel key always splits
    the marks (``partition.split_set``)."""
    from . import levels as layer_levels
    from .roles import hierarchy_keys
    from .spec import Role

    source = spec.source if getattr(spec, "source", None) is not None else spec
    if source.figure_level is None:
        return []
    depths = table.factor_depths
    cut = layer_levels.figure_cut(spec, depths, quiet=True)
    inside = [key for key in hierarchy_keys(table) if depths[key] > cut]
    names = [*inside, *(f.name for f in table.field_factors if f.name not in inside)]
    report = [{"key": name, "panel": roles.get(name) is Role.FACET} for name in names]
    Log.debug(
        "[partition] one panel per: %s of %s",
        [row["key"] for row in report if row["panel"]], names, layer="scistackplot",
    )
    return report


def layer_summary(
    spec: PlotSpec, table: LongTable, kind_entries: list[dict] | None = None, roles: dict | None = None,
) -> list[dict]:
    """One entry per layer of ``spec`` (axis lines included), for the rail:

    ``name`` / ``kind`` / ``group``
        The layer, its plot type, and its stack group (``slots.stack_group``).
    ``slots``
        ``{slot: {variable, variant, resolved, label}}``: the variant as the
        slot states it, the levels it RESOLVED to when loaded ("latest" as the
        ordinal it was: ``LongTable.layer_selections``) and that as words
        (``variants.short_label``).
    ``filled``
        False for a layer whose value input has no variable yet
        (``slots.is_filled``): not loaded or drawn, its note says so.
    ``drawn`` / ``rows`` / ``notes``
        Whether its rows are in the figure, how many, and every reason the
        loader gave (left out, locations not run at its variant).
    ``follows``
        Always None since 2026-12-10: a layer that reduces differently is
        reduced on its own (``compiled.reduction_groups``), never made to
        follow the lead's settings. Kept for the wire shape.
    ``group``
        Its reduction group's position (0 = the lead group's), so the GUI can
        say which layers are reduced together.
    ``kinds``
        ``[{kind, available, reason}]``: the figure's kind list
        (``kind_entries``) as THIS layer may use it: an x–y type on a layer
        without an x slot says ``needs_x``, another type on a layer with one
        ``drops_x``; ``on_top`` is why that type could not be drawn on top of the
        layer this one shares a panel with (``slots.scale_problem``), or None.
    """
    from ..reduce.variants import short_label
    from .compiled import LAYER_FACTOR, lead_layer, reduction_groups
    from ..reduce.panel_assignment import anchor_of
    from . import levels as layer_levels
    from .roles import hierarchy_keys
    from .slots import (
        SERIES,
        XY,
        XY_KINDS,
        drawn_layers,
        group_problem,
        is_axis_line,
        is_filled,
        scale_problem,
        stack_group,
        style_settings,
    )

    source = spec.source if getattr(spec, "source", None) is not None else spec
    lead = lead_layer(source)
    text_measure = (
        not spec.is_empty
        and spec.y_measure in table.measure_names
        and table.shape_of(spec.y_measure) is Shape.CATEGORICAL
    )
    from .spec import Role

    panels = [name for name, role in (roles or {}).items() if role is Role.FACET]
    level_keys = hierarchy_keys(table)
    level_depths = table.factor_depths
    problems = group_problem(source.layers)
    group_of = {
        layer.name: index
        for index, group in enumerate(reduction_groups(source))
        for layer in group
    }
    # What each reduction group's variable holds (its own table's value
    # column): a layer's plot types are cut to what can draw THAT shape.
    lead_shape = table.shape_of(spec.y_measure) if not spec.is_empty and spec.y_measure in table.measure_names else None
    group_shapes: dict[int, Shape | None] = {0: lead_shape}
    for index, part in enumerate(table.overlays, start=1):
        group_shapes[index] = (
            part.shape_of(spec.y_measure) if part is not None and spec.y_measure in part.measure_names else None
        )
    counts: dict[str, int] = {}
    for part in (table, *table.overlays):
        if part is not None and LAYER_FACTOR in part.frame.columns:
            for name, n in part.frame[LAYER_FACTOR].astype(str).value_counts().items():
                counts[name] = counts.get(name, 0) + int(n)
    by_name = {layer.name: layer for layer in drawn_layers(source.layers)}
    out = []
    for layer in source.layers:
        resolved = table.layer_selections.get(layer.name, {})
        anchor = by_name.get(anchor_of(layer, source.layers)) if layer.name in by_name else None
        if anchor is not None and anchor.name == layer.name:
            anchor = None
        slots = {
            name: {
                "variable": slot.variable,
                "variant": dict(slot.variant),
                "resolved": dict(resolved.get(name, {})),
                "label": short_label(resolved.get(name, {})),
                # The columns it draws of a table-valued variable (None: all).
                "columns": list(slot.columns) if slot.columns else None,
            }
            for name, slot in layer.slots.items()
        }
        notes = list(table.layer_notes.get(layer.name, []))
        filled = is_filled(layer)
        if not filled:
            notes.insert(0, NO_VARIABLE_YET)
        if layer.name in problems and problems[layer.name] not in notes:
            notes.insert(0, problems[layer.name])
        axis = is_axis_line(layer)
        rows = int(counts.get(layer.name, 0))
        is_lead = lead is not None and layer.name == lead.name
        # "One mark per" (model.levels): a numeric layer's level decides
        # lines vs a mean ± spread, a schema-key one's its x ticks. A text
        # variable's count figure and a plot_ function keep their own rules.
        numeric = stack_group(layer.kind) in (XY, SERIES)
        levelled = (
            not axis
            and filled
            and layer.kind not in (PlotKind.CUSTOM, PlotKind.HEATMAP)
            and not text_measure
        )
        # Its own reduction group's keys: a Group by nests that table for
        # itself (reduce.layers), so the first layer's order is not its own.
        own_index = group_of.get(layer.name, 0)
        part = table.overlays[own_index - 1] if 0 < own_index <= len(table.overlays) else table
        own_keys = hierarchy_keys(part) if part is not None else level_keys
        own_depths = part.factor_depths if part is not None else level_depths
        level = layer_levels.level_report(
            layer,
            own_keys if levelled else [],
            own_depths,
            source.figure_level,
            lead=is_lead,
            mark_level=source.mark_level,
            numeric=numeric,
            needs_sample=layer.kind in SAMPLE_NEEDING_KINDS and layer.kind is not PlotKind.BAND,
            roles=source.roles,
        )
        # Line and "Mean ± spread" are ONE plot type under a plot level (L2):
        # the level says which is drawn (`levels.settle`), so the band is
        # never offered and a layer stored as one reads as a line.
        merged = source.figure_level is not None
        shown_kind = PlotKind.LINE if merged and layer.kind is PlotKind.BAND else layer.kind
        # Its own variable's shape, when it is not the first layer's (whose
        # shape the figure's kind list was judged on).
        own_shape = group_shapes.get(group_of.get(layer.name, -1))
        possible = (
            kinds_for_shape(own_shape)
            if own_shape is not None and own_shape is not lead_shape and not axis
            else None
        )
        kinds = []
        for entry in kind_entries or []:
            kind = entry.get("kind")
            available, reason = bool(entry.get("available")), entry.get("reason")
            try:
                as_kind = PlotKind(kind)
            except ValueError:
                as_kind = None
            if merged and as_kind is PlotKind.BAND:
                continue
            if as_kind is PlotKind.AXIS_LINE:
                continue  # one entry, by its own rule (axis_line_entry below)
            if as_kind in BUILTIN_KINDS and possible is not None and as_kind not in possible:
                available = False
                reason = (
                    f"{layer.variables[0] if layer.variables else layer.name} holds "
                    f"{_SHAPE_WORDS.get(own_shape, str(own_shape))}: a {as_kind.label} cannot draw that."
                )
            kinds.append(
                {
                    **entry,
                    "available": available,
                    "reason": reason,
                    # Kept for the wire shape: choosing a type no longer sets
                    # Summary or a level (the level alone decides, L2).
                    "summary": False,
                    "level": None,
                    "needs_x": as_kind in XY_KINDS and "x" not in layer.slots,
                    "drops_x": as_kind is not None and as_kind not in XY_KINDS and "x" in layer.slots,
                    "on_top": (
                        scale_problem(as_kind, anchor.kind)
                        if as_kind is not None and anchor is not None
                        else None
                    ),
                }
            )
        if kind_entries and layer.kind is not PlotKind.CUSTOM:
            kinds.append(axis_line_entry(layer, lead, own_shape))
        out.append(
            {
                "name": layer.name,
                "kind": str(shown_kind) if shown_kind is not None else None,
                "group": group_of.get(layer.name),
                "axis_line": axis,
                "visible": layer.visible,
                # False: added, its value input not chosen yet (slots.is_filled).
                "filled": filled,
                "lead": is_lead,
                # Whether its marks are averages (the level's answer).
                "summary": bool(level["averages"]) if level["level"] is not None else layer.summary,
                "level": level["level"],
                "averages": level["averages"],
                "coarser_than_figure": level["coarser_than_figure"],
                # "Group by": what the rail shows and writes (4d-4, 4d-5).
                # `level` above stays as the cut the arrangement rows read.
                "group_by": layer_levels.group_by_report(
                    layer,
                    own_keys if levelled else [],
                    own_depths,
                    source.figure_level,
                    level["level"],
                    lead=is_lead,
                    needs_sample=layer.kind in SAMPLE_NEEDING_KINDS and layer.kind is not PlotKind.BAND,
                    colour=partition.colour_of(source, layer),
                    display=part.display_of if part is not None else str,
                    # The column factor, once keys are read from the column
                    # names: a chip like any key (levels.keyed_fields).
                    fields=layer_levels.keyed_fields(part) if part is not None and levelled else [],
                    # The figure's panel keys: split, so not a choice here.
                    panels=panels,
                ),
                # The style settings this layer's type has (slots.STYLE_SETTINGS).
                "style": list(style_settings(shown_kind)),
                "slots": slots,
                "drawn": layer.visible and filled and (rows > 0 or (axis and layer.name not in problems)),
                "rows": rows,
                "notes": notes,
                "follows": None,
                "kinds": kinds,
            }
        )
    Log.debug(
        "[layers] summary: %s",
        {e["name"]: (e["kind"], e["rows"], len(e["notes"])) for e in out},
        layer="scistackplot",
    )
    return out


