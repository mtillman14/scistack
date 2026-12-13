"""Which variables a plot type takes, and which types can share a figure.

The ONE owner of three facts about a :class:`~.spec.PlotKind` (plan
``.claude/plan-plot-studio-data-pane-cleanup.md``, rev 4; user decisions
2026-12-09):

* its **slots** (:func:`slots_of`): the named inputs a layer of that type fills,
  each with exactly one Variable Variant (:class:`~.spec.Slot`). A type with
  one variable calls its slot ``"value"``; an x–y type has ``"x"`` and
  ``"y"``; a user's ``plot_`` function has one slot per data parameter, all
  equal (no parameter is "the plotted measure");
* its **stack group** (:func:`stack_group`): layers that share one (and
  reduce alike) are stacked into one table and reduced together, each with
  its own mark (``compiled.reduction_groups``); layers of different groups
  are reduced apart and overlaid (``reduce.compose``);
* whether a layer is an **axis line** (:func:`is_axis_line`): a scalar drawn as
  lines across another layer's panel. It is never a level of the ``Layer``
  factor, never a panel of its own and never a colour key.

Nothing else may restate these: the spec, loading, capabilities, codegen and
the GUI all ask here.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from .spec import PlotKind

if TYPE_CHECKING:  # pragma: no cover
    from .spec import Layer

#: The slot of every one-variable type.
VALUE_SLOT = "value"
#: The slots of the x–y types, in the order they are shown.
X_SLOT = "x"
Y_SLOT = "y"
XY_SLOTS: tuple[str, ...] = (X_SLOT, Y_SLOT)

#: Stack groups (user, 2026-12-09): layers that stack into ONE table — the
#: same data shape, reduced the same way — and each pick their own mark within
#: it. Since 2026-12-10 a layer of another group is no longer refused: it is
#: reduced on its own and overlaid (``reduce.compose``).
XY = "x–y"
SERIES = "1-D over time"
CATEGORICAL_RAW = "categorical, every record"
CATEGORICAL_SUMMARY = "categorical, a mean per tick"

#: Kinds sharing a group. Every kind not listed is a group of its own: one
#: type per figure (box, violin, histogram, density, heatmap, a plot_ function).
STACK_GROUPS: dict[str, tuple[PlotKind, ...]] = {
    XY: (PlotKind.SCATTER, PlotKind.CONNECTED, PlotKind.REGRESSION),
    SERIES: (PlotKind.LINE, PlotKind.BAND),
    CATEGORICAL_RAW: (PlotKind.POINT, PlotKind.STRIP, PlotKind.SPAGHETTI),
    CATEGORICAL_SUMMARY: (PlotKind.BAR, PlotKind.HBAR),
}
#: The groups an axis line can be drawn across (a numeric axis).
AXIS_LINE_GROUPS: tuple[str, ...] = (XY, SERIES)
#: The shapes (``Shape.value``) an axis line's variable may have: one
#: number per record (one line), or a 1-D list of event positions (one line
#: per element; 2026-12-10). The one owner: the loader
#: (``reduce.layers._attach_axis_lines``) and the GUI's candidates read it.
AXIS_LINE_SHAPES: tuple[str, ...] = ("scalar", "1d")
#: The most values one record's 1-D axis-line variable may hold: each is one
#: event line, so a TRACE (13k samples of RawEMG) would draw 13k lines per
#: record and take minutes to lay out (scistack-debug.log 2026-12-10: 130,120
#: lines, 535 s). Over the cap the loader draws nothing and says why
#: (``reduce.layers._attach_axis_lines``, the one check). Decided by the user
#: 2026-12-10 at 100; raised to 1000 on 2026-12-12 (a 6-minute walk holds
#: several hundred heel strikes per trial), counted per record of the layer
#: the lines are drawn on, after a finer variable's records are gathered.
MAX_EVENT_LINES: int = 1000
#: Types with two slots, x and y.
XY_KINDS: tuple[PlotKind, ...] = STACK_GROUPS[XY]


def slots_of(kind: PlotKind, custom_params: Sequence[str] | None = None) -> tuple[str, ...]:
    """The slots a layer of ``kind`` fills, in display order.

    ``custom_params`` is a ``plot_`` function's data parameters
    (``custom.inspect_function(fn).data_params``) and is required for
    :attr:`PlotKind.CUSTOM`: the signature is the declaration, read by its one
    owner in ``export.custom``, so this module never imports a function.
    """
    if kind is PlotKind.CUSTOM:
        if custom_params is None:
            raise ValueError(
                "slots_of(CUSTOM) needs the plot_ function's data parameters "
                "(custom.inspect_function(fn).data_params)."
            )
        return tuple(str(p) for p in custom_params)
    if kind in XY_KINDS:
        return XY_SLOTS
    return (VALUE_SLOT,)


def stack_group(kind: PlotKind) -> str:
    """The stack group ``kind`` belongs to (:data:`STACK_GROUPS`); a kind in
    no shared group is its own."""
    for group, kinds in STACK_GROUPS.items():
        if kind in kinds:
            return group
    return str(kind)


#: Axis scales (``axis_scales``): what a kind's x and y axes measure.
NUMERIC = "numeric"
CATEGORICAL = "categorical"
COUNT = "count"
DENSITY = "density"
_CATEGORICAL_X = (PlotKind.BOX, PlotKind.VIOLIN, *STACK_GROUPS[CATEGORICAL_RAW], *STACK_GROUPS[CATEGORICAL_SUMMARY])


def axis_scales(kind: PlotKind) -> tuple[str, str] | None:
    """``(x scale, y scale)`` a layer of ``kind`` draws on, or None for a
    kind that owns its whole panel (a heatmap, a plot_ function) and shares
    it with nothing. Two layers can be drawn on top of each other only when
    their scales are equal (``panel_assignment.panel_conflicts``; D1,
    2026-12-10): a bar's categories cannot be laid along a line's time axis."""
    if kind is PlotKind.HBAR:
        return (NUMERIC, CATEGORICAL)
    if kind in _CATEGORICAL_X:
        return (CATEGORICAL, NUMERIC)
    if kind is PlotKind.HISTOGRAM:
        return (NUMERIC, COUNT)
    if kind is PlotKind.KDE:
        return (NUMERIC, DENSITY)
    if kind in (*XY_KINDS, *STACK_GROUPS[SERIES]):
        return (NUMERIC, NUMERIC)
    return None


def scale_problem(kind: PlotKind, under: PlotKind) -> str | None:
    """Why a ``kind`` layer cannot be drawn on top of an ``under`` layer, or
    None. The one owner of that question: the panel check and the GUI's
    add-layer picker (``capabilities.layers[].kinds[].on_top``) ask it."""
    mine, theirs = axis_scales(kind), axis_scales(under)
    if mine is None or theirs is None:
        alone = kind if mine is None else under
        return f"A {alone.value} fills its panel on its own: nothing can be drawn on top of it."
    for axis, a, b in (("x", mine[0], theirs[0]), ("y", mine[1], theirs[1])):
        if a != b:
            return (
                f"A {kind.value} has a {a} {axis} axis and a {under.value} a {b} one: "
                f"they cannot share a panel."
            )
    return None


#: The style settings a layer of each kind has (``Layer`` field names), in
#: the order the rail shows them. A kind not listed has none of its own: a
#: heatmap's cells, an axis line (it takes its trace's colour) and a user's
#: ``plot_`` function, which sets its own visuals in its body.
_COLOUR_ALPHA = ("colour", "alpha")
STYLE_SETTINGS: dict[PlotKind, tuple[str, ...]] = {
    PlotKind.LINE: (*_COLOUR_ALPHA, "line_weight", "shade"),
    PlotKind.BAND: (*_COLOUR_ALPHA, "line_weight"),
    PlotKind.SCATTER: (*_COLOUR_ALPHA, "marker_size"),
    PlotKind.POINT: (*_COLOUR_ALPHA, "marker_size"),
    PlotKind.STRIP: (*_COLOUR_ALPHA, "marker_size"),
    PlotKind.REGRESSION: (*_COLOUR_ALPHA, "marker_size"),
    PlotKind.CONNECTED: (*_COLOUR_ALPHA, "marker_size", "line_weight"),
    PlotKind.SPAGHETTI: (*_COLOUR_ALPHA, "marker_size", "line_weight"),
    PlotKind.BOX: _COLOUR_ALPHA,
    PlotKind.VIOLIN: _COLOUR_ALPHA,
    PlotKind.BAR: _COLOUR_ALPHA,
    PlotKind.HBAR: _COLOUR_ALPHA,
    PlotKind.HISTOGRAM: _COLOUR_ALPHA,
    PlotKind.KDE: _COLOUR_ALPHA,
    # An axis line's own colour paints its lines (or shaded regions) when
    # set; unset, a line takes the colour of the trace it sits on.
    PlotKind.AXIS_LINE: _COLOUR_ALPHA,
}


def style_settings(kind: "PlotKind | None") -> tuple[str, ...]:
    """The ``Layer`` style fields a layer of ``kind`` has, for the rail's
    Layer settings (:data:`STYLE_SETTINGS`, the one owner): the GUI shows
    exactly these and decides nothing."""
    return STYLE_SETTINGS.get(kind, ())


def is_axis_line(layer: "Layer") -> bool:
    """Whether ``layer`` is drawn as lines across another layer's panel
    rather than as marks of its own (module docstring)."""
    return layer.kind is PlotKind.AXIS_LINE


def colour_by_of(layer: "Layer") -> "tuple[str, str, FactorVariable | None] | None":
    """What paints ``layer``'s marks level by level (``Layer.colour_by``,
    THE one reader), or None: ``(factor, label, grouping)``. ``factor`` is
    the column the labels are in once the layer's variable is loaded,
    ``label`` how the rail and the colour pins name it (``Variable.Column``
    for a column), and ``grouping`` what must be loaded WITH the variable to
    have that column (None for a schema key, which every table carries)."""
    from .spec import FactorVariable

    chosen = getattr(layer, "colour_by", None)
    if not chosen:
        return None
    if isinstance(chosen, FactorVariable):
        return chosen.factor_name, chosen.label, chosen
    return str(chosen), str(chosen), None


def is_filled(layer: "Layer") -> bool:
    """Whether ``layer`` has a variable to draw: its value / y slot is filled
    (the slot ``compiled.slot_of(layer, "y")`` reads). A ``plot_`` function's
    layer always counts: which of its inputs are still to choose is its own
    report (``export.custom``, "slot(s) not chosen yet"), unchanged.

    A layer added in Plot Studio starts with every input EMPTY (user,
    2026-12-10: "+ Add layer" shows the layer's settings at once, and each
    input is a "+ Variable Variant" button). Until its value is chosen it has
    nothing to load. An x-y layer with only its y keeps saying it needs an x
    (``roles.XY_NEEDS_X``); one with only its x is not filled.
    """
    if layer.kind is None:
        # A blank layer: no plot type yet (it comes with its first variable).
        return False
    if layer.kind is PlotKind.CUSTOM:
        return True
    return bool(layer.slots.get(Y_SLOT) or layer.slots.get(VALUE_SLOT))


def shown_layers(layers: Sequence["Layer"]) -> list["Layer"]:
    """The layers that are part of the figure: every layer but the hidden
    ones (``Layer.visible``, the Layers list's checkbox) and the ones with no
    variable yet (:func:`is_filled`). THE one reader of both: such a layer
    is, to everything that draws, loads or exports, a layer that is not there
    (``compiled.compile_spec`` drops them first)."""
    return [layer for layer in layers if layer.visible and is_filled(layer)]


def hidden_layers(layers: Sequence["Layer"]) -> list["Layer"]:
    """The layers :func:`shown_layers` leaves out, in order."""
    return [layer for layer in layers if not (layer.visible and is_filled(layer))]


def drawn_layers(layers: Sequence["Layer"]) -> list["Layer"]:
    """The SHOWN layers that draw marks of their own: every shown layer but
    the axis lines. The levels of the ``Layer`` factor, the panels and the
    layer colours are taken over these only; the first is the lead."""
    return [layer for layer in shown_layers(layers) if not is_axis_line(layer)]


def group_problem(layers: Sequence["Layer"]) -> dict[str, str]:
    """``{layer name: reason}`` for every layer that cannot be drawn in the
    figure: an axis line with no numeric axis to cross (the first drawn
    layer's). A drawn layer of another stack group is no problem since
    2026-12-10: it is reduced on its own and overlaid
    (``compiled.reduction_groups``, ``reduce.compose``)."""
    drawn = drawn_layers(layers)
    layers = shown_layers(layers)
    if not drawn:
        return {
            layer.name: "An axis line is drawn across another layer's axis; add that layer first."
            for layer in layers
        }
    anchor = drawn[0]
    group = stack_group(anchor.kind)
    problems: dict[str, str] = {}
    for layer in layers:
        if is_axis_line(layer):
            if group not in AXIS_LINE_GROUPS:
                problems[layer.name] = (
                    f"An axis line is drawn across a numeric axis; {anchor.name!r} "
                    f"({anchor.kind}) has none."
                )
            continue
    return problems
