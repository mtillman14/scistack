"""Which variables a plot type takes, and which types can share a figure.

The ONE owner of three facts about a :class:`~.spec.PlotKind` (plan
``.claude/plan-plot-studio-data-pane-cleanup.md``, rev 4; user decisions
2026-12-09):

* its **slots** (:func:`slots_of`): the named inputs a layer of that type fills,
  each with exactly one Variable Variant (:class:`~.spec.Slot`). A type with
  one variable calls its slot ``"value"``; an x–y type has ``"x"`` and
  ``"y"``; a user's ``plot_`` function has one slot per data parameter, all
  equal (no parameter is "the plotted measure");
* its **stack group** (:func:`stack_group`): layers of one figure must share
  one, because they are stacked into ONE table and reduced by one pipeline;
  within a group each layer draws its own mark;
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

#: Stack groups (user, 2026-12-09): layers can share a figure when they stack
#: into ONE table — the same data shape, reduced the same way — and each layer
#: then picks its own mark within the group. A layer of another group is
#: refused with a reason (mixing across groups would need composite figures,
#: a later plan).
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


def is_axis_line(layer: "Layer") -> bool:
    """Whether ``layer`` is drawn as lines across another layer's panel
    rather than as marks of its own (module docstring)."""
    return layer.kind is PlotKind.AXIS_LINE


def drawn_layers(layers: Sequence["Layer"]) -> list["Layer"]:
    """The layers that draw marks of their own: every layer but the axis
    lines. The levels of the ``Layer`` factor, the panels and the layer
    colours are taken over these only."""
    return [layer for layer in layers if not is_axis_line(layer)]


def group_problem(layers: Sequence["Layer"]) -> dict[str, str]:
    """``{layer name: reason}`` for every layer that cannot share the figure:
    a drawn layer of another stack group than the FIRST drawn layer's, or an
    axis line with no numeric axis to cross. The first layer sets the group,
    so adding a layer never invalidates the ones before it."""
    drawn = drawn_layers(layers)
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
        own = stack_group(layer.kind)
        if own != group:
            problems[layer.name] = (
                f"{layer.name!r} ({layer.kind}) and {anchor.name!r} ({anchor.kind}) "
                f"are reduced differently ({own} vs {group}), so one figure cannot "
                f"hold both yet."
            )
    return problems
