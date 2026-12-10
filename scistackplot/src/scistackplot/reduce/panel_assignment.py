"""Which panel each layer draws in: the ONE owner of panel assignment.

Under a plot level (``PlotSpec.figure_level``) a layer is drawn ON TOP of the
first drawn layer unless it says otherwise (user decision D1, 2026-12-10,
``.claude/plan-plot-per-layer-reduction.md``): ``Layer.panel`` None shares
the first layer's panel, another layer's name shares that layer's, and the
layer's OWN name is a panel of its own. (Before 2026-12-10, None was its own
panel.) Assignment compiles to
a derived ``Panel`` factor beside ``Layer`` (:func:`with_panels`): the layers'
panel labels, FACETed (``roles.figure_level_roles``), while ``Layer`` stays the
series that tells layers apart inside a shared panel. It is NOT a combine
(``LevelGroup``): a combine averages the levels it buckets, and Hip and Knee
in one panel are two traces, not their mean.

A layer that cannot share the panel it asked for is REFUSED there and kept in
its own panel, with a reason (:func:`panel_conflicts`): the GUI shows it on the
layer, the log says ``[panel_conflict]``. Checked on BOTH axes (y always, x for
x–y layers): units declared on both sides (``LongTable.unit_of``: the
measure's own, then the project's ``[units]``) and different. An undeclared
unit is "unknown" and allowed (decision 2026-12-08).
"""

from __future__ import annotations

from dataclasses import replace

from scistacklog import Log

from ..model import slots as slot_rules
from ..model.compiled import LAYER_FACTOR, slot_of
from ..model.spec import Layer
from ..model.table import FactorInfo, LongTable

LAYER = "scistackplot"

#: The derived factor naming each layer's panel (FACET under a plot level).
PANEL_FACTOR = "Panel"


def anchor_of(layer: Layer, layers: list[Layer]) -> str:
    """The layer whose panel ``layer`` asks to share (its own name: a panel
    of its own). None means the first drawn layer's (module docstring)."""
    if layer.panel is not None:
        return layer.panel
    drawn = slot_rules.drawn_layers(layers)
    return drawn[0].name if drawn else layer.name


def panel_conflicts(layers: list[Layer], table: LongTable) -> dict[str, str]:
    """``{layer name: why it cannot share the panel it asked for}``."""
    drawn = {layer.name: layer for layer in slot_rules.drawn_layers(layers)}
    conflicts: dict[str, str] = {}
    for name, layer in drawn.items():
        anchor = anchor_of(layer, layers)
        if anchor == name:
            continue
        if anchor not in drawn:
            conflicts[name] = f"There is no layer called {anchor!r} to share a panel with."
            continue
        scale = slot_rules.scale_problem(layer.kind, drawn[anchor].kind)
        if scale is not None:
            conflicts[name] = f"{scale} Kept in its own panel."
            continue
        for axis in ("y", "x"):
            mine, theirs = slot_of(layer, axis), slot_of(drawn[anchor], axis)
            if mine is None or theirs is None:
                continue
            my_unit, their_unit = table.unit_of(mine.variable), table.unit_of(theirs.variable)
            if my_unit and their_unit and my_unit != their_unit:
                conflicts[name] = (
                    f"{mine.variable} is in {my_unit} and {theirs.variable} in "
                    f"{their_unit}: they cannot share the {axis} axis. Kept in its "
                    f"own panel."
                )
                break
    for name, reason in conflicts.items():
        Log.warn("[panel_conflict] layer %r: %s", name, reason, layer=LAYER)
    return conflicts


def panel_labels(layers: list[Layer], table: LongTable) -> dict[str, str]:
    """``{layer name: panel label}``: the anchor layer's name, or the layer's
    own when it asked for none or was refused. Followed to the end: a layer
    pointing at a layer that itself shares another's panel lands in that
    final panel."""
    names = [layer.name for layer in slot_rules.drawn_layers(layers)]
    conflicts = panel_conflicts(layers, table)
    asked = {
        layer.name: (anchor_of(layer, layers) if layer.name not in conflicts else layer.name)
        for layer in slot_rules.drawn_layers(layers)
    }
    labels = {}
    for name in names:
        label, seen = asked[name], {name}
        while asked.get(label, label) != label and label not in seen:
            seen.add(label)
            label = asked[label]
        labels[name] = label
    Log.debug("[panels] %s", labels, layer=LAYER)
    return labels


def with_panels(layers: list[Layer], figure_level: str | None, table: LongTable) -> LongTable:
    """``table`` plus the ``Panel`` factor, when a plot level is set and
    the drawn layers land in two or more panels; ``table`` itself otherwise
    (every layer on top of one another needs no panel factor).

    ``layers`` is the WHOLE plot's (``CompiledSpec.all_layers`` for one
    reduction group of several): the labels are the plot's, so a layer of one
    group can share the panel of a layer of another, and ``reduce.compose``
    matches the groups' panels by them."""
    if figure_level is None or not table.has_factor(LAYER_FACTOR):
        return table
    present = [name for name in table.factor(LAYER_FACTOR).levels]
    labels = panel_labels(layers, table)
    if len(set(labels.values())) < 2:
        return table
    frame = table.frame.copy()
    frame[PANEL_FACTOR] = frame[LAYER_FACTOR].map(labels)
    factors = list(table.factors)
    factors.insert(
        0,
        FactorInfo(
            name=PANEL_FACTOR,
            levels=list(dict.fromkeys(labels[name] for name in present if name in labels)),
            is_variant=True,
        ),
    )
    return replace(table, frame=frame, factors=factors)
