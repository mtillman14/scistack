"""Which panel each layer draws in: the ONE owner of panel assignment.

Under a plot level (``PlotSpec.figure_level``) every layer has its own panel
unless it shares another's (``Layer.panel`` names it). Assignment compiles to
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


def panel_conflicts(layers: list[Layer], table: LongTable) -> dict[str, str]:
    """``{layer name: why it cannot share the panel it asked for}``."""
    drawn = {layer.name: layer for layer in slot_rules.drawn_layers(layers)}
    conflicts: dict[str, str] = {}
    for name, layer in drawn.items():
        anchor = layer.panel
        if anchor is None or anchor == name:
            continue
        if anchor not in drawn:
            conflicts[name] = f"There is no layer called {anchor!r} to share a panel with."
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
        layer.name: (layer.panel if layer.panel and layer.name not in conflicts else layer.name)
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
    """``table`` plus the ``Panel`` factor, when a plot level is set and two
    or more layers are drawn; ``table`` itself otherwise."""
    if figure_level is None or not table.has_factor(LAYER_FACTOR):
        return table
    present = [name for name in table.factor(LAYER_FACTOR).levels]
    if len(present) < 2:
        return table
    labels = panel_labels(layers, table)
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
