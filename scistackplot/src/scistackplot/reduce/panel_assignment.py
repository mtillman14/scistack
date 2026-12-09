"""Which panel each variable row draws in — the ONE owner of panel assignment.

Layers plan, Stage 5 (docs/claude/plot-studio-vs-ggplot2.md, decision 9):
under a plot level (``PlotSpec.figure_level``) every row is a layer, and the
user picks its panel — its own (``VariantSet.panel`` None) or another row's.
Assignment compiles to a derived ``Panel`` factor beside ``Variant``: the
rows' panel labels, FACETed, while ``Variant`` stays the series that tells the
rows apart inside a shared panel. It is NOT a combine (``LevelGroup``): a
combine averages the levels it buckets, and Hip and Knee in one panel are two
traces, not their mean.

A row that cannot share the panel it asked for is REFUSED there and kept in
its own panel, with a reason (:func:`panel_conflicts`): the GUI shows it on the
row, the log says ``[panel_conflict]``. Checked:

* **units** — both declared (``LongTable.unit_of``: the measure's own, then
  the project's ``[units]``) and different. An undeclared unit is "unknown"
  and allowed (decision 2026-12-08).
* **axis kind** — a scalar cannot be drawn as marks on a vector panel's index
  axis; it can join one only as axis lines (Stage 6, ``VariantSet.reference``).
  Stacked rows share one shape today, so this fires once reference rows exist.
"""

from __future__ import annotations

from scistacklog import Log

from ..model.spec import PlotSpec, VariantSet
from ..model.table import LongTable

LAYER = "scistackplot"

#: The derived factor naming each row's panel (FACET under a plot level).
PANEL_FACTOR = "Panel"


def row_variable(spec: PlotSpec, variant: VariantSet) -> str:
    """The variable a row draws: its own, else the plot's primary measure."""
    return variant.variable or spec.y_measure


def panel_conflicts(
    spec: PlotSpec,
    table: LongTable,
    names: list[str],
    sets: list[VariantSet],
    *,
    shapes: dict[str, str] | None = None,
) -> dict[str, str]:
    """``{row name: why it cannot share the panel it asked for}``.

    ``names`` are the rows' display names (``variants.set_name``), parallel to
    ``sets``. ``shapes`` optionally gives each VARIABLE's shape (``"scalar"``,
    ``"1d"``…) when rows of different shapes are drawn (Stage 6); without it
    every row is taken to share the table's shape.
    """
    by_name = dict(zip(names, sets, strict=True))
    shapes = shapes or {}
    conflicts: dict[str, str] = {}
    for name, variant in by_name.items():
        anchor = variant.panel
        if anchor is None or anchor == name:
            continue
        if anchor not in by_name:
            conflicts[name] = f"There is no row called {anchor!r} to share a panel with."
            continue
        mine = row_variable(spec, variant)
        theirs = row_variable(spec, by_name[anchor])
        my_unit, their_unit = table.unit_of(mine), table.unit_of(theirs)
        if my_unit and their_unit and my_unit != their_unit:
            conflicts[name] = (
                f"{mine} is in {my_unit} and {theirs} in {their_unit}: they cannot "
                f"share an axis. Kept in its own panel."
            )
            continue
        my_shape, their_shape = shapes.get(mine), shapes.get(theirs)
        if my_shape and their_shape and my_shape != their_shape:
            conflicts[name] = (
                f"{mine} is {my_shape} and {theirs} is {their_shape}: a "
                f"{my_shape} value cannot be drawn as marks on that panel's axis. "
                f"Draw it as axis lines instead."
            )
    for name, reason in conflicts.items():
        Log.warn("[panel_conflict] row %r: %s", name, reason, layer=LAYER)
    return conflicts


def panel_labels(
    spec: PlotSpec, table: LongTable, names: list[str], sets: list[VariantSet]
) -> dict[str, str]:
    """``{row name: panel label}``: the anchor row's name, or the row's own
    when it asked for none or was refused. One hop: a row pointing at a row
    that itself shares another's panel lands in that final panel."""
    conflicts = panel_conflicts(spec, table, names, sets)
    asked = {
        name: (variant.panel if variant.panel and name not in conflicts else name)
        for name, variant in zip(names, sets, strict=True)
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
