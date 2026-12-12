"""Overlaying reduction groups: the ONE owner of how several separately
reduced groups of layers become one set of figures
(``.claude/plan-plot-per-layer-reduction.md``).

A plot's drawn layers fall into **reduction groups** (``model.slots
.reduction_groups``): layers that stack and reduce the same way share one
table and are reduced together, exactly as a one-table plot always was. A plot
of one group never reaches this module. With two or more (a band averaged over
trials plus a scatter of every trial), each group is resolved on its own by
``resolve`` and the figures are overlaid here:

* **Figures** follow the LEAD group (the first drawn layer's): its fan-out is
  the plot's, so ``resolve_one``'s labels and positions mean what they always
  did. Another group's figure joins every lead figure whose key agrees with
  its own on the keys both carry; a coarser group (fewer ITERATE keys) is
  therefore drawn in every figure it covers.
* **Panels** are matched the same way, by facet values (``Panel.key``). A
  panel of another group that matches no lead panel is added as its own.
* Each composed :class:`~.resolved.Panel` keeps the groups' own panels as
  :class:`~.resolved.PanelPart`\\ s, in group order (lead first, drawn
  lowest). The renderers draw each part with their ordinary per-panel code
  (``render.base.panel_parts``); this module decides only what the parts
  SHARE: the grid, each panel's y range, the categorical x order, the colour
  levels of the legend and the axis titles.

Log lines start with ``[compose]``.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pandas as pd
from scistacklog import Log

from .resolved import Panel, PanelPart, ResolvedPlot

LAYER = "scistackplot"


def _agrees(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether two keys name the same location on every key both carry
    (compared as text: a key's level may be "1" in one table and 1 in the
    next)."""
    return all(str(a[name]) == str(b[name]) for name in a.keys() & b.keys())


def _union(a: tuple[float, float] | None, b: tuple[float, float] | None):
    """The range covering both, or None when either autoscales (a part that
    autoscales would be clipped by the other's fixed range)."""
    if a is None or b is None:
        return None
    return (min(a[0], b[0]), max(a[1], b[1]))


def _join_titles(titles: list[str]) -> str:
    """Distinct non-empty axis titles, in order, joined like the stacked
    table's own (``compiled.variable_text``)."""
    return " / ".join(dict.fromkeys(t for t in titles if t))


def _ordered_union(lists: list[list[Any] | None]) -> list[Any] | None:
    present = [values for values in lists if values]
    if not present:
        return None
    return list(dict.fromkeys(value for values in present for value in values))


def compose_figure(lead: ResolvedPlot, others: list[list[ResolvedPlot]], spec) -> ResolvedPlot:
    """``lead`` (one figure of the lead group) with every agreeing figure of
    each other group overlaid onto it. ``others[i]`` is group ``i + 1``'s
    figures that may agree (all of them, or the ones ``resolve_one`` built).
    ``spec`` is the compiled lead spec (its facet options lay the grid out).
    """
    from .resolve import _assign_grid  # the grid's one owner; private by history

    panels: list[Panel] = []
    for panel in lead.panels:
        panels.append(
            replace(
                panel,
                key=dict(panel.key),
                parts=[PanelPart(panel=panel, figure=lead)],
            )
        )
    added = 0
    for group_index, figures in enumerate(others, start=1):
        matched = [f for f in figures if _agrees(f.figure_key, lead.figure_key)]
        if not matched and figures:
            Log.warn(
                "[compose] group %d has no figure at %s (its first: %s); not drawn here",
                group_index,
                lead.figure_label or "the whole dataset",
                figures[0].figure_label or "-",
                layer=LAYER,
            )
        for figure in matched:
            for part_panel in figure.panels:
                targets = [p for p in panels if _agrees(p.key, part_panel.key)]
                if not targets:
                    # Its own panel (another Panel label, or facet values the
                    # lead does not have).
                    new = replace(
                        part_panel,
                        key={**figure.figure_key, **part_panel.key}
                        if not part_panel.key
                        else dict(part_panel.key),
                        parts=[],
                    )
                    panels.append(new)
                    targets = [new]
                    added += 1
                for target in targets:
                    target.parts.append(PanelPart(panel=part_panel, figure=figure))

    for panel in panels:
        frames = [part.panel.frame for part in panel.parts if len(part.panel.frame)]
        panel.frame = pd.concat(frames, ignore_index=True) if len(frames) > 1 else (
            frames[0] if frames else panel.frame
        )
        limits = [part.panel.y_limits for part in panel.parts]
        panel.y_limits = limits[0]
        for other in limits[1:]:
            panel.y_limits = _union(panel.y_limits, other)
        Log.debug(
            "[compose] figure %s panel %s: parts %s, y %s",
            lead.figure_label or "-",
            panel.title or "-",
            [part.figure.spec.drawn_layer_names for part in panel.parts],
            panel.y_limits,
            layer=LAYER,
        )

    composed = replace(lead, panels=panels)
    if added:
        (
            composed.grid_rows,
            composed.grid_cols,
            composed.row_labels,
            composed.col_labels,
            composed.layout_notes,
        ) = _assign_grid(panels, spec.facet)
    every = [lead, *[part.figure for panel in panels for part in panel.parts]]
    distinct = list({id(f): f for f in every}.values())
    limits = {panel.y_limits for panel in panels}
    composed.y_limits = next(iter(limits)) if len(limits) == 1 else None
    composed.x_order = _ordered_union([f.x_order for f in distinct])
    if all(f.color_factor == lead.color_factor for f in distinct):
        composed.color_order = _ordered_union([f.color_order for f in distinct])
        # Every part paints by the figure's order: a level's palette colour
        # is its position (render.base.palette_for), so two groups each
        # drawing their first layer would otherwise share a colour.
        for figure in distinct:
            figure.color_order = list(composed.color_order or [])
    else:
        # Layers coloured by different keys (a layer's own Colour by): each
        # part keeps its own levels, placed after the last key's in the
        # palette so two keys never share a colour, and the legend's title
        # names every key, like its other blocks ("a / b").
        factors: dict[str, list] = {}
        for figure in distinct:
            if figure.color_factor is not None:
                levels = factors.setdefault(figure.color_factor, [])
                levels.extend(v for v in (figure.color_order or []) if v not in levels)
        total = sum(len(levels) for levels in factors.values())
        starts, at = {}, 0
        for factor, levels in factors.items():
            starts[factor], at = at, at + len(levels)
        for figure in distinct:
            if figure.color_factor is not None:
                figure.color_order = list(factors[figure.color_factor])
                figure.color_offset, figure.color_total = starts[figure.color_factor], total
        Log.info(
            "[compose] figure %s: coloured by %s, palette positions start at %s of %d",
            lead.figure_label or "-", list(factors), starts, total, layer=LAYER,
        )
    composed.labels = replace(
        lead.labels,
        x=_join_titles([f.labels.x for f in distinct]),
        y=_join_titles([f.labels.y for f in distinct]),
        color=_join_titles([f.labels.color for f in distinct]) or lead.labels.color,
    )
    composed.fanout_notes = list(dict.fromkeys(n for f in distinct for n in f.fanout_notes))
    composed.data_warnings = list(dict.fromkeys(w for f in distinct for w in f.data_warnings))
    Log.info(
        "[compose] figure %s: %d panel(s) (%d added), layers %s",
        lead.figure_label or "-",
        len(panels),
        added,
        [name for f in distinct for name in f.spec.drawn_layer_names],
        layer=LAYER,
    )
    return composed


def compose(spec, lead: list[ResolvedPlot], others: list[list[ResolvedPlot]]) -> list[ResolvedPlot]:
    """Every lead figure with the other groups overlaid (module docstring)."""
    with Log.timer("compose", layer=LAYER, extra=f"{1 + len(others)} group(s)"):
        for index, figures in enumerate([lead, *others]):
            Log.info(
                "[compose] group %d %s: %d figure(s), %d panel(s), %d row(s)",
                index,
                figures[0].spec.drawn_layer_names if figures else "-",
                len(figures),
                sum(len(f.panels) for f in figures),
                sum(f.row_count for f in figures),
                layer=LAYER,
            )
        return [compose_figure(figure, others, spec) for figure in lead]
