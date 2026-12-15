"""
Plotly renderer — the interactive path.

Emits a plain ``{"data": [...], "layout": {...}}`` dict rather than a
``plotly.graph_objects.Figure``. That is deliberate: the consumer is plotly.js
running inside a VS Code webview, which wants JSON. Building it directly means
the interactive path needs no plotly Python package at all, keeps the payload
inspectable in tests, and avoids shipping a second figure object across the
JSON-RPC boundary only to serialize it anyway.

``plotly`` remains an optional extra for users who want a Figure in a notebook
(:func:`to_figure`).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
from scistacklog import Log

from ..reduce.bins import RUG_SLOTS
from ..text.figsize import describe_size
from ..text.paper import (
    PAPER,
    describe_paper,
    plotly_axis_style,
    plotly_error_style,
    plotly_layout_style,
)
from ..reduce.resolved import (
    GRID_COLUMN_FACTOR,
    GRID_COLUMNS,
    GRID_ROW_FACTOR,
    GRID_ROWS,
    ResolvedPlot,
)
from ..model.roles import overlay_in_legend
from ..model.spec import BAR_KINDS, PlotKind, is_horizontal
from ..reduce.stacking import stack_bases, stacks
from ..reduce.legendplace import (
    LEGEND_ABOVE,
    LEGEND_AUTO,
    LEGEND_BELOW,
    LEGEND_LEFT,
    LEGEND_RIGHT,
    LEGEND_SIDES,
    is_inside,
    legend_panel_index,
)
from ..reduce.diffbars import (
    LINE_PT,
    PanelFrame,
    carries_difference_bars,
    difference_meta,
    figure_sizes,
    place_figure,
    sibling_floors,
)
from ..text.textsize import sizes_for
from ..reduce.weights import SAMPLE_EDGE_WIDTH, line_weight, mark_weights_meta, sample_weight, spaghetti_weight
from .base import (
    draw_units,
    layer_subsets,
    panel_parts,
    LONE_POINT_MARKER_PT,
    is_lone_point,
    MARK_OFFSET_GROUP,
    axis_sides,
    SAMPLE_ALPHA,
    SAMPLE_EDGE_COLOR,
    series_groups,
    color_groups,
    dash_levels,
    dash_style,
    shaded_color,
    reference_color,
    reference_legend,
    grid_shape,
    univariate_x_range,
    histogram_ticks,
    is_special_bin,
    footnote_text,
    rug_rows,
    SPECIAL_BIN_PATTERN,
    is_categorical_x,
    legend_entry_labels,
    legend_levels,
    colorable,
    palette_for,
    panel_position,
    axis_range,
    fill_alpha,
    panel_y_limits,
    panel_y_title,
    panel_override_meta,
    shares_y_axis,
    shows_legend,
    BracketGeometry,
    GridReach,
    ruled_bracket_depths,
    shows_category_labels,
    shows_x_labels,
    shows_y_labels,
    shows_value_labels,
    sample_hover,
    mark_hover,
    HOVER_SEPARATOR,
    sample_legend_levels,
    sample_dropped_reason,
    sample_positions,
    sample_runs,
    series_runs,
    x_positions,
)

LAYER = "scistackplot"

#: Right margin with no legend in it — just room for the last x tick label.
BARE_RIGHT_MARGIN = 20


def render(
    resolved: ResolvedPlot,
    *,
    decisions: dict | None = None,
    fixed_size_px: tuple[float, float] | None = None,
) -> dict:
    """Build a plotly.js figure dict.

    ``decisions`` (``mpl.layout_decisions``) are applied as they are — see
    :func:`_apply_decisions`. ``fixed_size_px`` draws at that size instead of
    filling the pane.
    """
    # Auto text: the sizes the export's layout chose (decisions), never a
    # second search; undecided, autosize searches at the spec's size.
    from ..text.autosize import apply, settle, text_sizes_meta

    if decisions is not None and decisions.get("auto_text") is not None:
        resolved = apply(resolved, decisions["auto_text"])
    else:
        resolved = settle(resolved)
    with Log.timer("render_plotly", layer=LAYER, extra=str(resolved.kind)):
        n_rows, n_cols = grid_shape(resolved)
        style = resolved.spec.style
        sizes = sizes_for(resolved)
        traces: list[dict] = []
        legend_on = shows_legend(resolved)
        geometry = _bracket_geometry(resolved, decisions)
        frame = _frame(resolved, decisions, fixed_size_px, geometry, legend_on)
        # The export's placement when decided; the preview's estimate otherwise.
        difference, estimated = _difference_placement(resolved, decisions, fixed_size_px, frame)
        panel_axes: dict[int, tuple[str, str]] = {}
        # The same phrase render_matplotlib logs, so preview and export compare.
        Log.debug("preview %s", describe_paper(), layer=LAYER)
        if not legend_on and resolved.encoding.color:
            Log.debug(
                "legend omitted: %d colour level(s) drawn for %r",
                len(legend_levels(resolved)),
                resolved.labels.color,
                layer=LAYER,
            )
        layout: dict[str, Any] = {
            "showlegend": legend_on,
            "legend": {
                "title": {
                    "text": _legend_title(resolved),
                    "font": {"size": sizes.legend_title_for(sizes.legend)},
                },
                "font": {"size": sizes.legend},
                # Stated, not defaulted: outside the plotting area on the right
                # and vertically centred, which is exactly where the matplotlib
                # export puts it. The margin below reserves the room it sits in
                # — at plotly's default right margin the legend was drawn into
                # 20px of space and clipped.
                "x": 1.02,
                "xanchor": "left",
                "y": 0.5,
                "yanchor": "middle",
            },
            # One owner (`_frame`): the legend's room, the bracket rows and
            # the export's measured text reach.
            "margin": dict(frame.margin),
            "hovermode": "closest",
            "annotations": [],
            # The same number as the export's font.size, read as px here. The
            # GUI adds the colour; it must not add a size, or the setting would
            # only be visible after a save.
            "font": {"size": sizes.base, "color": PAPER.text},
            # The export's paper (paper.py): white, a black frame with outward
            # ticks, no grid. Left to plotly.js's defaults the preview drew a
            # grey grid and a zero line and no frame, so it was never the
            # figure a save produces.
            **plotly_layout_style(),
            # The grid shape travels with the figure so the panel can size it:
            # 4 rows of subplots need more height than 1, and only the renderer
            # knows how the panels were laid out. The GUI also reads `rows`/
            # `cols` back as the EFFECTIVE grid — that is how "I set 2 columns"
            # shows the computed row count — and `layout_notes` is how a spilled
            # panel gets told to the user instead of just being logged.
            "meta": {
                "rows": n_rows,
                "cols": n_cols,
                "panels": len(resolved.panels),
                "layout_notes": list(resolved.layout_notes),
                # The factors a y-limit scope may name, AS RESOLVED (promoted
                # or defaulted ones included) — the GUI builds its checkboxes
                # from this, never from `spec.roles`.
                "panel_factors": list(resolved.panel_factors),
                "y_scope": list(resolved.y_scope),
                # The plot's x levels this figure has no data for
                # (ResolvedPlot.missing_x): the GUI offers "Show missing
                # levels" only when this is non-empty, and says which.
                "missing_x": list(resolved.missing_x),
                # The size the SAVED figure will have. The preview fills its
                # pane regardless, so this is how the panel states what the
                # export produces — the same numbers `render_mpl` logs.
                "figure_size": describe_size(style.width, style.height),
                # Every text size as the export resolves it, fixed ones listed —
                # the GUI shows a derived size as the placeholder of its box —
                # plus how auto chose them and the targets (autosize owner).
                "text_sizes": text_sizes_meta(resolved, sizes),
                # Which weight knob applies here and what it resolves to
                # (weights.mark_weights_meta): the GUI shows a knob only when
                # this says so, never by testing the kind itself.
                "mark_weights": mark_weights_meta(resolved),
                # What the Labels section offers (aliases.labelable): the
                # measure and every factor this figure draws as text.
                "labelable": list(resolved.labelable),
                # A datetime y axis: its zone mode, tick format and notes
                # (temporal.TemporalAxis); None for a numeric axis.
                "temporal": (
                    resolved.temporal.to_dict() if resolved.temporal is not None else None
                ),
                # The same for a datetime X axis (an x measure, or a histogram
                # of a datetime).
                "temporal_x": (
                    resolved.temporal_x.to_dict() if resolved.temporal_x is not None else None
                ),
                # A histogram's bins as drawn (bins.BinEdges): the Histogram
                # section shows "12 bins of 0.5" from this, never computes it.
                "bins": resolved.bins.to_dict() if resolved.bins is not None else None,
                # A histogram / KDE rug's darkest count per colour level
                # (bins.rug_tables): the Show sample section's scale note.
                "rug": (
                    {"scale": dict(resolved.rug_scale), "slots": RUG_SLOTS}
                    if resolved.rug_scale
                    else None
                ),
                # A regression's fits per panel (fits.PanelFit), for the
                # Regression section's readout.
                "fits": [
                    {"panel": panel.title, "fits": [fit.to_dict() for fit in panel.fits]}
                    for panel in resolved.panels
                    if panel.fits
                ],
                # What the Colours section offers (base.colorable): every
                # painted level with the colour DRAWN and where it came from.
                "colorable": colorable(resolved),
                # Every faceted panel's facet text, drawn title and range, and
                # its matched override (base.panel_override_meta): the Panels
                # section lists these and never computes them.
                "panel_overrides": panel_override_meta(resolved),
                # Where the logical x / y axes are drawn (base.axis_sides): a
                # horizontal kind's categories are at the left.
                "axis_sides": axis_sides(resolved),
            },
        }
        if resolved.labels.title:
            layout["title"] = {"text": resolved.labels.title, "font": {"size": sizes.title}}

        if resolved.kind in BAR_KINDS:
            # Stated, never inferred — the same rule as `orientation: "v"` on
            # the trace. plotly's defaults happen to agree today, but a figure
            # whose bar layout depends on which defaults the bundled plotly.js
            # ships is a figure that can change without anyone editing it.
            # 0.2 is also exactly what the matplotlib path draws
            # (`mpl._draw_bars`: width = MARK_SPAN = 0.8, one bar per tick).
            #
            # "group" mode would still reserve one slot per colour TRACE at
            # every x — a narrow, off-centre bar wherever only one level has a
            # bar, which since colour became paint is everywhere. Every mark
            # trace therefore shares `offsetgroup` (`_panel_traces`), so the
            # single bar at each position draws full width.
            layout["barmode"] = "group"
            layout["bargap"] = 0.2
            layout["bargroupgap"] = 0.0
        elif resolved.kind is PlotKind.BOX:
            # Same rule as the bars (`mpl._draw_distribution`: box width 0.85
            # of the 0.8 mark span). plotly's default boxmode is "overlay",
            # which would be right for disjoint x sets too, but "group" with
            # one shared `offsetgroup` states the geometry instead of relying
            # on the traces never sharing an x.
            layout["boxmode"] = "group"
            layout["boxgap"] = 0.2
            layout["boxgroupgap"] = 0.15
        elif resolved.kind is PlotKind.VIOLIN:
            # As for boxes; a violin is 0.9 of the mark span on the mpl path.
            layout["violinmode"] = "group"
            layout["violingap"] = 0.2
            layout["violingroupgap"] = 0.1
        elif resolved.kind is PlotKind.HISTOGRAM:
            # Every bar is placed by its own centre, width and base (the bar
            # table, `bins.bin_table`, already dodged and stacked), so plotly
            # must neither group nor stack them again: overlay, no gaps.
            layout["barmode"] = "overlay"
            layout["bargap"] = 0.0

        positions = [
            panel_position(resolved, index) for index in range(len(resolved.panels))
        ]
        seen_legend: set[str] = set()
        # plotly lists legend entries in TRACE order, which is panel order —
        # a level missing from the first panel would be listed late. A rank
        # per entry pins the legend to `legend_entry_labels` instead. Below
        # plotly's default 1000, so dash entries (unranked) follow the colours
        # and the overlay (2000) stays last.
        legend_ranks = (
            {label: rank for rank, label in enumerate(legend_entry_labels(resolved))}
            if legend_on
            else {}
        )
        if legend_ranks:
            Log.debug("preview legend order: %s", list(legend_ranks), layer=LAYER)

        for index, panel in enumerate(resolved.panels):
            row, col = positions[index]
            slot = row * n_cols + col + 1
            x_axis = "x" if slot == 1 else f"x{slot}"
            y_axis = "y" if slot == 1 else f"y{slot}"

            # One part per reduction group (reduce.compose), or the panel
            # itself: each drawn by its own figure, lead group first (lowest).
            # The marks first, in the layer list's order (base.draw_units,
            # the one owner): plotly draws traces in the order given, so the
            # last layer is on top.
            for unit in draw_units(panel, resolved):
                if unit.kind is None:
                    traces.extend(
                        _panel_traces(
                            unit.panel.frame, unit.figure, x_axis, y_axis, seen_legend,
                            legend_on, legend_ranks, panel_key=unit.panel.key,
                        )
                    )
                else:
                    traces.extend(
                        _kind_traces(
                            unit.rows, unit.drawn, unit.kind, x_axis, y_axis, seen_legend,
                            legend_on, legend_ranks, panel_key=unit.panel.key,
                        )
                    )
            for part_panel, part in panel_parts(panel, resolved):
                traces.extend(
                    _sample_traces(part_panel, part, x_axis, y_axis, seen_legend, legend_on)
                )
                traces.extend(_rug_traces(part_panel, part, x_axis, y_axis))
                traces.extend(_fit_traces(part_panel, part, x_axis, y_axis))
                _add_fit_annotations(layout, part_panel, part, x_axis, y_axis)
                _add_reference_shapes(layout, part_panel, part, x_axis, y_axis)
            if is_horizontal(resolved.kind):
                # Difference bars are never drawn on a horizontal kind
                # (diffbars.HORIZONTAL_REASON), so the panel's own limits.
                _add_horizontal_axes(
                    layout, resolved, slot, row, col, n_rows, n_cols, panel, frame.gaps
                )
                _add_y_groups(
                    layout, resolved, row, col, n_rows, n_cols, slot, geometry, frame.gaps
                )
                panel_axes[index] = (x_axis, y_axis)
                continue
            _add_axes(
                layout,
                resolved,
                slot,
                row,
                col,
                n_rows,
                n_cols,
                bottom=shows_x_labels(resolved, row, col),
                leftmost=shows_y_labels(resolved, row, col),
                y_limits=(
                    difference.limits[index]
                    if difference is not None and index in difference.limits
                    else panel_y_limits(resolved, panel)
                ),
                panel=panel,
                gaps=frame.gaps,
            )
            # No panel-title annotation: a facet is named by its y-axis title
            # (base.panel_y_title), which costs the grid no vertical room.
            _add_x_groups(
                layout, resolved, row, col, n_rows, n_cols, slot, geometry, frame.gaps
            )
            panel_axes[index] = (x_axis, y_axis)
            _add_difference_bars(layout, resolved, difference, index, x_axis, y_axis)
            _add_panel_note(layout, resolved, panel, x_axis, y_axis)

        # What Plot Studio's Difference bars section shows and picks from
        # (diffbars.difference_meta); None where the figure cannot carry bars.
        layout["meta"]["difference_bars"] = (
            difference_meta(resolved, difference, panel_axes, estimated=estimated)
            if carries_difference_bars(resolved)
            else None
        )
        # What Plot Studio's Compare section says about the figure as drawn
        # (compare.comparison_meta); None when no comparison applies.
        layout["meta"]["comparison"] = resolved.comparison

        if legend_on and len(dash_levels(resolved)) > 1:
            traces.extend(_dash_legend_traces(resolved))
        if legend_on:
            # Axis lines coloured by their own factor: one entry per level.
            traces.extend(
                {
                    "type": "scatter", "mode": "lines", "x": [None], "y": [None],
                    "name": label, "legendgroup": "reference",
                    "showlegend": True, "line": {"color": color, "width": 1.6, "dash": "dash"},
                }
                for label, color in reference_legend(resolved)
            )
        if legend_on and resolved.shade_label:
            # The gradient shade's one entry ("trial 1 → 5"), after the colours.
            traces.append(
                {
                    "type": "scatter", "mode": "lines", "x": [None], "y": [None],
                    "name": resolved.shade_label, "legendgroup": "shade",
                    "showlegend": True, "line": {"color": "#888888", "width": 2},
                }
            )
        # What each key is doing, in the user's words (role_labels.role_caption):
        # the line under the preview. Preview only; never exported.
        layout["meta"]["caption"] = list(resolved.caption)

        # The font the decisions were measured in (matplotlib's default),
        # so the preview's glyphs are the ones the export was fitted to.
        layout["font"]["family"] = PREVIEW_FONT_FAMILY
        if decisions is not None:
            _apply_decisions(layout, resolved, decisions)
        # After the decisions: the export's place wins over the spec's
        # (an automatic legend it moved below).
        _place_legend(layout, resolved, _legend_where(resolved, decisions), panel_axes)
        width_px = layout.get("width")
        note = footnote_text(resolved, float(width_px) * 0.75 if width_px else 700.0)
        if note:
            # The footnote (base.footnote_text: statistics caption, then the
            # "Not plotted" note): bottom left, below everything, in a margin
            # grown by its own lines.
            size = sizes.legend
            margin = layout.setdefault("margin", {})
            margin["b"] = float(margin.get("b", 0) or 0) + size * (1.7 * (note.count("\n") + 1) + 0.3)
            layout["annotations"].append(
                {
                    "text": _html(note),
                    "xref": "paper",
                    "yref": "paper",
                    "x": 0.0,
                    "y": 0.0,
                    "xanchor": "left",
                    "yanchor": "top",
                    "yshift": -float(margin["b"]) + size * 1.6,
                    "showarrow": False,
                    "font": {"size": size, "color": PAPER.text},
                    "name": "not_plotted_note",
                }
            )
        if fixed_size_px is not None:
            width, height = (round(float(v)) for v in fixed_size_px)
            layout.update(width=width, height=height, autosize=False)
            layout["meta"]["fixed_size"] = [width, height]
        return {"data": traces, "layout": layout}


#: Vertical room, in paper fraction, for one row of nested group labels in the
#: gap between two grid rows (`_gaps`). The brackets themselves are placed in
#: pixels (`base.BracketGeometry`).
X_GROUP_ROW = 0.045

#: Gap left at each end of a bracket rule, in category slots, so adjacent
#: brackets read as separate spans rather than one continuous rule.
X_GROUP_INSET = 0.05


#: Bottom margin with no bracket rows: tick labels and the axis title.
BASE_BOTTOM_MARGIN = 50

#: Clear space kept under the outermost bracket row, in px.
BRACKET_MARGIN_PAD = 8

#: One line of upright text, in multiples of its font size (undecided preview).
UPRIGHT_LINE_HEIGHT = 1.2


def _bracket_geometry(resolved: ResolvedPlot, decisions: dict | None) -> BracketGeometry | None:
    """Where the bracket rows hang (``base.BracketGeometry``), or None when the
    x axis is not nested.

    The export's MEASUREMENT when decisions are given — tick labels rotated to
    45 or 90 degrees reach far deeper than their font size, and only the
    export knows by how much. Undecided (library callers), the ticks are upright
    (``tickangle`` 0), so one line of the tick font below the tick mark is an
    honest estimate.
    """
    plan = resolved.x_plan
    if not plan or not plan.groups:
        return None
    measured = (decisions or {}).get("bracket_geometry")
    if measured is not None:
        Log.debug("preview x brackets from the export: %s", measured.describe(), layer=LAYER)
        return measured
    sizes = sizes_for(resolved)
    if is_horizontal(resolved.kind):
        # Columns left of the y tick labels: as deep as the widest label.
        estimated = BracketGeometry(
            tick_depth_pt=PAPER.tick_length + 3.0
            + _estimated_width_px(plan.tick_labels, sizes.y_ticks),
            row_height_pt=_estimated_width_px([g.label for g in plan.groups], sizes.groups),
        )
        Log.debug(
            "preview y brackets estimated (undecided): %s", estimated.describe(), layer=LAYER
        )
        return estimated
    estimated = BracketGeometry(
        tick_depth_pt=PAPER.tick_length + 3.0 + UPRIGHT_LINE_HEIGHT * sizes.x_ticks,
        row_height_pt=UPRIGHT_LINE_HEIGHT * sizes.groups,
    )
    Log.debug("preview x brackets estimated (undecided): %s", estimated.describe(), layer=LAYER)
    return estimated


#: Width of one character, in multiples of its font size, for the undecided
#: preview's estimate of a label column (the export measures its own).
CHAR_WIDTH_EM = 0.6


def _estimated_width_px(labels, font_px: float) -> float:
    """The widest of ``labels`` at ``font_px``, estimated (undecided preview)."""
    return CHAR_WIDTH_EM * font_px * max((len(str(t)) for t in labels), default=0)


def _left_margin(resolved: ResolvedPlot, geometry: BracketGeometry | None) -> int:
    """The left margin. A horizontal kind's category labels, bracket
    columns and y title sit there (undecided: estimated)."""
    if not is_horizontal(resolved.kind):
        return BASE_LEFT_MARGIN
    sizes = sizes_for(resolved)
    if geometry is not None:
        labels = geometry.bottom_pt(resolved.x_plan.depth)
    else:
        labels = PAPER.tick_length + 3.0 + _estimated_width_px(
            [resolved.text.x_tick(v) for v in resolved.x_order or []], sizes.y_ticks
        )
    title = UPRIGHT_LINE_HEIGHT * sizes.y_label + BRACKET_MARGIN_PAD if resolved.labels.x else 0
    return max(BASE_LEFT_MARGIN, math.ceil(labels + title + BRACKET_MARGIN_PAD))


def _bottom_margin(resolved: ResolvedPlot, geometry: BracketGeometry | None) -> int:
    """The bottom margin, deep enough for every bracket row under the ticks
    (a horizontal kind's brackets are at the left: ``_left_margin``)."""
    if geometry is None or is_horizontal(resolved.kind):
        return BASE_BOTTOM_MARGIN
    needed = geometry.bottom_pt(resolved.x_plan.depth) + BRACKET_MARGIN_PAD
    return max(BASE_BOTTOM_MARGIN, math.ceil(needed))


def _add_x_groups(
    layout,
    resolved,
    row,
    col,
    n_rows,
    n_cols,
    slot,
    geometry: BracketGeometry | None,
    gaps: tuple[float, float] | None = None,
) -> None:
    """Label and bracket each higher x layer beneath the tick labels.

    Horizontally in the panel's OWN x-axis coordinates — category serial
    numbers, which are exactly the indices of ``plan.order`` (the axis states
    that order as ``categoryarray``, and a positional axis puts its levels at
    the same integers). So a bracket moves with the ticks it names when the
    user zooms or pans: plotly clips the rule to the axis range and hides a
    label whose anchor leaves it, just as it drops the ticks. In paper
    coordinates they stayed put, and a zoom onto one pair of bars still showed
    every group's label under it.

    Vertically in PIXELS below the cell's own domain (``geometry``: the export's
    measured tick-label depth, so a rotated tick label pushes them down), so the
    brackets hang below the axis (outside any data range) under the panel they
    describe. A fixed fraction of the figure used to put them on top of 45 and
    90 degree tick labels. 1 pt = 1 px (``PX_PER_IN``).

    Only under panels that show tick labels: repeating "stim | sham" under every
    row of a grid is the same noise ``shows_x_labels`` already suppresses for
    the ticks themselves.
    """
    plan = resolved.x_plan
    if not plan or not plan.groups or geometry is None or not shows_x_labels(resolved, row, col):
        return

    _x0, y0, _cell_width, _cell_height = _cell(row, col, n_rows, n_cols, gaps)
    x_ref = "x" if slot == 1 else f"x{slot}"
    Log.debug(
        "x groups: %d bracket(s) on %s in axis coordinates over %d slot(s)",
        len(plan.groups), x_ref, len(plan.order), layer=LAYER,
    )
    x_axis = layout.get("xaxis" if slot == 1 else f"xaxis{slot}")
    if isinstance(x_axis, dict) and isinstance(x_axis.get("title"), dict):
        # The export's labelpad: the title, when there is one, clears every row.
        x_axis["title"]["standoff"] = geometry.title_pad_pt(plan.depth)

    for group in plan.groups:
        # A leaf at index i spans [i - 0.5, i + 0.5] on the axis.
        left = group.start - 0.5
        right = group.end + 0.5

        layout["annotations"].append(
            {
                # Tagged so `_apply_decisions` can find this bracket label
                # (a valid plotly annotation attribute, used for templates).
                "name": f"{X_GROUP_TAG}:{group.depth}:{group.start}",
                "text": group.label,
                "x": (left + right) / 2.0,
                "y": y0,
                "yshift": -geometry.label_pt(group.depth, plan.depth),
                "xref": x_ref,
                "yref": "paper",
                "showarrow": False,
                # The one owner's bracket size (textsize), which the matplotlib
                # side draws the same label at. It was 0.8 x here and "small"
                # (0.833 x) there: two owners of one number.
                "font": {"size": sizes_for(resolved).groups},
                "xanchor": "center",
                "yanchor": "top",
            }
        )
        if not group.label:
            # A bracket with no label draws no rule: a bare line names nothing.
            continue
        layout.setdefault("shapes", []).append(
            {
                # Same tag as its label, so `_apply_decisions` can drop the
                # rule when the export blanks that label (hide_legend_ticks).
                "name": f"{X_GROUP_TAG}:{group.depth}:{group.start}",
                "type": "line",
                "xref": x_ref,
                "yref": "paper",
                # Pixels from the domain's bottom edge, as the label's yshift.
                "ysizemode": "pixel",
                "yanchor": y0,
                "x0": left + X_GROUP_INSET,
                "x1": right - X_GROUP_INSET,
                "y0": -geometry.rule_pt(group.depth, plan.depth),
                "y1": -geometry.rule_pt(group.depth, plan.depth),
                "line": {"color": "#888888", "width": 1},
            }
        )


def to_figure(resolved: ResolvedPlot):
    """Wrap :func:`render` in a ``plotly.graph_objects.Figure`` (optional extra)."""
    try:
        import plotly.graph_objects as go
    except ImportError as exc:  # pragma: no cover - environment dependent
        raise ImportError(
            "to_figure() needs plotly (pip install scistackplot[interactive]). "
            "render() returns a plain figure dict with no such requirement."
        ) from exc
    return go.Figure(render(resolved))


# ---------------------------------------------------------------------------


def _panel_traces(
    frame: pd.DataFrame,
    resolved: ResolvedPlot,
    x_axis: str,
    y_axis: str,
    seen_legend: set[str],
    legend_on: bool = True,
    legend_ranks: dict[str, int] | None = None,
    panel_key: "dict | None" = None,
) -> list[dict]:
    if frame.empty:
        return []
    traces: list[dict] = []
    # One kind per layer when the layers draw different marks
    # (`render.base.layer_subsets`, shared with matplotlib).
    for kind, rows, drawn in layer_subsets(frame, resolved):
        traces.extend(
            _kind_traces(
                rows, drawn, kind, x_axis, y_axis, seen_legend, legend_on, legend_ranks,
                panel_key=panel_key,
            )
        )
    return traces


def _kind_traces(
    frame: pd.DataFrame,
    resolved: ResolvedPlot,
    kind: PlotKind,
    x_axis: str,
    y_axis: str,
    seen_legend: set[str],
    legend_on: bool = True,
    legend_ranks: dict[str, int] | None = None,
    panel_key: "dict | None" = None,
) -> list[dict]:
    """``frame``'s traces drawn as ``kind``. ``panel_key`` is the panel's
    own keys (``Panel.key``), named in each mark's tooltip
    (``render.base.mark_hover``)."""
    encoding = resolved.encoding
    traces: list[dict] = []

    if kind is PlotKind.HEATMAP:
        matrix = np.asarray(frame[encoding.z].iloc[0], dtype=float)
        trace = {
            "type": "heatmap",
            # NaN (a grid pair with no data) is drawn blank, as in matplotlib.
            "z": [[None if np.isnan(v) else float(v) for v in row] for row in matrix],
            "xaxis": x_axis,
            "yaxis": y_axis,
            "colorscale": "Viridis",
        }
        if GRID_COLUMNS in frame.columns:
            # A grid heatmap (`reduce._grid_frame`): the levels label the
            # cells, row 0 at the bottom as matplotlib draws it.
            text = resolved.text
            columns, rows = frame[GRID_COLUMN_FACTOR].iloc[0], frame[GRID_ROW_FACTOR].iloc[0]
            trace["x"] = [text.level(columns, v) for v in frame[GRID_COLUMNS].iloc[0]]
            trace["y"] = [text.level(rows, v) for v in frame[GRID_ROWS].iloc[0]]
            trace["colorbar"] = {"title": {"text": resolved.labels.z}}
        return [trace]

    # Stacked bars (`stacking`): one base per row, read per colour trace.
    stacked = kind in BAR_KINDS and stacks(resolved.spec, kind)
    stack_base = (
        pd.Series(
            stack_bases(frame, encoding.x, encoding.y, encoding.color, resolved.color_order),
            index=frame.index,
        )
        if stacked
        else None
    )

    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        color = palette_for(resolved, level, index)
        label = resolved.text.color_level(level) if level is not None else resolved.labels.y
        show_legend = legend_on and level is not None and label not in seen_legend
        if show_legend:
            seen_legend.add(label)

        base = {
            "name": label,
            "legendgroup": label,
            "showlegend": show_legend,
            "xaxis": x_axis,
            "yaxis": y_axis,
        }
        if legend_ranks and label in legend_ranks:
            base["legendrank"] = legend_ranks[label]
        if _positional_x(resolved):
            # A linear axis of level indices (see `_positional_x`): every mark
            # is placed by index so the overlay can shift beside it, and the
            # hover names the level the index stands for.
            positions, _ = x_positions(subset[encoding.x], resolved)
            x_values = [None if np.isnan(v) else float(v) for v in positions]
            hover = _level_hover(subset, resolved, base, panel_key)
        else:
            x_values = _values(subset[encoding.x])
            hover = {}

        if kind is PlotKind.HISTOGRAM:
            from ..reduce.bins import EDGE_COLOR, EDGE_WIDTH
            from ..reduce.resolved import BIN_KIND, BIN_LABEL, COUNT, X_HIGH, X_LOW, Y_BASE

            lows = subset[X_LOW].to_numpy(dtype=float)
            highs = subset[X_HIGH].to_numpy(dtype=float)
            bases = subset[Y_BASE].to_numpy(dtype=float)
            tops = subset[encoding.y].to_numpy(dtype=float)
            traces.append(
                {
                    **base,
                    "type": "bar",
                    "orientation": "v",
                    "x": ((lows + highs) / 2.0).tolist(),
                    # Widths in axis units (ms on a date axis), stated per bar.
                    "width": (highs - lows).tolist(),
                    "base": bases.tolist(),
                    "y": (tops - bases).tolist(),
                    "marker": {
                        "color": color,
                        "opacity": fill_alpha(kind, resolved.spec.style),
                        "line": {"color": EDGE_COLOR, "width": EDGE_WIDTH},
                    },
                    # The bin's centre (the axis formats it, dates included),
                    # its height and its raw count.
                    "customdata": subset[COUNT].to_numpy(dtype=float).tolist(),
                    "hovertemplate": (
                        f"%{{x}}<br>{resolved.labels.y}: %{{y}}<br>n = %{{customdata}}"
                        "<extra>%{fullData.name}</extra>"
                    ),
                }
            )
            if histogram_ticks(resolved) is not None and BIN_KIND in subset.columns:
                # Special slots (never on a date axis, `bins.special_arguments`):
                # hatched, and the hover names the slot ("= 0", "NaN") or the
                # regular bin's range, not a centre number that means nothing
                # left or right of the range.
                special = [is_special_bin(k) for k in subset[BIN_KIND]]
                names = [
                    label if flag else f"{lo:g} to {hi:g}"
                    for label, flag, lo, hi in zip(
                        subset[BIN_LABEL], special, lows, highs, strict=True
                    )
                ]
                trace = traces[-1]
                trace["marker"]["pattern"] = {"shape": [SPECIAL_BIN_PATTERN if flag else "" for flag in special]}
                trace["customdata"] = [
                    [count, name] for count, name in zip(trace["customdata"], names, strict=True)
                ]
                trace["hovertemplate"] = (
                    f"%{{customdata[1]}}<br>{resolved.labels.y}: %{{y}}"
                    "<br>n = %{customdata[0]}<extra>%{fullData.name}</extra>"
                )
        elif kind is PlotKind.KDE:
            from ..reduce.kde import LINE_WIDTH
            from ..reduce.resolved import COUNT

            # The curve table (`kde.curve_table`): one curve per colour level,
            # filled to zero when `KdeOptions.fill`; points 1 pt = 1 px.
            trace = {
                **base,
                "type": "scatter",
                "mode": "lines",
                "x": x_values,
                "y": _values(subset[encoding.y]),
                "line": {"color": color, "width": LINE_WIDTH},
                "customdata": subset[COUNT].to_numpy(dtype=float).tolist(),
                "hovertemplate": (
                    f"%{{x}}<br>{resolved.labels.y}: %{{y:.4g}}<br>n = %{{customdata}}"
                    "<extra>%{fullData.name}</extra>"
                ),
            }
            if resolved.spec.kde.fill:
                trace["fill"] = "tozeroy"
                trace["fillcolor"] = _rgba(color, fill_alpha(kind, resolved.spec.style))
            traces.append(trace)
        elif kind in (PlotKind.POINT, PlotKind.SCATTER, PlotKind.STRIP, PlotKind.REGRESSION):
            traces.append(
                {
                    **base,
                    "type": "scatter",
                    "mode": "markers",
                    "x": x_values,
                    "y": _values(subset[encoding.y]),
                    "marker": {"color": color, "size": 8, "opacity": resolved.spec.style.alpha},
                    **hover,
                }
            )
        elif kind is PlotKind.SPAGHETTI:
            traces.extend(_spaghetti_traces(subset, resolved, base, color, panel_key))
        elif kind in (PlotKind.LINE, PlotKind.CONNECTED):
            traces.extend(
                _line_traces(subset, resolved, base, color, markers=kind is PlotKind.CONNECTED, panel_key=panel_key)
            )
        elif kind is PlotKind.BAND:
            traces.extend(_band_traces(subset, resolved, base, color, panel_key))
        elif kind in BAR_KINDS:
            error = None
            if encoding.has_error and not stacked:
                centre = np.asarray(_values(subset[encoding.y]), dtype=float)
                error = {
                    "type": "data",
                    "symmetric": False,
                    "array": (
                        np.asarray(_values(subset[encoding.y_high]), dtype=float) - centre
                    ).tolist(),
                    "arrayminus": (
                        centre - np.asarray(_values(subset[encoding.y_low]), dtype=float)
                    ).tolist(),
                    # The export's error-bar ink and caps (paper.py).
                    **plotly_error_style(),
                }
            # A horizontal bar is the same trace turned: positions on y,
            # values on x, the error bar along x (spec.is_horizontal).
            horizontal = is_horizontal(kind)
            positions_key, values_key = ("y", "x") if horizontal else ("x", "y")
            traces.append(
                {
                    **base,
                    "type": "bar",
                    # Stated, never inferred: plotly picks an orientation from
                    # which of x/y it recognises, so a panel whose x came out
                    # numeric could silently draw sideways.
                    "orientation": "h" if horizontal else "v",
                    # One slot for every colour trace: colour is paint, each
                    # level has its own x, nothing dodges (see `render`).
                    "offsetgroup": MARK_OFFSET_GROUP,
                    positions_key: x_values,
                    values_key: _values(subset[encoding.y]),
                    # The fill opacity every side shares (base.fill_alpha); on
                    # the marker, so the error bars stay opaque as in matplotlib.
                    "marker": {"color": color, "opacity": fill_alpha(kind, resolved.spec.style)},
                    **({f"error_{values_key}": error} if error else {}),
                    **(
                        {"base": stack_base.loc[subset.index].to_numpy(dtype=float).tolist()}
                        if stack_base is not None
                        else {}
                    ),
                    **hover,
                }
            )
        elif kind in (PlotKind.BOX, PlotKind.VIOLIN):
            traces.append(
                {
                    **base,
                    "type": "box" if kind is PlotKind.BOX else "violin",
                    "orientation": "v",  # see the bar trace above
                    "offsetgroup": MARK_OFFSET_GROUP,
                    "x": x_values,
                    "y": _values(subset[encoding.y]),
                    "marker": {"color": color},
                    "line": {"color": color},
                    # Stated: plotly's own default fill is half-transparent.
                    "fillcolor": _rgba(color, fill_alpha(kind, resolved.spec.style)),
                    "boxpoints": "outliers" if kind is PlotKind.BOX else None,
                    # A violin spans exactly its data, as matplotlib's does.
                    # plotly's default ("soft") runs the KDE two bandwidths
                    # past the extremes — tails the y limits, computed from the
                    # data, would clip.
                    **({"spanmode": "hard"} if kind is PlotKind.VIOLIN else {}),
                }
            )

    return traces


def _fit_colour(resolved: ResolvedPlot, fit) -> str:
    order = [str(v) for v in (resolved.color_order or [])]
    index = order.index(str(fit.level)) if fit.level is not None and str(fit.level) in order else 0
    return palette_for(resolved, fit.level, index)


def _fit_traces(panel, resolved: ResolvedPlot, x_axis: str, y_axis: str) -> list[dict]:
    """A regression panel's fitted lines and bands (``Panel.fits``), the
    traces ``mpl._draw_fits`` draws as lines and ``fill_between``."""
    from ..reduce.fits import BAND_ALPHA, FIT_LINE_WIDTH, drawn

    if resolved.kind is not PlotKind.REGRESSION or not panel.fits:
        return []
    options = resolved.spec.regression
    traces: list[dict] = []
    for fit in drawn(panel.fits):
        color = _fit_colour(resolved, fit)
        common = {"xaxis": x_axis, "yaxis": y_axis, "showlegend": False, "hoverinfo": "skip"}
        if options.ci_band and fit.low is not None:
            traces.append(
                {
                    **common,
                    "type": "scatter",
                    "mode": "lines",
                    "x": [*fit.xs, *reversed(fit.xs)],
                    "y": [*fit.high, *reversed(fit.low)],
                    "fill": "toself",
                    "fillcolor": _rgba(color, BAND_ALPHA),
                    "line": {"width": 0},
                }
            )
        if options.fit_line:
            traces.append(
                {
                    **common,
                    "type": "scatter",
                    "mode": "lines",
                    "x": list(fit.xs),
                    "y": list(fit.ys),
                    "line": {"color": color, "width": FIT_LINE_WIDTH},
                    "hoverinfo": "text",
                    "text": [fit.text] * len(fit.xs),
                }
            )
    return traces


def _add_fit_annotations(layout: dict, panel, resolved: ResolvedPlot, x_axis: str, y_axis: str) -> None:
    """The R² / p text at the panel's corner, in points-as-px at the
    export's size (1 pt = 1 px), the offsets ``mpl._draw_fits`` uses."""
    from ..reduce.fits import annotation_offsets, corner, drawn

    if resolved.kind is not PlotKind.REGRESSION or not resolved.spec.regression.show_stats:
        return
    visible = drawn(panel.fits)
    if not visible:
        return
    where = corner(resolved.spec.regression)
    font = sizes_for(resolved).legend
    for index, fit in enumerate(visible):
        dx, dy = annotation_offsets(index, len(visible), font, where)
        layout["annotations"].append(
            {
                "text": _html(fit.text),
                "xref": f"{x_axis} domain",
                "yref": f"{y_axis} domain",
                "x": where.x,
                "y": where.y,
                "xanchor": where.ha,
                "yanchor": where.va,
                "xshift": dx,
                "yshift": dy,
                "showarrow": False,
                "font": {"size": font, "color": _fit_colour(resolved, fit)},
                "name": FIT_TEXT_TAG,
            }
        )


#: Names a regression annotation among the layout's annotations.
FIT_TEXT_TAG = "fit-annotation"


def _positional_x(resolved: ResolvedPlot) -> bool:
    """Whether this figure's x axis is drawn as NUMERIC positions of its levels.

    SPAGHETTI shifts each series a fraction of a tick sideways
    (``ResolvedPlot.series_offsets``), and a "Show sample" overlay shifts its
    points beside their marks (``sample_offsets``) and may join them
    with lines. plotly's category axis cannot take either: a number in a
    category trace is stringified and becomes a NEW category, so ``1.15``
    would draw as its own tick. The axis is therefore linear, with the levels'
    indices as ``tickvals`` and their labels as ``ticktext``, and an explicit
    ``range`` of ``[-0.5, n - 0.5]`` — the range a category axis has by
    default, which is also the geometry :func:`_add_x_groups` assumes when it
    places brackets at ``i / n``. The marks (bars, boxes) are placed by index
    too, one per position, exactly as on a category axis.

    A horizontal kind (``spec.is_horizontal``) is always positional: its
    category axis is the screen's y, drawn reversed (first level at the
    top), and the export's fitted labels and drawn ticks then carry over as
    ``tickvals`` / ``ticktext`` at the very positions matplotlib used.
    """
    return (
        resolved.kind is PlotKind.SPAGHETTI
        or bool(resolved.sample_shown)
        or is_horizontal(resolved.kind)
    ) and is_categorical_x(resolved)


def _level_hover(subset, resolved: ResolvedPlot, base: dict, panel_key: "dict | None" = None) -> dict:
    """Hover text naming the LEVEL for a mark drawn at an index position —
    a nested leaf as ``group=stim; phase=pre`` (``render.base.mark_hover``,
    the owner of a tooltip's key text) — so the hover never shows the index.

    Carried in ``customdata``, never ``text``: plotly PAINTS a bar trace's
    ``text`` onto the bars (``textposition`` defaults to ``auto``), so a
    hover-only string in ``text`` labelled every bar the moment the axis
    turned positional under a "Show sample" overlay. ``customdata`` is
    hover-only for every trace type.
    """
    labels = [
        mark_hover(resolved, panel_key=panel_key, x=v) for v in subset[resolved.encoding.x].to_numpy()
    ]
    return {
        "customdata": labels,
        "hovertemplate": "%{customdata}<br>" + _value_hover(resolved)
        + "<extra>" + str(base["name"]) + "</extra>",
    }


def _value_hover(resolved: ResolvedPlot) -> str:
    """The hover placeholder of the VALUE: ``%{y}``, or ``%{x}`` on a
    horizontal kind, whose values run along x (``spec.is_horizontal``)."""
    return "%{x}" if is_horizontal(resolved.kind) else "%{y}"


def _legend_title(resolved: ResolvedPlot) -> str:
    """The marks' colour key, and the overlay's own colour key when its
    levels are listed too — the same ``a / b`` title ``mpl._apply_legend``
    writes."""
    blocks = (
        resolved.labels.color,
        resolved.labels.sample if len(sample_legend_levels(resolved)) > 1 else None,
    )
    return " / ".join(t for t in blocks if t)


def _rug_traces(panel, resolved: ResolvedPlot, x_axis: str, y_axis: str) -> list[dict]:
    """A histogram / KDE "Show sample": one tick per value along the bottom,
    one row per colour level, shaded by crowding (``base.rug_rows``, the
    reader matplotlib shares). One ``lines`` trace per (row, shade) — the
    ticks as segments split by gaps, at most ``bins.RUG_SHADES`` traces a
    row — placed in data units from the row's axes fraction of the panel's
    own y range, plus one invisible markers trace a row for the hover
    (value and how many values share its slot)."""
    from ..reduce.bins import RUG_LINE_WIDTH

    rows = rug_rows(panel, resolved)
    limits = panel_y_limits(resolved, panel)
    if not rows or not limits:
        return []
    low, high = limits
    traces: list[dict] = []
    for row in rows:
        y0 = low + row.y0 * (high - low)
        y1 = low + row.y1 * (high - low)
        by_shade: dict[int, tuple[str, list[float]]] = {}
        for x, colour, shade in zip(row.xs, row.colors, row.shades, strict=True):
            by_shade.setdefault(shade, (colour, []))[1].append(x)
        for shade in sorted(by_shade):
            colour, xs = by_shade[shade]
            traces.append(
                {
                    "type": "scatter",
                    "mode": "lines",
                    "x": [v for x in xs for v in (x, x, None)],
                    "y": [v for _ in xs for v in (y0, y1, None)],
                    "line": {"color": colour, "width": RUG_LINE_WIDTH},
                    "xaxis": x_axis,
                    "yaxis": y_axis,
                    "hoverinfo": "skip",
                    "showlegend": False,
                    "name": "rug",
                }
            )
        level = f"{resolved.text.color_level(row.level)}: " if row.level is not None else ""
        traces.append(
            {
                "type": "scatter",
                "mode": "markers",
                "x": row.xs,
                "y": [(y0 + y1) / 2.0] * len(row.xs),
                "marker": {"size": 6, "opacity": 0},
                "customdata": [[v, c] for v, c in zip(row.values, row.counts, strict=True)],
                "hovertemplate": (
                    f"{level}%{{customdata[0]:.6g}}<br>%{{customdata[1]}} value(s) in "
                    f"this 1/{RUG_SLOTS} of the axis<extra>rug</extra>"
                ),
                "xaxis": x_axis,
                "yaxis": y_axis,
                "showlegend": False,
                "name": "rug",
            }
        )
    return traces


def _sample_traces(
    panel,
    resolved: ResolvedPlot,
    x_axis: str,
    y_axis: str,
    seen_legend: set[str] | None = None,
    legend_on: bool = True,
) -> list[dict]:
    """The "Show sample" overlay for one panel: markers, or lines+markers when
    joined, placed by ``base.sample_positions`` on the marks they belong to
    (the same arithmetic ``mpl._draw_sample`` uses).

    Runs and paint are ``base.sample_runs``. In the mark's colour the points
    are never in the legend, and ``legendgroup`` ties a run to its colour
    level so hiding a level hides its points too; a run that crosses the
    marks' colours (neutral line, each marker its own mark's colour) has no
    one level and joins the y label's group.
    With the overlay's own colour (``ResolvedPlot.sample_color``) each level
    gets ONE legend entry (the first trace that draws it, figure-wide via
    ``seen_legend``) and its own ``sample:`` legend group, so clicking a
    subject hides that subject's points and lines in every panel.
    """
    sample = getattr(panel, "sample", None)
    if sample is None or sample.empty or sample_dropped_reason(panel, resolved):
        return []
    seen = seen_legend if seen_legend is not None else set()
    own_color = bool(resolved.sample_color)
    # Listed only when the one rule says so (roles.overlay_in_legend).
    listed = overlay_in_legend(resolved.spec, resolved.sample_color)
    weight = sample_weight(resolved.spec.style)
    traces: list[dict] = []
    # Lone points (not joined: a points-only overlay, or a one-point run)
    # of one legend group and colour share ONE markers trace — one trace per
    # run was ~1400 traces when the innermost tick is a between-subject
    # factor (scistack.log 2026-10-15), each one an SVG group in the browser.
    # Same points, same legend group (hiding a level still hides them).
    lone: dict[tuple[str, str], dict] = {}
    runs = sample_runs(sample, resolved)
    for run in runs:
        level, rows, identity = run.level, run.rows, run.identity
        # The overlay's own colour key when it has one, else the mark's
        # colour — none when the run crosses the marks' colours.
        label = (
            (resolved.text.sample_level(level) if own_color else resolved.text.color_level(level))
            if level is not None
            else resolved.labels.y
        )
        legend_group = f"sample:{label}" if own_color else label
        positions = sample_positions(rows, resolved, identity)
        order = np.argsort(positions, kind="stable")
        hover = sample_hover(rows, resolved)
        levels = [
            mark_hover(resolved, panel_key=panel.key, x=v) for v in rows[resolved.encoding.x].to_numpy()
        ]
        xs = [None if np.isnan(v) else float(v) for v in positions[order]]
        ys = _values(rows[resolved.encoding.y].iloc[order])
        if is_horizontal(resolved.kind):
            # Positions down the y axis, values along x (spec.is_horizontal).
            xs, ys = ys, xs
        custom = [
            HOVER_SEPARATOR.join(part for part in (levels[i], hover[i]) if part) for i in order
        ]
        name = label if own_color else (str(identity) if identity is not None else label)
        joined_run = resolved.sample_join and len(rows) > 1
        batch = lone.get((legend_group, run.line_color)) if not joined_run and run.uniform else None
        if batch is not None:
            batch["x"].extend(xs)
            batch["y"].extend(ys)
            batch["customdata"].extend(custom)
            if batch["name"] != name:
                # Several identities in one trace: name the trace by its level.
                batch["name"] = label
            continue
        show_legend = listed and legend_on and legend_group not in seen
        if show_legend:
            seen.add(legend_group)
        traces.append(
            {
                "type": "scatter",
                "mode": "lines+markers" if joined_run else "markers",
                "name": name,
                "legendgroup": legend_group,
                "showlegend": show_legend,
                # After every mark entry whatever panel first drew it.
                "legendrank": 2000,
                "xaxis": x_axis,
                "yaxis": y_axis,
                "x": xs,
                "y": ys,
                "marker": {
                    # One colour, or each point its own mark's when the
                    # run crosses the marks' colours (base.sample_runs).
                    "color": run.line_color
                    if run.uniform
                    else [run.point_colors[i] for i in order],
                    "size": weight.marker_px,
                    "line": {"color": SAMPLE_EDGE_COLOR, "width": SAMPLE_EDGE_WIDTH},
                },
                "line": {"color": run.line_color, "width": weight.line_pt},
                "opacity": SAMPLE_ALPHA,
                # Hover-only (see `_level_hover` on why not `text`).
                "customdata": custom,
                "hovertemplate": (
                    "%{customdata}<br>" + _value_hover(resolved) + "<extra>" + label + "</extra>"
                ),
            }
        )
        if not joined_run and run.uniform:
            lone[(legend_group, run.line_color)] = traces[-1]
    # The one line that tells "no lines" apart: joined runs vs one-point runs
    # (a run is one identity inside one bracket — base.sample_runs — never
    # split by the marks' colour), and what decided the join.
    joined = sum(1 for t in traces if t["mode"] == "lines+markers")
    Log.debug(
        "sample overlay panel %s: %d run(s) as %d trace(s), %d joined, %d single-point; "
        "join=%s (%s), own colour=%r, mark colour=%r",
        panel.title or "unfaceted",
        len(runs),
        len(traces),
        joined,
        sum(1 for run in runs if len(run.rows) == 1),
        resolved.sample_join,
        resolved.sample_join_reason,
        resolved.sample_color,
        resolved.encoding.color,
        layer=LAYER,
    )
    return traces


def _x_ticks(resolved: ResolvedPlot) -> dict:
    """Explicit tick placement for an x axis that needs it (else nothing).

    A nested axis is keyed by composed leaf keys the user must never see; the
    ticks show the innermost layer's value, with the layers above it drawn as
    brackets (see :func:`_add_x_groups`). Spacer positions get no tick.

    A positional axis (:func:`_positional_x`) places the same ticks at the
    levels' integer indices and pins the range a category axis would have had,
    so the brackets' ``i / n`` arithmetic still lands under the right leaves.
    """
    plan = resolved.x_plan
    if _positional_x(resolved):
        order = list(plan.order) if plan else [str(v) for v in resolved.x_order or []]
        labels = (
            list(plan.tick_labels)
            if plan
            else [resolved.text.x_tick(v) for v in resolved.x_order or []]
        )
        return {
            "tickmode": "array",
            "tickvals": list(range(len(order))),
            "ticktext": labels,
            "range": [-0.5, len(order) - 0.5],
        }
    if plan:
        return {
            "tickmode": "array",
            "tickvals": list(plan.order),
            "ticktext": list(plan.tick_labels),
        }
    if is_categorical_x(resolved):
        # A plain category axis names its ticks by the category VALUES, which
        # stay raw (the traces are placed by them). Aliased text, when any
        # tick reads differently, goes on as ticktext over those same values.
        order = [str(v) for v in resolved.x_order or []]
        labels = [resolved.text.x_tick(v) for v in resolved.x_order or []]
        if labels != order:
            return {"tickmode": "array", "tickvals": order, "ticktext": labels}
    return {}


def _spaghetti_traces(subset, resolved, base, color, panel_key=None) -> list[dict]:
    """Markers + one polyline per series per bracket (``base.series_runs``),
    at index-plus-offset positions.

    Same placement as ``mpl._draw_spaghetti``: tick index from ``x_order``,
    plus the figure-wide per-series offset, sorted by position so a line runs
    left to right whatever order the rows arrived in.
    """
    encoding = resolved.encoding
    offsets = resolved.series_offsets or {}
    weight = spaghetti_weight(resolved.spec.style)

    traces = []
    for position, (series_id, rows) in enumerate(series_runs(subset, resolved)):
        positions, _ = x_positions(rows[encoding.x], resolved)
        positions = positions + offsets.get(str(series_id), 0.0)
        order = np.argsort(positions, kind="stable")
        # A nested axis keys rows by a composed leaf; show it as "stim · pre".
        labels = [
            mark_hover(resolved, panel_key=panel_key, x=v, series_id=series_id)
            for v in rows[encoding.x].to_numpy()[order]
        ]
        traces.append(
            {
                **base,
                "showlegend": base["showlegend"] and position == 0,
                "type": "scatter",
                "mode": "lines+markers",
                "x": [None if np.isnan(v) else float(v) for v in positions[order]],
                "y": _values(rows[encoding.y].iloc[order]),
                "line": {"color": color, "width": weight.line_pt},
                "marker": {"color": color, "size": weight.marker_px},
                "opacity": resolved.spec.style.alpha,
                # The axis shows level labels, but the x values are indices;
                # hover names the level and the series so neither is lost.
                # Hover-only (see `_level_hover` on why not `text`).
                "customdata": labels,
                "hovertemplate": "%{customdata}<br>%{y}<extra>" + str(base["name"]) + "</extra>",
            }
        )
    return traces


def _add_reference_shapes(layout, panel, resolved, x_axis: str, y_axis: str) -> None:
    """Axis lines from scalar variables (``Panel.references``) as layout
    shapes on this panel's axes, spanning the other axis's domain — the
    matplotlib side's ``axvline`` / ``axhline`` / span. Named
    ``reference:`` and ``reference-band:`` so tests and templates find them."""
    from ..reduce.reference import BAND_ALPHA

    if not panel.references:
        return
    shapes = layout.setdefault("shapes", [])
    for index, mark in enumerate(panel.references):
        color = reference_color(resolved, mark)
        if mark.axis == "x":
            place = {"xref": x_axis, "yref": f"{y_axis} domain", "y0": 0, "y1": 1}
            at = lambda a, b: {"x0": a, "x1": b}  # noqa: E731
        else:
            place = {"yref": y_axis, "xref": f"{x_axis} domain", "x0": 0, "x1": 1}
            at = lambda a, b: {"y0": a, "y1": b}  # noqa: E731
        if mark.low is not None and mark.high is not None and mark.high > mark.low:
            shapes.append(
                {
                    "name": f"reference-band:{mark.variable}:{index}",
                    "type": "rect", **place, **at(mark.low, mark.high),
                    "fillcolor": color,
                    "opacity": mark.opacity if mark.span and mark.opacity is not None else BAND_ALPHA,
                    "line": {"width": 0}, "layer": "below",
                }
            )
        if mark.span:
            continue  # a shaded region has no line of its own
        shapes.append(
            {
                "name": f"reference:{mark.variable}:{index}",
                "type": "line", **place, **at(mark.value, mark.value),
                "line": {"color": color, "width": 1.6, "dash": "dash"},
            }
        )


def _line_traces(subset, resolved, base, color, *, markers: bool = False, panel_key=None) -> list[dict]:
    """One trace per polyline; only the first carries the legend entry. An
    uncoloured grouping layer is told apart by dash style (``dash_style``),
    the same style in every panel and colour."""
    encoding = resolved.encoding
    weight = line_weight(resolved.spec.style)
    traces = []
    for position, (series_id, rows) in enumerate(series_groups(subset, resolved)):
        ys = _values(rows[encoding.y])
        # A one-point series has no segment to draw (render.base.is_lone_point).
        lone = is_lone_point(ys)
        # A gradient shade lightens each series of a colour (render.base).
        drawn = shaded_color(resolved, rows, color)
        traces.append(
            {
                **base,
                "showlegend": base["showlegend"] and position == 0,
                "type": "scatter",
                "mode": "lines+markers" if (lone or markers) else "lines",
                **(
                    # pt -> px at 96 dpi, the same marker as the matplotlib preview.
                    {"marker": {"color": drawn, "size": (weight.marker_pt if markers else LONE_POINT_MARKER_PT) * 4 / 3}}
                    if (lone or markers)
                    else {}
                ),
                "x": _values(rows[encoding.x]),
                "y": ys,
                "line": {"color": drawn, "width": weight.line_pt, "dash": dash_style(resolved, rows)},
                "opacity": resolved.spec.style.alpha,
                # Which line this is, each key named (render.base.mark_hover).
                "hovertext": mark_hover(resolved, panel_key=panel_key, series_id=series_id) or None,
            }
        )
    return traces


def _band_traces(subset, resolved, base, color, panel_key=None) -> list[dict]:
    """One band per series (an uncoloured grouping layer), each its own fill
    and a centre line in that series' dash style; the first carries the
    legend entry."""
    encoding = resolved.encoding
    traces = []
    for position, (series_id, rows) in enumerate(series_groups(subset, resolved)):
        x_values = _values(rows[encoding.x])
        if encoding.has_error:
            traces.append(
                {
                    **base,
                    "showlegend": False,
                    "type": "scatter",
                    "mode": "lines",
                    "x": x_values + x_values[::-1],
                    "y": _values(rows[encoding.y_high]) + _values(rows[encoding.y_low])[::-1],
                    "fill": "toself",
                    "fillcolor": _rgba(color, 0.22),
                    "line": {"width": 0},
                    "hoverinfo": "skip",
                }
            )
        traces.append(
            {
                **base,
                "showlegend": base["showlegend"] and position == 0,
                "type": "scatter",
                "mode": "lines",
                "x": x_values,
                "y": _values(rows[encoding.y]),
                "line": {"color": color, "width": 2, "dash": dash_style(resolved, rows)},
                # Which line this is, each key named (render.base.mark_hover).
                "hovertext": mark_hover(resolved, panel_key=panel_key, series_id=series_id) or None,
            }
        )
    return traces


def _dash_legend_traces(resolved) -> list[dict]:
    """One empty trace per dash id so the legend lists the dash styles — in
    neutral grey, since the style is what they tell apart. Their own legend
    group, after the colour entries."""
    return [
        {
            "name": resolved.text.dash_id(sid),
            "legendgroup": f"dash:{sid}",
            "showlegend": True,
            "type": "scatter",
            "mode": "lines",
            "x": [None],
            "y": [None],
            "hoverinfo": "skip",
            "line": {"color": "#555555", "width": 2, "dash": resolved.dash_styles[sid]},
        }
        for sid in dash_levels(resolved)
    ]


def _add_axes(
    layout,
    resolved,
    slot,
    row,
    col,
    n_rows,
    n_cols,
    *,
    bottom: bool = True,
    leftmost: bool = True,
    y_limits: tuple[float, float] | None = None,
    panel=None,
    gaps: tuple[float, float] | None = None,
) -> None:
    x_key = "xaxis" if slot == 1 else f"xaxis{slot}"
    y_key = "yaxis" if slot == 1 else f"yaxis{slot}"
    x_anchor = "y" if slot == 1 else f"y{slot}"
    y_anchor = "x" if slot == 1 else f"x{slot}"

    x0, y0, cell_width, cell_height = _cell(row, col, n_rows, n_cols, gaps)
    sizes = sizes_for(resolved)

    layout[x_key] = {
        **plotly_axis_style(),
        "domain": [x0, x0 + cell_width],
        "anchor": x_anchor,
        # Tick labels and the axis title share ONE rule (base.shows_x_labels).
        "showticklabels": bottom,
        "title": {
            "text": resolved.labels.x if bottom else "",
            "font": {"size": sizes.x_label},
        },
        # The fitted size replaces this when decisions are applied.
        "tickfont": {"size": sizes.x_ticks},
        # A nested axis is keyed by composed leaf keys the user must never see;
        # the ticks show the innermost layer's value, with the layers above it
        # drawn as brackets (see _add_x_groups). Spacer positions get no tick.
        # A positional axis (_positional_x) says the same thing in indices:
        # its traces carry level INDICES plus a fractional offset, so the ticks
        # are placed at the integers and named from the plan or the order.
        **_x_ticks(resolved),
        # The category order, STATED. Left unsaid, plotly orders a categorical
        # axis by first appearance in the traces, and the trace order is
        # whatever `_summarize(..., sort=False)` left behind — i.e. database row
        # order. Three things follow from saying it instead:
        #
        #  * the declared level order (`[schema_keys]` -> ScidbSource._ordered
        #    -> FactorInfo.levels -> x_order) actually reaches the figure. It
        #    did not before, for a flat axis as much as a nested one;
        #  * SPACER categories get positions. They hold no data by construction
        #    (xaxis.SPACER_PREFIX), so they appear in no trace and plotly never
        #    learned they existed — which is why a nested axis drew as one
        #    undifferentiated run of bars with no gap between groups;
        #  * `_add_x_groups` places its brackets at `group.start /
        #    len(plan.order)`, arithmetic that assumes the spacers occupy slots.
        #    With them missing every bracket sat left of the bars it named.
        #
        # Categorical only: `is_categorical_x` is false for a 1-D sample index
        # or a joined x measure, and forcing a numeric axis into categories
        # would turn a number line into evenly spaced ticks.
        **(
            {
                "categoryorder": "array",
                "categoryarray": [str(v) for v in resolved.x_order],
            }
            if is_categorical_x(resolved) and not _positional_x(resolved)
            else {}
        ),
        # "category", stated, whenever the axis holds levels — and not left to
        # plotly's auto-detection, which reads an array of NUMERIC-LOOKING
        # STRINGS as a linear axis. Zero-padded schema keys ("01", "02", …) are
        # exactly that, and on a linear axis `categoryarray` is ignored: the
        # declared order would be silently dropped again for precisely the keys
        # this project pads. log_x still wins, since a log category axis is not
        # a thing either backend can draw.
        "type": (
            "log"
            if resolved.spec.style.log_x
            else (
                "category"
                if is_categorical_x(resolved) and not _positional_x(resolved)
                else "-"
            )
        ),
        # Upright, always. Plotly rotates category tick labels towards vertical
        # once a cell is too narrow for them, so the same figure reads
        # differently at two facet counts. Fixed at 0; automargin buys the room.
        "tickangle": 0,
        "automargin": True,
        # A datetime x (an x measure, or a histogram of a datetime): ms on a
        # date axis, formatted by the same owner as the export's.
        **(resolved.temporal_x.plotly_axis() if resolved.temporal_x is not None else {}),
        # A histogram spans exactly its bins (base.univariate_x_range).
        **(
            {"range": list(x_range)}
            if (x_range := univariate_x_range(resolved)) is not None
            else {}
        ),
        # Special slots: ticks that name them (base.histogram_ticks).
        **(
            {"tickmode": "array", "tickvals": ticks[0], "ticktext": ticks[1]}
            if (ticks := histogram_ticks(resolved)) is not None
            else {}
        ),
    }
    layout[y_key] = {
        **plotly_axis_style(),
        "domain": [y0, y0 + cell_height],
        "anchor": y_anchor,
        "showticklabels": leftmost,
        # Tick labels and the axis title do NOT share a rule here (unlike x):
        # a faceted panel's title names that panel, so it is drawn even where
        # the shared tick labels are suppressed. See base.panel_y_title.
        "title": {
            "text": panel_y_title(resolved, panel, leftmost=leftmost),
            "font": {"size": sizes.y_label},
        },
        "tickfont": {"size": sizes.y_ticks},
        "type": "log" if resolved.spec.style.log_y else "-",
        # A datetime measure: y values are wall-clock ms (temporal.py), which a
        # plotly date axis reads as they are; the tick and hover formats come
        # from the same owner as the export's.
        **(resolved.temporal.plotly_axis() if resolved.temporal is not None else {}),
        # Category positions (a text measure's strip / spaghetti): every
        # category a tick, named — the same ticks matplotlib draws.
        **(
            {
                "tickmode": "array",
                "tickvals": list(range(len(resolved.y_categories))),
                "ticktext": [
                    resolved.text.level(resolved.spec.y_measure, c)
                    for c in resolved.y_categories
                ],
            }
            if resolved.y_categories is not None
            else {}
        ),
        # No automargin here, deliberately, even though the x axes use it: an
        # inner column's title is rotated text drawn into the column gap (which
        # `_frame` sizes for it), and plotly's automargin answers a crowded subplot axis by
        # growing the FIGURE's left margin — it would take back across the whole
        # width the room this change just gave the panels.
    }
    # Link the axes when the spec asks for shared scales, so panning/zooming one
    # subplot moves them all — and so hiding tick labels stays truthful.
    if slot != 1:
        if resolved.spec.facet.share_x:
            layout[x_key]["matches"] = "x"
        # `matches` on y is DERIVED, exactly as matplotlib's sharey is: linking
        # panels that hold different ranges would make zooming one rescale the
        # rest, silently discarding the per-panel limits below.
        if shares_y_axis(resolved):
            layout[y_key]["matches"] = "y"
    if y_limits and resolved.kind is not PlotKind.HEATMAP:
        span = axis_range(y_limits, log=resolved.spec.style.log_y)
        if span is not None:
            layout[y_key]["range"] = list(span)


def _add_horizontal_axes(
    layout, resolved: ResolvedPlot, slot, row, col, n_rows, n_cols, panel, gaps
) -> None:
    """``_add_axes`` for a horizontal kind (``spec.is_horizontal``): the same
    two axes, each on the other screen side — ``mpl._apply_horizontal_
    cosmetics`` is the export's side of it.

    The CATEGORY axis is y: positional (``_positional_x``: level indices as
    ``tickvals``), its range reversed so the first level is at the top, its
    title the x title. The VALUE axis is x: the limits, log scale and the
    panel's y title (a faceted panel's name) under it.
    """
    x_key = "xaxis" if slot == 1 else f"xaxis{slot}"
    y_key = "yaxis" if slot == 1 else f"yaxis{slot}"
    x0, y0, cell_width, cell_height = _cell(row, col, n_rows, n_cols, gaps)
    sizes = sizes_for(resolved)
    style = resolved.spec.style
    categories = shows_category_labels(resolved, row, col)
    values = shows_value_labels(resolved, row, col)

    ticks = _x_ticks(resolved)
    category_range = ticks.pop("range", None)
    layout[y_key] = {
        **plotly_axis_style(),
        "domain": [y0, y0 + cell_height],
        "anchor": "x" if slot == 1 else f"x{slot}",
        "showticklabels": categories,
        "title": {
            "text": resolved.labels.x if categories else "",
            "font": {"size": sizes.y_label},
        },
        "tickfont": {"size": sizes.y_ticks},
        **ticks,
        # First level at the top (user, 2026-10-26); a numeric factor's
        # levels are a number line, reversed the same way.
        **(
            {"range": [category_range[1], category_range[0]]}
            if category_range
            else {"autorange": "reversed"}
        ),
        "type": "-",
    }
    layout[x_key] = {
        **plotly_axis_style(),
        "domain": [x0, x0 + cell_width],
        "anchor": "y" if slot == 1 else f"y{slot}",
        "showticklabels": values,
        "title": {
            "text": panel_y_title(resolved, panel, leftmost=shows_x_labels(resolved, row, col)),
            "font": {"size": sizes.x_label},
        },
        "tickfont": {"size": sizes.x_ticks},
        "type": "log" if style.log_y else "-",
        "tickangle": 0,
        "automargin": True,
    }
    if slot != 1:
        if resolved.spec.facet.share_x:
            layout[y_key]["matches"] = "y"
        # Derived, as on a vertical figure: linked only on one shared range.
        if shares_y_axis(resolved):
            layout[x_key]["matches"] = "x"
    limits = panel_y_limits(resolved, panel)
    if limits:
        span = axis_range(limits, log=style.log_y)
        if span is not None:
            layout[x_key]["range"] = list(span)


def _add_y_groups(
    layout,
    resolved: ResolvedPlot,
    row,
    col,
    n_rows,
    n_cols,
    slot,
    geometry: BracketGeometry | None,
    gaps: tuple[float, float] | None = None,
) -> None:
    """``_add_x_groups`` turned 90 degrees for a horizontal kind: each higher
    category layer is a vertical rule and a label LEFT of the tick labels,
    one column per layer (``mpl._draw_y_groups`` draws the export's).

    Vertically in the panel's own y-axis coordinates (level indices), so a
    bracket moves with its leaves on zoom; horizontally in PIXELS left of the
    cell's domain, from the export's measured geometry (1 pt = 1 px).
    """
    plan = resolved.x_plan
    if (
        not plan
        or not plan.groups
        or geometry is None
        or not shows_category_labels(resolved, row, col)
    ):
        return
    x0, _y0, _cell_width, _cell_height = _cell(row, col, n_rows, n_cols, gaps)
    y_ref = "y" if slot == 1 else f"y{slot}"
    Log.debug(
        "y groups: %d bracket(s) on %s in axis coordinates over %d slot(s)",
        len(plan.groups), y_ref, len(plan.order), layer=LAYER,
    )
    y_axis = layout.get("yaxis" if slot == 1 else f"yaxis{slot}")
    if isinstance(y_axis, dict) and isinstance(y_axis.get("title"), dict):
        y_axis["title"]["standoff"] = geometry.title_pad_pt(plan.depth)
    for group in plan.groups:
        top = group.start - 0.5
        bottom = group.end + 0.5
        name = f"{X_GROUP_TAG}:{group.depth}:{group.start}"
        layout["annotations"].append(
            {
                "name": name,
                "text": group.label,
                "x": x0,
                "xshift": -geometry.label_pt(group.depth, plan.depth),
                "y": (top + bottom) / 2.0,
                "xref": "paper",
                "yref": y_ref,
                "showarrow": False,
                "font": {"size": sizes_for(resolved).groups},
                "xanchor": "right",
                "yanchor": "middle",
                "align": "right",
            }
        )
        if not group.label:
            continue
        layout.setdefault("shapes", []).append(
            {
                "name": name,
                "type": "line",
                "xref": "paper",
                "yref": y_ref,
                "xsizemode": "pixel",
                "xanchor": x0,
                "x0": -geometry.rule_pt(group.depth, plan.depth),
                "x1": -geometry.rule_pt(group.depth, plan.depth),
                "y0": top + X_GROUP_INSET,
                "y1": bottom - X_GROUP_INSET,
                "line": {"color": "#888888", "width": 1},
            }
        )


#: Approximate width of one legend character at the webview's font size, in px.
#: The renderer emits JSON and never measures text, so the strip is sized from
#: the label lengths — generously, because too wide only costs plot area while
#: too narrow clips the level names.
LEGEND_CHAR_PX = 8
#: Swatch, padding and the gap between the panels and the legend.
LEGEND_FIXED_PX = 48
#: The preview's own cap (the export now narrows its legend to
#: mpl.LEGEND_BUDGET or moves it below the panels; the preview follows in
#: stage 4 of .claude/plan-tick-label-legibility.md), in pixels against
#: the default figure width.
MAX_LEGEND_PX = 320


def _legend_where(resolved: ResolvedPlot, decisions: dict | None) -> str:
    """Where the preview draws the legend (``reduce.legendplace``, never
    "auto"): the export's decision when there is one (``mpl._Legend.where``),
    else what the spec asks, an automatic place being the right."""
    decided = (decisions or {}).get("legend")
    if decided:
        return decided.get("where") or (LEGEND_BELOW if decided.get("below") else LEGEND_RIGHT)
    place = resolved.spec.style.legend
    return LEGEND_RIGHT if place == LEGEND_AUTO else place


def _legend_row_px(resolved: ResolvedPlot) -> int:
    """Room for a legend above or below the panels when the export has not
    measured it: one row of entries (an estimate, like :func:`_right_margin`)."""
    return int(round(sizes_for(resolved).legend * 2.6))


def _place_legend(layout: dict, resolved: ResolvedPlot, where: str, panel_axes: dict) -> None:
    """Put the preview's legend at *where*: the one place that positions it.
    The room an outside legend needs is in the margins already (`_frame`).

    The right is the layout's stated default. A corner is the corner of one
    panel's domain (``legendplace.legend_panel_index`` picks the panel, as
    the export does), over a translucent white box so the marks under it do
    not run through the text.
    """
    if not layout.get("showlegend"):
        return
    legend = layout.setdefault("legend", {})
    if where == LEGEND_BELOW:
        legend.update(
            orientation="h", x=0.5, xanchor="center", y=0.0, yanchor="bottom",
            yref="container",
        )
    elif where == LEGEND_ABOVE:
        # Just over the panels; the figure title keeps the top of the margin.
        legend.update(orientation="h", x=0.5, xanchor="center", y=1.0, yanchor="bottom")
        if isinstance(layout.get("title"), dict):
            layout["title"].update(yref="container", y=1.0, yanchor="top", pad={"t": 8})
    elif where == LEGEND_LEFT:
        legend.update(x=0.0, xanchor="left", xref="container", y=0.5, yanchor="middle")
    elif is_inside(where):
        index = legend_panel_index(
            resolved.spec.style.legend_panel, [panel.key for panel in resolved.panels]
        )
        x_axis, y_axis = panel_axes.get(index) or ("x", "y")
        x0, x1 = (layout.get("xaxis" + x_axis[1:]) or {}).get("domain") or [0.0, 1.0]
        y0, y1 = (layout.get("yaxis" + y_axis[1:]) or {}).get("domain") or [0.0, 1.0]
        upper, at_right = where.startswith("upper"), where.endswith("right")
        inset = 0.01
        legend.update(
            x=x1 - inset if at_right else x0 + inset,
            xanchor="right" if at_right else "left",
            y=y1 - inset if upper else y0 + inset,
            yanchor="top" if upper else "bottom",
            bgcolor="rgba(255,255,255,0.8)",
            bordercolor=PAPER.text,
            borderwidth=1,
        )
        Log.debug(
            "preview legend inside panel %d (%s/%s) at %s", index, x_axis, y_axis, where,
            layer=LAYER,
        )
        return
    Log.debug("preview legend at the %s", where, layer=LAYER)


def _right_margin(resolved: ResolvedPlot) -> int:
    """Room on the right for the legend, sized from the longest entry."""
    entries = [resolved.text.color_level(level) for level in legend_levels(resolved)]
    entries.extend(resolved.text.dash_id(sid) for sid in dash_levels(resolved))
    entries.append(resolved.labels.color or "")
    entries.append(resolved.labels.dash or "")
    longest = max((len(text) for text in entries), default=0)
    return int(min(MAX_LEGEND_PX, LEGEND_FIXED_PX + LEGEND_CHAR_PX * longest))


#: Space between subplot cells, as a fraction of the figure. The vertical gap is
#: still the larger of the two — x tick labels hang below a cell — but it used
#: to be 0.14 because a panel TITLE also sat above the next row and at 0.06 the
#: two collided. Facet names moved onto the y axis (base.panel_y_title), so that
#: strip is no longer spent on captions and the panels keep the height.
X_GAP = 0.06
Y_GAP = 0.09


def _x_depth(resolved: ResolvedPlot) -> int:
    """Rows of nested x-group labels that hang below a cell (0 when flat, or
    when a horizontal kind hangs them at the left instead)."""
    if is_horizontal(resolved.kind):
        return 0
    return resolved.x_plan.depth if resolved.x_plan else 0


#: Default margins (px) where nothing measured asks for more.
BASE_LEFT_MARGIN = 60
BASE_TOP_MARGIN = 40

#: Clear space added to a measured text reach, in px: plotly's tick values and
#: title offsets are not exactly matplotlib's, so a gap sized to the point
#: would be a gap that sometimes touches.
REACH_PAD_PX = 6

#: Smallest gap between two cells, in px, even when nothing is drawn into it.
MIN_CELL_GAP_PX = 8


@dataclass(frozen=True)
class _Frame:
    """The figure's margins (px) and the gaps between its cells (paper
    fraction). ONE owner — :func:`_frame` — so the axes, the brackets and the
    legend all read the same layout."""

    margin: dict
    gaps: tuple[float, float]


def _figure_px(
    resolved: ResolvedPlot, decisions: dict | None, fixed_size_px
) -> tuple[float, float] | None:
    """The preview's size in px, when it is known: the fixed size it is drawn
    at, else the size the decisions were made at (the pane fills that exactly,
    1 pt = 1 px). None for an undecided, pane-filling preview."""
    if fixed_size_px is not None:
        return float(fixed_size_px[0]), float(fixed_size_px[1])
    if decisions and decisions.get("width_in") and decisions.get("height_in"):
        return float(decisions["width_in"]) * PX_PER_IN, float(decisions["height_in"]) * PX_PER_IN
    return None


def _frame(
    resolved: ResolvedPlot,
    decisions: dict | None,
    fixed_size_px,
    geometry: BracketGeometry | None,
    legend_on: bool,
) -> _Frame:
    """Margins and cell gaps, from the export's MEASURED text reach
    (``base.GridReach``) when there is one.

    The gaps used to be fixed fractions of the figure (``X_GAP``, ``Y_GAP``),
    but what is drawn into them has a size in points: the right panel's y tick
    labels and title, an inner row's (possibly rotated) x tick labels and
    bracket rows. On a narrow figure, or once the right panel kept its own
    numbers (per-panel y scales), a fraction of the width was too little and
    the y title ran into the panel on its left. Undecided (no measurement or
    no known size), the old fractions stand.
    """
    n_rows, n_cols = grid_shape(resolved)
    decisions = decisions or {}
    reach: GridReach | None = decisions.get("grid_reach")
    legend = decisions.get("legend") if legend_on else None
    size = _figure_px(resolved, decisions, fixed_size_px)
    style = resolved.spec.style
    decided_px = (
        float(decisions.get("width_in") or style.width) * PX_PER_IN,
        float(decisions.get("height_in") or style.height) * PX_PER_IN,
    )

    # Measured, the export's reach below decides the left side alone: an
    # estimate floor there would make the preview's margin wider than the file's.
    left = _left_margin(resolved, geometry) if reach is None else BASE_LEFT_MARGIN
    bottom = _bottom_margin(resolved, geometry)
    if reach is not None:
        left = max(left, math.ceil(reach.left_outer_pt + REACH_PAD_PX))
        bottom = max(bottom, math.ceil(reach.below_outer_pt + REACH_PAD_PX))
    # The legend's room, on the side it is drawn (`_place_legend`): the
    # export's measured strip when decided, an estimate otherwise. A corner
    # legend is inside a panel and takes none.
    right = BARE_RIGHT_MARGIN
    top = BASE_TOP_MARGIN
    if legend_on:
        where = _legend_where(resolved, decisions)
        if legend is not None:
            wide = round(legend["width_frac"] * decided_px[0])
            tall = round(legend["height_frac"] * decided_px[1])
        else:
            wide, tall = _right_margin(resolved), _legend_row_px(resolved)
        if where == LEGEND_RIGHT:
            right = max(BARE_RIGHT_MARGIN, wide)
        elif where == LEGEND_LEFT:
            left += wide
        elif where == LEGEND_BELOW:
            bottom += tall
        elif where == LEGEND_ABOVE:
            top += tall
    margin = {"l": left, "r": right, "t": top, "b": bottom}

    if reach is None or size is None:
        gaps = _gaps(n_rows, n_cols, _x_depth(resolved))
        Log.debug(
            "preview frame (undecided): margins %s, cell gaps %.3f x %.3f of the plot",
            margin, gaps[0], gaps[1], layer=LAYER,
        )
        return _Frame(margin, gaps)

    plot_w = max(1.0, size[0] - left - right)
    plot_h = max(1.0, size[1] - top - bottom)
    need_x = max(MIN_CELL_GAP_PX, reach.left_inner_pt + REACH_PAD_PX)
    need_y = max(MIN_CELL_GAP_PX, reach.below_inner_pt + REACH_PAD_PX)
    gaps = (
        _capped_gap(need_x, plot_w, n_cols, "column"),
        _capped_gap(need_y, plot_h, n_rows, "row"),
    )
    Log.debug(
        "preview frame from the export's text reach (%s): margins %s, plot %.0f x %.0f px, "
        "cell gaps %.0f x %.0f px",
        reach.describe(), margin, plot_w, plot_h, gaps[0] * plot_w, gaps[1] * plot_h,
        layer=LAYER,
    )
    return _Frame(margin, gaps)


def _capped_gap(need_px: float, plot_px: float, n: int, what: str) -> float:
    """``need_px`` as a fraction of the plot, never more than half of it in
    total across the ``n - 1`` gaps (see :func:`_cell`)."""
    if n <= 1:
        return 0.0
    cap = 0.5 / (n - 1)
    gap = need_px / plot_px
    if gap > cap:
        Log.warn(
            "preview: the %s gap needs %.0fpx but only %.0fpx fits — labels between "
            "%ss may touch; widen/heighten the figure or use fewer %ss",
            what, need_px, cap * plot_px, what, what, layer=LAYER,
        )
        return cap
    return gap


def _gaps(n_rows: int, n_cols: int, x_depth: int = 0) -> tuple[float, float]:
    """
    The UNDECIDED gap between cells (no export measurement: see `_frame`),
    never more than half the figure in total.

    One function (read only through `_frame`) so every consumer agrees how much room
    there is between two cells — the y-axis titles of the inner columns are
    drawn into the horizontal gap, and the x tick labels into the vertical one.

    ``x_depth`` is why the vertical gap is not just a constant: a nested x axis
    draws a row of group labels and brackets under each panel that shows tick
    labels (:func:`_add_x_groups`), and in a grid that is INSIDE the gap rather
    than in the figure's bottom margin. Sizing the gap from the same number the
    brackets are placed with is what stops them landing on the row below.
    """
    return (
        min(X_GAP, 0.5 / (n_cols - 1)) if n_cols > 1 else 0.0,
        min(Y_GAP + X_GROUP_ROW * x_depth, 0.5 / (n_rows - 1)) if n_rows > 1 else 0.0,
    )


def _cell(
    row, col, n_rows, n_cols, gaps: tuple[float, float] | None = None
) -> tuple[float, float, float, float]:
    """
    (x0, y0, width, height) of one grid cell, in paper coordinates.

    The gaps are a fraction of the FIGURE, so they must be clamped against the
    cell count: at a fixed Y_GAP of 0.14 a 9-row grid spends 1.12 of its 1.0 on
    gaps, the cell height goes negative, and every panel's y domain runs
    backwards — panels invert and overlap. Capping the total gap at half the
    figure keeps every cell at least ``0.5 / n`` tall, and the extra rows are
    absorbed by the figure's pixel height instead (the GUI sizes it from
    ``layout.meta.rows``).

    ``gaps`` is ``_Frame.gaps`` (the one owner); omitted, the undecided
    fractions of :func:`_gaps`.
    """
    x_gap, y_gap = gaps if gaps is not None else _gaps(n_rows, n_cols)
    cell_width = (1.0 - x_gap * (n_cols - 1)) / n_cols
    cell_height = (1.0 - y_gap * (n_rows - 1)) / n_rows
    # Plotly's y domain runs bottom-up; our rows run top-down.
    x0 = col * (cell_width + x_gap)
    y0 = (n_rows - row - 1) * (cell_height + y_gap)
    # The last cell's edge is 1.0 by construction, but only exactly so in real
    # arithmetic; plotly rejects a domain above 1, so trim the float residue.
    return x0, y0, min(cell_width, 1.0 - x0), min(cell_height, 1.0 - y0)


def _values(series: pd.Series) -> list:
    """Series -> a JSON-safe list (numpy scalars are not JSON serializable)."""
    return [None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in series]


def _rgba(hex_color: str, alpha: float) -> str:
    hex_color = hex_color.lstrip("#")
    r, g, b = (int(hex_color[i : i + 2], 16) for i in (0, 2, 4))
    return f"rgba({r},{g},{b},{alpha})"


# ---------------------------------------------------------------------------
# Difference bars (diffbars; .claude/plan-difference-bars.md)

#: ``name`` prefixes of a bar's shape and its label's annotation.
DIFF_BAR_TAG = "difference-bar"
DIFF_LABEL_TAG = "difference-label"


def _difference_placement(
    resolved: ResolvedPlot, decisions: dict | None, fixed_size_px, frame: "_Frame"
) -> tuple[Any, bool]:
    """``(FigurePlacement | None, estimated)``: the export's placement when
    the decisions carry one (measured panels and labels), else the same
    placement on panel sizes this renderer's own frame gives and estimated
    label boxes — the undecided fallback library callers get."""
    if not resolved.spec.difference_bars or not carries_difference_bars(resolved):
        return None, False
    if decisions is not None and "difference_bars" in decisions:
        placed = decisions["difference_bars"]
        Log.debug(
            "preview difference bars from the export: %d bar(s)",
            placed.count if placed is not None else 0,
            layer=LAYER,
        )
        return placed, False
    frames = _estimated_panel_frames(resolved, decisions, fixed_size_px, frame)
    sizes = figure_sizes(resolved)
    placement = place_figure(
        resolved, frames, sizes, top_floors=sibling_floors(resolved, frames, sizes)
    )
    Log.debug(
        "difference bars (undecided): %d bar(s) placed on estimated panel heights %s pt "
        "and estimated label boxes",
        placement.count,
        sorted({round(f.height_pt) for f in frames.values()}),
        layer=LAYER,
    )
    return placement, True


def _estimated_panel_frames(
    resolved: ResolvedPlot, decisions: dict | None, fixed_size_px, frame: "_Frame"
) -> dict:
    """Each panel's box from this renderer's own geometry (``_frame`` margins
    and gaps, ``_cell`` fractions), at the known preview size or the spec's
    size, 1 pt = 1 px."""
    style = resolved.spec.style
    size = _figure_px(resolved, decisions, fixed_size_px) or (
        style.width * PX_PER_IN,
        style.height * PX_PER_IN,
    )
    margin = frame.margin
    plot_w = max(1.0, size[0] - margin["l"] - margin["r"])
    plot_h = max(1.0, size[1] - margin["t"] - margin["b"])
    n_rows, n_cols = grid_shape(resolved)
    x_range = (-0.5, max(len(resolved.x_order or []), 1) - 0.5)
    frames = {}
    for index in range(len(resolved.panels)):
        row, col = panel_position(resolved, index)
        _, _, width, height = _cell(row, col, n_rows, n_cols, frame.gaps)
        frames[index] = PanelFrame(
            height_pt=height * plot_h, width_pt=width * plot_w, x_range=x_range
        )
    return frames


def _add_panel_note(layout: dict, resolved: ResolvedPlot, panel, x_axis: str, y_axis: str) -> None:
    """The derived per-panel line (``diffbars.panel_note_for``) above the
    panel's plot area, left aligned, in the panel's own domain. The top margin
    grows by one line the first time (a one-row figure has nothing above it)."""
    from ..reduce.diffbars import panel_note_for

    if resolved.spec.derived is None or not resolved.spec.stat_marks.omnibus:
        return
    note = panel_note_for(resolved, panel)
    if not note:
        return
    size = sizes_for(resolved).legend
    if not any(a.get("name") == "panel_note" for a in layout["annotations"]):
        margin = layout.setdefault("margin", {})
        margin["t"] = float(margin.get("t", 0) or 0) + size * 1.7
    layout["annotations"].append(
        {
            "text": _plain(note).replace("\n", "<br>"),
            "xref": f"{x_axis} domain",
            "yref": f"{y_axis} domain",
            "x": 0.0,
            "y": 1.0,
            "xanchor": "left",
            "yanchor": "bottom",
            "yshift": 2,
            "showarrow": False,
            "font": {"size": size, "color": PAPER.text},
            "name": "panel_note",
        }
    )


def _add_difference_bars(
    layout: dict, resolved: ResolvedPlot, placement, index: int, x_axis: str, y_axis: str
) -> None:
    """One path shape per bar (left leg, line, right leg) and one annotation
    per label, in the panel's own axes. On a log axis plotly places shapes
    and annotations in log10 units, so the data values are converted."""
    bars = placement.bars.get(index) if placement is not None else None
    if not bars:
        return
    log = bool(resolved.spec.style.log_y)

    def at(value: float) -> float:
        return math.log10(value) if log else value

    font_pt = sizes_for(resolved).differences
    for number, bar in enumerate(bars):
        layout.setdefault("shapes", []).append(
            {
                "type": "path",
                "path": (
                    f"M {bar.left},{at(bar.left_foot)} L {bar.left},{at(bar.y)} "
                    f"L {bar.right},{at(bar.y)} L {bar.right},{at(bar.right_foot)}"
                ),
                "xref": x_axis,
                "yref": y_axis,
                "line": {"color": PAPER.text, "width": LINE_PT},
                "layer": "above",
                "name": f"{DIFF_BAR_TAG}:{index}:{number}",
            }
        )
        layout["annotations"].append(
            {
                "x": bar.middle,
                "y": at(bar.label_y),
                "xref": x_axis,
                "yref": y_axis,
                "text": _plain(bar.bar.label),
                "showarrow": False,
                "xanchor": "center",
                "yanchor": "bottom",
                "borderpad": 0,
                "font": {"size": font_pt, "color": PAPER.text},
                "name": f"{DIFF_LABEL_TAG}:{index}:{number}",
            }
        )


def _plain(text: str) -> str:
    """A user's label as plotly text, never markup ("p < 0.05" must not open a tag)."""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ---------------------------------------------------------------------------
# Applying the export's decisions (mpl.layout_decisions) to the preview

#: matplotlib's default font first: the decisions were measured in it. Arial
#: is the fallback because it is NARROWER than DejaVu Sans, so a label fitted
#: in DejaVu still fits; Verdana, wider, would not.
PREVIEW_FONT_FAMILY = "DejaVu Sans, Arial, sans-serif"

#: ``name`` prefix of a bracket-label annotation (``_add_x_groups``).
X_GROUP_TAG = "x-group"

#: The preview is drawn at 1 pt = 1 px — the convention ``text.base`` already
#: follows (`layout.font.size`), so a decision in points is one in pixels.
PX_PER_IN = 72.0


def _html(text: str) -> str:
    return str(text).replace("\n", "<br>")


def _apply_axis_text(layout: dict, resolved: ResolvedPlot, items, side: str) -> None:
    """Give each axis the export's drawn tick values/labels and its title the
    export's distance from them (``base.AxisText``): every y axis, and every
    NUMERIC x axis.

    The column gaps (``_frame``) are sized from the export's measured y text.
    Left to itself, plotly picks its own tick values (wider labels, e.g. no
    offset) and its own title standoff, which sits the title further out; the
    preview's y text then outgrew the gap measured for it and ran into the
    panel on its left. On a numeric x axis the auto text size judged the
    export's ticks (collisions, at least three labels), so the preview shows
    those, not a denser set plotly would choose.
    """
    if not items:
        return
    _rows, n_cols = grid_shape(resolved)
    ticks = titles = 0
    for item in items:
        slot = item.row * n_cols + item.col + 1
        axis = layout.get(f"{side}axis" if slot == 1 else f"{side}axis{slot}")
        if not isinstance(axis, dict):
            continue
        if side == "x" and (axis.get("type") == "category" or axis.get("categoryarray")):
            Log.debug(
                "preview %saxis%s: categorical here, numeric in the export — left as drawn",
                side, slot, layer=LAYER,
            )
            continue
        if item.texts is not None and item.values:
            axis.update(
                tickmode="array",
                tickvals=list(item.values),
                ticktext=[_html(t) for t in item.texts],
            )
            # The range the ticks were chosen for, unless the preview pinned
            # its own (base.AxisText.limits).
            if (
                item.limits is not None
                and "range" not in axis
                and axis.get("type") not in ("date", "log")
            ):
                axis["range"] = list(item.limits)
            ticks += 1
        title = axis.get("title")
        if item.title_gap_pt is not None and isinstance(title, dict) and title.get("text"):
            title["standoff"] = item.title_gap_pt
            titles += 1
    Log.debug(
        "preview: export's %s ticks on %d axis/axes, title standoff on %d (of %d measured)",
        side, ticks, titles, len(items), layer=LAYER,
    )


def _apply_decisions(layout: dict, resolved: ResolvedPlot, decisions: dict) -> None:
    """Draw what the export decided, rather than deciding again.

    Tick labels (stripped, wrapped, thinned), their angle and font; bracket
    labels' font and wrapping; the legend's font, wrapped title and place
    (right, or below the panels) with the margin it needs. Anything the
    decisions do not cover is left as the renderer drew it.
    """
    ticks = decisions.get("ticks")
    if ticks is not None and ticks.rows:
        texts = [_html(t) for t in ticks.rows[0]]
        applied = 0
        # The CATEGORY axes: y on a horizontal kind (spec.is_horizontal).
        prefix = "yaxis" if is_horizontal(resolved.kind) else "xaxis"
        for key, axis in layout.items():
            if not (key.startswith(prefix) and isinstance(axis, dict)):
                continue
            if len(axis.get("ticktext") or []) == len(texts):
                axis["ticktext"] = texts
            elif len(axis.get("categoryarray") or []) == len(texts):
                axis.update(
                    tickmode="array", tickvals=list(axis["categoryarray"]), ticktext=texts
                )
            else:
                Log.debug(
                    "preview %s: %d tick(s) here, %d decided — left as drawn",
                    key, len(axis.get("ticktext") or axis.get("categoryarray") or []),
                    len(texts), layer=LAYER,
                )
                continue
            # matplotlib turns counter-clockwise; plotly's angle is clockwise.
            axis["tickangle"] = -int(ticks.rotation)
            axis["tickfont"] = {"size": ticks.font_pt}
            applied += 1
        Log.debug(
            "preview: tick decision applied to %d %s(es)", applied, prefix, layer=LAYER
        )

    _apply_axis_text(layout, resolved, decisions.get("y_axes"), "y")
    _apply_axis_text(layout, resolved, decisions.get("x_axes"), "x")

    brackets = decisions.get("brackets")
    plan = resolved.x_plan
    if brackets is not None and plan is not None and plan.groups:
        depths = sorted({g.depth for g in plan.groups})
        fitted: dict[str, str] = {}
        for depth, row in zip(depths, brackets.rows):
            spans = [g for g in plan.groups if g.depth == depth]
            for group, text in zip(spans, row):
                fitted[f"{X_GROUP_TAG}:{group.depth}:{group.start}"] = text
        for note in layout.get("annotations", []):
            name = note.get("name", "")
            if name in fitted:
                note["text"] = _html(fitted[name])
                note["font"] = {**note.get("font", {}), "size": brackets.font_pt}
        # A bracket whose label the export blanked loses its rule too, as does
        # a row with nothing shown above it to bracket — the export's rule
        # (base.ruled_bracket_depths, drawn by mpl._draw_x_groups).
        shown = {
            depth
            for depth, row in zip(depths, brackets.rows)
            if any(text for text in row)
        }
        if ticks is None or not ticks.rows or any(ticks.rows[0]):
            shown.add(plan.depth)
        ruled = ruled_bracket_depths(plan.depth, shown)
        blank = {
            name
            for name, text in fitted.items()
            if not text or int(name.split(":")[1]) not in ruled
        }
        if blank and layout.get("shapes"):
            kept = [s for s in layout["shapes"] if s.get("name") not in blank]
            Log.debug(
                "preview: %d bracket rule(s) dropped (blank label or nothing shown above)",
                len(layout["shapes"]) - len(kept),
                layer=LAYER,
            )
            layout["shapes"] = kept

    legend = decisions.get("legend")
    if legend is not None and layout.get("showlegend"):
        spec_legend = layout.setdefault("legend", {})
        spec_legend["font"] = {"size": legend["font_pt"]}
        title = spec_legend.setdefault("title", {})
        if "wrap_title" in legend["steps"] and _legend_where(resolved, decisions) in LEGEND_SIDES:
            title["text"] = " /<br>".join(
                part for part in str(title.get("text", "")).split(" / ")
            )
        title["font"] = {"size": legend.get("title_font_pt", legend["font_pt"])}
        # Its place is `_place_legend`'s (called after this).

    layout["meta"]["label_fit"] = {
        "decided_at_in": [decisions.get("width_in"), decisions.get("height_in")],
        "ticks": ticks.describe() if ticks is not None else None,
        "fits": ticks.fits if ticks is not None else True,
        "legend": legend,
    }
