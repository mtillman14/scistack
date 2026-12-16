"""
matplotlib renderer — the export and pipeline path.

Returns a ``matplotlib.figure.Figure``, which is exactly what a scidb
``plot_`` endpoint must return (the framework saves and closes it). This is
also the renderer whose output the generated seaborn/matplotlib code is
expected to reproduce.
"""

from __future__ import annotations

import copy
import time
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any

import numpy as np
import pandas as pd
from scistacklog import Log
from scistacklog.figures import FIGURE_LOCK

from ..text.autosize import clear_memo as clear_auto_size_memo
from ..text.autosize import style_key
from ..text.figsize import aspect_name
from ..reduce.resolved import (
    GRID_COLUMN_FACTOR,
    GRID_COLUMNS,
    GRID_ROW_FACTOR,
    GRID_ROWS,
    MPL_DASHES,
    ResolvedPlot,
)
from ..model.spec import BAR_KINDS, PlotKind, is_horizontal
from ..reduce.stacking import stack_bases, stacks
from ..reduce.legendplace import (
    LEGEND_ABOVE,
    LEGEND_AUTO,
    LEGEND_BELOW,
    LEGEND_LEFT,
    LEGEND_RIGHT,
    LEGEND_ROWS,
    corner_words,
    is_inside,
    legend_panel_index,
)
from ..model.table import natural_sort_key
from ..text.paper import PAPER, apply_paper_axes, describe_paper, figure_rc_params, text_color
from ..text.textsize import ResolvedSizes, sizes_for
from ..reduce.temporal import apply_mpl_date_axis
from ..reduce.weights import SAMPLE_EDGE_WIDTH, describe_weights, line_weight, sample_weight, spaghetti_weight
from ..text.ticklabels import (
    BRACKET_POLICY,
    STACKED_BRACKET_POLICY,
    STACKED_TICK_POLICY,
    TICK_POLICY,
    LabelFit,
    LabelRow,
    Measure,
    fit_labels,
    label_block,
)
from .cancel import check_cancelled
from .base import (
    draw_units,
    layer_subsets,
    panel_parts,
    report_line_counts,
    LONE_POINT_MARKER,
    LONE_POINT_MARKER_PT,
    is_lone_point,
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
    SPECIAL_BIN_HATCH,
    is_categorical_x,
    legend_entry_labels,
    legend_levels,
    mark_width,
    palette_for,
    panel_position,
    drawable_limits,
    fill_alpha,
    panel_y_limits,
    panel_y_title,
    shares_y_axis,
    shows_legend,
    BracketGeometry,
    GridReach,
    AxisText,
    X_GROUP_GAP_PT,
    ruled_bracket_depths,
    shows_category_labels,
    shows_x_labels,
    shows_y_labels,
    shows_value_labels,
    sample_dropped_reason,
    SAMPLE_LINE_POINTS_GID,
    sample_hover,
    sample_legend_levels,
    sample_palette_for,
    sample_positions,
    sample_runs,
    series_runs,
    x_positions,
)

LAYER = "scistackplot"

#: One matplotlib figure at a time, process-wide. The GUI answers every RPC
#: on its own thread, and a render sets text sizes through ``rc_context`` —
#: GLOBAL rcParams, saved on entry and restored on exit — so two renders
#: overlapping (a pane resize while the previous resolve still lays out;
#: scistack.log 2026-10-15 12:23:50, three at once) read each other's sizes and
#: the last to exit can leave the wrong ones behind. Re-entrant: a layout
#: decision settles the auto text size, whose trials render.
#: The lock is ``scistacklog.figures``'s: scidb holds the same one while a
#: ``plot_`` step draws under the project's figure hooks.
_MPL_LOCK = FIGURE_LOCK

#: A wait for the lock longer than this is logged (INFO): a slow figure is
#: then told apart from a figure queued behind another one.
_LOCK_WAIT_LOG_S = 0.25


#: How often a wait for the lock asks whether its request is still wanted
#: (``render.cancel``).
_LOCK_POLL_S = 0.5

#: ``(what, since)`` of the outermost layout holding the lock, so a waiter
#: can say what it waits behind. Written only by the holder.
_HOLDER: tuple[str, float] | None = None


@contextmanager
def _one_figure_at_a_time(what: str):
    """Hold the matplotlib lock for one layout. A wait is logged when it
    STARTS (naming the layout it waits behind) and when it ends; while
    waiting, and before each layout, a request replaced by a newer one stops
    (``render.cancel.Superseded``)."""
    global _HOLDER
    check_cancelled(what)
    t0 = time.perf_counter()
    if not _MPL_LOCK.acquire(blocking=False):
        holder = _HOLDER
        Log.info(
            "%s waits for matplotlib: %s",
            what,
            f"{holder[0]} has laid out for {t0 - holder[1]:.1f}s" if holder else "another figure is laying out",
            layer=LAYER,
        )
        while not _MPL_LOCK.acquire(timeout=_LOCK_POLL_S):
            check_cancelled(f"{what} (waiting for matplotlib)")
    outermost = _HOLDER is None
    if outermost:
        _HOLDER = (what, time.perf_counter())
    try:
        waited = time.perf_counter() - t0
        if waited > _LOCK_WAIT_LOG_S:
            Log.info(
                "%s waited %.2fs for another figure's matplotlib layout to finish "
                "(matplotlib lays out one figure at a time)",
                what,
                waited,
                layer=LAYER,
            )
        yield
    finally:
        if outermost:
            _HOLDER = None
        _MPL_LOCK.release()


def _artist_count(fig) -> int:
    """Every artist a layout pass walks: each axes' children, the figure's own."""
    return len(fig.get_children()) + sum(len(ax.get_children()) for ax in fig.axes)


def render(resolved: ResolvedPlot):
    """Draw ``resolved`` and return the Figure (caller owns closing it)."""
    with _one_figure_at_a_time(f"render_mpl({resolved.kind})"):
        return _render(resolved)


def _render(resolved: ResolvedPlot):
    import matplotlib

    if matplotlib.get_backend().lower() not in ("agg", "template"):
        # Rendering happens inside a server process and inside for_each; a GUI
        # backend there either warns or blocks. Agg is the only safe default.
        matplotlib.use("Agg", force=False)
    import matplotlib.pyplot as plt

    from ..text.autosize import settle

    # An auto text size is chosen before anything is drawn (autosize owns
    # it; a trial layout arrives here already settled, so this never recurses).
    resolved = settle(resolved)
    with Log.timer("render_mpl", layer=LAYER, extra=str(resolved.kind)) as timer:
        # Consecutive laps rather than nested phases: the body is one long
        # sequence, and which pass of it is slow is the question a slow
        # figure asks (scistack.log 2026-10-15: 6.6 s with no breakdown).
        mark = time.perf_counter()

        def lap(name: str) -> None:
            nonlocal mark
            now = time.perf_counter()
            timer.phases.append((name, now - mark))
            mark = now

        style = resolved.spec.style
        # rc_context, not rcParams: text reads the size at CREATION, so this
        # has to be open while every label, tick and legend entry is made —
        # and it must close afterwards, because this runs inside a server and
        # inside for_each, where a leaked rcParam would resize someone else's
        # figure. Every size is stated in points by the one owner
        # (textsize.rc_params), so nothing here depends on a relative name.
        # The paper (background, frame, ticks, grid) is stated alongside them
        # by its own owner, paper.figure_rc_params, instead of inherited.
        sizes = sizes_for(resolved)
        with plt.rc_context(figure_rc_params(sizes)):
            n_rows, n_cols = grid_shape(resolved)
            # The size the file will have, exactly (figure_file.write_figure
            # never trims). Stated in the log because the preview never shows it: a
            # figure that "came out squashed" is diagnosed here, not in the GUI.
            Log.info(
                "figure size %.2f x %.2f in (%s), %d x %d panel grid, text %s%s, %s",
                style.width,
                style.height,
                aspect_name(style.width, style.height),
                n_rows,
                n_cols,
                sizes.describe(),
                (f", marks {w}" if (w := describe_weights(resolved)) else ""),
                describe_paper(),
                layer=LAYER,
            )
            # The category axis shares by the facet option, the value axis by
            # the y-limit scope — on the screen axis each one is drawn on
            # (a horizontal kind swaps them, spec.is_horizontal).
            share_categories = resolved.spec.facet.share_x
            # DERIVED, not configured. matplotlib's sharey ties the axes
            # together, so one panel's autoscale drags every other panel with
            # it — exactly wrong once `y_axis.scope` asks for per-panel ranges,
            # and the set_ylim below would be silently overruled by whichever
            # panel was drawn last.
            share_values = shares_y_axis(resolved)
            horizontal = is_horizontal(resolved.kind)
            if horizontal:
                Log.info(
                    "%s: categories down the left (first level at the top), values along x",
                    resolved.kind,
                    layer=LAYER,
                )
            fig, axes = plt.subplots(
                n_rows,
                n_cols,
                figsize=(style.width, style.height),
                squeeze=False,
                sharex=share_values if horizontal else share_categories,
                sharey=share_categories if horizontal else share_values,
            )
            lap("subplots")

            # Marks and overlay alternate per panel: summed apart, so the
            # overlay's share is its own phase.
            marks_s = sample_s = 0.0
            line_counts: dict[str, int] = {}
            sample_runs_drawn = sample_artists = 0
            used: set[tuple[int, int]] = set()
            # (row, col) -> panel, so the cosmetics pass can ask a CELL for its
            # panel's limits. It walks the grid rather than the panel list (blank
            # cells need hiding too), and the two orders are not the same.
            at_cell: dict[tuple[int, int], Any] = {}
            # panel index -> its axes, for the difference bars (placed per panel).
            panel_axes: dict[int, Any] = {}
            for index, panel in enumerate(resolved.panels):
                row, col = panel_position(resolved, index)
                if (row, col) in used or not (0 <= row < n_rows and 0 <= col < n_cols):
                    # reduce._assign_grid guarantees one panel per cell inside the
                    # reported grid. If that ever breaks, say so — the old silent
                    # clamp drew two panels onto one axes, which looks like bad data
                    # rather than a layout bug.
                    Log.warn(
                        "panel %r wants cell (%d,%d) in a %dx%d grid, which is "
                        "occupied or out of range — clamping",
                        panel.title,
                        row,
                        col,
                        n_rows,
                        n_cols,
                        layer=LAYER,
                    )
                row = min(max(row, 0), n_rows - 1)
                col = min(max(col, 0), n_cols - 1)
                ax = axes[row][col]
                used.add((row, col))
                at_cell[(row, col)] = panel
                panel_axes[index] = ax
                t0 = time.perf_counter()
                # One part per reduction group (reduce.compose), or the panel
                # itself: each drawn by its own figure, lead group lowest.
                parts = panel_parts(panel, resolved)
                # The marks, in the layer list's order (base.draw_units, the
                # one owner): the last layer is on top.
                units = draw_units(panel, resolved)
                for unit in units:
                    part = unit.figure
                    before = _mark_artists(ax)
                    had = set(ax.get_children()) if len(units) > 1 else None
                    if part.custom is not None:
                        # The user's plot_ function draws this panel's marks;
                        # the layout around them is this renderer's (custom.py).
                        part.custom.draw_panel(ax, unit.panel, part)
                    elif unit.kind is None:
                        _draw_panel(ax, unit.panel.frame, part)
                    else:
                        _draw_kind(ax, unit.rows, unit.drawn, unit.kind)
                    if had is not None:
                        _stack_above(ax, had, unit.rank)
                    group = _group_name(part)
                    line_counts[group] = line_counts.get(group, 0) + _mark_artists(ax) - before
                for part_panel, part in parts:
                    if part.custom is None:
                        _draw_fits(ax, part_panel, part)
                        _draw_references(ax, part_panel, part)
                        for ref in part_panel.references:
                            line_counts[ref.variable] = line_counts.get(ref.variable, 0) + 1
                t1 = time.perf_counter()
                for part_panel, part in parts:
                    runs, drawn = _draw_sample(ax, part_panel, part)
                    drawn += _draw_rug(ax, part_panel, part)
                    sample_runs_drawn += runs
                    sample_artists += drawn
                marks_s += t1 - t0
                sample_s += time.perf_counter() - t1
                # No subplot caption: a faceted panel is named by its y-axis title
                # instead (base.panel_y_title), which buys back the row of vertical
                # space a title costs in every row of the grid.
            timer.phases.append(("marks", marks_s))
            report_line_counts(line_counts, resolved.figure_label, len(resolved.panels))
            timer.phases.append(("sample_overlay", sample_s))
            mark = time.perf_counter()

            # Blank out grid cells no panel landed in (a wrapped grid's remainder).
            for row in range(n_rows):
                for col in range(n_cols):
                    if (row, col) not in used:
                        axes[row][col].set_visible(False)

            _apply_axes_cosmetics(fig, axes, resolved, n_rows, n_cols, at_cell)
            _widen_views_to_ticks(
                [ax for row_axes in axes for ax in row_axes], "y" if horizontal else "x"
            )
            lap("cosmetics")
            # What every layout pass below walks. Thousands here is the cause
            # of a slow figure, whatever the row count says (the overlay drew
            # one artist per run until 2026-10-15).
            Log.info(
                "drew %d artist(s) over %d panel(s)%s",
                _artist_count(fig),
                len(resolved.panels),
                (
                    f"; sample overlay {sample_runs_drawn} run(s) as {sample_artists} artist(s)"
                    if sample_runs_drawn
                    else ""
                ),
                layer=LAYER,
            )

            _draw_panel_notes(panel_axes, resolved)
            if resolved.labels.title:
                fig.suptitle(resolved.labels.title)
            # tight_layout is told how much room the legend took. A FIGURE legend
            # is invisible to tight_layout, so laying the axes out across the whole
            # width put the legend on top of the rightmost panels in the exported
            # PNG while the interactive plotly view kept it outside — the same
            # figure reading two different ways depending on how you looked at it.
            legend = _apply_legend(fig, resolved, panel_axes)
            labelled = _labelled_cells(axes, resolved, n_rows, n_cols)
            note_room = _draw_not_plotted_note(fig, resolved)
            rect = _reserve_bottom(_arrange(fig, labelled, resolved, legend), note_room)
            fig.tight_layout(rect=rect)
            # The data's labels outrank the legend: if, with the legend at the
            # right, the x labels still cannot fit, the legend gives the width
            # back and goes below the panels (spec/images/graph2.png). Only
            # when its place is automatic: a place the user chose is kept.
            if (
                legend is not None
                and legend.where == LEGEND_RIGHT
                and resolved.spec.style.legend == LEGEND_AUTO
            ):
                overlap = _x_labels_crowded(fig, labelled, resolved)
                if overlap is not None:
                    legend = _legend_below(
                        fig,
                        legend,
                        f"at the right it left the x labels overlapping by {overlap:.1f}pt",
                    )
                    rect = _reserve_bottom(_arrange(fig, labelled, resolved, legend), note_room)
                    fig.tight_layout(rect=rect)
            setattr(fig, LEGEND_ATTR, legend.describe() if legend is not None else None)
            lap("legend_and_layout")
            # After a layout pass: the room each label has is the laid-out
            # panel width (spec/images/graph1.png, graph2.png).
            _fit_x_labels(fig, [ax for _, _, ax in labelled], resolved, rect)
            # A horizontal kind's categories are on the y axis instead.
            _fit_category_labels(fig, axes, n_rows, n_cols, resolved, rect)
            lap("x_labels")
            # Difference bars need the laid-out panel heights (their sizes are
            # points), so they come after every other layout pass, and before
            # the reach is measured (a raised top can widen the tick numbers).
            _draw_difference_bars(fig, panel_axes, resolved, rect)
            lap("difference_bars")
            # Last, on the final layout: what the preview sizes its margins
            # and cell gaps from. Hidden y titles are named next to it, so a
            # gap that did not shrink can be explained from scidb.model.log (the
            # widest title left in a gap still sets it).
            hidden = [
                f"{p.title} ({p.grid_row},{p.grid_col})"
                for p in resolved.panels
                if p.key and panel_y_title(resolved, p, leftmost=True) == ""
            ]
            if hidden:
                Log.debug("y titles hidden: %s", "; ".join(hidden), layer=LAYER)
            setattr(fig, GRID_REACH_ATTR, _grid_reach(fig, axes, n_rows, n_cols))
            lap("grid_reach")
            setattr(fig, AXIS_TEXT_ATTR, _axis_text(fig, axes, n_rows, n_cols, resolved))
            lap("axis_text")
            return fig


# ---------------------------------------------------------------------------
# Per-panel axis calls on SHARED axes.
#
# sharex/sharey tie a faceted grid's axes into one share group, and
# matplotlib walks the whole group on every tick or limit call: set_ticks /
# set_ylim visit each sibling's view, and each visit scans (and sorts) the
# group again. One call per panel is then O(panels^3): 72 bar panels took 4 s
# a layout, 216 took 50 s, and the 720-panel all-facet figure
# (tests/integration/test_edge_specs.py [bar-FFFFF]) ran for hours inside the
# auto text size search. The figure-wide categories and limits are the same
# on every panel, so the calls below skip what the axis already holds, and
# the one thing a skipped set_ticks did besides — widen the view to the
# ticks — is done once per share group by `_widen_views_to_ticks`.

def _set_category_ticks(axis, positions, labels) -> None:
    """``axis.set_ticks(positions, labels)``, skipped when the axis's ticker
    (on a shared axis, every sibling's) already holds exactly these."""
    from matplotlib.ticker import FixedFormatter, FixedLocator

    positions = [float(p) for p in positions]
    labels = [str(label) for label in labels]
    locator = axis.get_major_locator()
    formatter = axis.get_major_formatter()
    if (
        isinstance(locator, FixedLocator)
        and isinstance(formatter, FixedFormatter)
        and [float(p) for p in locator.locs] == positions
        and [str(s) for s in formatter.seq] == labels
    ):
        return
    # Not set_ticks: it widens the view to the ticks, which reads the view,
    # and a view read after a mark was drawn autoscales the whole share
    # group (the other axis's too). The widening is `_widen_views_to_ticks`.
    axis.set_major_locator(FixedLocator(positions))
    axis.set_major_formatter(FixedFormatter(labels))


def _set_value_limits(ax, which: str, low: float, high: float) -> None:
    """``ax.set_ylim`` / ``set_xlim``, skipped when the axis already shows
    exactly these limits with autoscale off (what the call would leave), as a
    shared axis does once any sibling has set them."""
    autoscale_on = ax.get_autoscaley_on() if which == "y" else ax.get_autoscalex_on()
    if not autoscale_on and tuple(
        float(v) for v in (ax.get_ylim() if which == "y" else ax.get_xlim())
    ) == (float(low), float(high)):
        return
    (ax.set_ylim if which == "y" else ax.set_xlim)(low, high)


def _widen_views_to_ticks(axes, which: str) -> None:
    """Widen each axis's view to its fixed ticks, once per share group (the
    ticker is the group's): what every skipped ``set_ticks`` would have done."""
    from matplotlib.ticker import FixedLocator

    seen: set[int] = set()
    panels = 0
    for ax in axes:
        axis = ax.yaxis if which == "y" else ax.xaxis
        if not ax.get_visible():
            continue
        panels += 1
        if id(axis.major) in seen:
            continue
        seen.add(id(axis.major))
        locator = axis.get_major_locator()
        if isinstance(locator, FixedLocator) and len(locator.locs):
            # set_ticks with the locs it holds: the formatter is untouched.
            axis.set_ticks(list(locator.locs))
    if panels > len(seen):
        # The figure a slow faceted render is diagnosed from: how many panels
        # share each category axis (each shared call walks all of them).
        Log.debug(
            "category %s axis: %d panel(s) in %d share group(s); ticks and limits "
            "set once per group",
            which,
            panels,
            len(seen),
            layer=LAYER,
        )


def _draw_panel(ax, frame: pd.DataFrame, resolved: ResolvedPlot) -> None:
    if frame.empty:
        ax.text(
            0.5,
            0.5,
            "no data",
            ha="center",
            va="center",
            transform=ax.transAxes,
            color="#888888",
        )
        return

    for kind, subset, drawn in layer_subsets(frame, resolved):
        _draw_kind(ax, subset, drawn, kind)


def _draw_kind(ax, frame: pd.DataFrame, resolved: ResolvedPlot, kind: PlotKind) -> None:
    """``frame``'s rows drawn as ``kind`` (one layer's, when the layers draw
    different marks: ``render.base.layer_subsets``)."""
    if kind is PlotKind.HEATMAP:
        _draw_heatmap(ax, frame, resolved)
    elif kind in (PlotKind.POINT, PlotKind.SCATTER, PlotKind.STRIP, PlotKind.REGRESSION):
        _draw_points(ax, frame, resolved, jitter=kind is PlotKind.STRIP)
    elif kind is PlotKind.SPAGHETTI:
        _draw_spaghetti(ax, frame, resolved)
    elif kind in (PlotKind.LINE, PlotKind.CONNECTED):
        _draw_lines(ax, frame, resolved, markers=kind is PlotKind.CONNECTED)
    elif kind is PlotKind.BAND:
        _draw_band(ax, frame, resolved)
    elif kind in BAR_KINDS:
        _draw_bars(ax, frame, resolved)
    elif kind in (PlotKind.BOX, PlotKind.VIOLIN):
        _draw_distribution(ax, frame, resolved, violin=kind is PlotKind.VIOLIN)
    elif kind is PlotKind.HISTOGRAM:
        _draw_histogram(ax, frame, resolved)
    elif kind is PlotKind.KDE:
        _draw_kde(ax, frame, resolved)


def _draw_kde(ax, frame, resolved) -> None:
    """One curve per colour level from the curve table ``reduce`` built
    (``kde.curve_table``), filled underneath when ``KdeOptions.fill``."""
    from ..reduce.kde import LINE_WIDTH

    alpha = fill_alpha(PlotKind.KDE, resolved.spec.style)
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        xs = subset[resolved.encoding.x].to_numpy(dtype=float)
        ys = subset[resolved.encoding.y].to_numpy(dtype=float)
        colour = palette_for(resolved, level, index)
        ax.plot(
            xs,
            ys,
            color=colour,
            linewidth=LINE_WIDTH,
            label=resolved.text.color_level(level) if level is not None else None,
        )
        if resolved.spec.kde.fill:
            ax.fill_between(xs, 0.0, ys, color=colour, alpha=alpha, linewidth=0)


def _draw_histogram(ax, frame, resolved) -> None:
    """One bar per (colour level, slot) from the bar table ``reduce`` built
    (``bins.bin_table``): left edge, width, base and top already decided —
    dodge, stack and the special slots included — so this only draws them,
    hatching the special ones (``base.is_special_bin``)."""
    from ..reduce.bins import EDGE_COLOR, EDGE_WIDTH
    from ..reduce.resolved import BIN_KIND, X_HIGH, X_LOW, Y_BASE

    alpha = fill_alpha(PlotKind.HISTOGRAM, resolved.spec.style)
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        lows = subset[X_LOW].to_numpy(dtype=float)
        highs = subset[X_HIGH].to_numpy(dtype=float)
        bases = subset[Y_BASE].to_numpy(dtype=float)
        tops = subset[resolved.encoding.y].to_numpy(dtype=float)
        bars = ax.bar(
            lows,
            tops - bases,
            width=highs - lows,
            bottom=bases,
            align="edge",
            color=palette_for(resolved, level, index),
            alpha=alpha,
            edgecolor=EDGE_COLOR,
            linewidth=EDGE_WIDTH,
            label=resolved.text.color_level(level) if level is not None else None,
        )
        if BIN_KIND in subset.columns:
            for patch, kind in zip(bars.patches, subset[BIN_KIND], strict=True):
                if is_special_bin(kind):
                    patch.set_hatch(SPECIAL_BIN_HATCH)


#: Where a layer's marks sit in z when a panel draws several units: at or
#: above matplotlib's line level, one small step per place in the layer list.
#: Small, so every layer stays under the overlays drawn at 3 and above (the
#: sample points, difference bars, the legend).
LAYER_Z_BASE = 2.0
LAYER_Z_STEP = 0.001


def _stack_above(ax, had: set, rank: int) -> None:
    """Lift the artists a draw unit just added (those not in ``had``) to its
    layer's z: matplotlib draws by ARTIST TYPE first (a scatter under every
    line, a bar under both), so drawing in list order alone would not put the
    last layer on top. Only called when a panel has several units, so a plot
    of one layer is drawn exactly as it always was."""
    for artist in ax.get_children():
        if artist not in had:
            artist.set_zorder(max(artist.get_zorder(), LAYER_Z_BASE) + rank * LAYER_Z_STEP)


def _mark_artists(ax) -> int:
    """The lines and collections on ``ax``: what a layer's marks add."""
    return len(ax.lines) + len(ax.collections)


def _group_name(part: ResolvedPlot) -> str:
    """The drawn layers of one reduction group, for ``[marks]`` log lines."""
    from ..model.slots import drawn_layers

    names = [layer.name for layer in drawn_layers(part.spec.layers)]
    return " + ".join(names) or str(part.kind.value)


def _draw_references(ax, panel, resolved: ResolvedPlot) -> None:
    """Axis lines from scalar variables (``Panel.references``): a line at
    each value, its band (mean ± error) when it has one, in its trace's
    colour (``base.reference_color``). Tagged ``gid="reference"``."""
    from ..reduce.reference import BAND_ALPHA

    for mark in panel.references:
        color = reference_color(resolved, mark)
        vertical = mark.axis == "x"
        if mark.low is not None and mark.high is not None and mark.high > mark.low:
            span = ax.axvspan if vertical else ax.axhspan
            span(
                mark.low, mark.high, color=color, linewidth=0, zorder=1.5,
                alpha=mark.opacity if mark.span and mark.opacity is not None else BAND_ALPHA,
                gid="reference-span" if mark.span else None,
            )
        if mark.span:
            continue  # a shaded region has no line of its own
        line = ax.axvline if vertical else ax.axhline
        line(mark.value, color=color, linewidth=1.2, linestyle="--", gid="reference", zorder=2.5)
    if panel.references:
        # One entry per colour level of the lines' own factor; the legend
        # de-duplicates by label across panels (`_legend_entries`).
        for label, color in reference_legend(resolved):
            ax.plot([], [], color=color, linewidth=1.2, linestyle="--", label=label)


def _draw_fits(ax, panel, resolved: ResolvedPlot) -> None:
    """A regression panel's fitted lines, bands and R² / p annotation
    (``Panel.fits``, decided in ``reduce`` by ``fits.panel_fits``). Each
    fit in its colour level's colour; text stacked from the chosen corner."""
    from ..reduce.fits import BAND_ALPHA, FIT_LINE_WIDTH, annotation_offsets, corner, drawn

    if resolved.kind is not PlotKind.REGRESSION or not panel.fits:
        return
    options = resolved.spec.regression
    order = [str(v) for v in (resolved.color_order or [])]
    visible = drawn(panel.fits)

    def colour(fit) -> str:
        index = order.index(str(fit.level)) if fit.level is not None and str(fit.level) in order else 0
        return palette_for(resolved, fit.level, index)

    for fit in visible:
        if options.ci_band and fit.low is not None:
            ax.fill_between(fit.xs, fit.low, fit.high, color=colour(fit), alpha=BAND_ALPHA, linewidth=0)
        if options.fit_line:
            ax.plot(fit.xs, fit.ys, color=colour(fit), linewidth=FIT_LINE_WIDTH)
    if options.show_stats and visible:
        where = corner(options)
        font_pt = sizes_for(resolved).legend
        for index, fit in enumerate(visible):
            dx, dy = annotation_offsets(index, len(visible), font_pt, where)
            ax.annotate(
                fit.text,
                xy=(where.x, where.y),
                xycoords="axes fraction",
                xytext=(dx, dy),
                textcoords="offset points",
                ha=where.ha,
                va=where.va,
                fontsize=font_pt,
                color=colour(fit),
                gid=FIT_TEXT_GID,
            )


#: The gid every regression annotation carries, so the layout rules
#: (`autosize`) can find them among the figure's text.
FIT_TEXT_GID = "fit-annotation"


def _draw_points(ax, frame, resolved, *, jitter: bool) -> None:
    style = resolved.spec.style
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        positions, _ = x_positions(subset[resolved.encoding.x], resolved)
        if jitter and is_categorical_x(resolved):
            rng = np.random.default_rng(abs(hash(str(level))) % (2**32))
            positions = positions + rng.uniform(-0.15, 0.15, size=len(positions))
        ax.scatter(
            positions,
            subset[resolved.encoding.y].to_numpy(dtype=float),
            s=style.marker_size,
            alpha=style.alpha,
            color=palette_for(resolved, level, index),
            label=resolved.text.color_level(level) if level is not None else None,
        )


def _draw_spaghetti(ax, frame, resolved) -> None:
    """Markers plus one polyline per series (subject) across the x positions
    of ONE bracket (``base.series_runs``: a line spans the innermost tick
    only, so a nested axis gets one polyline per series per bracket).

    The x axis is categorical, so each series is placed at its tick INDEX plus
    the figure-wide offset ``ResolvedPlot.series_offsets`` gave it — the same
    number at every position, so the line stays parallel to its neighbours and
    ends exactly on its own markers. Rows arrive in database order and are
    sorted by position here, or a subject's "post" could be joined back to its
    "pre" from the wrong side.
    """
    style = resolved.spec.style
    weight = spaghetti_weight(style)
    encoding = resolved.encoding
    offsets = resolved.series_offsets or {}
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        color = palette_for(resolved, level, index)
        for position, (series_id, rows) in enumerate(series_runs(subset, resolved)):
            positions, _ = x_positions(rows[encoding.x], resolved)
            positions = positions + offsets.get(str(series_id), 0.0)
            order = np.argsort(positions, kind="stable")
            ax.plot(
                positions[order],
                rows[encoding.y].to_numpy(dtype=float)[order],
                color=color,
                alpha=style.alpha,
                linewidth=weight.line_pt,
                marker="o",
                # A diameter in pt (weights.spaghetti_weight): at 1x the same
                # visual size as the scatter kinds' `s` area.
                markersize=weight.marker_pt,
                markeredgewidth=weight.marker_edge_pt,
                label=(
                    resolved.text.color_level(level)
                    if (level is not None and position == 0)
                    else None
                ),
            )


def _linestyle(resolved, rows):
    return MPL_DASHES[dash_style(resolved, rows)]


def _draw_lines(ax, frame, resolved, *, markers: bool = False) -> None:
    """One polyline per series; ``markers`` also marks every point (a
    connected scatter). Widths from ``weights.line_weight``."""
    style = resolved.spec.style
    weight = line_weight(style)
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        color = palette_for(resolved, level, index)
        for position, (_, line_rows) in enumerate(series_groups(subset, resolved)):
            positions, _ = x_positions(line_rows[resolved.encoding.x], resolved)
            ys = line_rows[resolved.encoding.y].to_numpy(dtype=float)
            lone = is_lone_point(ys)
            if lone:
                Log.debug("line series of one point: drawn as a marker", layer=LAYER)
            ax.plot(
                positions,
                ys,
                color=shaded_color(resolved, line_rows, color),
                alpha=style.alpha,
                linewidth=weight.line_pt,
                marker="o" if markers else LONE_POINT_MARKER if lone else None,
                markersize=weight.marker_pt if markers else LONE_POINT_MARKER_PT,
                # An uncoloured grouping layer is told apart by dash style —
                # the same style in every panel and colour (`dash_styles`).
                linestyle=_linestyle(resolved, line_rows),
                # Only the first line of a colour group carries the legend entry,
                # otherwise a 200-trial plot produces a 200-entry legend.
                label=(
                    resolved.text.color_level(level)
                    if (level is not None and position == 0)
                    else None
                ),
            )
    _dash_legend_handles(ax, resolved)
    _shade_legend_handle(ax, resolved)


def _draw_band(ax, frame, resolved) -> None:
    """One band per series (an uncoloured grouping layer), each its own fill
    and a centre line in that series' dash style."""
    encoding = resolved.encoding
    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        color = palette_for(resolved, level, index)
        for position, (_, rows) in enumerate(series_groups(subset, resolved)):
            positions, _ = x_positions(rows[encoding.x], resolved)
            centre = rows[encoding.y].to_numpy(dtype=float)
            ax.plot(
                positions,
                centre,
                color=color,
                linewidth=1.8,
                linestyle=_linestyle(resolved, rows),
                label=(
                    resolved.text.color_level(level)
                    if (level is not None and position == 0)
                    else None
                ),
            )
            if encoding.has_error:
                ax.fill_between(
                    positions,
                    rows[encoding.y_low].to_numpy(dtype=float),
                    rows[encoding.y_high].to_numpy(dtype=float),
                    color=color,
                    alpha=0.22,
                    linewidth=0,
                )
    _dash_legend_handles(ax, resolved)


def _dash_legend_handles(ax, resolved) -> None:
    """Empty neutral-grey lines, one per dash id, so `_apply_legend` (which
    gathers every axes' labelled handles) lists the dash styles after the
    colours. Drawn on every panel; the legend de-duplicates by label."""
    ids = dash_levels(resolved)
    if len(ids) < 2:
        return
    for sid in ids:
        ax.plot([], [], color="#555555", linewidth=2, linestyle=MPL_DASHES[resolved.dash_styles[sid]], label=resolved.text.dash_id(sid))


def _shade_legend_handle(ax, resolved) -> None:
    """The gradient shade's ONE legend entry (``resolved.shade_label``,
    "trial 1 → 5"): a grey line, de-duplicated by label like the dashes."""
    if resolved.shade_label:
        ax.plot([], [], color="#888888", linewidth=2, label=resolved.shade_label)


def _draw_bars(ax, frame, resolved) -> None:
    """One bar per x position, painted by its colour level.

    No dodge: colour is paint (``roles.GroupingLayers``), so every colour
    level already has its own tick and the colour groups here are disjoint
    sets of x positions — each bar sits ON its tick, ``mark_width`` wide,
    whichever level paints it. ``test_colour_is_paint.py`` holds the
    geometry to that.

    A horizontal bar (``spec.is_horizontal``) is the same bars through
    ``barh``: the positions run down the y axis, the values along x, the
    error bar is ``xerr``. Its category ticks are set by the cosmetics pass
    (``_apply_horizontal_cosmetics``), which owns that axis.
    """
    encoding = resolved.encoding
    width = mark_width()
    horizontal = is_horizontal(resolved.kind)
    # Stacked (`stacking`): the colour levels share a tick and pile up; each
    # bar starts where the one before it in colour order ends, and no error
    # bar is drawn (the figure's note says so).
    stacked = stacks(resolved.spec, resolved.kind)
    bases = (
        pd.Series(
            stack_bases(frame, encoding.x, encoding.y, encoding.color, resolved.color_order),
            index=frame.index,
        )
        if stacked
        else None
    )

    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        positions, ticks = x_positions(subset[encoding.x], resolved)
        centre = subset[encoding.y].to_numpy(dtype=float)
        bottom = bases.loc[subset.index].to_numpy(dtype=float) if bases is not None else None
        error = None
        if encoding.has_error and not stacked:
            low = subset[encoding.y_low].to_numpy(dtype=float)
            high = subset[encoding.y_high].to_numpy(dtype=float)
            error = np.vstack([centre - low, high - centre])
        style = dict(
            capsize=PAPER.error_cap,
            ecolor=PAPER.error_bar_color,
            error_kw={"elinewidth": PAPER.error_bar_width, "capthick": PAPER.error_cap_width},
            color=palette_for(resolved, level, index),
            alpha=fill_alpha(resolved.kind, resolved.spec.style),
            label=resolved.text.color_level(level) if level is not None else None,
        )
        if horizontal:
            ax.barh(positions, centre, height=width, xerr=error, left=bottom, **style)
            continue
        ax.bar(positions, centre, width=width, yerr=error, bottom=bottom, **style)
        if ticks is not None:
            _set_category_ticks(ax.xaxis, range(len(ticks)), [resolved.text.x_tick(t) for t in ticks])


def _x_levels(frame: pd.DataFrame, resolved: ResolvedPlot) -> list[Any]:
    """The x slots a distribution is drawn at, in order.

    ``x_order`` carries the table's level order (declared ``[schema_keys]``
    first). Without one, natural sort — the same fallback
    ``reduce._level_rank`` uses — so "1, 2, 10" never renders as
    "1, 10, 2", which plain ``key=str`` did.
    """
    if resolved.x_order:
        return list(resolved.x_order)
    return sorted(
        frame[resolved.encoding.x].dropna().unique().tolist(), key=natural_sort_key
    )


def _draw_distribution(ax, frame, resolved, *, violin: bool) -> None:
    """Box or violin, one per x position, painted by its colour level (no
    dodge — see ``_draw_bars``)."""
    encoding = resolved.encoding
    width = mark_width()
    order = _x_levels(frame, resolved)

    for index, (level, subset) in enumerate(color_groups(frame, resolved)):
        datasets: list[np.ndarray] = []
        positions: list[float] = []
        for slot, level_value in enumerate(order):
            values = subset[subset[encoding.x].astype(str) == str(level_value)][
                encoding.y
            ].to_numpy(dtype=float)
            values = values[~np.isnan(values)]
            if values.size:
                datasets.append(values)
                positions.append(float(slot))
        if not datasets:
            continue

        color = palette_for(resolved, level, index)
        if violin:
            parts = ax.violinplot(
                datasets, positions=positions, widths=width * 0.9, showmeans=True
            )
            for body in parts["bodies"]:
                body.set_facecolor(color)
                body.set_alpha(fill_alpha(PlotKind.VIOLIN, resolved.spec.style))
        else:
            drawn = ax.boxplot(
                datasets,
                positions=positions,
                widths=width * 0.85,
                patch_artist=True,
                manage_ticks=False,
            )
            for box in drawn["boxes"]:
                box.set_facecolor(color)
                box.set_alpha(fill_alpha(PlotKind.BOX, resolved.spec.style))
        if level is not None:
            # Boxes carry no legend handle of their own; a proxy patch does.
            ax.plot([], [], color=color, linewidth=6, label=resolved.text.color_level(level))

    _set_category_ticks(ax.xaxis, range(len(order)), [resolved.text.x_tick(v) for v in order])


def _draw_not_plotted_note(fig, resolved: ResolvedPlot) -> float:
    """The footnote (``base.footnote_text``: the statistics caption, then the
    "Not plotted" note) at the bottom left of the figure. Returns the figure
    fraction it takes, which the layout keeps free (``_reserve_bottom``); 0
    when there is none."""
    size = sizes_for(resolved).legend
    note = footnote_text(resolved, fig.get_figwidth() * 72.0)
    if not note:
        return 0.0
    height_pt = fig.get_figheight() * 72.0
    lines = note.count("\n") + 1
    fig.text(0.01, 0.005, note, ha="left", va="bottom", fontsize=size, gid="not_plotted_note")
    return min(size * (1.5 * lines + 0.3) / height_pt, 0.25)


def _draw_panel_notes(panel_axes: dict[int, Any], resolved: ResolvedPlot) -> int:
    """The derived per-panel line (``diffbars.panel_note_for``: a test's omnibus
    result) as the axes' own title, so the layout pass measures it. Returns
    how many were drawn."""
    from ..reduce.diffbars import panel_note_for

    if resolved.spec.derived is None or not resolved.spec.stat_marks.omnibus:
        return 0
    size = sizes_for(resolved).legend
    drawn = 0
    for index, ax in panel_axes.items():
        note = panel_note_for(resolved, resolved.panels[index])
        if note:
            ax.set_title(note, loc="left", fontsize=size)
            drawn += 1
    return drawn


def _reserve_bottom(rect, room: float):
    """``rect`` (tight_layout's left, bottom, right, top) with at least
    ``room`` kept free at the bottom for the footnote."""
    if not room:
        return rect
    left, bottom, right, top = rect if rect is not None else (0.0, 0.0, 1.0, 1.0)
    return (left, max(bottom, room), right, top)


def _draw_rug(ax, panel, resolved: ResolvedPlot) -> int:
    """A histogram / KDE "Show sample": one tick per value along the bottom,
    one row per colour level, shaded by crowding (``base.rug_rows``). x in
    data units, y in axes fraction, so the ticks never move the y range."""
    from ..reduce.bins import RUG_LINE_WIDTH

    rows = rug_rows(panel, resolved)
    for row in rows:
        ax.vlines(
            row.xs,
            row.y0,
            row.y1,
            colors=row.colors,
            linewidth=RUG_LINE_WIDTH,
            transform=ax.get_xaxis_transform(),
            zorder=3,
        )
    return len(rows)


def _draw_sample(ax, panel, resolved: ResolvedPlot) -> tuple[int, int]:
    """The "Show sample" overlay: one point per row of ``panel.sample`` inside
    the mark it belongs to, joined into a line per identity when
    ``ResolvedPlot.sample_join`` says so.

    Placement is ``base.sample_positions`` — the row's own mark's position
    (its tick; on a spaghetti its line's shift) plus the identity's offset —
    so the points sit in the bar, box or line they were averaged into.
    Runs and colours are ``base.sample_runs``: the overlay's own key's
    (``ResolvedPlot.sample_color``, the legend lists the levels —
    ``_sample_legend_handles``), or each point its mark's, with a line that
    crosses mark colours drawn neutral under points painted one by one.
    Drawn after the marks, on top. Joined runs are one line each; lone
    points are one scatter per colour per panel. Returns ``(runs, artists)``
    for the render's log line.
    """
    sample = getattr(panel, "sample", None)
    if sample is None or sample.empty or sample_dropped_reason(panel, resolved):
        return 0, 0
    weight = sample_weight(resolved.spec.style)
    runs = sample_runs(sample, resolved)
    # Lone points (a points-only overlay, or a one-point run of a joined
    # one) gathered per colour and drawn as ONE scatter each, after the
    # lines: one artist per run made a figure whose innermost tick is a
    # between-subject factor (group) draw ~1400 scatters, and every layout
    # pass walks every artist — 6.6 s per render, 46 s with the auto text
    # size's trials (scistack.log 2026-10-15 12:21). Same points, same paint.
    lone: dict[str, tuple[list[float], list[float]]] = {}
    artists = 0
    # (position, value) -> screen (x, y): a horizontal kind draws its
    # positions down the y axis (spec.is_horizontal); placement is unchanged.
    horizontal = is_horizontal(resolved.kind)

    def screen(positions, values):
        return (values, positions) if horizontal else (positions, values)

    for run in runs:
        positions = sample_positions(run.rows, resolved, run.identity)
        order = np.argsort(positions, kind="stable")
        values = run.rows[resolved.encoding.y].to_numpy(dtype=float)[order]
        joined = resolved.sample_join and len(run.rows) > 1
        if not joined:
            for x, y, i in zip(positions[order], values, order):
                xs, ys = lone.setdefault(run.point_colors[i], ([], []))
                xs.append(float(x))
                ys.append(float(y))
            continue
        artists += 2 if not run.uniform else 1
        if run.uniform:
            ax.plot(
                *screen(positions[order], values),
                color=run.line_color,
                alpha=SAMPLE_ALPHA,
                linewidth=weight.line_pt,
                marker="o",
                markersize=weight.marker_pt,
                markeredgecolor=SAMPLE_EDGE_COLOR,
                markeredgewidth=weight.marker_edge_pt,
                zorder=3,
            )
            continue
        # The points sit on marks of different colours: the line (the
        # run, zorder 3) in the neutral colour, the points on top of it
        # each in its own mark's colour (gid: part of the line's run).
        ax.plot(
            *screen(positions[order], values),
            color=run.line_color,
            alpha=SAMPLE_ALPHA,
            linewidth=weight.line_pt,
            zorder=3,
        )
        ax.scatter(
            *screen(positions[order], values),
            s=weight.marker_area,
            color=[run.point_colors[i] for i in order],
            alpha=SAMPLE_ALPHA,
            edgecolors=SAMPLE_EDGE_COLOR,
            linewidths=weight.marker_edge_pt,
            zorder=3.1,
            gid=SAMPLE_LINE_POINTS_GID,
        )
    for color, (xs, ys) in lone.items():
        ax.scatter(
            *screen(xs, ys),
            s=weight.marker_area,
            color=color,
            alpha=SAMPLE_ALPHA,
            edgecolors=SAMPLE_EDGE_COLOR,
            linewidths=weight.marker_edge_pt,
            zorder=3,
        )
    artists += len(lone)
    _sample_legend_handles(ax, resolved)
    return len(runs), artists


def _sample_legend_handles(ax, resolved: ResolvedPlot) -> None:
    """Empty markers, one per overlay colour level, so `_apply_legend` lists
    the overlay's levels after the marks' — the dash-style block's pattern.
    Only when the overlay has its own colour: painted in the mark's colour
    the points add nothing a legend could say."""
    levels = sample_legend_levels(resolved)
    if len(levels) < 2:
        return
    for index, level in enumerate(levels):
        ax.plot(
            [],
            [],
            color=sample_palette_for(resolved, level, index),
            linestyle="-" if resolved.sample_join else "none",
            marker="o",
            markeredgecolor=SAMPLE_EDGE_COLOR,
            markeredgewidth=SAMPLE_EDGE_WIDTH,
            label=resolved.text.sample_level(level),
        )


def _draw_heatmap(ax, frame, resolved) -> None:
    if frame.empty:
        return
    matrix = np.asarray(frame[resolved.encoding.z].iloc[0], dtype=float)
    grid = GRID_COLUMNS in frame.columns
    # Row 0 at the bottom for both heatmaps, as plotly draws them and as the
    # exported code draws them (`codegen._heatmap_call`), so the first level
    # of a grid's rows sits by the x axis in every view.
    image = ax.imshow(np.ma.masked_invalid(matrix), aspect="auto", origin="lower")
    bar = ax.figure.colorbar(image, ax=ax, fraction=0.046, pad=0.04)
    if not grid:
        return
    text = resolved.text
    columns, rows = frame[GRID_COLUMN_FACTOR].iloc[0], frame[GRID_ROW_FACTOR].iloc[0]
    ax.set_xticks(range(matrix.shape[1]))
    ax.set_xticklabels([text.level(columns, v) for v in frame[GRID_COLUMNS].iloc[0]])
    ax.set_yticks(range(matrix.shape[0]))
    ax.set_yticklabels([text.level(rows, v) for v in frame[GRID_ROWS].iloc[0]])
    # The axis titles are the two layers' names (`Labels`, set by reduce and
    # applied with every other title); the scale says what the colour is.
    bar.set_label(resolved.labels.z)


def _apply_axes_cosmetics(fig, axes, resolved: ResolvedPlot, n_rows, n_cols, at_cell) -> None:
    style = resolved.spec.style
    # matplotlib has ONE rc key for both axis titles (axes.labelsize = the x
    # title's size), so the y title is sized here.
    y_label_pt = sizes_for(resolved).y_label
    for row in range(n_rows):
        for col in range(n_cols):
            ax = axes[row][col]
            if not ax.get_visible():
                continue
            # Explicitly, not only through the rc: ticks are made lazily, and a
            # save outside the rc_context would build them from whatever rc is
            # in force then (paper.apply_paper_axes).
            apply_paper_axes(ax)
            if is_horizontal(resolved.kind):
                _apply_horizontal_cosmetics(ax, resolved, at_cell.get((row, col)), row, col)
                continue
            # ONE rule decides both the axis title and the tick labels (see
            # base.shows_x_labels). They used to drift: the title followed
            # "nothing below" while the categorical block further down
            # re-applied set_xticklabels to every panel, so tick labels came
            # back everywhere.
            bottom = shows_x_labels(resolved, row, col)
            leftmost = shows_y_labels(resolved, row, col)
            panel = at_cell.get((row, col))
            ax.set_xlabel(resolved.labels.x if bottom else "")
            # The facet values, when this is a facet — see base.panel_y_title.
            ax.set_ylabel(
                panel_y_title(resolved, panel, leftmost=leftmost), fontsize=y_label_pt
            )
            if style.log_x:
                ax.set_xscale("log")
            if style.log_y:
                ax.set_yscale("log")
            if resolved.temporal is not None:
                # y holds wall-clock ms (temporal.py): ticks at round dates,
                # labelled in the axis's format. The same source codegen emits.
                apply_mpl_date_axis(ax.yaxis, resolved.temporal)
            if resolved.y_categories is not None:
                # Category positions (a text measure's strip / spaghetti):
                # one tick per category, named, as plotly and codegen draw it.
                ax.set_yticks(range(len(resolved.y_categories)))
                ax.set_yticklabels(
                    [
                        resolved.text.level(resolved.spec.y_measure, c)
                        for c in resolved.y_categories
                    ]
                    if leftmost
                    else []
                )
            if resolved.temporal_x is not None:
                # A datetime x measure, or a histogram of a datetime: the same
                # locator and format along x.
                apply_mpl_date_axis(ax.xaxis, resolved.temporal_x)
            x_range = univariate_x_range(resolved)
            if x_range is not None:
                ax.set_xlim(*x_range)
            hist_ticks = histogram_ticks(resolved)
            if hist_ticks is not None:
                # Special slots ("= 0", "NaN"): their ticks name them, and the
                # regular ticks stay inside the regular range.
                ax.set_xticks(hist_ticks[0], hist_ticks[1])
            limits = panel_y_limits(resolved, panel) if panel else resolved.y_limits
            if limits and resolved.kind is not PlotKind.HEATMAP:
                # Data units, but never a non-positive end on a log axis
                # (base.drawable_limits) — matplotlib would ignore it, silently.
                limits = drawable_limits(limits, log=style.log_y)
                if limits:
                    _set_value_limits(ax, "y", *limits)
            if resolved.x_plan:
                # A nested axis is keyed by composed leaf keys the user must
                # never see: ticks show the innermost layer, and the layers
                # above it become brackets under the axis.
                plan = resolved.x_plan
                _set_category_ticks(ax.xaxis, range(len(plan.order)), plan.tick_labels)
                # The brackets are drawn after layout (`_fit_x_labels`): they
                # sit a measured distance below the FITTED tick labels.
            elif is_categorical_x(resolved) and resolved.kind in (
                PlotKind.POINT,
                PlotKind.SCATTER,
                PlotKind.STRIP,
                PlotKind.SPAGHETTI,
            ):
                order = list(resolved.x_order or [])
                _set_category_ticks(
                    ax.xaxis, range(len(order)), [resolved.text.x_tick(v) for v in order]
                )

            # tick_params, NOT set_visible() on the Text objects: with
            # sharex/sharey, get_xticklabels() regenerates the tick list and the
            # new labels take their visibility from the axis's labelbottom
            # param — so per-Text visibility silently reverts. This must also
            # come LAST, after every set_xticklabels above (here and in the
            # _draw_* helpers), so the rule wins rather than being overwritten.
            # rotation=0 alongside it: upright is the starting point. Whether a
            # label must shrink, wrap, rotate or thin is decided once for the
            # whole figure after layout (`_fit_x_labels`), so every panel still
            # reads the same way.
            ax.tick_params(labelbottom=bottom, labelleft=leftmost)
            ax.tick_params(axis="x", rotation=0)


def _apply_horizontal_cosmetics(ax, resolved: ResolvedPlot, panel, row: int, col: int) -> None:
    """``_apply_axes_cosmetics`` for a horizontal kind (``spec.is_horizontal``):
    the same decisions, each drawn on the other screen axis.

    The CATEGORY axis (logical x: ``x_plan`` / ``x_order``, the x title) runs
    down the left, first level at the top (user, 2026-10-26); its labels
    are fitted after layout (``_fit_category_labels``). The VALUE axis
    (logical y: the limits, log scale, and the panel's y title — a faceted
    panel's name, ``base.panel_y_title``) runs along the bottom. Which cells
    label which axis is ``base.shows_category_labels`` /
    ``shows_value_labels``.
    """
    style = resolved.spec.style
    categories = shows_category_labels(resolved, row, col)
    values = shows_value_labels(resolved, row, col)
    ax.set_ylabel(resolved.labels.x if categories else "", fontsize=sizes_for(resolved).y_label)
    ax.set_xlabel(panel_y_title(resolved, panel, leftmost=shows_x_labels(resolved, row, col)))
    if style.log_y:
        ax.set_xscale("log")
    limits = panel_y_limits(resolved, panel) if panel else resolved.y_limits
    if limits:
        limits = drawable_limits(limits, log=style.log_y)
        if limits:
            _set_value_limits(ax, "x", *limits)
    if resolved.x_plan:
        plan = resolved.x_plan
        _set_category_ticks(ax.yaxis, range(len(plan.order)), plan.tick_labels)
    elif is_categorical_x(resolved):
        order = list(resolved.x_order or [])
        _set_category_ticks(ax.yaxis, range(len(order)), [resolved.text.x_tick(v) for v in order])
    # set_inverted, not invert_yaxis(): the latter TOGGLES, and on panels
    # sharing y each call would flip every one of them back.
    ax.yaxis.set_inverted(True)
    ax.tick_params(labelbottom=values, labelleft=categories)
    ax.tick_params(axis="x", rotation=0)


# ---------------------------------------------------------------------------
# Fitting the x labels — scistackplot.text.ticklabels decides, this measures and
# applies. Runs after a first layout pass, because the room a label has is the
# laid-out axes width, which nothing knows before then.

#: Brackets overhang their outer leaves by this much, in leaf widths.
X_GROUP_OVERHANG = 0.35

#: Attribute on a rendered Figure holding ``{"ticks": LabelFit, "brackets":
#: LabelFit | None, "bracket_geometry": BracketGeometry | None}`` — what the
#: x-label fit decided for it, and where the bracket rows were hung.
LABEL_FIT_ATTR = "scistackplot_label_fit"


@dataclass
class _XTicks:
    """One labelled axes' ticks, as drawn BEFORE fitting — every refit starts
    from these, never from an already-stripped or thinned set."""

    ax: Any
    locs: list[float]
    labels: list[str]


def _pt(fig, pixels: float) -> float:
    return float(pixels) * 72.0 / fig.dpi


def _text_measure(fig) -> Measure:
    """``ticklabels.Measure`` from the figure's own renderer: the real extents
    of the font the file is drawn in, not an estimate."""
    from matplotlib.font_manager import FontProperties

    renderer = fig.canvas.get_renderer()
    line_heights: dict[float, float] = {}

    def measure(text: str, font_pt: float) -> tuple[float, float]:
        prop = FontProperties(size=font_pt)
        width, height, _descent = renderer.get_text_width_height_descent(
            text, prop, ismath=False
        )
        # A drawn line is never shorter than "lp" — matplotlib's Text layout
        # sizes every line by it, so "BL" (no descender) is drawn as tall as
        # "lp". Measured by its own glyphs, a 90-degree "BL" looked thinner
        # than the strip it is drawn in, and neighbours were packed into
        # each other (graph1: BL / MID24).
        if font_pt not in line_heights:
            line_heights[font_pt] = renderer.get_text_width_height_descent(
                "lp", prop, ismath=False
            )[1]
        return _pt(fig, width), _pt(fig, max(height, line_heights[font_pt]))

    return measure


def _labelled_cells(axes, resolved: ResolvedPlot, n_rows, n_cols) -> list[tuple[int, int, Any]]:
    """``(row, col, ax)`` of every visible panel that carries x labels
    (``base.shows_x_labels`` — the same rule the cosmetics pass used)."""
    return [
        (row, col, axes[row][col])
        for row in range(n_rows)
        for col in range(n_cols)
        if axes[row][col].get_visible() and shows_x_labels(resolved, row, col)
    ]


def _legend_duplicate_depths(resolved: ResolvedPlot) -> set[int]:
    """The x layers (``x_layers`` indices) whose labels the legend already
    gives — only when ``StyleOptions.hide_legend_ticks`` asks (opt-in)."""
    if not resolved.spec.style.hide_legend_ticks or not shows_legend(resolved):
        return set()
    return {
        depth
        for depth, name in enumerate(resolved.x_layers)
        if name == resolved.color_factor
    }


def _collect_x_ticks(
    labelled: list[Any], resolved: ResolvedPlot, *, quiet: bool = False
) -> list[_XTicks]:
    """The categorical tick labels of each labelled axes. A numeric x axis is
    left to matplotlib's locator, which already spaces its ticks — as is
    the value axis a horizontal kind draws along x (its categories are
    ``_fit_category_labels``')."""
    if resolved.kind is PlotKind.HEATMAP or is_horizontal(resolved.kind) or not (
        resolved.x_plan or is_categorical_x(resolved)
    ):
        return []
    hide = (len(resolved.x_layers) - 1) in _legend_duplicate_depths(resolved)
    if hide and not quiet:
        Log.info(
            "x tick labels hidden: %r is the colour layer and the legend lists it",
            resolved.color_factor,
            layer=LAYER,
        )
    collected = []
    for ax in labelled:
        # Every tick, unfiltered: a FixedFormatter labels by tick INDEX, so
        # dropping one would shift every label after it.
        locs = [float(v) for v in ax.get_xticks()]
        labels = [
            str(text) for text in ax.xaxis.get_major_formatter().format_ticks(locs)
        ]
        collected.append(_XTicks(ax, locs, [""] * len(labels) if hide else labels))
    return collected


def _positions_pt(fig, ax, xs) -> list[float]:
    """Data x positions on ``ax`` as points from the figure's left edge."""
    if not len(xs):
        return []
    # get_xlim() first: autoscaling is deferred, and transData reads the view
    # limits WITHOUT bringing them up to date. Measured on a stale range, the
    # labels were fitted to room they did not have (graph1 overlapped) or
    # denied room they had (a 20pt label shrank to 19pt).
    ax.get_xlim()
    pixels = ax.transData.transform([(float(x), 0.0) for x in xs])[:, 0]
    return [_pt(fig, value) for value in pixels]


def _fit_x_ticks(fig, ticks: list[_XTicks], resolved: ResolvedPlot):
    """One :class:`LabelFit` for every labelled panel, measured on the
    current layout. Returns ``(fit, rows)``; rows are kept for the log."""
    plan = resolved.x_plan
    # Thinning keeps each innermost bracket's first and last label.
    spans = (
        [(g.start, g.end) for g in plan.groups if g.depth == plan.depth - 1]
        if plan and plan.groups
        else []
    )
    # Spans index `plan.order`; only meaningful when the ticks ARE that order.
    rows = [
        LabelRow(
            item.labels,
            _positions_pt(fig, item.ax, item.locs),
            groups=spans if plan and len(item.locs) == len(plan.order) else [],
        )
        for item in ticks
    ]
    for item, row in zip(ticks, rows):
        Log.debug(
            "x tick fit input: xlim=%s axes width %.1fpt, %d tick(s) at %s…%spt",
            tuple(round(v, 3) for v in item.ax.get_xlim()),
            _pt(fig, item.ax.get_window_extent(fig.canvas.get_renderer()).width),
            len(row.positions),
            round(row.positions[0], 1) if row.positions else "-",
            round(row.positions[-1], 1) if row.positions else "-",
            layer=LAYER,
        )
    style = resolved.spec.style
    sizes = sizes_for(resolved)
    policy = replace(
        TICK_POLICY,
        pin_rotation=style.tick_rotation,
        pin_font_pt=sizes.x_ticks if sizes.is_pinned("x_ticks") else None,
        pin_every=style.tick_every,
    )
    fit = fit_labels(rows, sizes.x_ticks, _text_measure(fig), policy)
    return fit, rows


def _apply_x_fit(ticks: list[_XTicks], fit: LabelFit) -> None:
    """Draw the decision. A rotated label is right-anchored at its tick with
    its centre line through it — the geometry ``ticklabels`` fitted."""
    rotated = fit.rotation != 0
    for item, texts in zip(ticks, fit.rows):
        item.ax.set_xticks(item.locs)
        item.ax.set_xticklabels(
            list(texts),
            fontsize=fit.font_pt,
            rotation=fit.rotation,
            ha="right" if rotated else "center",
            va="center" if rotated else "top",
            rotation_mode="anchor" if rotated else "default",
            multialignment="center",
        )


def _same_decision(a: LabelFit, b: LabelFit) -> bool:
    return (a.rows, a.font_pt, a.rotation, a.every) == (
        b.rows,
        b.font_pt,
        b.rotation,
        b.every,
    )


def _log_fit(what: str, fit: LabelFit, rows: list[LabelRow], measure) -> None:
    """INFO: what was decided and why; WARN when it still overlaps."""
    gaps: list[float] = []
    for row in rows:
        shown = [at for at, label in zip(row.positions, row.labels) if label]
        gaps.extend(b - a for a, b in zip(shown, shown[1:]))
    widest = max(
        (
            label_block(label, fit.font_pt, measure)[0]
            for row in rows
            for label in row.labels
            if label
        ),
        default=0.0,
    )
    Log.info(
        "%s: %d panel row(s), %d position(s), narrowest slot %.1fpt, widest "
        "label %.1fpt at the fitted font -> %s",
        what,
        len(rows),
        max((len(row.labels) for row in rows), default=0),
        min(gaps, default=0.0),
        widest,
        fit.describe(),
        layer=LAYER,
    )
    if not fit.fits:
        Log.warn(
            "%s still overlap by %.1fpt after every allowed step — widen the "
            "figure, lower the font size or show fewer positions (names are "
            "never thinned, only numbered labels are)",
            what,
            fit.worst_overlap_pt,
            layer=LAYER,
        )


def _tick_label_depth_pt(fig, ax, renderer) -> float:
    """How far below the axes' bottom edge its tick labels reach, in points.
    Measured, so a rotated or wrapped label pushes the brackets down with it."""
    bottoms = [
        text.get_window_extent(renderer).y0
        for _value, text in drawn_ticks(ax.xaxis)
        if text.get_text()
    ]
    if not bottoms:
        return 0.0
    return max(0.0, _pt(fig, ax.get_window_extent(renderer).y0 - min(bottoms)))


def _draw_x_groups(
    fig, ticks: list[_XTicks], resolved: ResolvedPlot
) -> tuple[LabelFit, BracketGeometry] | None:
    """Label and bracket each higher x layer beneath the tick labels.

    x in DATA space (leaf positions are data positions on a categorical axis);
    y a fixed number of POINTS below the measured bottom of the tick labels,
    one row per layer (``base.BracketGeometry``, which the preview draws from
    too). The labels are fitted like the ticks
    (``ticklabels.BRACKET_POLICY``: shrink and wrap, never rotate or thin). The
    axis title, when there is one, is pushed below the last row. Returns the
    fit and the deepest panel's geometry.
    """
    from matplotlib.lines import Line2D
    from matplotlib.transforms import blended_transform_factory, offset_copy

    plan = resolved.x_plan
    if not plan or not plan.groups or not ticks:
        return None
    hidden = _legend_duplicate_depths(resolved)
    fig.draw_without_rendering()
    renderer = fig.canvas.get_renderer()
    measure = _text_measure(fig)
    depths = sorted({group.depth for group in plan.groups})
    by_depth = {d: [g for g in plan.groups if g.depth == d] for d in depths}

    rows = [
        LabelRow(
            ["" if depth in hidden else g.label for g in by_depth[depth]],
            _positions_pt(fig, item.ax, [g.centre for g in by_depth[depth]]),
        )
        for item in ticks
        for depth in depths
    ]
    sizes = sizes_for(resolved)
    policy = replace(
        BRACKET_POLICY,
        pin_font_pt=sizes.groups if sizes.is_pinned("groups") else None,
    )
    fit = fit_labels(rows, sizes.groups, measure, policy)
    _log_fit("x bracket labels", fit, rows, measure)
    row_height = max(
        (
            label_block(text, fit.font_pt, measure)[1]
            for row in fit.rows
            for text in row
            if text
        ),
        default=0.0,
    )
    fitted = iter(fit.rows)
    deepest: BracketGeometry | None = None
    for item in ticks:
        ax = item.ax
        geometry = BracketGeometry(_tick_label_depth_pt(fig, ax, renderer), row_height)
        if deepest is None or geometry.tick_depth_pt > deepest.tick_depth_pt:
            deepest = geometry
        blended = blended_transform_factory(ax.transData, ax.transAxes)
        texts_by_depth = {depth: next(fitted) for depth in depths}
        shown = {depth for depth, texts in texts_by_depth.items() if any(texts)}
        if any(item.labels):
            shown.add(plan.depth)
        ruled = ruled_bracket_depths(plan.depth, shown)
        for depth in depths:
            texts = texts_by_depth[depth]
            if depth in shown and depth not in ruled:
                Log.debug(
                    "x bracket row %r: nothing shown above it, rules omitted",
                    resolved.x_layers[depth] if depth < len(resolved.x_layers) else depth,
                    layer=LAYER,
                )
            rule = offset_copy(
                blended, fig=fig, y=-geometry.rule_pt(depth, plan.depth), units="points"
            )
            under = offset_copy(
                blended, fig=fig, y=-geometry.label_pt(depth, plan.depth), units="points"
            )
            if not any(texts):
                # A row with no label shown (hide_legend_ticks: the legend
                # names it) draws no rules either: a bare line names nothing.
                Log.debug(
                    "x bracket row %r: no label shown, rules omitted",
                    resolved.x_layers[depth] if depth < len(resolved.x_layers) else depth,
                    layer=LAYER,
                )
            for group, text in zip(by_depth[depth], texts):
                if not text:
                    continue
                if depth in ruled:
                    # add_artist, not plot(): a plotted line would join the data
                    # limits and could move the ticks the labels were fitted to.
                    ax.add_artist(
                        Line2D(
                            [group.start - X_GROUP_OVERHANG, group.end + X_GROUP_OVERHANG],
                            [0.0, 0.0],
                            transform=rule,
                            color="#888888",
                            linewidth=0.8,
                            clip_on=False,
                        )
                    )
                ax.text(
                    group.centre,
                    0.0,
                    text,
                    transform=under,
                    ha="center",
                    va="top",
                    multialignment="center",
                    fontsize=fit.font_pt,
                    clip_on=False,
                    gid=X_GROUP_LABEL_GID,
                )
        ax.xaxis.labelpad = geometry.title_pad_pt(plan.depth)
    Log.debug("x bracket rows: %s", deepest.describe(), layer=LAYER)
    return fit, deepest


def _shared_x_title(
    fig, labelled: list[tuple[int, int, Any]], resolved: ResolvedPlot, *, y: float = 0.0
) -> float:
    """One x title under the whole figure when several COLUMNS would each
    repeat it; returns the fraction of the figure height it reserves.

    Each column's copy was centred under its own panel, so a title wider than
    a panel ran into its neighbour's (spec/images/graph2.png). A single
    column keeps the ordinary per-axes title. ``y`` is where it sits (a
    figure fraction): above a legend that is below the panels. Safe to call
    again with a new ``y`` — matplotlib keeps one supxlabel per figure.

    Not for a horizontal kind: its bottom title is the VALUE axis's, which
    names each faceted panel (``_apply_horizontal_cosmetics``), so the
    columns do not repeat one text.
    """
    title = resolved.labels.x
    if is_horizontal(resolved.kind) or not title or len({col for _, col, _ in labelled}) < 2:
        return 0.0
    for _, _, ax in labelled:
        ax.set_xlabel("")
    text = fig.supxlabel(
        title, y=y + 0.01, va="bottom", fontsize=sizes_for(resolved).x_label
    )
    height = text.get_window_extent(fig.canvas.get_renderer()).height
    figure_height = fig.get_size_inches()[1] * fig.dpi or 1.0
    reserved = (height + 2 * X_GROUP_GAP_PT * fig.dpi / 72.0) / figure_height
    Log.debug("x title %r drawn once for %d columns", title, len(labelled), layer=LAYER)
    return min(0.25, reserved)


def _fit_x_labels(fig, labelled: list[Any], resolved: ResolvedPlot, rect) -> None:
    """Fit the tick labels, lay out again, confirm, then draw the brackets.

    Two measurements, because fitting changes the layout it was measured on:
    a rotated label deepens the bottom margin, which can narrow the panels a
    little. The second pass refits on the new widths; if the decision holds,
    that is the answer.
    """
    ticks = _collect_x_ticks(labelled, resolved)
    if not ticks:
        return
    positions = sum(len(t.labels) for t in ticks)
    # Phases, because this is the largest phase of render_mpl on a crowded
    # axis (scistack-debug.log 2026-11-03: 1.7-2.4 s of a 4.3 s layout at 105
    # positions) and which of the fits, layouts or brackets costs it was
    # unknown. Each tight_layout is its own phase.
    with Log.timer("fit_x_labels", layer=LAYER, extra=f"{positions} label(s)") as timer:
        with timer.phase("fit"):
            fit, rows = _fit_x_ticks(fig, ticks, resolved)
            _apply_x_fit(ticks, fit)
        with timer.phase("tight_layout_after_fit"):
            fig.tight_layout(rect=rect)
        with timer.phase("refit"):
            refit, rows = _fit_x_ticks(fig, ticks, resolved)
        if not _same_decision(fit, refit):
            Log.debug("x tick labels refitted after layout: %s", refit.describe(), layer=LAYER)
            with timer.phase("tight_layout_after_refit"):
                _apply_x_fit(ticks, refit)
                fig.tight_layout(rect=rect)
            fit = refit
        with timer.phase("log_fit"):
            _log_fit("x tick labels", fit, rows, _text_measure(fig))
        with timer.phase("draw_brackets"):
            drawn = _draw_x_groups(fig, ticks, resolved)
        brackets, geometry = drawn if drawn is not None else (None, None)
        if drawn is not None:
            with timer.phase("tight_layout_after_brackets"):
                fig.tight_layout(rect=rect)
        # The decisions travel with the Figure, so a caller (a test today, the
        # GUI's "labels still overlap" notice later) can read what was decided
        # instead of re-deriving it from the drawing.
        setattr(
            fig,
            LABEL_FIT_ATTR,
            {"ticks": fit, "brackets": brackets, "bracket_geometry": geometry},
        )
        if fit.fits:
            with timer.phase("verify"):
                _verify_x_ticks(fig, ticks, fit)


# ---------------------------------------------------------------------------
# A horizontal kind's category labels (spec.is_horizontal): the same fit and
# the same brackets as the x axis above, stacked down the left instead.


def _stacked_measure(fig) -> Measure:
    """``_text_measure`` returning ``(height, width)``: labels stacked down a
    vertical axis compete by their HEIGHTS (``ticklabels.STACKED_TICK_POLICY``)."""
    measure = _text_measure(fig)

    def stacked(text: str, font_pt: float) -> tuple[float, float]:
        width, height = measure(text, font_pt)
        return height, width

    return stacked


def _y_positions_pt(fig, ax, ys) -> list[float]:
    """Data y positions on ``ax`` as points DOWN from the figure's bottom
    edge, negated — so on the inverted category axis the first level (at the
    top) comes first and positions ascend with the index, as ``fit_labels``
    expects."""
    if not len(ys):
        return []
    ax.get_ylim()  # bring a deferred autoscale up to date (see _positions_pt)
    pixels = ax.transData.transform([(0.0, float(y)) for y in ys])[:, 1]
    return [-_pt(fig, value) for value in pixels]


def _fit_y_ticks(fig, ticks: list[_XTicks], resolved: ResolvedPlot):
    """``_fit_x_ticks`` for categories stacked on the y axis: one
    :class:`LabelFit` for every labelled panel, at the y tick size."""
    plan = resolved.x_plan
    spans = (
        [(g.start, g.end) for g in plan.groups if g.depth == plan.depth - 1]
        if plan and plan.groups
        else []
    )
    rows = [
        LabelRow(
            item.labels,
            _y_positions_pt(fig, item.ax, item.locs),
            groups=spans if plan and len(item.locs) == len(plan.order) else [],
        )
        for item in ticks
    ]
    sizes = sizes_for(resolved)
    policy = replace(
        STACKED_TICK_POLICY,
        pin_font_pt=sizes.y_ticks if sizes.is_pinned("y_ticks") else None,
        pin_every=resolved.spec.style.tick_every,
    )
    return fit_labels(rows, sizes.y_ticks, _stacked_measure(fig), policy), rows


def _apply_y_fit(ticks: list[_XTicks], fit: LabelFit) -> None:
    for item, texts in zip(ticks, fit.rows):
        item.ax.set_yticks(item.locs)
        item.ax.set_yticklabels(list(texts), fontsize=fit.font_pt)


def _fit_category_labels(fig, axes, n_rows: int, n_cols: int, resolved: ResolvedPlot, rect) -> None:
    """A horizontal kind's ``_fit_x_labels``: fit the category labels down
    the left, lay out again, confirm, then hang the brackets to their left.

    The decision is recorded as the figure's ``"ticks"`` — they ARE its
    category ticks — so the auto text size, the preview and the exported
    code read it exactly as they read a vertical axis's.
    """
    if not is_horizontal(resolved.kind) or not (resolved.x_plan or is_categorical_x(resolved)):
        return
    labelled = [
        axes[row][col]
        for row in range(n_rows)
        for col in range(n_cols)
        if axes[row][col].get_visible() and shows_category_labels(resolved, row, col)
    ]
    if not labelled:
        return
    hide = (len(resolved.x_layers) - 1) in _legend_duplicate_depths(resolved)
    if hide:
        Log.info(
            "y category labels hidden: %r is the colour layer and the legend lists it",
            resolved.color_factor,
            layer=LAYER,
        )
    ticks = []
    for ax in labelled:
        locs = [float(v) for v in ax.get_yticks()]
        labels = [str(text) for text in ax.yaxis.get_major_formatter().format_ticks(locs)]
        ticks.append(_XTicks(ax, locs, [""] * len(labels) if hide else labels))
    fit, rows = _fit_y_ticks(fig, ticks, resolved)
    _apply_y_fit(ticks, fit)
    fig.tight_layout(rect=rect)
    refit, rows = _fit_y_ticks(fig, ticks, resolved)
    if not _same_decision(fit, refit):
        Log.debug("y category labels refitted after layout: %s", refit.describe(), layer=LAYER)
        _apply_y_fit(ticks, refit)
        fig.tight_layout(rect=rect)
        fit = refit
    _log_fit("y category labels", fit, rows, _stacked_measure(fig))
    drawn = _draw_y_groups(fig, ticks, resolved)
    brackets, geometry = drawn if drawn is not None else (None, None)
    if drawn is not None:
        fig.tight_layout(rect=rect)
    setattr(
        fig,
        LABEL_FIT_ATTR,
        {"ticks": fit, "brackets": brackets, "bracket_geometry": geometry},
    )


def _tick_label_reach_left_pt(fig, ax, renderer) -> float:
    """How far left of the axes' left edge its y tick labels reach, in points
    (``_tick_label_depth_pt`` turned): where the first bracket column starts."""
    lefts = [
        text.get_window_extent(renderer).x0
        for _value, text in drawn_ticks(ax.yaxis)
        if text.get_text()
    ]
    if not lefts:
        return 0.0
    return max(0.0, _pt(fig, ax.get_window_extent(renderer).x0 - min(lefts)))


def _draw_y_groups(
    fig, ticks: list[_XTicks], resolved: ResolvedPlot
) -> tuple[LabelFit, BracketGeometry] | None:
    """``_draw_x_groups`` turned 90 degrees: each higher category layer is a
    vertical rule beside the leaves it spans and a label to its left, one
    column per layer, outermost furthest left (user, 2026-10-26).

    y in DATA space, x a fixed number of POINTS left of the measured tick
    labels (``base.BracketGeometry``, read along x: its ``row_height_pt`` is
    the widest fitted bracket label, so every column clears it). The labels
    are fitted by their heights (``ticklabels.STACKED_BRACKET_POLICY``:
    shrink only). The y title is pushed left of the last column.
    """
    from matplotlib.lines import Line2D
    from matplotlib.transforms import blended_transform_factory, offset_copy

    plan = resolved.x_plan
    if not plan or not plan.groups or not ticks:
        return None
    hidden = _legend_duplicate_depths(resolved)
    fig.draw_without_rendering()
    renderer = fig.canvas.get_renderer()
    measure = _text_measure(fig)
    stacked = _stacked_measure(fig)
    depths = sorted({group.depth for group in plan.groups})
    by_depth = {d: [g for g in plan.groups if g.depth == d] for d in depths}

    rows = [
        LabelRow(
            ["" if depth in hidden else g.label for g in by_depth[depth]],
            _y_positions_pt(fig, item.ax, [g.centre for g in by_depth[depth]]),
        )
        for item in ticks
        for depth in depths
    ]
    sizes = sizes_for(resolved)
    policy = replace(
        STACKED_BRACKET_POLICY,
        pin_font_pt=sizes.groups if sizes.is_pinned("groups") else None,
    )
    fit = fit_labels(rows, sizes.groups, stacked, policy)
    _log_fit("y bracket labels", fit, rows, stacked)
    column_width = max(
        (
            label_block(text, fit.font_pt, measure)[0]
            for row in fit.rows
            for text in row
            if text
        ),
        default=0.0,
    )
    fitted = iter(fit.rows)
    deepest: BracketGeometry | None = None
    for item in ticks:
        ax = item.ax
        geometry = BracketGeometry(_tick_label_reach_left_pt(fig, ax, renderer), column_width)
        if deepest is None or geometry.tick_depth_pt > deepest.tick_depth_pt:
            deepest = geometry
        # x in axes fractions (0 = the left edge), y in data.
        blended = blended_transform_factory(ax.transAxes, ax.transData)
        texts_by_depth = {depth: next(fitted) for depth in depths}
        shown = {depth for depth, texts in texts_by_depth.items() if any(texts)}
        if any(item.labels):
            shown.add(plan.depth)
        ruled = ruled_bracket_depths(plan.depth, shown)
        for depth in depths:
            texts = texts_by_depth[depth]
            rule = offset_copy(
                blended, fig=fig, x=-geometry.rule_pt(depth, plan.depth), units="points"
            )
            beside = offset_copy(
                blended, fig=fig, x=-geometry.label_pt(depth, plan.depth), units="points"
            )
            for group, text in zip(by_depth[depth], texts):
                if not text:
                    continue
                if depth in ruled:
                    ax.add_artist(
                        Line2D(
                            [0.0, 0.0],
                            [group.start - X_GROUP_OVERHANG, group.end + X_GROUP_OVERHANG],
                            transform=rule,
                            color="#888888",
                            linewidth=0.8,
                            clip_on=False,
                        )
                    )
                ax.text(
                    0.0,
                    group.centre,
                    text,
                    transform=beside,
                    ha="right",
                    va="center",
                    multialignment="right",
                    fontsize=fit.font_pt,
                    clip_on=False,
                    gid=X_GROUP_LABEL_GID,
                )
        ax.yaxis.labelpad = geometry.title_pad_pt(plan.depth)
    Log.debug(
        "y bracket columns: tick labels reach %.1fpt left of the axes, columns %.1fpt apart",
        deepest.tick_depth_pt,
        deepest.step_pt,
        layer=LAYER,
    )
    return fit, deepest


#: Attribute on a rendered Figure holding its measured ``base.GridReach``.
GRID_REACH_ATTR = "scistackplot_grid_reach"

#: matplotlib gid of a bracket row's label, so the auto text size can find
#: them (``layout_report``).
X_GROUP_LABEL_GID = "x-group-label"


def _grid_reach(fig, axes, n_rows: int, n_cols: int) -> GridReach:
    """How far each visible panel's text reaches outside its axes, measured on
    the final layout (see ``base.GridReach``). Also WARNs when a panel's text
    already runs into its neighbour here, in the export itself."""
    fig.draw_without_rendering()
    renderer = fig.canvas.get_renderer()
    left = {"outer": 0.0, "inner": 0.0}
    below = {"outer": 0.0, "inner": 0.0}
    boxes = {}
    for row in range(n_rows):
        for col in range(n_cols):
            ax = axes[row][col]
            if not ax.get_visible():
                continue
            box = ax.get_window_extent(renderer)
            tight = ax.get_tightbbox(renderer)
            boxes[(row, col)] = (box, tight)
            side = "outer" if col == 0 else "inner"
            left[side] = max(left[side], _pt(fig, box.x0 - tight.x0))
            side = "outer" if row == n_rows - 1 else "inner"
            below[side] = max(below[side], _pt(fig, box.y0 - tight.y0))
    overlap = {"left": 0.0, "below": 0.0}
    for (row, col), (box, tight) in boxes.items():
        neighbour = boxes.get((row, col - 1))
        if neighbour is not None and tight.x0 < neighbour[0].x1:
            overlap["left"] = max(overlap["left"], _pt(fig, neighbour[0].x1 - tight.x0))
            Log.warn(
                "panel (%d,%d): its y labels run %.1fpt into the panel on its left",
                row, col, _pt(fig, neighbour[0].x1 - tight.x0), layer=LAYER,
            )
        neighbour = boxes.get((row + 1, col))
        if neighbour is not None and tight.y0 < neighbour[0].y1:
            overlap["below"] = max(overlap["below"], _pt(fig, neighbour[0].y1 - tight.y0))
            Log.warn(
                "panel (%d,%d): its x labels run %.1fpt into the panel below",
                row, col, _pt(fig, neighbour[0].y1 - tight.y0), layer=LAYER,
            )
    reach = GridReach(
        left_outer_pt=left["outer"],
        left_inner_pt=left["inner"],
        below_outer_pt=below["outer"],
        below_inner_pt=below["inner"],
        left_overlap_pt=overlap["left"],
        below_overlap_pt=overlap["below"],
    )
    Log.debug("panel text reach: %s", reach.describe(), layer=LAYER)
    return reach


def drawn_ticks(axis) -> list[tuple[float, Any]]:
    """``(value, label)`` of each major tick label matplotlib actually DRAWS.

    The one owner of "which tick labels exist" for every measurement. NOT
    ``axis.get_ticklabels()``: that returns a label for every position the
    locator proposes, and an ``AutoLocator`` steps one tick past each end of
    the view. Those labels are positioned beyond the axes and never drawn
    (``Axis._update_ticks`` drops them at draw time), but they measure — so
    the auto text size read a 1x1 figure's y ticks as running 0.43 in off the
    canvas and held them at the band's floor (C-Brace, 2026-10-14).

    The in-view rule is matplotlib's own: the tick's transformed position
    within the transformed view interval, with a relative tolerance.
    """
    axis.get_majorticklabels()  # positions every tick at its current loc
    locs = np.asarray(axis.get_majorticklocs(), dtype=float)
    if locs.size == 0:
        return []
    transform = axis.get_transform()
    lo, hi = sorted(transform.transform(np.asarray(axis.get_view_interval(), dtype=float)))
    tol = 1e-10 * max(abs(hi - lo), 1e-300)
    out = []
    for loc, loc_t, tick in zip(locs, transform.transform(locs), axis.get_major_ticks(len(locs))):
        if not (lo - tol <= loc_t <= hi + tol):
            continue
        for label in (tick.label1, tick.label2):
            if label.get_visible():
                out.append((float(loc), label))
    return out


#: Attribute on a rendered Figure holding ``tuple[base.AxisText, ...]``: every
#: visible panel's y text, and each NUMERIC x axis's text.
AXIS_TEXT_ATTR = "scistackplot_axis_text"


def _axis_text(fig, axes, n_rows: int, n_cols: int, resolved: ResolvedPlot) -> tuple:
    """Each visible panel's drawn ticks and its title's distance from them,
    on the final layout, for the preview to copy (``base.AxisText``): the y
    axis always, the x axis when it is numeric (``is_numeric_axis``)."""
    renderer = fig.canvas.get_renderer()
    out = []
    copied = kept = 0
    for row in range(n_rows):
        for col in range(n_cols):
            ax = axes[row][col]
            if not ax.get_visible():
                continue
            for side, axis in (("y", ax.yaxis), ("x", ax.xaxis)):
                if side == "x" and not is_numeric_axis(axis):
                    continue
                item, reason = _one_axis_text(fig, renderer, ax, side, axis, row, col, resolved)
                out.append(item)
                if reason is None:
                    copied += 1
                else:
                    kept += 1
                    Log.debug(
                        "panel (%d,%d): %s tick text not copied to the preview (%s)",
                        row, col, side, reason, layer=LAYER,
                    )
    Log.debug(
        "axis text: %d axis/axes copied to the preview, %d left to plotly; title gaps %s",
        copied, kept, [(a.axis, a.title_gap_pt) for a in out], layer=LAYER,
    )
    return tuple(out)


def _one_axis_text(fig, renderer, ax, side: str, axis, row: int, col: int, resolved):
    """``(AxisText, reason not copied | None)`` for one axis of one panel."""
    ticks = drawn_ticks(axis)
    # One entry per value (label1 and label2 may both be drawn).
    first = dict(reversed([(v, text.get_text()) for v, text in ticks]))
    values = tuple(sorted(first))
    texts = tuple(first[v] for v in values)
    offset = axis.get_offset_text().get_text()
    reason = None
    if resolved.kind is PlotKind.HEATMAP:
        reason = "heatmap"
    elif offset:
        reason = f"offset {offset!r}"
    elif any("$" in t for t in texts):
        reason = "mathtext"
    shown = [text for _, text in ticks if text.get_text()]
    gap = None
    title = axis.label
    if title.get_visible() and title.get_text():
        box = title.get_window_extent(renderer)
        if side == "y":
            edge = (
                min(t.get_window_extent(renderer).x0 for t in shown)
                if shown
                else ax.get_window_extent(renderer).x0
            )
            distance = edge - box.x1
        else:
            edge = (
                min(t.get_window_extent(renderer).y0 for t in shown)
                if shown
                else ax.get_window_extent(renderer).y0
            )
            distance = edge - box.y1
        gap = round(max(0.0, _pt(fig, distance)), 2)
    limits = None
    if side == "x" and ax.get_xscale() == "linear":
        from matplotlib.dates import DateLocator

        # A date axis's limits are matplotlib date numbers, which mean
        # nothing on plotly's date axis; a log axis's range is in other units.
        if not isinstance(axis.get_major_locator(), DateLocator):
            low, high = ax.get_xlim()
            limits = (float(low), float(high))
    return (
        AxisText(side, row, col, values, texts if reason is None else None, gap, limits),
        reason,
    )


def _verify_x_ticks(fig, ticks: list[_XTicks], fit: LabelFit) -> None:
    """Check the DRAWN labels against the decision, and WARN if they collide.

    The fit is only as good as the positions and extents it was given; a
    wrong measurement (a stale axis range, a font the renderer substitutes)
    would otherwise surface only as an unreadable PNG. Upright and 90 degree
    labels only, where a label's bounding box is the text itself.
    """
    if fit.rotation not in (0, 90):
        return
    fig.draw_without_rendering()
    renderer = fig.canvas.get_renderer()
    for item in ticks:
        drawn = sorted(
            (
                text.get_window_extent(renderer)
                for _value, text in drawn_ticks(item.ax.xaxis)
                if text.get_text()
            ),
            key=lambda box: box.x0,
        )
        worst = max(
            (_pt(fig, a.x1 - b.x0) for a, b in zip(drawn, drawn[1:])), default=0.0
        )
        if worst > 0.5:
            Log.warn(
                "x tick labels were fitted (%s) but the drawn labels overlap by "
                "%.1fpt — the measurement disagrees with the drawing",
                fit.describe(),
                worst,
                layer=LAYER,
            )


#: Breathing room between the panels and the legend strip, as a fraction of the
#: figure width.
LEGEND_PAD = 0.02

#: Share of the figure width a legend at the right may take. Past it the
#: legend is narrowed (title wrapped, shorter line samples, smaller text) and,
#: if still too wide, moved below the panels. The old cap was 0.4, and at it a
#: 14-subject legend took half of spec/images/graph2.png.
LEGEND_BUDGET = 0.30

#: Widest a legend BELOW the panels may be, as a share of the figure width;
#: columns are added until it is.
LEGEND_BELOW_WIDTH = 0.95

#: Tallest a legend below the panels should be, as a share of the figure
#: height, before its text shrinks (and past which the log WARNs).
LEGEND_BELOW_HEIGHT = 0.4

#: matplotlib's defaults, and the shortened line samples of the narrowing step.
LEGEND_HANDLES = {"handlelength": 2.0, "handletextpad": 0.8}
LEGEND_SHORT_HANDLES = {"handlelength": 1.0, "handletextpad": 0.4}

#: Attribute on a rendered Figure describing where its legend went and why.
LEGEND_ATTR = "scistackplot_legend"


@dataclass
class _Legend:
    """The drawn legend and what it reserves. One per figure."""

    artist: Any
    handles: list[Any]
    labels: list[str]
    #: The title's blocks ("session", "subject"), joined per placement.
    blocks: list[str]
    font_pt: float
    below: bool = False
    #: Where it was drawn (``reduce.legendplace``): a side, above / below,
    #: or a corner. Never "auto": this is the place decided. ``below`` is
    #: ``where == "below"``, kept for its readers.
    where: str = LEGEND_RIGHT
    #: The index of the panel a corner legend is in (``resolved.panels``).
    panel: int | None = None
    #: Fractions of the figure the layout keeps free for it.
    width_frac: float = 0.0
    height_frac: float = 0.0
    columns: int = 1
    steps: list[str] = field(default_factory=list)
    reason: str = ""
    #: The title's size: fixed (``text.legend_title``) or the entries' size.
    title_pt: float | None = None
    #: The resolved text sizes the legend was fitted with (textsize owner).
    text: ResolvedSizes | None = None

    def describe(self) -> dict:
        return {
            "below": self.below,
            "where": self.where,
            "panel": self.panel,
            "font_pt": self.font_pt,
            "title_font_pt": self.title_pt if self.title_pt is not None else self.font_pt,
            "columns": self.columns,
            "width_frac": round(self.width_frac, 3),
            "height_frac": round(self.height_frac, 3),
            "steps": list(self.steps),
            "reason": self.reason,
        }


def _legend_entries(fig, resolved: ResolvedPlot):
    """``(handles, labels, title blocks)`` for the figure legend, or None."""
    if not shows_legend(resolved):
        Log.debug(
            "legend omitted: %d colour level(s) drawn for %r",
            len(legend_levels(resolved)),
            resolved.labels.color,
            layer=LAYER,
        )
        return None
    # Every VISIBLE axes, not just the first: with facets, a level can be
    # absent from panel 1 and present in panel 5, and reading one panel's
    # handles would drop it from the legend of a figure that draws it.
    unique: dict[str, Any] = {}
    for ax in fig.axes:
        if not ax.get_visible():
            continue
        handles, labels = ax.get_legend_handles_labels()
        for handle, label in zip(handles, labels, strict=False):
            unique.setdefault(label, handle)
    if not unique:
        return None
    # The colour block FIRST, in legend order (`legend_entry_labels`): handles
    # are gathered axes by axes, so a level missing from the first panel
    # would otherwise be listed after levels declared later.
    colour_labels = [label for label in legend_entry_labels(resolved) if label in unique]
    unique = {
        **{label: unique[label] for label in colour_labels},
        **{k: v for k, v in unique.items() if k not in colour_labels},
    }
    Log.debug("export legend order: %s", list(unique), layer=LAYER)
    # The overlay's block goes LAST, in its levels' order. matplotlib lists
    # an axes' Line2D handles before its bar containers, so gathered as-is
    # the subjects would precede the bars they sit on.
    sample_labels = [resolved.text.sample_level(level) for level in sample_legend_levels(resolved)]
    if len(sample_labels) > 1:
        unique = {
            **{k: v for k, v in unique.items() if k not in sample_labels},
            **{k: unique[k] for k in sample_labels if k in unique},
        }
    # One title naming every block: the colours, the dash styles, and the
    # overlay's own colour key when its levels are listed too.
    blocks = [
        t
        for t in (
            resolved.labels.color,
            resolved.labels.dash,
            resolved.labels.sample if len(sample_labels) > 1 else None,
        )
        if t
    ]
    return list(unique.values()), list(unique.keys()), blocks


def _legend_title(blocks: list[str], wrapped: bool) -> str | None:
    """``"a / b"``, or one block per line (``"a /\\nb"``) when wrapped — the
    title is usually the legend's widest line."""
    if not blocks:
        return None
    return " /\n".join(blocks) if wrapped else " / ".join(blocks)


def _draw_legend(
    fig, handles, labels, title, font_pt, *, title_pt=None, below=False, columns=1,
    handle_style=None, where=None, top=1.0, ax=None,
):
    """Draw the legend at *where* (``reduce.legendplace``; ``below=True``
    is the older spelling of "below"). *top* is the figure fraction a legend
    above the panels hangs from (under the figure title); *ax* is the panel a
    corner legend is drawn inside."""
    style = handle_style or LEGEND_HANDLES
    place = where or (LEGEND_BELOW if below else LEGEND_RIGHT)
    if place == LEGEND_BELOW:
        kwargs = {"loc": "lower center", "bbox_to_anchor": (0.5, 0.0), "ncol": columns}
    elif place == LEGEND_ABOVE:
        kwargs = {"loc": "upper center", "bbox_to_anchor": (0.5, top), "ncol": columns}
    elif place == LEGEND_LEFT:
        kwargs = {"loc": "center left"}
    elif is_inside(place):
        kwargs = {"loc": corner_words(place)}
    else:
        kwargs = {"loc": "center right"}
    owner = ax if ax is not None else fig
    return owner.legend(
        handles,
        labels,
        title=title,
        # Inside a panel it sits over the marks: a frame keeps it readable.
        frameon=ax is not None,
        fontsize=font_pt,
        # Unfixed, the title follows the entries through every shrink.
        title_fontsize=title_pt if title_pt is not None else font_pt,
        **style,
        **kwargs,
    )


def _legend_size(fig, artist, labels, title) -> tuple[float, float]:
    """``(width, height)`` of a drawn legend as fractions of the figure."""
    width_px = fig.get_size_inches()[0] * fig.dpi or 1.0
    height_px = fig.get_size_inches()[1] * fig.dpi or 1.0
    try:
        box = artist.get_window_extent(fig.canvas.get_renderer())
        return box.width / width_px, box.height / height_px
    except Exception:  # a backend without a usable renderer
        # Estimate rather than reserve nothing: a wrong-by-a-little strip still
        # keeps the legend off the panels, an unmeasured one does not.
        longest = max((len(str(text)) for text in [*labels, title or ""]), default=0)
        inches = 0.55 + 0.085 * longest
        Log.debug(
            "legend width not measurable; estimating %.2fin from %d labels",
            inches,
            len(list(labels)),
            layer=LAYER,
        )
        return inches * fig.dpi / width_px, 0.0


def _legend_ladder(sizes: ResolvedSizes) -> list[float]:
    """The entry sizes the legend fit may try, largest first.

    A FIXED legend size (``text.legend``) is the whole ladder: the fit may
    still wrap the title, shorten the handles or move the legend below, but
    never shrinks what the user set. Otherwise it steps down to the tick
    labels' floor (``LabelPolicy.font_floor``).
    """
    base = sizes.legend
    if sizes.is_pinned("legend"):
        return [base]
    floor = TICK_POLICY.font_floor(base)
    ladder = [base]
    while ladder[-1] - TICK_POLICY.font_step_pt > floor + 1e-6:
        ladder.append(round(ladder[-1] - TICK_POLICY.font_step_pt, 3))
    if floor < base - 1e-6:
        ladder.append(floor)
    return ladder


def _legend_inside(fig, resolved: ResolvedPlot, entries, text, panel_axes) -> _Legend:
    """The legend in a corner of one panel's axes (``style.legend`` a
    corner; ``style.legend_panel`` the panel). One column at the legend's
    own size: nothing is reserved for it and nothing is fitted, since it
    takes no room from the panels."""
    handles, labels, blocks = entries
    style = resolved.spec.style
    index = legend_panel_index(style.legend_panel, [panel.key for panel in resolved.panels])
    ax = (panel_axes or {}).get(index)
    if ax is None:
        ax = next((a for a in fig.axes if a.get_visible()), fig.axes[0])
        Log.warn("legend panel %d has no axes; drawn in the first visible one", index, layer=LAYER)
    size = text.legend
    title_pt = text.legend_title_for(size)
    artist = _draw_legend(
        fig, handles, labels, _legend_title(blocks, len(blocks) > 1), size,
        title_pt=title_pt, where=style.legend, ax=ax,
    )
    Log.info(
        "legend inside panel %d (%s), %s: %d entr(ies), font %gpt",
        index, resolved.panels[index].title or "the only panel", style.legend, len(labels), size,
        layer=LAYER,
    )
    return _Legend(
        artist, handles, labels, blocks, size, where=style.legend, panel=index,
        title_pt=title_pt, text=text, reason="placed inside the panel (style.legend)",
    )


def _apply_legend(fig, resolved: ResolvedPlot, panel_axes=None) -> _Legend | None:
    """Draw the legend where ``style.legend`` says (``reduce.legendplace``).

    Automatic (the default): to the right of the panels, narrowed to fit
    :data:`LEGEND_BUDGET`; below the panels when it cannot be. A side the
    user chose is narrowed the same way but STAYS on that side.

    The narrowing steps, least destructive first: wrap the title at " / ",
    shorten the line samples, shrink the text (never below the tick labels'
    floor, ``LabelPolicy.font_floor``, and never when the size is fixed —
    :func:`_legend_ladder`). None when there is no legend
    (``base.shows_legend``).
    """
    entries = _legend_entries(fig, resolved)
    if entries is None:
        return None
    handles, labels, blocks = entries
    text = sizes_for(resolved)
    sizes = _legend_ladder(text)
    base = sizes[0]
    place = resolved.spec.style.legend
    if is_inside(place):
        return _legend_inside(fig, resolved, entries, text, panel_axes)
    if place in LEGEND_ROWS:
        return _legend_in_rows(
            fig,
            _Legend(None, handles, labels, blocks, base, text=text),
            "placed there (style.legend)",
            where=place,
            moved=False,
        )
    side = LEGEND_LEFT if place == LEGEND_LEFT else LEGEND_RIGHT

    # (step name, wrapped title, handle style, font) in the order tried.
    attempts = [("as_is", False, LEGEND_HANDLES, base)]
    if len(blocks) > 1:
        attempts.append(("wrap_title", True, LEGEND_HANDLES, base))
    wrap = len(blocks) > 1
    attempts.append(("short_handles", wrap, LEGEND_SHORT_HANDLES, base))
    attempts.extend(("shrink", wrap, LEGEND_SHORT_HANDLES, size) for size in sizes[1:])

    steps: list[str] = []
    width = 1.0
    for step, wrapped, style, size in attempts:
        title = _legend_title(blocks, wrapped)
        title_pt = text.legend_title_for(size)
        artist = _draw_legend(
            fig, handles, labels, title, size, title_pt=title_pt, handle_style=style,
            where=side,
        )
        width, _ = _legend_size(fig, artist, labels, title)
        width += LEGEND_PAD
        if step != "as_is" and step not in steps:
            steps.append(step)
        Log.debug(
            "legend at the %s, %s: %.0f%% of the width (budget %.0f%%)",
            side, step, 100 * width, 100 * LEGEND_BUDGET, layer=LAYER,
        )
        if width <= LEGEND_BUDGET:
            legend = _Legend(
                artist, handles, labels, blocks, size,
                width_frac=width, steps=steps, title_pt=title_pt, text=text, where=side,
            )
            Log.info(
                "legend at the %s: %d entr(ies), %.0f%% of the width, font %gpt, "
                "title %gpt%s",
                side, len(labels), 100 * width, size, title_pt,
                f" ({', '.join(steps)})" if steps else "",
                layer=LAYER,
            )
            return legend
        artist.remove()

    if place != LEGEND_AUTO:
        # The user put it on this side: it stays, as narrow as it gets.
        artist = _draw_legend(
            fig, handles, labels, title, size, title_pt=title_pt, handle_style=style,
            where=side,
        )
        Log.warn(
            "the legend at the %s takes %.0f%% of the figure width even narrowed "
            "(budget %.0f%%); it stays there because style.legend says so. Place it "
            "above or below, or leave it automatic, to give the panels the width",
            side, 100 * width, 100 * LEGEND_BUDGET,
            layer=LAYER,
        )
        return _Legend(
            artist, handles, labels, blocks, size,
            width_frac=width, steps=steps, title_pt=title_pt, text=text, where=side,
            reason=f"{100 * width:.0f}% of the width, kept at the {side} (style.legend)",
        )

    return _legend_below(
        fig,
        _Legend(None, handles, labels, blocks, base, steps=steps, text=text),
        f"{100 * width:.0f}% of the width even narrowed (budget {100 * LEGEND_BUDGET:.0f}%)"
        + (" — its font is fixed, so it was not shrunk" if text.is_pinned("legend") else ""),
    )


def _legend_below(fig, legend: _Legend, reason: str) -> _Legend:
    """Move the legend below the panels (:func:`_legend_in_rows`)."""
    return _legend_in_rows(fig, legend, reason, where=LEGEND_BELOW)


def _legend_top(fig) -> tuple[float, float]:
    """``(y, extra)`` for a legend ABOVE the panels: the figure fraction
    it hangs from (just under the figure title, the very top without one)
    and the extra height to reserve for the gap under the title."""
    title = getattr(fig, "_suptitle", None)
    if title is None or not title.get_text():
        return 1.0, 0.0
    pad = X_GROUP_GAP_PT / 72.0 / (fig.get_size_inches()[1] or 1.0)
    try:
        box = title.get_window_extent(fig.canvas.get_renderer())
        height_px = fig.get_size_inches()[1] * fig.dpi or 1.0
        return max(0.5, box.y0 / height_px - pad), 0.02
    except Exception:  # a backend without a usable renderer
        Log.debug("figure title not measurable; legend hung at 0.93", layer=LAYER)
        return 0.93, 0.02


def _legend_in_rows(
    fig, legend: _Legend, reason: str, *, where: str = LEGEND_BELOW, moved: bool = True
) -> _Legend:
    """Draw the legend in rows below (or above) the panels. *moved* says the
    fit put it there (a step of the fit, which the auto text size counts);
    False when the user chose the place.

    As many columns as fit :data:`LEGEND_BELOW_WIDTH` (fewest rows), at the
    full font; if that is still taller than :data:`LEGEND_BELOW_HEIGHT`, the
    text shrinks towards the tick labels' floor (unless it is fixed). The
    height it reserves is the height it has — never capped, since a capped
    reservation is a legend drawn over the panels — and a figure too small
    for it is said so.
    """
    if legend.artist is not None:
        legend.artist.remove()
    text = legend.text
    sizes = _legend_ladder(text)
    base = sizes[0]
    title = _legend_title(legend.blocks, False)
    top, title_gap = _legend_top(fig) if where == LEGEND_ABOVE else (1.0, 0.0)

    artist = None
    for size in sizes:
        title_pt = text.legend_title_for(size)
        for columns in range(len(legend.labels), 0, -1):
            if artist is not None:
                artist.remove()
            artist = _draw_legend(
                fig, legend.handles, legend.labels, title, size,
                title_pt=title_pt, where=where, top=top, columns=columns,
            )
            width, height = _legend_size(fig, artist, legend.labels, title)
            if width <= LEGEND_BELOW_WIDTH or columns == 1:
                break
        if height <= LEGEND_BELOW_HEIGHT:
            break
    pad = X_GROUP_GAP_PT / 72.0 / (fig.get_size_inches()[1] or 1.0)
    moved = _Legend(
        artist,
        legend.handles,
        legend.labels,
        legend.blocks,
        size,
        below=where == LEGEND_BELOW,
        where=where,
        # Above, tight_layout keeps the title's own room under this strip.
        height_frac=height + pad + title_gap,
        columns=columns,
        steps=[*legend.steps, *([where] if moved else []), *(["shrink"] if size < base else [])],
        reason=reason,
        title_pt=title_pt,
        text=text,
    )
    Log.info(
        "legend %s the panels: %s — %d entr(ies) in %d column(s), "
        "font %gpt, title %gpt, %.0f%% of the height",
        where, reason, len(legend.labels), columns, size, title_pt, 100 * moved.height_frac,
        layer=LAYER,
    )
    if height > LEGEND_BELOW_HEIGHT:
        Log.warn(
            "the legend needs %.0f%% of the figure height even at %gpt — the "
            "figure is too small for %d entries; enlarge it, lower the legend "
            "font, or untick Show sample > Show in legend",
            100 * height, size, len(legend.labels),
            layer=LAYER,
        )
    return moved


def _arrange(fig, labelled, resolved: ResolvedPlot, legend: _Legend | None) -> tuple:
    """The ``tight_layout`` rect leaving room for the legend and a shared x
    title (which sits just above a legend that is below the panels)."""
    where = legend.where if legend is not None else None
    below = legend.height_frac if where == LEGEND_BELOW else 0.0
    above = legend.height_frac if where == LEGEND_ABOVE else 0.0
    left = legend.width_frac if where == LEGEND_LEFT else 0.0
    right = legend.width_frac if where == LEGEND_RIGHT else 0.0
    title = _shared_x_title(fig, labelled, resolved, y=below)
    return (left, below + title, 1.0 - right, 1.0 - above)


def _x_labels_crowded(fig, labelled, resolved: ResolvedPlot) -> float | None:
    """How far the x tick labels would still overlap on the current layout,
    or None when they fit. A dry run — nothing on the axes is changed."""
    ticks = _collect_x_ticks([ax for _, _, ax in labelled], resolved, quiet=True)
    if not ticks:
        return None
    fit, _ = _fit_x_ticks(fig, ticks, resolved)
    return None if fit.fits else fit.worst_overlap_pt


# ---------------------------------------------------------------------------
# Difference bars (diffbars; .claude/plan-difference-bars.md)

#: Attribute on a rendered Figure holding its ``diffbars.FigurePlacement``
#: (None when the figure has no bars), for ``layout_decisions`` and tests.
DIFF_BARS_ATTR = "scistackplot_difference_bars"
#: matplotlib gids of a bar's line (with its legs) and its label.
DIFF_BAR_GID = "difference-bar"
DIFF_LABEL_GID = "difference-label"
#: A panel whose height moved less than this between layout passes is
#: considered settled.
DIFF_SETTLED_PT = 0.5


def _draw_difference_bars(fig, panel_axes: dict[int, Any], resolved: ResolvedPlot, rect) -> None:
    """Place and draw the difference bars on the laid-out figure.

    Placement needs each panel's height in points and each label's size,
    so both are MEASURED here (the preview reads the result through
    ``layout_decisions``). Raising a top can widen the y tick numbers, so
    the figure is laid out again; if that moved a panel's height, the bars
    are placed once more on the new height.
    """
    from ..reduce.diffbars import carries_difference_bars, figure_sizes, place_figure, sibling_floors

    setattr(fig, DIFF_BARS_ATTR, None)
    if not resolved.spec.difference_bars:
        return
    if not carries_difference_bars(resolved):
        Log.debug(
            "difference bars: a %s figure does not draw them (%d in the spec, kept)",
            resolved.kind,
            len(resolved.spec.difference_bars),
            layer=LAYER,
        )
        return
    sizes = figure_sizes(resolved, _measure_difference_labels(fig, resolved))
    # A sibling laid out for real (its grid differs) is laid out once per
    # draw, not once per layout pass.
    sibling_layouts: dict[int, Any] = {}

    def laid_out(sibling: ResolvedPlot):
        if id(sibling) not in sibling_layouts:
            sibling_layouts[id(sibling)] = _sibling_placement(sibling, resolved)
        return sibling_layouts[id(sibling)]

    placement = None
    frames: dict[int, Any] = {}
    for attempt in (1, 2):
        frames = {index: _panel_frame(fig, ax) for index, ax in panel_axes.items()}
        # Other figures sharing a range: what their bars need, estimated on
        # these frames (D7). Laid out for real only when a grid differs.
        floors = sibling_floors(resolved, frames, sizes, lay_out=laid_out)
        placement = place_figure(resolved, frames, sizes, top_floors=floors)
        _apply_difference_bars(panel_axes, placement, resolved, sizes)
        fig.tight_layout(rect=rect)
        after = {index: _panel_frame(fig, ax) for index, ax in panel_axes.items()}
        moved = max(
            (abs(after[i].height_pt - frames[i].height_pt) for i in frames), default=0.0
        )
        Log.debug(
            "difference bars: layout pass %d, panel heights moved %.2f pt",
            attempt,
            moved,
            layer=LAYER,
        )
        if moved < DIFF_SETTLED_PT:
            break
    for note in placement.notes if placement else []:
        Log.info("difference bars placed: %s", note, layer=LAYER)
    setattr(fig, DIFF_BARS_ATTR, placement)


def _sibling_placement(sibling: ResolvedPlot, resolved: ResolvedPlot):
    """Lay *sibling* out at *resolved*'s size and return its placement —
    the fallback of ``diffbars.sibling_floors`` for a sibling whose grid
    differs. The sibling has no siblings of its own, so this never recurses."""
    import matplotlib.pyplot as plt

    style = resolved.spec.style
    target = replace(
        sibling,
        spec=replace(
            sibling.spec,
            style=replace(sibling.spec.style, width=style.width, height=style.height),
        ),
        difference_siblings=[],
    )
    with Log.timer("difference_sibling_layout", layer=LAYER, extra=sibling.figure_label):
        fig = render(target)
        try:
            return getattr(fig, DIFF_BARS_ATTR, None)
        finally:
            plt.close(fig)


def _measure_difference_labels(fig, resolved: ResolvedPlot) -> dict[str, tuple[float, float]]:
    """Each label's box ``(width, height)`` in points, as drawn (``va``
    bottom, so the height includes the descent)."""
    size = sizes_for(resolved).differences
    renderer = fig.canvas.get_renderer()
    per_px = 72.0 / fig.dpi
    found: dict[str, tuple[float, float]] = {}
    for label in dict.fromkeys(bar.label for bar in resolved.spec.difference_bars):
        text = fig.text(0.0, 0.0, label, fontsize=size, va="bottom", ha="left")
        box = text.get_window_extent(renderer)
        text.remove()
        found[label] = (box.width * per_px, box.height * per_px)
    return found


def _panel_frame(fig, ax):
    """A panel's drawing box as laid out (``diffbars.PanelFrame``)."""
    from ..reduce.diffbars import PanelFrame

    box = ax.get_window_extent(fig.canvas.get_renderer())
    per_px = 72.0 / fig.dpi
    low, high = ax.get_xlim()
    return PanelFrame(height_pt=box.height * per_px, width_pt=box.width * per_px, x_range=(low, high))


def _apply_difference_bars(panel_axes, placement, resolved: ResolvedPlot, sizes) -> None:
    """Draw *placement* (replacing any bars a previous pass drew) and set
    each panel's range to the one placement decided."""
    for ax in panel_axes.values():
        for artist in [*ax.lines, *ax.texts]:
            if artist.get_gid() in (DIFF_BAR_GID, DIFF_LABEL_GID):
                artist.remove()
    log = bool(resolved.spec.style.log_y)
    for index, limits in placement.limits.items():
        drawable = drawable_limits(limits, log=log)
        if drawable and index in panel_axes:
            panel_axes[index].set_ylim(*drawable)
    for index, bars in placement.bars.items():
        ax = panel_axes.get(index)
        if ax is None:
            continue
        for bar in bars:
            ax.plot(
                [bar.left, bar.left, bar.right, bar.right],
                [bar.left_foot, bar.y, bar.y, bar.right_foot],
                color=text_color(),
                linewidth=sizes.line_pt,
                solid_capstyle="butt",
                solid_joinstyle="miter",
                gid=DIFF_BAR_GID,
                zorder=4,
            )
            ax.text(
                bar.middle,
                bar.label_y,
                bar.bar.label,
                ha="center",
                va="bottom",
                fontsize=sizes.label_font_pt,
                color=text_color(),
                gid=DIFF_LABEL_GID,
                zorder=4,
            )


# ---------------------------------------------------------------------------
# The decisions, for a renderer that cannot measure text (the plotly preview)


#: ``(resolved.layout_key(), width_in, height_in)`` -> ``layout_decisions``
#: output. A GUI request rebuilds an equal figure from the plan cache every
#: time, and laying it out again cost the whole auto-size search (22 s on a
#: 105-position bar chart, scistack-debug.log 2026-11-03). Stored and
#: returned as deep copies, so a caller cannot change what the next one
#: gets. A custom kind is never cached: its decisions come from a draw that
#: calls the user's function, whose code can change under the same data.
_DECISIONS: "OrderedDict[tuple, dict]" = OrderedDict()
_DECISIONS_SIZE = 32


def clear_layout_caches() -> None:
    """Forget every cached layout: ``layout_decisions``' decisions and
    ``autosize.settle``'s chosen sizes. For tests that patch the renderer and
    count what it draws; nothing in the product needs it (the keys are
    content, so a changed figure never hits)."""
    with _MPL_LOCK:
        _DECISIONS.clear()
        clear_auto_size_memo()


def layout_decisions(
    resolved: ResolvedPlot,
    *,
    width_in: float | None = None,
    height_in: float | None = None,
) -> dict:
    """The export's label and legend decisions for ``resolved`` at a size.

    Lays the figure out exactly as the export does, at ``width_in x
    height_in`` (the spec's own size when omitted), and reads back what
    was decided: ``{"ticks": LabelFit | None, "brackets": LabelFit | None,
    "bracket_geometry": BracketGeometry | None, "grid_reach": GridReach | None,
    "y_axes": tuple[AxisText, ...] | None, "x_axes": tuple[AxisText, ...] | None,
    "legend": dict | None, "difference_bars": FigurePlacement | None,
    "width_in", "height_in"}``. The plotly preview
    applies these rather than estimating text of its own, so what the preview
    shows and what the file gets cannot come from two different rules.

    One layout, not two: the auto text size search already lays the figure
    out at every reference it tries, and a layout depends on the auto result
    only through its ``reference`` (``textsize.sizes_for``). So the trial at
    the chosen reference IS the final layout, and its decisions are kept
    rather than drawn again (scistack.log 2026-10-16: the redraw was ~0.4 s of
    every ~0.85 s next/previous click). A custom kind's trial skips the
    user's function (``custom.measuring``), so it is always drawn again.
    """
    import matplotlib.pyplot as plt

    from ..text.autosize import at_size, settle

    style = resolved.spec.style
    width = float(width_in or style.width)
    height = float(height_in or style.height)
    with _one_figure_at_a_time("layout_decisions"), Log.timer(
        "layout_decisions", layer=LAYER, extra=f"{width:.2f}x{height:.2f}in"
    ) as timer:
        # A phase of its own: the digest pickles every panel frame, and its
        # cost must stay visible next to the layouts it saves.
        with timer.phase("layout_key"):
            content = resolved.layout_key() if resolved.kind is not PlotKind.CUSTOM else None
        cache_key = (content, width, height, style_key()) if content is not None else None
        cached = _DECISIONS.get(cache_key) if cache_key is not None else None
        if content is not None and cache_key is not None and cached is not None:
            _DECISIONS.move_to_end(cache_key)
            Log.info(
                "layout_decisions%s: reused the layout of an identical figure "
                "(content %s at %.2fx%.2fin); no matplotlib layout",
                f" ({resolved.figure_label})" if resolved.figure_label else "",
                content[:8],
                width,
                height,
                layer=LAYER,
            )
            return copy.deepcopy(cached)
        Log.debug(
            "layout_decisions: %s",
            f"not cached yet (content {content[:8]})" if content is not None
            else "custom kind, never cached" if resolved.kind is PlotKind.CUSTOM
            else "no layout key, not cached",
            layer=LAYER,
        )
        # {reference: decisions} of each auto-size trial laid out here.
        trials: dict[float, dict] = {}

        def measure(candidate: ResolvedPlot):
            decisions: dict = {}
            report = _layout_report(candidate, decisions_out=decisions)
            trials[candidate.auto_text.reference] = decisions
            return report

        reusable = resolved.kind is not PlotKind.CUSTOM
        # Auto text is chosen at the size being decided (the pane's, in Fit
        # pane), keyed on the figure's content (ResolvedPlot.layout_key) so
        # the preview's later render_plotly, a Save of the same resolve and
        # the next request's equal figure reuse it.
        target = at_size(
            settle(
                resolved,
                width_in=width,
                height_in=height,
                measure=measure if reusable else None,
            ),
            width,
            height,
        )
        auto = target.auto_text
        decisions = trials.get(auto.reference) if auto is not None else None
        if decisions is not None:
            Log.info(
                "layout_decisions%s: kept the %gpt auto-size trial's layout "
                "(%d trial(s)); no second matplotlib layout",
                f" ({resolved.figure_label})" if resolved.figure_label else "",
                auto.reference,
                len(trials),
                layer=LAYER,
            )
        else:
            # Why a full draw: a fixed text size, a memo hit (the search did
            # not run here), or a custom kind.
            Log.debug(
                "layout_decisions: drawing (%s)",
                "custom kind" if not reusable
                else "fixed text size" if auto is None
                else "auto size reused, no trial here",
                layer=LAYER,
            )
            fig = render(target)
            try:
                decisions = _figure_decisions(fig)
            finally:
                plt.close(fig)
        result = {
            **decisions,
            # autosize.AutoTextSize, or None when the size is fixed: the
            # preview draws at these sizes rather than searching again.
            "auto_text": auto,
            "width_in": width,
            "height_in": height,
        }
        if cache_key is not None:
            _DECISIONS[cache_key] = copy.deepcopy(result)
            while len(_DECISIONS) > _DECISIONS_SIZE:
                _DECISIONS.popitem(last=False)
        return result


def _figure_decisions(fig) -> dict:
    """What a drawn export decided, as ``layout_decisions`` returns it (less
    the size and ``auto_text``). The one reader of the figure's records, for
    both the final draw and a kept auto-size trial."""
    fits = getattr(fig, LABEL_FIT_ATTR, None) or {}
    axis_text = getattr(fig, AXIS_TEXT_ATTR, None) or ()
    return {
        "ticks": fits.get("ticks"),
        "brackets": fits.get("brackets"),
        "bracket_geometry": fits.get("bracket_geometry"),
        "grid_reach": getattr(fig, GRID_REACH_ATTR, None),
        # tuple[base.AxisText, ...]: the tick values/labels and title
        # distance the export drew, which the preview copies so the
        # y text it puts in a column gap is the text measured for it,
        # and a numeric x axis shows the ticks the auto size judged.
        "y_axes": tuple(a for a in axis_text if a.axis == "y"),
        "x_axes": tuple(a for a in axis_text if a.axis == "x"),
        "legend": getattr(fig, LEGEND_ATTR, None),
        # diffbars.FigurePlacement, or None: the preview draws these
        # bars and ranges rather than placing its own.
        "difference_bars": getattr(fig, DIFF_BARS_ATTR, None),
    }


def layout_report(resolved: ResolvedPlot):
    """What a layout of ``resolved`` needed (``autosize.LayoutReport``): the
    measurements the auto text size judges a reference by. Renders, reads
    what the export already records on the figure, measures the drawn tick
    labels and y titles, closes it."""
    with _one_figure_at_a_time("layout_report"):
        return _layout_report(resolved)


def _layout_report(resolved: ResolvedPlot, *, decisions_out: dict | None = None):
    """``layout_report``'s body. ``decisions_out``, when given, is filled
    with the figure's ``_figure_decisions`` before it closes, so a trial at
    the chosen reference serves as the final layout too."""
    import matplotlib.pyplot as plt

    from ..text.autosize import LayoutReport
    from ..export.custom import measuring

    # Phases: one auto-size trial = render + these reads, and the ~0.4-0.6 s
    # between render_mpl's TOTAL and the trial's own time was unaccounted for
    # (scistack-debug.log 2026-11-03).
    with Log.timer("layout_report", layer=LAYER, extra=str(resolved.kind)) as timer:
        # A custom figure's marks do not move the labels measured here, so a
        # trial layout does not call the user's function (custom.measuring).
        with timer.phase("render"), measuring():
            fig = render(resolved)
        try:
            if decisions_out is not None:
                decisions_out.update(_figure_decisions(fig))
            fits = getattr(fig, LABEL_FIT_ATTR, None) or {}
            ticks, brackets = fits.get("ticks"), fits.get("brackets")
            legend = getattr(fig, LEGEND_ATTR, None) or {}
            reach = getattr(fig, GRID_REACH_ATTR, None)
            with timer.phase("overflow_by_element"):
                by_element, unattributed = _overflow_by_element(fig)
            with timer.phase("tick_and_title_rules"):
                rules = _tick_and_title_rules(fig)
            return LayoutReport(
                tick_steps=tuple(ticks.steps) if ticks is not None else (),
                ticks_fit=ticks.fits if ticks is not None else True,
                bracket_steps=tuple(brackets.steps) if brackets is not None else (),
                brackets_fit=brackets.fits if brackets is not None else True,
                legend_steps=tuple(legend.get("steps", ())),
                left_overlap_pt=reach.left_overlap_pt if reach is not None else 0.0,
                below_overlap_pt=reach.below_overlap_pt if reach is not None else 0.0,
                overflow_by_element=by_element,
                unattributed_overflow_in=unattributed,
                **rules,
            )
        finally:
            plt.close(fig)


#: Drawn tick labels may touch by this much (points) before they collide.
TICK_COLLISION_TOLERANCE_PT = 0.5


def is_numeric_axis(axis) -> bool:
    """Whether matplotlib places this axis's ticks itself (a numeric scale).

    A categorical axis is drawn at fixed positions (``set_xticks``, a
    ``FixedLocator``) or by matplotlib's string category locator; its labels
    are fitted by ``ticklabels.fit_labels`` and judged by that fit."""
    from matplotlib.category import StrCategoryLocator
    from matplotlib.ticker import FixedLocator

    return not isinstance(axis.get_major_locator(), (FixedLocator, StrCategoryLocator))


def _panel_name(ax, index: int) -> str:
    spec = ax.get_subplotspec() if hasattr(ax, "get_subplotspec") else None
    if spec is None:
        return f"#{index}"
    return f"({spec.rowspan.start},{spec.colspan.start})"


def _shows_tick_labels(axis) -> bool:
    """Whether any major tick label of ``axis`` is switched on (a shared y
    axis right of the first column draws none, by design)."""
    return any(t.label1.get_visible() or t.label2.get_visible() for t in axis.get_major_ticks())


def _collides(boxes: list, horizontal: bool, tolerance_px: float) -> bool:
    """Whether neighbouring boxes overlap along the axis direction."""
    if horizontal:
        ordered = sorted(boxes, key=lambda b: b.x0)
        return any(a.x1 - b.x0 > tolerance_px for a, b in zip(ordered, ordered[1:]))
    ordered = sorted(boxes, key=lambda b: b.y0)
    return any(a.y1 - b.y0 > tolerance_px for a, b in zip(ordered, ordered[1:]))


def _tick_and_title_rules(fig) -> dict:
    """The auto size's measured rules on the DRAWN text (``drawn_ticks``):
    numeric x/y tick labels that collide (rule 1), the fewest y tick labels
    any panel shows and the fewest x tick labels any numeric x axis shows
    (rules 3 and 4), and y titles taller than their panel (rule 5).

    Panels whose labels are switched off (shared axes) are not counted, and a
    categorical x axis is the tick fit's (``fit_labels``), not counted here.
    """
    renderer = fig.canvas.get_renderer()
    tolerance_px = TICK_COLLISION_TOLERANCE_PT * fig.dpi / 72.0
    x_collide: list[str] = []
    y_collide: list[str] = []
    fewest_x: tuple[str, int] | None = None
    fewest_y: tuple[str, int] | None = None
    overruns: list[tuple[str, float]] = []
    counted = 0
    for index, ax in enumerate(fig.axes):
        if not ax.get_visible() or ax.get_label() == "<colorbar>":
            continue
        name = _panel_name(ax, index)
        for axis, horizontal in ((ax.xaxis, True), (ax.yaxis, False)):
            if not is_numeric_axis(axis):
                continue
            labels = [text for _value, text in drawn_ticks(axis) if text.get_text()]
            if not labels and not _shows_tick_labels(axis):
                continue
            counted += 1
            count = len({round(v, 12) for v, text in drawn_ticks(axis) if text.get_text()})
            if horizontal:
                if fewest_x is None or count < fewest_x[1]:
                    fewest_x = (name, count)
            elif fewest_y is None or count < fewest_y[1]:
                fewest_y = (name, count)
            boxes = [text.get_window_extent(renderer) for text in labels]
            if _collides(boxes, horizontal, tolerance_px):
                (x_collide if horizontal else y_collide).append(name)
        title = ax.yaxis.label
        if title.get_visible() and title.get_text():
            over = title.get_window_extent(renderer).height - ax.get_window_extent(renderer).height
            if over > 0:
                overruns.append((name, round(_pt(fig, over), 2)))
    Log.debug(
        "auto-size rules: %d numeric axis/axes; fewest y ticks %s, fewest x ticks %s; "
        "collisions x %s y %s; y title overruns %s",
        counted, fewest_y, fewest_x, x_collide or "none", y_collide or "none",
        overruns or "none", layer=LAYER,
    )
    return {
        "x_tick_collisions": tuple(x_collide),
        "y_tick_collisions": tuple(y_collide),
        "fewest_y_ticks": fewest_y,
        "fewest_x_ticks": fewest_x,
        "y_title_overruns": tuple(overruns),
    }


def _element_artists(fig) -> dict[str, list]:
    """The drawn text of each auto-sized element, to measure overflow by."""
    out: dict[str, list] = {e: [] for e in (
        "title", "x_label", "y_label", "x_ticks", "y_ticks", "groups", "legend", "differences"
    )}
    for name, attr in (("title", "_suptitle"), ("x_label", "_supxlabel"), ("y_label", "_supylabel")):
        text = getattr(fig, attr, None)
        if text is not None:
            out[name].append(text)
    for ax in fig.axes:
        if not ax.get_visible():
            continue
        out["title"].append(ax.title)
        out["x_label"].append(ax.xaxis.label)
        out["y_label"].append(ax.yaxis.label)
        out["x_ticks"].extend(text for _value, text in drawn_ticks(ax.xaxis))
        out["y_ticks"].extend(text for _value, text in drawn_ticks(ax.yaxis))
        for text in ax.texts:
            gid = text.get_gid()
            if gid == X_GROUP_LABEL_GID:
                out["groups"].append(text)
            elif gid == DIFF_LABEL_GID:
                out["differences"].append(text)
            elif gid == FIT_TEXT_GID:
                # Drawn at the legend's size (`_draw_fits`), so it steps down
                # with the legend when it runs off the canvas.
                out["legend"].append(text)
    proposed = sum(
        len(ax.get_xticklabels()) + len(ax.get_yticklabels())
        for ax in fig.axes
        if ax.get_visible()
    )
    skipped = proposed - len(out["x_ticks"]) - len(out["y_ticks"])
    if skipped > 0:
        Log.debug(
            "overflow: measuring %d drawn tick label(s); %d proposed outside the view "
            "are not drawn and not measured", proposed - skipped, skipped, layer=LAYER,
        )
    out["legend"].extend(fig.legends)
    return out


def _overflow_by_element(fig) -> tuple[tuple[tuple[str, float], ...], float]:
    """``((element, inches), ...)`` for each element whose own text reaches
    past the canvas, and the overflow nothing listed explains (inches)."""
    from ..export.figure_file import canvas_overflow

    renderer = fig.canvas.get_renderer()
    width_px, height_px = (v * fig.dpi for v in fig.get_size_inches())
    found = []
    worst = 0.0
    for element, artists in _element_artists(fig).items():
        reach = 0.0
        for artist in artists:
            if not artist.get_visible() or (hasattr(artist, "get_text") and not artist.get_text()):
                continue
            box = artist.get_window_extent(renderer)
            reach = max(reach, -box.x0, -box.y0, box.x1 - width_px, box.y1 - height_px)
        if reach > 0:
            inches = reach / fig.dpi
            found.append((element, round(inches, 3)))
            worst = max(worst, inches)
    total = canvas_overflow(fig)
    return tuple(found), max(0.0, total - worst) if total > worst + 1e-3 else 0.0
