"""
How heavy the points and lines of a "Show sample" overlay and of a spaghetti
are drawn — the ONE owner.

A layer's ``sample_weight`` / ``line_weight`` (compiled into the style a
layer is drawn with, ``CompiledSpec.for_layer``) are
multipliers (user, 2026-09-24): one number scales the marker DIAMETER and the
line WIDTH together, so a bolder sample keeps its proportions. ``1.0`` is the
look both had before the knobs existed. Every reader — ``render_matplotlib``,
the plotly preview and the generated seaborn code — takes its sizes from
:func:`sample_weight` / :func:`spaghetti_weight` / :func:`line_weight`; none
holds a width of its own (the spaghetti's 1.2 pt used to be restated in both renderers, and the
export drew seaborn's defaults instead).

Pure, no matplotlib import. See docs/claude/show-sample-overlay.md
("Mark weights").
"""

from __future__ import annotations

import math
from dataclasses import dataclass

from ..model.spec import PlotKind, StyleOptions

#: The overlay's points against the marks: smaller (by AREA) than a scatter
#: point, so the marks stay the figure and the points the evidence behind it.
SAMPLE_MARKER_FRACTION = 0.45
#: The overlay's joining lines at 1x, in points (and px in the preview).
SAMPLE_LINE_WIDTH = 1.0
#: A spaghetti's own polylines at 1x.
SPAGHETTI_LINE_WIDTH = 1.2
#: The edge stroke round a marker, in points, at every weight (it outlines;
#: it does not scale). It widens the marker by half its width on each side,
#: which ``diffbars.panel_obstacles`` must count (2026-10-16: a leg touched a
#: spaghetti marker the obstacle model thought it cleared).
SAMPLE_EDGE_WIDTH = 0.5
#: matplotlib's ``lines.markeredgewidth`` default, which the spaghetti drew
#: before it was stated here.
SPAGHETTI_EDGE_WIDTH = 1.0
#: The plotly preview draws a marker of ``d`` pt at ``d x 4/3`` px — the
#: 96/72 pt-to-px ratio. Pinned so 1x reproduces the preview as it was (8 px
#: markers where matplotlib draws 6 pt). Lines are 1 pt = 1 px, as before.
PLOTLY_PX_PER_PT = 4.0 / 3.0


def weight_problem(value: object) -> str | None:
    """Why *value* is not a usable weight, or None. ``roles.validate`` refuses
    with this sentence; the resolvers below never see a bad value."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return f"must be a number, got {type(value).__name__}"
    if not math.isfinite(value) or value <= 0:
        return f"must be a positive multiplier (1 = default), got {value!r}"
    return None


@dataclass(frozen=True)
class ResolvedWeight:
    """One drawn element's sizes at its weight."""

    weight: float
    #: Marker diameter in points (matplotlib ``plot(markersize=)``).
    marker_pt: float
    #: Line width in points (and px in the preview).
    line_pt: float
    #: The marker's edge stroke in points (``markeredgewidth``).
    marker_edge_pt: float

    @property
    def marker_reach_pt(self) -> float:
        """How far a marker reaches from its centre, edge included."""
        return self.marker_pt / 2.0 + self.marker_edge_pt / 2.0

    @property
    def marker_area(self) -> float:
        """matplotlib ``scatter(s=)``: an AREA in pt²."""
        return self.marker_pt**2

    @property
    def marker_px(self) -> float:
        """plotly ``marker.size``: a diameter in px."""
        return self.marker_pt * PLOTLY_PX_PER_PT

    def to_dict(self) -> dict:
        return {
            "weight": self.weight,
            "marker_pt": round(self.marker_pt, 3),
            "line_pt": round(self.line_pt, 3),
        }

    def describe(self) -> str:
        return f"{self.weight:g}x (marker {self.marker_pt:.1f} pt, line {self.line_pt:.2f} pt)"


def sample_weight(style: StyleOptions) -> ResolvedWeight:
    """The "Show sample" overlay's points and joining lines."""
    w = float(style.sample_weight)
    return ResolvedWeight(
        weight=w,
        marker_pt=math.sqrt(style.marker_size * SAMPLE_MARKER_FRACTION) * w,
        line_pt=SAMPLE_LINE_WIDTH * w,
        marker_edge_pt=SAMPLE_EDGE_WIDTH,
    )


def spaghetti_weight(style: StyleOptions) -> ResolvedWeight:
    """A spaghetti's own markers and polylines. The marker is a scatter
    point's size (``marker_size`` is an area, so its square root)."""
    w = float(style.line_weight)
    return ResolvedWeight(
        weight=w,
        marker_pt=math.sqrt(style.marker_size) * w,
        line_pt=SPAGHETTI_LINE_WIDTH * w,
        marker_edge_pt=SPAGHETTI_EDGE_WIDTH,
    )


#: A line's (and a connected scatter's) width at 1x, in points (px in the
#: preview): both renderers' one number.
LINE_WIDTH = 1.4


def line_weight(style: StyleOptions) -> ResolvedWeight:
    """A line's or a connected scatter's polylines (``line_weight``, a
    layer setting since 2026-12-09) and a connected scatter's markers (a
    scatter point's size: ``marker_size`` is an area, so its square root)."""
    w = float(style.line_weight)
    return ResolvedWeight(
        weight=w,
        marker_pt=math.sqrt(style.marker_size),
        line_pt=LINE_WIDTH * w,
        marker_edge_pt=0.0,
    )


def mark_weights_meta(resolved) -> dict:
    """``layout.meta.mark_weights`` for the GUI: which knob applies to this
    figure and what it resolves to. Python decides applicability, so the
    panel never tests the kind itself."""
    style = resolved.spec.style
    return {
        "sample": {
            "applies": bool(resolved.sample_shown),
            **sample_weight(style).to_dict(),
        },
        "lines": {
            "applies": resolved.kind is PlotKind.SPAGHETTI,
            **spaghetti_weight(style).to_dict(),
        },
    }


def describe_weights(resolved) -> str:
    """The log fragment naming the weights that apply ("" when none does)."""
    style = resolved.spec.style
    parts = []
    if resolved.kind is PlotKind.SPAGHETTI:
        parts.append(f"lines {spaghetti_weight(style).describe()}")
    if resolved.sample_shown:
        parts.append(f"sample {sample_weight(style).describe()}")
    return "; ".join(parts)
