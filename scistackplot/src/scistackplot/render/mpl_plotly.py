"""
matplotlib → plotly: a finished matplotlib figure as a plotly.js figure dict.

Why: a figure drawn by matplotlib (a user plot type, or any figure the
project's figure hooks finished) previews as the exact file. That is honest
but not interactive. This converts the FINISHED figure, after every hook ran,
so the interactive preview is still the file (user, 2026-12-02;
``.claude/plan-plot-types-first-class.md``).

**Lossless or nothing.** Every artist is converted or listed in
``unconverted``. The caller (``custom.preview_payload``) shows the
converted figure only when that list is empty, and otherwise keeps the
exact-file image and says why. A converted preview never silently differs
from the file.

How positions stay faithful: every artist is mapped through DISPLAY
coordinates (its own transform → pixels), then back into the axes' data
coordinates (marks, so they zoom) or figure fractions (decorations: texts,
legends, hook-added figure text). matplotlib already laid the figure out, so
nothing is re-laid-out here: each axes is placed at ``ax.get_position()``.

Like ``render/plotly_.py`` this builds plain JSON and needs no plotly
package. Units: the preview is 1 pt = 1 px (``PX_PER_IN`` = 72), so line
widths, marker sizes and font sizes carry over as numbers.
"""

from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from typing import Any

import numpy as np

from scistacklog import Log

LAYER = "scistackplot"

#: CSS pixels per inch of the preview: 1 pt = 1 px.
PX_PER_IN = 72.0

#: Above this many cells a mesh is not drawn polygon by polygon.
MAX_MESH_CELLS = 2500

#: matplotlib marker → plotly symbol.
_MARKERS = {
    "o": "circle", ".": "circle", ",": "square", "s": "square", "^": "triangle-up",
    "v": "triangle-down", "<": "triangle-left", ">": "triangle-right", "D": "diamond",
    "d": "diamond-tall", "p": "pentagon", "h": "hexagon", "H": "hexagon2", "*": "star",
    "+": "cross-thin", "x": "x-thin", "X": "x", "P": "cross", "_": "line-ew", "|": "line-ns",
    "8": "octagon",
}

#: matplotlib line style → plotly dash.
_DASHES = {"-": "solid", "solid": "solid", "--": "dash", "dashed": "dash", ":": "dot",
           "dotted": "dot", "-.": "dashdot", "dashdot": "dashdot"}

_ANCHOR_X = {"left": "left", "center": "center", "right": "right"}
_ANCHOR_Y = {"top": "top", "center": "middle", "center_baseline": "middle",
             "bottom": "bottom", "baseline": "bottom"}


@dataclass
class Converted:
    """The plotly figure, and every artist that could not be converted."""

    figure: dict
    unconverted: list[str] = field(default_factory=list)
    #: ``{artist kind: count}`` converted, for the log.
    counts: dict[str, int] = field(default_factory=dict)

    @property
    def complete(self) -> bool:
        return not self.unconverted


def _rgba(color: Any, alpha: float | None = None) -> str | None:
    from matplotlib.colors import to_rgba

    if color is None:
        return None
    if isinstance(color, str) and color.lower() == "none":
        return "rgba(0,0,0,0)"
    try:
        r, g, b, a = to_rgba(color)
    except (ValueError, TypeError):
        return None
    if alpha is not None:
        a = alpha
    return f"rgba({round(r * 255)},{round(g * 255)},{round(b * 255)},{a:.3g})"


def _first_color(colors: Any, alpha: float | None = None) -> str | None:
    array = np.asarray(colors)
    if array.size == 0:
        return "rgba(0,0,0,0)"
    if array.ndim == 2:
        return _rgba(tuple(array[0]), alpha)
    return _rgba(colors, alpha)


def _uniform(colors: Any) -> bool:
    array = np.asarray(colors)
    return array.ndim < 2 or len(array) <= 1 or bool(np.all(array == array[0]))


def _font(text) -> dict:
    family = text.get_fontfamily()
    return {
        "size": float(text.get_fontsize()),
        "color": _rgba(text.get_color(), text.get_alpha()),
        "family": family[0] if isinstance(family, (list, tuple)) and family else str(family),
    }


def _clean(values) -> list:
    """Floats for JSON: NaN and inf become None (a gap, as in matplotlib)."""
    out = []
    for value in np.asarray(values, dtype=float).ravel():
        out.append(None if not math.isfinite(value) else float(value))
    return out


class _Axis:
    """One matplotlib axes as a plotly x/y axis pair."""

    def __init__(self, ax, index: int):
        self.ax = ax
        self.index = index
        suffix = "" if index == 1 else str(index)
        self.xref, self.yref = f"x{suffix}", f"y{suffix}"
        self.xkey, self.ykey = f"xaxis{suffix}", f"yaxis{suffix}"
        self.xdate = _is_date_axis(ax.xaxis)
        self.ydate = _is_date_axis(ax.yaxis)

    def to_data(self, display: np.ndarray) -> tuple[list, list]:
        """Display pixels → this axes' data coordinates (dates as ISO text)."""
        if len(display) == 0:
            return [], []
        data = self.ax.transData.inverted().transform(display)
        return self._coord(data[:, 0], self.xdate), self._coord(data[:, 1], self.ydate)

    @staticmethod
    def _coord(values, is_date: bool) -> list:
        clean = _clean(values)
        if not is_date:
            return clean
        import matplotlib.dates as mdates

        return [None if v is None else mdates.num2date(v).isoformat() for v in clean]


def _is_date_axis(axis) -> bool:
    try:
        import matplotlib.dates as mdates

        converter = axis.get_converter() if hasattr(axis, "get_converter") else axis.converter
        return isinstance(converter, (mdates.DateConverter, mdates.ConciseDateConverter, mdates._SwitchableDateConverter))
    except Exception:
        return False


def _display_points(artist, xy) -> np.ndarray:
    xy = np.asarray(xy, dtype=float)
    if xy.size == 0:
        return np.empty((0, 2))
    return artist.get_transform().transform(xy.reshape(-1, 2))


# ---------------------------------------------------------------------------
# Artists
# ---------------------------------------------------------------------------


def _line_trace(line, axis: _Axis) -> dict | None:
    if not line.get_visible():
        return None
    display = _display_points(line, line.get_xydata())
    x, y = axis.to_data(display)
    style = line.get_linestyle()
    marker = line.get_marker()
    has_line = style not in ("None", "none", " ", "") and line.get_linewidth() > 0
    has_marker = marker not in (None, "None", "none", " ", "")
    if not has_line and not has_marker:
        return None
    alpha = line.get_alpha()
    trace: dict[str, Any] = {
        "type": "scatter",
        "x": x,
        "y": y,
        "xaxis": axis.xref,
        "yaxis": axis.yref,
        "mode": "+".join(m for m, on in (("lines", has_line), ("markers", has_marker)) if on),
        "hoverinfo": "x+y",
        "showlegend": False,
    }
    label = line.get_label()
    if label and not label.startswith("_"):
        trace["name"] = label
    if has_line:
        trace["line"] = {
            "color": _rgba(line.get_color(), alpha),
            "width": float(line.get_linewidth()),
            "dash": _DASHES.get(str(style), "solid"),
        }
    if has_marker:
        trace["marker"] = {
            "symbol": _MARKERS.get(str(marker), "circle"),
            "size": float(line.get_markersize()),
            "color": _rgba(line.get_markerfacecolor(), alpha),
            "line": {
                "color": _rgba(line.get_markeredgecolor(), alpha),
                "width": float(line.get_markeredgewidth()),
            },
        }
    return trace


def _scatter_traces(collection, axis: _Axis) -> list[dict]:
    offsets = collection.get_offsets()
    if len(offsets) == 0:
        return []
    display = collection.get_offset_transform().transform(np.asarray(offsets, dtype=float))
    x, y = axis.to_data(display)
    sizes = np.asarray(collection.get_sizes(), dtype=float)
    diameters = np.sqrt(sizes) if sizes.size else np.array([6.0])
    alpha = collection.get_alpha()
    faces = np.asarray(collection.get_facecolors())
    edges = np.asarray(collection.get_edgecolors())
    n = len(x)

    def per_point(colors) -> Any:
        if len(colors) == 0:
            return "rgba(0,0,0,0)"
        if len(colors) == 1:
            return _rgba(tuple(colors[0]), alpha)
        return [_rgba(tuple(colors[i % len(colors)]), alpha) for i in range(n)]

    widths = np.asarray(collection.get_linewidths(), dtype=float)
    return [{
        "type": "scatter",
        "mode": "markers",
        "x": x,
        "y": y,
        "xaxis": axis.xref,
        "yaxis": axis.yref,
        "hoverinfo": "x+y",
        "showlegend": False,
        "marker": {
            "symbol": "circle",
            "size": float(diameters[0]) if diameters.size == 1 else [float(diameters[i % len(diameters)]) for i in range(n)],
            "color": per_point(faces),
            "line": {"color": per_point(edges), "width": float(widths[0]) if widths.size else 0.0},
        },
    }]


def _segment_traces(collection, axis: _Axis) -> list[dict]:
    segments = collection.get_segments()
    if not segments:
        return []
    colors = np.asarray(collection.get_colors())
    widths = np.asarray(collection.get_linewidths(), dtype=float)
    alpha = collection.get_alpha()
    groups: dict[tuple, list] = {}
    for i, segment in enumerate(segments):
        color = _rgba(tuple(colors[i % len(colors)]), alpha) if len(colors) else "rgba(0,0,0,1)"
        width = float(widths[i % len(widths)]) if widths.size else 1.0
        groups.setdefault((color, width), []).append(segment)
    traces = []
    for (color, width), parts in groups.items():
        xs: list = []
        ys: list = []
        for segment in parts:
            display = collection.get_transform().transform(np.asarray(segment, dtype=float))
            x, y = axis.to_data(display)
            xs += x + [None]
            ys += y + [None]
        traces.append({
            "type": "scatter", "mode": "lines", "x": xs, "y": ys,
            "xaxis": axis.xref, "yaxis": axis.yref, "hoverinfo": "skip", "showlegend": False,
            "line": {"color": color, "width": width},
        })
    return traces


def _polygon_trace(polygons_display: list, face, edge, width: float, axis: _Axis | None,
                   fig, hover: bool) -> dict | None:
    """Filled polygons (bars, violins, bands, patches) as one scatter trace."""
    xs: list = []
    ys: list = []
    for polygon in polygons_display:
        if len(polygon) < 2:
            continue
        if axis is not None:
            x, y = axis.to_data(np.asarray(polygon))
        else:
            fraction = fig.transFigure.inverted().transform(np.asarray(polygon))
            x, y = _clean(fraction[:, 0]), _clean(fraction[:, 1])
        xs += x + [None]
        ys += y + [None]
    if not xs:
        return None
    trace = {
        "type": "scatter",
        "mode": "lines",
        "x": xs,
        "y": ys,
        "fill": "toself",
        "fillcolor": face,
        "line": {"color": edge, "width": width},
        "hoverinfo": "x+y" if hover else "skip",
        "hoveron": "fills" if hover else None,
        "showlegend": False,
    }
    if axis is not None:
        trace["xaxis"], trace["yaxis"] = axis.xref, axis.yref
    return {k: v for k, v in trace.items() if v is not None}


def _patch_trace(patch, axis: _Axis | None, fig) -> dict | None:
    if not patch.get_visible():
        return None
    polygons = patch.get_path().to_polygons(patch.get_transform())
    alpha = patch.get_alpha()
    face = _rgba(patch.get_facecolor(), alpha) if patch.get_fill() else "rgba(0,0,0,0)"
    edge = _rgba(patch.get_edgecolor(), alpha)
    width = float(patch.get_linewidth())
    if axis is None:
        return _paper_shapes(polygons, face, edge, width, fig)
    return _polygon_trace(polygons, face, edge, width, axis, fig, hover=True)


def _paper_shapes(polygons, face, edge, width, fig) -> dict:
    """Figure-fraction polygons as plotly ``path`` shapes (a legend frame)."""
    shapes = []
    for polygon in polygons:
        fraction = fig.transFigure.inverted().transform(np.asarray(polygon))
        if len(fraction) < 2:
            continue
        path = "M " + " L ".join(f"{x:.5f},{y:.5f}" for x, y in fraction) + " Z"
        shapes.append({
            "type": "path", "xref": "paper", "yref": "paper", "path": path,
            "fillcolor": face, "line": {"color": edge, "width": width}, "layer": "above",
        })
    return {"shapes": shapes}


def _collection_polygons(collection, axis: _Axis, fig) -> list[dict]:
    paths = collection.get_paths()
    if len(paths) > MAX_MESH_CELLS:
        raise _Unsupported(f"{type(collection).__name__} with {len(paths)} cells")
    faces = np.asarray(collection.get_facecolors())
    edges = np.asarray(collection.get_edgecolors())
    widths = np.asarray(collection.get_linewidths(), dtype=float)
    alpha = collection.get_alpha()
    transform = collection.get_transform()
    traces = []
    if _uniform(faces) and _uniform(edges):
        polygons = []
        for path in paths:
            polygons += path.to_polygons(transform)
        trace = _polygon_trace(
            polygons, _first_color(faces, alpha), _first_color(edges, alpha),
            float(widths[0]) if widths.size else 0.0, axis, fig, hover=True,
        )
        return [trace] if trace else []
    for i, path in enumerate(paths):
        trace = _polygon_trace(
            path.to_polygons(transform),
            _rgba(tuple(faces[i % len(faces)]), alpha) if len(faces) else "rgba(0,0,0,0)",
            _rgba(tuple(edges[i % len(edges)]), alpha) if len(edges) else "rgba(0,0,0,0)",
            float(widths[i % len(widths)]) if widths.size else 0.0,
            axis, fig, hover=True,
        )
        if trace:
            traces.append(trace)
    return traces


def _image_trace(image, axis: _Axis) -> dict:
    """An ``imshow`` image as a plotly ``image`` trace of its RGBA pixels."""
    array = image.get_array()
    if array is None:
        raise _Unsupported("an image with no data")
    rgba = image.to_rgba(array, bytes=True)
    x0, x1, y0, y1 = image.get_extent()
    rows, cols = rgba.shape[:2]
    dx, dy = (x1 - x0) / cols, (y1 - y0) / rows
    # Row 0 is drawn at the top when origin is "upper".
    if image.origin == "upper":
        rgba = rgba[::-1]
        y0, dy = min(y0, y1), abs(dy)
    return {
        "type": "image",
        "z": rgba.tolist(),
        "colormodel": "rgba256",
        "x0": x0 + dx / 2, "dx": dx, "y0": y0 + dy / 2, "dy": dy,
        "xaxis": axis.xref, "yaxis": axis.yref,
        "hoverinfo": "x+y",
    }


class _Unsupported(Exception):
    pass


def _annotation(text, fig, axis: _Axis | None = None) -> dict | None:
    if not text.get_visible() or not text.get_text().strip():
        return None
    renderer = fig.canvas.get_renderer()
    position = text.get_transform().transform(text.get_unitless_position())
    ha = text.get_horizontalalignment()
    va = text.get_verticalalignment()
    rotation = float(text.get_rotation() or 0.0)
    xanchor, yanchor = _ANCHOR_X.get(ha, "center"), _ANCHOR_Y.get(va, "middle")
    if rotation % 360.0:
        # matplotlib aligns a rotated text in its own frame (a y title is
        # ha="center", va="bottom": the bottom of the UNROTATED text sits at
        # the anchor, so the title lies wholly left of it). plotly's anchors
        # are the edges of the ROTATED box, so the same words would centre the
        # title on the anchor (over the tick labels) with its end at
        # mid-axis. The one point both agree on is the centre of the box
        # matplotlib drew.
        box = text.get_window_extent(renderer)
        anchored_at = position
        position = np.asarray([(box.x0 + box.x1) / 2.0, (box.y0 + box.y1) / 2.0])
        xanchor, yanchor = "center", "middle"
        Log.debug(
            "[mpl-plotly] rotated text %r (%g deg, ha=%s va=%s): placed by the centre of its "
            "box (%.1f, %.1f)px, not its anchor (%.1f, %.1f)px",
            text.get_text()[:40], rotation, ha, va, position[0], position[1],
            anchored_at[0], anchored_at[1], layer=LAYER,
        )
    entry: dict[str, Any] = {
        "text": _html(text.get_text()),
        "showarrow": False,
        "font": _font(text),
        "xanchor": xanchor,
        "yanchor": yanchor,
        "textangle": -rotation,
    }
    bbox = text.get_bbox_patch()
    if bbox is not None and bbox.get_visible():
        entry["bgcolor"] = _rgba(bbox.get_facecolor(), bbox.get_alpha())
        entry["bordercolor"] = _rgba(bbox.get_edgecolor(), bbox.get_alpha())
    if axis is not None and text.get_transform() == axis.ax.transData:
        x, y = axis.to_data(np.asarray([position]))
        entry.update({"x": x[0], "y": y[0], "xref": axis.xref, "yref": axis.yref})
    else:
        fx, fy = fig.transFigure.inverted().transform(position)
        entry.update({"x": float(fx), "y": float(fy), "xref": "paper", "yref": "paper"})
    return entry


def _html(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\n", "<br>")


def _axis_layout(ax, axis: _Axis, which: str, fig) -> dict:
    is_x = which == "x"
    mpl_axis = ax.xaxis if is_x else ax.yaxis
    low, high = ax.get_xlim() if is_x else ax.get_ylim()
    scale = ax.get_xscale() if is_x else ax.get_yscale()
    is_date = axis.xdate if is_x else axis.ydate
    box = ax.get_position()
    domain = [float(box.x0), float(box.x1)] if is_x else [float(box.y0), float(box.y1)]
    layout: dict[str, Any] = {
        "domain": [max(0.0, domain[0]), min(1.0, domain[1])],
        "anchor": axis.yref if is_x else axis.xref,
        "showgrid": any(line.get_visible() for line in mpl_axis.get_gridlines()),
        "zeroline": False,
        "ticks": "outside",
        "automargin": False,
    }
    if scale == "log":
        layout["type"] = "log"
        layout["range"] = [math.log10(low), math.log10(high)] if low > 0 and high > 0 else None
    elif is_date:
        import matplotlib.dates as mdates

        layout["type"] = "date"
        layout["range"] = [mdates.num2date(low).isoformat(), mdates.num2date(high).isoformat()]
    else:
        layout["type"] = "linear"
        layout["range"] = [float(low), float(high)]
    if scale not in ("linear", "log"):
        raise _Unsupported(f"a {scale} axis scale")
    # The ticks matplotlib drew, with their text: fixed, so a zoom keeps the
    # file's labels (categories stay names, not 0, 1, 2).
    locations = list(mpl_axis.get_majorticklocs())
    labels = mpl_axis.get_majorticklabels()
    lo, hi = min(low, high), max(low, high)
    shown = [(loc, lab) for loc, lab in zip(locations, labels) if lo <= loc <= hi]
    if shown and not is_date:
        layout["tickmode"] = "array"
        layout["tickvals"] = [float(loc) for loc, _ in shown]
        layout["ticktext"] = [_html(lab.get_text()) for _, lab in shown]
    visible_labels = [lab for _, lab in shown if lab.get_visible() and lab.get_text()]
    if not visible_labels:
        layout["showticklabels"] = False
    else:
        layout["tickfont"] = _font(visible_labels[0])
        layout["tickangle"] = -float(visible_labels[0].get_rotation() or 0.0)
    side_low, side_high = ("bottom", "top") if is_x else ("left", "right")
    spines = ax.spines
    low_spine = spines.get(side_low)
    high_spine = spines.get(side_high)
    if low_spine is not None and low_spine.get_visible():
        layout["showline"] = True
        layout["linecolor"] = _rgba(low_spine.get_edgecolor())
        layout["linewidth"] = float(low_spine.get_linewidth())
        layout["mirror"] = bool(high_spine is not None and high_spine.get_visible())
    else:
        layout["showline"] = False
    if mpl_axis.get_ticks_position() in ("top", "right"):
        layout["side"] = "top" if is_x else "right"
    tick_lines = mpl_axis.get_ticklines()
    if tick_lines:
        layout["tickcolor"] = _rgba(tick_lines[0].get_color())
        layout["ticklen"] = float(tick_lines[0].get_markersize())
        layout["tickwidth"] = float(tick_lines[0].get_markeredgewidth())
    if (ax.xaxis_inverted() if is_x else ax.yaxis_inverted()) and layout.get("range"):
        layout["range"] = list(layout["range"])  # (low, high) already in drawn order
    return layout


# ---------------------------------------------------------------------------
# The figure
# ---------------------------------------------------------------------------


def to_plotly(fig) -> Converted:
    """``fig`` (finished, matplotlib) as a plotly.js figure dict.

    ``Converted.unconverted`` names every artist that could not be carried
    over; the figure is only a faithful preview when it is empty."""
    from matplotlib.collections import LineCollection, PathCollection, PolyCollection, QuadMesh
    from matplotlib.image import AxesImage
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch
    from matplotlib.text import Text

    started = time.perf_counter()
    fig.canvas.draw()  # tick labels and positions exist only after a draw
    width_in, height_in = (float(v) for v in fig.get_size_inches())
    data: list[dict] = []
    annotations: list[dict] = []
    shapes: list[dict] = []
    layout: dict[str, Any] = {
        "width": round(width_in * PX_PER_IN),
        "height": round(height_in * PX_PER_IN),
        "autosize": False,
        "margin": {"l": 0, "r": 0, "t": 0, "b": 0, "pad": 0},
        "paper_bgcolor": _rgba(fig.get_facecolor()),
        "showlegend": False,
        "hovermode": "closest",
    }
    unconverted: list[str] = []
    counts: dict[str, int] = {}

    def count(kind: str, n: int = 1) -> None:
        counts[kind] = counts.get(kind, 0) + n

    def legend_parts(legend) -> None:
        frame = legend.get_frame()
        if frame.get_visible():
            shapes.extend(_patch_trace(frame, None, fig)["shapes"])
        for line in legend.get_lines():
            polygon = line.get_transform().transform(line.get_xydata())
            fraction = fig.transFigure.inverted().transform(polygon)
            if line.get_linestyle() not in ("None", "none", "") and len(fraction) > 1:
                shapes.append({
                    "type": "line", "xref": "paper", "yref": "paper",
                    "x0": float(fraction[0, 0]), "y0": float(fraction[0, 1]),
                    "x1": float(fraction[-1, 0]), "y1": float(fraction[-1, 1]),
                    "line": {"color": _rgba(line.get_color()), "width": float(line.get_linewidth()),
                             "dash": _DASHES.get(str(line.get_linestyle()), "solid")},
                })
            marker = line.get_marker()
            if marker not in (None, "None", "none", ""):
                mid = fraction[len(fraction) // 2]
                data.append({
                    "type": "scatter", "mode": "markers", "x": [float(mid[0])], "y": [float(mid[1])],
                    "xaxis": "x99", "yaxis": "y99", "hoverinfo": "skip", "showlegend": False,
                    "marker": {"symbol": _MARKERS.get(str(marker), "circle"),
                               "size": float(line.get_markersize()),
                               "color": _rgba(line.get_markerfacecolor()),
                               "line": {"color": _rgba(line.get_markeredgecolor()), "width": 1}},
                })
                layout["xaxis99"] = layout["yaxis99"] = None  # placeholders, set below
        for patch in legend.get_patches():
            shapes.extend(_patch_trace(patch, None, fig)["shapes"])
        for collection in getattr(legend, "legend_handles", []) or []:
            if isinstance(collection, PathCollection):
                offsets = collection.get_offsets()
                if len(offsets):
                    point = collection.get_offset_transform().transform(np.asarray(offsets, dtype=float))[0]
                    fx, fy = fig.transFigure.inverted().transform(point)
                    faces = collection.get_facecolors()
                    data.append({
                        "type": "scatter", "mode": "markers", "x": [float(fx)], "y": [float(fy)],
                        "xaxis": "x99", "yaxis": "y99", "hoverinfo": "skip", "showlegend": False,
                        "marker": {"symbol": "circle", "size": float(np.sqrt(collection.get_sizes()[0])) if len(collection.get_sizes()) else 6.0,
                                   "color": _first_color(faces)},
                    })
                    layout["xaxis99"] = layout["yaxis99"] = None
        for text in legend.get_texts():
            note = _annotation(text, fig)
            if note:
                annotations.append(note)
        title = legend.get_title()
        if title is not None:
            note = _annotation(title, fig)
            if note:
                annotations.append(note)
        count("legend")

    for index, ax in enumerate(fig.axes, start=1):
        if not ax.get_visible():
            continue
        axis = _Axis(ax, index)
        try:
            layout[axis.xkey] = _axis_layout(ax, axis, "x", fig)
            layout[axis.ykey] = _axis_layout(ax, axis, "y", fig)
        except _Unsupported as exc:
            unconverted.append(f"axes {index}: {exc}")
            continue
        if index == 1:
            layout["plot_bgcolor"] = _rgba(ax.get_facecolor())
        elif _rgba(ax.get_facecolor()) != layout.get("plot_bgcolor"):
            # plotly has one plot background: other axes get theirs as a shape.
            box = ax.get_position()
            shapes.insert(0, {"type": "rect", "xref": "paper", "yref": "paper", "layer": "below",
                              "x0": box.x0, "x1": box.x1, "y0": box.y0, "y1": box.y1,
                              "fillcolor": _rgba(ax.get_facecolor()), "line": {"width": 0}})
        for child in ax.get_children():
            if not getattr(child, "get_visible", lambda: True)():
                continue
            try:
                if isinstance(child, Line2D):
                    trace = _line_trace(child, axis)
                    if trace:
                        data.append(trace)
                        count("line")
                elif isinstance(child, PathCollection):
                    data.extend(_scatter_traces(child, axis))
                    count("scatter")
                elif isinstance(child, LineCollection):
                    data.extend(_segment_traces(child, axis))
                    count("segments")
                elif isinstance(child, (PolyCollection, QuadMesh)):
                    data.extend(_collection_polygons(child, axis, fig))
                    count("polygons")
                elif isinstance(child, AxesImage):
                    data.append(_image_trace(child, axis))
                    count("image")
                elif isinstance(child, Text):
                    if child in (ax.xaxis.label, ax.yaxis.label) or child in (ax.title, ax._left_title, ax._right_title):
                        note = _annotation(child, fig)
                    else:
                        note = _annotation(child, fig, axis)
                    if note:
                        annotations.append(note)
                        count("text")
                elif isinstance(child, Patch):
                    if child is ax.patch or child in ax.spines.values():
                        continue
                    trace = _patch_trace(child, axis, fig)
                    if trace:
                        data.append(trace)
                        count("patch")
                elif child is ax.xaxis or child is ax.yaxis:
                    continue
                elif child is ax.get_legend():
                    legend_parts(child)
                else:
                    unconverted.append(f"axes {index}: {type(child).__name__}")
            except _Unsupported as exc:
                unconverted.append(f"axes {index}: {exc}")
        # The axis titles the axes carry (drawn where matplotlib laid them out).
        for label in (ax.xaxis.label, ax.yaxis.label):
            note = _annotation(label, fig)
            if note:
                annotations.append(note)
                count("text")

    for text in fig.texts:
        note = _annotation(text, fig)
        if note:
            annotations.append(note)
            count("figure text")
    for legend in fig.legends:
        legend_parts(legend)
    for artist in list(fig.patches) + list(fig.lines) + list(fig.images) + list(fig.artists):
        if not artist.get_visible():
            continue
        if isinstance(artist, Patch):
            shapes.extend(_patch_trace(artist, None, fig)["shapes"])
            count("figure patch")
        else:
            unconverted.append(f"figure: {type(artist).__name__}")

    if "xaxis99" in layout:
        # A hidden full-figure axis pair for legend markers placed in figure fractions.
        overlay = {"domain": [0, 1], "range": [0, 1], "visible": False, "fixedrange": True}
        layout["xaxis99"] = {**overlay, "anchor": "y99"}
        layout["yaxis99"] = {**overlay, "anchor": "x99"}
    layout["annotations"] = annotations
    layout["shapes"] = shapes
    figure = {"data": data, "layout": layout}
    Log.info(
        "[mpl-plotly] %.2f x %.2f in: %s converted%s in %.3fs",
        width_in, height_in, counts or "nothing",
        f"; NOT converted: {unconverted}" if unconverted else "",
        time.perf_counter() - started,
        layer=LAYER,
    )
    return Converted(figure=figure, unconverted=unconverted, counts=counts)
