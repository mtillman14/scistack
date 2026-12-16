"""
How a figure's paper looks — the ONE owner.

"Paper" is everything that is not data: the background, the text colour, the
frame round each panel, the ticks, the grid, the error-bar ink. The exported
figure used to get all of it from matplotlib's rc defaults, and the plotly
preview from plotly.js's defaults, which differ on every point: plotly draws a
grey grid and a zero line, with no frame and no ticks, while matplotlib draws a
black box with outward ticks and no grid. So the preview was never the figure
you would save, however carefully its sizes and marks were matched.

Every consumer reads :data:`PAPER`:

* ``render_matplotlib`` opens :func:`figure_rc_params` (paper + text sizes) and
  then applies :func:`apply_paper_axes` to each panel. The explicit pass exists
  because matplotlib creates tick objects lazily. A save outside the
  ``rc_context`` (``write_figure``, plot_service) would otherwise build its
  ticks from whatever rc is in force at that moment, including a user's
  ``matplotlibrc``.
* the generated seaborn code emits the same rc dict and :func:`paper_axes_code`.
  The latter also undoes seaborn's default despine, which would otherwise
  export an open frame.
* the plotly preview writes :func:`plotly_axis_style`, :func:`plotly_layout_style`
  and :func:`plotly_error_style` into its layout (1 pt = 1 px, the convention
  ``textsize`` already follows).

The values ARE matplotlib's defaults, so turning this owner into existence
changed nothing in an exported file. They are only written down now.

A project's "before" figure hooks lie over them (:func:`effective_paper`):
PAPER < the hooks < what the user pinned in Plot Studio.
Pure, no matplotlib import. See docs/claude/preview-paper-parity.md.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from scistacklog.figures import figure_session, figure_style

from .textsize import SIZE_KEYS, ResolvedSizes, rc_params


@dataclass(frozen=True)
class PaperStyle:
    """Lengths in points; the preview reads them as pixels."""

    background: str = "#ffffff"
    text: str = "#000000"
    #: The frame round each panel (all four sides) and the ticks.
    axis_line: str = "#000000"
    axis_line_width: float = 0.8
    tick_direction: str = "out"
    tick_length: float = 3.5
    tick_width: float = 0.8
    grid: bool = False
    #: ``Axes.bar``'s ``ecolor`` default, and ``lines.linewidth``.
    error_bar_color: str = "#000000"
    error_bar_width: float = 1.5
    #: matplotlib ``capsize``: HALF the cap's length, which is plotly's
    #: ``error_y.width`` too.
    error_cap: float = 3.0
    #: The caps' own thickness: matplotlib draws a cap as a ``_`` marker whose
    #: edge width is ``lines.markeredgewidth``, not the bar's line width.
    error_cap_width: float = 1.0


PAPER = PaperStyle()


def paper_rc_params() -> dict[str, Any]:
    """The rc keys that draw :data:`PAPER` in matplotlib."""
    p = PAPER
    params: dict[str, Any] = {
        "figure.facecolor": p.background,
        "axes.facecolor": p.background,
        "savefig.facecolor": p.background,
        "text.color": p.text,
        "axes.labelcolor": p.text,
        "axes.titlecolor": p.text,
        "axes.edgecolor": p.axis_line,
        "axes.linewidth": p.axis_line_width,
        "axes.grid": p.grid,
    }
    for side in ("left", "right", "top", "bottom"):
        params[f"axes.spines.{side}"] = True
    for axis, near, far in (("xtick", "bottom", "top"), ("ytick", "left", "right")):
        params[f"{axis}.color"] = p.axis_line
        params[f"{axis}.labelcolor"] = p.text
        params[f"{axis}.direction"] = p.tick_direction
        params[f"{axis}.major.size"] = p.tick_length
        params[f"{axis}.major.width"] = p.tick_width
        params[f"{axis}.{near}"] = True
        params[f"{axis}.{far}"] = False
    return params


#: rc keys matplotlib lets follow another one. PAPER states them outright, so a
#: project style that sets only the leader must carry the follower along.
_FOLLOWS = {
    "axes.titlecolor": "text.color",
    "xtick.labelcolor": "xtick.color",
    "ytick.labelcolor": "ytick.color",
    "savefig.facecolor": "figure.facecolor",
}

#: rc keys that would re-lay-out a figure scistackplot lays out itself.
_OWN_LAYOUT = {
    "figure.autolayout": False,
    "figure.constrained_layout.use": False,
    "savefig.bbox": None,
}


def project_rc_params() -> dict[str, Any]:
    """What the project's "before" figure hooks set (``scistacklog.figures``),
    as it applies to a figure scistackplot draws: without the text sizes
    (``textsize`` owns those) and without the layout keys. Empty with no hooks."""
    style = figure_style()
    if not style:
        return {}
    params = {k: v for k, v in style.items() if k not in SIZE_KEYS}
    params.update({k: v for k, v in _OWN_LAYOUT.items() if k in params})
    paper = paper_rc_params()
    for follower, leader in _FOLLOWS.items():
        if leader in params and params.get(follower, "auto") in ("auto", "inherit"):
            params[follower] = params[leader]
        elif params.get(follower) in ("auto", "inherit"):
            params[follower] = paper[leader]
    return params


def project_session(rc: "dict[str, Any] | None"):
    """Draw and write one figure of scistackplot's own under the project's
    "before" hooks (``scistacklog.figures.figure_session``). The size and the
    layout stay the spec's."""
    rc = dict(rc or {})
    return figure_session({**rc, **{k: v for k, v in _OWN_LAYOUT.items() if k in rc}})


def effective_paper() -> dict[str, Any]:
    """:data:`PAPER`'s rc keys with the project's own over them. What a
    matplotlib figure is drawn with; plotly previews are drawn only without
    hooks, so they read :data:`PAPER`."""
    return {**paper_rc_params(), **project_rc_params()}


def text_color() -> str:
    """The colour of text and text-like ink (difference bars)."""
    return effective_paper()["text.color"]


def figure_rc_params(sizes: ResolvedSizes) -> dict[str, Any]:
    """Everything a figure's ``rc_context`` states: the paper, the project's
    "before" hooks over it, then the text sizes (which a hook may have set,
    ``textsize.sizes_for``)."""
    return {**effective_paper(), **rc_params(sizes)}


def _tick_styles(rc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """``{"both": kwargs}`` for ``tick_params``, or one entry per axis when
    the project styles them differently."""
    per_axis = {
        axis: {
            "direction": rc[f"{axis}tick.direction"],
            "length": rc[f"{axis}tick.major.size"],
            "width": rc[f"{axis}tick.major.width"],
            "color": rc[f"{axis}tick.color"],
            "labelcolor": rc[f"{axis}tick.labelcolor"],
        }
        for axis in ("x", "y")
    }
    return {"both": per_axis["x"]} if per_axis["x"] == per_axis["y"] else per_axis


def apply_paper_axes(ax) -> None:
    """Draw the paper on one matplotlib Axes, whatever rc is in force.

    ``tick_params`` persists on the axis, so ticks made later (lazily, at save
    time) take it too.
    """
    rc = effective_paper()
    ax.set_facecolor(rc["axes.facecolor"])
    for side, spine in ax.spines.items():
        spine.set_visible(bool(rc.get(f"axes.spines.{side}", True)))
        spine.set_color(rc["axes.edgecolor"])
        spine.set_linewidth(rc["axes.linewidth"])
    for axis, kwargs in _tick_styles(rc).items():
        ax.tick_params(axis=axis, which="major", **kwargs)
    ax.grid(rc["axes.grid"])


def paper_axes_code(axes: str) -> list[str]:
    """:func:`apply_paper_axes` as generated code, for each axes in ``axes``
    (an expression: ``g.axes.flat``, ``[ax]``). The panels only, as
    ``render_matplotlib`` does: a colourbar keeps its own outline.

    The generated function cannot import scistackplot, so the same values are
    emitted as literals.
    """
    rc = effective_paper()
    hidden = [s for s in ("left", "right", "top", "bottom") if not rc[f"axes.spines.{s}"]]
    lines = [
        f"for _ax in {axes}:",
        f"    _ax.set_facecolor({rc['axes.facecolor']!r})",
        "    for _spine in _ax.spines.values():",
        "        _spine.set_visible(True)",
        f"        _spine.set_color({rc['axes.edgecolor']!r})",
        f"        _spine.set_linewidth({rc['axes.linewidth']!r})",
    ]
    if hidden:
        lines.append(f"    _ax.spines[{hidden!r}].set_visible(False)")
    for axis, k in _tick_styles(rc).items():
        lines += [
            "    _ax.tick_params(" if axis == "both" else f"    _ax.tick_params(axis={axis!r},",
            f'        which="major", direction={k["direction"]!r}, length={k["length"]!r},',
            f"        width={k['width']!r}, color={k['color']!r}, labelcolor={k['labelcolor']!r},",
            "    )",
        ]
    lines.append(f"    _ax.grid({rc['axes.grid']!r})")
    return lines


def plotly_axis_style() -> dict[str, Any]:
    """The keys every plotly x/y axis carries so it draws :data:`PAPER`."""
    p = PAPER
    return {
        "showline": True,
        # The box's far sides, without ticks, as matplotlib's spines are.
        "mirror": True,
        "linecolor": p.axis_line,
        "linewidth": p.axis_line_width,
        "ticks": "outside" if p.tick_direction == "out" else "inside",
        "ticklen": p.tick_length,
        "tickwidth": p.tick_width,
        "tickcolor": p.axis_line,
        "showgrid": p.grid,
        "zeroline": False,
    }


def plotly_layout_style() -> dict[str, Any]:
    """The figure-level plotly keys (the text colour goes in ``layout.font``)."""
    return {"paper_bgcolor": PAPER.background, "plot_bgcolor": PAPER.background}


def seaborn_err_kws() -> dict[str, Any]:
    """``err_kws`` that make seaborn's bar error bars matplotlib's.

    seaborn (0.13) draws each error bar as ONE two-point line, with no caps
    at ``capsize=0``. A ``_`` marker at both ends is exactly how
    ``Axes.errorbar`` draws its caps (``markersize = 2 x capsize``), so this
    reproduces them in points. seaborn's own ``capsize`` is a fraction of the
    category spacing, so it would change with the figure's width.
    """
    p = PAPER
    return {
        "color": p.error_bar_color,
        "linewidth": p.error_bar_width,
        "marker": "_",
        "markersize": 2 * p.error_cap,
        "markeredgewidth": p.error_cap_width,
    }


def plotly_error_style() -> dict[str, Any]:
    """The ink of a plotly ``error_y``, as ``Axes.bar`` draws its error bars."""
    p = PAPER
    return {"color": p.error_bar_color, "thickness": p.error_bar_width, "width": p.error_cap}


def describe_paper() -> str:
    """One phrase for the logs, so a preview and an export can be compared by eye."""
    p = PAPER
    return (
        f"paper {p.background} bg, {p.axis_line} frame {p.axis_line_width:g}pt, "
        f"ticks {p.tick_direction} {p.tick_length:g}pt, grid {'on' if p.grid else 'off'}"
    )
