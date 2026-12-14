"""matplotlib → plotly (``render.mpl_plotly``): a finished figure, interactive.

``.claude/plan-plot-types-first-class.md``. The rule under test is
**lossless or image**: every artist is converted, or named in
``unconverted`` so the preview keeps the exact-file image. Positions come
from matplotlib's own layout (display coordinates), so the checks compare
converted coordinates with the ones matplotlib drew.
"""

from __future__ import annotations

import datetime as dt
import json

import numpy as np
import pandas as pd
import pytest

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.text  # noqa: E402

from scistackplot import CustomCall, CustomPlot, Layer, PlotKind, PlotSpec, Role, Slot, render_matplotlib, resolve  # noqa: E402
from scistackplot.export.custom import preview_payload, resolve_custom  # noqa: E402
from scistackplot.render.mpl_plotly import to_plotly  # noqa: E402


@pytest.fixture(autouse=True)
def _close():
    yield
    plt.close("all")


def _traces(converted, **match):
    return [t for t in converted.figure["data"] if all(t.get(k) == v for k, v in match.items())]


def test_a_line_keeps_its_points_style_and_axes():
    fig, ax = plt.subplots(figsize=(4, 3))
    ax.plot([0, 1, 2], [1.0, np.nan, 3.0], "--o", color="red", lw=2, ms=5, label="raw")
    ax.set_xlim(-1, 3)
    converted = to_plotly(fig)
    assert converted.complete, converted.unconverted
    (line,) = _traces(converted, type="scatter")
    assert [line["x"][0], line["x"][2]] == pytest.approx([0, 2])  # the NaN point is a gap
    assert line["y"][1] is None, "a NaN is a gap, as in the file"
    assert line["mode"] == "lines+markers"
    assert line["line"] == {"color": "rgba(255,0,0,1)", "width": 2.0, "dash": "dash"}
    assert line["marker"]["size"] == 5.0
    layout = converted.figure["layout"]
    assert layout["xaxis"]["range"] == pytest.approx([-1, 3])
    box = ax.get_position()
    assert layout["xaxis"]["domain"] == pytest.approx([box.x0, box.x1])
    assert layout["yaxis"]["domain"] == pytest.approx([box.y0, box.y1])
    assert (layout["width"], layout["height"]) == (288, 216)  # 1 pt = 1 px
    json.dumps(converted.figure)


def test_bars_scatter_errorbars_and_fills_convert():
    fig, ax = plt.subplots()
    ax.bar(["a", "b"], [2.0, 3.0], color="#1f77b4")
    ax.errorbar([0, 1], [2.0, 3.0], yerr=[0.2, 0.3], fmt="none", ecolor="k")
    ax.scatter([0, 1], [1, 1.5], s=36, c=["r", "g"])
    ax.fill_between([0, 1], [0.5, 0.6], [0.8, 0.9], alpha=0.3)
    converted = to_plotly(fig)
    assert converted.complete, converted.unconverted
    fills = [t for t in converted.figure["data"] if t.get("fill") == "toself"]
    assert len(fills) >= 3  # two bars + the band
    markers = _traces(converted, mode="markers")
    assert markers[0]["marker"]["size"] == pytest.approx(6.0)  # sqrt(36)
    assert markers[0]["marker"]["color"] == ["rgba(255,0,0,1)", "rgba(0,128,0,1)"]
    # The category ticks keep their names.
    assert converted.figure["layout"]["xaxis"]["ticktext"] == ["a", "b"]


def test_texts_titles_and_hook_text_land_where_matplotlib_put_them():
    fig, ax = plt.subplots()
    ax.plot([0, 1], [0, 1])
    ax.set_title("Step length")
    ax.set_xlabel("session")
    ax.text(0.5, 0.5, "mid", ha="center")
    fig.text(0.99, 0.01, "ACME Lab", ha="right", fontsize=6)
    converted = to_plotly(fig)
    assert converted.complete
    notes = {n["text"]: n for n in converted.figure["layout"]["annotations"]}
    assert {"Step length", "session", "mid", "ACME Lab"} <= set(notes)
    assert notes["mid"]["xref"] == "x" and notes["mid"]["x"] == pytest.approx(0.5)
    footer = notes["ACME Lab"]
    assert (footer["xref"], footer["x"], footer["y"]) == ("paper", pytest.approx(0.99), pytest.approx(0.01))
    assert footer["xanchor"] == "right" and footer["font"]["size"] == 6.0


def test_a_branding_hook_s_fonts_and_colours_carry_over():
    """The user's case: a hook restyles the finished figure; the interactive
    preview shows the restyled figure."""
    fig, ax = plt.subplots()
    ax.plot([0, 1], [0, 1])
    ax.set_ylabel("Speed")
    for text in fig.findobj(matplotlib.text.Text):
        text.set_fontfamily("DejaVu Serif")
        text.set_color("#6e6259")
    ax.tick_params(axis="both", colors="#6e6259", labelsize=22)
    converted = to_plotly(fig)
    assert converted.complete
    notes = {n["text"]: n for n in converted.figure["layout"]["annotations"]}
    assert notes["Speed"]["font"]["family"] == "DejaVu Serif"
    assert notes["Speed"]["font"]["color"] == "rgba(110,98,89,1)"
    assert converted.figure["layout"]["yaxis"]["tickfont"]["size"] == 22.0


def test_a_rotated_y_title_stays_left_of_its_tick_labels():
    """matplotlib aligns rotated text in the text's own frame, plotly by the
    rotated box. Copying ha/va put a y title half its thickness to the right
    (over the tick labels) and half its length up; a branding hook's 30pt
    titles made that plain (2026-12-13). A rotated text is placed by the
    centre of the box matplotlib drew."""
    fig, ax = plt.subplots(figsize=(4, 3))
    ax.plot([0, 100], [0.025, 0.075])
    ax.set_ylabel("RHAM", fontsize=30)
    ax.tick_params(axis="both", labelsize=22)
    fig.tight_layout()
    converted = to_plotly(fig)
    assert converted.complete, converted.unconverted
    (note,) = [n for n in converted.figure["layout"]["annotations"] if n["text"] == "RHAM"]
    renderer = fig.canvas.get_renderer()
    box = ax.yaxis.label.get_window_extent(renderer)
    width, height = fig.canvas.get_width_height()
    assert (note["xanchor"], note["yanchor"], note["textangle"]) == ("center", "middle", -90.0)
    assert note["x"] == pytest.approx((box.x0 + box.x1) / 2 / width)
    assert note["y"] == pytest.approx((box.y0 + box.y1) / 2 / height)
    # Its right edge (centre + half the 30pt line) clears the tick labels.
    tick_left = min(t.get_window_extent(renderer).x0 for t in ax.yaxis.get_majorticklabels() if t.get_text())
    assert note["x"] * width + box.width / 2 <= tick_left
    # ...and it is centred on the axes, not hanging from mid-axis.
    middle = (ax.get_position().y0 + ax.get_position().y1) / 2
    assert note["y"] == pytest.approx(middle, abs=0.01)


def test_a_legend_is_drawn_where_it_was():
    fig, ax = plt.subplots()
    ax.plot([0, 1], [0, 1], label="pre")
    ax.plot([0, 1], [1, 0], "o", label="post")
    ax.legend(loc="upper left")
    converted = to_plotly(fig)
    assert converted.complete
    texts = [n["text"] for n in converted.figure["layout"]["annotations"]]
    assert {"pre", "post"} <= set(texts)
    assert any(s["type"] == "line" for s in converted.figure["layout"]["shapes"])  # pre's swatch
    assert converted.counts.get("legend") == 1


def test_an_image_log_axis_and_dates_convert():
    fig, (a, b, c) = plt.subplots(1, 3)
    a.imshow(np.arange(6).reshape(2, 3))
    b.plot([1, 10, 100], [1, 2, 3])
    b.set_xscale("log")
    days = [dt.datetime(2026, 1, d) for d in (1, 2, 3)]
    c.plot(days, [1, 2, 3])
    converted = to_plotly(fig)
    assert converted.complete, converted.unconverted
    (image,) = _traces(converted, type="image")
    assert len(image["z"]) == 2 and len(image["z"][0]) == 3
    layout = converted.figure["layout"]
    assert layout["xaxis2"]["type"] == "log"
    assert layout["xaxis3"]["type"] == "date"
    date_line = [t for t in converted.figure["data"] if t.get("xaxis") == "x3"][0]
    assert date_line["x"][0].startswith("2026-01-01")


def test_what_cannot_be_converted_is_named():
    from matplotlib.offsetbox import AnchoredText

    fig, ax = plt.subplots()
    ax.plot([0, 1], [0, 1])
    ax.add_artist(AnchoredText("logo", loc="upper right"))
    converted = to_plotly(fig)
    assert not converted.complete
    assert any("AnchoredText" in u for u in converted.unconverted)


@pytest.mark.parametrize("kind", ["bar", "box", "violin", "strip", "point", "hbar"])
def test_every_scalar_kind_of_plot_studio_converts_completely(scalar_table, kind):
    """A hooked built-in figure previews interactively, not as an image."""
    spec = PlotSpec.of("StepLength", PlotKind(kind), roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}, groups=["session"], color="session")
    converted = to_plotly(render_matplotlib(resolve(spec, scalar_table)[0]))
    assert converted.complete, converted.unconverted


@pytest.mark.parametrize("kind", ["line", "band"])
def test_series_kinds_convert_completely(series_table, kind):
    spec = PlotSpec.of("Signal", PlotKind(kind), roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}, groups=["session"])
    converted = to_plotly(render_matplotlib(resolve(spec, series_table)[0]))
    assert converted.complete, converted.unconverted


def plot_marks(y, ax, context=None):
    ax.plot(range(len(y)), y["y"].to_numpy(), "o")


def test_a_plot_types_preview_is_interactive_and_the_hook_ran_first(scalar_table):
    spec = PlotSpec(layers=[Layer("StepLength", PlotKind.CUSTOM, {"y": Slot("StepLength")}, custom=CustomPlot(function="plot_marks"))], roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}, groups=["session"])
    call = CustomCall(fn=plot_marks, inputs={"y": scalar_table}, variables={"y": "StepLength"})
    figure = resolve_custom(spec, call)[0]

    def finish(fig, resolved):
        fig.text(0.99, 0.01, "ACME", ha="right")
        return fig

    payload = preview_payload(figure, finish=finish)
    assert payload["kind"] == "plotly" and payload["converted"] is True
    assert "ACME" in [n["text"] for n in payload["figure"]["layout"]["annotations"]]
    image = preview_payload(figure, finish=finish, interactive=False)
    assert image["kind"] == "image" and image["unconverted"] == []


def test_an_unconvertible_figure_stays_the_image_and_says_why(scalar_table):
    from matplotlib.offsetbox import AnchoredText

    spec = PlotSpec(layers=[Layer("StepLength", PlotKind.CUSTOM, {"y": Slot("StepLength")}, custom=CustomPlot(function="plot_marks"))], roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}, groups=["session"])
    call = CustomCall(fn=plot_marks, inputs={"y": scalar_table}, variables={"y": "StepLength"})
    figure = resolve_custom(spec, call)[0]

    def finish(fig, resolved):
        fig.axes[0].add_artist(AnchoredText("logo", loc="upper right"))
        return fig

    payload = preview_payload(figure, finish=finish)
    assert payload["kind"] == "image"
    assert any("AnchoredText" in u for u in payload["unconverted"])
