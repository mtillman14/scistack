"""The project's "before" figure hooks under scistackplot's own figures
(``scistacklog.figures``): PAPER < the hooks < what the user pinned."""

from __future__ import annotations

from dataclasses import replace

import pandas as pd
import pytest

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from scistacklog.figures import figure_session, figure_style  # noqa: E402

from scistackplot import custom_preview, resolve, write_figure  # noqa: E402
from scistackplot.model.table import LongTable  # noqa: E402
from scistackplot.render.mpl import render as draw  # noqa: E402
from scistackplot.text.autosize import settle  # noqa: E402
from scistackplot.text.paper import paper_axes_code  # noqa: E402
from scistackplot.text.textsize import sizes_for  # noqa: E402

GREY = "#6e6259"
HOUSE = {"text.color": GREY, "axes.labelcolor": GREY, "xtick.color": GREY,
         "font.family": ["monospace"], "font.size": 18.0, "axes.labelsize": "large"}


@pytest.fixture
def table():
    frame = pd.DataFrame({"subject": ["1", "1", "2", "2"], "side": ["L", "R"] * 2, "Step": [1.0, 2.0, 3.0, 4.0]})
    return LongTable.from_frame(frame, factors=["subject", "side"], measures=["Step"], schema_levels=["subject", "side"])


@pytest.fixture
def spec(table):
    from scistackplot import default_spec

    return default_spec(table, "Step")


def _look(fig):
    ax = fig.axes[0]
    fig.canvas.draw()
    tick = ax.xaxis.get_major_ticks()[0]
    label = ax.yaxis.label
    return {"label": label.get_color(), "family": label.get_fontfamily(), "y_label": label.get_fontsize(),
            "tick": tick.tick1line.get_color(), "tick_label": tick.label1.get_color()}


def test_the_hooks_colours_fonts_and_sizes_reach_a_built_in_figure(table, spec):
    with figure_session(HOUSE):
        fig = draw(resolve(spec, table)[0])
    look = _look(fig)
    plt.close(fig)
    assert look["label"] == look["tick"] == look["tick_label"] == GREY
    assert look["family"] == ["monospace"]
    assert look["y_label"] == pytest.approx(18 * 1.2)  # "large", and not clamped to the print band


def test_a_size_pinned_in_plot_studio_wins(table, spec):
    pinned = replace(spec, style=replace(spec.style, text=replace(spec.style.text, y_label=9.0)))
    fixed = replace(spec, style=replace(spec.style, text=replace(spec.style.text, base=10.0)))
    with figure_session(HOUSE):
        sizes = sizes_for(settle(resolve(pinned, table)[0]))
        assert (sizes.y_label, sizes.x_label, sizes.base) == (9.0, pytest.approx(21.6), 18.0)
        assert sizes_for(resolve(fixed, table)[0]).base == 10.0


def test_nothing_changes_without_hooks(table, spec):
    plain = paper_axes_code("[ax]")
    with figure_session({}):
        assert figure_style() == {}
        assert paper_axes_code("[ax]") == plain
    with figure_session(HOUSE):
        styled = "\n".join(paper_axes_code("[ax]"))
    assert GREY in styled and GREY not in "\n".join(plain)
    assert paper_axes_code("[ax]") == plain
    compile("\n".join(plain) + "\n" + styled, "generated", "exec")


def test_the_saved_file_keeps_its_size_and_the_session_is_closed(table, spec, tmp_path):
    before = dict(matplotlib.rcParams)
    figure = resolve(spec, table)[0]
    seen = []
    written = write_figure(
        figure, tmp_path / "f.png", dpi=50, rc={**HOUSE, "savefig.bbox": "tight", "figure.autolayout": True},
        finish=lambda fig, _r: seen.append(_look(fig)) or fig,
    )
    assert (written.width_in, written.height_in) == (figure.spec.style.width, figure.spec.style.height)
    height, width = plt.imread(tmp_path / "f.png").shape[:2]
    assert (width, height) == written.pixels
    assert seen[0]["label"] == GREY
    assert dict(matplotlib.rcParams) == before


def test_a_preview_is_drawn_with_the_same_style(table, spec):
    seen = []
    custom_preview(resolve(spec, table)[0], rc=HOUSE, interactive=False,
                   finish=lambda fig, _r: seen.append(_look(fig)) or fig)
    assert seen[0]["label"] == GREY and seen[0]["y_label"] == pytest.approx(21.6)
