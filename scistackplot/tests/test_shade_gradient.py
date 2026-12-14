"""With a plot level, individual marks are told apart by SHADE, not dash.

Layers plan, Stage 4 (docs/claude/plot-studio-vs-ggplot2.md, the mark rule):
"one figure per <level>" draws the deepest key one mark each. ``shade=
"gradient"`` lightens each mark of a colour in the key's declared order
(trial 1 lightest, the last trial the colour itself); ``"mono"`` draws them all
in their colour. Neither dashes. Decided once in reduce (``shade_styles``) and
applied by one helper (``render.base.shaded_color``) in both renderers; the
export restates the rule, and is pinned against the preview here.
"""

from __future__ import annotations

import logging

import matplotlib
import numpy as np
import pandas as pd
import pytest

matplotlib.use("Agg")

from spec_helpers import one_layer  # noqa: E402
from scistackplot import (  # noqa: E402
    WHOLE_DATASET,
    LongTable,
    PlotKind,
    PlotSpec,
    generate_plot_function,
    render_plotly,
    resolve,
)
from scistackplot.render.base import SHADE_LIGHTEST, shade_mix  # noqa: E402

# Seven trials: past DASH_CYCLE, where dashing warned. Shading must not.
TRIALS = [str(t) for t in range(1, 8)]
# Declared order differs from a text sort ("10" before "2"): the gradient
# follows the schema's order.
LEVELS = ["subject", "condition", "trial"]


@pytest.fixture
def frame() -> pd.DataFrame:
    rng = np.random.default_rng(3)
    return pd.DataFrame(
        [
            {"subject": s, "condition": c, "trial": t, "y": list(rng.normal(size=8))}
            for s in ["01", "02"]
            for c in ["pre", "post"]
            for t in TRIALS
        ]
    )


@pytest.fixture
def table(frame) -> LongTable:
    return LongTable.from_frame(
        frame, factors=LEVELS, measures=["y"], name="y", schema_levels=LEVELS,
        level_order={"condition": ["pre", "post"], "trial": TRIALS},
    )


def _spec(**kw) -> PlotSpec:
    base = dict(measures=["y"], kind=PlotKind.LINE, figure_level="subject", color="condition")
    base.update(kw)
    return one_layer(**base)


def test_shade_mix_runs_from_light_to_the_colour():
    assert shade_mix("#000000", 1.0) == "#000000"
    light = shade_mix("#000000", 0.0)
    assert light == matplotlib.colors.to_hex((SHADE_LIGHTEST,) * 3)


def test_gradient_shades_in_declared_order_and_never_dashes(table, caplog):
    with caplog.at_level(logging.DEBUG):
        figures = resolve(_spec(shade="gradient"), table)
    figure = figures[0]
    assert figure.dash_styles == {}
    assert list(figure.shade_styles) == TRIALS
    assert figure.shade_styles["1"] == 0.0 and figure.shade_styles["7"] == 1.0
    assert "dash styles" not in caplog.text, "seven shaded trials are not a dash overflow"
    assert "[shade] gradient over ['trial']" in caplog.text


def test_mono_draws_every_trial_in_its_colour(table):
    figure = resolve(_spec(), table)[0]
    assert figure.dash_styles == {} and figure.shade_styles == {}
    payload = render_plotly(figure)
    colours = {t["line"]["color"] for t in payload["data"] if t.get("mode") == "lines" and t.get("hovertext")}
    assert len(colours) == 2, "one per condition"


def test_no_level_keeps_the_dashes(table):
    spec = PlotSpec.of("y", PlotKind.LINE, color="condition", roles={"subject": "iterate", "condition": "group", "trial": "group"}, groups=["condition", "trial"])
    figure = resolve(PlotSpec.from_dict(spec.to_dict()), table)[0]
    assert figure.dash_styles and figure.shade_styles == {}


def test_plotly_and_matplotlib_shade_alike(table):
    from scistackplot import render_matplotlib

    figure = resolve(_spec(shade="gradient"), table)[0]
    payload = render_plotly(figure)
    plotly_colours = {
        t["hovertext"]: t["line"]["color"] for t in payload["data"] if t.get("mode") == "lines" and t.get("hovertext")
    }
    first, last = plotly_colours["condition=pre; trial=1"], plotly_colours["condition=pre; trial=7"]
    assert first != last
    assert last == shade_mix(last, 1.0)
    assert all(t["line"]["dash"] == "solid" for t in payload["data"] if t.get("mode") == "lines" and t.get("hovertext"))

    rendered = render_matplotlib(figure)
    fig = rendered if hasattr(rendered, "axes") else rendered.figure
    mpl_colours = {
        matplotlib.colors.to_hex(line.get_color()) for ax in fig.axes for line in ax.get_lines()
    }
    matplotlib.pyplot.close(fig)
    assert set(plotly_colours.values()) <= mpl_colours


def test_the_export_shades_as_the_preview(table, frame):
    spec = _spec(figure_level=WHOLE_DATASET, shade="gradient")
    preview = resolve(spec, table)[0]
    source = generate_plot_function(spec, table)
    assert "_dash" not in source
    assert 'hue="_shade_hue"' in source and "palette=_shade_palette" in source
    namespace: dict = {}
    exec(compile(source, "<generated>", "exec"), namespace)  # noqa: S102
    name = next(k for k in namespace if k.startswith("plot_"))
    exported = namespace[name](frame.copy(), "figure.png")
    drawn = {
        matplotlib.colors.to_hex(line.get_color())
        for ax in exported.axes
        for line in ax.get_lines()
        if len(line.get_xdata()) > 1
    }
    matplotlib.pyplot.close(exported)
    expected = {
        t["line"]["color"] for t in render_plotly(preview)["data"] if t.get("mode") == "lines" and t.get("hovertext")
    }
    assert expected <= drawn


def test_the_shade_is_one_legend_entry_and_the_caption_names_it(table):
    figure = resolve(_spec(shade="gradient"), table)[0]
    assert figure.shade_label == "trial 1 → 7"
    payload = render_plotly(figure)
    names = [t["name"] for t in payload["data"] if t.get("showlegend") and t.get("name")]
    assert names.count("trial 1 → 7") == 1
    assert not any(n in TRIALS for n in names), "no entry per trial"
    assert payload["layout"]["meta"]["caption"] == [
        {"key": "Separate figures", "value": "subject"},
        {"key": "Colour", "value": "condition"},
        {"key": "Shade", "value": "trial"},
    ]

    from scistackplot import render_matplotlib

    rendered = render_matplotlib(figure)
    fig = rendered if hasattr(rendered, "axes") else rendered.figure
    texts = [t.get_text() for legend in fig.legends for t in legend.get_texts()]
    texts += [t.get_text() for ax in fig.axes if ax.get_legend() for t in ax.get_legend().get_texts()]
    matplotlib.pyplot.close(fig)
    assert "trial 1 → 7" in texts
