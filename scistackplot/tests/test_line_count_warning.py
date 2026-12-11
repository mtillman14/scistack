"""How many lines each layer draws is logged; over 100 is WARNed
(plan-plot-render-time Stage 2).

A figure of 130,120 axis lines took 535 s to lay out and nothing in the log
said so until the plotly conversion counted them (scistack-debug.log
2026-12-10). The renderer now counts per layer in the marks phase, and
``render.base.report_line_counts`` owns the threshold and the words.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("matplotlib")

import scistackplot as sp  # noqa: E402
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot, resolve  # noqa: E402
from scistackplot.render.base import MANY_LINES_WARN  # noqa: E402
from scistackplot.render.mpl import render  # noqa: E402

LEVELS = ["subject", "trial"]


def _figure(traces: int):
    rows = [{"subject": "01", "trial": str(t), "Knee": list(np.linspace(0, 1, 5))} for t in range(traces)]
    table = LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee"], name="Knee", schema_levels=LEVELS,
    )
    spec = PlotSpec(layers=[Layer("Knee", PlotKind.LINE, {"value": Slot("Knee")})], figure_level="subject")
    (figure,) = resolve(spec, sp.layer_table(table, spec))
    return figure


def test_the_threshold_is_one_hundred():
    assert MANY_LINES_WARN == 100


@pytest.mark.parametrize("traces, warned", [(100, False), (101, True)])
def test_a_layer_over_one_hundred_lines_is_warned(caplog, traces, warned):
    import matplotlib.pyplot as plt

    with caplog.at_level(logging.DEBUG):
        fig = render(_figure(traces))
    plt.close(fig)
    counted = [r.getMessage() for r in caplog.records if r.getMessage().startswith("[marks] Knee:")]
    assert counted and f"{traces} line(s)" in counted[0], counted
    warns = [r for r in caplog.records if r.levelno == logging.WARNING and "[marks] Knee draws" in r.getMessage()]
    assert bool(warns) is warned, [r.getMessage() for r in warns]
