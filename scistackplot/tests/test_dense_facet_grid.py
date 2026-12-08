"""A dense facet grid lays out in time linear in its panels.

tests/integration/test_edge_specs.py [bar-FFFFF] faceted every key: 720
panels on an 8 x 6 in figure. It spun for hours, for two reasons:

1. Per-panel tick and limit calls on SHARED axes (``render.mpl``): matplotlib
   walks the whole share group on each set_ticks / set_ylim and rescans it on
   every sibling's view read, so one call per panel cost O(panels^3). The
   renderer now sets the figure-wide ticks and limits once per share group
   (``_set_category_ticks``, ``_set_value_limits``, ``_widen_views_to_ticks``).
2. The auto text size searched ~5 such layouts though no reference could fit
   text into cells that small (``autosize.cramped_grid``): it now draws the
   bottom of the range unsearched, and WARNs.
"""

from __future__ import annotations

import logging
import numpy as np
import pandas as pd
import pytest

matplotlib = pytest.importorskip("matplotlib")
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.axis import Axis  # noqa: E402

from scistackplot import (  # noqa: E402
    LongTable,
    PlotKind,
    PlotSpec,
    Role,
    StyleOptions,
    TextSizes,
    render_matplotlib,
    resolve,
)
from scistackplot.render.mpl import (  # noqa: E402
    _set_category_ticks,
    _set_value_limits,
    _widen_views_to_ticks,
)
from scistackplot.text.autosize import MIN_SEARCH_CELL_IN, cramped_grid, settle  # noqa: E402
from scistackplot.text.textsize import reference_range  # noqa: E402


def _faceted(panels: int, kind: PlotKind, *, text: TextSizes, width=8.0, height=6.0):
    """One bar / box / scatter per panel, ``panels`` panels in 4 columns."""
    rng = np.random.default_rng(0)
    frame = pd.DataFrame(
        [
            {"cycle": f"{c:03d}", "trial": t, "Sym": float(rng.normal())}
            for c in range(panels)
            for t in ("1", "2")
        ]
    )
    table = LongTable.from_frame(
        frame, factors=["cycle", "trial"], measures=["Sym"], name="Sym",
        schema_levels=["cycle", "trial"],
    )
    spec = PlotSpec(
        measures=["Sym"],
        roles={"cycle": Role.FACET, "trial": Role.COLLAPSE},
        kind=kind,
        style=StyleOptions(width=width, height=height, text=text),
    )
    (resolved,) = resolve(spec, table)
    assert len(resolved.panels) == panels
    return resolved


def _limit_sets(resolved) -> int:
    """How many axis limits a render sets. A limit set on a shared axis is
    repeated on every sibling, so a per-panel one makes this quadratic."""
    calls = 0
    original = Axis._set_lim

    def counting(self, *args, **kwargs):
        nonlocal calls
        calls += 1
        return original(self, *args, **kwargs)

    Axis._set_lim = counting
    try:
        fig = render_matplotlib(resolved)
    finally:
        Axis._set_lim = original
    plt.close(fig)
    return calls


# Not SCATTER: matplotlib's own ``scatter`` brings the view up to date on
# every call (``add_collection``), which autoscales the share group once per
# panel; that cost is matplotlib's, not a call this renderer makes.
@pytest.mark.parametrize("kind", [PlotKind.BAR, PlotKind.BOX])
def test_limit_sets_grow_linearly_with_the_panels(kind):
    """Doubling the panels doubles the limit sets; before the fix, a
    per-panel set_ticks / set_ylim on the shared axes quadrupled them
    (800 -> 3136 for 16 -> 32 panels)."""
    fixed = TextSizes(base=10.0)
    # A tall canvas, so the cells stay roomy and only the count changes.
    small = _limit_sets(_faceted(16, kind, text=fixed, height=12.0))
    large = _limit_sets(_faceted(32, kind, text=fixed, height=24.0))
    assert large / small < 3.0, (small, large)


def test_shared_ticks_and_limits_are_set_once_and_the_view_still_widens():
    fig, axes = plt.subplots(6, 1, sharex=True, sharey=True)
    try:
        sets = []
        for ax in axes:
            ax.bar([1.0], [2.0])
            original = ax.xaxis.set_major_locator
            ax.xaxis.set_major_locator = lambda loc, _o=original: (sets.append(loc), _o(loc))
            _set_category_ticks(ax.xaxis, range(4), ["a", "b", "c", "d"])
            _set_value_limits(ax, "y", 0.0, 5.0)
        assert len(sets) == 1, "the shared ticker took the ticks once"
        _widen_views_to_ticks(list(axes), "x")
        for ax in axes:
            low, high = ax.get_xlim()
            # The ticks at 0 and 3 are in view though the only bar is at 1.
            assert low <= 0.0 and high >= 3.0, (low, high)
            assert ax.get_ylim() == (0.0, 5.0)
        # The bottom panel shows the labels (sharex hides the others').
        assert [t.get_text() for t in axes[-1].get_xticklabels()] == ["a", "b", "c", "d"]
    finally:
        plt.close(fig)


def test_a_cramped_grid_is_drawn_at_the_bottom_unsearched(caplog):
    caplog.set_level(logging.WARNING)
    resolved = _faceted(80, PlotKind.BAR, text=TextSizes())
    # 20 rows on 6 in: 0.3 in cells.
    reason = cramped_grid(resolved, 8.0, 6.0)
    assert reason is not None and "20 x 4" in reason

    def never(_candidate):
        raise AssertionError("a cramped grid must not be laid out")

    auto = settle(resolved, measure=never).auto_text
    assert auto.reference == reference_range(resolved.spec.style.text)[0]
    assert auto.failing == (reason,) and auto.layouts == 0
    assert any(
        "not searched" in r.getMessage() and r.levelno == logging.WARNING
        for r in caplog.records
    )


def test_a_roomy_grid_is_still_searched():
    resolved = _faceted(8, PlotKind.BAR, text=TextSizes())
    assert cramped_grid(resolved, 8.0, 6.0) is None
    # The same grid squeezed under the threshold is cramped.
    assert cramped_grid(resolved, 8.0, 2 * MIN_SEARCH_CELL_IN - 0.01) is not None
    assert settle(resolved).auto_text.layouts >= 1
