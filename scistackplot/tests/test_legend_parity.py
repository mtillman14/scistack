"""Both renderers name a variant the same thing the panel does.

The reported symptom (2026-09-11): the Plot Studio legend read
``["FilteredEMG", "RawEMG"]`` while the saved PNG beside it read
``["FilteredEMG", "latest"]``. The cause was a stale build — ``auto_label``
had been fixed and the file on disk predated it — but the reason nobody could
tell was that **nothing tested it**. The interactive legend comes from plotly,
the saved one from matplotlib, and the only way to compare them was to open a
picture.

One rule, asserted through both renderers and against its own definition:
a layer is called by its name (``Layer.name``, 2026-12-09; it was a variant
row's ``set_name``), in the legend and on its rail row, and the two renderers
agree. A figure whose exported legend disagrees with
the one on screen is the same figure reading two different ways depending on how
you look at it — the thing ``ResolvedPlot`` exists to prevent.
"""

from __future__ import annotations

import pandas as pd
import pytest

from scistackplot import (
    DataFrameSource,
    Layer,
    PlotKind,
    PlotSpec,
    Role,
    Slot,
    render_matplotlib,
    render_plotly,
    resolve,
)
from scistackplot.render.base import legend_entry_labels, legend_levels
from scistackplot.model.table import LongTable

matplotlib = pytest.importorskip("matplotlib")


@pytest.fixture
def emg_source():
    """Two variables at a swept filter cutoff: the user's EMG figure, now two
    layers (one per variable)."""
    rows = [
        {
            "subject": subject,
            "bandpass.low_hz": low_hz,
            "FilteredEMG": 1.0 + 0.1 * int(low_hz),
            "RawEMG": 5.0 + 0.1 * int(low_hz),
        }
        for subject in ("01", "02")
        for low_hz in ("20", "40")
    ]
    return DataFrameSource(
        pd.DataFrame(rows),
        factors=["subject", "bandpass.low_hz"],
        measures=["FilteredEMG", "RawEMG"],
        variant_factors=["bandpass.low_hz"],
        name="FilteredEMG",
    )


def _two_layer_spec(*names: str) -> PlotSpec:
    filtered, raw = names or ("FilteredEMG", "RawEMG")
    return PlotSpec(
        layers=[
            Layer(filtered, PlotKind.POINT, {"value": Slot("FilteredEMG")}),
            Layer(raw, PlotKind.POINT, {"value": Slot("RawEMG")}),
        ],
        roles={"subject": Role.GROUP},
    )


def _mpl_legend_labels(figure) -> list[str]:
    """What the SAVED figure says, read off the drawn legend."""
    return [
        text.get_text() for legend in figure.legends for text in legend.get_texts()
    ]


def _plotly_legend_labels(payload: dict) -> list[str]:
    """What the INTERACTIVE figure says: the traces that claim a legend entry."""
    return [trace["name"] for trace in payload["data"] if trace.get("showlegend")]


def test_both_renderers_use_the_layer_names(emg_source):
    spec = _two_layer_spec()
    resolved = resolve(spec, emg_source.layer_table(spec))[0]

    figure = render_matplotlib(resolved)
    try:
        assert _mpl_legend_labels(figure) == ["FilteredEMG", "RawEMG"]
    finally:
        matplotlib.pyplot.close(figure)

    assert _plotly_legend_labels(render_plotly(resolved)) == ["FilteredEMG", "RawEMG"]


def test_a_renamed_layer_reaches_both_legends(emg_source):
    """A layer the user typed a name into: neither renderer may fall back to
    the variable's own name."""
    spec = _two_layer_spec("Filtered", "Raw")
    resolved = resolve(spec, emg_source.layer_table(spec))[0]

    figure = render_matplotlib(resolved)
    try:
        assert _mpl_legend_labels(figure) == ["Filtered", "Raw"]
    finally:
        matplotlib.pyplot.close(figure)

    assert _plotly_legend_labels(render_plotly(resolved)) == ["Filtered", "Raw"]


def test_the_legend_is_the_resolved_colour_levels(emg_source):
    """Both renderers read the same list (`legend_levels`), so neither can
    drift on its own."""
    spec = _two_layer_spec()
    resolved = resolve(spec, emg_source.layer_table(spec))[0]

    shared = [str(level) for level in legend_levels(resolved)]

    figure = render_matplotlib(resolved)
    try:
        assert _mpl_legend_labels(figure) == shared
    finally:
        matplotlib.pyplot.close(figure)
    assert _plotly_legend_labels(render_plotly(resolved)) == shared


# --- legend order follows the declared level order (2026-10-15) -------------
#
# Reported: the legend ignored the [schema_keys] order in scistack.toml. Each
# panel drew its series in declared order and the colours were right, but both
# renderers listed legend entries as they first met them, panel by panel — so
# a facet grid whose FIRST panel lacked an early level listed it late.


def _plotly_legend_order(payload: dict) -> list[str]:
    """What plotly.js DISPLAYS: entries sorted by ``legendrank`` (plotly's
    default 1000), ties in trace order."""
    entries = [
        (trace.get("legendrank", 1000), position, trace["name"])
        for position, trace in enumerate(payload["data"])
        if trace.get("showlegend")
    ]
    return [name for _, _, name in sorted(entries)]


@pytest.fixture
def first_panel_lacks_pre():
    """Facet A has no ``pre``; facet B has both. Declared ``pre, post`` is
    the reverse of alphabetical, so a sorted legend is wrong too."""
    rows = [
        {"subject": subject, "group": group, "session": session, "M": float(i)}
        for i, (group, sessions) in enumerate([("A", ["post"]), ("B", ["pre", "post"])])
        for session in sessions
        for subject in ("01", "02")
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=["subject", "group", "session"],
        measures=["M"],
        name="M",
        schema_levels=["subject", "group", "session"],
        level_order={"session": ["pre", "post"], "group": ["A", "B"]},
    )


@pytest.mark.parametrize("kind", [PlotKind.BAR, PlotKind.POINT])
def test_legend_lists_levels_in_declared_order(first_panel_lacks_pre, kind):
    spec = PlotSpec.of("M", kind, roles={"group": Role.FACET, "session": Role.GROUP, "subject": Role.COLLAPSE}, groups=["session"], color="session")
    resolved = resolve(spec, first_panel_lacks_pre)[0]
    # Panel frames name columns by ROLE (`encoding.color` is "__color"), not
    # by factor.
    first = resolved.panels[0].frame[resolved.encoding.color]
    assert first.astype(str).unique().tolist() == ["post"], (
        "the fixture's point: the first panel draws no pre"
    )

    expected = ["pre", "post"]
    assert legend_entry_labels(resolved) == expected

    figure = render_matplotlib(resolved)
    try:
        assert _mpl_legend_labels(figure) == expected
    finally:
        matplotlib.pyplot.close(figure)
    assert _plotly_legend_order(render_plotly(resolved)) == expected
