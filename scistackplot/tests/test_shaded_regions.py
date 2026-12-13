"""Shaded regions across an axis: an axis-line layer with ``Layer.span``
(plan-layer-group-by-and-colour-by, stage 4g).

The user's case (2026-12-12): mean ± spread lines per side, and the stretch
of the x axis where the two sides differ shaded red. The variable holding
"where they differ" is one true / false value per sample.
"""

from __future__ import annotations

import itertools
import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.reference import SPAN_OPACITY, spans_of

SUBJECTS, TRIALS = ["01", "02"], ["1", "2", "3"]
N = 21
#: True on samples 4..8 and on sample 15.
MASK = np.zeros(N)
MASK[4:9] = 1
MASK[15] = 1
REGIONS = [(3.5, 8.5), (14.5, 15.5)]


# --- the one reader of the two forms -----------------------------------------


def test_a_mask_is_one_region_per_run_of_true_padded_by_half_a_sample():
    assert spans_of(MASK, "mask").tolist() == [3.5, 8.5, 14.5, 15.5]
    assert spans_of(MASK.astype(bool), "mask").tolist() == [3.5, 8.5, 14.5, 15.5]
    assert spans_of([1, 1, 0, 1], "mask").tolist() == [-0.5, 1.5, 2.5, 3.5], "runs at either end"
    assert spans_of(np.zeros(5), "mask").tolist() == []
    assert spans_of([np.nan, 1.0, np.nan], "mask").tolist() == [0.5, 1.5], "a missing sample is not shaded"


def test_pairs_are_read_as_start_end_in_either_shape():
    assert spans_of([2.0, 5.0, 9.0, 7.0], "pairs").tolist() == [2.0, 5.0, 7.0, 9.0], "each pair in order"
    assert spans_of(np.array([[2.0, 5.0], [7.0, 9.0]]), "pairs").tolist() == [2.0, 5.0, 7.0, 9.0]
    assert spans_of([2.0, 5.0, 7.0], "pairs").tolist() == [2.0, 5.0], "an odd one out is dropped"
    assert spans_of([2.0, np.nan, 7.0, 9.0], "pairs").tolist() == [7.0, 9.0]


@pytest.mark.parametrize("value", [None, "text", [], ["a", "b"]])
def test_nothing_to_shade_is_empty_not_an_error(value):
    assert spans_of(value, "mask").tolist() == []
    assert spans_of(value, "pairs").tolist() == []


# --- on a figure ----------------------------------------------------------------


def _traces() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {"subject": s, "trial": t, "Angle": list(np.sin(np.linspace(0, 3, N)) + i)}
            for i, (s, t) in enumerate(itertools.product(SUBJECTS, TRIALS))
        ]
    )


class _Source:
    """Two variables, each its own table, stacked for a spec the way a
    source does it (``reduce.layers.build_layer_table``)."""

    def __init__(self, differs: pd.DataFrame, keys: list[str]) -> None:
        self.tables = {
            "Angle": LongTable.from_frame(
                _traces(), factors=["subject", "trial"], measures=["Angle"], name="Angle",
                schema_levels=["subject", "trial"],
            ),
            "Differs": LongTable.from_frame(
                differs, factors=keys, measures=["Differs"], name="Differs", schema_levels=keys,
            ),
        }

    def layer_table(self, spec: PlotSpec) -> LongTable:
        return build_layer_table(spec, lambda variable, groupings: self.tables[variable])


def _source(differs: pd.DataFrame, keys: list[str]) -> _Source:
    return _Source(differs, keys)


def _spec(**region) -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer("Angle", PlotKind.LINE, {"value": Slot("Angle")}, group_by=[]),
            Layer("Differs", PlotKind.AXIS_LINE, {"value": Slot("Differs")}, span="mask", **region),
        ],
        figure_level="subject",
    )


def _regions(figure) -> list[tuple[float, float]]:
    return [(m.low, m.high) for panel in figure.panels for m in panel.references]


def test_regions_are_drawn_over_a_mean_line(caplog):
    """One mask per subject, on that subject's figure of the mean over its
    trials. Event LINES are refused over averaged records; a region belongs
    to no trace and is drawn."""
    differs = pd.DataFrame([{"subject": s, "Differs": list(MASK)} for s in SUBJECTS])
    source, spec = _source(differs, ["subject"]), _spec(colour="red")
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert "[layers] shaded regions Differs (mask): [2, 2] region(s) per record" in caplog.text
    assert len(figures) == len(SUBJECTS)
    for figure in figures:
        assert _regions(figure) == REGIONS
        (panel,) = figure.panels
        assert "__y_low" in panel.frame.columns, "the line is a mean with its spread"
        # A 1-D variable's own x axis counts samples from 0: the mask's positions.
        assert (panel.frame["__x"].min(), panel.frame["__x"].max()) == (0, N - 1)
        for mark in panel.references:
            assert mark.span and mark.colour == "red" and mark.color_level is None
            assert mark.opacity == pytest.approx(SPAN_OPACITY * 0.85)


def test_plotly_draws_a_rectangle_per_region_and_no_line():
    differs = pd.DataFrame([{"subject": s, "Differs": list(MASK)} for s in SUBJECTS])
    source, spec = _source(differs, ["subject"]), _spec(colour="red", alpha=0.5)
    figure = sp.resolve(spec, source.layer_table(spec))[0]
    drawn = sp.render_plotly(figure)
    shapes = (drawn if isinstance(drawn, dict) else drawn.to_dict())["layout"]["shapes"]
    assert [(s["type"], s["x0"], s["x1"]) for s in shapes] == [("rect", 3.5, 8.5), ("rect", 14.5, 15.5)]
    for shape in shapes:
        assert shape["fillcolor"] == "#ff0000" and shape["layer"] == "below"
        assert shape["opacity"] == pytest.approx(SPAN_OPACITY * 0.5)
        assert shape["yref"].endswith("domain"), "the full height of the panel"


def test_matplotlib_draws_a_span_per_region_and_no_line():
    import matplotlib

    matplotlib.use("Agg")
    differs = pd.DataFrame([{"subject": s, "Differs": list(MASK)} for s in SUBJECTS])
    source, spec = _source(differs, ["subject"]), _spec(colour="red")
    fig = sp.render_matplotlib(sp.resolve(spec, source.layer_table(spec))[0])
    ax = fig.axes[0]
    spans = [p for p in ax.patches if p.get_gid() == "reference-span"]
    assert len(spans) == 2
    assert [matplotlib.colors.to_hex(p.get_facecolor()) for p in spans] == ["#ff0000", "#ff0000"]
    assert not [line for line in ax.lines if line.get_gid() == "reference"]


def test_a_horizontal_region():
    differs = pd.DataFrame([{"subject": s, "Differs": [0.2, 0.6]} for s in SUBJECTS])
    source = _source(differs, ["subject"])
    spec = PlotSpec(
        layers=[
            Layer("Angle", PlotKind.LINE, {"value": Slot("Angle")}),
            Layer("Differs", PlotKind.AXIS_LINE, {"value": Slot("Differs")}, span="pairs", axis="y"),
        ],
        figure_level="subject",
    )
    figure = sp.resolve(spec, source.layer_table(spec))[0]
    assert _regions(figure) == [(0.2, 0.6)]
    drawn = sp.render_plotly(figure)
    (shape,) = (drawn if isinstance(drawn, dict) else drawn.to_dict())["layout"]["shapes"]
    assert (shape["y0"], shape["y1"]) == (0.2, 0.6) and shape["xref"].endswith("domain")


def test_one_record_for_the_whole_dataset_is_shaded_in_every_figure(caplog):
    """A comparison across the dataset is recorded once, at no key. It has
    nothing to be placed by and belongs on every figure."""
    differs = pd.DataFrame([{"Differs": list(MASK)}])
    source, spec = _source(differs, []), _spec()
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert "has one record for the whole dataset: on every row" in caplog.text
    assert [_regions(figure) for figure in figures] == [REGIONS, REGIONS]


def test_finer_records_keep_their_own_regions():
    """A mask per trial on a per-subject mean: each trial's regions are its
    own (two masks never run together), and a region two trials share is
    drawn once."""
    other = np.zeros(N)
    other[10:13] = 1
    differs = pd.DataFrame(
        [{"subject": s, "trial": t, "Differs": list(MASK if t != "3" else other)} for s in SUBJECTS for t in TRIALS]
    )
    source, spec = _source(differs, ["subject", "trial"]), _spec()
    figure = sp.resolve(spec, source.layer_table(spec))[0]
    assert sorted(_regions(figure)) == sorted([*REGIONS, (9.5, 12.5)])


def test_a_number_per_record_cannot_be_a_region():
    differs = pd.DataFrame([{"subject": s, "Differs": 3.0} for s in SUBJECTS])
    source, spec = _source(differs, ["subject"]), _spec()
    table = source.layer_table(spec)
    assert "a shaded region needs a list per record" in " ".join(table.layer_notes["Differs"])
    assert _regions(sp.resolve(spec, table)[0]) == []


def test_lines_are_unchanged_and_take_the_layers_own_colour_when_it_has_one():
    """Without ``span`` the same layer still draws lines; its own colour, new
    with this stage, paints them instead of the trace's."""
    events = pd.DataFrame([{"subject": s, "trial": t, "Differs": [5.0]} for s in SUBJECTS for t in TRIALS])
    source = _source(events, ["subject", "trial"])
    spec = PlotSpec(
        layers=[
            Layer("Angle", PlotKind.LINE, {"value": Slot("Angle")}),
            Layer("Differs", PlotKind.AXIS_LINE, {"value": Slot("Differs")}, colour="#00aa00"),
        ],
        figure_level="subject",
    )
    figure = sp.resolve(spec, source.layer_table(spec))[0]
    marks = [m for panel in figure.panels for m in panel.references]
    assert marks and all(not m.span and m.colour == "#00aa00" for m in marks)
    drawn = sp.render_plotly(figure)
    shapes = (drawn if isinstance(drawn, dict) else drawn.to_dict())["layout"]["shapes"]
    assert {s["type"] for s in shapes} == {"line"} and {s["line"]["color"] for s in shapes} == {"#00aa00"}


def test_span_survives_the_wire():
    layer = Layer("Differs", PlotKind.AXIS_LINE, {"value": Slot("Differs")}, span="pairs")
    assert Layer.from_dict(layer.to_dict()).span == "pairs"
    assert "span" not in Layer("Differs", PlotKind.AXIS_LINE, {"value": Slot("Differs")}).to_dict()
    assert Layer.from_dict({**layer.to_dict(), "span": "nonsense"}).span is None
