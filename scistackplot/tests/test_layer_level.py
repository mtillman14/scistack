"""A layer's own level: the data one call of its function gets ("Call once
per <schema key>"; plan-plot-studio-three-section-rail, decision D1).

``model.levels`` owns the meaning. A drawing function (Line) draws every
record whatever its level; a summarising one (Mean ± spread, the band)
draws one mean and spread per call, so its level says what is averaged. A
layer coarser than the figure is drawn in every figure it covers (D6), except
the first shown layer, whose fan-out is the plot's figures.

2 subjects x 2 sessions x 4 trials; Knee = ramp + 10*subject + session +
0.1*trial, so every mean below can be worked out by hand.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Role, Slot, resolve
from scistackplot.model import levels
from scistackplot.model.compiled import compile_spec, reduction_groups
from scistackplot.model.roles import complete_assignment

LEVELS = ["subject", "session", "trial"]
RAMP = np.linspace(0, 1, 5)


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "session": ses, "trial": t, "Knee": list(RAMP + 10 * i + j + 0.1 * k)}
        for i, s in enumerate(["01", "02"])
        for j, ses in enumerate(["a", "b"])
        for k, t in enumerate(["1", "2", "3", "4"])
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Knee"], name="Knee", schema_levels=LEVELS
    )


LINE = Layer("Raw", PlotKind.LINE, {"value": Slot("Knee")})


def _band(level: str | None = None, name: str = "Mean") -> Layer:
    return Layer(name, PlotKind.BAND, {"value": Slot("Knee")}, summary=True, level=level)


def _figures(spec: PlotSpec, table: LongTable):
    return resolve(spec, sp.layer_table(table, spec))


def _roles(spec: PlotSpec, table: LongTable) -> dict[str, Role]:
    return complete_assignment(spec, sp.layer_table(table, spec)).roles


def _mean_at_zero(frame: pd.DataFrame) -> list[float]:
    """The drawn mean(s) at the first sample, one per band, in order."""
    return [round(float(v), 6) for v in frame[frame["__x"] == 0.0]["__y"]]


def test_the_level_round_trips_and_is_written_only_when_set() -> None:
    spec = PlotSpec(layers=[LINE, _band("session")], figure_level="subject")
    raw = spec.to_dict()
    assert "level" not in raw["layers"][0] and raw["layers"][1]["level"] == "session"
    assert PlotSpec.from_dict(raw) == spec


@pytest.mark.parametrize("level", [None, "trial", "session", "subject"])
def test_a_line_draws_every_record_whatever_its_level(table, level) -> None:
    """A drawing function's level changes nothing inside a figure: the call
    gets more records and draws them all."""
    spec = PlotSpec(layers=[Layer("Raw", PlotKind.LINE, {"value": Slot("Knee")}, level=level)], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.FACET, "trial": Role.GROUP}
    figures = _figures(spec, table)
    assert len(figures) == 2
    assert sum(panel.frame["__series"].nunique() for panel in figures[0].panels) == 8


def test_a_band_per_session_averages_the_trials_into_one_band_each(table, caplog) -> None:
    spec = PlotSpec(layers=[_band("session")], figure_level="subject")
    with caplog.at_level(logging.DEBUG):
        roles = _roles(spec, table)
    assert roles == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}
    assert "average=['trial']" in caplog.text and "call_once_per=session" in caplog.text
    (panel,) = _figures(spec, table)[0].panels
    # Subject 01: session a's trials are 0, .1, .2, .3 above the ramp; b's one more.
    assert _mean_at_zero(panel.frame) == [0.15, 1.15]


def test_a_band_per_subject_averages_everything_below_it(table) -> None:
    spec = PlotSpec(layers=[_band("subject")], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.COLLAPSE, "trial": Role.COLLAPSE}
    first, second = _figures(spec, table)
    assert _mean_at_zero(first.panels[0].frame) == [0.65]
    assert _mean_at_zero(second.panels[0].frame) == [10.65]


def test_a_band_with_no_level_is_what_summary_always_was(table) -> None:
    """The deepest key averaged, every other key a panel: unchanged."""
    spec = PlotSpec(layers=[_band()], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.FACET, "trial": Role.COLLAPSE}
    assert len(_figures(spec, table)[0].panels) == 2


def test_layers_at_different_levels_are_reduced_apart() -> None:
    spec = PlotSpec(layers=[_band("session", "Per session"), _band("subject", "Per subject")], figure_level="subject")
    assert [[layer.name for layer in group] for group in reduction_groups(spec)] == [["Per session"], ["Per subject"]]
    compiled = compile_spec(spec)
    assert (compiled.level, compiled.overlay) == ("session", False)
    assert (compiled.overlays[0].level, compiled.overlays[0].overlay) == ("subject", True)


def test_a_layer_coarser_than_the_figure_is_drawn_in_every_figure_it_covers(table, caplog) -> None:
    """One figure per trial, the mean called once per session: each trial's
    figure shows its own line and its session's mean (D6)."""
    spec = PlotSpec(layers=[LINE, _band("session")], figure_level="trial")
    with caplog.at_level(logging.INFO):
        figures = _figures(spec, table)
    assert len(figures) == 16, "the figures are the first layer's: one per trial"
    assert "[level] ['Mean'] (per session) is coarser than the figure (per trial)" in caplog.text
    means = []
    for figure in figures:
        (panel,) = figure.panels
        raw, mean = (part.panel.frame for part in panel.parts)
        assert raw["__series"].nunique() == 1, "one line: this trial's"
        means.append(_mean_at_zero(mean)[0])
    # Four trials per session, sessions in order: 01/a, 01/b, 02/a, 02/b.
    assert means == [0.15] * 4 + [1.15] * 4 + [10.15] * 4 + [11.15] * 4


def test_the_first_layer_is_never_coarser_than_its_own_figures(table) -> None:
    """Its fan-out IS the figures, so its level cannot widen them."""
    from scistackplot.model.roles import RoleError

    spec = PlotSpec(layers=[_band("session"), LINE], figure_level="trial")
    # A mean of one record: refused in the rail's words, not "set a factor to collapse".
    with pytest.raises(RoleError, match="nothing to average. Choose a higher \"One figure per\""):
        _figures(spec, table)
    line_first = PlotSpec(
        layers=[Layer("Raw", PlotKind.LINE, {"value": Slot("Knee")}, level="session"), _band("session")],
        figure_level="trial",
    )
    assert len(_figures(line_first, table)) == 16, "one line per figure: the level did not widen it"
    caps = sp.capabilities(line_first, sp.layer_table(table, line_first))["layers"]
    assert "is the first shown layer, which sets the figures" in caps[0]["coarser_than_figure"]
    assert "is called once per session" in caps[1]["coarser_than_figure"]


def test_capabilities_offer_the_levels_and_say_what_a_function_sets(table) -> None:
    spec = PlotSpec(layers=[LINE, _band("session")], figure_level="trial")
    raw, mean = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert (raw["level"], raw["summary"]) == ("trial", False), "a line's default: the deepest key"
    assert [(e["level"], e["available"]) for e in raw["levels"]] == [("subject", True), ("session", True), ("trial", True)]
    assert (mean["level"], mean["summary"]) == ("session", True)
    assert [(e["level"], e["available"]) for e in mean["levels"]] == [("subject", True), ("session", True), ("trial", False)]
    assert "nothing to average" in mean["levels"][2]["reason"]
    assert mean["coarser_than_figure"] == (
        "Mean is called once per session, but there is one figure per trial: "
        "every trial's figure of one session shows the same Mean."
    )
    kinds = {k["kind"]: k for k in mean["kinds"]}
    assert kinds["band"]["summary"] and not kinds["line"]["summary"]
    assert (kinds["band"]["level"], kinds["line"]["level"]) == ("session", None)
    assert {k["kind"]: k for k in raw["kinds"]}["band"]["level"] == "session", "a line at trial: its parent"
    assert raw["style"] == ["colour", "alpha", "line_weight", "shade"]
    assert mean["style"] == ["colour", "alpha", "line_weight"]
    assert kinds["band"]["available"], "a later layer may summarise above the figure"
    lead = {k["kind"]: k for k in raw["kinds"]}
    assert not lead["band"]["available"] and "first shown layer" in lead["band"]["reason"]


def test_a_band_with_no_level_reports_the_parent_of_the_deepest_key(table) -> None:
    spec = PlotSpec(layers=[_band()], figure_level="subject")
    (mean,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert mean["level"] == "session" and mean["coarser_than_figure"] is None
    assert {k["kind"]: k["available"] for k in mean["kinds"]}["band"]


def test_no_plot_level_no_layer_levels(table) -> None:
    spec = PlotSpec(layers=[Layer("Raw", PlotKind.LINE, {"value": Slot("Knee")}, level="session")])
    (raw,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert raw["levels"] == [] and raw["level"] is None


def test_summarises_names_the_band_only() -> None:
    assert [kind for kind in PlotKind if levels.summarises(kind)] == [PlotKind.BAND]


def test_a_mean_called_once_per_record_says_so(table):
    """Found driving the rail (2026-12-10): a mean drawn ON TOP of a line,
    called once per trial, was refused as "the first shown layer"."""
    from scistackplot.model.roles import RoleError

    for layers in ([LINE, _band("trial")], [_band("trial"), LINE]):
        with pytest.raises(RoleError, match='called once per trial: each call gets one record'):
            _figures(PlotSpec(layers=layers, figure_level="subject"), table)
