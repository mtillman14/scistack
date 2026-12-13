"""A layer's own level: "One mark per <schema key>".

``model.levels`` owns the meaning (plan-plot-studio-levels-first-rail, user
decisions L1-L3, 2026-12-12; it replaces the "function decides" half of D1,
2026-12-10). The level alone decides whether a layer is averaged: a Line at
the deepest key draws every record, a Line at a higher key draws one mean ±
spread per mark and averages the keys below it. A layer with no level takes
the plot's ``mark_level``. A layer on schema keys (bar, box, point) puts the
keys down to its level on x. A layer coarser than the figure is drawn in
every figure it covers (D6), except the first shown layer, whose fan-out is
the plot's figures.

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


def _line(level: str | None = None, name: str = "Raw") -> Layer:
    return Layer(name, PlotKind.LINE, {"value": Slot("Knee")}, level=level)


def _series(figure) -> int:
    return sum(panel.frame["__series"].nunique() for panel in figure.panels)


def test_the_levels_round_trip_and_are_written_only_when_set() -> None:
    spec = PlotSpec(layers=[LINE, _line("session", "Mean")], figure_level="subject", mark_level="trial")
    raw = spec.to_dict()
    assert "level" not in raw["layers"][0] and raw["layers"][1]["level"] == "session"
    assert raw["mark_level"] == "trial"
    assert PlotSpec.from_dict(raw) == spec
    assert "mark_level" not in PlotSpec(layers=[LINE]).to_dict()


# ---- a 1-D variable: the level decides lines vs a mean ± spread -------------


@pytest.mark.parametrize("level", [None, "trial"])
def test_a_line_per_record_draws_every_record(table, level) -> None:
    spec = PlotSpec(layers=[_line(level)], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.GROUP}
    figures = _figures(spec, table)
    assert len(figures) == 2
    assert len(figures[0].panels) == 1, "every key inside the figure shares the axes"
    assert _series(figures[0]) == 8, "four trials in each of two sessions"
    assert compile_spec(spec).kind is PlotKind.LINE


def test_a_line_per_session_is_one_mean_and_spread_per_session(table, caplog) -> None:
    """The user's example: [subject, session, trial], one figure per subject,
    one mark per session: the trials of each session are averaged."""
    spec = PlotSpec(layers=[_line("session")], figure_level="subject")
    with caplog.at_level(logging.DEBUG):
        roles = _roles(spec, table)
    assert roles == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}
    assert "one mark per session, averages ['trial'] -> band" in caplog.text
    (panel,) = _figures(spec, table)[0].panels
    # Subject 01: session a's trials are 0, .1, .2, .3 above the ramp; b's one more.
    assert _mean_at_zero(panel.frame) == [0.15, 1.15]
    assert {"__y_low", "__y_high"} <= set(panel.frame.columns), "a spread is drawn"


def test_a_line_per_subject_is_one_mean_of_everything_below(table) -> None:
    spec = PlotSpec(layers=[_line("subject")], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.COLLAPSE, "trial": Role.COLLAPSE}
    first, second = _figures(spec, table)
    assert _mean_at_zero(first.panels[0].frame) == [0.65]
    assert _mean_at_zero(second.panels[0].frame) == [10.65]


def test_the_stored_kind_does_not_decide_the_level_does(table) -> None:
    """A layer stored as the band at the deepest key has nothing to average:
    it draws its records, exactly as a Line there (no error, L2). A Line
    above the deepest key is the band."""
    at_trial = PlotSpec(layers=[_band("trial")], figure_level="subject")
    assert _series(_figures(at_trial, table)[0]) == 8
    as_line = PlotSpec(layers=[_line("session")], figure_level="subject")
    as_band = PlotSpec(layers=[_band("session")], figure_level="subject")
    assert _mean_at_zero(_figures(as_line, table)[0].panels[0].frame) == _mean_at_zero(
        _figures(as_band, table)[0].panels[0].frame
    )


def test_a_saved_summary_with_no_level_draws_as_it_did(table) -> None:
    """Before levels-first, Summary was a switch: the deepest key averaged.
    A plot saved that way averages the same key; the keys above it share the
    axes (2026-12-12; they were a panel each)."""
    spec = PlotSpec(layers=[_band()], figure_level="subject")
    assert _roles(spec, table) == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}
    (panel,) = _figures(spec, table)[0].panels
    assert _mean_at_zero(panel.frame) == [0.15, 1.15]


# ---- the figure's default, and a layer's override (L1) ----------------------


def test_a_layer_with_no_level_takes_the_figures_mark_level(table) -> None:
    inherited = PlotSpec(layers=[LINE], figure_level="subject", mark_level="session")
    own = PlotSpec(layers=[_line("session")], figure_level="subject")
    assert _roles(inherited, table) == _roles(own, table)
    assert _mean_at_zero(_figures(inherited, table)[0].panels[0].frame) == [0.15, 1.15]
    assert levels.inherit(inherited).layers[0].level == "session"
    assert levels.inherit(own) is own, "nothing to inherit: the same object"


def test_a_layers_own_level_wins_over_the_figures(table) -> None:
    spec = PlotSpec(layers=[_line("trial")], figure_level="subject", mark_level="session")
    assert _series(_figures(spec, table)[0]) == 8
    assert levels.inherit(spec).layers[0].level == "trial"


def test_the_mark_level_is_read_only_under_a_plot_level() -> None:
    spec = PlotSpec(layers=[LINE], mark_level="session")
    assert levels.inherit(spec) is spec


def test_a_default_and_an_override_are_reduced_apart_and_overlaid(table) -> None:
    """Every trial as a line, with the session means on top: two layers of
    one variable, one following the figure and one overriding it."""
    spec = PlotSpec(layers=[LINE, _line("session", "Mean")], figure_level="subject", mark_level="trial")
    assert [[layer.name for layer in group] for group in reduction_groups(spec)] == [["Raw"], ["Mean"]]
    figure = _figures(spec, table)[0]
    drawn = {}
    for panel in figure.panels:
        for part in panel.parts:
            frame = part.panel.frame
            name = part.panel.layers[0] if getattr(part.panel, "layers", None) else None
            drawn.setdefault("bands" if "__y_low" in frame.columns else "lines", []).append(frame)
    assert len(figure.panels) == 1, "the sessions share the axes for both layers"
    assert sum(f["__series"].nunique() for f in drawn["lines"]) == 8
    assert [_mean_at_zero(f) for f in drawn["bands"]] == [[0.15, 1.15]]


def test_a_panel_key_splits_both_layers_between_panels(table) -> None:
    """The same overlay with the session made a panel: Group by splits
    between panels when the key is arranged so."""
    spec = PlotSpec(
        layers=[LINE, _line("session", "Mean")],
        figure_level="subject",
        mark_level="trial",
        roles={"session": Role.FACET},
    )
    figure = _figures(spec, table)[0]
    assert len(figure.panels) == 2
    bands = [
        part.panel.frame
        for panel in figure.panels
        for part in panel.parts
        if "__y_low" in part.panel.frame.columns
    ]
    # One mean in each session's panel, never both in both.
    assert [_mean_at_zero(f) for f in bands] == [[0.15], [1.15]]


def test_layers_at_different_levels_are_reduced_apart() -> None:
    spec = PlotSpec(layers=[_line("session", "Per session"), _line("subject", "Per subject")], figure_level="subject")
    assert [[layer.name for layer in group] for group in reduction_groups(spec)] == [["Per session"], ["Per subject"]]
    compiled = compile_spec(spec)
    assert (compiled.level, compiled.overlay) == ("session", False)
    assert (compiled.overlays[0].level, compiled.overlays[0].overlay) == ("subject", True)


# ---- coarser than the figure (D6) -------------------------------------------


def test_a_layer_coarser_than_the_figure_is_drawn_in_every_figure_it_covers(table, caplog) -> None:
    """One figure per trial, the mean once per session: each trial's figure
    shows its own line and its session's mean (D6)."""
    spec = PlotSpec(layers=[LINE, _line("session", "Mean")], figure_level="trial")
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
    """Its fan-out IS the figures, so its level cannot widen them: with one
    record in each figure there is nothing to average and it draws the
    record (no error)."""
    spec = PlotSpec(layers=[_line("session"), _line("session", "Mean")], figure_level="trial")
    figures = _figures(spec, table)
    assert len(figures) == 16
    caps = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert "is the first shown layer, which sets the figures" in caps[0]["coarser_than_figure"]
    assert caps[0]["averages"] == [] and caps[0]["summary"] is False
    # The first layer is always split by the figure's keys: none is offered.
    assert caps[0]["group_by"]["figure_keys"] == ["subject", "session", "trial"]
    assert caps[0]["group_by"]["offers"] == []


# ---- marks on schema keys: bar, box, point ----------------------------------

SPEED_LEVELS = LEVELS


@pytest.fixture
def speed() -> LongTable:
    """Speed = 10*subject + session + 0.1*trial: one value per record."""
    rows = [
        {"subject": s, "session": ses, "trial": t, "Speed": 10 * i + j + 0.1 * k}
        for i, s in enumerate(["01", "02"])
        for j, ses in enumerate(["a", "b"])
        for k, t in enumerate(["1", "2", "3", "4"])
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["Speed"], name="Speed", schema_levels=LEVELS
    )


def _bar(level, kind=PlotKind.BAR) -> Layer:
    return Layer("Speed", kind, {"value": Slot("Speed")}, level=level)


def _heights(frame: pd.DataFrame) -> list[float]:
    return [round(float(v), 6) for v in frame["__y"]]


def test_a_bar_per_trial_is_one_bar_per_record_nested_in_its_session(speed) -> None:
    spec = PlotSpec(layers=[_bar("trial")], figure_level="subject")
    assert _roles(spec, speed) == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.GROUP}
    (panel,) = _figures(spec, speed)[0].panels
    assert _heights(panel.frame) == [0.0, 0.1, 0.2, 0.3, 1.0, 1.1, 1.2, 1.3]
    assert (panel.frame["__y_low"] == panel.frame["__y_high"]).all(), "one record per bar: no spread"


def test_a_bar_per_session_is_the_mean_of_its_trials_with_an_error_bar(speed) -> None:
    spec = PlotSpec(layers=[_bar("session")], figure_level="subject")
    assert _roles(spec, speed) == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}
    (panel,) = _figures(spec, speed)[0].panels
    assert _heights(panel.frame) == [0.15, 1.15]
    sd = float(np.std([0.0, 0.1, 0.2, 0.3], ddof=1))
    assert round(float(panel.frame["__y_high"].iloc[0] - panel.frame["__y"].iloc[0]), 6) == round(sd, 6)


def test_a_bar_per_figure_is_one_bar_of_everything_in_it(speed) -> None:
    spec = PlotSpec(layers=[_bar("subject")], figure_level="subject")
    assert _roles(spec, speed) == {"subject": Role.ITERATE, "session": Role.COLLAPSE, "trial": Role.COLLAPSE}
    first, second = _figures(spec, speed)
    # Nested: the mean of the two session means.
    assert _heights(first.panels[0].frame) == [0.65] and _heights(second.panels[0].frame) == [10.65]


def test_bars_follow_the_figures_mark_level_until_overridden(speed) -> None:
    inherited = PlotSpec(layers=[_bar(None)], figure_level="*", mark_level="session")
    assert _roles(inherited, speed) == {"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.COLLAPSE}
    assert _heights(_figures(inherited, speed)[0].panels[0].frame) == [0.15, 1.15, 10.15, 11.15]
    own = PlotSpec(layers=[_bar("subject")], figure_level="*", mark_level="session")
    assert _heights(_figures(own, speed)[0].panels[0].frame) == [0.65, 10.65]


def test_a_bar_with_no_level_keeps_the_old_default(speed) -> None:
    """The outermost key inside the figure on x, the rest averaged."""
    spec = PlotSpec(layers=[_bar(None)], figure_level="subject")
    assert _roles(spec, speed) == {"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE}


def test_a_box_needs_several_records_per_mark_and_the_rail_says_so(speed) -> None:
    spec = PlotSpec(layers=[_bar("session", PlotKind.BOX)], figure_level="subject")
    (panel,) = _figures(spec, speed)[0].panels
    assert len(panel.frame) == 8, "a box per session over its four trials"
    (layer,) = sp.capabilities(spec, sp.layer_table(speed, spec))["layers"]
    by_key = {o["key"]: o for o in layer["group_by"]["offers"]}
    assert not by_key["trial"]["available"] and "draws a distribution" in by_key["trial"]["reason"]
    assert by_key["session"]["chosen"] and layer["group_by"]["averages"] == ["trial"]


def test_more_keys_than_fit_on_x_become_panels() -> None:
    """Four keys down to the mark: the outermost is a panel, three nest on x."""
    keys = ["site", "subject", "session", "trial"]
    rows = [
        {"site": a, "subject": b, "session": c, "trial": d, "Speed": 1.0}
        for a in "xy" for b in "12" for c in "ab" for d in "12"
    ]
    table = LongTable.from_frame(pd.DataFrame(rows), factors=keys, measures=["Speed"], name="Speed", schema_levels=keys)
    spec = PlotSpec(layers=[_bar("trial")], figure_level="*")
    assert _roles(spec, table) == {
        "site": Role.FACET, "subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP,
    }
    assert len(_figures(spec, table)[0].panels) == 2


# ---- what the rail is told --------------------------------------------------


def test_capabilities_offer_the_levels_and_say_what_each_averages(table) -> None:
    spec = PlotSpec(layers=[LINE, _line("session", "Mean")], figure_level="subject", mark_level="trial")
    raw, mean = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert raw["level"] == "trial"
    assert (raw["summary"], raw["averages"]) == (False, [])
    assert [(o["key"], o["chosen"]) for o in raw["group_by"]["offers"]] == [
        ("session", True), ("trial", True),
    ], "the first layer: only the keys inside the figure"
    assert mean["level"] == "session"
    assert (mean["summary"], mean["averages"]) == (True, ["trial"])
    assert [(o["key"], o["chosen"]) for o in mean["group_by"]["offers"]] == [
        ("subject", True), ("session", True), ("trial", False),
    ], "a layer drawn over another may leave the figure's key out (D6)"
    assert raw["style"] == ["colour", "alpha", "line_weight", "shade"]


def test_line_and_mean_spread_are_one_plot_type(table) -> None:
    """The band is never offered under a plot level, and a layer stored as
    one reads as a line (L2)."""
    spec = PlotSpec(layers=[_band("session")], figure_level="subject")
    (layer,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    kinds = [k["kind"] for k in layer["kinds"]]
    assert "line" in kinds and "band" not in kinds
    assert layer["kind"] == "line" and layer["summary"] is True
    assert all(k["summary"] is False and k["level"] is None for k in layer["kinds"])


def test_a_layer_with_no_default_reports_the_types_own(table, speed) -> None:
    line = PlotSpec(layers=[LINE], figure_level="subject")
    (layer,) = sp.capabilities(line, sp.layer_table(table, line))["layers"]
    assert layer["level"] == "trial" and layer["group_by"]["stored"] is False
    bar = PlotSpec(layers=[_bar(None)], figure_level="subject")
    (layer,) = sp.capabilities(bar, sp.layer_table(speed, bar))["layers"]
    assert (layer["level"], layer["averages"]) == ("session", ["trial"])
    old = PlotSpec(layers=[_band()], figure_level="subject")
    (layer,) = sp.capabilities(old, sp.layer_table(table, old))["layers"]
    assert layer["level"] == "session", "a saved Summary: the deepest key's parent"


def test_no_plot_level_no_layer_levels(table) -> None:
    spec = PlotSpec(layers=[_line("session")])
    (raw,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
    assert raw["group_by"] is None and raw["level"] is None
    assert "band" in [k["kind"] for k in raw["kinds"]], "with roles set by hand the band is still a type"


# ---- "One figure per": what is offered (L3) ---------------------------------


def test_every_figure_level_is_possible_on_a_blank_plot() -> None:
    caps = sp.capabilities(PlotSpec.empty(), None, schema_keys=LEVELS)
    assert [(e["level"], e["available"]) for e in caps["figure_levels"]] == [
        ("*", True), ("subject", True), ("session", True), ("trial", True),
    ]


def test_a_level_the_data_is_not_recorded_at_is_greyed_with_the_reason(caplog) -> None:
    rows = [{"subject": s, "Mass": 70.0 + i} for i, s in enumerate(["01", "02"])]
    mass = LongTable.from_frame(pd.DataFrame(rows), factors=["subject"], measures=["Mass"], name="Mass", schema_levels=["subject"])
    spec = PlotSpec(layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")})], figure_level="*")
    with caplog.at_level(logging.DEBUG):
        caps = sp.capabilities(spec, sp.layer_table(mass, spec), schema_keys=LEVELS)
    by_level = {e["level"]: e for e in caps["figure_levels"]}
    assert by_level["*"]["available"] and by_level["subject"]["available"]
    for key in ("session", "trial"):
        assert not by_level[key]["available"]
        assert by_level[key]["reason"] == f"Mass is recorded per subject: it has no {key} to make one figure of."
    assert "[figure_level] offered ['*', 'subject'], refused ['session', 'trial']" in caplog.text

