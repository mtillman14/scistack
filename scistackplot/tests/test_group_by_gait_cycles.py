"""Group by on the shape the user reported as unintuitive (2026-12-12): a 1-D
variable recorded per gait cycle, cycles inside trials, each cycle a left or a
right one (``side``), drawn as lines coloured by side.

The rule (user decisions 2026-12-12,
``.claude/plan-derived-keys-and-group-by-structure.md``):

* **Group by alone splits the marks.** A ticked key splits; a key left out is
  averaged. Colour by is paint and never splits.
* **A ticked key splits WITHIN the panel** (every mark on the same axes)
  unless it is arranged BETWEEN panels (``roles[key] = FACET``). Any number
  of keys may do either, and each set nests in the plot's key order
  (``PlotSpec.key_order``), so any order can be had.
* Figures are the plot level's ("One figure per"), not Group by's.

What the report saw before that day: only the innermost ticked key was on the
axes and each ticked key above it was a panel, so trial + side gave a panel
per trial; and a colour key outside the Group by split the marks anyway.

EMG at (trial t, cycle c) is flat at 10*t + c. Trials 1-3, cycles 1-4, odd
cycles left. Every expected number is by hand.
"""

from __future__ import annotations

import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Role, Slot

TRIALS, CYCLES = ["1", "2", "3"], ["1", "2", "3", "4"]
KEYS = ["subject", "trial", "side", "cycle"]
#: Sample standard deviation of two values 2 apart (cycles 1, 3 or 2, 4).
SD_OF_TWO_CYCLES = 2 ** 0.5


def _side(cycle: str) -> str:
    return "L" if int(cycle) % 2 else "R"


def _height(trial: str, cycle: str) -> float:
    return 10.0 * int(trial) + int(cycle)


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": "01", "trial": t, "side": _side(c), "cycle": c, "EMG": [_height(t, c)] * 5}
        for t in TRIALS for c in CYCLES
    ]
    # side is a label joined just above the key it is recorded at (cycle).
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=KEYS, measures=["EMG"], name="EMG", schema_levels=KEYS
    )


def _figure(table: LongTable, group_by: "list[str] | None", **fields):
    layer = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, colour_by="side", group_by=group_by)
    spec = PlotSpec(layers=[layer], figure_level="subject", **fields)
    (figure,) = sp.resolve(spec, sp.layer_table(table, spec))
    return figure


def _marks(figure) -> list[dict]:
    """Every mark at x = 0: its panel, series, colour, mean and spread."""
    out = []
    for panel in figure.panels:
        first = panel.frame[panel.frame["__x"] == 0]
        for _, row in first.iterrows():
            mark = {"panel": panel.title, "y": round(float(row["__y"]), 6)}
            if "__color" in first.columns:
                mark["colour"] = str(row["__color"])
            if "__series" in first.columns:
                mark["series"] = str(row["__series"])
            if "__y_low" in first.columns:
                mark["spread"] = round(float(row["__y_high"] - row["__y"]), 6)
            out.append(mark)
    return out


def _caption(figure) -> dict[str, str]:
    return {entry["key"]: entry["value"] for entry in figure.caption}


def _mean(trial: str, side: str) -> float:
    """Trial t: left cycles 1, 3 -> 10t + 2; right cycles 2, 4 -> 10t + 3."""
    return 10.0 * int(trial) + (2 if side == "L" else 3)


PANEL, AXES = Role.FACET, Role.GROUP

# --- what is averaged --------------------------------------------------------------


def test_trial_and_side_ticked_is_a_mean_per_trial_and_side_over_its_cycles(table):
    figure = _figure(table, ["subject", "trial", "side"])
    assert _caption(figure)["Average over"] == "cycle"
    means = {m["series"]: m["y"] for m in _marks(figure)}
    assert means == {f"{t} | {side}": _mean(t, side) for t in TRIALS for side in ("L", "R")}
    assert {m["spread"] for m in _marks(figure)} == {round(SD_OF_TWO_CYCLES, 6)}, "the spread is over that trial's cycles"


def test_the_reported_case_trial_ticked_and_side_not_is_a_mean_per_trial(table):
    """What the user expected and did not get: "one mean line per trial with
    spread set by all the cycles in that trial"."""
    figure = _figure(table, ["subject", "trial"])
    assert len(figure.panels) == 1
    assert _caption(figure)["Average over"] == "side, cycle"
    # Trial t: its sides' means are 10t + 2 and 10t + 3 -> 10t + 2.5.
    assert [(m["series"], m["y"]) for m in _marks(figure)] == [("1", 12.5), ("2", 22.5), ("3", 32.5)]
    assert all("colour" not in m for m in _marks(figure)), "a line mixing L and R has no side to be painted by"


def test_only_side_ticked_is_a_mean_per_side_over_trials_and_cycles(table):
    figure = _figure(table, ["subject", "side"])
    assert _caption(figure)["Average over"] == "trial, cycle"
    # Left: (12 + 22 + 32) / 3; right: (13 + 23 + 33) / 3.
    assert [(m["colour"], m["y"]) for m in _marks(figure)] == [("L", 22.0), ("R", 23.0)]
    # The mean is nested (cycles within a trial, then trials), so the spread
    # is across the three TRIAL means (12, 22, 32: sd 10), not across all six
    # cycles pooled (sd 8.94).
    assert {m["spread"] for m in _marks(figure)} == {10.0}


def test_cycle_ticked_without_trial_averages_each_cycle_over_the_trials(table):
    """A set need not follow the nesting: one line per cycle number, each the
    mean of that cycle across the three trials."""
    figure = _figure(table, ["subject", "side", "cycle"])
    assert _caption(figure)["Average over"] == "trial"
    assert sorted(m["y"] for m in _marks(figure)) == [21.0, 22.0, 23.0, 24.0]
    assert {m["spread"] for m in _marks(figure)} == {10.0}, "across trials 1, 2, 3"


def test_every_key_ticked_draws_each_record_and_averages_nothing(table):
    figure = _figure(table, KEYS)
    assert "Average over" not in _caption(figure)
    assert len(figure.panels) == 1
    assert sorted(m["y"] for m in _marks(figure)) == sorted(_height(t, c) for t in TRIALS for c in CYCLES)
    assert all("spread" not in m for m in _marks(figure))


def test_no_group_by_is_every_record_on_one_axes(table):
    """The default for a new line layer: every record, all in one panel."""
    figure = _figure(table, None)
    assert len(figure.panels) == 1
    assert sorted(m["y"] for m in _marks(figure)) == sorted(_height(t, c) for t in TRIALS for c in CYCLES)


def test_nothing_ticked_is_one_mean_and_the_colour_does_not_split_it(table):
    """Coloured by side with side NOT ticked: one line, the mean of every
    record. Before 2026-12-12 the colour key split the marks anyway."""
    figure = _figure(table, ["subject"])
    (mark,) = _marks(figure)
    assert mark["y"] == 22.5 and "colour" not in mark
    assert figure.color_factor is None


def test_the_rail_is_told_what_each_set_averages(table):
    def told(group_by):
        layer = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, colour_by="side", group_by=group_by)
        spec = PlotSpec(layers=[layer], figure_level="subject")
        (entry,) = sp.capabilities(spec, sp.layer_table(table, spec))["layers"]
        return entry["group_by"]

    both = told(["subject", "trial", "side"])
    assert (both["keys"], both["averages"], both["unpainted"]) == (["trial", "side"], ["cycle"], None)
    assert both["marks_text"] == "One line per trial, side: the mean over cycle."
    one = told(["subject", "side"])
    assert (one["keys"], one["averages"]) == (["side"], ["trial", "cycle"])
    assert [(o["key"], o["chosen"]) for o in one["offers"]] == [("side", True), ("trial", False), ("cycle", False)]
    trial = told(["subject", "trial"])
    assert (trial["keys"], trial["averages"], trial["unpainted"]) == (["trial"], ["side", "cycle"], "side")
    assert trial["marks_text"] == (
        "One line per trial: the mean over side, cycle. Colour by side paints nothing: "
        "each mark mixes its levels. Tick side to colour by it."
    )


# --- between panels and within one -------------------------------------------------
# The same six marks (a mean per trial and side) in every arrangement: only
# WHERE they are drawn changes, never their values.

SIX = sorted(_mean(t, side) for t in TRIALS for side in ("L", "R"))


def _layout(figure) -> list[tuple[str, list[str]]]:
    """``[(panel title, [series in it])]``: where each mark is drawn."""
    return [
        (panel.title, [m.get("series", "") for m in _marks(figure) if m["panel"] == panel.title])
        for panel in figure.panels
    ]


def test_ticked_keys_share_the_axes_by_default(table):
    figure = _figure(table, ["subject", "trial", "side"])
    assert "Separate panels" not in _caption(figure)
    assert _layout(figure) == [("", ["1 | L", "1 | R", "2 | L", "2 | R", "3 | L", "3 | R"])]
    assert sorted(m["y"] for m in _marks(figure)) == SIX


def test_one_key_between_panels_and_one_within(table):
    figure = _figure(table, ["subject", "trial", "side"], roles={"trial": PANEL})
    assert _caption(figure)["Separate panels"] == "trial"
    assert _layout(figure) == [(t, ["L", "R"]) for t in TRIALS]
    assert sorted(m["y"] for m in _marks(figure)) == SIX


def test_the_inner_key_between_panels_and_the_outer_within(table):
    """Not only the outer key can be a panel: a panel per side, a line per
    trial in each. The panels' marks are still painted by side."""
    figure = _figure(table, ["subject", "trial", "side"], roles={"side": PANEL})
    assert _layout(figure) == [("L", ["1", "2", "3"]), ("R", ["1", "2", "3"])]
    assert [m["y"] for m in _marks(figure) if m["panel"] == "L"] == [12.0, 22.0, 32.0]
    assert {(m["panel"], m["colour"]) for m in _marks(figure)} == {("L", "L"), ("R", "R")}


def test_two_keys_between_panels_nest_in_key_order(table):
    figure = _figure(table, ["subject", "trial", "side"], roles={"trial": PANEL, "side": PANEL})
    assert [panel.title for panel in figure.panels] == [f"{t} \u00b7 {side}" for t in TRIALS for side in ("L", "R")]
    assert sorted(m["y"] for m in _marks(figure)) == SIX
    assert all(len(marks) == 1 for _, marks in _layout(figure))


def test_two_keys_between_panels_in_the_other_order(table):
    """The plot's own key order (the Grouping order list) nests the panels:
    side outside trial."""
    figure = _figure(
        table, ["subject", "trial", "side"],
        roles={"trial": PANEL, "side": PANEL}, key_order=["subject", "side", "trial", "cycle"],
    )
    assert [panel.title for panel in figure.panels] == [f"{side} \u00b7 {t}" for side in ("L", "R") for t in TRIALS]
    assert sorted(m["y"] for m in _marks(figure)) == SIX


def test_two_keys_within_a_panel_in_the_other_order(table, caplog):
    figure = _figure(table, ["subject", "trial", "side"], key_order=["subject", "side", "trial", "cycle"])
    assert _layout(figure) == [("", ["L | 1", "R | 1", "L | 2", "R | 2", "L | 3", "R | 3"])]
    assert sorted(m["y"] for m in _marks(figure)) == SIX


def test_three_keys_two_between_panels_and_one_within(table):
    """Every record: a panel per trial and side, its two cycles as lines."""
    figure = _figure(table, KEYS, roles={"trial": PANEL, "side": PANEL})
    assert len(figure.panels) == 6
    assert _layout(figure)[:2] == [("1 \u00b7 L", ["1", "3"]), ("1 \u00b7 R", ["2", "4"])]
    assert [m["y"] for m in _marks(figure) if m["panel"] == "2 \u00b7 R"] == [22.0, 24.0]


def test_three_keys_one_between_panels_and_two_within(table):
    """A panel per cycle number (the INNERMOST key), trial and side nested on
    the axes inside it."""
    figure = _figure(table, KEYS, roles={"cycle": PANEL})
    assert [panel.title for panel in figure.panels] == CYCLES
    assert _layout(figure)[0] == ("1", ["1 | L", "2 | L", "3 | L"])
    assert [m["y"] for m in _marks(figure) if m["panel"] == "4"] == [14.0, 24.0, 34.0]


def test_three_keys_all_between_panels(table):
    figure = _figure(table, KEYS, roles={"trial": PANEL, "side": PANEL, "cycle": PANEL})
    assert len(figure.panels) == len(TRIALS) * len(CYCLES), "a panel per record"
    assert sorted(m["y"] for m in _marks(figure)) == sorted(_height(t, c) for t in TRIALS for c in CYCLES)


def test_a_key_arranged_as_a_panel_splits_whatever_the_group_by_says(table, caplog):
    """A panel key always splits the marks (user, 2026-12-13; it used to be
    "Group by alone splits", which let "One panel per" show a key ticked
    that was averaged). The Group by leaves side out; the panel brings it."""
    import logging

    with caplog.at_level(logging.DEBUG):
        figure = _figure(table, ["subject", "trial"], roles={"side": PANEL})
    assert "a panel per ['side'] splits the marks too" in caplog.text
    assert "arranged as facet but the Group by averages it" not in caplog.text
    assert [panel.title for panel in figure.panels] == ["L", "R"]
    assert len(_marks(figure)) == 2 * len(TRIALS), "a line per trial in each side's panel"


def test_the_figure_level_takes_keys_out_of_the_arrangement(table):
    """One figure per trial: trial is the figures', and what is ticked inside
    is arranged the same way."""
    layer = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, colour_by="side", group_by=["subject", "trial", "side"])
    spec = PlotSpec(layers=[layer], figure_level="trial")
    figures = sp.resolve(spec, sp.layer_table(table, spec))
    assert [str(f.figure_key["trial"]) for f in figures] == TRIALS
    for figure, trial in zip(figures, TRIALS):
        assert len(figure.panels) == 1
        assert [(m["colour"], m["y"]) for m in _marks(figure)] == [("L", _mean(trial, "L")), ("R", _mean(trial, "R"))]


@pytest.mark.parametrize("kind", [PlotKind.BAR, PlotKind.POINT])
def test_bars_split_within_the_panel_as_nested_ticks_and_between_panels(kind):
    """Marks that sit on keys: a ticked key is a nested tick level, or a
    panel when arranged so. One scalar per cycle, the same heights."""
    rows = [
        {"subject": "01", "trial": t, "side": _side(c), "cycle": c, "Peak": _height(t, c)}
        for t in TRIALS for c in CYCLES
    ]
    table = LongTable.from_frame(pd.DataFrame(rows), factors=KEYS, measures=["Peak"], name="Peak", schema_levels=KEYS)

    def figure(**fields):
        layer = Layer("Peak", kind, {"value": Slot("Peak")}, group_by=["subject", "trial", "side"], colour_by="side")
        spec = PlotSpec(layers=[layer], figure_level="subject", **fields)
        (drawn,) = sp.resolve(spec, sp.layer_table(table, spec))
        return drawn

    def ticks(panel) -> list[float]:
        """One height per tick: a bar's own, or the mean of a tick's points
        (a point layer draws the records a tick holds)."""
        return sorted(round(float(v), 6) for v in panel.frame.groupby("__x")["__y"].mean())

    within = figure()
    assert within.x_layers == ["trial", "side"] and len(within.panels) == 1
    assert ticks(within.panels[0]) == SIX
    between = figure(roles={"trial": PANEL})
    assert between.x_layers == ["side"] and [p.title for p in between.panels] == TRIALS
    assert [ticks(p) for p in between.panels] == [[_mean(t, "L"), _mean(t, "R")] for t in TRIALS]
    swapped = figure(roles={"side": PANEL})
    assert swapped.x_layers == ["trial"] and [p.title for p in swapped.panels] == ["L", "R"]
