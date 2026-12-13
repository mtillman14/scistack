"""``Layer.group_by``: a set of keys instead of a level
(plan-layer-group-by-and-colour-by, stage 4d-2).

Two things are held here:

* **nothing moves**: every level a layer can have today, written as the set
  it means, resolves to the same figures, for the plot types whose marks run
  along a number line and for the ones whose marks sit on keys;
* **a set says more than a level**: "group by trial, averaged over session"
  needs no change to the figure's own key order.
"""

from __future__ import annotations

import itertools
import json
import logging
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model import partition
from scistackplot.model.spec import WHOLE_DATASET

KEYS = ["subject", "session", "trial"]
SUBJECTS, SESSIONS, TRIALS = ["01", "02"], ["pre", "post"], ["1", "2", "3"]


def _value(s: str, e: str, t: str) -> float:
    """10*subject + session + 0.1*trial: every mean is worked out by hand."""
    return 10.0 * SUBJECTS.index(s) + SESSIONS.index(e) + 0.1 * TRIALS.index(t)


@pytest.fixture
def table() -> LongTable:
    rows = [
        {"subject": s, "session": e, "trial": t, "Step": _value(s, e, t), "Knee": list(np.linspace(0, 1, 5) + _value(s, e, t))}
        for s, e, t in itertools.product(SUBJECTS, SESSIONS, TRIALS)
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=KEYS, measures=["Step", "Knee"], name="Step", schema_levels=KEYS,
    )


def _layer(kind: PlotKind, **settings) -> Layer:
    variable = "Knee" if kind is PlotKind.LINE else "Step"
    return Layer(variable, kind, {"value": Slot(variable)}, **settings)


def _resolved(table: LongTable, spec: PlotSpec) -> str:
    figures = sp.resolve(spec, sp.layer_table(table, spec))
    out = []
    for figure in figures:
        plain = figure.to_dict()
        # The spec echo names the stored form (level or set): not the figure.
        plain.pop("spec", None)
        out.append(plain)
    return json.dumps(out, sort_keys=True, default=str)


def _the_set(level: str, figure_level: str) -> list[str]:
    """The Group by a level means under ``figure_level``: the figure's keys
    and every key inside it down to the level (``partition.group_keys``)."""
    depths = {key: index + 1 for index, key in enumerate(KEYS)}
    cut = 0 if figure_level == WHOLE_DATASET else depths[figure_level]
    figure_keys = [key for key in KEYS if depths[key] <= cut]
    return [*figure_keys, *partition.group_keys(level, KEYS, depths, cut)]


@pytest.mark.parametrize("kind", [PlotKind.LINE, PlotKind.BAR, PlotKind.POINT, PlotKind.BOX])
@pytest.mark.parametrize(
    "figure_level, level",
    [
        (WHOLE_DATASET, "subject"), (WHOLE_DATASET, "session"), (WHOLE_DATASET, "trial"),
        ("subject", "session"), ("subject", "trial"),
        ("session", "trial"),
    ],
)
def test_a_level_written_as_its_set_draws_the_same_figures(table, kind, figure_level, level):
    by_level = PlotSpec(layers=[_layer(kind, level=level)], figure_level=figure_level)
    by_set = PlotSpec(layers=[_layer(kind, group_by=_the_set(level, figure_level))], figure_level=figure_level)
    try:
        expected = _resolved(table, by_level)
    except ValueError as exc:
        # A combination the plot type refuses (a box of one record): refused
        # the same way either way.
        with pytest.raises(ValueError) as again:
            _resolved(table, by_set)
        assert str(again.value) == str(exc)
        return
    assert _resolved(table, by_set) == expected


def test_one_mark_per_figure_is_the_empty_set(table):
    by_level = PlotSpec(layers=[_layer(PlotKind.BAR, level=WHOLE_DATASET)], figure_level=WHOLE_DATASET)
    by_set = PlotSpec(layers=[_layer(PlotKind.BAR, group_by=[])], figure_level=WHOLE_DATASET)
    assert _resolved(table, by_set) == _resolved(table, by_level)


def test_a_set_wins_over_an_older_level_and_summary(table):
    said = PlotSpec(layers=[_layer(PlotKind.LINE, group_by=["subject", "session", "trial"])], figure_level="subject")
    both = PlotSpec(
        layers=[_layer(PlotKind.LINE, group_by=["subject", "session", "trial"], level="session", summary=True)],
        figure_level="subject",
    )
    assert _resolved(table, both) == _resolved(table, said)


# --- A set that is not a level ------------------------------------------------


def _bars(figure) -> dict:
    frame = pd.concat(panel.frame for panel in figure.panels)
    return {str(x): round(float(y), 6) for x, y in zip(frame["__x"], frame["__y"])}


def test_bars_per_session_averaged_over_subjects_without_reordering_the_figure(table, caplog):
    """Session is nested under subject, so no LEVEL says "one bar per
    session over every subject": it took moving session above subject in
    the figure's key order. The set says it directly."""
    spec = PlotSpec(layers=[_layer(PlotKind.BAR, group_by=["session"])], figure_level=WHOLE_DATASET)
    with caplog.at_level(logging.INFO):
        (figure,) = sp.resolve(spec, sp.layer_table(table, spec))
    expected = {
        e: round(float(np.mean([_value(s, e, t) for s in SUBJECTS for t in TRIALS])), 6) for e in SESSIONS
    }
    assert _bars(figure) == expected
    assert "group by ['session'] re-nests ['subject', 'session', 'trial'] -> ['session', 'subject', 'trial']" in caplog.text
    # The same marks as the old way: the key order moved by hand, then a level.
    old = PlotSpec(
        layers=[_layer(PlotKind.BAR, level="session")], figure_level=WHOLE_DATASET, key_order=["session", "subject", "trial"],
    )
    (old_figure,) = sp.resolve(old, sp.layer_table(table, old))
    assert _bars(old_figure) == expected


def test_lines_per_trial_averaged_over_sessions_inside_each_subjects_figure(table):
    spec = PlotSpec(layers=[_layer(PlotKind.LINE, group_by=["subject", "trial"])], figure_level="subject")
    figures = sp.resolve(spec, sp.layer_table(table, spec))
    assert len(figures) == len(SUBJECTS)
    for figure in figures:
        subject = str(figure.figure_key["subject"])
        frame = pd.concat(panel.frame for panel in figure.panels)
        first = frame[frame["__x"] == frame["__x"].min()]
        means = sorted(round(float(v), 6) for v in first["__y"])
        assert means == sorted(
            round(float(np.mean([_value(subject, e, t) for e in SESSIONS])), 6) for t in TRIALS
        ), "one mean line per trial, over that trial's two sessions"


def test_the_figure_keys_stay_outermost_when_the_set_leaves_them_out(table):
    """The first layer sets the figures, so the figure's keys always split
    it: naming only what is inside the figure means the same."""
    with_figure = PlotSpec(layers=[_layer(PlotKind.LINE, group_by=["subject", "trial"])], figure_level="subject")
    without = PlotSpec(layers=[_layer(PlotKind.LINE, group_by=["trial"])], figure_level="subject")
    assert _resolved(table, without) == _resolved(table, with_figure)


def test_two_plots_differing_only_in_group_by_do_not_share_a_table(table):
    """The stacked table is cached per plot; a Group by re-nests it."""
    source = sp.DataFrameSource(table)
    per_trial = PlotSpec(layers=[_layer(PlotKind.BAR, group_by=["subject", "session", "trial"])], figure_level=WHOLE_DATASET)
    per_session = replace(per_trial, layers=[_layer(PlotKind.BAR, group_by=["session"])])
    assert source.layer_table(per_trial).schema_levels == KEYS
    assert source.layer_table(per_session).schema_levels == ["session", "subject", "trial"]


def test_group_by_survives_the_wire():
    for group_by in (["subject", "trial"], [], None):
        layer = _layer(PlotKind.LINE, group_by=group_by)
        assert Layer.from_dict(layer.to_dict()).group_by == group_by
    assert "group_by" not in _layer(PlotKind.LINE).to_dict()
    assert _layer(PlotKind.LINE, group_by=[]).to_dict()["group_by"] == []


# --- Layers with different sets in one figure ---------------------------------


def _two(first: dict, second: dict, figure_level: str) -> PlotSpec:
    return PlotSpec(
        layers=[
            Layer("Each", PlotKind.LINE, {"value": Slot("Knee")}, **first),
            Layer("Mean", PlotKind.LINE, {"value": Slot("Knee")}, **second),
        ],
        figure_level=figure_level,
    )


def test_two_line_layers_with_different_sets_share_a_figure(table):
    """Every trial's line, and one mean line per session over them."""
    by_set = _two({"group_by": ["subject", "session", "trial"]}, {"group_by": ["subject", "session"]}, "subject")
    by_level = _two({"level": "trial"}, {"level": "session"}, "subject")
    assert _resolved(table, by_set) == _resolved(table, by_level)


def test_a_layer_may_be_coarser_than_the_figure(table):
    """The restated rule: a layer's marks are split by its own Group by
    only, so a per-subject mean is drawn in every session's figure of that
    subject (decision D6, kept)."""
    by_set = _two({"group_by": KEYS}, {"group_by": ["subject"]}, "session")
    by_level = _two({"level": "trial"}, {"level": "subject"}, "session")
    assert _resolved(table, by_set) == _resolved(table, by_level)
    assert len(sp.resolve(by_set, sp.layer_table(table, by_set))) == len(SUBJECTS) * len(SESSIONS)


# --- What the rail is told (4d-4) ---------------------------------------------


def _told(table: LongTable, spec: PlotSpec) -> list[dict]:
    return [layer["group_by"] for layer in sp.capabilities(spec, sp.layer_table(table, spec))["layers"]]


def test_capabilities_state_a_level_as_its_set(table):
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.LINE, level="session")], figure_level="subject"))
    assert told["keys"] == ["session"] and told["averages"] == ["trial"]
    assert told["stored"] is False and told["every_record"] is False
    assert told["figure_keys"] == ["subject"], "the first layer sets the figures: not offered"
    assert [(o["key"], o["chosen"], o["available"]) for o in told["offers"]] == [
        ("session", True, True), ("trial", False, True),
    ]
    assert told["marks_text"] == "One line per session: the mean over trial."


def test_capabilities_with_no_level_say_every_record(table):
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.LINE)], figure_level="subject"))
    assert told["keys"] == ["session", "trial"] and told["every_record"] is True
    assert told["marks_text"] == "One line per record: nothing is averaged."


def test_capabilities_report_a_stored_set_in_its_own_nesting(table):
    """Group by trial over sessions: the layer's table is nested trial
    first, and the offers follow that order."""
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.LINE, group_by=["trial"])], figure_level="subject"))
    assert told["stored"] is True
    assert told["keys"] == ["trial"] and told["averages"] == ["session"]
    assert [o["key"] for o in told["offers"]] == ["trial", "session"]
    assert told["marks_text"] == "One line per trial: the mean over session."


def test_one_mark_per_figure_is_reported_as_no_keys(table):
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.BAR, group_by=[])], figure_level=WHOLE_DATASET))
    assert told["keys"] == [] and told["averages"] == KEYS
    assert told["marks_text"] == "One bar per figure: the mean over subject, session, trial."


def test_a_layer_drawn_over_another_is_offered_the_figure_keys_too(table):
    lead, over = _told(table, _two({"group_by": KEYS}, {"group_by": ["subject"]}, "session"))
    assert lead["figure_keys"] == ["subject", "session"] and [o["key"] for o in lead["offers"]] == ["trial"]
    assert over["figure_keys"] == [] and [o["key"] for o in over["offers"]] == KEYS
    assert over["keys"] == ["subject"] and over["averages"] == ["session", "trial"]


def test_a_distribution_cannot_be_grouped_by_every_key(table):
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.BOX, group_by=["subject"])], figure_level=WHOLE_DATASET))
    by_key = {o["key"]: o for o in told["offers"]}
    assert by_key["session"]["available"] is True, "subject + session still leaves trials in each box"
    (told,) = _told(
        table, PlotSpec(layers=[_layer(PlotKind.BOX, group_by=["subject", "session"])], figure_level=WHOLE_DATASET)
    )
    by_key = {o["key"]: o for o in told["offers"]}
    assert by_key["trial"]["available"] is False and "one record" in by_key["trial"]["reason"]
    assert by_key["session"]["available"] is True, "taking a key away is always allowed"


def test_no_group_by_is_told_without_a_plot_level(table):
    (told,) = _told(table, PlotSpec(layers=[_layer(PlotKind.LINE)]))
    assert told is None


def test_two_bar_layers_with_different_sets_share_one_axis(table):
    """Each layer is averaged by its own set and both are drawn: no refusal
    is needed for a categorical x shared by different sets (plan 4d-3)."""
    spec = PlotSpec(
        layers=[
            Layer("A", PlotKind.BAR, {"value": Slot("Step")}, group_by=["session"]),
            Layer("B", PlotKind.BAR, {"value": Slot("Step")}, group_by=["subject"]),
        ],
        figure_level=WHOLE_DATASET,
    )
    stacked = sp.layer_table(table, spec)
    (figure,) = sp.resolve(spec, stacked)
    assert not stacked.layer_notes
    drawn = sorted(round(float(v), 6) for v in pd.concat(p.frame for p in figure.panels)["__y"])
    per_session = [np.mean([_value(s, e, t) for s in SUBJECTS for t in TRIALS]) for e in SESSIONS]
    per_subject = [np.mean([_value(s, e, t) for e in SESSIONS for t in TRIALS]) for s in SUBJECTS]
    assert drawn == sorted(round(float(v), 6) for v in [*per_session, *per_subject])


# --- Followers (4d-6): exported code and presets ------------------------------


def test_exported_code_averages_by_the_set(table):
    """The exported function is the one a level in a re-ordered figure gets:
    the same groupby, the same x."""
    by_set = PlotSpec(layers=[_layer(PlotKind.BAR, group_by=["session"])], figure_level=WHOLE_DATASET)
    by_level = PlotSpec(
        layers=[_layer(PlotKind.BAR, level="session")], figure_level=WHOLE_DATASET,
        key_order=["session", "subject", "trial"],
    )
    def code(spec: PlotSpec) -> list[str]:
        source = sp.generate_plot_function(spec, sp.layer_table(table, spec))
        # Without the line that echoes the spec itself (it names the stored form).
        return [line for line in source.splitlines() if '"layers"' not in line]

    assert code(by_set) == code(by_level)
    assert any("groupby" in line and "session" in line for line in code(by_set))


def test_a_preset_does_not_carry_a_group_by(table):
    """Group by names keys of the plot's own data, like the level it
    replaces: a preset applied to another variable leaves it behind."""
    from scistackplot.model import presets

    assert presets.FIELD_CLASSES["layers[].group_by"] == presets.FIELD_CLASSES["layers[].level"]
