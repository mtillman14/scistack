"""Opening a fan-out ON a location (Data view "Plot…", 2026-12-09).

The Data view opens Plot Studio at the level a variable was selected at, with
no filter, on the selected location's figure. ``figure_position`` finds that
figure; ``resolve_one(at=...)`` builds it. Plan:
.claude/plan-data-view-plot-at-level.md.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from scistackplot import WHOLE_DATASET, LongTable, PlotKind, PlotSpec, resolve_one
from scistackplot.reduce.resolve import figure_position

LEVELS = ["subject", "trial"]


def _table() -> LongTable:
    rows = [
        {"subject": s, "trial": t, "y": list(np.linspace(0, 1, 4) + s + t)}
        for s in [1.0, 2.0, 3.0]
        for t in [1.0, 2.0]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["y"], schema_levels=LEVELS
    )


def test_position_matches_integral_spellings():
    keys = [{"subject": 1.0}, {"subject": 2.0}, {"subject": 3.0}]
    assert figure_position(keys, {"subject": "3"}) == 2
    assert figure_position(keys, {"subject": "2.0"}) == 1


def test_position_ignores_steps_deeper_than_the_fan_out():
    keys = [{"subject": "01"}, {"subject": "02"}]
    assert figure_position(keys, {"subject": "02", "trial": "4"}) == 1


def test_zero_padded_text_is_its_own_value():
    keys = [{"subject": "1"}, {"subject": "01"}]
    assert figure_position(keys, {"subject": "01"}) == 1


def test_no_match_and_no_shared_key_are_none():
    assert figure_position([{"subject": "01"}], {"subject": "09"}) is None
    # One figure of the whole dataset: nothing to seek.
    assert figure_position([{}], {"subject": "01"}) is None


def test_resolve_one_opens_on_the_location(caplog):
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level="subject")
    with caplog.at_level(logging.INFO):
        figure, labels, index = resolve_one(spec, _table(), 0, at={"subject": "2"})
    assert len(labels) == 3
    assert index == 1
    assert figure.figure_key["subject"] in (2, 2.0, "2")
    assert "[figure_at]" in caplog.text


def test_resolve_one_at_trial_level_finds_the_trial():
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level="trial")
    _, labels, index = resolve_one(spec, _table(), 0, at={"subject": "3", "trial": "2"})
    assert len(labels) == 6
    assert index == 5


def test_unmatched_location_keeps_the_index_and_warns(caplog):
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level="subject")
    with caplog.at_level(logging.WARNING):
        _, _, index = resolve_one(spec, _table(), 1, at={"subject": "9"})
    assert index == 1
    assert "no figure matches" in caplog.text


def test_whole_dataset_ignores_the_location():
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level=WHOLE_DATASET)
    _, labels, index = resolve_one(spec, _table(), 0, at={"subject": "2"})
    assert len(labels) == 1 and index == 0
