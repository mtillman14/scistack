"""The plot level writes roles (layers plan, Stage 3).

"One figure per subject" makes every key at or above ``subject`` ITERATE and
sorts the keys below it INSIDE the figure: for numeric plots the colour key is
a coloured layer, the deepest key is drawn one mark each (or averaged in
Summary) and every other key is a panel (decision 5); for categorical plots the
x key stays on x and every leftover key is averaged over (decision 11).
Explicit roles always win. Cases follow docs/claude/plot-studio-vs-ggplot2.md.
"""

from __future__ import annotations

import logging
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from scistackplot import (
    WHOLE_DATASET,
    LongTable,
    PlotKind,
    PlotSpec,
    Role,
    resolve,
)
from scistackplot.model.roles import complete_assignment, sample_key

SUBJECTS = ["01", "02", "03"]
CONDITIONS = ["pre", "post"]
TRIALS = ["1", "2", "3"]
LEVELS = ["subject", "condition", "trial"]


def _rows(value):
    return [
        {"subject": s, "condition": c, "trial": t, "y": value(i, j, k)}
        for i, s in enumerate(SUBJECTS)
        for j, c in enumerate(CONDITIONS)
        for k, t in enumerate(TRIALS)
    ]


@pytest.fixture
def scalar() -> LongTable:
    frame = pd.DataFrame(_rows(lambda i, j, k: 1.0 + 0.1 * i + 0.05 * j + 0.01 * k))
    return LongTable.from_frame(frame, factors=LEVELS, measures=["y"], schema_levels=LEVELS)


@pytest.fixture
def vector() -> LongTable:
    frame = pd.DataFrame(
        _rows(lambda i, j, k: np.sin(np.linspace(0, 3, 20)) + 0.1 * i + 0.05 * j + 0.01 * k)
    )
    return LongTable.from_frame(frame, factors=LEVELS, measures=["y"], schema_levels=LEVELS)


def _roles(spec, table):
    return complete_assignment(spec, table).roles


def _numeric(**kw) -> PlotSpec:
    return PlotSpec.of("y", PlotKind.LINE, **kw)


def test_no_level_leaves_todays_behaviour(vector):
    spec = _numeric()
    assert spec.figure_level is None
    assert _roles(spec, vector) == {k: Role.ITERATE for k in LEVELS}


def test_numeric_one_figure_per_subject_colour_by_condition(vector, caplog):
    spec = _numeric(figure_level="subject", color="condition")
    with caplog.at_level(logging.DEBUG):
        assignment = complete_assignment(spec, vector)
    assert assignment.roles == {
        "subject": Role.ITERATE,
        "condition": Role.GROUP,
        "trial": Role.GROUP,
    }
    assert assignment.color == "condition"
    assert "[figure_level] level=subject mode=numeric" in caplog.text
    assert "shade=['trial']" in caplog.text


def test_numeric_summary_averages_the_deepest_key_and_keeps_the_colour(vector):
    spec = _numeric(figure_level="subject", color="condition", summary=True)
    assignment = complete_assignment(spec, vector)
    assert assignment.roles["trial"] is Role.COLLAPSE
    assert assignment.roles["condition"] is Role.GROUP
    assert assignment.color == "condition"


def test_numeric_keys_inside_the_figure_share_the_axes(vector):
    # Group by splits WITHIN the panel unless a key is made a panel
    # (2026-12-12; before, every key above the innermost was a panel).
    roles = _roles(_numeric(figure_level="subject"), vector)
    assert roles == {"subject": Role.ITERATE, "condition": Role.GROUP, "trial": Role.GROUP}


def test_numeric_a_key_is_a_panel_when_the_spec_says_so(vector):
    roles = _roles(_numeric(figure_level="subject", roles={"condition": Role.FACET}), vector)
    assert roles == {"subject": Role.ITERATE, "condition": Role.FACET, "trial": Role.GROUP}


def test_numeric_whole_dataset_puts_every_key_on_the_axes(vector):
    roles = _roles(_numeric(figure_level=WHOLE_DATASET, color="condition"), vector)
    assert roles == {"subject": Role.GROUP, "condition": Role.GROUP, "trial": Role.GROUP}


def test_numeric_colour_on_the_deepest_key_has_no_shade(vector):
    roles = _roles(_numeric(figure_level="subject", color="trial"), vector)
    assert roles == {"subject": Role.ITERATE, "condition": Role.GROUP, "trial": Role.GROUP}


def test_categorical_defaults_the_outermost_inside_key_to_x_and_averages_the_rest(scalar):
    spec = PlotSpec.of("y", PlotKind.BAR, figure_level=WHOLE_DATASET)
    roles = _roles(spec, scalar)
    assert roles == {"subject": Role.GROUP, "condition": Role.COLLAPSE, "trial": Role.COLLAPSE}


def test_categorical_x_chosen_by_the_user_and_leftovers_averaged(scalar):
    spec = PlotSpec.of("y", PlotKind.BAR, figure_level=WHOLE_DATASET, roles={"condition": Role.GROUP})
    roles = _roles(spec, scalar)
    assert roles == {"subject": Role.COLLAPSE, "condition": Role.GROUP, "trial": Role.COLLAPSE}
    # Trials average within each subject; the subject means are the sample.
    assert sample_key(roles, scalar) == "subject"


def test_categorical_per_subject_figure(scalar):
    spec = PlotSpec.of("y", PlotKind.BAR, figure_level="subject", roles={"condition": Role.GROUP})
    roles = _roles(spec, scalar)
    assert roles == {"subject": Role.ITERATE, "condition": Role.GROUP, "trial": Role.COLLAPSE}


def test_an_explicit_role_wins_over_the_derived_one(vector):
    spec = _numeric(figure_level="subject", color="condition", roles={"trial": Role.FACET})
    assert _roles(spec, vector)["trial"] is Role.FACET


def test_a_level_the_table_does_not_have_iterates_everything(scalar):
    frame = scalar.frame[scalar.frame["trial"] == "1"].drop(columns="trial")
    shallow = LongTable.from_frame(
        frame, factors=["subject", "condition"], measures=["y"], schema_levels=LEVELS
    )
    spec = PlotSpec.of("y", PlotKind.POINT, figure_level="trial")
    assert _roles(spec, shallow) == {"subject": Role.ITERATE, "condition": Role.ITERATE}


def test_one_figure_per_subject_resolves_one_figure_per_subject(vector):
    spec = _numeric(figure_level="subject", color="condition")
    figures = resolve(spec, vector)
    assert len(figures) == len(SUBJECTS)


def test_round_trip_writes_the_level_and_summary_only_when_set():
    plain = PlotSpec.of("y")
    assert "figure_level" not in plain.to_dict()
    assert "summary" not in plain.to_dict()["layers"][0]
    assert "shade" not in plain.to_dict()["layers"][0]
    spec = PlotSpec.of("y", figure_level="subject", summary=True, shade="gradient")
    raw = spec.to_dict()
    assert raw["figure_level"] == "subject"
    # Summary and shade are the layer's own (plan-plot-per-layer-reduction).
    assert raw["layers"][0]["summary"] is True and raw["layers"][0]["shade"] == "gradient"
    assert "summary" not in raw and "shade" not in raw
    assert PlotSpec.from_dict(raw) == spec


def test_a_plot_level_summary_or_shade_is_refused_not_migrated():
    """D2 (user, 2026-12-10): a spec saved with the plot-level fields is
    re-created, like the pre-layers shape."""
    from scistackplot.model.spec import LegacySpecError

    for key, value in (("summary", True), ("shade", "gradient")):
        raw = {**PlotSpec.of("y").to_dict(), key: value}
        with pytest.raises(LegacySpecError, match=key):
            PlotSpec.from_dict(raw)


# --- a dict variable's fields under a level (Data view "Plot…", 2026-12-09) --
#
# Setting a level clears the spec's roles (layers.ts setFigureLevel), and the
# completion default for a factor nobody named is ITERATE: a dict of vectors
# at "one figure per subject" became one figure per subject AND dict key.
# Under a level the fields are panels, as `default_assignment` places them.

FIELDS = ["hip", "knee"]


@pytest.fixture
def dict_of_vectors() -> LongTable:
    rows = [
        {**row, "ColName": name}
        for row in _rows(lambda i, j, k: np.linspace(0, 1, 5) + i + j + k)
        for name in FIELDS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=[*LEVELS, "ColName"],
        measures=["y"],
        field_factors=["ColName"],
        schema_levels=LEVELS,
    )


@pytest.fixture
def dict_of_scalars() -> LongTable:
    rows = [
        {**row, "ColName": name}
        for row in _rows(lambda i, j, k: 1.0 + i + j + k)
        for name in FIELDS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows),
        factors=[*LEVELS, "ColName"],
        measures=["y"],
        field_factors=["ColName"],
        schema_levels=LEVELS,
    )


def test_dict_fields_are_panels_under_a_subject_level(dict_of_vectors, caplog):
    with caplog.at_level(logging.DEBUG):
        roles = _roles(_numeric(figure_level="subject"), dict_of_vectors)
    assert roles == {
        "subject": Role.ITERATE,
        "condition": Role.GROUP,
        "trial": Role.GROUP,
        "ColName": Role.FACET,
    }
    assert "fields=['ColName'] -> panels" in caplog.text


def test_dict_at_its_own_level_is_one_figure_per_trial_one_panel_per_key(dict_of_vectors):
    spec = _numeric(figure_level="trial")
    figures = resolve(spec, dict_of_vectors)
    assert len(figures) == len(SUBJECTS) * len(CONDITIONS) * len(TRIALS)
    assert len(figures[0].panels) == len(FIELDS)


def test_dict_of_scalars_categorical_keeps_one_panel_per_key(dict_of_scalars):
    spec = PlotSpec.of("y", PlotKind.BAR, figure_level="subject")
    roles = _roles(spec, dict_of_scalars)
    assert roles["ColName"] is Role.FACET
    assert roles["subject"] is Role.ITERATE


def test_an_explicit_field_role_wins(dict_of_vectors):
    spec = _numeric(figure_level="subject", roles={"ColName": Role.ITERATE})
    assert _roles(spec, dict_of_vectors)["ColName"] is Role.ITERATE
