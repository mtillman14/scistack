"""The mark rule, stated once (layers plan, Stage 4).

``capability.mark_plan`` says how each layer draws under a plot level, as a
line the GUI shows verbatim: a vector draws one line per record (one band in
Summary), a scalar draws its categorical kind averaged over its leftovers.
Without a plot level there is no plan (today's figure, untouched).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from scistackplot import WHOLE_DATASET, LongTable, PlotKind, PlotSpec, Role, capabilities
from scistackplot.model.capability import mark_plan

LEVELS = ["subject", "condition", "trial"]


def _table(value) -> LongTable:
    rows = [
        {"subject": s, "condition": c, "trial": t, "y": value()}
        for s in ["01", "02"]
        for c in ["pre", "post"]
        for t in ["1", "2", "3"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=LEVELS, measures=["y"], name="y", schema_levels=LEVELS
    )


@pytest.fixture
def vector() -> LongTable:
    return _table(lambda: list(np.linspace(0, 1, 5)))


@pytest.fixture
def scalar() -> LongTable:
    return _table(lambda: 1.0)


def test_no_level_no_plan(vector):
    assert mark_plan(PlotSpec.of("y", PlotKind.LINE), vector) == []
    assert capabilities(PlotSpec.of("y", PlotKind.LINE), vector)["marks"] == []


def test_individual_vector_draws_one_line_per_trial(vector):
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level="subject", color="condition", shade="gradient")
    (plan,) = mark_plan(spec, vector)
    assert plan.kind == "line" and plan.shade == "trial" and plan.color == "condition"
    assert plan.text == "one line per trial; coloured by condition; shaded by trial"


def test_summary_vector_is_a_band_over_the_deepest_key(vector):
    spec = PlotSpec.of("y", PlotKind.BAND, figure_level="subject", color="condition", summary=True)
    (plan,) = mark_plan(spec, vector)
    assert plan.summary and plan.shade is None and plan.averaged == ("trial",)
    assert plan.text.startswith("mean ± sd over trial")


def test_overflow_keys_are_named_as_panels(vector):
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level=WHOLE_DATASET, color="condition")
    (plan,) = mark_plan(spec, vector)
    # Every key inside the figure shares the axes unless made a panel.
    assert plan.panels == ()
    assert "panels" not in plan.text


def test_a_key_made_a_panel_is_named_as_one(vector):
    spec = PlotSpec.of(
        "y", PlotKind.LINE, figure_level=WHOLE_DATASET, color="condition", roles={"subject": Role.FACET}
    )
    (plan,) = mark_plan(spec, vector)
    assert plan.panels == ("subject",)
    assert "panels by subject" in plan.text


def test_categorical_scalar_averages_its_leftovers(scalar):
    spec = PlotSpec.of("y", PlotKind.BAR, figure_level=WHOLE_DATASET, roles={"condition": Role.GROUP})
    (plan,) = mark_plan(spec, scalar)
    assert plan.text == "bar, averaged over subject, trial"


def test_capabilities_carry_the_plan(vector):
    spec = PlotSpec.of("y", PlotKind.LINE, figure_level="subject", color="condition")
    marks = capabilities(spec, vector)["marks"]
    assert [m["text"] for m in marks] == ["one line per trial; coloured by condition"]


def test_a_dict_s_fields_are_named_as_panels():
    rows = [
        {"subject": s, "condition": c, "trial": t, "ColName": f, "y": list(np.linspace(0, 1, 5))}
        for s in ["01", "02"]
        for c in ["pre", "post"]
        for t in ["1", "2", "3"]
        for f in ["hip", "knee"]
    ]
    table = LongTable.from_frame(
        pd.DataFrame(rows), factors=[*LEVELS, "ColName"], measures=["y"], name="y",
        field_factors=["ColName"], schema_levels=LEVELS,
    )
    (plan,) = mark_plan(PlotSpec.of("y", PlotKind.LINE, figure_level="subject"), table)
    assert plan.panels == ("ColName",)
    assert plan.text == "one line per trial; panels by ColName"
