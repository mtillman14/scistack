"""An empty figure is a valid state (plan-plot-studio-layers-and-levels, Stage 1).

Plot Studio can be opened with no data, and every variable can be removed
from it. What is left is the figure's DESIGN: colours, aliases, y limits, the
text sizes. Those settings stay dormant and come back into force when the data
they name is added again (docs/claude/plot-studio-vs-ggplot2.md).
"""

from __future__ import annotations

import logging
from dataclasses import replace

import pytest

from scistackplot import PlotSpec, capabilities, reconcile, resolve, restore_spec
from scistackplot.model.spec import Alias, StyleOptions, YAxis


def _designed_empty() -> PlotSpec:
    """An empty figure that still carries a design."""
    return replace(
        PlotSpec.empty(),
        colors={"session": {"pre": "#2f63cc", "post": "#c2581b"}},
        aliases={"StepLength": Alias(name="Step length (m)")},
        y_axis=YAxis(minimum=0.0, maximum=2.0),
        style=StyleOptions(width=5.0, height=4.0),
    )


def test_empty_spec_is_empty():
    spec = PlotSpec.empty()
    assert spec.is_empty
    assert spec.measures == []
    assert spec.variant_variables() == []
    with pytest.raises(IndexError, match="empty"):
        spec.y_measure


def test_empty_spec_round_trips_through_dict_json_and_restore():
    spec = _designed_empty()
    assert PlotSpec.from_dict(spec.to_dict()) == spec
    assert PlotSpec.from_json(spec.to_json()) == spec
    restored = restore_spec(spec.to_dict())
    assert restored.spec == spec
    assert restored.notes == []


def test_restore_still_falls_back_when_measures_are_missing_or_unreadable():
    raw = PlotSpec.empty().to_dict()
    del raw["measures"]
    assert restore_spec(raw, fallback_measure="StepLength").spec.measures == ["StepLength"]
    raw["measures"] = [3]
    assert restore_spec(raw, fallback_measure="StepLength").spec.measures == ["StepLength"]


def test_resolve_of_an_empty_spec_draws_nothing_and_logs_it(scalar_table, caplog):
    with caplog.at_level(logging.INFO):
        assert resolve(PlotSpec.empty(), scalar_table) == []
    assert "[empty_spec] resolve" in caplog.text


def test_capabilities_of_an_empty_spec_has_the_full_key_set(scalar_table):
    full = capabilities(PlotSpec(measures=["StepLength"]), scalar_table)
    empty = capabilities(PlotSpec.empty(), scalar_table)
    assert empty["empty"] is True
    assert empty["kinds"] == [] and empty["available"] == []
    # The same shape as a real report, so the panel renders one structure.
    assert set(full) <= set(empty)


def test_reconcile_reports_nothing_for_an_empty_spec(scalar_table):
    assert reconcile(_designed_empty(), scalar_table).notes == []


def test_design_survives_removing_and_re_adding_the_data(scalar_table):
    designed = replace(_designed_empty(), measures=["StepLength"])
    removed = replace(designed, measures=[])
    assert removed.is_empty
    re_added = replace(removed, measures=["StepLength"])
    assert re_added == designed
    # The dormant settings act again once the data is back.
    figures = resolve(re_added, scalar_table)
    assert figures
