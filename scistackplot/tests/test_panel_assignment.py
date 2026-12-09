"""Which panel each layer draws in (layers plan, Stage 5; decision 9).

Under a plot level every variable row is a layer. ``VariantSet.panel`` None is
its own panel; another row's name shares that row's panel. A row that cannot
share (declared units differ) is refused there, kept in its own panel, and the
reason rides in ``capabilities()["panels"]["conflicts"]``. An undeclared unit
is "unknown" and allowed. Without a plot level nothing changes.
"""

from __future__ import annotations

import logging
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from scistackplot import LongTable, PlotKind, PlotSpec, Role, VariantSet, capabilities, resolve
from scistackplot.model.roles import complete_assignment
from scistackplot.reduce.panel_assignment import PANEL_FACTOR
from scistackplot.reduce.variants import VARIABLE_COLUMN, VARIANT_FACTOR, apply_variant_sets

LEVELS = ["subject", "condition", "trial"]


@pytest.fixture
def table() -> LongTable:
    rows = [
        {
            "subject": s, "condition": c, "trial": t, VARIABLE_COLUMN: v,
            "Knee": list(np.linspace(0, 1, 5) + (10 if v == "Hip" else 0)),
        }
        for v in ["Knee", "Hip", "Force"]
        for s in ["01", "02"]
        for c in ["pre", "post"]
        for t in ["1", "2"]
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=[*LEVELS, VARIABLE_COLUMN], measures=["Knee"],
        name="Knee", schema_levels=LEVELS,
    )


def _with_units(table, units):
    return replace(table, units_source=lambda: dict(units))


def _spec(*rows, level="subject") -> PlotSpec:
    return PlotSpec(
        measures=["Knee"], kind=PlotKind.LINE, figure_level=level,
        variant_sets=list(rows),
    )


KNEE = VariantSet(name="Knee", variable="Knee")
HIP = VariantSet(name="Hip", variable="Hip")
FORCE = VariantSet(name="Force", variable="Force")


def _panels(spec, table):
    derived = apply_variant_sets(spec, table)
    frame = derived.frame
    return dict(zip(frame[VARIANT_FACTOR], frame[PANEL_FACTOR]))


def test_every_layer_has_its_own_panel_by_default(table):
    spec = _spec(KNEE, HIP)
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Hip"}
    roles = complete_assignment(spec, apply_variant_sets(spec, table)).roles
    assert roles[PANEL_FACTOR] is Role.FACET
    assert roles[VARIANT_FACTOR] is Role.GROUP


def test_a_row_shares_the_panel_it_names(table):
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert _panels(spec, table) == {"Knee": "Knee", "Hip": "Knee"}
    (figure, *_) = resolve(spec, table)
    assert {p.key[PANEL_FACTOR] for p in figure.panels} == {"Knee"}
    assert set(figure.panels[0].frame["__color"]) == {"Knee", "Hip"}, (
        "both rows in one panel, told apart by colour (Variant by default)"
    )


def test_sharing_follows_a_chain_to_its_final_panel(table):
    spec = _spec(KNEE, replace(HIP, panel="Knee"), replace(FORCE, panel="Hip"))
    assert set(_panels(spec, table).values()) == {"Knee"}


def test_different_declared_units_are_refused_and_kept_apart(table, caplog):
    table = _with_units(table, {"Knee": "deg", "Force": "N"})
    spec = _spec(KNEE, replace(FORCE, panel="Knee"))
    with caplog.at_level(logging.WARNING):
        assert _panels(spec, table) == {"Knee": "Knee", "Force": "Force"}
    assert "[panel_conflict] row 'Force'" in caplog.text
    report = capabilities(spec, table)["panels"]
    assert "N and Knee in deg" in report["conflicts"]["Force"]
    assert report["labels"] == {"Knee": "Knee", "Force": "Force"}


def test_matching_units_share(table):
    table = _with_units(table, {"Knee": "deg", "Hip": "deg"})
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert capabilities(spec, table)["panels"]["conflicts"] == {}


def test_an_unknown_unit_is_allowed(table):
    table = _with_units(table, {"Knee": "deg"})
    spec = _spec(KNEE, replace(HIP, panel="Knee"))
    assert _panels(spec, table)["Hip"] == "Knee"


def test_a_panel_naming_no_row_is_refused(table):
    spec = _spec(KNEE, replace(HIP, panel="Ankle"))
    assert "no row called 'Ankle'" in capabilities(spec, table)["panels"]["conflicts"]["Hip"]


def test_without_a_plot_level_there_is_no_panel_factor(table):
    spec = replace(_spec(KNEE, replace(HIP, panel="Knee")), figure_level=None)
    assert not apply_variant_sets(spec, table).has_factor(PANEL_FACTOR)


def test_a_scalar_cannot_be_marks_on_a_vector_panel(table):
    from scistackplot.reduce.panel_assignment import panel_conflicts

    spec = _spec(KNEE, VariantSet(name="Peak", variable="Peak", panel="Knee"))
    conflicts = panel_conflicts(
        spec, table, ["Knee", "Peak"], spec.variant_sets, shapes={"Knee": "1d", "Peak": "scalar"}
    )
    assert "axis lines" in conflicts["Peak"]


def test_round_trip_keeps_the_panel():
    row = replace(HIP, panel="Knee")
    assert VariantSet.from_dict(row.to_dict()) == row
    assert "panel" not in HIP.to_dict()
