"""Keys read from column names, on a real scidb table
(plan-layer-group-by-and-colour-by, 4f). ``Gait`` is saved per trial as a
table with the columns StepLength and StepWidth (and a text column Side).
A key ``Measure`` read from those two names makes one FIGURE per column,
with no change to the dataset's schema.
"""

from __future__ import annotations

import logging
from statistics import mean

from conftest import SESSIONS, SUBJECTS, TRIALS
from scistackplot import DerivedKey, Layer, PlotKind, PlotSpec, Slot, capabilities, resolve

from scistackplotdb import ScidbSource

KEYS = ["subject", "session", "trial"]
DERIVED_KEYS = {"Measure": DerivedKey(None, {"StepLength": "length", "StepWidth": "width"})}


def _spec(**layer) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("Gait", PlotKind.BAR, {"value": Slot("Gait")}, **layer)],
        derived_keys=DERIVED_KEYS,
        figure_level="Measure",
        key_order=["Measure", *KEYS],
    )


def _stored(source: ScidbSource) -> dict[tuple[str, str, str, str], float]:
    frame = source.get_table(["Gait"]).frame
    column = next(c for c in frame.columns if set(frame[c].astype(str)) >= {"StepLength", "StepWidth"})
    return {
        (str(r[column]), r["subject"], r["session"], r["trial"]): float(r["Gait"])
        for _, r in frame.iterrows()
    }


def test_one_figure_per_column_of_a_stored_table(with_gait, caplog):
    source = ScidbSource(with_gait)
    spec = _spec(group_by=["Measure", "session"])
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
        figures = resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert "[derived_keys] Gait: {'Measure': (['length', 'width'], 'from column names')}" in caplog.text
    assert [str(f.figure_key["Measure"]) for f in figures] == ["length", "width"]
    stored = _stored(source)
    for figure, column in zip(figures, ("StepLength", "StepWidth")):
        heights = sorted(round(float(y), 6) for panel in figure.panels for y in panel.frame["__y"])
        assert heights == sorted(
            round(mean(mean(stored[(column, s, e, t)] for t in TRIALS) for s in SUBJECTS), 6) for e in SESSIONS
        ), "a bar per session: the mean over subjects and trials of THIS column"


def test_the_rail_offers_the_key_as_a_figure_level_and_a_group_by_chip(with_gait):
    source = ScidbSource(with_gait)
    spec = _spec()
    caps = capabilities(spec, source.layer_table(spec), schema_keys=KEYS)
    assert [e["level"] for e in caps["figure_levels"]] == ["*", "Measure", *KEYS]
    (layer,) = caps["layers"]
    assert layer["group_by"]["figure_keys"] == ["Measure"]
    # The column factor is offered too, innermost (test_column_factor_beside_derived_keys).
    assert [o["key"] for o in layer["group_by"]["offers"]] == [*KEYS, "ColName"]


def test_two_plots_with_different_keys_do_not_share_a_table(with_gait):
    source = ScidbSource(with_gait)
    keyed = source.layer_table(_spec())
    plain = source.layer_table(PlotSpec(layers=[Layer("Gait", PlotKind.BAR, {"value": Slot("Gait")})], figure_level="*"))
    assert keyed.has_factor("Measure") and not plain.has_factor("Measure")


def test_one_figure_per_derived_key_cannot_be_a_pipeline_step_and_says_why(with_gait):
    """for_each iterates schema keys. A key read from column names is not
    one, so "Add to pipeline" refuses with the reason, as it does for a
    recorded variable."""
    import pytest

    from scistackplotdb.endpoint import EndpointExportError, endpoint_iterate_keys

    source = ScidbSource(with_gait)
    spec = _spec(group_by=["Measure", "session"])
    with pytest.raises(EndpointExportError) as refused:
        endpoint_iterate_keys(spec, source.layer_table(spec))
    assert "one figure per Measure" in str(refused.value)
