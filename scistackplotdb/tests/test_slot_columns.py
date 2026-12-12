"""A slot draws only the columns it names of a table-valued variable.

Levels-first plan, Stage 3 (``.claude/plan-plot-studio-levels-first-rail.md``):
``Slot.columns`` is the plot's twin of scidb's ``Var[[...]]``, chosen beside
the Variable Variant. ``reduce.layers.select_columns`` is its one reader.
Real DuckDB throughout; the exported code is RUN and what it draws compared
with the preview.

``Emg`` is a struct of three traces per trial (RHAM, RTA, LMG). ``Mixed`` is
the case the user asked about: one table row per trial holding a numeric
vector column, a number column and a struct column of two traces.
"""

from __future__ import annotations

import inspect
import logging

import numpy as np
import pandas as pd
import pytest
from conftest import SESSIONS, SUBJECTS, TRIALS
from scidb import BaseVariable
from scistackplot import Layer, PlotKind, PlotSpec, Shape, Slot, capabilities, resolve

from scistackplotdb import ScidbSource, generate_endpoint

pytest.importorskip("seaborn")

KEYS = ["subject", "session", "trial"]
N_TRIALS = len(SESSIONS) * len(TRIALS)


class Mixed(BaseVariable):
    """A table per trial: ``time`` (a vector), ``peak`` (a number) and
    ``segmented`` (a struct of two traces)."""


def _cells(values) -> pd.Series:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


@pytest.fixture
def with_mixed(seeded):
    rng = np.random.default_rng(5)
    for subject in SUBJECTS:
        for session in SESSIONS:
            for trial in TRIALS:
                Mixed.save(
                    pd.DataFrame(
                        {
                            "time": _cells([np.linspace(0.0, 1.0, 8)]),
                            "peak": [float(rng.normal(3.0, 0.2))],
                            "segmented": _cells(
                                [{"RHAM": rng.normal(size=8), "RRF": rng.normal(size=8)}]
                            ),
                        }
                    ),
                    subject=subject,
                    session=session,
                    trial=trial,
                )
    return seeded


def _emg(columns=None, name="Emg", kind=PlotKind.LINE) -> Layer:
    return Layer(name, kind, {"value": Slot("Emg", columns=columns)})


def _plot(*layers: Layer) -> PlotSpec:
    return PlotSpec(name="Emg", layers=list(layers), figure_level="subject")


def test_the_columns_round_trip_and_are_written_only_when_set():
    slot = Slot("Emg", columns=("RHAM", "LMG"))
    assert slot.to_dict()["columns"] == ["RHAM", "LMG"]
    assert Slot.from_dict(slot.to_dict()) == slot
    assert "columns" not in Slot("Emg").to_dict()
    assert Slot.from_dict({"variable": "Emg", "columns": []}).columns is None


def test_with_no_selection_every_column_is_drawn(seeded):
    source = ScidbSource(seeded)
    spec = _plot(_emg())
    table = source.layer_table(spec)
    assert set(table.frame["ColName"]) == {"RHAM", "RTA", "LMG"}


def test_only_the_selected_columns_are_loaded_into_the_figure(seeded, caplog):
    source = ScidbSource(seeded)
    spec = _plot(_emg(("RHAM", "LMG")))
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
    assert set(table.frame["ColName"]) == {"RHAM", "LMG"}
    assert table.factor("ColName").levels == ["RHAM", "LMG"], "no empty panel for RTA"
    assert len(table.frame) == len(SUBJECTS) * N_TRIALS * 2
    assert "[columns] Emg: 2 of 3 column(s) ['RHAM', 'LMG']" in caplog.text
    figure = resolve(spec, table)[0]
    # One figure per subject; the muscles are panels (x the session panels).
    assert sorted({str(panel.key.get("ColName")) for panel in figure.panels}) == ["LMG", "RHAM"]
    assert sum(panel.frame["__series"].nunique() for panel in figure.panels) == N_TRIALS * 2


def test_two_layers_draw_different_columns_of_one_table(seeded):
    source = ScidbSource(seeded)
    spec = _plot(_emg(("RHAM",), "Hamstring"), _emg(("LMG",), "Gastroc"))
    table = source.layer_table(spec)
    by_layer = table.frame.groupby("Layer")["ColName"].agg(lambda c: sorted(set(c))).to_dict()
    assert by_layer == {"Hamstring": ["RHAM"], "Gastroc": ["LMG"]}
    caps = capabilities(spec, table, schema_keys=KEYS)
    assert [layer["slots"]["value"]["columns"] for layer in caps["layers"]] == [["RHAM"], ["LMG"]]
    assert all(layer["drawn"] for layer in caps["layers"])


def test_a_selected_column_the_variable_lacks_is_left_out_with_a_note(seeded):
    source = ScidbSource(seeded)
    spec = _plot(_emg(("RHAM", "NOPE")))
    table = source.layer_table(spec)
    assert set(table.frame["ColName"]) == {"RHAM"}
    (layer,) = capabilities(spec, table, schema_keys=KEYS)["layers"]
    assert "Emg has no column 'NOPE': left out." in layer["notes"]
    assert layer["drawn"]


def test_a_selection_naming_no_column_of_the_variable_says_which_it_has(seeded):
    source = ScidbSource(seeded)
    spec = _plot(_emg(("NOPE",)))
    with pytest.raises(ValueError, match=r"Emg has none of the selected column\(s\) \['NOPE'\]. Its columns: .*RHAM"):
        source.layer_table(spec)


def test_a_single_column_variable_ignores_a_selection_and_says_so(seeded):
    source = ScidbSource(seeded)
    spec = PlotSpec(
        layers=[Layer("Signal", PlotKind.LINE, {"value": Slot("Signal", columns=("anything",))})],
        figure_level="subject",
    )
    table = source.layer_table(spec)
    assert len(table.frame) == len(SUBJECTS) * N_TRIALS
    (layer,) = capabilities(spec, table, schema_keys=KEYS)["layers"]
    assert "Signal has a single column, so its column selection is ignored." in layer["notes"]


# ---- a numeric vector column beside a struct column -------------------------


def test_a_table_of_a_vector_a_number_and_a_struct_lists_every_field(with_mixed):
    catalog = {m["name"]: m for m in ScidbSource(with_mixed).describe()["measures"]}
    assert catalog["Mixed"]["columns"] == ["time", "peak", "segmented.RHAM", "segmented.RRF"]


def test_the_struct_fields_alone_are_traces(with_mixed):
    source = ScidbSource(with_mixed)
    spec = PlotSpec(
        layers=[Layer("Muscles", PlotKind.LINE, {"value": Slot("Mixed", columns=("segmented.RHAM", "segmented.RRF"))})],
        figure_level="subject",
    )
    table = source.layer_table(spec)
    assert table.shape_of("y") is Shape.SERIES_1D
    assert set(table.frame["ColName"]) == {"segmented.RHAM", "segmented.RRF"}
    figure = resolve(spec, table)[0]
    assert sum(panel.frame["__series"].nunique() for panel in figure.panels) == N_TRIALS * 2


def test_the_number_column_alone_is_one_value_per_record(with_mixed):
    """The shape is re-read from the rows kept: ``peak`` is a bar, though
    the table's first column is a vector."""
    source = ScidbSource(with_mixed)
    spec = PlotSpec(
        layers=[Layer("Peak", PlotKind.BAR, {"value": Slot("Mixed", columns=("peak",))}, level="trial")],
        figure_level="subject",
    )
    table = source.layer_table(spec)
    assert table.shape_of("y") is Shape.SCALAR
    (panel,) = resolve(spec, table)[0].panels
    assert len(panel.frame) == N_TRIALS
    raw = source.get_table(["Mixed"]).frame
    first = raw[(raw["subject"] == SUBJECTS[0]) & (raw["ColName"] == "peak")]
    assert sorted(round(float(v), 6) for v in panel.frame["__y"]) == sorted(
        round(float(v), 6) for v in first["Mixed"]
    )


# ---- the exported code draws the same columns -------------------------------


def test_the_exported_code_draws_only_the_selected_columns(seeded):
    import matplotlib.pyplot as plt

    source = ScidbSource(seeded)
    spec = _plot(_emg(("RHAM", "LMG")))
    table = source.layer_table(spec)
    code = generate_endpoint(spec, table)
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    # What for_each hands it for one subject: one column per muscle.
    frame = source.get_table(["Emg"]).frame
    one = frame[frame["subject"] == SUBJECTS[0]]
    wide = one.pivot(index=KEYS, columns="ColName", values="Emg").reset_index()
    wide.columns.name = None
    args = ["figure.png" if p == "filename" else wide for p in inspect.signature(function).parameters]
    figure = function(*args)
    try:
        drawn_axes = [ax for ax in figure.axes if ax.lines]
        titles = " ".join(ax.get_ylabel() for ax in drawn_axes)  # each panel is named on its y axis
        lines = sum(len(ax.lines) for ax in drawn_axes)
    finally:
        plt.close(figure)
    assert "RHAM" in titles and "LMG" in titles and "RTA" not in titles
    preview = resolve(spec, table)[0]
    assert lines == sum(panel.frame["__series"].nunique() for panel in preview.panels)
