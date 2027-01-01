"""A muscle is plotted only for the records that have it.

User report 2026-12-31: participants recorded with different muscles in one
RawEMG (docs/claude/variable-column-set.md). A field a record lacks is not a
missing value: no empty panel, and nothing counted as "not plotted".
"""

from __future__ import annotations

import numpy as np
import pytest
from scidb import BaseVariable
from scistackplot import default_spec, resolve

from scistackplotdb import ScidbSource, generate_endpoint

from test_fanout_parity import _explain, _run_generated


class PlotOwnEmg(BaseVariable):
    pass


class PlotOwnPeak(BaseVariable):
    pass


@pytest.fixture
def uneven(db):
    for subject, muscle, trials in (("01", "RVL", (1, 2)), ("02", "RGM", (1,))):
        for trial in trials:
            at = {"subject": subject, "session": "A", "trial": trial}
            PlotOwnEmg.save({muscle: np.arange(4.0), "RHAM": np.arange(4.0)}, db=db, **at)
            PlotOwnPeak.save({muscle: 1.0, "RHAM": 2.0}, db=db, **at)
    return db


@pytest.mark.parametrize("name", ["PlotOwnEmg", "PlotOwnPeak"])
def test_only_the_fields_a_record_has_are_plotted(uneven, name):
    table = ScidbSource(uneven).get_table([name])
    assert table.frame.groupby("subject")["ColName"].agg(set).to_dict() == {
        "01": {"RVL", "RHAM"}, "02": {"RGM", "RHAM"},
    }
    assert len(table.frame) == 6
    assert table.field_factors[0].partial
    spec = default_spec(table, name)
    for figure in resolve(spec, table):
        assert all(len(panel.frame) for panel in figure.panels)


def test_a_blank_value_of_a_field_it_has_is_still_a_row(uneven):
    PlotOwnPeak.save({"RVL": float("nan")}, db=uneven, subject="03", session="A", trial=1)
    frame = ScidbSource(uneven).get_table(["PlotOwnPeak"]).frame
    assert frame[frame["subject"] == "03"]["ColName"].tolist() == ["RVL"]


def test_equal_records_are_not_partial(db):
    PlotOwnPeak.save({"RVL": 1.0, "RHAM": 2.0}, db=db, subject="01", session="A", trial=1)
    table = ScidbSource(db).get_table(["PlotOwnPeak"])
    assert not table.field_factors[0].partial


@pytest.mark.parametrize("name", ["PlotOwnEmg", "PlotOwnPeak"])
def test_the_exported_figure_runs_and_makes_the_same_figures(uneven, tmp_path, name):
    table = ScidbSource(uneven).get_table([name])
    spec = default_spec(table, name)
    keys = resolve(spec, table)[0].figure_key
    code = generate_endpoint(
        spec, table,
        path_template=str(tmp_path / ("fig_" + "_".join("{%s}" % k for k in keys) + ".png")),
    )
    assert "not every record has every field" in code.function_source
    figure_class = type(code.output_variable, (BaseVariable,), {})
    files, failures = _run_generated(
        code, tmp_path,
        extra={name: {"PlotOwnEmg": PlotOwnEmg, "PlotOwnPeak": PlotOwnPeak}[name],
               code.output_variable: figure_class},
    )
    assert len(files) == len(resolve(spec, table)), _explain(code, failures)
