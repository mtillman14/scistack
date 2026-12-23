"""A run filtered by a derived key (``scidb.Keep``) and a plot that uses the
same key agree on which value belongs to it: both read ``scifor.derived``
(docs/claude/derived-key-input-filters.md)."""

from __future__ import annotations

import numpy as np
import pytest
import scifor
from scidb import (
    BaseVariable, Keep, configure_database, for_each, set_derived_key, set_variable_key, set_where_key,
)
from scistackplot import Layer, PlotKind, PlotSpec, Slot

from scistackplotdb import ScidbSource


class ParityAngles(BaseVariable):
    pass


class ParitySide(BaseVariable):
    pass


class ParityOut(BaseVariable):
    pass


@pytest.fixture
def db(tmp_path):
    scifor.set_schema([])
    db = configure_database(tmp_path / "parity.duckdb", ["subject", "cycle"])
    for subject, sides in {"S1": "LRL", "S2": "R"}.items():
        for cycle, side in enumerate(sides, 1):
            at = {"subject": subject, "cycle": str(cycle)}
            n = 10 * int(subject[1]) + cycle
            ParityAngles.save({"LHIP": float(n), "RHIP": float(-n)}, **at)
            ParitySide.save(side, **at)
    set_derived_key("joint_side", {"LHIP": "L", "RHIP": "R"}, db=db)
    set_variable_key("ParitySide", None, name="side", db=db)
    set_where_key("laterality", "joint_side == side", true="Ipsi", false="Contra", db=db)
    yield db
    scifor.set_schema([])
    db.close()


@pytest.mark.parametrize("value", ["Ipsi", "Contra"])
def test_a_filtered_run_reads_the_values_the_plot_gives_that_level(db, value):
    read = []

    def collect(x):
        read.extend(float(v) for v in np.ravel(list(x.values())) if not np.isnan(v))
        return 1.0

    for_each(collect, {"x": Keep(ParityAngles, laterality=value)}, [ParityOut], subject=[], cycle=[])
    spec = PlotSpec(
        layers=[Layer("ParityAngles", PlotKind.BAR, {"value": Slot("ParityAngles")})],
        uses=["laterality"], figure_level="*",
    )
    frame = ScidbSource(db).layer_table(spec).frame
    plotted = frame.loc[frame["laterality"].astype(str) == value, "y"].astype(float)
    assert len(read) == 4 and sorted(read) == sorted(plotted)
