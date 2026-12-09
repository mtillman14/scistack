"""Each measure knows the schema level it lives at (layers plan, Stage 2).

The plot level ("one figure per subject"), the mark rule and axis lines all
ask "what level is this variable at?". ``LongTable.measure_level`` is the one
owner of the answer, read from ``MeasureInfo.keys``.
"""

from __future__ import annotations

import pandas as pd

from scistackplot import LongTable


def test_a_trial_level_table_is_at_trial(scalar_table):
    assert scalar_table.measure("StepLength").keys == ["subject", "session", "trial"]
    assert scalar_table.measure_level("StepLength") == "trial"


def test_a_subject_level_table_is_at_subject():
    frame = pd.DataFrame({"subject": ["01", "02"], "Mass": [70.0, 80.0]})
    table = LongTable.from_frame(
        frame, factors=["subject"], measures=["Mass"], schema_levels=["subject", "trial"]
    )
    assert table.measure("Mass").keys == ["subject"]
    assert table.measure_level("Mass") == "subject"


def test_a_source_with_no_hierarchy_has_no_level():
    frame = pd.DataFrame({"group": ["a", "b"], "y": [1.0, 2.0]})
    table = LongTable.from_frame(frame, factors=["group"], measures=["y"])
    assert table.measure("y").keys == []
    assert table.measure_level("y") is None


def test_a_source_states_each_measures_own_keys(scalar_frame):
    """A joined x measure keeps its own (shallower) level."""
    frame = scalar_frame.assign(Mass=70.0)
    table = LongTable.from_frame(
        frame,
        factors=["subject", "session", "trial"],
        measures=["StepLength", "Mass"],
        schema_levels=["subject", "session", "trial"],
        measure_keys={"Mass": ["subject"]},
        measure_units={"Mass": "kg"},
    )
    assert table.measure_level("StepLength") == "trial"
    assert table.measure_level("Mass") == "subject"
    assert table.measure("Mass").unit == "kg"
    assert table.measure("StepLength").unit is None
