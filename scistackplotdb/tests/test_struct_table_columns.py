"""The fields of a struct-valued table column are plottable fields.

Stored as JSON, such a column was text to the plot loader: SegmentedEMG's
``segmented_data`` was listed under "SegmentedEMG (text)" and none of its
muscles could be drawn (scistack-debug.log 2026-12-11). scidb now stores one
column per struct field, and each is a numeric field under ``ColName`` like
any other column of the variable. Plan:
.claude/plan-flatten-struct-table-columns.md (stage 6).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from conftest import SESSIONS, SUBJECTS, TRIALS
from scidb import BaseVariable
from scistackplot import Shape

from scistackplotdb import ScidbSource, text_measure_name

FIELDS = ["segmented_data.RHAM", "segmented_data.RRF"]


class Segmented(BaseVariable):
    """One table row per record: a side label and a struct of one signal per
    muscle."""


def _cells(values) -> pd.Series:
    cells = np.empty(len(values), dtype=object)
    for i, value in enumerate(values):
        cells[i] = value
    return pd.Series(cells, dtype=object)


@pytest.fixture
def with_segmented(db):
    rng = np.random.default_rng(2)
    for subject in SUBJECTS:
        for session in SESSIONS:
            for trial in TRIALS:
                Segmented.save(
                    pd.DataFrame(
                        {
                            "side": ["L" if trial == "1" else "R"],
                            "segmented_data": _cells(
                                [{"RHAM": rng.normal(size=8), "RRF": rng.normal(size=8)}]
                            ),
                        }
                    ),
                    subject=subject,
                    session=session,
                    trial=trial,
                )
    return db


def test_the_struct_fields_are_listed_as_1d_fields(with_segmented):
    catalog = {m["name"]: m for m in ScidbSource(with_segmented).describe()["measures"]}

    assert catalog["Segmented"]["shape"] == str(Shape.SERIES_1D)
    assert catalog["Segmented"]["plottable"] is True
    assert catalog["Segmented"]["columns"] == FIELDS
    assert catalog[text_measure_name("Segmented")]["columns"] == ["side"]


def test_each_struct_field_is_a_level_of_the_field_factor(with_segmented):
    table = ScidbSource(with_segmented).get_table(["Segmented"])

    assert table.shape_of("Segmented") is Shape.SERIES_1D
    assert set(table.frame["ColName"]) == set(FIELDS)
    n_records = len(SUBJECTS) * len(SESSIONS) * len(TRIALS)
    assert len(table.frame) == n_records * len(FIELDS)
