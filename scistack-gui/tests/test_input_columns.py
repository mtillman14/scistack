"""The column picker's list (``variable_service.input_columns``) is the list
of columns the function receives.

scidb owns that list (``scidb.store.db_load.table_data_columns``); the picker
reads it. The picker used to read the stored columns itself, so a table whose
``segmented_data`` column holds a struct was offered as one entry per stored
field (``segmented_data.RHAM``, ...). A run with those ticked failed in every
iteration with "Column 'segmented_data.RHAM' not found" (scistack-debug.log
2026-12-11). Ticking ``segmented_data`` selects the whole struct.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from scidb import BaseVariable, for_each

from scistack_gui.services.variable_service import input_columns

RECEIVED: list = []


class PickSegmented(BaseVariable):
    pass


class PickDict(BaseVariable):
    pass


class PickPeak(BaseVariable):
    pass


def _table() -> pd.DataFrame:
    cells = np.empty(2, dtype=object)
    cells[0] = {"RHAM": np.array([1.0, 2.0]), "RRF": np.array([3.0, 4.0])}
    cells[1] = {"RHAM": np.array([5.0, 6.0]), "RRF": np.array([7.0, 8.0])}
    return pd.DataFrame({"side": ["L", "R"], "segmented_data": pd.Series(cells, dtype=object)})


def pick_peak(segmented_data):
    RECEIVED.append(segmented_data)
    return float(max(np.max(cell["RHAM"]) for cell in segmented_data))


def test_a_struct_column_is_one_entry_named_as_the_table_names_it(populated_db):
    PickSegmented.save(_table(), subject=1, session="pre")

    info = input_columns("PickSegmented", db=populated_db)

    assert info["ok"]
    assert info["data_columns"] == ["side", "segmented_data"]
    assert "segmented_data" in info["note"] and "whole struct" in info["note"]
    # The picker and the loader answer alike: one owner.
    assert info["data_columns"] == populated_db.data_column_names(PickSegmented)


def test_what_the_picker_offers_is_what_a_run_can_select(populated_db):
    """Every offered column, selected, reaches the function; the struct column
    arrives as structs."""
    RECEIVED.clear()
    PickSegmented.save(_table(), subject=1, session="pre")
    offered = input_columns("PickSegmented", db=populated_db)["data_columns"]

    for_each(
        pick_peak,
        {"segmented_data": PickSegmented[offered[1]]},
        [PickPeak],
        subject=[1],
        session=["pre"],
    )

    assert len(RECEIVED) == 1
    assert all(isinstance(cell, dict) for cell in RECEIVED[0])
    assert PickPeak.load(subject=1, session="pre").data == 6.0


def test_tables_without_structs_and_dicts_and_scalars_are_unchanged(populated_db):
    PickDict.save({"a": 1.0, "b": 2.0}, subject=1, session="pre")

    assert input_columns("PickDict", db=populated_db)["data_columns"] == ["a", "b"]
    assert input_columns("RawSignal", db=populated_db)["data_columns"] == ["RawSignal"]
    assert input_columns("NeverSaved", db=populated_db)["data_columns"] == ["NeverSaved"]
