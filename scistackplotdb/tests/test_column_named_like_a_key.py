"""A data column named like a schema key but for case (``Group`` beside
``group``) loads and reaches a plot's table with both columns.

Plot Studio, 2026-12-15: ``KeyError: "['group', 'joint', 'movement'] not in
index"`` in ``load_variable``. DuckDB reads the two as one column name and
renamed the key (``group_1``); ``RecordStore.long_frame`` now names the keys
itself (``scidb/tests/test_key_names.py`` pins the frame).
"""

import pandas as pd
import pytest
import scifor as _scifor
from scidb import BaseVariable, configure_database

from scistackplotdb import ScidbSource
from scistackplotdb.load import load_variable


class RomSheet(BaseVariable):
    schema_version = 1


@pytest.fixture
def rom(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "rom.duckdb", ["subject", "session", "group", "joint", "movement"])
    for group, joint in (("1", "Ankle"), ("2", "Knee")):
        sheet = pd.DataFrame({"Group": ["Lower"], "Joint": [joint], "Movement": ["Flexion"], "angle": [12.5]})
        RomSheet.save(sheet, subject="PLT003", session="E01", group=group, db=db)
    yield db
    db.close()
    _scifor.set_schema([])


def test_load_variable_keeps_the_column_and_the_key(rom):
    loaded = load_variable(rom, "RomSheet")
    frame = loaded.frame
    assert {"Group", "Joint", "Movement", "angle", "group"} <= set(frame.columns)
    assert sorted(frame["group"]) == ["1", "2"], "the schema key's values"
    assert set(frame["Group"]) == {"Lower"}, "the data column's values"
    assert "group" in loaded.levels and "joint" not in loaded.levels, "joint is named by no record"


def test_the_plot_table_builds(rom):
    table = ScidbSource(rom).get_table(["RomSheet"])
    assert len(table.frame) == 2
    assert "group" in [f.name for f in table.factors]
