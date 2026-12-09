"""Variable units: ``[units]`` in the project config (scifor.project.units).

Layers plan, Stage 5. Optional and partial: an undeclared variable is "unit
unknown", which never blocks a panel. Plot Studio compares unit TEXT only.
"""

import logging

import pytest

from scifor.project import schema_order, units
from scifor.project.config_file import TABLE_ORDER, render


@pytest.fixture(autouse=True)
def _clear_cache():
    units.clear_cache()
    schema_order.clear_cache()
    yield
    units.clear_cache()
    schema_order.clear_cache()


def _config(tmp_path, body: str):
    path = tmp_path / "scistack.toml"
    path.write_text(f"modules = []\n{body}", encoding="utf-8")
    return path


def test_reads_the_declared_units(tmp_path, caplog):
    path = _config(tmp_path, '[units]\nKneeAngle = "deg"\nPeakTime = " s "\n')
    with caplog.at_level(logging.INFO):
        assert units.units_in(path) == {"KneeAngle": "deg", "PeakTime": "s"}
    assert "[units]" in caplog.text and "KneeAngle=deg" in caplog.text


def test_no_table_means_every_unit_is_unknown(tmp_path):
    assert units.units_in(_config(tmp_path, "")) == {}


def test_bad_entries_are_dropped_with_a_warning(caplog):
    with caplog.at_level(logging.WARNING):
        table = units.normalize({"A": "m", "B": 3, "C": ""})
    assert table == {"A": "m"}
    assert "units.B is int" in caplog.text


def test_cached_on_mtime(tmp_path):
    path = _config(tmp_path, '[units]\nA = "m"\n')
    first = units.units_in(path)
    assert units.units_in(path) is first


def test_validate_warns_about_unknown_variables():
    assert units.validate({"KneeAngle": "deg", "Typo": "s"}, variables=["KneeAngle"]) == [
        "[units] Typo names no variable of this dataset — it applies only if a variable "
        "with exactly this name is plotted."
    ]


def test_render_and_edit_round_trip():
    table = units.with_unit({"A": "m"}, "B", "deg")
    assert table == {"A": "m", "B": "deg"}
    assert units.with_unit(table, "A", None) == {"B": "deg"}
    assert units.render_units_table(table) == '[units]\nA = "m"\nB = "deg"\n'


def test_the_config_writer_places_units_after_colors():
    assert TABLE_ORDER.index("units") == TABLE_ORDER.index("colors") + 1
    text = render({"modules": [], "units": {"KneeAngle": "deg"}})
    assert '[units]\nKneeAngle = "deg"' in text
