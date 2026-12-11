"""A blank cell of a scalar column loads back as missing.

``storage_to_python`` converted whatever DuckDB returned for NULL: a blank
text cell (NaN from ``fetchdf``) became the text ``'nan'``, and a blank
boolean cell (``pd.NA``) raised "boolean value of NA is ambiguous" (found
2026-12-11). The column-wise ``storage_to_python_column`` passed both through
as missing, so the two load paths of scidb disagreed.
"""

import numpy as np
import pandas as pd
import pytest

from sciduckdb import DuckConnection, storage_to_python

from .codec_roundtrip import roundtrip


@pytest.fixture
def duck():
    db = DuckConnection(":memory:")
    yield db
    db.close()


@pytest.mark.parametrize("ptype", ["str", "float", "int", "bool"])
@pytest.mark.parametrize("blank", [np.nan, pd.NA, pd.NaT])
def test_a_blank_read_through_a_frame_is_nan(ptype, blank):
    restored = storage_to_python(blank, {"python_type": ptype})

    assert isinstance(restored, float) and np.isnan(restored)


@pytest.mark.parametrize("ptype", ["str", "float", "int", "bool"])
def test_a_blank_read_as_none_stays_none(ptype):
    assert storage_to_python(None, {"python_type": ptype}) is None


def test_values_are_still_converted():
    assert storage_to_python(3, {"python_type": "str"}) == "3"
    assert storage_to_python(np.float64(2.0), {"python_type": "int"}) == 2
    assert storage_to_python(np.bool_(True), {"python_type": "bool"}) is True
    assert type(storage_to_python(np.float64(1.5), {"python_type": "float"})) is float


def test_a_blank_text_cell_of_a_table_is_not_the_text_nan(duck):
    loaded = roundtrip(duck, "t", pd.DataFrame({"name": ["a", None]}))

    assert loaded["name"].iloc[0] == "a"
    assert pd.isna(loaded["name"].iloc[1])
    assert loaded["name"].iloc[1] != "nan"


def test_a_blank_boolean_cell_of_a_table_loads(duck):
    table = pd.DataFrame({"flag": pd.Series([True, None], dtype=object)})
    loaded = roundtrip(duck, "t", table)

    assert loaded["flag"].iloc[0] is True
    assert pd.isna(loaded["flag"].iloc[1])
