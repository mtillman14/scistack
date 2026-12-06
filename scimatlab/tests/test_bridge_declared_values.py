"""MATLAB's ``declared_values=`` (a GUI port default, as Python-literal text)
puts the declared spelling on the prepared inputs.

MATLAB has no integers, so a port default of 6 arrives as the double 6.0. The
GUI states the default as the text ``"6"`` (``+scidb/for_each.m``
'declared_values'); the bridge parses it and the one owner,
``scidb.project.entities.declared_spelling``, records 6 instead of 6.0, so a
MATLAB run and a Python run of the same default are one variant
(docs/claude/defaults-and-port-defaults.md).
"""

import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import pytest
from scidb.store.database import configure_database
from scimatlab import bridge
from scimatlab.bridge import for_each_prepare, register_matlab_variable

SCHEMA = ["subject", "trial"]


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "bridge_declared_values.duckdb", SCHEMA)
    yield db
    db.close()


def _prepare(db, suffix, declared_values):
    Raw = register_matlab_variable(f"RawEmg_DV{suffix}")
    register_matlab_variable(f"Filtered_DV{suffix}")
    for subject in (1, 2):
        db.save_variable(Raw, float(subject), subject=subject, trial=1)
    prep = for_each_prepare(
        "analyze",
        "hash1",
        {
            "emg": {"kind": "var_type", "type_name": f"RawEmg_DV{suffix}"},
            "gain": {"kind": "constant", "value": 6.0},
        },
        [f"Filtered_DV{suffix}"],
        {},
        db=db,
        schema_keys=["subject", "trial"],
        declared_values=declared_values,
    )
    handle = int(prep["handle"])
    try:
        return bridge._for_each_state_cache[handle]["state"]
    finally:
        bridge._for_each_state_cache.pop(handle, None)


def test_the_declared_text_restores_the_int(db):
    state = _prepare(db, 1, {"gain": "6"})
    assert state.inputs["gain"] == 6 and type(state.inputs["gain"]) is int


def test_without_it_the_double_stays(db):
    state = _prepare(db, 2, None)
    assert type(state.inputs["gain"]) is float
