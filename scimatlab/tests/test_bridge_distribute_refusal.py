"""A distribute target the call can never use is refused by the bridge's
prepare step, even when no combo exists.

MATLAB's ``scidb.for_each`` skips the scifor loop (where the plan also checks
the target) when prepare finds 0 combos, so ``distribute="session"`` while
iterating session over an empty variable returned without a word
(TestForEach.m ``test_distribute_true_with_lowest_key_throws_error``). The rule
is ``scifor.foreach.resolve_distribute_target``; ``for_each_prepare`` applies it
before loading.
"""

import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import pytest
from scidb.store.database import configure_database
from scimatlab.bridge import for_each_prepare, register_matlab_variable

SCHEMA = ["subject", "session"]


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "bridge_distribute_refusal.duckdb", SCHEMA)
    yield db
    db.close()


def _prepare(db, distribute):
    register_matlab_variable("RawSignal_DR")
    register_matlab_variable("Processed_DR")
    return for_each_prepare(
        "double_values",
        "hash1",
        {"x": {"kind": "var_type", "type_name": "RawSignal_DR"}},
        ["Processed_DR"],
        {"subject": [1], "session": [1, 2, 3]},
        distribute=distribute,
        db=db,
    )


@pytest.mark.parametrize(
    "target, message",
    [
        ("session", "is a key this run iterates"),
        ("bout", "is not a schema key"),
        (True, "distribute needs"),
    ],
)
def test_unusable_target_refused_with_no_data(db, target, message):
    with pytest.raises(ValueError, match=message):
        _prepare(db, target)


def test_no_distribute_with_no_data_still_prepares(db):
    """The check only runs when distribute is on."""
    _prepare(db, False)
