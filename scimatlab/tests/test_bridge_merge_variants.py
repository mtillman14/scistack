"""Merge variant refusals cross the bridge (.claude/plan-merge-variant-groups.md).

A MATLAB scidb.for_each joins each combination in MATLAB's own loop, so
Python's LoadedMerge.check_combo never runs there. The bridge therefore
ships, per combination and aligned with ``full_combos`` like
``row_selection``, ``{merge param: message}`` for every Merge whose
constituent has several variant groups there and is not pooled;
``+scifor/for_each.m`` raises it for that combination only
(``scidb:MergeVariants``). Runs in Python without MATLAB.
"""

import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import numpy as np
import pandas as pd
import pytest
from scidb import for_each as scidb_for_each
from scidb.store.database import configure_database
from scimatlab.bridge import for_each_prepare, register_matlab_variable


def _var(name):
    return {"kind": "var_type", "type_name": name}


def _merge(*specs, name="mv"):
    return {"kind": "merge", "specs": list(specs), "name": name, "how": "exact"}


def bandpass(signal, low_hz):
    return signal * low_hz


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "bridge_mv.duckdb", ["subject", "trial"])
    raw = register_matlab_variable("BmvRaw")
    filtered = register_matlab_variable("BmvFiltered")
    covar = register_matlab_variable("BmvCovar")
    register_matlab_variable("BmvOut")
    for s in (1, 2):
        db.save_variable(covar, pd.DataFrame({"age": [30.0 + s]}), subject=s)
        for t in (1, 2):
            db.save_variable(raw, np.float64(1.0), subject=s, trial=t)
    for low_hz in (20, 30):
        scidb_for_each(
            bandpass,
            {"signal": raw, "low_hz": low_hz},
            [filtered],
            subject=[1, 2],
            trial=[1, 2],
        )
    yield db
    db.close()


def _prepare(db, merge_spec):
    return for_each_prepare(
        "fn",
        "h" * 16,
        {"merged": merge_spec},
        ["BmvOut"],
        {"subject": [1, 2]},
        db=db,
        save=False,
    )


def test_unwrapped_variants_are_refused_per_combination(db):
    prep = _prepare(db, _merge(_var("BmvFiltered"), _var("BmvCovar")))
    refusals = list(prep["merge_refusals"])
    assert len(refusals) == len(list(prep["full_combos"])) == 2
    for refusal in refusals:
        assert set(refusal) == {"merged"}
        msg = refusal["merged"]
        assert "BmvFiltered has 2 variants" in msg
        assert "AcrossVariants(BmvFiltered)" in msg and "Make current" in msg


def test_pooled_constituent_is_not_refused(db):
    pooled = {"kind": "across_variants", "inner": _var("BmvFiltered")}
    prep = _prepare(db, _merge(pooled, _var("BmvCovar")))
    assert all(not r for r in prep["merge_refusals"])


def test_single_variant_merge_ships_no_refusals(db):
    prep = _prepare(db, _merge(_var("BmvRaw"), _var("BmvCovar")))
    assert all(not r for r in prep["merge_refusals"])
