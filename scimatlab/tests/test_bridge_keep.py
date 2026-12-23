"""``scidb.Keep`` across the bridge (docs/claude/derived-key-input-filters.md).

MATLAB ships ``{"kind": "keep", "inner", "keys"}``; Python prepare blanks the
frames MATLAB's loop slices, so the filter has one implementation. Runs
without MATLAB."""

import sys
from pathlib import Path

_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(_root / "scimatlab" / "src"))

import numpy as np
import pytest
from scidb import DerivedKeyRefused, set_derived_key, set_variable_key, set_where_key
from scidb.store.database import configure_database
from scimatlab.bridge import for_each_prepare, for_each_save, register_matlab_variable

JOINTS = ("LHIP", "RHIP")


@pytest.fixture
def db(tmp_path):
    db = configure_database(tmp_path / "bridge_keep.duckdb", ["subject", "cycle"])
    angles = register_matlab_variable("BkAngles")
    side = register_matlab_variable("BkSide")
    register_matlab_variable("BkOut")
    for subject, sides in {"S1": "LRL", "S2": "R"}.items():
        for cycle, leg in enumerate(sides, 1):
            at = {"subject": subject, "cycle": cycle}
            db.save_variable(angles, {j: np.full(3, float(cycle)) for j in JOINTS}, **at)
            db.save_variable(side, leg, **at)
    set_derived_key("joint_side", {j: j[0] for j in JOINTS}, db=db)
    set_variable_key("BkSide", None, name="side", db=db)
    set_where_key("joint_laterality", "joint_side == side", true="Ipsi", false="Contra", db=db)
    set_derived_key("cohort", {"S1": "young", "S2": "old"}, source="subject", db=db)
    yield db
    db.close()


def _keep(inner=None, **keys):
    return {"kind": "keep", "inner": inner or {"kind": "var_type", "type_name": "BkAngles"}, "keys": keys}


def _prepare(db, spec, **kw):
    kw.setdefault("save", False)
    return for_each_prepare("agg", "h" * 16, {"structs": spec}, ["BkOut"], {"subject": []}, db=db, **kw)


def _blank(frame, column):
    return [bool(np.isnan(np.asarray(v, dtype=float)).all()) for v in frame[column]]


def test_the_frames_matlab_slices_are_already_blanked(db):
    prep = _prepare(db, _keep(joint_laterality="Ipsi"))
    frame = prep["loaded_inputs"]["structs"]
    assert _blank(frame, "LHIP") == [False, True, False, True]
    assert _blank(frame, "RHIP") == [True, False, True, False]
    assert all(np.asarray(v).size == 3 for v in frame["LHIP"])
    assert list(prep["kept_inputs"]) == ["structs"]
    assert prep["mapping_inputs"]["structs"] == list(JOINTS), "still a struct array for the function"


def test_an_input_without_a_filter_ships_none(db):
    prep = _prepare(db, {"kind": "var_type", "type_name": "BkAngles"})
    assert list(prep["kept_inputs"]) == []


@pytest.mark.parametrize("spec", [
    _keep({"kind": "fixed", "inner": {"kind": "var_type", "type_name": "BkAngles"}, "fixed_metadata": {"cycle": 1}},
          joint_side="L"),
    {"kind": "fixed", "inner": _keep(joint_side="L"), "fixed_metadata": {"cycle": 1}},
    _keep({"kind": "column_selection", "type_name": "BkAngles", "columns": ["LHIP"]}, joint_side="L"),
])
def test_the_other_wrappers_still_apply(db, spec):
    prep = _prepare(db, spec)
    assert len(list(prep["full_combos"])) == 2


def test_refusals_reach_matlab(db):
    with pytest.raises(DerivedKeyRefused, match="Its values: Ipsi, Contra"):
        _prepare(db, _keep(joint_laterality="ipsi"))


def test_a_saved_run_is_skipped_next_time_and_not_after_the_key_changes(db):
    def saved():
        prep = _prepare(db, _keep(joint_side="L"), save=True)
        combos = list(prep["full_combos"])
        if combos:
            import pandas as pd

            table = pd.DataFrame([{**c, "BkOut": 1.0} for c in combos])
            for_each_save(prep["handle"], [table], save=True)
        return len(combos)

    assert saved() == 2
    assert saved() == 0
    set_derived_key("joint_side", {"LHIP": "L", "RHIP": "L"}, db=db)
    assert saved() == 2


@pytest.mark.parametrize("as_table", [[], ["x"]])
@pytest.mark.parametrize("kept", [[], ["x"], "x"])
def test_a_filtered_as_table_input_with_no_rows_is_no_data(as_table, kept):
    """The option MATLAB sends (``_kept_inputs``; a one-cell list may arrive
    as a bare string) reaches the plan's delivery."""
    from test_bridge_plan_roundtrip import Described, _close, _plan
    import scifor

    scifor.set_schema(["subject"])
    d = Described()
    table = d.table({"subject": [1, 2], "value": [10, 20]})
    plan, _ = _plan(*d.run([{"name": "x", "kind": "table", "table": table}], {"subject": [1, 2]},
                           as_table=as_table, kept_inputs=kept))
    (x,) = plan["inputs"]
    assert x["no_data_when_empty"] is (bool(kept) or not as_table)
    _close(plan)
    scifor.set_schema([])


def test_matlab_ships_and_reads_the_same_names():
    m = _root / "scimatlab" / "src" / "scimatlab" / "matlab"
    scidb_m, scifor_m = (m / "+scidb" / "for_each.m").read_text(), (m / "+scifor" / "for_each.m").read_text()
    assert "'kind', 'keep'" in scidb_m and "'keys', keys_py" in scidb_m
    assert "prep{'kept_inputs'}" in scidb_m and "'_kept_inputs'" in scidb_m
    assert 'case "_kept_inputs"' in scifor_m and "'kept_inputs', {opts.kept_inputs}" in scifor_m
