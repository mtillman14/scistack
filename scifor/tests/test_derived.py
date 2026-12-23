"""``scifor.derived``: what a derived key is, and the level it gives a row.
The one owner, read by plots (scistackplot) and by runs (scidb.Keep)."""

import subprocess
import sys

import pandas as pd

from scifor.derived import (
    DIFFER,
    EQUAL,
    DerivedKey,
    both_known,
    compared_levels,
    mapped_levels,
    same_text,
    where_key,
)

LATERALITY = {"true": "Ipsi", "false": "Contra"}


def _rows():
    return pd.DataFrame({
        "joint_side": ["L", "R", "L", None],
        "side": ["L", "L", None, "R"],
    })


def test_a_mapping_gives_a_level_only_to_what_it_names():
    out = mapped_levels(pd.Series(["LHIP", "RHIP", "time"]), {"LHIP": "L", "RHIP": "R"})
    assert out.tolist()[:2] == ["L", "R"] and pd.isna(out[2])


def test_levels_are_compared_as_text():
    assert mapped_levels(pd.Series([1, 2]), {"1": "early", "2": "late"}).tolist() == ["early", "late"]
    assert same_text(pd.Series([1, 2]), pd.Series(["1", "3"])).tolist() == [True, False]


def test_a_formula_names_its_two_outcomes_and_a_missing_side_has_none():
    key = where_key({"left": "joint_side", "op": "==", "right": "side", "literal": False}, LATERALITY)
    levels, _same, known = compared_levels(_rows(), key)
    assert levels.tolist() == ["Ipsi", "Contra", None, None]
    assert known.tolist() == [True, True, False, False]


def test_not_equal_is_the_same_comparison_with_the_names_exchanged():
    key = where_key({"left": "joint_side", "op": "!=", "right": "side", "literal": False}, LATERALITY)
    assert key.levels == {EQUAL: "Contra", DIFFER: "Ipsi"}
    assert compared_levels(_rows(), key)[0].tolist() == ["Contra", "Ipsi", None, None]


def test_a_text_on_the_right_is_compared_with_every_row():
    key = where_key({"left": "side", "op": "==", "right": "L", "literal": True}, {"true": "Left", "false": None})
    levels, _same, known = compared_levels(_rows(), key)
    assert levels.tolist()[:2] == ["Left", "Left"]
    assert levels.isna().tolist() == [False, False, True, True], "an outcome with no name has no level"
    assert known.tolist() == [True, True, False, True]
    assert both_known(pd.Series(["a", None]), "a").tolist() == [True, False]


def test_the_dict_form_round_trips():
    key = DerivedKey("joint_side", {EQUAL: "Ipsi"}, compare_with="side")
    assert DerivedKey.from_dict(key.to_dict()) == key


def test_the_module_loads_no_database_and_no_plotting():
    code = (
        "import sys, scifor.derived\n"
        "print(sorted({'duckdb', 'scidb', 'scistackplot', 'matplotlib'} & "
        "{m.split('.')[0] for m in sys.modules}))\n"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "[]", out.stdout
