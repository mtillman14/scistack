"""THE Merge rule against docs/claude/merge-cases.json.

The same file is read by MATLAB's TestMergeCases.m (MATLAB runs the rule
natively on MATLAB tables), so a case added there fails whichever language
has not adopted it. Owner: scifor.merge (drop_constant_keys, merge_frames).
"""

import json
from pathlib import Path

import pandas as pd
import pytest

from scifor.merge import drop_constant_keys, merge_frames, select_constituent_columns

CASES_FILE = Path(__file__).resolve().parents[2] / "docs" / "claude" / "merge-cases.json"

ERROR_FRAGMENTS = {
    "conflict": (KeyError, "Column name conflict in Merge"),
    "empty": (ValueError, "has no rows"),
    "heights": (ValueError, "different row counts"),
    "no_key": (ValueError, "no shared schema column"),
    "unmatched": (ValueError, "Merge would drop rows"),
    "many_to_many": (ValueError, "both repeat key values"),
}


def _cases() -> list[dict]:
    if not CASES_FILE.exists():
        raise AssertionError(f"Shared Merge cases not found at {CASES_FILE}.")
    data = json.loads(CASES_FILE.read_text(encoding="utf-8"))
    return [c for c in data["cases"] if "python" in c.get("applies_to", ["python"])]


def _run(case: dict) -> pd.DataFrame:
    keys = case["schema_keys"]
    parts = [pd.DataFrame(p) for p in case["parts"]]
    drop = case.get("drop") or [False] * len(parts)
    parts = [drop_constant_keys(p, keys)[0] if d else p for p, d in zip(parts, drop)]
    select = case.get("select") or [None] * len(parts)
    exclude = case.get("exclude") or [None] * len(parts)
    parts = [
        select_constituent_columns(p, s or [], keys, excl=e or ()) if (s or e) else p
        for p, s, e in zip(parts, select, exclude)
    ]
    return merge_frames(
        parts, keys, positional=case.get("positional", True), how=case.get("how", "exact")
    )


@pytest.mark.parametrize("case", _cases(), ids=lambda c: f"{c['id']:02d}-{c['name']}")
def test_merge_case(case):
    if "error" in case:
        exc, fragment = ERROR_FRAGMENTS[case["error"]]
        with pytest.raises(exc, match=fragment):
            _run(case)
        return
    got = _run(case)
    # JSON null = an expected NaN (a NaN-padded cell, how != "exact").
    want = pd.DataFrame(
        {k: [float("nan") if x is None else x for x in v] for k, v in case["expect"].items()}
    )
    assert list(got.columns) == list(want.columns)
    pd.testing.assert_frame_equal(
        got.reset_index(drop=True), want, check_dtype=False
    )


def test_every_error_kind_is_covered():
    kinds = {c["error"] for c in _cases() if "error" in c}
    assert kinds == set(ERROR_FRAGMENTS)


def test_drop_constant_keys_reports_dropped_values():
    df = pd.DataFrame({"subject": [1, 1], "trial": [1, 2], "x": [5, 6]})
    out, dropped = drop_constant_keys(df, ["subject", "trial"])
    assert list(out.columns) == ["trial", "x"]
    assert dropped == {"subject": 1}


def test_column_clashes_names_every_port_delivering_a_data_column():
    """THE clash rule as a question (scifor.merge.column_clashes): the GUI
    Merge panel warns from it, _merge_two raises from it."""
    from scifor.merge import column_clashes

    got = column_clashes(
        {"m0": ["subject", "trial", "stride", "cadence"],
         "m1": ["subject", "cadence", "force"],
         "m2": ["trial", "cadence", "force"]},
        ["subject", "trial"],
    )
    assert got == {"cadence": ["m0", "m1", "m2"], "force": ["m1", "m2"]}
    assert column_clashes({"a": ["x"], "b": ["x"]}, None) == {}
