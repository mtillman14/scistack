"""Which constituent shapes a Merge takes (.claude/plan-merge-constituent-wrappers.md).

for_columns (iterate / groups) inside a Merge used to be silently ignored
while still changing the key, so it is refused; excl_columns is honoured
(merge-cases.json case 28 holds the rule itself; this holds the for_each path).
"""

import pandas as pd
import pytest

import scifor
from scifor import ColumnSelection, Fixed, Merge, for_each


@pytest.fixture(autouse=True)
def _schema():
    scifor.set_schema(["subject", "trial"])
    yield
    scifor.set_schema([])


GAIT = pd.DataFrame(
    {"subject": [1, 1], "trial": [1, 2], "stride": [10.0, 20.0], "cadence": [5.0, 6.0]}
)
FORCE = pd.DataFrame(
    {"subject": [1, 1], "trial": [2, 1], "force": [0.2, 0.1], "cadence": [7.0, 8.0]}
)


@pytest.mark.parametrize(
    "constituent",
    [
        ColumnSelection(GAIT, ["stride"], iterate=True),
        ColumnSelection(GAIT, None, iterate=True),
        Fixed(ColumnSelection(GAIT, ["stride"], iterate=True), trial=1),
        ColumnSelection(GAIT, [["stride", "cadence"]], iterate=True),
    ],
    ids=["iterate", "iterate-all", "fixed-iterate", "groups"],
)
def test_for_columns_constituent_is_refused(constituent):
    with pytest.raises(ValueError, match="does not apply"):
        Merge(constituent, FORCE, name="m")


def test_plain_and_excl_constituents_are_accepted():
    Merge(ColumnSelection(GAIT, ["stride"]), FORCE, name="m")
    Merge(GAIT, ColumnSelection(FORCE, None, excl_columns=["cadence"]), name="m")


def test_excl_columns_reach_the_function():
    """Before 2026-12-03 for_each ignored excl inside a Merge: 'cadence'
    clashed (or, alone, arrived)."""
    got: list = []

    def fn(merged):
        got.append(merged.copy())
        return 1.0

    for_each(
        fn,
        {"merged": Merge(GAIT, ColumnSelection(FORCE, None, excl_columns=["cadence"]), name="m")},
        outputs=["out"],
        subject=[1],
        as_table=["merged"],
    )
    assert len(got) == 1
    df = got[0]
    assert "cadence" in df.columns and "force" in df.columns
    rows = sorted(zip(df["trial"], df["cadence"], df["force"]))
    assert rows == [(1, 5.0, 0.1), (2, 6.0, 0.2)], df.to_dict("list")


def test_excl_with_columns_combine():
    got: list = []

    def fn(merged):
        got.append(list(merged.columns))
        return 1.0

    for_each(
        fn,
        {"merged": Merge(
            ColumnSelection(GAIT, ["stride", "cadence"], excl_columns=["cadence"]),
            FORCE, name="m")},
        outputs=["out"],
        subject=[1],
    )
    assert got == [["trial", "stride", "force", "cadence"]]
