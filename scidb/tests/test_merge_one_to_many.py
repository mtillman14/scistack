"""A Merge of a coarse variable with a finer one copies the coarse values onto
every finer row (one-to-many), checked by VALUE through scidb's for_each.

Schema [subject, trial]: Var1 is subject-level, Var2 trial-level (trial is the
finest key). Only ``subject`` is shared, so it is the join key. The pure rule
is pinned by docs/claude/merge-cases.json cases 25-26; this test pins the
whole path in front of it (the spread loader's all-NULL ``trial`` column on
Var1 dropped at load, the per-combo filter, drop_constant_keys, merge_frames).
test_coarse_input_broadcast.py only counted calls; this asserts what each call
received, at both iteration levels.
"""

import pandas as pd
import pytest

import scifor as _scifor
from scidb import BaseVariable, Merge, configure_database, for_each

SCHEMA = ["subject", "trial"]
V1 = {"S01": 10.0, "S02": 20.0}
V2 = {("S01", "1"): 0.1, ("S01", "2"): 0.2, ("S02", "1"): 0.3, ("S02", "2"): 0.4}


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "merge_one_to_many.duckdb", SCHEMA)
    for subj, v in V1.items():
        SubjectVar.save(pd.DataFrame({"v1": [v]}), subject=subj)
    for (subj, trial), v in V2.items():
        TrialVar.save(pd.DataFrame({"v2": [v]}), subject=subj, trial=trial)
    yield db
    _scifor.set_schema([])
    db.close()


class SubjectVar(BaseVariable):
    pass


class TrialVar(BaseVariable):
    pass


class MergedOut(BaseVariable):
    pass


def _record(calls):
    def fn(merged):
        assert isinstance(merged, pd.DataFrame), type(merged)
        calls.append(merged.copy())
        return 1.0

    return fn


def _rows(df) -> list[tuple]:
    """(trial, v1, v2) per row, sorted, so row order is not pinned."""
    return sorted(
        (str(t), float(a), float(b)) for t, a, b in zip(df["trial"], df["v1"], df["v2"])
    )


def test_per_subject_call_gets_v1_copied_onto_each_trial(db):
    """Iterating subject only: one call per subject, carrying all its trials,
    with that subject's v1 on every row."""
    calls: list = []
    for_each(
        _record(calls),
        {"merged": Merge(SubjectVar, TrialVar, name="subj_trial")},
        [MergedOut],
        subject=["S01", "S02"],
    )

    assert len(calls) == 2, f"expected one call per subject, got {len(calls)}"
    got = sorted(_rows(df) for df in calls)
    want = sorted(
        [
            [("1", 10.0, 0.1), ("2", 10.0, 0.2)],
            [("1", 20.0, 0.3), ("2", 20.0, 0.4)],
        ]
    )
    assert got == want, f"merged rows per call: {[c.to_dict('list') for c in calls]}"


def test_per_trial_call_gets_its_subjects_v1(db):
    """Iterating subject x trial: each call gets one row, v1 from its subject."""
    calls: list = []
    for_each(
        _record(calls),
        {"merged": Merge(SubjectVar, TrialVar, name="subj_trial")},
        [MergedOut],
        subject=["S01", "S02"],
        trial=["1", "2"],
    )

    assert len(calls) == 4, f"expected one call per subject x trial, got {len(calls)}"
    pairs = sorted(
        (float(df["v1"].iloc[0]), float(df["v2"].iloc[0])) for df in calls
    )
    assert all(len(df) == 1 for df in calls), [len(df) for df in calls]
    assert pairs == [(10.0, 0.1), (10.0, 0.2), (20.0, 0.3), (20.0, 0.4)]


def test_trial_level_first_gives_the_same_rows(db):
    """Constituent order changes column order, never which values pair up."""
    calls: list = []
    for_each(
        _record(calls),
        {"merged": Merge(TrialVar, SubjectVar, name="trial_subj")},
        [MergedOut],
        subject=["S01", "S02"],
    )

    got = sorted(_rows(df) for df in calls)
    assert got == sorted(
        [
            [("1", 10.0, 0.1), ("2", 10.0, 0.2)],
            [("1", 20.0, 0.3), ("2", 20.0, 0.4)],
        ]
    )


class TrialWide(BaseVariable):
    pass


def test_selected_constituent_keeps_its_trial_key(db):
    """Merge(TrialWide["x"], SubjectVar) per subject: the selection keeps the
    varying ``trial`` key (merge-cases.json case 27), so each call holds
    (trial, x, v1) rows. Before 2026-12-03 the selection cut ``trial`` too."""
    for (subj, trial), v in V2.items():
        TrialWide.save(
            pd.DataFrame({"x": [v * 100], "y": [-1.0]}), subject=subj, trial=trial
        )
    calls: list = []
    for_each(
        _record(calls),
        {"merged": Merge(TrialWide["x"], SubjectVar, name="wide_subj")},
        [MergedOut],
        subject=["S01", "S02"],
    )

    assert len(calls) == 2, f"expected one call per subject, got {len(calls)}"
    for df in calls:
        assert list(df.columns) == ["trial", "x", "v1"], list(df.columns)
    got = sorted(
        sorted((str(t), float(x), float(v)) for t, x, v in zip(df["trial"], df["x"], df["v1"]))
        for df in calls
    )
    assert got == sorted(
        [
            [("1", 10.0, 10.0), ("2", 20.0, 10.0)],
            [("1", 30.0, 20.0), ("2", 40.0, 20.0)],
        ]
    ), [c.to_dict("list") for c in calls]


@pytest.mark.parametrize("as_table", [False, True, ["merged"]])
def test_selected_merge_ignores_as_table(db, as_table):
    """as_table= does not reach a Merge: scifor dispatches a Merge to
    _prepare_merge before as_table is read, and scidb's normalizer passes a
    Merge through. So the selected constituent keeps its trial key either way."""
    for (subj, trial), v in V2.items():
        TrialWide.save(
            pd.DataFrame({"x": [v * 100], "y": [-1.0]}), subject=subj, trial=trial
        )
    calls: list = []
    for_each(
        _record(calls),
        {"merged": Merge(TrialWide["x"], SubjectVar, name="wide_subj")},
        [MergedOut],
        subject=["S01", "S02"],
        as_table=as_table,
    )
    assert len(calls) == 2, f"as_table={as_table!r}: {len(calls)} call(s)"
    for df in calls:
        assert list(df.columns) == ["trial", "x", "v1"], (as_table, list(df.columns))
