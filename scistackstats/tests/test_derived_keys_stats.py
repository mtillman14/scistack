"""Derived keys in statistics (plan-derived-keys-and-group-by-structure, A2).

A statistic reads the SAME derived keys a plot does: the project's, with the
design's own winning by name (the source owns the merge,
``BaseSource.derived_keys_for``; ``scistackplot.reduce.derived_keys`` what a
key does to a table). ``Cohort`` is read off ``subject``: S01 to S03 are
young, S04 to S06 old, so a cohort is a between-subject factor.
"""

from __future__ import annotations

import logging

import pytest

from conftest import bar_spec, popcorn_frame, popcorn_table
from scistackplot import DerivedKey, Role
from scistackplot.sources.frame import DataFrameSource
from scistackstats import StatsSpec, describe_table, load_tables

from conftest import SUBJECTS

YOUNG_FIRST_3 = {s: ("young" if i < 3 else "old") for i, s in enumerate(SUBJECTS)}
YOUNG_FIRST_2 = {s: ("young" if i < 2 else "old") for i, s in enumerate(SUBJECTS)}
COHORT = {"Cohort": DerivedKey("subject", YOUNG_FIRST_3)}
#: Cohort between people, brand within them; a person is the unit.
ROLES = {"Cohort": Role.GROUP, "brand": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}
GROUPS = ["Cohort", "brand"]


class Project(DataFrameSource):
    def __init__(self, table, keys):
        super().__init__(table)
        self._project_keys = keys

    def project_derived_keys(self):
        return dict(self._project_keys)


def _means(spec: StatsSpec, source) -> dict[tuple[str, str], tuple[int, float]]:
    """``{(cohort, brand): (n, mean)}`` of the Descriptives table."""
    (block,) = describe_table(spec, load_tables(source, spec)).blocks
    assert sorted(block.layers) == ["Cohort", "brand"] and block.unit == "subject"
    (section,) = block.sections
    return {
        (cell.column["Cohort"], cell.column["brand"]): (cell.stats["n"], cell.stats["mean"])
        for cell in section.cells
    }


def _expected(mapping: dict[str, str]) -> dict[tuple[str, str], tuple[int, float]]:
    """Per cohort and brand: how many people, and the mean over them of each
    person's mean rating of that brand (trials averaged first)."""
    raw = popcorn_frame()
    raw = raw[raw["subject"].isin(mapping)].assign(Cohort=lambda f: f["subject"].map(mapping))
    per_subject = raw.groupby(["Cohort", "brand", "subject"])["Ratings"].mean()
    cells = per_subject.groupby(["Cohort", "brand"]).agg(["size", "mean"])
    return {key: (int(row["size"]), float(row["mean"])) for key, row in cells.iterrows()}


def _same(got, expected) -> None:
    assert set(got) == set(expected)
    for key, (n, mean) in expected.items():
        assert got[key][0] == n, key
        assert got[key][1] == pytest.approx(mean), key


def test_a_statistic_groups_by_a_project_key_it_never_declared(caplog):
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS))
    with caplog.at_level(logging.INFO):
        got = _means(spec, Project(popcorn_table(), COHORT))
    _same(got, _expected(YOUNG_FIRST_3))
    assert {n for n, _ in got.values()} == {3}, "three people per cohort"
    assert "[derived_keys] Ratings: {'Cohort': (['young', 'old'], 'from subject')}" in caplog.text


def test_the_designs_own_definition_overrides_the_projects():
    own = {"Cohort": DerivedKey("subject", YOUNG_FIRST_2)}
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS, derived_keys=own))
    got = _means(spec, Project(popcorn_table(), COHORT))
    _same(got, _expected(YOUNG_FIRST_2))
    assert {cohort: n for (cohort, _), (n, _) in got.items()} == {"young": 2, "old": 4}


def test_a_design_with_its_own_key_needs_no_project():
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS, derived_keys=COHORT))
    got = _means(spec, DataFrameSource(popcorn_table()))
    _same(got, _expected(YOUNG_FIRST_3))


def test_a_person_with_no_cohort_is_left_out_and_logged(caplog):
    partial = {"Cohort": DerivedKey("subject", {s: c for s, c in YOUNG_FIRST_3.items() if s != "S06"})}
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS, derived_keys=partial))
    with caplog.at_level(logging.WARNING):
        tables = load_tables(DataFrameSource(popcorn_table()), spec)
    assert set(tables["Ratings"].frame["subject"]) == set(SUBJECTS) - {"S06"}
    assert "1 level(s) of subject have no Cohort and are left out: S06." in caplog.text
