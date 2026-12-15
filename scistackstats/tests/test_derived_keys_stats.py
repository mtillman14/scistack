"""Derived keys in statistics (plan-derived-keys-and-group-by-structure, A2).

A statistic reads the SAME derived keys a plot does: the project's keys its
design names in ``uses`` (the source owns which, ``BaseSource.spec_in_use``;
``scistackplot.reduce.derived_keys`` what a key does to a table). ``Cohort`` is read off ``subject``: S01 to S03 are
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

    def project_keys(self):
        from scistackplot.model.derived import ProjectKey

        return {name: ProjectKey(name, derived=key) for name, key in self._project_keys.items()}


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


def test_a_statistic_groups_by_a_project_key_its_design_uses(caplog):
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS, uses=["Cohort"]))
    with caplog.at_level(logging.INFO):
        got = _means(spec, Project(popcorn_table(), COHORT))
    _same(got, _expected(YOUNG_FIRST_3))
    assert {n for n, _ in got.values()} == {3}, "three people per cohort"
    assert "[derived_keys] Ratings: {'Cohort': (['young', 'old'], 'from subject')}" in caplog.text


def test_a_definition_written_into_the_design_wins_over_the_projects():
    own = {"Cohort": DerivedKey("subject", YOUNG_FIRST_2)}
    spec = StatsSpec(design=bar_spec(roles=ROLES, groups=GROUPS, uses=["Cohort"], derived_keys=own))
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


# --- a named where= in statistics (plan-named-where-filters, stage 4) ----------------
#
# Each person has a favourite brand (S01, S02: Acme; S03, S04: Butter; S05,
# S06: Corn). ``Favourite`` compares that with the brand rated: a comparison
# key, "Own" where they are the same and "Other" where they differ.

FAVOURITE_OF = {s: ["Acme", "Butter", "Corn"][i // 2] for i, s in enumerate(SUBJECTS)}
FAVOURITE = {
    "FavouriteBrand": DerivedKey("subject", FAVOURITE_OF),
    "Favourite": DerivedKey("FavouriteBrand", {"equal": "Own", "differ": "Other"}, compare_with="brand"),
}


def _own(frame):
    return frame.assign(Favourite=lambda f: (f["subject"].map(FAVOURITE_OF) == f["brand"]).map({True: "Own", False: "Other"}))


def test_a_named_comparison_is_a_factor_of_a_statistic():
    """Grouped by the comparison key: a person's mean rating of their own
    brand against their mean over the other two, by hand."""
    roles = {
        "Favourite": Role.GROUP, "FavouriteBrand": Role.COLLAPSE,
        "brand": Role.COLLAPSE, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE,
    }
    spec = StatsSpec(design=bar_spec(roles=roles, groups=["Favourite"], derived_keys=FAVOURITE))
    (block,) = describe_table(spec, load_tables(DataFrameSource(popcorn_table()), spec)).blocks
    assert block.layers == ["Favourite"]
    (section,) = block.sections
    got = {cell.column["Favourite"]: cell.stats["mean"] for cell in section.cells}
    # The data is balanced (every person rates every brand twice), so the
    # mean is the same whichever key is the unit: the mean of the people's means.
    per_subject = _own(popcorn_frame()).groupby(["Favourite", "subject"])["Ratings"].mean()
    expected = per_subject.groupby("Favourite").mean()
    assert set(got) == {"Own", "Other"}
    for outcome, mean in expected.items():
        assert got[outcome] == pytest.approx(float(mean)), outcome


def test_a_named_comparison_filters_the_rows_of_a_statistic():
    """The filter on its level ("only Own"): each brand is rated only by the
    two people whose favourite it is."""
    from scistackplot.model.spec import Filter

    design = bar_spec(derived_keys=FAVOURITE, filters=[Filter("Favourite", include=["Own"])])
    spec = StatsSpec(design=design)
    tables = load_tables(DataFrameSource(popcorn_table()), spec)
    (block,) = describe_table(spec, tables).blocks
    assert block.unit == "subject"
    # One section per favourite brand (a key with no role of its own); a
    # brand has people only in its own section.
    cells = [cell for section in block.sections for cell in section.cells if cell.stats["n"]]
    assert len(cells) == 3, "each brand once: only where it is the person's favourite"
    got = {cell.column["brand"]: (cell.stats["n"], cell.stats["mean"]) for cell in cells}
    own = _own(popcorn_frame())
    own = own[own["Favourite"] == "Own"]
    per_subject = own.groupby(["brand", "subject"])["Ratings"].mean()
    for brand, row in per_subject.groupby("brand").agg(["size", "mean"]).iterrows():
        assert got[brand][0] == int(row["size"]) == 2, brand
        assert got[brand][1] == pytest.approx(float(row["mean"])), brand


def test_a_project_key_is_used_only_by_a_design_that_names_it():
    """A key the design does not name is "Not used": it is not handed the
    key, and loses no row to it."""
    project = Project(popcorn_table(), FAVOURITE)
    plain = StatsSpec(design=bar_spec())
    table = load_tables(project, plain)["Ratings"]
    assert "Favourite" not in table.frame.columns
    used = StatsSpec(design=bar_spec(uses=["Favourite"]))
    assert set(load_tables(project, used)["Ratings"].frame["Favourite"]) == {"Own", "Other"}
