"""Derived keys in a figure (plan-derived-keys-and-group-by-structure, A1):
keys read from a table-valued variable's column names, and keys read from
another key's levels (what a Combine drew). The owner's own rules are in
test_derived_keys_owner.py.

The user's check case (2026-12-12): ``JointAngles`` is a table with columns
LHIP, RHIP, LKNEE, RKNEE, LANKLE, RANKLE; ``SPM`` a table with columns HIP,
KNEE, ANKLE saying where the two sides differ. Wanted: three FIGURES, one
per joint; in each a mean ± spread line per side (L blue, R red), and the
x stretch where they differ shaded red. No schema change.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model.derived import DerivedKey
from scistackplot.reduce.layers import build_layer_table

KEYS = ["subject", "trial"]
SUBJECTS, TRIALS = ["01", "02"], ["1", "2"]
JOINTS, SIDES = ["HIP", "KNEE", "ANKLE"], ["L", "R"]
COLUMNS = [f"{side}{joint}" for joint in JOINTS for side in SIDES]
N = 11
JOINT = {column: column[1:] for column in COLUMNS}
SIDE = {column: column[0] for column in COLUMNS}
#: Per joint, the samples where the sides differ (a true / false mask).
DIFFERS = {"HIP": (2, 4), "KNEE": (5, 5), "ANKLE": (7, 9)}


def _trace(subject: str, trial: str, column: str) -> np.ndarray:
    """A flat trace whose height names its cell: 100*joint + 10*side +
    subject + trial/10, so every mean is worked out by hand."""
    height = 100 * JOINTS.index(JOINT[column]) + 10 * SIDES.index(SIDE[column])
    return np.full(N, height + SUBJECTS.index(subject) + TRIALS.index(trial) / 10)


def _angles() -> LongTable:
    rows = [
        {"subject": s, "trial": t, "ColName": column, "JointAngles": list(_trace(s, t, column))}
        for s in SUBJECTS for t in TRIALS for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=[*KEYS, "ColName"], measures=["JointAngles"], name="JointAngles",
        schema_levels=KEYS, field_factors=["ColName"],
    )


def _spm() -> LongTable:
    """One record for the whole dataset: a mask per joint."""
    rows = []
    for joint, (first, last) in DIFFERS.items():
        mask = np.zeros(N)
        mask[first:last + 1] = 1
        rows.append({"ColName": joint, "SPM": list(mask)})
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["ColName"], measures=["SPM"], name="SPM", schema_levels=[],
        field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _angles() if variable == "JointAngles" else _spm()


#: ONE Joint for both variables: it names JointAngles' columns and SPM's.
#: Side names only JointAngles' columns, so it says nothing about SPM.
DERIVED_KEYS = {
    "Joint": DerivedKey(None, {**JOINT, **{joint: joint for joint in JOINTS}}),
    "Side": DerivedKey(None, SIDE),
}


def _spec(**fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")}, group_by=["Joint", "Side"], colour_by="Side")],
        derived_keys=DERIVED_KEYS,
        figure_level="Joint",
        key_order=["Joint", "Side", "subject", "trial"],
        colors={"Side": {"L": "blue", "R": "red"}},
        **fields,
    )


# --- the user's figure ------------------------------------------------------------


def test_one_figure_per_joint_a_mean_line_per_side(caplog):
    spec = _spec()
    with caplog.at_level(logging.DEBUG):
        table = build_layer_table(spec, table_for)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert [str(f.figure_key["Joint"]) for f in figures] == JOINTS, "three figures, not panels"
    assert "fields=['ColName'] -> averaged (keys read from their names)" in caplog.text
    for figure in figures:
        joint = str(figure.figure_key["Joint"])
        (panel,) = figure.panels
        assert figure.color_factor == "Side" and [str(v) for v in figure.color_order] == SIDES
        assert "__y_low" in panel.frame.columns, "a mean with its spread"
        first = panel.frame[panel.frame["__x"] == 0]
        got = {str(side): round(float(y), 6) for side, y in zip(first["__color"], first["__y"])}
        expected = {
            side: round(float(np.mean([_trace(s, t, f"{side}{joint}")[0] for s in SUBJECTS for t in TRIALS])), 6)
            for side in SIDES
        }
        assert got == expected, "each side's line is the mean over subjects and trials of ITS column"
    drawn = sp.render_plotly(figures[0])
    data = (drawn if isinstance(drawn, dict) else drawn.to_dict())["data"]
    colours = {t["name"]: t["line"]["color"] for t in data if t.get("showlegend")}
    assert colours == {"L": "#0000ff", "R": "#ff0000"}


def test_leaving_side_out_of_group_by_averages_the_two_columns():
    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")}, group_by=["Joint"])],
        derived_keys=DERIVED_KEYS, figure_level="Joint", key_order=["Joint", "Side", "subject", "trial"],
    )
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    for figure in figures:
        joint = str(figure.figure_key["Joint"])
        (panel,) = figure.panels
        first = panel.frame[panel.frame["__x"] == 0]
        assert len(first) == 1, "one mean line"
        assert round(float(first["__y"].iloc[0]), 6) == round(float(np.mean(
            [_trace(s, t, f"{side}{joint}")[0] for s in SUBJECTS for t in TRIALS for side in SIDES]
        )), 6)


def test_a_region_variable_sharing_the_key_by_name_is_shaded_in_its_own_figure(caplog):
    """SPM has columns HIP, KNEE, ANKLE and the identity key Joint. It
    carries the figure's key, so each figure gets its own column: no "pick
    one column" question."""
    spec = _spec()
    spec = PlotSpec.from_dict({
        **spec.to_dict(),
        "layers": [
            *[layer.to_dict() for layer in spec.layers],
            Layer("SPM", PlotKind.AXIS_LINE, {"value": Slot("SPM")}, span="mask", colour="red").to_dict(),
        ],
    })
    with caplog.at_level(logging.DEBUG):
        table = build_layer_table(spec, table_for)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert "axis line SPM: 3 columns, one per ['Joint']: placed by it" in caplog.text
    for figure in figures:
        first, last = DIFFERS[str(figure.figure_key["Joint"])]
        regions = [(m.low, m.high, m.colour) for panel in figure.panels for m in panel.references]
        assert regions == [(first - 0.5, last + 0.5, "red")]


def test_the_rail_is_told_the_keys_like_any_other():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    caps = sp.capabilities(spec, table, schema_keys=KEYS)
    assert [e["level"] for e in caps["figure_levels"]] == ["*", "Joint", "Side", "subject", "trial"]
    by_level = {e["level"]: e for e in caps["figure_levels"]}
    assert by_level["Joint"]["available"] and by_level["Joint"]["kind"] == "variable"
    (layer,) = caps["layers"]
    told = layer["group_by"]
    assert told["figure_keys"] == ["Joint"]
    # The column factor is offered too, innermost and not ticked (2026-12-13):
    # the columns are averaged within each mark until the set names them.
    assert [(o["key"], o["chosen"]) for o in told["offers"]] == [
        ("Side", True), ("subject", False), ("trial", False), ("ColName", False),
    ]
    assert told["marks_text"] == "One line per Side: the mean over subject, trial, ColName."


def test_without_a_figure_per_joint_the_keys_nest_innermost():
    """Nothing moved in the Grouping order: one figure of everything, the
    keys the last rows of the list."""
    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")})],
        derived_keys=DERIVED_KEYS, figure_level="*",
    )
    table = build_layer_table(spec, table_for)
    assert sp.capabilities(spec, table, schema_keys=KEYS)["key_order"] == ["subject", "trial", "Joint", "Side"]
    (figure,) = sp.resolve(spec, table)
    assert sum(panel.frame["__series"].nunique() for panel in figure.panels) == len(SUBJECTS) * len(TRIALS) * len(COLUMNS)


def test_derived_keys_survive_the_wire():
    spec = _spec()
    assert PlotSpec.from_dict(spec.to_dict()).derived_keys == DERIVED_KEYS
    assert PlotSpec.from_dict(PlotSpec(layers=[]).to_dict()).derived_keys == {}


def test_a_stored_combine_or_column_key_is_not_read_and_says_so(caplog):
    """Beta, no migration: the old fields are dropped with one line."""
    raw = {**PlotSpec(layers=[]).to_dict(), "level_groups": [{"name": "Phase", "source": "session"}],
           "column_keys": {"JointAngles": {"Joint": JOINT}}}
    with caplog.at_level(logging.WARNING):
        spec = PlotSpec.from_dict(raw)
    assert spec.derived_keys == {}
    assert "this plot stores level_groups and column_keys, which became derived keys: not read" in caplog.text


# --- a key from another key's levels (what a Combine drew) ------------------------

COHORT = {"Cohort": DerivedKey("subject", {"01": "young", "02": "young", "03": "old"})}
MASS = {("01", "1"): 1.0, ("01", "2"): 3.0, ("02", "1"): 10.0, ("02", "2"): 30.0, ("03", "1"): 100.0, ("03", "2"): 300.0}


def _mass() -> LongTable:
    rows = [{"subject": s, "trial": t, "Mass": v} for (s, t), v in MASS.items()]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=KEYS, measures=["Mass"], name="Mass", schema_levels=KEYS,
    )


def _bars(group_by, **fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")}, group_by=group_by)],
        derived_keys=COHORT, figure_level="*", **fields,
    )


def _heights(spec, source=None) -> dict:
    from scistackplot.sources.frame import DataFrameSource

    source = source or DataFrameSource(_mass())
    (figure,) = sp.resolve(spec, source.layer_table(spec))
    (panel,) = figure.panels
    names = [c for c in ("__x", "__series") if c in panel.frame.columns]
    return {
        tuple(str(v) for v in row[:-1]) if len(names) > 1 else str(row[0]): round(float(row[-1]), 6)
        for row in panel.frame[[*names, "__y"]].itertuples(index=False)
    }


def test_a_bar_per_cohort_is_the_mean_of_its_subjects_means():
    """Group by Cohort alone: the source (subject) is averaged WITHIN each
    cohort, a mean of the subjects' means. young = mean(mean(1, 3),
    mean(10, 30)) = 11; old = mean(100, 300) = 200."""
    assert _heights(_bars(["Cohort"])) == {"young": 11.0, "old": 200.0}


def test_the_source_can_be_grouped_by_beside_its_derived_key():
    """The source stays a key: Cohort and subject together is a bar per
    subject, clustered by cohort."""
    spec = _bars(["Cohort", "subject"])
    table = build_layer_table(spec, lambda v, g: _mass())
    assert sp.capabilities(spec, table, schema_keys=KEYS)["key_order"] == ["Cohort", "subject", "trial"]
    (figure,) = sp.resolve(spec, table)
    (panel,) = figure.panels
    assert sorted(round(float(y), 6) for y in panel.frame["__y"]) == [2.0, 20.0, 200.0]


def test_one_figure_per_cohort():
    spec = PlotSpec(
        layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")}, group_by=["Cohort", "subject"])],
        derived_keys=COHORT, figure_level="Cohort",
    )
    figures = sp.resolve(spec, build_layer_table(spec, lambda v, g: _mass()))
    assert [str(f.figure_key["Cohort"]) for f in figures] == ["young", "old"]
    assert [len(f.panels[0].frame) for f in figures] == [2, 1]


def test_a_subject_with_no_cohort_is_left_out_and_the_layer_says_so():
    partial = {"Cohort": DerivedKey("subject", {"01": "young", "02": "young"})}
    spec = PlotSpec(
        layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")}, group_by=["Cohort"])],
        derived_keys=partial, figure_level="*",
    )
    table = build_layer_table(spec, lambda v, g: _mass())
    assert table.layer_notes == {"Mass": ["1 level(s) of subject have no Cohort and are left out: 03."]}
    assert set(table.frame["subject"]) == {"01", "02"}


# --- the project's keys a plot uses (sources.base.spec_in_use) ----------------------


def _project_source(project):
    from scistackplot.model.derived import ProjectKey
    from scistackplot.sources.frame import DataFrameSource

    class Project(DataFrameSource):
        def project_keys(self):
            return {name: ProjectKey(name, derived=key) for name, key in project.items()}

    return Project(_mass())


def _plain(group_by, **fields) -> PlotSpec:
    return PlotSpec(layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")}, group_by=group_by)], figure_level="*", **fields)


def test_a_plot_has_a_project_key_it_names_in_uses():
    assert _heights(_plain(["Cohort"], uses=["Cohort"]), _project_source(COHORT)) == {"young": 11.0, "old": 200.0}


def test_a_project_key_a_plot_does_not_name_does_nothing_to_it():
    """The key board's "Not used" row: no column, no row dropped."""
    source = _project_source({"Cohort": DerivedKey("subject", {"01": "young"})})
    table = source.layer_table(_plain(["subject"]))
    assert not table.has_factor("Cohort")
    assert set(table.frame["subject"]) == {"01", "02", "03"}, "02 and 03 have no Cohort and are still there"
    used = source.layer_table(_plain(["subject"], uses=["Cohort"]))
    assert used.has_factor("Cohort") and set(used.frame["subject"]) == {"01"}


def test_a_definition_written_into_the_spec_wins_over_the_projects():
    """A script's own ``derived_keys``: 01 alone is young here."""
    own = {"Cohort": DerivedKey("subject", {"01": "young", "02": "old", "03": "old"})}
    spec = _plain(["Cohort"], uses=["Cohort"], derived_keys=own)
    assert _heights(spec, _project_source(COHORT)) == {"young": 2.0, "old": 110.0}


def test_a_used_key_the_project_no_longer_has_is_logged_and_the_plot_still_draws(caplog):
    source = _project_source(COHORT)
    with caplog.at_level(logging.WARNING):
        table = source.layer_table(_plain(["subject"], uses=["Gone"]))
    assert not table.has_factor("Gone")
    assert "uses ['Gone'], which the project does not have" in caplog.text


def test_spec_in_use_writes_the_definitions_in_and_is_idempotent():
    source = _project_source(COHORT)
    spec = _plain(["Cohort"], uses=["Cohort"])
    lowered = source.spec_in_use(spec)
    assert lowered.derived_keys == COHORT and lowered.uses == ["Cohort"]
    assert source.spec_in_use(lowered) is lowered
    assert source.spec_in_use(_plain(["subject"])).derived_keys == {}, "nothing named, nothing written"


def test_an_edited_project_key_is_a_new_table_not_the_cached_one():
    project = dict(COHORT)
    source = _project_source(project)
    spec = _plain(["Cohort"], uses=["Cohort"])
    first = source.layer_table(spec)
    assert source.layer_table(spec) is first, "unchanged keys: the cached table"
    project["Cohort"] = DerivedKey("subject", {"01": "a", "02": "b", "03": "b"})
    again = source.layer_table(spec)
    assert again is not first and again.factor("Cohort").levels == ["a", "b"]


def test_a_table_evicted_between_asking_and_taking_is_rebuilt_not_a_key_error():
    """Request threads share one table cache and each insert evicts the
    oldest entry. ``key in memo`` then ``memo[key]`` raised KeyError when
    another thread's insert fell between the two: a 400 on
    /api/plot/resolve while keys were being typed (2026-12-12; every typed
    level is a new stacked table). The read is one ``get`` now."""
    from scistackplot.sources.frame import DataFrameSource

    class Racing(dict):
        """Says the key is there, then loses it before it is read."""

        def __contains__(self, key):
            there = super().__contains__(key)
            if there:
                super().pop(key)
            return there

    source = DataFrameSource(_angles())
    first = source.get_table(["JointAngles"])
    memo = Racing(source._current_table_cache())
    source._current_table_cache = lambda: memo
    again = source.get_table(["JointAngles"])
    assert again.frame.equals(first.frame)


# --- the y title of a figure per field ---------------------------------------------


def _field_figures(**fields):
    """One figure per FIELD of JointAngles (its ColName), its mean line."""
    from scistackplot import Role

    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")})],
        roles={"ColName": Role.ITERATE, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        **fields,
    )
    return sp.resolve(spec, _angles())


def test_a_figure_per_field_is_titled_on_y_by_its_field():
    """Asked for 2026-12-13: a struct variable drawn one figure per field
    names each y axis by the field, not by the variable on every figure."""
    figures = _field_figures()
    assert [f.labels.y for f in figures] == [str(f.figure_key["ColName"]) for f in figures]
    assert sorted(f.labels.y for f in figures) == sorted(COLUMNS)


def test_the_field_y_title_is_the_labels_sections_alias_and_a_typed_label_wins():
    from scistackplot import Alias, StyleOptions

    aliased = _field_figures(aliases={"ColName": Alias(levels={"LHIP": "Left hip (deg)"})})
    by_field = {str(f.figure_key["ColName"]): f.labels.y for f in aliased}
    assert by_field["LHIP"] == "Left hip (deg)", "the alias, not the raw field name"
    assert by_field["RHIP"] == "RHIP", "a field with no alias keeps its name"

    typed = _field_figures(style=StyleOptions(y_label="Angle"))
    assert {f.labels.y for f in typed} == {"Angle"}


def test_a_figure_per_key_read_from_the_field_names_is_titled_by_its_level():
    spec = _spec()
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    assert [f.labels.y for f in figures] == JOINTS


def test_a_field_per_panel_titles_each_panel_and_the_figure_keeps_the_variables_name():
    from scistackplot import Alias, Role
    from scistackplot.render.base import panel_y_title

    spec = PlotSpec(
        layers=[Layer("JointAngles", PlotKind.LINE, {"value": Slot("JointAngles")})],
        roles={"ColName": Role.FACET, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        aliases={"ColName": Alias(levels={"LHIP": "Left hip (deg)"})},
    )
    (figure,) = sp.resolve(spec, _angles())
    assert figure.labels.y == "JointAngles"
    titles = {panel_y_title(figure, panel, leftmost=False) for panel in figure.panels}
    assert titles == {"Left hip (deg)", *(c for c in COLUMNS if c != "LHIP")}
