"""A fresh plot opens on a PLOT LEVEL (layers plan, Stage 5).

`roles.default_figure_level` is the one owner of how many figures a fresh
plot makes; `default_spec` stores the level and no roles, so the Figure
group shows "One figure per …" from the first render and the level derives
every key's role (`figure_level_roles`). A kind that needs a sample moves an
untouched level up (`roles_for_kind` -> `_level_for_kind`).
"""

import pandas as pd

from scistackplot import LongTable, PlotKind, Role, default_spec, resolve
from scistackplot.model.roles import complete_roles, default_figure_level, roles_for_kind
from scistackplot.model.spec import WHOLE_DATASET


def test_a_1d_variable_opens_one_figure_per_record(series_table):
    spec = default_spec(series_table)
    assert spec.figure_level == "trial"
    assert spec.roles == {}, "the level owns the roles; none are stored"
    roles = complete_roles(spec, series_table)
    assert {roles[k] for k in ("subject", "session", "trial")} == {Role.ITERATE}


def test_a_scalar_variable_opens_one_figure_per_key_above_its_own(scalar_table):
    spec = default_spec(scalar_table)
    assert spec.figure_level == "session"
    roles = complete_roles(spec, scalar_table)
    assert roles["trial"] is Role.GROUP, "its own records side by side on x"
    assert roles["subject"] is Role.ITERATE and roles["session"] is Role.ITERATE
    figures = resolve(spec, scalar_table)
    sessions = scalar_table.frame[["subject", "session"]].drop_duplicates()
    assert len(figures) == len(sessions)


def test_a_one_key_variable_opens_on_the_whole_dataset():
    frame = pd.DataFrame({"subject": ["1", "2", "3"], "Mass": [70.0, 80.0, 75.0]})
    table = LongTable.from_frame(
        frame, factors=["subject"], measures=["Mass"], name="Mass", schema_levels=["subject"]
    )
    spec = default_spec(table)
    assert spec.figure_level == WHOLE_DATASET
    assert complete_roles(spec, table)["subject"] is Role.GROUP


def test_a_sample_needing_kind_goes_one_key_further_up(scalar_table):
    assert default_figure_level(scalar_table, "StepLength") == "session"
    assert default_figure_level(scalar_table, "StepLength", kind=PlotKind.VIOLIN) == "subject"


def test_violin_on_a_fresh_1d_plot_moves_the_level_and_gets_a_sample(series_table):
    spec = default_spec(series_table)
    suggested = roles_for_kind(spec, series_table, PlotKind.VIOLIN)
    assert suggested is not None and suggested.figure_level == "subject"
    applied = suggested.apply(spec).with_settings(kind=PlotKind.VIOLIN)
    roles = complete_roles(applied, series_table)
    assert roles["session"] is Role.GROUP, "x"
    assert roles["trial"] is Role.COLLAPSE, "the sample each violin draws"
    assert resolve(applied, series_table), "it draws"


def test_violin_is_available_from_the_fresh_1d_plot(series_table):
    """Judged on the roles its level move derives, not the (empty) roles the
    suggestion stores: refused for "no sample", it could never be clicked."""
    from scistackplot import capabilities

    report = capabilities(default_spec(series_table), series_table)
    assert report["has_sample"] is False, "the opening draws one record per figure"
    assert "violin" in report["available"]


def test_a_role_set_by_hand_is_never_moved(series_table):
    from dataclasses import replace

    spec = replace(default_spec(series_table), roles={"trial": Role.COLLAPSE})
    assert roles_for_kind(spec, series_table, PlotKind.VIOLIN) is None


def test_a_level_the_user_chose_is_never_moved(series_table):
    from dataclasses import replace

    spec = replace(default_spec(series_table), figure_level="session")
    assert roles_for_kind(spec, series_table, PlotKind.VIOLIN) is None
