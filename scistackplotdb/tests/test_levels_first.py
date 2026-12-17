"""Levels first, against a real database: "One mark per <key>" decides what a
layer averages, and the exported code draws the same marks.

Plan ``.claude/plan-plot-studio-levels-first-rail.md`` (Stage 1); the rules
are ``scistackplot.model.levels``' and are pinned in detail, with hand-worked
numbers, in ``scistackplot/tests/test_layer_level.py``. Here the same spec is
loaded through ``ScidbSource`` (DuckDB, the real loader) and the generated
endpoint is RUN and its bars compared with the preview's: asserting on the
generated text would pass while the two drifted apart.

3 subjects x 2 sessions x 2 trials of ``StepLength`` (one value per record)
and ``Signal`` (a 1-D trace per record).
"""

from __future__ import annotations

import inspect

import numpy as np
import pytest
from conftest import SESSIONS, SUBJECTS, TRIALS
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot, capabilities, resolve
from scistackplot.model.roles import complete_assignment
from scistackplot.reduce.resolved import Y

from scistackplotdb import ScidbSource, generate_endpoint

pytest.importorskip("seaborn")

KEYS = ["subject", "session", "trial"]


def _bars(level: str | None, *, figure: str = "subject", mark: str | None = None) -> PlotSpec:
    return PlotSpec(
        name="Steps",
        layers=[Layer("StepLength", PlotKind.BAR, {"value": Slot("StepLength")}, level=level)],
        figure_level=figure,
        mark_level=mark,
    )


def _lines(level: str | None, *, mark: str | None = None) -> PlotSpec:
    return PlotSpec(
        name="Signal",
        layers=[Layer("Signal", PlotKind.LINE, {"value": Slot("Signal")}, level=level)],
        figure_level="subject",
        mark_level=mark,
    )


def _values(source: ScidbSource) -> dict[tuple[str, str, str], float]:
    frame = source.get_table(["StepLength"]).frame
    return {(r.subject, r.session, r.trial): float(r.StepLength) for r in frame.itertuples()}


def _heights(spec: PlotSpec, table) -> list[list[float]]:
    """Each figure's bar heights, in x order."""
    return [
        [round(float(v), 6) for panel in plot.panels for v in panel.frame[Y]]
        for plot in resolve(spec, table)
    ]


def test_a_bar_per_trial_is_every_record(seeded):
    source = ScidbSource(seeded)
    spec = _bars("trial")
    table = source.layer_table(spec)
    roles = complete_assignment(spec, table).roles
    assert (roles["subject"], roles["session"], roles["trial"]) == (Role.ITERATE, Role.GROUP, Role.GROUP)
    values = _values(source)
    assert _heights(spec, table) == [
        [round(values[(s, ses, t)], 6) for ses in SESSIONS for t in TRIALS] for s in SUBJECTS
    ]


def test_a_bar_per_session_is_the_mean_of_that_sessions_trials(seeded):
    source = ScidbSource(seeded)
    spec = _bars("session")
    table = source.layer_table(spec)
    roles = complete_assignment(spec, table).roles
    assert (roles["session"], roles["trial"]) == (Role.GROUP, Role.COLLAPSE)
    values = _values(source)
    assert _heights(spec, table) == [
        [round(float(np.mean([values[(s, ses, t)] for t in TRIALS])), 6) for ses in SESSIONS]
        for s in SUBJECTS
    ]


def test_the_figures_mark_level_is_the_layers_until_it_names_its_own(seeded):
    source = ScidbSource(seeded)
    inherited, own = _bars(None, mark="session"), _bars("session")
    assert _heights(inherited, source.layer_table(inherited)) == _heights(own, source.layer_table(own))
    overridden = _bars("trial", mark="session")
    assert len(_heights(overridden, source.layer_table(overridden))[0]) == len(SESSIONS) * len(TRIALS)


def test_a_line_per_session_is_one_mean_per_session_and_per_trial_every_trace(seeded):
    source = ScidbSource(seeded)
    per_trial = _lines("trial")
    figure = resolve(per_trial, source.layer_table(per_trial))[0]
    assert sum(p.frame["__series"].nunique() for p in figure.panels) == len(SESSIONS) * len(TRIALS)
    per_session = _lines("session")
    table = source.layer_table(per_session)
    (panel,) = resolve(per_session, table)[0].panels
    assert panel.frame["__series"].nunique() == len(SESSIONS)
    assert {"__y_low", "__y_high"} <= set(panel.frame.columns)
    # The drawn mean at the first sample is the mean of that session's traces.
    raw = source.get_table(["Signal"]).frame
    first = raw[raw["subject"] == SUBJECTS[0]]
    expected = sorted(
        round(float(np.mean([np.asarray(v)[0] for v in first[first["session"] == ses]["Signal"]])), 6)
        for ses in SESSIONS
    )
    start = panel.frame["__x"].min()
    assert sorted(round(float(v), 6) for v in panel.frame[panel.frame["__x"] == start][Y]) == expected


def test_the_rail_is_told_what_each_level_averages_and_which_figures_are_possible(seeded):
    source = ScidbSource(seeded)
    spec = _bars(None, mark="session")
    caps = capabilities(spec, source.layer_table(spec), schema_keys=KEYS)
    (layer,) = caps["layers"]
    assert layer["level"] == "session" and layer["group_by"]["stored"] is False
    assert layer["averages"] == ["trial"]
    assert [(o["key"], o["chosen"], o["available"]) for o in layer["group_by"]["offers"]] == [
        ("session", True, True), ("trial", False, True),
    ]
    assert layer["group_by"]["figure_keys"] == ["subject"]
    assert all(e["available"] for e in caps["figure_levels"])
    # Mass is recorded per subject: no figure per session or per trial.
    mass = PlotSpec(layers=[Layer("Mass", PlotKind.BAR, {"value": Slot("Mass")})], figure_level="*")
    caps = capabilities(mass, source.layer_table(mass), schema_keys=KEYS)
    assert [(e["level"], e["available"]) for e in caps["figure_levels"]] == [
        ("*", True), ("subject", True), ("session", False), ("trial", False),
    ]
    assert "Mass is recorded per subject" in caps["figure_levels"][2]["reason"]


@pytest.mark.parametrize("level", ["trial", "session", "subject"])
def test_the_exported_code_draws_the_previews_bars(seeded, level):
    """Run the generated endpoint on one subject's rows (what ``for_each``
    hands it, one figure per subject) and compare bar heights."""
    import matplotlib.pyplot as plt

    source = ScidbSource(seeded)
    spec = _bars(level)
    table = source.layer_table(spec)
    code = generate_endpoint(spec, table)
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    frame = source.get_table(["StepLength"]).frame
    one = frame[frame["subject"] == SUBJECTS[0]][[*KEYS, "StepLength"]].reset_index(drop=True)
    args = ["figure.png" if p == "filename" else one for p in inspect.signature(function).parameters]
    figure = function(*args)
    try:
        drawn = sorted(
            round(float(patch.get_height()), 6)
            for ax in figure.axes
            for patch in ax.patches
            if patch.get_width() > 0 and patch.get_height() != 0
        )
    finally:
        plt.close(figure)
    assert drawn == sorted(_heights(spec, table)[0])


# ---- the plot's own key order (L4; plan Stage 5) -----------------------------


def test_session_above_subject_one_figure_per_session_holds_every_subject(seeded):
    """Keys [subject, session, trial] with the plot's order [session,
    subject]: one figure per session, a bar per subject, each the mean of
    that subject's trials of the session. The exported step iterates
    session alone and draws the same bars."""
    import matplotlib.pyplot as plt
    from scistackplot.model.roles import fanout_keys

    from scistackplotdb.endpoint import endpoint_iterate_keys

    source = ScidbSource(seeded)
    spec = PlotSpec(
        layers=[Layer("StepLength", PlotKind.BAR, {"value": Slot("StepLength")}, level="subject")],
        figure_level="session",
        key_order=["session", "subject"],
    )
    table = source.layer_table(spec)
    assert table.schema_levels == ["session", "subject", "trial"]
    assert fanout_keys(spec, table) == endpoint_iterate_keys(spec, table) == ["session"]
    figures = resolve(spec, table)
    assert len(figures) == len(SESSIONS)

    values = _values(source)
    sessions = list(SESSIONS)  # the order saved
    for figure, session in zip(figures, sessions):
        expected = sorted(
            round(sum(values[(subject, session, trial)] for trial in TRIALS) / len(TRIALS), 6)
            for subject in SUBJECTS
        )
        drawn = sorted(round(float(v), 6) for panel in figure.panels for v in panel.frame["__y"])
        assert drawn == expected, session

    # Without the order the same two levels mean one figure per subject AND session.
    plain = PlotSpec(layers=list(spec.layers), figure_level="session")
    assert len(resolve(plain, source.layer_table(plain))) == len(SUBJECTS) * len(SESSIONS)

    code = generate_endpoint(spec, table)
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    frame = source.get_table(["StepLength"]).frame
    session = sessions[0]
    one = frame[frame["session"] == session][[*KEYS, "StepLength"]].reset_index(drop=True)
    args = ["figure.png" if p == "filename" else one for p in inspect.signature(function).parameters]
    figure = function(*args)
    try:
        bars = sorted(
            round(float(patch.get_height()), 6)
            for ax in figure.axes
            for patch in ax.patches
            if patch.get_width() > 0 and patch.get_height() != 0
        )
    finally:
        plt.close(figure)
    assert bars == sorted(
        round(sum(values[(subject, session, trial)] for trial in TRIALS) / len(TRIALS), 6) for subject in SUBJECTS
    )
