"""A recorded categorical variable groups a plot exactly like a schema key.

``.claude/plan-plot-grouping-variables-as-keys.md`` (user, 2026-12-12).
``Side`` (Left / Right) is saved per trial; ``Condition`` per subject. Joined
in with "Group by…" (``PlotSpec.factor_variables``), each is a row of the
plot's one grouping order (``PlotSpec.key_order``) beside the schema keys,
a level ("one bar per Side"), and something the keys below it are averaged
under. Bars and time series alike. Real DuckDB; every mean is recomputed
here from the stored values; the exported code is run and compared.

``session`` plays the user's ``task``: a key crossed with Side.
"""

from __future__ import annotations

import inspect
import logging
from statistics import mean

import numpy as np
import pytest
from conftest import SESSIONS, SUBJECTS, TRIALS
from scidb import BaseVariable
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot, capabilities, resolve
from scistackplot.model.roles import complete_assignment, fanout_keys, hierarchy_keys
from scistackplot.model.spec import FactorVariable

from scistackplotdb import ScidbSource, generate_endpoint
from scistackplotdb.endpoint import EndpointExportError, endpoint_iterate_keys

pytest.importorskip("seaborn")

KEYS = ["subject", "session", "trial"]
SEP = "␟"


class Side(BaseVariable):
    """Which side each trial was recorded on: one label per trial."""


def side_of(trial: str) -> str:
    return "Left" if trial == TRIALS[0] else "Right"


@pytest.fixture
def with_side(seeded):
    for subject in SUBJECTS:
        for session in SESSIONS:
            for trial in TRIALS:
                Side.save(side_of(trial), subject=subject, session=session, trial=trial)
    return seeded


def _bars(order=None, *, figure="*", level=None, variables=("Side",), **fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("StepLength", PlotKind.BAR, {"value": Slot("StepLength")}, level=level)],
        factor_variables=[FactorVariable(name) for name in variables],
        figure_level=figure,
        key_order=list(order or []),
        **fields,
    )


def _values(source: ScidbSource) -> dict[tuple[str, str, str], float]:
    frame = source.get_table(["StepLength"]).frame
    return {(r.subject, r.session, r.trial): float(r.StepLength) for r in frame.itertuples()}


def _cell(values, session: str, side: str) -> float:
    """Mean over subjects of each subject's mean over that side's trials."""
    per_subject = [
        mean(values[(subject, session, trial)] for trial in TRIALS if side_of(trial) == side)
        for subject in SUBJECTS
    ]
    return round(mean(per_subject), 6)


def _by_tick(figure) -> dict[str, float]:
    return {
        str(x): round(float(y), 6)
        for panel in figure.panels
        for x, y in zip(panel.frame["__x"], panel.frame["__y"])
    }


def _ticks(figure) -> list[list[str]]:
    return [tick.split(SEP) for tick in figure.x_order if "gap" not in tick]


# ---- Stage 0: what the explicit grouping list already did --------------------


@pytest.mark.parametrize(
    "groups, layers",
    [(["Side", "session"], ["session", "Side"]), (["session", "Side"], ["Side", "session"])],
)
def test_the_explicit_grouping_list_orders_a_key_and_a_variable_both_ways(with_side, groups, layers):
    """Before levels: roles and ``groups`` (innermost first) said it key by key."""
    source = ScidbSource(with_side)
    spec = PlotSpec(
        layers=[Layer("StepLength", PlotKind.BAR, {"value": Slot("StepLength")})],
        factor_variables=[FactorVariable("Side")],
        roles={"session": Role.GROUP, "Side": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=groups,
    )
    (figure,) = resolve(spec, source.layer_table(spec))
    assert figure.x_layers == layers
    values = _values(source)
    assert sorted(_by_tick(figure).values()) == sorted(
        _cell(values, session, side) for session in SESSIONS for side in ("Left", "Right")
    )


# ---- the one order: keys and variables ---------------------------------------


def test_a_grouping_variable_sits_just_above_the_key_it_is_recorded_at(with_side, caplog):
    source = ScidbSource(with_side)
    spec = _bars(variables=("Side", "Condition"), level="trial", figure="subject")
    with caplog.at_level(logging.INFO):
        table = source.layer_table(spec)
    # Condition is one label per subject; Side one per trial.
    assert hierarchy_keys(table) == ["Condition", "subject", "session", "Side", "trial"]
    assert table.schema_levels == KEYS, "the schema keys themselves are untouched"
    depths = table.factor_depths
    assert [depths[name] for name in hierarchy_keys(table)] == [1, 2, 3, 4, 5], "no two tie"
    assert "[key_order] plot uses ['Condition', 'subject', 'session', 'Side', 'trial']" in caplog.text
    assert "grouping variable(s)" in caplog.text


def test_session_then_side_one_bar_per_side_averages_subjects_and_trials(with_side):
    """The user's first figure: a cluster per task, a Left and a Right bar in each."""
    source = ScidbSource(with_side)
    spec = _bars(["session", "Side", "subject", "trial"], level="Side")
    table = source.layer_table(spec)
    assert hierarchy_keys(table) == ["session", "Side", "subject", "trial"]
    assert complete_assignment(spec, table).roles == {
        "session": Role.GROUP, "Side": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE,
    }
    (figure,) = resolve(spec, table)
    assert figure.x_layers == ["session", "Side"]
    sessions = list(SESSIONS)  # the order saved
    assert _ticks(figure) == [[session, side] for session in sessions for side in ("Left", "Right")]
    values = _values(source)
    assert _by_tick(figure) == {
        f"{session}{SEP}{side}": _cell(values, session, side) for session in sessions for side in ("Left", "Right")
    }


def test_side_then_session_is_the_same_bars_grouped_the_other_way(with_side):
    """The user's second figure: move one row. A cluster per side, a bar per task."""
    source = ScidbSource(with_side)
    spec = _bars(["Side", "session", "subject", "trial"], level="session")
    table = source.layer_table(spec)
    assert hierarchy_keys(table) == ["Side", "session", "subject", "trial"]
    (figure,) = resolve(spec, table)
    assert figure.x_layers == ["Side", "session"]
    sessions = list(SESSIONS)  # the order saved
    assert _ticks(figure) == [[side, session] for side in ("Left", "Right") for session in sessions]
    values = _values(source)
    assert _by_tick(figure) == {
        f"{side}{SEP}{session}": _cell(values, session, side) for side in ("Left", "Right") for session in sessions
    }


def test_one_figure_per_value_of_a_variable(with_side):
    """A variable is a figure level too: one figure per side, a bar per session."""
    source = ScidbSource(with_side)
    spec = _bars(["Side", "session", "subject", "trial"], figure="Side", level="session")
    table = source.layer_table(spec)
    assert fanout_keys(spec, table) == ["Side"]
    figures = resolve(spec, table)
    assert len(figures) == 2
    values = _values(source)
    for figure, side in zip(figures, ("Left", "Right")):
        assert _by_tick(figure) == {session: _cell(values, session, side) for session in SESSIONS}


def test_a_per_subject_variable_above_subject_groups_the_subjects(with_side):
    """Condition (sham / stim, one per subject): a bar per condition is the
    mean over that condition's subjects of each subject's own mean."""
    source = ScidbSource(with_side)
    spec = _bars(variables=("Condition",), level="Condition")
    table = source.layer_table(spec)
    assert hierarchy_keys(table)[:2] == ["Condition", "subject"]
    (figure,) = resolve(spec, table)
    assert figure.x_layers == ["Condition"]
    values = _values(source)
    conditions = dict(zip(table.frame["subject"], table.frame["Condition"].astype(str)))
    expected = {}
    for condition in sorted(set(conditions.values())):
        subjects = [s for s in SUBJECTS if conditions[s] == condition]
        per_subject = [
            mean(mean(values[(s, e, t)] for t in TRIALS) for e in SESSIONS) for s in subjects
        ]
        expected[condition] = round(mean(per_subject), 6)
    assert _by_tick(figure) == expected


# ---- the rail's report --------------------------------------------------------


def test_the_report_lists_variables_among_the_levels_in_the_plots_order(with_side):
    source = ScidbSource(with_side)
    spec = _bars(["session", "Side", "subject", "trial"], level="Side")
    caps = capabilities(spec, source.layer_table(spec), schema_keys=KEYS)
    assert caps["key_order"] == ["session", "Side", "subject", "trial"]
    assert caps["nesting"] == [
        {"name": "session", "kind": "key"}, {"name": "Side", "kind": "variable"},
        {"name": "subject", "kind": "key"}, {"name": "trial", "kind": "key"},
    ]
    assert [(e["level"], e["kind"], e["available"]) for e in caps["figure_levels"]] == [
        ("*", "key", True), ("session", "key", True), ("Side", "variable", True),
        ("subject", "key", True), ("trial", "key", True),
    ]
    (layer,) = caps["layers"]
    # A joined variable is a key like any other in the layer's Group by.
    assert [(o["key"], o["chosen"]) for o in layer["group_by"]["offers"]] == [
        ("session", True), ("Side", True), ("subject", False), ("trial", False),
    ]
    assert (layer["level"], layer["averages"]) == ("Side", ["subject", "trial"])


def test_with_no_order_the_report_places_the_variable_where_the_table_does(with_side):
    source = ScidbSource(with_side)
    spec = _bars(level="trial", figure="subject")
    caps = capabilities(spec, source.layer_table(spec), schema_keys=KEYS)
    assert caps["key_order"] == ["subject", "session", "Side", "trial"]


# ---- a time series (numeric x) uses the same list -----------------------------


def _lines(order, level, **fields) -> PlotSpec:
    return PlotSpec(
        layers=[Layer("Signal", PlotKind.LINE, {"value": Slot("Signal")}, level=level)],
        factor_variables=[FactorVariable("Side")],
        figure_level="*",
        key_order=order,
        **fields,
    )


def _signal_mean(source, session: str, side: str) -> np.ndarray:
    frame = source.get_table(["Signal"]).frame
    per_subject = []
    for subject in SUBJECTS:
        rows = frame[(frame["subject"] == subject) & (frame["session"] == session)]
        traces = [np.asarray(r.Signal, dtype=float) for r in rows.itertuples() if side_of(r.trial) == side]
        per_subject.append(np.mean(traces, axis=0))
    return np.mean(per_subject, axis=0)


def _trace(frame, series: "str | None" = None) -> np.ndarray:
    rows = frame if series is None else frame[frame["__series"].astype(str) == series]
    return rows.sort_values("__x")["__y"].to_numpy(dtype=float)


def test_a_line_per_side_is_the_mean_trace_of_each_side(with_side):
    """Order session > Side, one line per Side, the sessions placed between
    panels (they share the axes unless asked, since 2026-12-12): each panel
    has a Left and a Right mean."""
    source = ScidbSource(with_side)
    spec = _lines(["session", "Side", "subject", "trial"], "Side", roles={"session": Role.FACET})
    table = source.layer_table(spec)
    assert complete_assignment(spec, table).roles == {
        "session": Role.FACET, "Side": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE,
    }
    (figure,) = resolve(spec, table)
    assert sorted(str(panel.key["session"]) for panel in figure.panels) == sorted(SESSIONS)
    for panel in figure.panels:
        assert sorted(panel.frame["__series"].astype(str).unique()) == ["Left", "Right"]
        for side in ("Left", "Right"):
            np.testing.assert_allclose(
                _trace(panel.frame, side), _signal_mean(source, str(panel.key["session"]), side), rtol=1e-9
            )


def _over_sessions(source, side: str) -> np.ndarray:
    return np.mean([_signal_mean(source, session, side) for session in SESSIONS], axis=0)


def test_side_on_top_of_a_time_series_as_lines_on_the_same_axes(with_side):
    """Order Side > session, one line per Side, Side arranged on the same
    axes: one panel, a Left and a Right line, each the mean over sessions,
    subjects and trials."""
    source = ScidbSource(with_side)
    spec = _lines(["Side", "session", "subject", "trial"], "Side", roles={"Side": Role.GROUP}, groups=["Side"])
    (figure,) = resolve(spec, source.layer_table(spec))
    (panel,) = figure.panels
    assert sorted(panel.frame["__series"].astype(str).unique()) == ["Left", "Right"]
    for side in ("Left", "Right"):
        np.testing.assert_allclose(_trace(panel.frame, side), _over_sessions(source, side), rtol=1e-9)


def test_side_on_top_of_a_time_series_as_panels(with_side):
    """The same, arranged in separate panels: a Left panel and a Right one."""
    source = ScidbSource(with_side)
    spec = _lines(["Side", "session", "subject", "trial"], "Side", roles={"Side": Role.FACET})
    (figure,) = resolve(spec, source.layer_table(spec))
    assert sorted(str(panel.key["Side"]) for panel in figure.panels) == ["Left", "Right"]
    for panel in figure.panels:
        np.testing.assert_allclose(_trace(panel.frame), _over_sessions(source, str(panel.key["Side"])), rtol=1e-9)


# ---- exported code -------------------------------------------------------------


def test_the_exported_code_draws_the_same_grouped_bars(with_side):
    import matplotlib.pyplot as plt

    source = ScidbSource(with_side)
    spec = _bars(["Side", "session", "subject", "trial"], level="session")
    table = source.layer_table(spec)
    assert endpoint_iterate_keys(spec, table) == []
    code = generate_endpoint(spec, table)
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    frames = {"StepLength": source.get_table(["StepLength"]).frame[[*KEYS, "StepLength"]].reset_index(drop=True)}
    side = source.get_table(["Side"]).frame
    frames["Side"] = side[[*KEYS, "Side"]].reset_index(drop=True)
    parameters = list(inspect.signature(function).parameters)
    args = []
    for name in parameters:
        if name == "filename":
            args.append("figure.png")
        else:
            args.append(next(frame for variable, frame in frames.items() if variable.lower() in name.lower().replace("_", "")))
    figure = function(*args)
    try:
        bars = sorted(
            round(float(patch.get_height()), 6)
            for ax in figure.axes for patch in ax.patches
            if patch.get_width() > 0 and patch.get_height() != 0
        )
    finally:
        plt.close(figure)
    values = _values(source)
    assert bars == sorted(_cell(values, session, s) for session in SESSIONS for s in ("Left", "Right"))


def test_one_figure_per_variable_cannot_be_a_pipeline_step_and_says_why(with_side):
    source = ScidbSource(with_side)
    spec = _bars(["Side", "session", "subject", "trial"], figure="Side", level="session")
    table = source.layer_table(spec)
    with pytest.raises(EndpointExportError, match="one figure per Side, a recorded variable rather than a schema key"):
        endpoint_iterate_keys(spec, table)


# --- a variable key with a name of its own (FactorVariable.name; user, 2026-12-15) ---


def _renamed_bars() -> PlotSpec:
    """The bars of ``_bars`` per session and Side, with Side joined as the key
    ``TrialSide`` (a project's renamed variable key)."""
    from dataclasses import replace

    spec = _bars(["TrialSide", "session", "subject", "trial"], level="session", variables=())
    return replace(spec, factor_variables=[FactorVariable("Side", name="TrialSide")])


def test_a_renamed_variable_key_is_the_column_under_its_own_name(with_side):
    """The table has TrialSide and no Side, the figure groups by it, and the
    numbers are the ones the column's own name gives."""
    renamed = FactorVariable("Side", name="TrialSide")
    assert (renamed.factor_name, renamed.source_name, renamed.label, renamed.qualified) == (
        "TrialSide", "Side", "TrialSide", "Side",
    )
    assert FactorVariable.from_dict(renamed.to_dict()) == renamed
    assert "name" not in FactorVariable("Side").to_dict(), "an unnamed grouping is stored as before"
    assert FactorVariable("Side", name="Side").name is None, "its own name is no name"

    source = ScidbSource(with_side)
    spec = _renamed_bars()
    table = source.layer_table(spec)
    assert table.has_factor("TrialSide") and not table.has_factor("Side")
    assert sorted(table.frame["TrialSide"].unique()) == ["Left", "Right"]
    (figure,) = resolve(spec, table)
    plain = _bars(["Side", "session", "subject", "trial"], level="session")
    (expected,) = resolve(plain, source.layer_table(plain))
    assert _by_tick(figure) == _by_tick(expected)


def test_the_exported_code_gives_a_renamed_variable_key_its_name(with_side):
    """The generated function receives the column under its own name
    (``as_table``) and renames it, as the interactive join does: run, it
    draws the bars the preview does."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    source = ScidbSource(with_side)
    spec = _renamed_bars()
    code = generate_endpoint(spec, source.layer_table(spec))
    assert "rename(columns={'Side': 'TrialSide'})" in code.function_source
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102
    function = namespace[code.function_name]
    frames = {"StepLength": source.get_table(["StepLength"]).frame[[*KEYS, "StepLength"]].reset_index(drop=True)}
    frames["Side"] = source.get_table(["Side"]).frame[[*KEYS, "Side"]].reset_index(drop=True)
    args = [
        "figure.png" if name == "filename"
        else next(frame for variable, frame in frames.items() if variable.lower() in name.lower().replace("_", ""))
        for name in inspect.signature(function).parameters
    ]
    figure = function(*args)
    try:
        bars = sorted(
            round(float(patch.get_height()), 6)
            for ax in figure.axes for patch in ax.patches
            if patch.get_width() > 0 and patch.get_height() != 0
        )
    finally:
        plt.close(figure)
    values = _values(source)
    assert bars == sorted(_cell(values, session, s) for session in SESSIONS for s in ("Left", "Right"))
