"""Saved plots drawn by a user plot type (``.claude/plan-plot-types-first-class.md``).

A plot type is a way of drawing, so its plot is saved under the variable it
draws, like any other. Opening it checks the type against the project's
plot types today (``load_saved_plot(plot_type_hashes=)``): a type moved into
a library is found by its bare name, a missing one is named, and a code
change is reported (only today's code can run, so nothing is frozen).
"""

from __future__ import annotations

from scistackplot import CustomPlot, NoteKind, PlotKind, PlotSpec, Role
from scistackplotdb import list_saved_plots, load_saved_plot, save_plot


def _spec(function="plot_dots", **options) -> PlotSpec:
    return PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.CUSTOM,
        custom=CustomPlot(function=function, options=options),
    )


def test_a_plot_types_plot_is_saved_under_its_variable_with_its_options(db):
    info = save_plot(db, "StepLength", "dots", _spec(size=4.0), plot_type_hash="aaa")
    assert [p.name for p in list_saved_plots(db, "StepLength")] == ["dots"]
    opened = load_saved_plot(db, info.plot_id, plot_type_hashes={"plot_dots": "aaa"})
    assert opened.spec.custom.function == "plot_dots"
    assert opened.spec.custom.options == {"size": 4.0}
    assert opened.notes == []


def test_a_changed_plot_type_is_reported_and_drawn_with_todays_code(db):
    info = save_plot(db, "StepLength", "dots", _spec(), plot_type_hash="aaa")
    opened = load_saved_plot(db, info.plot_id, plot_type_hashes={"plot_dots": "bbb"})
    assert [n.kind for n in opened.notes] == [NoteKind.CODE_CHANGED]
    assert opened.spec.custom.function == "plot_dots"


def test_a_plot_type_moved_into_a_library_is_found(db):
    info = save_plot(db, "StepLength", "dots", _spec(), plot_type_hash="aaa")
    opened = load_saved_plot(
        db, info.plot_id, plot_type_hashes={"emg_tools.plot_dots": "aaa"}
    )
    assert opened.spec.custom.function == "emg_tools.plot_dots"
    assert any("emg_tools.plot_dots" in n.message for n in opened.notes)


def test_a_missing_plot_type_is_named(db):
    info = save_plot(db, "StepLength", "dots", _spec(), plot_type_hash="aaa")
    opened = load_saved_plot(db, info.plot_id, plot_type_hashes={})
    assert any("not found" in n.message for n in opened.notes)


def test_without_hashes_the_plot_type_is_not_checked(db):
    info = save_plot(db, "StepLength", "dots", _spec())
    assert load_saved_plot(db, info.plot_id).notes == []
