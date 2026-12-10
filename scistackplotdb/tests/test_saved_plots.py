"""Saved plots: named (unique per project), append-only, never deleted.

``.claude/plan-saved-plots.md`` Stage 2. The spec's own drift handling is
``scistackplot/tests/test_restore.py``. This file is about the store: that a
save lands in the current format, that versions and hiding keep every row,
and that an old or damaged row still opens.
"""

from __future__ import annotations

import json
from dataclasses import fields

import pytest

from scistackplot import NoteKind, PlotKind, PlotSpec, Role, StyleOptions
from scistackplotdb import (
    ScidbSource,
    SavedPlotError,
    check_name,
    hide_saved_plot,
    list_saved_plots,
    load_saved_plot,
    rename_saved_plot,
    save_plot,
    saved_plot_history,
)
from scistackplotdb.saved import TABLE, _table_exists


def _spec(**changes) -> PlotSpec:
    base = dict(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.BOX,
        style=StyleOptions(width=7.2, height=4.5, title="Step length"),
    )
    base.update(changes)
    (variable,) = base.pop("measures")
    return PlotSpec.of(variable, base.pop("kind", None), **base)


VIEW = {"previewMode": "pane", "aspectChoice": "16:9", "figureIndex": 2}


def _stored_json(db, plot_id: str, version: int) -> str:
    row = db._duck.fetchone(
        f"SELECT envelope_json FROM {TABLE} WHERE plot_id = ? AND version = ?",
        [plot_id, version],
    )
    return row[0]


def _insert_raw(db, envelope_text: str, *, name="old") -> str:
    """A row as an older build (or a damaged file) might have left it."""
    from scistackplotdb.saved import PROJECT_SCOPE, STORE

    variable = PROJECT_SCOPE

    # The store is append-only (plan WP A5): a raw row goes in the way a
    # bundle's rows do.
    STORE.load_rows(db, [{"plot_id": "legacy0001", "variable": variable, "name": name,
                          "version": 1, "saved_at": "2026-01-01T00:00:00+00:00",
                          "hidden": False, "envelope_json": envelope_text}])
    return "legacy0001"


# ---------------------------------------------------------------------------
# Round trip
# ---------------------------------------------------------------------------


def test_listing_an_untouched_database_does_not_create_the_table(db):
    assert list_saved_plots(db) == []
    assert not _table_exists(db)


def test_save_then_load_restores_spec_and_view(db):
    info = save_plot(db, "Fig 3", _spec(), VIEW)
    assert (info.name, info.version, info.hidden) == ("Fig 3", 1, False)

    opened = load_saved_plot(db, info.plot_id)
    assert opened.spec == _spec()
    assert opened.view == VIEW
    assert opened.notes == []
    assert opened.stored_format == 2


def test_a_dict_spec_is_read_strictly_and_stored_in_the_current_format(db):
    info = save_plot(db, "from dict", _spec().to_dict())
    envelope = json.loads(_stored_json(db, info.plot_id, 1))
    assert envelope["spec"] == _spec().to_dict()
    assert envelope["format"] == 2
    assert "scistackplot" in envelope["saved_with"]

    legacy = dict(_spec().to_dict(), x_layers=["session"])
    with pytest.raises(SavedPlotError):
        save_plot(db, "legacy", legacy)
    assert [p.name for p in list_saved_plots(db)] == ["from dict"]


def test_view_must_be_a_table(db):
    with pytest.raises(SavedPlotError):
        save_plot(db, "x", _spec(), view=["pane"])


# ---------------------------------------------------------------------------
# Versions, variables, hiding, renaming
# ---------------------------------------------------------------------------


def test_resaving_a_name_appends_a_version_and_keeps_the_old_one(db):
    first = save_plot(db, "Fig 3", _spec(kind=PlotKind.BOX))
    second = save_plot(db, "Fig 3", _spec(kind=PlotKind.VIOLIN))
    assert second.plot_id == first.plot_id
    assert second.version == 2

    listed = list_saved_plots(db)
    assert [(p.name, p.version) for p in listed] == [("Fig 3", 2)]
    assert [h.version for h in saved_plot_history(db, first.plot_id)] == [2, 1]
    assert load_saved_plot(db, first.plot_id).spec.layers[0].kind is PlotKind.VIOLIN
    assert load_saved_plot(db, first.plot_id, version=1).spec.layers[0].kind is PlotKind.BOX


def test_overwrite_false_refuses_only_another_plots_name(db):
    from scistackplotdb import SavedPlotExists

    a = save_plot(db, "A", _spec())
    b = save_plot(db, "B", _spec())

    # Saving the plot you have open under its own name: a new version, no question.
    again = save_plot(db, " A ", _spec(), overwrite=False, current_plot_id=a.plot_id)
    assert (again.plot_id, again.version) == (a.plot_id, 2)

    # Saving onto someone else's name: refused, naming the plot in the way.
    with pytest.raises(SavedPlotExists) as refused:
        save_plot(db, "B", _spec(), overwrite=False, current_plot_id=a.plot_id)
    assert refused.value.existing.plot_id == b.plot_id
    assert [h.version for h in saved_plot_history(db, b.plot_id)] == [1]

    # A brand-new name is never a question.
    fresh = save_plot(db, "C", _spec(), overwrite=False)
    assert fresh.version == 1


def test_names_are_per_project_and_a_plot_lists_its_variables(db):
    """2026-12-09: a plot is no longer filed under one variable. One name is
    one plot in the whole project; the listing names what each one draws and
    filters by it."""
    from scistackplotdb import unique_plot_name

    first = save_plot(db, "Fig 3", _spec())
    again = save_plot(db, "Fig 3", _spec(measures=["Mass"]))
    assert (again.plot_id, again.version) == (first.plot_id, 2)
    assert [p.variables for p in list_saved_plots(db)] == [("Mass",)]
    assert list_saved_plots(db, variable="StepLength") == []
    assert [p.name for p in list_saved_plots(db, variable="Mass")] == ["Fig 3"]
    assert unique_plot_name(db, "Fig 3") == "Fig 3 (2)"
    assert unique_plot_name(db, "Fig 4") == "Fig 4"


def test_hiding_keeps_every_row_and_a_reused_name_starts_a_new_plot(db):
    old = save_plot(db, "Fig 3", _spec())
    save_plot(db, "Fig 3", _spec(kind=PlotKind.BAR))
    hide_saved_plot(db, old.plot_id)

    assert list_saved_plots(db) == []
    hidden = list_saved_plots(db, include_hidden=True)
    assert [(p.plot_id, p.hidden) for p in hidden] == [(old.plot_id, True)]
    assert len(saved_plot_history(db, old.plot_id)) == 2  # nothing deleted

    fresh = save_plot(db, "Fig 3", _spec())
    assert fresh.plot_id != old.plot_id
    assert fresh.version == 1

    with pytest.raises(SavedPlotError):
        hide_saved_plot(db, old.plot_id, hidden=False)  # two visible "Fig 3"s


def test_unhiding_brings_a_plot_back(db):
    info = save_plot(db, "Fig 3", _spec())
    hide_saved_plot(db, info.plot_id)
    hide_saved_plot(db, info.plot_id, hidden=False)
    assert [p.plot_id for p in list_saved_plots(db)] == [info.plot_id]


def test_rename_moves_every_version_and_refuses_a_clash(db):
    a = save_plot(db, "A", _spec())
    save_plot(db, "A", _spec(kind=PlotKind.BAR))
    save_plot(db, "B", _spec())

    with pytest.raises(SavedPlotError):
        rename_saved_plot(db, a.plot_id, "B")
    rename_saved_plot(db, a.plot_id, "A")  # its own name: fine

    renamed = rename_saved_plot(db, a.plot_id, "  Final   figure ")
    assert renamed.name == "Final figure"
    assert {h.name for h in saved_plot_history(db, a.plot_id)} == {"Final figure"}
    # The next save under the new name continues the same plot.
    assert save_plot(db, "Final figure", _spec()).plot_id == a.plot_id


@pytest.mark.parametrize("bad", ["", "   ", None, 3, "x" * 121])
def test_bad_names_are_refused(bad):
    with pytest.raises(SavedPlotError):
        check_name(bad)


def test_names_are_trimmed():
    assert check_name("  Fig\t3\n ") == "Fig 3"


def test_opening_a_plot_that_does_not_exist(db):
    with pytest.raises(SavedPlotError):
        load_saved_plot(db, "nope")
    save_plot(db, "Fig 3", _spec())
    with pytest.raises(SavedPlotError):
        load_saved_plot(db, "nope")


# ---------------------------------------------------------------------------
# Old and damaged rows
# ---------------------------------------------------------------------------


def test_a_row_saved_before_layers_is_refused_not_translated(db):
    """No migration (beta): a pre-layers row names the problem when opened."""
    from scistackplot.model.spec import LegacySpecError

    old = dict(_spec().to_dict())
    old.pop("layers", None)
    old.update(measures=["StepLength"], kind="box")
    plot_id = _insert_raw(db, json.dumps({"format": 1, "spec": old, "view": VIEW}))
    with pytest.raises(LegacySpecError):
        load_saved_plot(db, plot_id)


def test_one_resave_of_a_drifted_row_clears_its_notes(db):
    spec = _spec().to_dict()
    spec["style"]["widht"] = 3
    plot_id = _insert_raw(db, json.dumps({"format": 2, "spec": spec, "view": VIEW}))
    opened = load_saved_plot(db, plot_id)
    assert [n.path for n in opened.notes] == ["style.widht"]
    assert opened.spec == _spec()
    save_plot(db, opened.info.name, opened.spec, opened.view)

    again = load_saved_plot(db, plot_id)
    assert again.info.version == 2
    assert again.notes == []
    stored = json.loads(_stored_json(db, plot_id, 2))
    assert set(stored["spec"]) <= {f.name for f in fields(PlotSpec)}


@pytest.mark.parametrize(
    "text", ["not json", "[1, 2]", json.dumps({"spec": "gone"}), json.dumps({})]
)
def test_a_damaged_row_opens_as_an_empty_plot_with_a_note(db, text):
    plot_id = _insert_raw(db, text)
    opened = load_saved_plot(db, plot_id)
    assert opened.spec.layers == []
    assert opened.view == {}
    assert [(n.path, n.kind) for n in opened.notes] == [("spec", NoteKind.INVALID_VALUE)]


def test_a_bad_view_opens_with_the_panel_defaults(db):
    plot_id = _insert_raw(
        db, json.dumps({"format": 1, "spec": _spec().to_dict(), "view": "pane"})
    )
    opened = load_saved_plot(db, plot_id)
    assert opened.view == {}
    assert opened.spec == _spec()


# ---------------------------------------------------------------------------
# Reconciling with today's data
# ---------------------------------------------------------------------------


def test_a_table_reconciles_the_spec_with_todays_data(seeded):
    db = seeded
    spec = _spec(show_sample=["trial", "cycle"])
    info = save_plot(db, "Fig 3", spec)
    without = load_saved_plot(db, info.plot_id)
    assert without.notes == [] and without.spec == spec

    opened = load_saved_plot(db, info.plot_id, source=ScidbSource(db))
    assert opened.spec.layers[0].show_sample == ["trial"]
    assert [(n.path, n.kind) for n in opened.notes] == [
        ("layers[StepLength].show_sample", NoteKind.NOT_IN_DATA)
    ]
    # Reconciling is a view of the stored copy, never a write to it.
    assert json.loads(_stored_json(db, info.plot_id, 1))["spec"] == spec.to_dict()


class _Spy:
    """A source that records the specs it is asked to load tables for."""

    def __init__(self, source):
        self.source, self.asked = source, []

    def variant_table(self, variable):
        return self.source.variant_table(variable)

    def layer_table(self, spec):
        self.asked.append(spec)
        return self.source.layer_table(spec)


def test_the_source_loads_the_restored_spec(seeded):
    db = seeded
    info = save_plot(db, "Fig 3", _spec(show_sample=["cycle"]))
    spy = _Spy(ScidbSource(db))
    asked = spy.asked

    opened = load_saved_plot(db, info.plot_id, source=spy)
    assert [s.layers[0].show_sample for s in asked] == [["cycle"]]  # the RESTORED spec
    assert opened.spec.layers[0].show_sample == []
    assert [n.path for n in opened.notes] == ["layers[StepLength].show_sample"]


def test_a_failing_table_loader_opens_unreconciled_with_a_note(db):
    info = save_plot(db, "Fig 3", _spec(show_sample=["cycle"]))

    class Broken:
        def variant_table(self, variable):
            raise KeyError(variable)

        def layer_table(self, spec):
            raise KeyError("StepLength")

    opened = load_saved_plot(db, info.plot_id, source=Broken())
    assert opened.spec.layers[0].show_sample == ["cycle"]  # not reconciled, not lost
    assert [(n.path, n.kind) for n in opened.notes] == [("", NoteKind.NOT_IN_DATA)]


# ---------------------------------------------------------------------------
# Project bundles (scidb.project.bundle "plots" section): copied row for row
# ---------------------------------------------------------------------------


def test_the_plots_section_copies_every_row_and_version(db, tmp_path):
    from types import SimpleNamespace

    from scidb import configure_database

    from scistackplotdb.bundle_section import PlotsSection
    from scistackplotdb.saved import STORE

    first = save_plot(db, "Fig 3", _spec(), VIEW)
    save_plot(db, "Fig 3", _spec(groups=[]), VIEW)  # version 2
    hidden = save_plot(db, "Old", _spec(), VIEW)
    hide_saved_plot(db, hidden.plot_id)
    before = STORE.dump_rows(db)
    assert len(before) == 3

    files = PlotsSection().export(SimpleNamespace(db=db))
    assert set(files) == {"saved_plots.json"}  # no presets saved: no file

    other = configure_database(tmp_path / "other.duckdb", ["subject", "session", "trial"])
    try:
        report = PlotsSection().import_(SimpleNamespace(db=other), files)
        assert report == {TABLE: 3}
        assert STORE.dump_rows(other) == before
        assert load_saved_plot(other, first.plot_id).spec == _spec(groups=[])
        # A second load adds nothing: rows are keyed (id, version).
        assert STORE.load_rows(other, before) == 0
    finally:
        other.close()


def test_a_saved_plot_moves_into_another_schema(db, tmp_path):
    """Portability Stage 6: every exact mention of an exporter key in a spec
    is renamed, and the plot is flagged for review."""
    from types import SimpleNamespace

    from scidb import configure_database
    from scidb.project.schema_map import KeyMap, MapReport

    from scistackplotdb.bundle_section import PlotsSection

    saved = save_plot(db, "Fig 3", _spec(), VIEW)
    files = PlotsSection().export(SimpleNamespace(db=db))

    km = KeyMap.auto(["subject", "session", "trial"], ["participant", "visit", "trial"],
                     {"subject": "participant", "session": "visit"})
    report = MapReport()
    other = configure_database(tmp_path / "other.duckdb", ["participant", "visit", "trial"])
    try:
        PlotsSection().import_(SimpleNamespace(db=other, key_map=km, map_report=report), files)
        spec = load_saved_plot(other, saved.plot_id).spec
        assert set(spec.roles) == {"visit", "participant", "trial"}
        assert spec.groups == ["visit"]
        assert any("Fig 3" in where for where, _ in report.flagged)
    finally:
        other.close()


def test_a_saved_plot_carries_the_table_settings_with_it(db):
    """One record per tab (plan-stats-on-figure.md): opaque to this layer."""
    stats = {"format": 1, "comparisons": [{"id": "a1", "family": "parametric"}]}
    info = save_plot(db, "With stats", _spec(), VIEW, stats=stats)
    assert load_saved_plot(db, info.plot_id).stats == stats
    plain = save_plot(db, "Plain", _spec(), VIEW)
    assert load_saved_plot(db, plain.plot_id).stats is None
    with pytest.raises(SavedPlotError):
        save_plot(db, "Bad", _spec(), VIEW, stats="not a table")
