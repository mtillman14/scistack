"""Saved stats tables, stats presets and the plot link, in a real database."""

from __future__ import annotations

import json

import pytest

from scistackplot import PlotKind, PlotSpec, Role
from scistackstats import DV, Analysis, DescriptiveSpec, StatsSpec
from scistackstatsdb import (
    SavedStatsError,
    SavedStatsExists,
    apply_stats_preset,
    hide_saved_stats,
    list_saved_stats,
    list_stats_presets,
    load_saved_stats,
    rename_saved_stats,
    save_stats,
    save_stats_preset,
    saved_stats_history,
)
from scistackstatsdb.saved import STORE


def _spec(cell: str = "mean_sd") -> StatsSpec:
    plot = PlotSpec(measures=["StatStepLength"], roles={"session": Role.GROUP, "subject": Role.COLLAPSE,
                                                        "trial": Role.COLLAPSE}, groups=["session"], kind=PlotKind.BAR)
    return StatsSpec(design=plot, dvs=(DV("StatStepLength"),),
                     descriptives=DescriptiveSpec(cell=cell), comparisons=(Analysis(),))


def test_save_open_round_trip(db):
    info = save_stats(db, "Table 2", _spec())
    assert info.version == 1 and info.dvs == ("StatStepLength",)
    opened = load_saved_stats(db, info.stats_id)
    assert opened.spec == _spec()
    assert opened.notes == []


def test_resave_appends_a_version_and_old_versions_open(db):
    first = save_stats(db, "Table 2", _spec(cell="mean_sd"))
    second = save_stats(db, "Table 2", _spec(cell="median_iqr"))
    assert second.stats_id == first.stats_id and second.version == 2
    assert load_saved_stats(db, first.stats_id).spec.descriptives.cell == "median_iqr"
    assert load_saved_stats(db, first.stats_id, version=1).spec.descriptives.cell == "mean_sd"
    assert [h.version for h in saved_stats_history(db, first.stats_id)] == [2, 1]


def test_overwrite_refusal_and_rename_and_hide(db):
    a = save_stats(db, "A", _spec())
    save_stats(db, "B", _spec())
    with pytest.raises(SavedStatsExists):
        save_stats(db, "B", _spec(), overwrite=False, current_stats_id=a.stats_id)
    rename_saved_stats(db, a.stats_id, "A renamed")
    assert {i.name for i in list_saved_stats(db)} == {"A renamed", "B"}
    hide_saved_stats(db, a.stats_id)
    assert {i.name for i in list_saved_stats(db)} == {"B"}
    assert len(list_saved_stats(db, include_hidden=True)) == 2, "hidden, never deleted"


def test_save_is_strict(db):
    with pytest.raises(SavedStatsError):
        save_stats(db, "Bad", {"format": 1, "design": {"measures": ["X"]}, "comparisons": [{"family": "magic"}]})


def test_opening_salvages_and_never_rewrites(db):
    info = save_stats(db, "T", _spec())
    row, text = STORE.load(db, info.stats_id)
    envelope = json.loads(text)
    envelope["spec"]["comparisons"][0]["family"] = "bayesian"
    # An edited stored envelope: a new revision in the append-only envelope log (A5).
    from sciduckdb import append_log

    (version_id,) = db._duck.fetchone(
        f"SELECT version_id FROM {STORE.table} WHERE stats_id = ?", [info.stats_id])
    append_log.append(db._duck, STORE.envelope_log,
                      [{"version_id": version_id, "envelope_json": json.dumps(envelope)}])
    opened = load_saved_stats(db, info.stats_id)
    assert opened.spec.comparisons[0].family == "auto"  # the default since 2026-10-19
    assert any(n["path"] == "comparisons[0].family" for n in opened.notes)
    _, after = STORE.load(db, info.stats_id)
    assert json.loads(after)["spec"]["comparisons"][0]["family"] == "bayesian"


def test_stats_presets_apply_settings_only(db):
    preset = save_stats_preset(db, "Median tables", _spec(cell="median_iqr"))
    assert [p.name for p in list_stats_presets(db)] == ["Median tables"]
    target = _spec(cell="mean_sd")
    applied, notes = apply_stats_preset(db, preset.preset_id, target)
    assert notes == []
    assert applied.descriptives.cell == "median_iqr"
    assert applied.design == target.design
