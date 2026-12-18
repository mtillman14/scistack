"""
A saved plot remembers which CODE drew it (2026-10-15).

The user's scenario: save a plot of data from v1 of ``load_cbrace.m``, edit the
function, re-run, reopen. The plot must reopen on v1 and report that v2 exists;
"switch to latest" re-pins it to follow latest from then on. Before this, the
plot stored no version at all, because with one version there was no code
axis to pin. Since plots are lists of layers (2026-12-09) the freeze is per
SLOT: ``{layer: {slot: {function: [hash]}}}``, applied to ``Slot.frozen``.

Freezing stores function HASHES (ordinals renumber after a real delete) and
works with a single version, which is the usual state at save time.

See ``docs/claude/plot-layers-and-slots.md`` and ``.claude/plan-saved-plot-version-pins.md``.
"""

from __future__ import annotations

import json

import numpy as np
import pytest
from scidb import for_each
from scistackplot import PlotSpec, Slot
from scistackplot.reduce.variants import narrow_slot, slot_selection

from scistackplotdb import (
    ScidbSource,
    follow_latest_saved_plot,
    load_saved_plot,
    save_plot,
)
from scistackplotdb.saved import FROZEN_KEY

from conftest import Scaled, Signal

CODE = "Code:scale_signal"


def _scale_v1(signal):
    return float(np.mean(signal) * 2)


def _scale_v2(signal):
    return float(np.mean(signal) * 2 + 1)


def _run(body):
    body.__name__ = "scale_signal"  # a body EDIT: same name, new hash
    for_each(
        body,
        inputs={"signal": Signal},
        outputs=[Scaled],
        subject=[],
        session=[],
        trial=[],
    )


def _v(n: int) -> str:
    """``scale_signal``'s n-th version label (1 = oldest), in the database
    the test is using. A version is named by its code hash since 2026-12-17."""
    from conftest import ver
    from scidb import get_database

    return ver(get_database(), "scale_signal", n)


def _source(db):
    # A fresh source each time: the test changes the data between reads.
    return ScidbSource(db)


def _slot(spec) -> tuple[str, str, Slot]:
    """The one plot's (layer, slot name, slot)."""
    (layer,) = spec.layers
    ((name, slot),) = layer.slots.items()
    return layer.name, name, slot


def _drawn(db, spec):
    """``(version drawn, rows drawn)`` today, by the figure's own rule (the
    narrowed rows no longer carry the code column: the slot answers it)."""
    _, _, slot = _slot(spec)
    table = _source(db).variant_table("Scaled")
    return slot_selection(table, slot)[CODE], narrow_slot(table, slot).frame


def _stored_envelope(db, plot_id: str, version: int) -> dict:
    row = db._duck.fetchone(
        "SELECT envelope_json FROM _saved_plot WHERE plot_id = ? AND version = ?",
        [plot_id, version],
    )
    return json.loads(row[0])


@pytest.fixture
def saved_on_v1(seeded):
    """A plot saved while ``scale_signal`` had ONE version."""
    _run(_scale_v1)
    info = save_plot(seeded, "my plot", PlotSpec.of("Scaled"), {}, source=_source(seeded))
    return seeded, info


def test_a_single_version_is_frozen_by_hash(saved_on_v1):
    db, info = saved_on_v1
    layer, slot, _ = _slot(PlotSpec.of("Scaled"))

    frozen = _stored_envelope(db, info.plot_id, info.version)[FROZEN_KEY]

    assert list(frozen) == [layer]
    assert list(frozen[layer]) == [slot]
    assert list(frozen[layer][slot]) == ["scale_signal"]
    assert len(frozen[layer][slot]["scale_signal"]) == 1


def test_reopening_before_any_new_version_changes_nothing(saved_on_v1):
    db, info = saved_on_v1

    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    assert saved.newer == []
    assert _slot(saved.spec)[2].frozen == {}, "one version: no axis to pin"


def test_after_an_edit_it_reopens_on_v1_and_reports_v2(saved_on_v1):
    db, info = saved_on_v1
    _run(_scale_v2)

    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    layer, slot_name, slot = _slot(saved.spec)
    assert slot.frozen == {CODE: _v(1)}
    assert [(n["layer"], n["slot"], n["function"], n["frozen"], n["newest"]) for n in saved.newer] == [
        (layer, slot_name, "scale_signal", [_v(1)], _v(2))
    ]
    version, rows = _drawn(db, saved.spec)
    assert version == _v(1)
    assert len(rows) == 12
    assert saved.to_dict()["newer"] == saved.newer


def test_resaving_a_frozen_plot_keeps_the_same_hash_and_stores_no_ordinal(saved_on_v1):
    db, info = saved_on_v1
    _run(_scale_v2)
    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    again = save_plot(db, "my plot", saved.spec, {}, source=_source(db))

    first = _stored_envelope(db, info.plot_id, info.version)
    second = _stored_envelope(db, again.plot_id, again.version)
    assert second[FROZEN_KEY] == first[FROZEN_KEY]
    stored_slot = next(iter(second["spec"]["layers"][0]["slots"].values()))
    assert "frozen" not in stored_slot, "ordinals are derived on open; storing one could renumber"


def test_switching_to_latest_appends_a_version_that_follows_latest(saved_on_v1):
    db, info = saved_on_v1
    _run(_scale_v2)

    new_info = follow_latest_saved_plot(db, info.plot_id)
    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    assert new_info.version == info.version + 1
    assert saved.info.version == new_info.version
    assert saved.newer == []
    slot = _slot(saved.spec)[2]
    assert slot.follow_latest is True
    assert slot.frozen == {}
    assert _drawn(db, saved.spec)[0] == _v(2)
    assert _stored_envelope(db, info.plot_id, info.version)[FROZEN_KEY], (
        "the old version keeps its freeze — history is never rewritten"
    )


def test_a_follow_latest_slot_is_not_frozen_on_later_saves(saved_on_v1):
    db, info = saved_on_v1
    _run(_scale_v2)
    follow_latest_saved_plot(db, info.plot_id)
    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    again = save_plot(db, "my plot", saved.spec, {}, source=_source(db))

    assert _stored_envelope(db, again.plot_id, again.version)[FROZEN_KEY] == {}


def test_an_explicit_old_version_pin_is_also_dropped_by_switching(saved_on_v1):
    db, info = saved_on_v1
    _run(_scale_v2)
    pinned = PlotSpec.of("Scaled", variant={CODE: _v(1)})
    save_plot(db, "my plot", pinned, {}, source=_source(db))

    follow_latest_saved_plot(db, info.plot_id)
    saved = load_saved_plot(db, info.plot_id, source=_source(db))

    assert _slot(saved.spec)[2].variant == {}
    assert _drawn(db, saved.spec)[0] == _v(2)


def test_a_plot_saved_without_a_freeze_opens_on_latest_with_no_prompt(seeded):
    """Saved with no source: no back-fill, no prompt."""
    _run(_scale_v1)
    info = save_plot(seeded, "old plot", PlotSpec.of("Scaled"), {})  # no source: no freeze
    _run(_scale_v2)

    saved = load_saved_plot(seeded, info.plot_id, source=_source(seeded))

    assert saved.newer == []
    assert _slot(saved.spec)[2].frozen == {}
    assert _drawn(seeded, saved.spec)[0] == _v(2)
