"""Run options (``distribute`` / ``as_table``) as a plot variant axis.

The 2026-09-14 report: Plot Studio drew two points per index per trial for a
loader that had been run once with ``distribute=false`` (every trial got the
whole file) and once with ``distribute=true``. Same code, same constants — so
neither the branch-param columns nor the ``Code:<fn>`` chain told the records
apart, and ``attach_variants`` handed them over as replicates.

``Run:<fn>`` is the third axis: one column per upstream function that ran under
more than one option set, levels being scidb's ``run_options_label`` strings,
answered by the same per-location latest flag as code. These tests cover the
column, the flag, the default pin, the pooling guard, and the two translations
(selection <-> scidb pin, and the exported ``Variant(...)`` expression).

The scenario here varies ``as_table`` rather than ``distribute``: a distribute
re-run changes the output's dimensionality (whole file vs one slice), which
would give the variable two shapes and test the shape classifier instead of the
axis. ``as_table`` leaves both runs scalar. The ``distribute`` half — the
load-path supersession — is scidb's ``tests/test_run_option_variants.py``.

See ``.claude/plan-run-option-variants.md``.
"""

from __future__ import annotations

import pandas as pd
import pytest
from scidb import BaseVariable, for_each
from scistackplot import PlotKind, PlotSpec, Role, Slot
from scistackplot.reduce.variants import narrow_slot, selection_mask, slot_selection

from scistackplotdb import ScidbSource, load_variable
from scistackplotdb.variants import branch_params_for, selection_for, variant_graph

from conftest import SESSIONS, SUBJECTS, TRIALS, StepLength


class RunLoaded(BaseVariable):
    """One step's output — the variable both runs wrote to."""

    schema_version = 1


def measure(df):
    # One body that works either way, so the two runs share a function hash and
    # differ ONLY in as_table: handed the per-combo scalar it returns the value
    # shifted by 100; handed the one-row table it returns the row count (1.0).
    return float(len(df)) if isinstance(df, pd.DataFrame) else float(df) + 100.0


N_LOCATIONS = len(SUBJECTS) * len(SESSIONS) * len(TRIALS)
# Recorded labels carry the iteration level (2026-10-01); both runs iterate
# every schema key of the conftest dataset.
PLAIN = "distribute=false, level=session/subject/trial"  # sorted: graph.level_term
TABLED = "distribute=false, as_table=[df], level=session/subject/trial"


@pytest.fixture
def both_runs(seeded):
    """The same step run without and then with ``as_table`` over the same
    trial-level input: same code, same constants, two records per location."""
    common = dict(
        inputs={"df": StepLength}, outputs=[RunLoaded], subject=[], session=[], trial=[]
    )
    for_each(measure, **common)
    for_each(measure, as_table=["df"], **common)
    return seeded


# --- the scenario is real -------------------------------------------------


def test_two_records_per_location(both_runs):
    loaded = load_variable(both_runs, "RunLoaded")
    assert len(loaded.frame) == 2 * N_LOCATIONS


# --- the axis --------------------------------------------------------------


def test_run_options_become_a_variant_column(both_runs):
    loaded = load_variable(both_runs, "RunLoaded")

    assert "Run:measure" in loaded.variant_columns, (
        "two records per location differ only by the run options that produced "
        "them; with no variant column they are replicates to every consumer"
    )
    assert set(loaded.frame["Run:measure"]) == {PLAIN, TABLED}


def test_the_axis_knows_its_function(both_runs):
    loaded = load_variable(both_runs, "RunLoaded")
    by_column = {axis["column"]: axis for axis in loaded.variant_axes}

    assert by_column["Run:measure"]["kind"] == "run"
    assert by_column["Run:measure"]["function"] == "measure"
    assert by_column["Run:measure"]["param"] is None


def test_the_latest_flag_is_attached_and_marks_the_newer_run(both_runs):
    """No code axis here, so before the fix there was no latest column at all
    — `if code_keys:` — and nothing for the default pin to hold on to."""
    loaded = load_variable(both_runs, "RunLoaded")

    assert loaded.latest_column is not None
    current = loaded.frame[loaded.frame[loaded.latest_column]]
    assert len(current) == N_LOCATIONS, "one current record per location"
    assert set(current["Run:measure"]) == {TABLED}


def test_a_function_that_ran_one_way_adds_no_column(seeded):
    for_each(
        measure,
        inputs={"df": StepLength},
        outputs=[RunLoaded],
        subject=[],
        session=[],
        trial=[],
    )
    loaded = load_variable(seeded, "RunLoaded")

    assert "Run:measure" not in loaded.frame.columns
    assert loaded.variant_columns == []
    assert loaded.latest_column is None


# --- what the figure does with it ------------------------------------------


def test_a_fresh_slot_draws_one_run_never_both(both_runs):
    """A run axis is answered by the slot like any variant axis, so each
    location is drawn once. A fresh slot takes the options last run (user,
    2026-12-09; `variants.current_run_level`) — here TABLED, which also
    sorts first; `reran_plain` below is the case where they differ."""
    table = ScidbSource(both_runs).variant_table("RunLoaded")
    slot = Slot("RunLoaded")

    assert slot_selection(table, slot)["Run:measure"] == TABLED
    assert len(narrow_slot(table, slot).frame) == N_LOCATIONS


def test_the_two_runs_are_never_pooled(both_runs):
    """The plotted table carries no run axis left to pool over: the slot
    answered it, so a collapse cannot average the two runs together."""
    spec = PlotSpec.of("RunLoaded", PlotKind.BOX, roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE})
    table = ScidbSource(both_runs).layer_table(spec)

    assert "Run:measure" not in table.factor_names
    assert len(table.frame) == N_LOCATIONS


def test_a_slot_can_name_the_superseded_run(both_runs):
    """Selecting the older run explicitly is legal — the point of an axis over
    'never delete' data — and selects exactly its rows."""
    table = ScidbSource(both_runs).get_table(["RunLoaded"])
    mask = selection_mask(table.frame, {"Run:measure": PLAIN})
    assert set(table.frame[mask]["Run:measure"]) == {PLAIN}
    assert int(mask.sum()) == N_LOCATIONS
    slot = Slot("RunLoaded", variant={"Run:measure": PLAIN})
    assert len(narrow_slot(ScidbSource(both_runs).variant_table("RunLoaded"), slot).frame) == N_LOCATIONS


# --- the picker's data model -----------------------------------------------


def test_variant_graph_lists_the_run_axis_with_its_levels(both_runs):
    loaded = load_variable(both_runs, "RunLoaded")
    graph = variant_graph(both_runs, loaded)
    run_axes = [a for a in graph["axes"] if a["kind"] == "run"]

    assert len(run_axes) == 1
    assert run_axes[0]["function"] == "measure"
    # Natural-sorted labels. Since the label ends in ", level=…" (2026-10-01),
    # ", as_table=[df]" sorts before ", level=…", so TABLED now comes first.
    # Display order only: a run axis's default is the latest flag, not a level.
    assert run_axes[0]["levels"] == [TABLED, PLAIN]


# --- translations ------------------------------------------------------------


def test_selection_round_trips_through_scidb_spelling(both_runs):
    """`Run:<fn>` <-> `__run__.<fn>`, so the location picker can ask scidb
    "which locations have this run" with the pin `Variant` would build."""
    table = ScidbSource(both_runs).get_table(["RunLoaded"])
    selection = {"Run:measure": TABLED}

    pins = branch_params_for(selection)
    assert pins == {"__run__.measure": TABLED}
    assert selection_for(pins, table) == selection


def test_bare_run_pin_resolves_against_the_only_run_axis(both_runs):
    table = ScidbSource(both_runs).get_table(["RunLoaded"])
    assert selection_for({"__run__": PLAIN}, table) == {"Run:measure": PLAIN}


def test_exported_endpoint_spells_the_pin_as_run_options(both_runs):
    from scistackplotdb.endpoint import variant_expression

    expression = variant_expression(
        "RunLoaded", {"Run:measure": TABLED}
    )
    assert expression == f"Variant(RunLoaded, fn='measure', run_options={TABLED!r})"



# --- the newest options win even when they sort last (user, 2026-12-09) ------


@pytest.fixture
def reran_plain(seeded):
    """``as_table`` first, then re-run WITHOUT it: the current run is PLAIN,
    which sorts after TABLED, so "first level" would open on the stale run."""
    common = dict(
        inputs={"df": StepLength}, outputs=[RunLoaded], subject=[], session=[], trial=[]
    )
    for_each(measure, as_table=["df"], **common)
    for_each(measure, **common)
    return seeded


def test_a_fresh_slot_opens_on_the_options_last_run(reran_plain):
    table = ScidbSource(reran_plain).variant_table("RunLoaded")
    assert sorted(f.levels for f in table.variant_factors)[0][0] == TABLED, "the stale run sorts first"
    assert slot_selection(table, Slot("RunLoaded"))["Run:measure"] == PLAIN


def test_latest_run_options_draws_the_last_run_and_exports_it_by_name(reran_plain):
    """The ⋔ dropdown's "latest run options" sends 'latest'. Until 2026-12-09
    it raised ("not a code version"); scidb has no "latest" run options, so
    the export names the options the preview drew."""
    from scistackplotdb import generate_endpoint

    spec = PlotSpec.of("RunLoaded", PlotKind.BOX, roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE})
    from dataclasses import replace

    layer = replace(spec.layers[0], slots={"value": Slot("RunLoaded", variant={"Run:measure": "latest"})})
    spec = replace(spec, layers=[layer])
    table = ScidbSource(reran_plain).layer_table(spec)

    assert len(table.frame) == N_LOCATIONS
    assert table.layer_selections[layer.name]["value"] == {"Run:measure": PLAIN}
    code = generate_endpoint(spec, table)
    assert f"run_options={PLAIN!r}" in code.foreach_source
    assert "'latest'" not in code.foreach_source
