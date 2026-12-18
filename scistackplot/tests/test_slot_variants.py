"""A slot draws exactly ONE variant: the rules that survived variant rows.

Ported 2026-12-09 from test_default_variant_pin, test_variant_pin,
test_variant_reporting, test_variant_row_selection and
test_multi_variable_pooling, which tested ``variant_sets`` (named rows of
variant space, compared under one ``Variant`` factor). Plots are now lists of
layers and each slot names one variant (plan
``.claude/plan-plot-studio-data-pane-cleanup.md``); comparing two variants is
two layers. What those files protected and still holds:

* a plot opens on ONE variant, never overlaid variants nobody asked for;
* a swept parameter defaults to its first level in declared (natural) order;
* each variant axis is resolved on its own;
* "latest" on a code axis is ONE version project-wide (the user, 2026-12-08:
  it was per location; the per-location flag is gone), and the locations not
  run at it are reported, not silently filled from an older body;
* a combination nobody ran selects nothing and says so, rather than quietly
  becoming another combination;
* a saved plot's freeze wins unless the slot follows latest;
* variants never pool ACROSS variables: two layers are two ``Layer`` levels;
* a stale role on a variant column (a saved plot's) is dropped, never a
  figure titled ``Code:f=v2``.
"""

from __future__ import annotations

import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import LAYER_FACTOR, Layer, LongTable, PlotKind, PlotSpec, Role, Slot
from scistackplot.model.roles import drop_unknown_roles
from scistackplot.reduce.variants import distinguishing_label, narrow_slot, slot_selection


def _table(frame: pd.DataFrame, variants: list[str], *, keys=("subject",)) -> LongTable:
    factors = [c for c in frame.columns if c != "value"]
    return LongTable.from_frame(
        frame,
        factors=factors,
        measures=["value"],
        variant_factors=variants,
        schema_levels=list(keys),
        name="value",
    )


def _swept() -> LongTable:
    """One subject, five values of one parameter, no code edit."""
    return _table(
        pd.DataFrame(
            {"subject": ["01"] * 5, "f.p": ["1", "2", "3", "4", "5"], "value": [1.0, 2, 3, 4, 5]}
        ),
        ["f.p"],
    )


def _code_by_subject() -> LongTable:
    """Two subjects: 01 ran f v1 and v2, 02 only v1 (v2 is latest project-wide)."""
    rows = [
        {"subject": "01", "Code:f": "v1", "value": 1.0},
        {"subject": "01", "Code:f": "v2", "value": 2.0},
        {"subject": "02", "Code:f": "v1", "value": 3.0},
    ]
    return _table(pd.DataFrame(rows), ["Code:f"])


# --- the default: one variant ---------------------------------------------


def test_a_swept_param_opens_on_its_first_level() -> None:
    assert slot_selection(_swept(), Slot("value")) == {"f.p": "1"}


def test_first_means_declared_order_not_row_order() -> None:
    table = _table(
        pd.DataFrame({"subject": ["01"] * 3, "f.p": ["10", "2", "1"], "value": [1.0, 2, 3]}),
        ["f.p"],
    )
    # Natural sort: "2" precedes "10".
    assert table.factor("f.p").levels == ["1", "2", "10"]
    assert slot_selection(table, Slot("value")) == {"f.p": "1"}


def test_each_axis_is_resolved_on_its_own() -> None:
    table = _table(
        pd.DataFrame(
            {
                "subject": ["01"] * 4,
                "f.a": ["1", "1", "2", "2"],
                "f.b": ["x", "y", "x", "y"],
                "value": [1.0, 2, 3, 4],
            }
        ),
        ["f.a", "f.b"],
    )
    assert slot_selection(table, Slot("value", variant={"f.b": "y"})) == {"f.a": "1", "f.b": "y"}


def test_a_table_with_no_variants_selects_nothing() -> None:
    table = _table(pd.DataFrame({"subject": ["01", "02"], "value": [1.0, 2.0]}), [])
    assert slot_selection(table, Slot("value")) == {}


def test_a_default_plot_draws_one_series_not_every_variant() -> None:
    table = _swept()
    spec = sp.default_spec(table, "value")
    figure = sp.resolve(spec, sp.layer_table(table, spec))[0]
    rows = figure.panels[0].frame
    assert len(rows) == 1 and figure.color_factor is None


# --- latest ---------------------------------------------------------------


def test_latest_is_one_version_project_wide_and_names_who_lacks_it() -> None:
    narrowed = narrow_slot(_code_by_subject(), Slot("value"))
    assert narrowed.selection == {"Code:f": "v2"}
    assert list(narrowed.frame["subject"]) == ["01"]
    assert narrowed.not_run is not None and list(narrowed.not_run["subject"]) == ["02"]
    assert any("1 location(s) were never run at it" in note for note in narrowed.notes)


def test_latest_on_a_parameter_is_refused_by_name() -> None:
    with pytest.raises(ValueError, match="not a code version"):
        slot_selection(_swept(), Slot("value", variant={"f.p": sp.LATEST}))


def test_a_freeze_wins_unless_the_slot_follows_latest() -> None:
    table = _code_by_subject()
    frozen = Slot("value", frozen={"Code:f": "v1"})
    assert slot_selection(table, frozen) == {"Code:f": "v1"}
    following = Slot("value", frozen={"Code:f": "v1"}, follow_latest=True)
    assert slot_selection(table, following) == {"Code:f": "v2"}


def test_an_unknown_column_in_a_variant_is_ignored() -> None:
    assert slot_selection(_swept(), Slot("value", variant={"g.q": "9"})) == {"f.p": "1"}


def test_a_combination_nobody_ran_selects_nothing_and_says_so() -> None:
    narrowed = narrow_slot(_swept(), Slot("value", variant={"f.p": "99"}))
    assert narrowed.frame.empty
    assert any("never run at" in note for note in narrowed.notes)


# --- comparing: two layers, never pooled across variables ------------------


def test_two_variants_of_one_variable_are_two_layers() -> None:
    table = _swept()
    spec = PlotSpec(
        layers=[
            Layer("p=1", PlotKind.POINT, {"value": Slot("value", variant={"f.p": "1"})}),
            Layer("p=5", PlotKind.POINT, {"value": Slot("value", variant={"f.p": "5"})}),
        ]
    )
    stacked = sp.layer_table(table, spec)
    by_layer = stacked.frame.groupby(LAYER_FACTOR)[sp.Y_MEASURE].sum().to_dict()
    assert by_layer == {"p=1": 1.0, "p=5": 5.0}


def test_variants_never_pool_across_variables() -> None:
    frame = pd.DataFrame(
        {"subject": ["01", "02"], "EMG": [1.0, 2.0], "Force": [10.0, 20.0]}
    )
    spec = PlotSpec(
        layers=[
            Layer("EMG", PlotKind.POINT, {"value": Slot("EMG")}),
            Layer("Force", PlotKind.POINT, {"value": Slot("Force")}),
        ],
        roles={"subject": Role.COLLAPSE},
    )
    figure = sp.resolve(spec, sp.layer_table(frame, spec))[0]
    # One mean per layer, never one mean over both variables.
    rows = figure.panels[0].frame
    means = rows.groupby("__color")["__y"].mean().round(3).to_dict()
    assert means == {"EMG": 1.5, "Force": 15.0}


def test_a_stale_code_role_from_a_saved_plot_is_dropped() -> None:
    table = _code_by_subject()
    spec = PlotSpec.of("value", "point", roles={"Code:f": Role.ITERATE})
    stacked = sp.layer_table(table, spec)
    assert "Code:f" not in stacked.factor_names
    assert drop_unknown_roles(spec, stacked).roles == {}


def test_versions_order_as_given_and_non_versions_rank_lowest() -> None:
    """``version_rank`` is the one order of code versions (saved-plot thawing
    reads it; 2026-12-09 it imported a name that no longer existed, so every
    saved plot silently reopened on current code — logged, now tested).

    The order is GIVEN, oldest first, never read off the label: a version is
    named by its code hash since 2026-12-17, and sorting hashes says nothing.
    """
    import pandas as pd

    from scistackplot.reduce.variants import _newest_version, pin_latest, version_rank

    # Oldest first, and deliberately not in text order.
    order = ["c0ffee1", "0badf00", "beefca7"]
    rank = lambda level: version_rank(level, order)  # noqa: E731
    assert sorted(["beefca7", "(n/a)", "0badf00", "c0ffee1"], key=rank) == [
        "(n/a)", "c0ffee1", "0badf00", "beefca7",
    ]
    assert _newest_version(pd.Series(["0badf00", "c0ffee1", "(n/a)", None]), order) == "0badf00"
    assert _newest_version(pd.Series(["(n/a)"]), order) is None

    frame = pd.DataFrame({"Code:f": ["c0ffee1", "0badf00"]})
    assert pin_latest(frame, {"Code:f": "latest"}, {"Code:f": order}) == {"Code:f": "0badf00"}
    # No order given for the column: left as given, so it matches nothing.
    assert pin_latest(frame, {"Code:f": "latest"}, {}) == {"Code:f": "latest"}


def test_a_numbered_label_has_no_meaning_of_its_own() -> None:
    """``v10`` is not newer than ``v9`` unless the source says so: nothing
    parses a number out of a label any more (user, 2026-12-17)."""
    from scistackplot.reduce.variants import version_rank

    assert version_rank("v10", ["v10", "v9"]) == 1
    assert version_rank("v9", ["v10", "v9"]) == 2
    assert version_rank("v10", []) == 0


def test_a_list_pin_is_membership() -> None:
    """A grouping's pin may name several levels (2026-12-09: a tuple was
    compared as the text "('a', 'b')" and matched nothing, so every row was
    grouped as '(missing)')."""
    import pandas as pd

    from scistackplot.reduce.variants import selection_mask

    frame = pd.DataFrame({"scheme": ["a", "b", "c"]})
    assert selection_mask(frame, {"scheme": ("a", "b")}).tolist() == [True, True, False]
    assert selection_mask(frame, {"scheme": ["c"]}).tolist() == [False, False, True]


# --- a duplicate layer's name ----------------------------------------------


def _swept_with_code() -> LongTable:
    rows = [
        {"subject": "01", "f.p": p, "Code:f": c, "value": 1.0}
        for p in ("1", "2") for c in ("v1", "v2")
    ]
    return _table(pd.DataFrame(rows), ["f.p", "Code:f"])


def test_a_duplicate_layer_is_labelled_by_only_what_differs() -> None:
    """ "FilteredEMG · p=2", not every axis and not " (2)" (user, 2026-12-09)."""
    table = _swept_with_code()
    first = Slot("value")  # defaults: p=1, latest code v2
    assert distinguishing_label(table, Slot("value", variant={"f.p": "2"}), [first]) == "p=2"
    assert distinguishing_label(table, Slot("value", variant={"Code:f": "v1"}), [first]) == "f v1"
    assert distinguishing_label(table, Slot("value", variant={"f.p": "2", "Code:f": "v1"}), [first]) == "p=2 · f v1"


def test_the_same_variant_or_no_other_layer_gives_no_label() -> None:
    table = _swept_with_code()
    assert distinguishing_label(table, Slot("value", variant={"f.p": "1"}), [Slot("value")]) == "", (
        "p=1 IS the default: the same variant, so the name falls back to (2)"
    )
    assert distinguishing_label(table, Slot("value"), []) == ""


# --- which combinations have records (the ⋔ picker greys the rest) ---------


def test_recorded_combinations_are_the_distinct_variant_rows() -> None:
    combos = sp.reduce.variants.recorded_combinations(_code_by_subject())
    assert sorted(combos, key=lambda c: c["Code:f"]) == [{"Code:f": "v1"}, {"Code:f": "v2"}]
    assert sp.reduce.variants.recorded_combinations(_swept_with_code()) == [
        {"f.p": p, "Code:f": c} for p in ("1", "2") for c in ("v1", "v2")
    ]


# --- run options open on the latest (user, 2026-12-09) ----------------------


def _rerun_with_new_options(*, flagged: bool = True) -> LongTable:
    """The loader ran `distribute=true` after `distribute=false`; the new set
    sorts LAST, so "first level" would open on the stale run. The source's
    latest flag (scidb's rule) marks only the new run's records."""
    rows = [
        {"subject": s, "Run:load": opts, "value": v, "__latest": opts.endswith("true")}
        for s in ("01", "02")
        for opts, v in (("distribute=false", 1.0), ("distribute=true", 2.0))
    ]
    frame = pd.DataFrame(rows)
    table = LongTable.from_frame(
        frame,
        factors=["subject", "Run:load"],
        measures=["value"],
        variant_factors=["Run:load"],
        schema_levels=["subject"],
        name="value",
        latest_column="__latest" if flagged else None,
    )
    return table


def test_a_run_options_axis_opens_on_the_options_last_run() -> None:
    table = _rerun_with_new_options()
    assert slot_selection(table, Slot("value")) == {"Run:load": "distribute=true"}


def test_latest_on_a_run_options_axis_is_the_options_last_run() -> None:
    """The ⋔ dropdown's "latest run options" sends 'latest'. It raised "is not
    a code version" until 2026-12-09."""
    table = _rerun_with_new_options()
    assert slot_selection(table, Slot("value", variant={"Run:load": "latest"})) == {
        "Run:load": "distribute=true"
    }
    narrowed = narrow_slot(table, Slot("value", variant={"Run:load": "latest"}))
    assert sorted(narrowed.frame["value"]) == [2.0, 2.0]


def test_a_named_run_option_set_is_drawn_as_chosen() -> None:
    table = _rerun_with_new_options()
    assert slot_selection(table, Slot("value", variant={"Run:load": "distribute=false"})) == {
        "Run:load": "distribute=false"
    }


def test_with_no_latest_flag_run_options_fall_back_to_the_first() -> None:
    table = _rerun_with_new_options(flagged=False)
    assert slot_selection(table, Slot("value")) == {"Run:load": "distribute=false"}
