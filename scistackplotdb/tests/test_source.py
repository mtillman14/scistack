"""ScidbSource: loading, shapes, ordering, joins, and the variant trap."""

from __future__ import annotations

import pytest
from scistackplot import PlotKind, PlotSpec, Role, RoleError, Shape, resolve, validate

from scistackplotdb import ScidbSource, join_kind, joinable, load_variable

from conftest import SUBJECTS, ver


# --- loading ---------------------------------------------------------------


def test_load_variable_returns_long_rows(seeded):
    loaded = load_variable(seeded, "StepLength")

    assert len(loaded.frame) == 3 * 2 * 2
    assert loaded.levels == ["subject", "session", "trial"]
    assert set(loaded.frame.columns) >= {"subject", "session", "trial"}


def test_subject_level_variable_reports_shallower_levels(seeded):
    assert load_variable(seeded, "Mass").levels == ["subject"]


def test_shapes_are_classified_from_values(seeded):
    source = ScidbSource(seeded)
    described = {m["name"]: m["shape"] for m in source.describe()["measures"]}

    assert described["StepLength"] == str(Shape.SCALAR)
    assert described["Signal"] == str(Shape.SERIES_1D)


# --- ordering (the zero-padded trap) ---------------------------------------


def test_factor_levels_use_declared_order_not_lexicographic(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])

    assert table.factor("subject").levels == SUBJECTS


def test_wide_subject_ordering_is_numeric(db):
    """Ten subjects: lexicographic order would put '10' second."""
    from conftest import Mass

    for n in range(1, 11):
        Mass.save(float(n), subject=f"{n:02d}")

    table = ScidbSource(db).get_table(["Mass"])
    assert table.factor("subject").levels == [f"{n:02d}" for n in range(1, 11)]


# --- joins across schema depth ---------------------------------------------


def test_join_kind_classifies_prefixes():
    assert join_kind(["subject"], ["subject"]) == "identical"
    assert join_kind(["subject"], ["subject", "trial"]) == "broadcast"
    assert join_kind(["subject", "trial"], ["subject"]) == "broadcast"
    assert join_kind(["session"], ["subject", "trial"]) == "incompatible"
    assert joinable(["subject"], ["subject", "session", "trial"])


def test_shallow_variable_broadcasts_across_deeper_rows(seeded):
    from scistackplot.model.compiled import X_MEASURE, Y_MEASURE

    table = ScidbSource(seeded).layer_table(PlotSpec.of("StepLength", PlotKind.SCATTER, x="Mass"))

    # One subject-level Mass value reused across that subject's 4 trial rows.
    assert len(table.frame) == 12
    assert table.frame.groupby("subject")[X_MEASURE].nunique().max() == 1
    # Broadcast across trial rows, Mass is still a SUBJECT-level variable
    # (layers plan, Stage 2: LongTable.measure_level).
    assert table.measure_level(Y_MEASURE) == table.schema_levels[-1]
    assert table.measure_level(X_MEASURE) == "subject"


def test_a_single_variable_reports_its_own_level(seeded):
    source = ScidbSource(seeded)
    assert source.get_table(["Mass"]).measure_level("Mass") == "subject"
    steps = source.get_table(["StepLength"])
    assert steps.measure_level("StepLength") == steps.schema_levels[-1] != "subject"


def test_join_keeps_both_measures_when_data_columns_share_a_name(seeded):
    """
    Two variables' data columns routinely have the SAME name ("value" is the
    default), so the join has to rename before merging — renaming afterwards
    lets one key shadow the other and the first measure's column disappears.
    """
    from scistackplot.model.compiled import X_MEASURE, Y_MEASURE

    table = ScidbSource(seeded).layer_table(PlotSpec.of("StepLength", PlotKind.SCATTER, x="Mass"))

    assert {Y_MEASURE, X_MEASURE} <= set(table.frame.columns)
    assert table.measure_names == [Y_MEASURE, X_MEASURE]
    assert table.frame[X_MEASURE].min() >= 70, "x holds Mass, not a step length"


def test_unknown_variable_raises_key_error(seeded):
    with pytest.raises(KeyError, match="Unknown variable"):
        ScidbSource(seeded).get_table(["NoSuchVariable"])


def test_joinable_with_lists_only_scalar_partners(seeded):
    partners = ScidbSource(seeded).joinable_with("StepLength")
    assert "Mass" in partners
    assert "Signal" not in partners  # 1-D cannot supply an x axis


# --- end-to-end resolution against real data -------------------------------


def test_scalar_variable_resolves_to_a_box_plot(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"])
    spec = PlotSpec.of("StepLength", PlotKind.BOX, roles={"session": Role.GROUP, "subject": Role.GROUP, "trial": Role.COLLAPSE}, groups=["subject", "session"], color="subject")

    resolved = resolve(spec, table)[0]
    assert resolved.row_count == 12
    # Colour is paint (2026-09-21): the coloured subject layer keeps its tick
    # layer, so the x axis is session x subject, sessions outermost.
    from scistackplot.text.xaxis import LEAF_SEPARATOR, is_spacer

    # A nested axis puts spacer slots between blocks (xaxis.SPACER_PREFIX);
    # they are positions, not ticks.
    ticks = [x for x in resolved.x_order if not is_spacer(x)]
    outer = [x.split(LEAF_SEPARATOR)[0] for x in ticks]
    assert set(outer) == {"pre", "post"}
    assert len(ticks) == 2 * len(SUBJECTS)


def test_1d_variable_explodes_into_samples(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["Signal"])
    spec = PlotSpec.of("Signal", PlotKind.BAND, roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}, color="session")

    resolved = resolve(spec, table)[0]
    # 8 samples x 2 sessions after summarizing across subjects and trials.
    assert resolved.row_count == 16


# --- dict/struct variables -------------------------------------------------


def test_struct_fields_become_a_factor(seeded):
    """
    A dict-valued variable is stored one column per key. Those columns are
    parallel quantities, so they melt into a field factor rather than the
    plot silently showing whichever column happened to come first.
    """
    table = ScidbSource(seeded).get_table(["Emg"])

    fields = table.field_factors
    assert len(fields) == 1
    assert set(fields[0].levels) == {"RHAM", "RTA", "LMG"}
    # 3 subjects x 2 sessions x 2 trials x 3 muscles
    assert len(table.frame) == 36
    assert table.measure_names == ["Emg"]


def test_struct_defaults_to_one_subplot_per_field(seeded):
    from scistackplot import default_spec

    table = ScidbSource(seeded).get_table(["Emg"])
    spec = default_spec(table, "Emg")
    resolved = resolve(spec, table)[0]

    assert len(resolved.panels) == 3
    assert {p.title for p in resolved.panels} == {"RHAM", "RTA", "LMG"}


def test_struct_shape_is_classified_from_a_field(seeded):
    table = ScidbSource(seeded).get_table(["Emg"])
    assert table.shape_of("Emg") is Shape.SERIES_1D


def test_struct_cannot_be_paired_with_an_x_measure(seeded):
    """PAIRING is the x-axis join: one x value per y, so a dict variable with
    13 fields has no single number to pair each x with."""
    with pytest.raises(ValueError, match="no single value"):
        ScidbSource(seeded).layer_table(PlotSpec.of("Emg", PlotKind.SCATTER, x="Mass"))


def test_struct_cannot_stack_with_a_plain_value(seeded):
    """STACKING is the other operation, and it fails for its own reason: there
    is no correspondence between one number and a set of fields.

    (Two dict variables that SHARE fields do stack — see
    test_layers_multivariable.py.) The second layer is not drawn and says why.
    """
    from scistackplot import Layer, Slot

    spec = PlotSpec(layers=[
        Layer("Emg", PlotKind.BOX, {"value": Slot("Emg")}),
        Layer("Mass", PlotKind.BOX, {"value": Slot("Mass")}),
    ])
    table = ScidbSource(seeded).layer_table(spec)
    assert table.layer_notes.get("Mass"), "Mass cannot share Emg's rows"
    assert "Mass" not in set(table.frame["Layer"].astype(str))


def test_struct_is_not_offered_as_an_x_axis(seeded):
    assert "Emg" not in ScidbSource(seeded).joinable_with("StepLength")


# --- variants --------------------------------------------------------------


@pytest.fixture
def two_variants(seeded):
    """Run one step twice with different constants, producing two variants."""
    import numpy as np
    from scidb import for_each

    from conftest import Scaled, Signal

    def scale_signal(signal, factor):
        return float(np.mean(signal) * factor)

    for factor in (2, 3):
        for_each(
            scale_signal,
            inputs={"signal": Signal, "factor": factor},
            outputs=[Scaled],
            subject=[],
            session=[],
            trial=[],
        )
    return seeded


def test_variants_arrive_as_factor_columns(two_variants):
    loaded = load_variable(two_variants, "Scaled")

    assert loaded.variant_columns, "branch params should become columns"
    # Two records per schema combination — one per variant.
    assert len(loaded.frame) == 2 * 3 * 2 * 2


def test_a_parameter_sweep_draws_one_variant_per_slot(two_variants):
    """The correctness trap: two pipelines' results must not overplot as one.
    The slot answers the sweep (its first value, in declared order), so the
    plotted table has one record per location and no variant axis left to
    pool over."""
    table = ScidbSource(two_variants).layer_table(PlotSpec.of("Scaled", PlotKind.BOX))

    assert table.layer_selections["Scaled"]["value"] == {"scale_signal.factor": "2"}
    assert not table.variant_factors
    assert len(table.frame) == 3 * 2 * 2


def test_two_parameter_values_compare_as_a_layer_each(two_variants):
    """Comparing variants is one layer per variant, coloured by Layer."""
    from scistackplot import Layer, Slot
    from scistackplot.model.compiled import LAYER_FACTOR

    spec = PlotSpec(
        layers=[
            Layer(f"x{v}", PlotKind.BOX, {"value": Slot("Scaled", variant={"scale_signal.factor": v})})
            for v in ("2", "3")
        ],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        color=LAYER_FACTOR,
    )
    table = ScidbSource(two_variants).layer_table(spec)

    assert sorted(str(c) for c in resolve(spec, table)[0].color_order) == ["x2", "x3"]


# --- function-version variants ---------------------------------------------
#
# Two records produced by different versions of ONE function's source carry
# identical branch params, so before `fn_version` they reached the plot layer
# indistinguishable and were overplotted as replicates — the variant trap
# above, reached by the one route it did not cover.
# See docs/claude/function-version-variants.md.


@pytest.fixture
def two_code_versions(seeded):
    """Run one step twice with the same constants but a DIFFERENT body.

    ``__name__`` is what lands in ``_invocation.function_name`` while
    ``function_hash`` is an AST hash of the source, so this models "the user
    edited the function and hit Run" rather than "the user swept a constant".
    """
    import numpy as np
    from scidb import for_each

    from conftest import Scaled, Signal

    def scale_v1(signal):
        return float(np.mean(signal) * 2)

    def scale_v2(signal):
        return float(np.mean(signal) * 2 + 1)

    for body in (scale_v1, scale_v2):
        body.__name__ = "scale_signal"
        for_each(
            body,
            inputs={"signal": Signal},
            outputs=[Scaled],
            subject=[],
            session=[],
            trial=[],
        )
    return seeded


def test_code_version_becomes_a_variant_column(two_code_versions):
    loaded = load_variable(two_code_versions, "Scaled")

    assert "Code:scale_signal" in loaded.frame.columns
    assert "Code:scale_signal" in loaded.variant_columns, (
        "it must be a VARIANT column, not a plain one — that is what arms the "
        "pooling guard"
    )
    assert set(loaded.frame["Code:scale_signal"]) == {ver(two_code_versions, "scale_signal", 1), ver(two_code_versions, "scale_signal", 2)}
    assert len(loaded.frame) == 2 * 3 * 2 * 2


def test_single_code_version_attaches_no_column(two_variants):
    """The ordinary case stays exactly as it was: constants only, no version."""
    loaded = load_variable(two_variants, "Scaled")

    assert "Code:scale_signal" not in loaded.frame.columns
    assert all(not c.startswith("Code:") for c in loaded.variant_columns)


def test_two_code_versions_are_never_pooled(two_code_versions):
    """The reported bug: these two silently overplotted as one line. A slot
    naming no version draws the latest, and only it."""
    source = ScidbSource(two_code_versions)
    table = source.layer_table(PlotSpec.of("Scaled", PlotKind.BOX))

    assert table.layer_selections["Scaled"]["value"] == {"Code:scale_signal": ver(two_code_versions, "scale_signal", 2)}
    assert len(table.frame) == 3 * 2 * 2
    # The VALUES are v2's (scale_v2 adds 1), the originally reported bug.
    raw = source.get_table(["Scaled"]).frame
    expected = raw[raw["Code:scale_signal"] == ver(two_code_versions, "scale_signal", 2)]["Scaled"]
    assert sorted(round(v, 9) for v in table.frame["y"]) == sorted(round(v, 9) for v in expected)


def test_two_code_versions_compare_as_a_layer_each(two_code_versions):
    """Putting v1 beside v2 is a layer per version, coloured by Layer."""
    from scistackplot import Layer, Slot
    from scistackplot.model.compiled import LAYER_FACTOR

    spec = PlotSpec(
        layers=[
            Layer(v, PlotKind.BOX, {"value": Slot("Scaled", variant={"Code:scale_signal": v})})
            for v in (ver(two_code_versions, "scale_signal", 1), ver(two_code_versions, "scale_signal", 2))
        ],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        color=LAYER_FACTOR,
    )
    table = ScidbSource(two_code_versions).layer_table(spec)

    assert len(table.frame) == 2 * 3 * 2 * 2
    assert sorted(str(c) for c in resolve(spec, table)[0].color_order) == sorted(
        ver(two_code_versions, "scale_signal", n) for n in (1, 2)
    )


@pytest.fixture
def constants_and_code_versions(seeded):
    """Two constants CROSSED with two function bodies — four records per combo,
    giving two genuinely multi-level variant factors at once."""
    import numpy as np
    from scidb import for_each

    from conftest import Scaled, Signal

    def scale_v1(signal, factor):
        return float(np.mean(signal) * factor)

    def scale_v2(signal, factor):
        return float(np.mean(signal) * factor + 1)

    for body in (scale_v1, scale_v2):
        body.__name__ = "scale_signal"
        for factor in (2, 3):
            for_each(
                body,
                inputs={"signal": Signal, "factor": factor},
                outputs=[Scaled],
                subject=[],
                session=[],
                trial=[],
            )
    return seeded


def test_default_spec_opens_on_one_variant_of_every_axis(constants_and_code_versions):
    """A constant sweep AND a code edit on one variable: the opening plot
    draws one record per location (latest code, the first constant), never
    a pooled or refused figure."""
    from scistackplot import default_spec

    source = ScidbSource(constants_and_code_versions)
    table = source.get_table(["Scaled"])
    multi = [f for f in table.variant_factors if len(f.levels) > 1]
    assert len(multi) == 2, "a constant variant and a code version, both live"

    spec = default_spec(table, "Scaled")
    stacked = source.layer_table(spec)
    assert stacked.layer_selections["Scaled"]["value"] == {
        "Code:scale_signal": ver(constants_and_code_versions, "scale_signal", 2),
        "scale_signal.factor": "2",
    }
    assert len(stacked.frame) == 3 * 2 * 2
    validate(spec, stacked)  # must not raise


# --- pinning the current code version (Stage 4) -----------------------------


def test_table_carries_a_default_pin_for_the_latest_code(two_code_versions):
    table = ScidbSource(two_code_versions).get_table(["Scaled"])

    assert table.default_pin == {"CodeIsLatest": True}


def test_no_default_pin_without_code_versions(two_variants):
    """``default_pin`` is the SOURCE's opinion about which rows are *current*,
    and with no code versions it has none — so it stays None.

    It is no longer the whole opening selection. ``default_spec`` pins every
    variant axis on top of this (``variants.default_selection``), so a
    constants-only variable still opens on ONE of its variants; see
    ``test_default_spec_pins_a_swept_param_with_no_code_versions``. Keeping the
    two separate is the point: only scidb can say which records are current,
    while "which parameter value do we open on" is a plotting decision.
    """
    table = ScidbSource(two_variants).get_table(["Scaled"])

    assert table.default_pin is None


def test_default_spec_opens_on_current_code(two_code_versions):
    """A variable opens on one layer named after it, drawing current code."""
    from scistackplot import default_spec

    source = ScidbSource(two_code_versions)
    spec = default_spec(source.get_table(["Scaled"]), "Scaled")

    assert [layer.name for layer in spec.layers] == ["Scaled"]
    stacked = source.layer_table(spec)
    assert stacked.layer_selections["Scaled"]["value"] == {"Code:scale_signal": ver(two_code_versions, "scale_signal", 2)}
    validate(spec, stacked)  # must not raise


def test_default_spec_opens_on_one_value_of_a_swept_param(two_variants):
    """A constants-only variable opens on ONE of its variants: the second
    record is a different pipeline variant, and drawing both unasked makes
    them look like replicates. (The old rule pinned only code axes, so a
    swept parameter became COLOUR.)"""
    from scistackplot import default_spec

    source = ScidbSource(two_variants)
    spec = default_spec(source.get_table(["Scaled"]), "Scaled")
    stacked = source.layer_table(spec)

    assert stacked.layer_selections["Scaled"]["value"] == {"scale_signal.factor": "2"}
    assert "scale_signal.factor" not in spec.roles
    assert len(stacked.frame) == 3 * 2 * 2


def test_latest_is_one_version_project_wide_and_names_who_never_ran_it(seeded):
    """User decision (2026-12-09): "latest" is ONE code version for the whole
    project, so a figure never mixes v1 at one subject with v2 at another.
    The cost is that a location never re-run under the newest code is left
    out — so it is never silent: the layer says how many, and the stacked
    table lists them as not run (``LongTable.absent``)."""
    import numpy as np
    from scidb import for_each
    from scistackplot.reduce.layers import ABSENT_NOT_RUN, ABSENT_REASON

    from conftest import Scaled, Signal

    def scale_v1(signal):
        return float(np.mean(signal) * 2)

    def scale_v2(signal):
        return float(np.mean(signal) * 2 + 1)

    scale_v1.__name__ = scale_v2.__name__ = "scale_signal"
    # Everyone gets v1; only subject 01 is then re-run with the edited body.
    for_each(scale_v1, inputs={"signal": Signal}, outputs=[Scaled], subject=[], session=[], trial=[])
    for_each(scale_v2, inputs={"signal": Signal}, outputs=[Scaled], subject=[SUBJECTS[0]], session=[], trial=[])

    table = ScidbSource(seeded).layer_table(PlotSpec.of("Scaled", PlotKind.POINT))

    assert table.layer_selections["Scaled"]["value"] == {"Code:scale_signal": ver(seeded, "scale_signal", 2)}
    assert set(table.frame["subject"].astype(str)) == {SUBJECTS[0]}
    assert len(table.frame) == 2 * 2
    not_run = table.absent[table.absent[ABSENT_REASON] == ABSENT_NOT_RUN]
    assert set(not_run["subject"].astype(str)) == set(SUBJECTS[1:])
    assert len(not_run) == 2 * 2 * 2
    assert any("never run" in note for note in table.layer_notes.get("Scaled", [])), table.layer_notes


def test_struct_fields_keep_their_stored_order(seeded):
    """The fields' order is the order the user stored the columns in — a
    montage's muscles, ``ankle, knee, hip`` — never a natural sort, which
    would put LMG before RHAM on every panel grid and CSV header."""
    table = ScidbSource(seeded).get_table(["Emg"])
    (field,) = table.field_factors
    assert [str(level) for level in field.levels] == ["RHAM", "RTA", "LMG"]
