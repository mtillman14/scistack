"""Endpoint generation: spec -> plot_ function + for_each call."""

from __future__ import annotations

import pytest
from scistackplot import PlotKind, PlotSpec, Role

from scistackplotdb import ScidbSource, default_path_template, generate_endpoint

pytest.importorskip("seaborn")


@pytest.fixture
def table(seeded):
    return ScidbSource(seeded).get_table(["StepLength"])


@pytest.fixture
def iterating_spec():
    return PlotSpec(
        measures=["StepLength"],
        roles={"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
    )


def test_iterate_roles_become_foreach_keywords(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")

    assert code.iterate_keys == ["subject"]
    assert "subject=[]," in code.foreach_source
    # Non-iterated keys stay as DataFrame columns (decision D2) — they must NOT
    # appear as iteration keywords.
    assert "session=[]" not in code.foreach_source
    assert "trial=[]" not in code.foreach_source


def test_a_nested_iterated_key_carries_its_ancestors_into_for_each(table):
    """The fan-out decision is made once, in scistackplot, so the pipeline
    inherits it.

    Iterating `trial` alone would run the endpoint once per trial NUMBER,
    pooling every subject into one figure — a different figure set from the one
    the panel previewed.
    """
    spec = PlotSpec(measures=["StepLength"], roles={"trial": Role.ITERATE})
    code = generate_endpoint(spec, table, input_variable="StepLength")

    assert code.iterate_keys == ["subject", "session", "trial"]
    for key in ("subject", "session", "trial"):
        assert f"{key}=[]," in code.foreach_source
        # Every iterated key must reach the filename, or two figures collide.
        assert f"{{{key}}}" in code.path_template


def test_for_each_keys_run_in_schema_order_not_role_order(table):
    """Dict order is click order; the PathOutput template must not inherit it."""
    spec = PlotSpec(
        measures=["StepLength"],
        roles={"trial": Role.ITERATE, "subject": Role.ITERATE, "session": Role.GROUP},
    )
    code = generate_endpoint(spec, table, input_variable="StepLength")

    assert code.iterate_keys == ["subject", "trial"]
    assert code.path_template.index("{subject}") < code.path_template.index("{trial}")


def test_plot_input_is_passed_as_a_table(table, iterating_spec):
    """plot_ does not default as_table on (only stat_ does), so say it."""
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")
    assert "as_table=['df']" in code.foreach_source


def test_generated_call_has_no_finalized_argument(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")
    assert "finalized" not in code.foreach_source


def test_path_template_names_every_iterate_key():
    """Omitting one would make two figures write the same file."""
    template = default_path_template("plot_steplength", ["subject", "session"])
    assert "{subject}" in template
    assert "{session}" in template


def test_a_plot_step_declares_no_output_variable(table, iterating_spec):
    """D6/D11: the figure is recorded under its PathOutput's name."""
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")
    assert code.output_variable == ""
    assert "outputs=" not in code.foreach_source
    assert 'name="steplength"' in code.foreach_source


def test_generated_source_compiles(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")
    compile(code.source, "<generated>", "exec")


def test_second_measure_is_passed_as_a_second_input(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"], x_measure="Mass")
    spec = PlotSpec(
        measures=["StepLength"],
        x_measure="Mass",
        roles={"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP},
        groups=["trial", "session", "subject"],
        color="subject",
        kind=PlotKind.SCATTER,
    )

    code = generate_endpoint(
        spec, table, input_variable="StepLength", x_variable="Mass"
    )
    assert '"df_x": Mass,' in code.foreach_source
    assert "as_table=['df', 'df_x']" in code.foreach_source
    # The function TAKES the input it is passed, and joins it (until
    # 2026-10-22 the signature was `(df, filename)` and for_each failed).
    assert "(df, df_x, filename)" in code.source
    assert "df_x[[*_on, 'Mass']]" in code.source
    compile(code.source, "<generated>", "exec")


def test_regression_endpoint_fits_with_csvstats(seeded):
    source = ScidbSource(seeded)
    table = source.get_table(["StepLength"], x_measure="Mass")
    spec = PlotSpec(
        measures=["StepLength"],
        x_measure="Mass",
        roles={"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP},
        groups=["trial", "session", "subject"],
        color="subject",
        kind=PlotKind.REGRESSION,
    )
    code = generate_endpoint(spec, table, input_variable="StepLength", x_variable="Mass")
    assert "from csvstats.regression import linear_fit" in code.source
    assert "(df, df_x, filename)" in code.source
    compile(code.source, "<generated>", "exec")


# --- variants ---------------------------------------------------------------
#
# Everything the GUI can do has to be writable by hand, so a variant figure has
# to survive export. The two shapes below are the whole contract:
#   one variant  -> one `df` input, pinned by a Variant(...) wrapper
#   two or more  -> one input each, concatenated and labelled in the function
# It cannot be one input carrying a variant column: `as_table` hands a function
# schema keys and data columns only, never the branch-param/code columns that
# tell variants apart (scifor's `_extract_data`).


@pytest.fixture
def comparison_spec():
    from scistackplot.model.spec import VariantSet

    return PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
        variant_sets=[
            VariantSet("baseline", {"Code:bandpass": "v1"}),
            VariantSet("new filter", {"bandpass.low_hz": ["20", "50"]}),
        ],
    )


def test_one_variant_pins_the_single_input(table):
    from scistackplot.model.spec import VariantSet

    spec = PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
        variant_sets=[VariantSet("current", {"CodeIsLatest": True})],
    )

    code = generate_endpoint(spec, table, input_variable="StepLength")

    assert '"df": Variant(StepLength, code_version=\'latest\')' in code.foreach_source
    assert "def plot_steplength(df, filename)" in code.function_source


def test_each_variant_becomes_its_own_input(table, comparison_spec):
    code = generate_endpoint(comparison_spec, table, input_variable="StepLength")

    assert '"baseline": Variant(StepLength, fn=\'bandpass\', code_version=\'v1\')' in (
        code.foreach_source
    )
    # `new_filter` names no code version. This table (StepLength, saved
    # directly, one generation) has no default pin, so — exactly like the
    # preview (variants.effective_selection) — the row exports as written.
    # A table WITH a default adds code_version='latest' (see
    # test_a_row_naming_no_code_exports_current_code_when_the_table_has_a_default).
    assert '"new_filter": Variant(StepLength, fn=\'bandpass\', low_hz=[\'20\', \'50\'])' in (
        code.foreach_source
    )
    assert "as_table=['baseline', 'new_filter']" in code.foreach_source


def test_a_row_naming_no_code_exports_current_code_when_the_table_has_a_default(
    table, comparison_spec
):
    """Where the preview adds the source default (a variable holding several
    generations), the export adds it too: `new_filter` names no code, so it
    loads current code, never every version at once (2026-10-15)."""
    from dataclasses import replace

    versioned = replace(
        table, default_pin={"CodeIsLatest": True}, latest_column="CodeIsLatest"
    )

    code = generate_endpoint(comparison_spec, versioned, input_variable="StepLength")

    assert (
        '"new_filter": Variant(Variant(StepLength, fn=\'bandpass\', '
        "low_hz=['20', '50']), code_version='latest')"
    ) in code.foreach_source
    # An explicit version is used as written — no flag beside it.
    assert '"baseline": Variant(StepLength, fn=\'bandpass\', code_version=\'v1\')' in (
        code.foreach_source
    )


def test_the_generated_function_labels_and_stacks_them(table, comparison_spec):
    code = generate_endpoint(comparison_spec, table, input_variable="StepLength")

    assert "def plot_steplength(baseline, new_filter, filename)" in code.function_source
    assert "baseline.assign(**{'Variant': 'baseline'})" in code.function_source
    assert "new_filter.assign(**{'Variant': 'new filter'})" in code.function_source


def test_variant_input_names_are_identifiers(table):
    """A variant is named for a reader ("20 Hz + latest"); a parameter cannot be."""
    from scistackplot.model.spec import VariantSet

    spec = PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
        variant_sets=[
            VariantSet("20 Hz + latest", {"bandpass.low_hz": "20"}),
            VariantSet("50 Hz + latest", {"bandpass.low_hz": "50"}),
        ],
    )

    code = generate_endpoint(spec, table, input_variable="StepLength")

    assert "def plot_steplength(v_20_hz_latest, v_50_hz_latest, filename)" in (
        code.function_source
    )


def test_a_multi_function_selection_nests_variants(table):
    """Two producing functions cannot share one Variant(fn=...), and dotted-string
    kwargs would leak a reserved namespace into code the user is meant to edit."""
    from scistackplot.model.spec import VariantSet

    spec = PlotSpec(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        kind=PlotKind.BOX,
        variant_sets=[
            VariantSet("old load, 20 Hz", {"Code:loadEMG": "v1", "bandpass.low_hz": "20"})
        ],
    )

    code = generate_endpoint(spec, table, input_variable="StepLength")

    assert (
        "Variant(Variant(StepLength, fn='bandpass', low_hz='20'), "
        "fn='loadEMG', code_version='v1')" in code.foreach_source
    )


def test_generated_variant_source_compiles(table, comparison_spec):
    code = generate_endpoint(comparison_spec, table, input_variable="StepLength")

    compile(code.function_source, "<generated>", "exec")


# --- The inputs map: ONE owner for the snippet and the canvas (issue #19) ----


def test_a_plain_plot_is_fed_by_a_bare_variable_and_an_output_path(table, iterating_spec):
    from scistackplotdb import why_not_wireable

    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")

    assert list(code.inputs) == ["df", "filename"]
    assert code.inputs["df"].variable == "StepLength"
    assert code.inputs["df"].column is None
    assert code.inputs["filename"].template == code.path_template
    assert code.as_table == ["df"]
    assert why_not_wireable(code.inputs) is None


def test_the_snippet_is_rendered_from_the_inputs_map(table, iterating_spec):
    """Every input line of the for_each call is an `inputs` entry, in order —
    the canvas wiring reads the same map, so the two cannot drift."""
    code = generate_endpoint(iterating_spec, table, input_variable="StepLength")

    rendered = [f'        "{p}": {i.expression},' for p, i in code.inputs.items()]
    lines = code.foreach_source.splitlines()
    start = lines.index("    inputs={") + 1
    assert lines[start : start + len(rendered)] == rendered
    name = code.function_name.removeprefix("plot_")
    assert f'"filename": PathOutput("{code.path_template}", name="{name}")' in code.foreach_source


def test_a_variant_pin_is_not_wireable_and_says_which_input(table, comparison_spec):
    from scistackplotdb import why_not_wireable

    code = generate_endpoint(comparison_spec, table, input_variable="StepLength")

    assert code.inputs["baseline"].variable is None
    assert not code.inputs["baseline"].wireable
    reason = why_not_wireable(code.inputs)
    assert reason is not None
    assert "baseline = Variant(StepLength" in reason
    assert "new_filter = Variant(StepLength" in reason
    # The output path is always wireable.
    assert code.inputs["filename"].wireable
