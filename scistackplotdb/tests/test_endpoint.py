"""Endpoint generation: spec -> plot_ function + for_each call."""

from __future__ import annotations

import pytest
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot

from scistackplotdb import ScidbSource, default_path_template, generate_endpoint

pytest.importorskip("seaborn")


@pytest.fixture
def table(seeded):
    return ScidbSource(seeded).layer_table(PlotSpec.of("StepLength"))


@pytest.fixture
def iterating_spec():
    return PlotSpec.of("StepLength", PlotKind.BOX, roles={"subject": Role.ITERATE, "session": Role.GROUP, "trial": Role.COLLAPSE})


def test_iterate_roles_become_foreach_keywords(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table)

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
    spec = PlotSpec.of("StepLength", roles={"trial": Role.ITERATE})
    code = generate_endpoint(spec, table)

    assert code.iterate_keys == ["subject", "session", "trial"]
    for key in ("subject", "session", "trial"):
        assert f"{key}=[]," in code.foreach_source
        # Every iterated key must reach the filename, or two figures collide.
        assert f"{{{key}}}" in code.path_template


def test_for_each_keys_run_in_schema_order_not_role_order(table):
    """Dict order is click order; the PathOutput template must not inherit it."""
    spec = PlotSpec.of("StepLength", roles={"trial": Role.ITERATE, "subject": Role.ITERATE, "session": Role.GROUP})
    code = generate_endpoint(spec, table)

    assert code.iterate_keys == ["subject", "trial"]
    assert code.path_template.index("{subject}") < code.path_template.index("{trial}")


def test_plot_input_is_passed_as_a_table(table, iterating_spec):
    """plot_ does not default as_table on (only stat_ does), so say it."""
    code = generate_endpoint(iterating_spec, table)
    assert "as_table=['steplength']" in code.foreach_source


def test_generated_call_has_no_finalized_argument(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table)
    assert "finalized" not in code.foreach_source


def test_path_template_names_every_iterate_key():
    """Omitting one would make two figures write the same file."""
    template = default_path_template("plot_steplength", ["subject", "session"])
    assert "{subject}" in template
    assert "{session}" in template


def test_a_plot_step_declares_no_output_variable(table, iterating_spec):
    """D6/D11: the figure is recorded under its PathOutput's name."""
    code = generate_endpoint(iterating_spec, table)
    assert code.output_variable == ""
    assert "outputs=" not in code.foreach_source
    assert 'name="steplength"' in code.foreach_source


def test_generated_source_compiles(table, iterating_spec):
    code = generate_endpoint(iterating_spec, table)
    compile(code.source, "<generated>", "exec")


def test_the_x_variable_is_its_own_input(seeded):
    """Each slot is an input named for its variable (2026-12-09: no more
    `df` / `df_x`); the function joins x onto the layer's rows."""
    spec = PlotSpec.of("StepLength", PlotKind.SCATTER, x="Mass", roles={"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP}, groups=["trial", "session", "subject"], color="subject")
    table = ScidbSource(seeded).layer_table(spec)

    code = generate_endpoint(spec, table)
    assert '"mass": Mass,' in code.foreach_source
    assert "as_table=['mass', 'steplength']" in code.foreach_source
    # The function TAKES the inputs it is passed, and joins them (until
    # 2026-10-22 the signature was `(df, filename)` and for_each failed).
    assert "(mass, steplength, filename)" in code.source
    assert "_layer.merge(_x[[*_on, 'x']]" in code.source
    compile(code.source, "<generated>", "exec")


def test_regression_endpoint_fits_with_csvstats(seeded):
    spec = PlotSpec.of("StepLength", PlotKind.REGRESSION, x="Mass", roles={"subject": Role.GROUP, "session": Role.GROUP, "trial": Role.GROUP}, groups=["trial", "session", "subject"], color="subject")
    code = generate_endpoint(spec, ScidbSource(seeded).layer_table(spec))
    assert "from csvstats.regression import linear_fit" in code.source
    assert "(mass, steplength, filename)" in code.source
    compile(code.source, "<generated>", "exec")


# --- variants ---------------------------------------------------------------
#
# Everything the GUI can do has to be writable by hand, so a variant figure has
# to survive export. Each slot draws ONE variant, so each slot is one input
# with its own Variant(...) wrapper; two layers of one variable at two
# variants are two inputs, stacked and labelled by layer in the function.
# It cannot be one input carrying a variant column: `as_table` hands a function
# schema keys and data columns only, never the branch-param/code columns that
# tell variants apart (scifor's `_extract_data`).

ROLES = {"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}


@pytest.fixture
def comparison_spec():
    return PlotSpec(
        layers=[
            Layer("baseline", PlotKind.BOX, {"value": Slot("StepLength", variant={"Code:bandpass": "3f9c2ab"})}),
            Layer("new filter", PlotKind.BOX, {"value": Slot("StepLength", variant={"bandpass.low_hz": "50"})}),
        ],
        roles=ROLES,
    )


def test_a_pinned_slot_pins_its_input(table):
    spec = PlotSpec.of("StepLength", PlotKind.BOX, roles=ROLES, variant={"Code:bandpass": "latest"})

    code = generate_endpoint(spec, table)

    assert '"steplength": Variant(StepLength, fn=\'bandpass\', code_version=\'latest\')' in code.foreach_source
    assert "def plot_steplength(steplength, filename)" in code.function_source


def test_each_variant_becomes_its_own_input(table, comparison_spec):
    code = generate_endpoint(comparison_spec, table)

    assert '"steplength": Variant(StepLength, fn=\'bandpass\', code_version=\'3f9c2ab\')' in code.foreach_source
    assert '"steplength_2": Variant(StepLength, fn=\'bandpass\', low_hz=\'50\')' in code.foreach_source
    assert "as_table=['steplength', 'steplength_2']" in code.foreach_source


def test_an_unpinned_code_axis_exports_the_version_drawn_not_every_version(seeded):
    """The preview draws an unpinned code axis at its latest version; the
    export must not load the bare variable (every version). Regression
    2026-12-09: the layers rewrite dropped the table's default pin, and an
    unpinned slot exported bare. Read from the stacked table's resolved
    selections (`layer_selections`)."""
    import numpy as np
    from scidb import for_each

    from conftest import Scaled, Signal, ver

    def scale_signal(signal):
        return float(np.mean(signal))

    for body in (scale_signal, lambda signal: float(np.mean(signal) + 1)):
        body.__name__ = "scale_signal"
        for_each(body, inputs={"signal": Signal}, outputs=[Scaled], subject=[], session=[], trial=[])
    spec = PlotSpec.of("Scaled", PlotKind.BOX, roles=ROLES)
    table = ScidbSource(seeded).layer_table(spec)
    second = ver(seeded, "scale_signal", 2)
    assert table.layer_selections["Scaled"]["value"] == {"Code:scale_signal": second}

    code = generate_endpoint(spec, table)

    # The version the preview drew, not scidb's per-location "latest"
    # (user, 2026-12-09: the two differ after a partial re-run).
    assert f'"scaled": Variant(Scaled, fn=\'scale_signal\', code_version=\'{second}\')' in code.foreach_source
    # One version only: nothing to choose between, so it loads bare (wireable).
    one = ScidbSource(seeded).layer_table(PlotSpec.of("StepLength", PlotKind.BOX, roles=ROLES))
    plain = generate_endpoint(PlotSpec.of("StepLength", PlotKind.BOX, roles=ROLES), one)
    assert '"steplength": StepLength,' in plain.foreach_source


def test_the_generated_function_labels_and_stacks_them(seeded, comparison_spec):
    code = generate_endpoint(comparison_spec, ScidbSource(seeded).layer_table(comparison_spec))

    assert "def plot_baseline_new_filter(steplength, steplength_2, filename)" in code.function_source
    assert "_layer.assign(**{'Layer': 'baseline'})" in code.function_source
    assert "_layer.assign(**{'Layer': 'new filter'})" in code.function_source


def test_a_multi_function_selection_nests_variants(table):
    """Two producing functions cannot share one Variant(fn=...), and dotted-string
    kwargs would leak a reserved namespace into code the user is meant to edit."""
    spec = PlotSpec.of(
        "StepLength", PlotKind.BOX, roles=ROLES, variant={"Code:loadEMG": "3f9c2ab", "bandpass.low_hz": "20"}
    )

    code = generate_endpoint(spec, table)

    assert (
        "Variant(Variant(StepLength, fn='bandpass', low_hz='20'), "
        "fn='loadEMG', code_version='3f9c2ab')" in code.foreach_source
    )


def test_generated_variant_source_compiles(table, comparison_spec):
    code = generate_endpoint(comparison_spec, table)

    compile(code.function_source, "<generated>", "exec")


# --- The inputs map: ONE owner for the snippet and the canvas (issue #19) ----


def test_a_plain_plot_is_fed_by_a_bare_variable_and_an_output_path(table, iterating_spec):
    from scistackplotdb import why_not_wireable

    code = generate_endpoint(iterating_spec, table)

    assert list(code.inputs) == ["steplength", "filename"]
    assert code.inputs["steplength"].variable == "StepLength"
    assert code.inputs["steplength"].column is None
    assert code.inputs["filename"].template == code.path_template
    assert code.as_table == ["steplength"]
    assert why_not_wireable(code.inputs) is None


def test_the_snippet_is_rendered_from_the_inputs_map(table, iterating_spec):
    """Every input line of the for_each call is an `inputs` entry, in order —
    the canvas wiring reads the same map, so the two cannot drift."""
    code = generate_endpoint(iterating_spec, table)

    rendered = [f'        "{p}": {i.expression},' for p, i in code.inputs.items()]
    lines = code.foreach_source.splitlines()
    start = lines.index("    inputs={") + 1
    assert lines[start : start + len(rendered)] == rendered
    name = code.function_name.removeprefix("plot_")
    assert f'"filename": PathOutput("{code.path_template}", name="{name}")' in code.foreach_source


def test_a_variant_pin_is_not_wireable_and_says_which_input(table, comparison_spec):
    from scistackplotdb import why_not_wireable

    code = generate_endpoint(comparison_spec, table)

    assert code.inputs["steplength"].variable is None
    assert not code.inputs["steplength"].wireable
    reason = why_not_wireable(code.inputs)
    assert reason is not None
    assert "steplength = Variant(StepLength" in reason
    assert "steplength_2 = Variant(StepLength" in reason
    # The output path is always wireable.
    assert code.inputs["filename"].wireable


def test_after_a_partial_rerun_the_export_loads_what_the_preview_drew(seeded):
    """The second version run on ONE subject only. The preview's latest is that version project-wide, so
    it draws that subject and lists the rest as not plotted; scidb's
    `code_version="latest"` would have loaded every subject (each at its own
    newest). The export pins that version, and loading it gives the preview's rows."""
    import numpy as np
    from scidb import Variant, for_each

    from conftest import Scaled, Signal, ver

    def scale_signal(signal):
        return float(np.mean(signal))

    for_each(scale_signal, inputs={"signal": Signal}, outputs=[Scaled], subject=[], session=[], trial=[])
    first = ScidbSource(seeded).get_table(["Signal"]).frame["subject"].dropna().unique()[0]

    def scale_signal(signal):  # noqa: F811 (a new code version)
        return float(np.mean(signal) + 1)

    for_each(scale_signal, inputs={"signal": Signal}, outputs=[Scaled], subject=[first], session=[], trial=[])

    spec = PlotSpec.of("Scaled", PlotKind.BOX, roles=ROLES)
    table = ScidbSource(seeded).layer_table(spec)
    previewed = sorted(set(table.frame["subject"]))
    assert previewed == [first], "the preview draws only the location run at the second version"

    code = generate_endpoint(spec, table)
    second = ver(seeded, "scale_signal", 2)
    assert f"code_version='{second}'" in code.foreach_source
    assert "code_version='latest'" not in code.foreach_source

    seen: list = []

    def collect(scaled):
        seen.extend(scaled["subject"].unique().tolist())

    for_each(
        collect,
        inputs={"scaled": Variant(Scaled, fn="scale_signal", code_version=second)},
        outputs=[],
        as_table=["scaled"],
        subject=[],
    )
    assert sorted(set(seen)) == previewed
