"""
Layers over several variables, on real scidb data.

"Plot Raw against Filtered" and "plot v1 against v2" are one mechanism: a plot
is a list of layers, each slot drawing ONE variable at ONE variant
(``.claude/plan-plot-studio-data-pane-cleanup.md``). The layers stack into one
``y`` column told apart by the ``Layer`` factor, so the comparison takes a
colour or a facet like anything else, and the export is one ``for_each`` input
per slot.

Replaces ``test_variant_rows_multivariable.py`` (2026-12-09), whose variant
rows shared one frame: there the danger was a row claiming another variable's
rows. Each layer now loads its own variable's table, so that cannot happen by
construction; these tests pin that the VALUES still come from the right
variable, that what cannot stack is refused with a reason, and that the
export loads what the preview drew.
"""

from __future__ import annotations

from dataclasses import replace

import pytest
from scistackplot import Layer, PlotKind, PlotSpec, Role, Slot, capabilities, resolve
from scistackplot.model.compiled import LAYER_FACTOR, Y_MEASURE

from scistackplotdb import ScidbSource, generate_endpoint

from conftest import ver

pytest.importorskip("seaborn")

ROLES = {"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE}


def _layer(name: str, variable: str, kind=PlotKind.BOX, **variant) -> Layer:
    return Layer(name, kind, {"value": Slot(variable, variant=dict(variant))})


def _two_variable_spec(**settings) -> PlotSpec:
    return PlotSpec(
        layers=[_layer("Raw", "StepLength"), _layer("Scaled", "Scaled")],
        **{"roles": ROLES, **settings},
    )


@pytest.fixture
def scaled(seeded):
    """A second trial-level scalar, produced by a pipeline step so it carries
    the provenance columns a real second variable would."""
    from scidb import for_each

    from conftest import Scaled, StepLength

    def double_it(value):
        return float(value) * 2.0

    for_each(double_it, inputs={"value": StepLength}, outputs=[Scaled], subject=[], session=[], trial=[])
    return seeded


def test_two_layers_over_two_variables_stack_by_layer(scaled):
    table = ScidbSource(scaled).layer_table(_two_variable_spec())

    assert [str(level) for level in table.factor(LAYER_FACTOR).levels] == ["Raw", "Scaled"]
    assert table.frame[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 12, "Scaled": 12}


def test_values_come_from_the_right_variable(scaled):
    """Not just the row counts: the numbers themselves must not be swapped."""
    frame = ScidbSource(scaled).layer_table(_two_variable_spec()).frame

    raw = frame[frame[LAYER_FACTOR] == "Raw"][Y_MEASURE].sort_values().to_numpy()
    doubled = frame[frame[LAYER_FACTOR] == "Scaled"][Y_MEASURE].sort_values().to_numpy()
    assert doubled == pytest.approx(raw * 2.0)


def test_the_layer_factor_takes_a_role_like_any_other(scaled):
    spec = _two_variable_spec()
    table = ScidbSource(scaled).layer_table(spec)

    assert len(resolve(replace(spec, color=LAYER_FACTOR), table)) == 1
    separate = resolve(spec.with_roles(**{LAYER_FACTOR: Role.ITERATE}), table)
    assert {figure.figure_key[LAYER_FACTOR] for figure in separate} == {"Raw", "Scaled"}


# --- dict/struct variables -------------------------------------------------


def _emg_spec() -> PlotSpec:
    return PlotSpec(
        layers=[_layer("Raw", "Emg", PlotKind.LINE), _layer("Filtered", "EmgFiltered", PlotKind.LINE)],
        # One line per record per layer; the muscles are panels.
        roles={
            "ColName": Role.FACET,
            LAYER_FACTOR: Role.GROUP,
            "subject": Role.GROUP,
            "session": Role.GROUP,
            "trial": Role.GROUP,
        },
        groups=[LAYER_FACTOR, "trial", "session", "subject"],
        color=LAYER_FACTOR,
    )


def test_two_dict_variables_stack_on_their_shared_fields(seeded):
    """Raw vs Filtered EMG, muscle by muscle: each is melted to its fields
    first, so nothing downstream can tell this from two scalar variables."""
    table = ScidbSource(seeded).layer_table(_emg_spec())

    assert {str(v) for v in table.factor("ColName").levels} == {"RHAM", "RTA", "LMG"}
    # 3 subjects x 2 sessions x 2 trials x 3 muscles, per layer.
    assert table.frame[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 36, "Filtered": 36}


def test_two_dict_variables_render_as_one_figure_with_a_panel_per_muscle(seeded):
    figures = resolve(_emg_spec(), ScidbSource(seeded).layer_table(_emg_spec()))

    assert len(figures) == 1
    assert len(figures[0].panels) == 3
    assert {str(v) for v in figures[0].color_order} == {"Raw", "Filtered"}


def test_stackable_with_offers_only_what_stacks(scaled):
    """The candidates a second layer is offered (and why the rest are not)."""
    source = ScidbSource(scaled)
    assert "Scaled" in source.stackable_with("StepLength")
    report = source.stackable_report("StepLength")
    assert "Signal" in report["rejected"], "different shape"
    assert "Mass" in report["rejected"], "different schema level"
    assert source.stackable_with("Emg") == ["EmgFiltered"]
    assert "Signal" not in source.stackable_with("Emg"), "a dict has no single value"


def test_stacking_refuses_mismatched_shapes(seeded):
    spec = PlotSpec(layers=[_layer("a", "StepLength"), _layer("b", "Signal")])
    table = ScidbSource(seeded).layer_table(spec)
    assert "same kind of value" in " ".join(table.layer_notes.get("b", []))


def test_stacking_refuses_mismatched_schema_levels(seeded):
    """Mass is subject-level; stacking it with trials would inflate n."""
    spec = PlotSpec(layers=[_layer("a", "StepLength"), _layer("b", "Mass")])
    table = ScidbSource(seeded).layer_table(spec)
    assert "count one observation as several" in " ".join(table.layer_notes.get("b", []))


# --- the export --------------------------------------------------------------


def test_each_layer_loads_its_own_variable_in_the_generated_endpoint(scaled):
    """One `for_each` input per slot: `as_table` hands a function schema keys
    and data columns only, so the split happens where the LOAD happens."""
    spec = _two_variable_spec()
    code = generate_endpoint(spec, ScidbSource(scaled).layer_table(spec))

    assert '"steplength": StepLength,' in code.foreach_source
    assert '"scaled": Scaled,' in code.foreach_source
    assert "as_table=['steplength', 'scaled']" in code.foreach_source
    assert "scaled.rename(columns={'Scaled': 'y'})" in code.function_source
    compile(code.source, "<generated>", "exec")


def test_the_generated_two_variable_function_runs(scaled):
    """The export is literal seaborn, so running it is the only meaningful check."""
    import matplotlib.pyplot as plt

    source = ScidbSource(scaled)
    spec = _two_variable_spec()
    code = generate_endpoint(spec, source.layer_table(spec))
    namespace: dict = {}
    exec(compile(code.function_source, "<generated>", "exec"), namespace)  # noqa: S102

    # The frames an endpoint receives: each variable under its own column.
    keys = ["subject", "session", "trial"]
    steps = source.get_table(["StepLength"]).frame[[*keys, "StepLength"]].reset_index(drop=True)
    doubled = source.get_table(["Scaled"]).frame[[*keys, "Scaled"]].reset_index(drop=True)
    figure = namespace[code.function_name](steps, doubled, "figure.png")
    assert figure.axes
    plt.close(figure)


# --- several versions: each slot draws current code unless it names one -------


@pytest.fixture
def scaled_two_versions(seeded):
    """`Scaled` produced by two bodies of `double_it` (v1 superseded by v2);
    `StepLength` saved directly, one generation."""
    from scidb import for_each

    from conftest import Scaled, StepLength

    def double_v1(value):
        return float(value) * 2.0

    def double_v2(value):
        return float(value) * 2.0 + 100.0

    for body in (double_v1, double_v2):
        body.__name__ = "double_it"
        for_each(body, inputs={"value": StepLength}, outputs=[Scaled], subject=[], session=[], trial=[])
    return seeded


CODE = "Code:double_it"


def test_a_slot_naming_no_code_draws_current_records(scaled_two_versions):
    table = ScidbSource(scaled_two_versions).layer_table(_two_variable_spec())

    second = ver(scaled_two_versions, "double_it", 2)
    assert table.layer_selections["Scaled"]["value"] == {CODE: second}, "never both versions pooled"
    assert table.frame[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 12, "Scaled": 12}


def test_one_slot_can_pin_its_own_variable_to_an_old_version(scaled_two_versions):
    first = ver(scaled_two_versions, "double_it", 1)
    spec = PlotSpec(layers=[_layer("Raw", "StepLength"), _layer("Scaled v1", "Scaled", **{CODE: first})], roles=ROLES)
    table = ScidbSource(scaled_two_versions).layer_table(spec)

    assert table.layer_selections["Scaled v1"]["value"] == {CODE: first}
    frame = table.frame
    raw = frame[frame[LAYER_FACTOR] == "Raw"][Y_MEASURE].sort_values().to_numpy()
    old = frame[frame[LAYER_FACTOR] == "Scaled v1"][Y_MEASURE].sort_values().to_numpy()
    assert old == pytest.approx(raw * 2.0), "v1's values, not v2's (+100)"


def test_the_export_loads_current_code_like_the_preview(scaled_two_versions):
    """The version the preview drew, never scidb's per-location "latest"
    (user, 2026-12-09)."""
    spec = _two_variable_spec()
    code = generate_endpoint(spec, ScidbSource(scaled_two_versions).layer_table(spec))

    second = ver(scaled_two_versions, "double_it", 2)
    assert f'"scaled": Variant(Scaled, fn=\'double_it\', code_version=\'{second}\'),' in code.foreach_source
    assert '"steplength": StepLength,' in code.foreach_source, "one version: loads bare"


# --- panel assignment reads the project's [units] -----------------------------


def test_declared_units_decide_whether_two_variables_share_a_panel(scaled, monkeypatch):
    """`ScidbSource` hands the table a live `[units]` reader: different
    declared units refuse a shared panel, the same (or unknown) units share."""
    import scifor.project.units as units

    spec = PlotSpec(
        layers=[
            _layer("Raw", "StepLength", PlotKind.POINT),
            replace(_layer("Scaled", "Scaled", PlotKind.POINT), panel="Raw"),
        ],
        figure_level="subject",
    )
    table = ScidbSource(scaled).layer_table(spec)

    monkeypatch.setattr(units, "project_units", lambda: {"StepLength": "m", "Scaled": "cm"})
    report = capabilities(spec, table)["panels"]
    assert report["labels"] == {"Raw": "Raw", "Scaled": "Scaled"}
    assert "cm" in report["conflicts"]["Scaled"]

    monkeypatch.setattr(units, "project_units", lambda: {"StepLength": "m"})
    report = capabilities(spec, table)["panels"]
    assert report == {"labels": {"Raw": "Raw", "Scaled": "Raw"}, "conflicts": {}}


# --- hidden layers (plan-plot-studio-three-section-rail, Stage 1) -------------


def test_a_hidden_layer_is_never_loaded(scaled):
    """Hidden = not there: its variable is not even queried, so a hidden
    layer naming a variable the database does not have changes nothing."""
    ghost = replace(_layer("Ghost", "NoSuchVariable"), visible=False)
    hidden = replace(_layer("Scaled", "Scaled"), visible=False)
    spec = PlotSpec(layers=[_layer("Raw", "StepLength"), hidden, ghost], roles=ROLES)
    source = ScidbSource(scaled)
    table = source.layer_table(spec)

    assert table.frame[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 12}
    assert table.layer_notes == {}
    rows = {e["name"]: (e["visible"], e["drawn"], e["rows"]) for e in capabilities(spec, table)["layers"]}
    assert rows == {"Raw": (True, True, 12), "Scaled": (False, False, 0), "Ghost": (False, False, 0)}


def test_showing_a_layer_again_draws_it_with_its_settings(scaled):
    hidden = replace(_layer("Scaled", "Scaled"), visible=False, colour="#123456")
    spec = PlotSpec(layers=[_layer("Raw", "StepLength"), hidden], roles=ROLES)
    shown = replace(spec, layers=[spec.layers[0], replace(hidden, visible=True)])
    table = ScidbSource(scaled).layer_table(shown)

    assert table.frame[LAYER_FACTOR].value_counts().to_dict() == {"Raw": 12, "Scaled": 12}
    assert shown.layers[1].colour == "#123456"


def test_the_export_has_no_input_for_a_hidden_layer(scaled):
    hidden = replace(_layer("Scaled", "Scaled"), visible=False)
    spec = PlotSpec(layers=[_layer("Raw", "StepLength"), hidden], roles=ROLES)
    code = generate_endpoint(spec, ScidbSource(scaled).layer_table(spec))

    assert "hidden in the preview, so not drawn here: layer(s) 'Scaled'" in code.function_source
    assert '"steplength": StepLength,' in code.foreach_source
    assert "Scaled" not in code.foreach_source, "no for_each input for the hidden layer"
    assert "scaled.rename" not in code.function_source
    compile(code.source, "<generated>", "exec")
