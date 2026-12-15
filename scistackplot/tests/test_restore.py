"""Restoring a stored spec whose shape may have drifted — salvage, never migrate.

Three guarantees (``.claude/plan-saved-plots.md`` Stage 1):

* **Coverage.** Every field of the spec, however deeply nested, survives
  ``to_dict -> restore_spec`` unchanged. The fixture sets every field to a
  non-default value and a walker checks that it did, so a field added to the
  spec fails here until the fixture — and the round trip — covers it.
* **Drift never raises.** Unknown keys, bad values, old vocabularies and wrong
  types each become a note and a default; everything else is kept.
* **One re-save clears the notes.** A restored spec, saved again, restores
  with no notes and carries no key the spec does not have.
"""

from __future__ import annotations

import json
from dataclasses import fields, is_dataclass, MISSING

import pytest

from spec_helpers import one_layer  # noqa: E402
from scistackplot import (
    DerivedKey,
    Derived,
    PanelNote,
    StatMarks,
    Aggregation,
    Alias,
    BarOptions,
    CategoricalOptions,
    CategoricalStat,
    BinMode,
    CompareMode,
    FitBy,
    HistMultiple,
    HistogramOptions,
    HistStat,
    KdeOptions,
    RegressionOptions,
    StatsCorner,
    Comparison,
    CustomPlot,
    DifferenceBar,
    ErrorBand,
    FacetOptions,
    FactorVariable,
    Filter,
    LegacySpecError,
    LocationFilter,
    Matcher,
    MatchOp,
    NoteKind,
    PanelOverride,
    PlotKind,
    PlotSpec,
    RestoreError,
    Role,
    Statistic,
    StyleOptions,
    TextSizes,
    Layer,
    Slot,
    YAxis,
    reconcile,
    restore_spec,
)
from scistackplot.model.roles import drop_unknown_roles, unknown_role_names


def full_layer() -> Layer:
    """A layer with every field at a NON-default value (``custom`` aside: a
    built-in kind has none, :func:`full_custom_spec` covers it)."""
    return Layer(
        name="Step",
        kind=PlotKind.BOX,
        slots={
            "value": Slot(
                "StepLength",
                variant={"Code:bandpass": "v1", "bandpass.low_hz": "20"},
                frozen={"Code:load": "v2"},
                follow_latest=True,
            )
        },
        panel="Hip",
        level="session",
        axis="y",
        colour="#123456",
        colour_by=FactorVariable("Demographics", "Sex", {"Code:load": "latest"}, name="sex"),
        group_by=["subject", "session"],
        where=[Filter("session", include=["pre"], exclude=["post"], minimum=0.0, maximum=9.0)],
        span="mask",
        line_weight=0.5,
        sample_weight=2.5,
        marker_size=12.0,
        alpha=0.5,
        cell_statistic=Statistic.MEDIAN,
        index_column="time",
        aggregate=Aggregation(statistic=Statistic.MEDIAN, error=ErrorBand.SEM, pooled=True),
        show_sample=["trial"],
        join_sample=True,
        sample_color="subject",
        sample_in_legend=False,
        comparison=Comparison(layer="session", level="pre", mode=CompareMode.PERCENT, active=False),
        summary=True,
        shade="gradient",
        histogram=HistogramOptions(
            bins=BinMode.WIDTH,
            bin_count=12,
            bin_width=0.25,
            range_min=0.5,
            range_max=2.0,
            stat=HistStat.DENSITY,
            multiple=HistMultiple.DODGE,
            exact_values=(0.0,),
            show_nan=False,
        ),
        regression=RegressionOptions(
            fit_line=False,
            show_stats=False,
            ci_band=True,
            fit_by=FitBy.POOLED,
            stats_corner=StatsCorner.LOWER_RIGHT,
        ),
        kde=KdeOptions(bandwidth_adjust=1.5, cut=1.0, fill=True),
        categorical=CategoricalOptions(stat=CategoricalStat.PROPORTION, level="fall"),
        bar=BarOptions(stack=True),
    )


def full_spec() -> PlotSpec:
    """Every field of every nested dataclass at a NON-default value."""
    return PlotSpec(
        name="Step length by visit",
        layers=[
            full_layer(),
            Layer("Peak time", PlotKind.AXIS_LINE, {"value": Slot("PeakTime")}, axis="y"),
        ],
        roles={
            "session": Role.GROUP,
            "limb": Role.GROUP,
            "subject": Role.COLLAPSE,
            "trial": Role.FACET,
        },
        groups=["limb", "session"],
        color="limb",
        hooks=False,
        show_missing_levels=False,
        time_zone="UTC",
        facet=FacetOptions(
            n_rows=2,
            n_cols=3,
            rows=[Matcher(op=MatchOp.STARTS_WITH, value="R", label="Right")],
            cols=[Matcher(op=MatchOp.REGEX, value="TA$", label="Tib")],
            share_x=False,
        ),
        y_axis=YAxis(scope=["subject"], minimum=0.0, maximum=2.5),
        style=StyleOptions(
            palette="viridis",
            width=7.2,
            height=4.5,
            text=TextSizes(
                base=10.0,
                target="slide",
                title=16.0,
                x_label=11.0,
                y_label=12.0,
                x_ticks=9.0,
                y_ticks=8.5,
                groups=7.5,
                legend=9.5,
                legend_title=10.5,
                differences=13.0,
                ratios={"title": 1.6},
                floors={"legend": 9.0},
                ceilings={"x_ticks": 11.0},
            ),
            log_x=True,
            log_y=True,
            title="Step length",
            x_label="Session",
            y_label="m",
            hide_legend_ticks=True,
            tick_rotation=45,
            tick_every=2,
            y_titles="first_column",
            not_plotted_note=True,
            legend="upper_left",
            legend_panel={"session": "pre"},
        ),
        aliases={"session": Alias(name="Visit", levels={"01": "One"})},
        colors={"session": {"01": "#ff0000"}},
        panel_overrides=[
            PanelOverride(
                match={"trial": "01"},
                y_minimum=-1.0,
                y_maximum=3.0,
                y_label="Trial 1 (m)",
                y_label_hidden=True,
            )
        ],
        difference_bars=[
            DifferenceBar(
                match={"trial": "01"},
                a={"session": "pre"},
                b={"session": "post"},
                label="**",
                origin="test",
            )
        ],
        stat_marks=StatMarks(
            brackets=True, pairs="all", label="p", hidden=("a1:x-y",), omnibus=True, caption=True
        ),
        derived=Derived(
            bars=(DifferenceBar(match={}, a={"session": "pre"}, b={"session": "post"}, label="*", origin="test"),),
            panel_notes=(PanelNote(match={"trial": "01"}, text="F", origin="test"),),
            caption="cap",
        ),
        filters=[
            Filter(
                column="subject",
                include=["01", "02"],
                exclude=["03"],
                minimum=0.5,
                maximum=1.5,
            )
        ],
        location_filter=LocationFilter(
            keys=["subject", "session"],
            include=[[["subject", "01"]], [["subject", "02"], ["session", "pre"]]],
            exclude_levels={"session": ["post"]},
        ),
        factor_variables=[
            FactorVariable("Demographics", "Sex", {"CodeIsLatest": True}, name="sex")
        ],
        derived_keys={
            "Joint": DerivedKey(None, {"StepLength": "HIP", "StepWidth": "KNEE"}),
            "Phase": DerivedKey("session", {"pre": "base", "post": "after"}),
        },
        figure_level="subject",
        mark_level="trial",
        key_order=["session", "subject", "trial"],
        # The keys that are a figure each: the level and the order above are
        # what this set lowers to (``partition.figure_nesting``).
        figure_by=["session", "subject"],
        key_matches=[("Side", "session")],
        # The project's derived keys this plot uses (the rest are "Not used").
        uses=["Cohort"],
        # A key of the data set aside (the board's "Not used" row).
        set_aside=["trial"],
    )


def full_custom_spec() -> PlotSpec:
    """:func:`full_spec` whose first layer is drawn by a ``plot_`` function:
    covers ``Layer.custom``. Its slots are the function's data parameters.

    ``full_spec`` cannot carry it: a built-in kind with a function is refused
    (``roles.custom_kind_problem``), so the CUSTOM pairing gets its own
    fixture, every field non-default.
    """
    from dataclasses import replace

    spec = full_spec()
    custom_layer = replace(spec.layers[0], kind=PlotKind.CUSTOM, slots={"speed": Slot("StepLength"), "mass": Slot("Mass")}, custom=CustomPlot(
            function="plot_speed_vs_mass",
            as_table=["speed"],
            node="fn__plot_speed_vs_mass__a1b2c3::main",
            options={"marker_size": 12.0, "style": "lines", "show_mean": False},
        ))
    return replace(spec, layers=[custom_layer, *spec.layers[1:]])


def _defaults_left(obj, path: str = "") -> list[str]:
    """Paths of fields in *obj* (recursively) still at their default."""
    left = []
    for f in fields(obj):
        value = getattr(obj, f.name)
        sub = f"{path}.{f.name}" if path else f.name
        if f.default is not MISSING:
            if value == f.default:
                left.append(sub)
        elif f.default_factory is not MISSING:
            if value == f.default_factory():
                left.append(sub)
        if is_dataclass(value):
            left.extend(_defaults_left(value, sub))
        elif isinstance(value, list) and value and is_dataclass(value[0]):
            left.extend(_defaults_left(value[0], f"{sub}[0]"))
    return left


def _through_json(spec: PlotSpec) -> dict:
    return json.loads(spec.to_json())


def _paths(notes, kind=None) -> list[str]:
    return [n.path for n in notes if kind is None or n.kind is kind]


# ---------------------------------------------------------------------------
# Coverage
# ---------------------------------------------------------------------------


def test_fixture_sets_every_field_to_a_non_default_value():
    # A new PlotSpec field fails HERE first: give it a non-default value in
    # full_spec(), and the round trip below then proves to_dict/restore carry it.
    # `custom` is None on every built-in kind, so full_custom_spec() covers it.
    # `visible` stays True here: a hidden lead layer is no layer at all to the
    # presets and restore tests that share this fixture. Its round trip is
    # test_layer_visibility.py's.
    assert _defaults_left(full_spec()) == ["layers[0].custom", "layers[0].visible"]
    assert _defaults_left(full_custom_spec()) == ["layers[0].visible"]


@pytest.mark.parametrize("make", [full_spec, full_custom_spec])
def test_every_field_round_trips_with_no_notes(make):
    spec = make()
    restored = restore_spec(_through_json(spec))
    assert restored.notes == []
    assert restored.spec == spec


@pytest.mark.parametrize("make", [full_spec, full_custom_spec])
def test_restore_agrees_with_strict_from_dict_on_a_current_spec(make):
    raw = _through_json(make())
    assert restore_spec(raw).spec == PlotSpec.from_dict(raw)


# ---------------------------------------------------------------------------
# Drift
# ---------------------------------------------------------------------------


def test_unknown_top_level_setting_is_ignored_with_a_note():
    raw = _through_json(full_spec())
    raw["smoothing"] = 3
    restored = restore_spec(raw)
    assert _paths(restored.notes, NoteKind.UNKNOWN_SETTING) == ["smoothing"]
    assert restored.spec == full_spec()


def test_unknown_style_key_keeps_the_rest_of_style():
    raw = _through_json(full_spec())
    raw["style"]["widht"] = 3
    with pytest.raises(TypeError):
        PlotSpec.from_dict(raw)  # the strict reader: one bad key loses the lot
    restored = restore_spec(raw)
    assert _paths(restored.notes) == ["style.widht"]
    assert restored.spec.style == full_spec().style


def test_pre_text_sizes_font_keys_revert_with_a_note_each():
    """`font_size` / `tick_font_size` became `style.text` (2026-09-24), a clean
    break: a plot saved before then opens with default sizes, is told which
    keys were dropped, and keeps every other style setting."""
    raw = _through_json(full_spec())
    del raw["style"]["text"]
    raw["style"]["font_size"] = 18.0
    raw["style"]["tick_font_size"] = 9.0
    restored = restore_spec(raw)
    assert sorted(_paths(restored.notes, NoteKind.UNKNOWN_SETTING)) == [
        "style.font_size",
        "style.tick_font_size",
    ]
    assert restored.spec.style.text == TextSizes()
    assert restored.spec.style.width == full_spec().style.width


def test_a_bad_text_size_defaults_only_that_size():
    raw = _through_json(full_spec())
    raw["style"]["text"]["legend"] = "huge"
    restored = restore_spec(raw)
    assert _paths(restored.notes) == ["style.text.legend"]
    assert restored.spec.style.text.legend is None
    assert restored.spec.style.text.title == full_spec().style.text.title


def test_a_setting_moved_out_of_a_block_is_reported_by_its_old_path():
    raw = _through_json(full_spec())
    raw["facet"]["share_y"] = False  # moved to y_axis on 2026-09-11
    restored = restore_spec(raw)
    assert _paths(restored.notes, NoteKind.UNKNOWN_SETTING) == ["facet.share_y"]
    assert restored.spec.facet == full_spec().facet


def test_invalid_enum_value_falls_back_to_the_default():
    raw = _through_json(full_spec())
    raw["layers"][0]["aggregate"]["error"] = "pie"
    restored = restore_spec(raw)
    assert _paths(restored.notes, NoteKind.INVALID_VALUE) == ["layers[0].aggregate.error"]
    assert restored.spec.layers[0].aggregate.error is Aggregation().error
    assert "'pie'" in restored.notes[0].message


def test_nested_invalid_value_defaults_only_that_value():
    raw = _through_json(full_spec())
    raw["facet"]["rows"][0]["op"] = "fuzzy"
    restored = restore_spec(raw)
    assert _paths(restored.notes) == ["facet.rows[0].op"]
    row = restored.spec.facet.rows[0]
    assert row.op is MatchOp.CONTAINS
    assert (row.value, row.label) == ("R", "Right")


def test_wrong_scalar_types():
    raw = _through_json(full_spec())
    raw["style"]["width"] = "wide"
    raw["style"]["tick_rotation"] = 45.0  # integral float: not a problem
    raw["layers"][0]["sample_in_legend"] = "no"
    restored = restore_spec(raw)
    assert sorted(_paths(restored.notes, NoteKind.INVALID_VALUE)) == [
        "layers[0].sample_in_legend",
        "style.width",
    ]
    assert restored.spec.style.width == 8.0
    assert restored.spec.style.tick_rotation == 45
    assert restored.spec.layers[0].sample_in_legend is True


def test_old_role_vocabulary_is_salvaged_not_refused():
    raw = _through_json(full_spec())
    raw["roles"] = {"subject": "x", "trial": "collapse"}
    raw["x_layers"] = ["session"]
    raw["collapse_statistic"] = "mean"
    with pytest.raises(LegacySpecError):
        PlotSpec.from_dict(raw)
    restored = restore_spec(raw)
    assert restored.spec.roles == {"trial": Role.COLLAPSE}
    assert _paths(restored.notes, NoteKind.DROPPED_ENTRY) == ["roles.subject"]
    assert sorted(_paths(restored.notes, NoteKind.UNKNOWN_SETTING)) == [
        "collapse_statistic",
        "x_layers",
    ]


def test_list_entries_are_salvaged_one_by_one():
    raw = _through_json(full_spec())
    raw["filters"] = [
        {"column": "subject", "include": ["01"], "regex": "^0"},  # unknown key
        {"include": ["02"]},  # no column: cannot be a filter
    ]
    raw["factor_variables"] = ["Demographics", {"variable": "Condition"}]
    restored = restore_spec(raw)
    assert restored.spec.filters == [Filter(column="subject", include=["01"])]
    assert restored.spec.factor_variables == [FactorVariable("Condition")]
    assert sorted(_paths(restored.notes)) == [
        "factor_variables[0]",
        "filters[0].regex",
        "filters[1]",
    ]


def test_a_dropped_entry_reports_once_not_per_field():
    raw = _through_json(full_spec())
    raw["factor_variables"] = [{"bogus": 1, "column": 5}]
    restored = restore_spec(raw)
    assert restored.spec.factor_variables == []
    assert _paths(restored.notes) == ["factor_variables[0]"]


def test_missing_layers_open_empty_or_on_the_fallback():
    """An empty plot is a plot (`PlotSpec.empty`); the saved-plot store,
    which knows the variable a plot was saved under, supplies a fallback."""
    raw = _through_json(full_spec())
    del raw["layers"]
    assert restore_spec(raw).spec.is_empty
    restored = restore_spec(raw, fallback_measure="StepLength")
    assert [s.variable for s in restored.spec.layers[0].slots.values()] == ["StepLength"]
    assert _paths(restored.notes, NoteKind.MEASURE_REPLACED) == ["layers"]


def test_a_pre_layers_spec_is_refused_not_translated():
    """2026-12-09: re-created (`OLD_SHAPE_ADVICE`), the one rule
    `PlotSpec.from_dict` also reads."""
    raw = _through_json(full_spec())
    raw["measures"] = ["StepLength"]
    with pytest.raises(LegacySpecError):
        restore_spec(raw)


def test_non_table_spec_opens_on_defaults_with_a_fallback():
    with pytest.raises(RestoreError):
        restore_spec(["not", "a", "spec"])
    restored = restore_spec(["not", "a", "spec"], fallback_measure="StepLength")
    assert restored.spec == PlotSpec.of("StepLength")
    assert restored.notes


@pytest.mark.parametrize(
    "garbage", [None, 42, "text", [1, 2], {"?": 1}, True, 1.5]
)
def test_no_field_can_make_restore_raise(garbage):
    base = _through_json(full_spec())
    for name in base:
        if name == "measures":
            continue
        raw = dict(base, **{name: garbage})
        restored = restore_spec(raw)
        # Whatever came back, the strict reader accepts it: restore never
        # produces a spec the rest of the package would refuse to read.
        assert PlotSpec.from_dict(restored.spec.to_dict()) == restored.spec


# ---------------------------------------------------------------------------
# Re-save clears the notes
# ---------------------------------------------------------------------------


def test_one_resave_writes_only_the_current_shape():
    raw = _through_json(full_spec())
    raw["facet"]["share_y"] = True
    raw["x_layers"] = ["session"]
    raw["style"]["widht"] = 3
    raw["layers"][0]["kind"] = "pie"
    first = restore_spec(raw)
    assert first.notes

    resaved = _through_json(first.spec)
    second = restore_spec(resaved)
    assert second.notes == []
    assert second.spec == first.spec
    spec_fields = {f.name for f in fields(PlotSpec)}
    assert set(resaved) <= spec_fields
    assert "share_y" not in resaved["facet"]
    assert "widht" not in resaved["style"]


# ---------------------------------------------------------------------------
# Reconcile against today's data
# ---------------------------------------------------------------------------


def _scalar_spec(**changes) -> PlotSpec:
    base = dict(
        measures=["StepLength"],
        roles={"session": Role.GROUP, "subject": Role.COLLAPSE, "trial": Role.COLLAPSE},
        groups=["session"],
        kind=PlotKind.BOX,
    )
    base.update(changes)
    return one_layer(**base)


def test_reconcile_clean_spec_has_no_notes(scalar_table):
    spec = _scalar_spec(show_sample=["trial"], sample_color="subject")
    result = reconcile(spec, scalar_table)
    assert result.notes == []
    assert result.spec == spec


def test_reconcile_reports_a_missing_factors_role_but_keeps_it(scalar_table):
    spec = _scalar_spec(roles={"session": Role.GROUP, "limb": Role.FACET})
    result = reconcile(spec, scalar_table)
    assert _paths(result.notes, NoteKind.NOT_IN_DATA) == ["roles.limb"]
    # strip_answered_roles owns dropping it at resolve; if `limb` comes back,
    # so does its role.
    assert result.spec.roles == spec.roles


def test_reconcile_drops_shown_sample_keys_and_colour_the_data_lacks(scalar_table):
    spec = _scalar_spec(show_sample=["trial", "cycle"], sample_color="cycle")
    result = reconcile(spec, scalar_table)
    assert result.spec.layers[0].show_sample == ["trial"]
    assert result.spec.layers[0].sample_color is None
    assert sorted(_paths(result.notes)) == [
        "layers[StepLength].sample_color",
        "layers[StepLength].show_sample",
    ]


def test_reconcile_reports_a_layer_it_cannot_draw(scalar_table):
    from scistackplot import DataFrameSource

    spec = PlotSpec(
        layers=[
            Layer("StepLength", PlotKind.BOX, {"value": Slot("StepLength")}),
            Layer("Cadence", PlotKind.BOX, {"value": Slot("Cadence")}),
        ]
    )
    stacked = DataFrameSource(scalar_table).layer_table(spec)
    result = reconcile(spec, stacked)
    assert _paths(result.notes, NoteKind.NOT_IN_DATA) == ["layers[Cadence]"]
    # Kept: it draws again when the variable returns.
    assert [layer.name for layer in result.spec.layers] == ["StepLength", "Cadence"]


def test_reconcile_counts_derived_factors_as_present(scalar_table):
    """A derived key is a factor of the stacked table the plot is opened
    with (``reduce.derived_keys``), so a role on it is not "gone"."""
    from scistackplot.reduce.derived_keys import apply_derived_keys

    keys = {"Phase": DerivedKey("session", {"pre": "a", "post": "b"})}
    spec = _scalar_spec(roles={"Phase": Role.FACET, "subject": Role.COLLAPSE}, derived_keys=keys)
    table, _ = apply_derived_keys(scalar_table, keys, "StepLength")
    assert reconcile(spec, table).notes == []


def test_unknown_role_names_is_what_drop_unknown_roles_drops(scalar_table):
    spec = _scalar_spec(roles={"session": Role.GROUP, "limb": Role.FACET})
    stale = unknown_role_names(spec, scalar_table)
    dropped = drop_unknown_roles(spec, scalar_table)
    assert set(spec.roles) - set(dropped.roles) == set(stale) == {"limb"}


def test_an_unknown_ratio_element_defaults_the_text_block_with_a_note():
    """A ratio for an element this build does not know (a hand edit, or a
    future element): the text block is refused by TextSizes, so it is noted
    and the default used rather than a half-read table."""
    raw = _through_json(full_spec())
    raw["style"]["text"]["ratios"] = {"subtitle": 1.3}
    restored = restore_spec(raw)
    assert _paths(restored.notes) == ["style.text"]
    assert restored.spec.style.text == TextSizes()
