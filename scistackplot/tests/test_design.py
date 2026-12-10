"""design.py: the one owner of "which plot settings are the data design"."""

from __future__ import annotations

from dataclasses import replace

from spec_helpers import one_layer  # noqa: E402
from scistackplot.model.design import (
    layer_design_paths,
    DESIGN_FIELDS,
    SyncClass,
    copy_design,
    design_diff,
    design_fingerprint,
    design_of,
    unclassified_fields,
)
from scistackplot.model.spec import (
    Aggregation,
    ErrorBand,
    Filter,
    PlotKind,
    PlotSpec,
    Role,
    StyleOptions,
)

from test_restore import full_spec


def _spec(**changes) -> PlotSpec:
    base = dict(
        measures=["Ratings"],
        roles={"brand": Role.GROUP, "subject": Role.COLLAPSE},
        groups=["brand"],
        color="brand",
        kind=PlotKind.BAR,
    )
    base.update(changes)
    return one_layer(**base)


def test_every_plot_field_is_classified():
    """A new PlotSpec field must say whether it is design (syncs) or display."""
    missing, stale = unclassified_fields()
    assert missing == [], f"classify these in design.DESIGN_FIELDS: {missing}"
    assert stale == [], f"these DESIGN_FIELDS entries name no field: {stale}"


def test_display_changes_do_not_move_the_fingerprint():
    base = _spec()
    for changed in (
        base.with_settings(kind=PlotKind.BOX),
        base.with_settings(aggregate=Aggregation(error=ErrorBand.CI95)),
        replace(base, style=StyleOptions(title="Popcorn")),
        replace(base, color=None),
    ):
        assert design_fingerprint(changed) == design_fingerprint(base)
        assert design_diff(base, changed) == []


def test_design_changes_move_the_fingerprint_and_are_labelled():
    base = _spec()
    changed = base.with_settings(roles={"brand": Role.GROUP, "session": Role.GROUP, "subject": Role.COLLAPSE}, groups=["brand", "session"], aggregate=Aggregation(pooled=True), filters=[Filter(column="subject", exclude=["S03"])])
    assert design_fingerprint(changed) != design_fingerprint(base)
    diff = {d.path: d for d in design_diff(base, changed)}
    pooled = "layers[Ratings].aggregate.pooled"
    assert set(diff) == {"roles", "groups", pooled, "filters"}
    assert diff["groups"].label == "Grouping order"
    assert diff["groups"].a == "brand"
    assert diff["groups"].b == "session × brand", "read outermost first"
    assert (diff[pooled].label, diff[pooled].b) == ("Pooled", "on")


def test_role_order_is_not_a_difference():
    a = _spec(roles={"brand": Role.GROUP, "subject": Role.COLLAPSE})
    b = _spec(roles={"subject": Role.COLLAPSE, "brand": Role.GROUP})
    assert design_diff(a, b) == []


def test_copy_design_takes_design_and_keeps_display():
    source = _spec(
        roles={"brand": Role.ITERATE, "session": Role.GROUP, "subject": Role.COLLAPSE},
        groups=["session"],
        aggregate=Aggregation(pooled=True),
    )
    target = _spec(kind=PlotKind.BOX, style=StyleOptions(title="kept"))
    result, notes = copy_design(source, target)
    assert design_diff(result, source) == []
    assert result.layers[0].kind is PlotKind.BOX and result.style.title == "kept"
    assert result.layers[0].aggregate.error == target.layers[0].aggregate.error, "display half of a split block stays"
    assert result.color is None, "brand is no longer a grouping layer"
    assert [n.path for n in notes] == ["color"]


def test_copy_design_of_every_field():
    """Every design field of a fully non-default spec arrives."""
    source = full_spec()
    result, _ = copy_design(source, PlotSpec.of("Other"))
    assert design_of(result) == design_of(source)


def test_design_paths_cover_the_documented_sync_list():
    design = {p for p, c in DESIGN_FIELDS.items() if c is SyncClass.DESIGN}
    for path in ("layers", "roles", "groups", "filters",
                 "location_filter", "factor_variables", "level_groups"):
        assert path in design
    for path in ("color", "style", "aliases", "colors"):
        assert path not in design
    layer = set(layer_design_paths())
    assert {"slots", "aggregate.pooled", "cell_statistic", "comparison"} <= layer
    assert not {"kind", "aggregate.error", "colour"} & layer
