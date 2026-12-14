"""What a key is CALLED: one owner (``FactorInfo.label`` / ``LongTable.display_of``).

The user's report (2026-12-13): Colour by ``SegmentedEMG.side`` was shown as
``side`` in the layer's chips, the sentence under them, the caption and the
legend. A joined column's NAME is the bare column on purpose (roles, the key
order, filters and exported code hold it), so the qualified text is a display
name, given once where the column is joined
(``sources.base.with_grouping_labels``) and read everywhere else.

The table is the gait one of ``test_key_matches.py``: ``EMG`` has a column
per sided muscle, and ``side`` (a column of another variable, ``Gait``) says
which leg each cycle is.
"""

from __future__ import annotations

import logging

import pandas as pd

import scistackplot as sp
from scistackplot import DataFrameSource, DerivedKey, Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model.levels import group_by_report
from scistackplot.model.role_labels import role_caption
from scistackplot.model.spec import FactorVariable, Role
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.reduction import MatchKeys
from scistackplot.sources.base import with_grouping_labels

COLUMNS = ["LHAM", "RHAM", "LRF", "RRF"]
N = 4
SIDE = FactorVariable("Gait", "side")


def _emg() -> LongTable:
    rows = [
        {
            "subject": "01", "trial": t, "cycle": c, "side": "L" if int(c) % 2 else "R",
            "ColName": column, "EMG": [float(int(c))] * N,
        }
        for t in ("1", "2") for c in ("1", "2", "3", "4") for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["subject", "trial", "side", "cycle", "ColName"], measures=["EMG"],
        name="EMG", schema_levels=["subject", "trial", "side", "cycle"], field_factors=["ColName"],
    )


def table_for(variable, groupings):
    """What ``BaseSource.get_table`` hands a layer: the table, its joined
    columns named."""
    return with_grouping_labels(_emg(), groupings)


DERIVED_KEYS = {
    "Muscle": DerivedKey(None, {c: c[1:] for c in COLUMNS}),
    "MuscleSide": DerivedKey(None, {c: c[0] for c in COLUMNS}),
}


def _spec(**fields) -> PlotSpec:
    fields.setdefault("group_by", ["Muscle", "side"])
    group_by = fields.pop("group_by")
    return PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=group_by, colour_by="side")],
        derived_keys=DERIVED_KEYS,
        factor_variables=[SIDE],
        figure_level=fields.pop("figure_level", "Muscle"),
        key_order=fields.pop("key_order", ["Muscle", "side", "subject", "trial", "cycle"]),
        **fields,
    )


# --- the owner ---------------------------------------------------------------------


def test_a_joined_column_is_called_by_its_qualified_name(caplog):
    with caplog.at_level(logging.DEBUG):
        table = with_grouping_labels(_emg(), [SIDE])
    assert table.factor("side").name == "side", "identity is the bare column"
    assert table.factor("side").label == "Gait.side"
    assert table.display_of("side") == "Gait.side"
    assert table.key_labels == {"side": "Gait.side"}
    assert "[key_names] EMG: {'side': 'Gait.side'}" in caplog.text


def test_every_other_key_is_called_by_its_name():
    table = with_grouping_labels(_emg(), [SIDE])
    assert [table.display_of(k) for k in ("subject", "trial", "cycle", "ColName")] == [
        "subject", "trial", "cycle", "ColName"
    ]
    assert table.display_of("not a key") == "not a key"


def test_a_whole_variable_grouping_needs_no_label():
    """``FactorVariable("Condition")``: the factor is already the variable."""
    frame = _emg().frame.rename(columns={"side": "Condition"})
    table = LongTable.from_frame(
        frame, factors=["subject", "trial", "Condition", "cycle", "ColName"], measures=["EMG"], name="EMG",
    )
    same = with_grouping_labels(table, [FactorVariable("Condition")])
    assert same is table and same.key_labels == {}


def test_a_table_without_the_column_and_no_groupings_are_left_alone():
    table = _emg()
    assert with_grouping_labels(table, None) is table
    assert with_grouping_labels(table, [FactorVariable("Demographics", "Sex")]) is table


def test_a_label_a_source_already_gave_is_kept():
    from dataclasses import replace

    table = _emg()
    table = replace(table, factors=[replace(f, label="Leg") if f.name == "side" else f for f in table.factors])
    assert with_grouping_labels(table, [SIDE]).display_of("side") == "Leg"


def test_the_table_is_not_mutated():
    table = _emg()
    with_grouping_labels(table, [SIDE])
    assert table.factor("side").label is None


def test_every_source_names_its_joined_columns_in_get_table():
    """``BaseSource.get_table`` is where the name is given, so a source that
    builds its table any way at all gets it."""
    source = DataFrameSource(_emg())
    table = source.get_table(["EMG"], factor_variables=[SIDE])
    assert table.display_of("side") == "Gait.side"
    assert source.get_table(["EMG"]).display_of("side") == "side", "not joined: not named"


# --- the layer table keeps it ------------------------------------------------------


def test_the_layer_table_keeps_the_name_beside_derived_keys():
    table = build_layer_table(_spec(), table_for)
    assert table.display_of("side") == "Gait.side"
    assert table.display_of("Muscle") == "Muscle"
    assert table.key_labels == {"side": "Gait.side"}


# --- what a person reads ------------------------------------------------------------


def test_the_sentence_under_one_line_per_names_the_column_in_full():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    (layer,) = sp.capabilities(spec, table)["layers"]
    report = layer["group_by"]
    assert "Gait.side" in report["marks_text"], report["marks_text"]
    assert " side" not in report["marks_text"].replace("Gait.side", ""), report["marks_text"]
    # Identity is untouched: the rail writes these names back.
    assert "side" in [offer["key"] for offer in report["offers"]]
    assert "Gait.side" not in [offer["key"] for offer in report["offers"]]


def test_the_sentence_names_an_averaged_and_an_unpainted_column_in_full():
    """Coloured by side, grouped by Muscle only: side is averaged, and the
    sentence that says so calls it Gait.side both times."""
    spec = _spec(group_by=["Muscle"])
    table = build_layer_table(spec, table_for)
    (layer,) = sp.capabilities(spec, table)["layers"]
    report = layer["group_by"]
    assert report["unpainted"] == "side", "the raw name: the rail ticks it"
    assert "Colour by Gait.side paints nothing" in report["marks_text"]
    assert "Tick Gait.side to colour by it." in report["marks_text"]
    assert "the mean over" in report["marks_text"] and "Gait.side" in report["marks_text"].split("the mean over")[1]


def test_group_by_report_reads_raw_names_without_a_display():
    """The default (no table to ask) is the name itself."""
    layer = Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["trial"])
    depths = {"subject": 1, "trial": 2, "side": 3, "cycle": 4}
    report = group_by_report(layer, list(depths), depths, "subject", "trial", lead=True)
    assert report["marks_text"] == "One line per trial: the mean over side, cycle."
    shown = group_by_report(
        layer, list(depths), depths, "subject", "trial", lead=True,
        display=lambda key: {"side": "Gait.side"}.get(key, key),
    )
    assert shown["marks_text"] == "One line per trial: the mean over Gait.side, cycle."
    assert shown["averages"] == ["side", "cycle"]


def test_the_rail_is_told_each_keys_name_once():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    report = sp.capabilities(spec, table)
    assert report["key_labels"] == {"side": "Gait.side"}
    side = next(f for f in report["factors"] if f["name"] == "side")
    assert side["display"] == "Gait.side"


def test_a_plot_with_no_joined_column_tells_the_rail_nothing():
    spec = PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")})], figure_level="subject",
    )
    table = build_layer_table(spec, lambda variable, groupings: _emg())
    assert sp.capabilities(spec, table)["key_labels"] == {}
    assert sp.capabilities(PlotSpec.empty(), None)["key_labels"] == {}


def test_the_caption_names_the_column_in_full():
    spec = _spec(key_matches=[("MuscleSide", "side")])
    table = build_layer_table(spec, table_for)
    figure = sp.resolve(spec, table)[0]
    caption = {entry["key"]: entry["value"] for entry in figure.caption}
    assert caption["Colour"] == "Gait.side"
    assert caption["Only where"] == "MuscleSide = Gait.side"
    assert figure.color_factor == "side", "identity"


def test_role_caption_calls_each_key_what_display_says():
    roles = {"subject": Role.ITERATE, "side": Role.FACET, "trial": Role.COLLAPSE}
    display = lambda key: {"side": "Gait.side"}.get(key, key)  # noqa: E731
    caption = role_caption(roles, figure_level="subject", color="side", shade="side", display=display)
    assert caption == [
        {"key": "Separate figures", "value": "subject"},
        {"key": "Colour", "value": "Gait.side"},
        {"key": "Shade", "value": "Gait.side"},
        {"key": "Separate panels", "value": "Gait.side"},
        {"key": "Average over", "value": "trial"},
    ]
    raw = role_caption(roles, figure_level="subject", color="side")
    assert {"key": "Colour", "value": "side"} in raw, "no display: the names themselves"


def test_a_comparison_reads_with_display_names_and_logs_with_raw_ones():
    pair = MatchKeys("MuscleSide", "side", equal=False)
    assert pair.text == "MuscleSide ≠ side"
    assert pair.text_as(lambda key: {"side": "Gait.side"}.get(key, key)) == "MuscleSide ≠ Gait.side"


def test_the_legend_title_names_the_column_in_full():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    figure = sp.resolve(spec, table)[0]
    assert figure.labels.color == "Gait.side"


def test_an_alias_for_the_key_still_wins_on_the_figure():
    spec = _spec(aliases={"Gait.side": sp.model.spec.Alias(name="Leg")})
    table = build_layer_table(spec, table_for)
    assert sp.resolve(spec, table)[0].labels.color == "Leg"


def test_the_mark_plan_names_the_column_in_full():
    spec = _spec()
    table = build_layer_table(spec, table_for)
    (mark,) = sp.capabilities(spec, table)["marks"]
    assert "coloured by Gait.side" in mark["text"], mark["text"]
    assert mark["color"] == "side"


def test_the_figure_title_names_the_column_in_full():
    """Seen in the browser (2026-12-13): one figure per cycle read
    ``subject=1, side=L, cycle=1`` while every other place said Gait.side."""
    spec = _spec(figure_level="side", key_order=["side", "Muscle", "subject", "trial", "cycle"])
    table = build_layer_table(spec, table_for)
    figures = sp.resolve(spec, table)
    titles = [figure.text.figure_title(figure.figure_key, table) for figure in figures]
    assert titles and all("Gait.side=" in title for title in titles), titles
    assert not any(title.startswith("side=") or ", side=" in title for title in titles), titles


def test_an_alias_for_the_key_still_wins_in_the_figure_title():
    spec = _spec(figure_level="side", key_order=["side", "Muscle", "subject", "trial", "cycle"], aliases={"Gait.side": sp.model.spec.Alias(name="Leg")})
    table = build_layer_table(spec, table_for)
    figure = sp.resolve(spec, table)[0]
    assert "Leg=" in figure.text.figure_title(figure.figure_key, table)
