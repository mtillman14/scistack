"""The key board (``scistackplot.model.board``; plan
``.claude/plan-plot-studio-key-board.md``, stage 2): each key's row, what a
move writes, and what a move would draw.

The table is ``gait_helpers`` (scistack-debug.log, 2026-12-14): 44 records
(5 trials of 10, 9, 9, 8, 8 cycles), six columns each, ``joint`` and
``joint_side`` read from the column names. Every number here is by hand.
"""

from __future__ import annotations

import pytest

import scistackplot as sp
from scistackplot import Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.model import board
from scistackplot.reduce.layers import build_layer_table

import gait_helpers as gait

import pandas as pd


def _board(spec: PlotSpec, table_for=gait.table_for) -> dict:
    return sp.capabilities(spec, build_layer_table(spec, table_for))["board"]


def _move(spec: PlotSpec, key: str, row: str, layer: str = gait.VARIABLE, table_for=gait.table_for):
    """``(the move's entry, the spec after it)``."""
    (move,) = [
        m for m in _board(spec, table_for)["moves"]
        if (m["layer"], m["key"], m["row"]) == (layer, key, row)
    ]
    assert move["available"], move["reason"]
    return move, board.apply_patch(spec, move["patch"])


def _drawn(spec: PlotSpec, layer: str = gait.VARIABLE, table_for=gait.table_for) -> dict:
    """What the figures of ``spec`` actually hold: figures, the most panels,
    and the most lines in a panel, counted on the resolved figures."""
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    return {
        "figures": len(figures),
        "panels": max(len(f.panels) for f in figures),
        "marks": max(gait.lines_in(p) for f in figures for p in f.panels),
    }


#: The placement the session was in at 14:55:44: one figure per cycle (the
#: default for a 1-D variable), the two column-name keys a line each.
START = gait.spec(figure_level="cycle")


def test_the_board_reads_the_placement_the_figure_is_drawn_with():
    report = _board(START)
    assert report["available"]
    layer = report["layers"][gait.VARIABLE]
    assert layer["rows"] == {
        "figure": ["subject", "session", "task", "trial", "cycle"],
        "panel": [],
        "mark": ["joint", "joint_side"],
        "average": [],
    }
    # 44 records, each a figure of 3 joints x 2 sides; nothing averaged.
    assert layer["counts"] == {
        "figures": 44, "panels": 1, "marks": 6, "records_min": 1, "records_max": 1, "too_many": False,
    }
    assert layer["mark"] == "line"
    assert layer["values"] == {
        "subject": 1, "session": 1, "task": 1, "trial": 5, "cycle": 10, "joint": 3, "joint_side": 2,
    }


def test_each_key_says_where_it_comes_from():
    keys = _board(START)["keys"]
    assert keys["trial"]["kind"] == "schema"
    assert keys["joint"] == {"label": "joint", "kind": "derived", "text": "Derived key, from column names"}
    assert "ColName" not in keys, "joint and joint_side already name the column"


def test_the_sessions_three_moves_reach_the_wanted_figure():
    """joint to the figures, trial and cycle averaged: three moves, where
    the log shows 18 configurations."""
    move, spec = _move(START, "joint", "figure")
    # 44 records x 3 joints; in each, one line per side.
    assert (move["counts"]["figures"], move["counts"]["marks"]) == (132, 2)
    assert move["counts"]["too_many"]
    move, spec = _move(spec, "trial", "average")
    # 10 cycle numbers x 3 joints; a line per side, the mean of the trials
    # that have that cycle (5 for cycle 1, 1 for cycle 10).
    assert (move["counts"]["figures"], move["counts"]["marks"]) == (30, 2)
    assert (move["counts"]["records_min"], move["counts"]["records_max"]) == (1, 5)
    move, spec = _move(spec, "cycle", "average")
    assert move["counts"] == {
        "figures": 3, "panels": 1, "marks": 2, "records_min": 44, "records_max": 44, "too_many": False,
    }
    assert spec.figure_by == gait.FIGURE_KEYS
    assert _board(spec)["layers"][gait.VARIABLE]["rows"] == {
        "figure": gait.FIGURE_KEYS, "panel": [], "mark": ["joint_side"], "average": ["trial", "cycle"],
    }
    assert _drawn(spec) == {"figures": 3, "panels": 1, "marks": 2}


def _wanted() -> PlotSpec:
    spec = _move(START, "joint", "figure")[1]
    spec = _move(spec, "trial", "average")[1]
    return _move(spec, "cycle", "average")[1]


def _every_move(spec: PlotSpec):
    return [(m["key"], m["row"]) for m in _board(spec)["moves"] if m["available"]]


@pytest.mark.parametrize("start", ["at_14_55_44", "wanted"])
def test_every_offered_move_draws_what_it_said_it_would(start):
    """PARITY: the count shown before a drop is the figure after it. For
    every key and every other row: the predicted counts equal the board of
    the moved spec, and its figures, panels and lines equal what ``resolve``
    builds."""
    spec = START if start == "at_14_55_44" else _wanted()
    moves = [m for m in _board(spec)["moves"] if m["available"]]
    assert len(moves) >= 15
    for move in moves:
        after = board.apply_patch(spec, move["patch"])
        said = move["counts"]
        layer = _board(after)["layers"][gait.VARIABLE]
        where = f"{move['key']} -> {move['row']}"
        assert layer["counts"] == said, where
        assert move["key"] in layer["rows"][move["row"]], where
        drawn = _drawn(after)
        assert drawn == {k: said[k] for k in ("figures", "panels", "marks")}, where


@pytest.mark.parametrize("key, row", _every_move(START))
def test_a_move_changes_the_row_of_no_other_key(key, row):
    before = _board(START)["layers"][gait.VARIABLE]["rows"]
    after = _board(_move(START, key, row)[1])["layers"][gait.VARIABLE]["rows"]
    where = lambda rows, k: next(r for r, keys in rows.items() if k in keys)  # noqa: E731
    for other in [k for keys in before.values() for k in keys if k != key]:
        assert where(after, other) == where(before, other), f"{key} -> {row} moved {other}"
    assert where(after, key) == row


def test_a_plot_stored_as_levels_reports_the_placement_it_draws():
    """An older plot: one figure per task, a mean per trial. Nothing is
    converted until the first move."""
    spec = gait.spec(gait.layer(level="trial"), figure_level="task")
    layer = _board(spec)["layers"][gait.VARIABLE]
    assert layer["rows"] == {
        "figure": ["subject", "session", "task"], "panel": [], "mark": ["trial"],
        "average": ["cycle", "joint", "joint_side"],
    }
    # 5 trials; trial 1 averages 10 cycles x 6 columns, trial 5 8 x 6.
    assert (layer["counts"]["marks"], layer["counts"]["records_min"], layer["counts"]["records_max"]) == (5, 48, 60)
    assert _drawn(spec)["marks"] == 5


def test_a_panel_key_is_the_whole_figures():
    move, spec = _move(_wanted(), "joint_side", "panel")
    assert move["counts"] == {
        "figures": 3, "panels": 2, "marks": 1, "records_min": 44, "records_max": 44, "too_many": False,
    }
    assert spec.roles == {"joint_side": sp.Role.FACET}
    assert _drawn(spec) == {"figures": 3, "panels": 2, "marks": 1}
    # And back: it returns to the layer's lines, not to the average.
    _, back = _move(spec, "joint_side", "mark")
    assert back.roles == {}
    assert _drawn(back) == {"figures": 3, "panels": 1, "marks": 2}


def test_a_key_that_cannot_vary_inside_a_mark_is_said_to_be_constant():
    """``joint_side = side`` kept: every R line holds R cycles only, so
    averaging over side averages nothing (the log, 15:00:27: Colour by side
    painted nothing and nothing said why side was in the average)."""
    spec = gait.spec(
        gait.layer(group_by=[*gait.FIGURE_KEYS, "joint_side"]),
        figure_by=gait.FIGURE_KEYS,
        key_matches=[("joint_side", "side")],
    )
    layer = _board(spec, gait.table_with_side_for)["layers"][gait.VARIABLE]
    assert layer["rows"]["average"] == ["trial", "cycle", "side"]
    assert layer["constant"] == ["side"]
    # 23 odd (R) cycles and 21 even (L) ones.
    assert (layer["counts"]["records_min"], layer["counts"]["records_max"]) == (21, 23)
    assert layer["values"]["side"] == 2


def test_each_layer_has_its_own_lower_half():
    """Two layers of one variable: a mean per side over every cycle's own
    line. A move in one layer's half leaves the other's alone; a key leaving
    the figures stays a line in the other layer."""
    every = gait.layer("Every cycle", group_by=[*gait.FIGURE_KEYS, "trial", "cycle", "joint_side"])
    mean = gait.layer("Mean", group_by=[*gait.FIGURE_KEYS, "joint_side"])
    spec = gait.spec(every, mean, figure_by=gait.FIGURE_KEYS)
    layers = _board(spec)["layers"]
    assert layers["Every cycle"]["rows"]["mark"] == ["trial", "cycle", "joint_side"]
    assert layers["Mean"]["rows"] == {
        "figure": gait.FIGURE_KEYS, "panel": [], "mark": ["joint_side"], "average": ["trial", "cycle"],
    }
    assert layers["Every cycle"]["counts"]["marks"] == 88 and layers["Mean"]["counts"]["marks"] == 2

    _, after = _move(spec, "joint_side", "average", layer="Mean")
    layers = _board(after)["layers"]
    assert layers["Mean"]["rows"]["mark"] == [] and layers["Mean"]["counts"]["marks"] == 1
    assert layers["Every cycle"]["rows"]["mark"] == ["trial", "cycle", "joint_side"]

    _, after = _move(spec, "joint", "average", layer="Mean")
    layers = _board(after)["layers"]
    assert layers["Mean"]["rows"]["average"] == ["trial", "cycle", "joint"]
    assert "joint" in layers["Every cycle"]["rows"]["mark"], "no layer starts averaging by surprise"
    assert layers["Mean"]["rows"]["figure"] == ["subject", "session", "task"]


def test_unkeyed_columns_are_a_chip_that_cannot_make_figures():
    spec = PlotSpec(layers=[gait.layer()], figure_level="cycle")
    report = _board(spec)
    assert report["keys"]["ColName"]["kind"] == "columns"
    assert report["layers"][gait.VARIABLE]["rows"]["panel"] == ["ColName"]
    refused = {m["row"]: m["reason"] for m in report["moves"] if m["key"] == "ColName" and not m["available"]}
    assert set(refused) == {"figure"}, "averaging them is allowed (test_unkeyed_columns_can_be_averaged...)"
    move, after = _move(spec, "ColName", "mark")
    assert move["counts"]["marks"] == 6
    assert _drawn(after) == {"figures": 44, "panels": 1, "marks": 6}


def test_a_plot_with_no_plot_level_has_no_board():
    table = LongTable.from_frame(
        pd.DataFrame({"subject": ["a", "b"], "v": [1.0, 2.0]}), factors=["subject"], measures=["v"],
        name="v", schema_levels=["subject"],
    )
    spec = PlotSpec(layers=[Layer("v", PlotKind.BAR, {"value": Slot("v")})])
    report = sp.capabilities(spec, table)["board"]
    assert not report["available"] and "before the board" in report["reason"]
    # ... and a way onto it: one figure, every key inside, then moved from there.
    started = board.apply_patch(spec, report["start"])
    assert started.figure_by == [] and started.figure_level == "*"
    after = sp.capabilities(started, table)["board"]
    assert after["available"]
    assert after["layers"]["v"]["rows"]["figure"] == []
    assert after["layers"]["v"]["counts"]["figures"] == len(sp.resolve(started, table)) == 1


def test_counts_of_a_layer_with_no_rows_are_zero():
    assert board.counts(pd.DataFrame({"a": []}), board.Placement(figure=("a",))) == board.Counts()


# --- Which records each mark is made of (the board's "What is in each line?") ---


def _wanted(**fields) -> PlotSpec:
    return gait.spec(
        gait.layer(group_by=[*gait.FIGURE_KEYS, "joint_side"]), figure_by=gait.FIGURE_KEYS, **fields,
    )


def test_each_line_lists_the_records_it_averages():
    spec = _wanted()
    members = sp.mark_members(spec, build_layer_table(spec, gait.table_for), gait.VARIABLE)
    assert members["available"] and members["mark"] == "line"
    assert members["figures"] == 3
    assert members["figure"] == {"subject": "PLT003", "session": "E01", "task": "6MWT", "joint": gait.JOINTS[0]}
    assert members["averaged"] == ["trial", "cycle"]
    assert [m["mark"] for m in members["marks"]] == [{"joint_side": side} for side in gait.SIDES]
    for mark in members["marks"]:
        assert mark["records"] == len(gait.RECORDS) == 44
        assert [tuple(row) for row in mark["rows"]] == gait.RECORDS
        assert not mark["truncated"]
    assert not members["unequal"]


def test_the_figure_listed_is_the_one_named():
    spec = _wanted()
    table = build_layer_table(spec, gait.table_for)
    last = sp.mark_members(spec, table, gait.VARIABLE, figure={"joint": gait.JOINTS[-1]})
    assert last["figure"]["joint"] == gait.JOINTS[-1]
    # A figure that does not exist: the first, never an empty list.
    assert sp.mark_members(spec, table, gait.VARIABLE, figure={"joint": "Elbow"})["figure"]["joint"] == gait.JOINTS[0]


def test_lines_that_average_different_numbers_of_records_are_said_and_logged(monkeypatch):
    """``joint_side = side``: the R line holds the 23 odd cycles, the L line
    the 21 even ones. The list shows it and the log warns."""
    from scistacklog import Log

    warned: list[str] = []
    real = Log.warn
    monkeypatch.setattr(Log, "warn", lambda message, *args, **kw: (warned.append(message % args), real(message, *args, **kw))[1])
    spec = _wanted(key_matches=[("joint_side", "side")])
    members = sp.mark_members(spec, build_layer_table(spec, gait.table_with_side_for), gait.VARIABLE)
    assert {m["mark"]["joint_side"]: m["records"] for m in members["marks"]} == {"R": 23, "L": 21}
    assert members["averaged"] == ["trial", "cycle", "side"]
    right = next(m for m in members["marks"] if m["mark"]["joint_side"] == "R")
    assert {row[2] for row in right["rows"]} == {"R"}
    assert members["unequal"]
    assert any("[members]" in line and "23, 21" in line for line in warned)


def test_a_long_list_is_cut_and_says_so():
    spec = _wanted()
    members = sp.mark_members(spec, build_layer_table(spec, gait.table_for), gait.VARIABLE, limit=5)
    assert all(m["records"] == 44 and len(m["rows"]) == 5 and m["truncated"] for m in members["marks"])


def test_a_layer_without_a_board_has_no_list_and_a_reason():
    spec = _wanted()
    members = sp.mark_members(spec, build_layer_table(spec, gait.table_for), "Nope")
    assert not members["available"] and "Nope" in members["reason"]


# --- "Not used": a project's derived key taken out of use (board.unused) ------------


def test_a_used_project_key_is_offered_a_way_out_that_removes_every_mention():
    from dataclasses import replace

    from scistackplot.model.spec import Filter

    spec = replace(_wanted(), uses=["joint_side"], filters=[Filter("joint_side", include=["L"]), Filter("trial", exclude=["9"])])
    report = _board(spec)
    assert set(report["unuse"]) == {"joint_side"}, "only the keys named in uses"
    after = board.apply_patch(spec, report["unuse"]["joint_side"])
    assert after.uses == []
    assert [flt.column for flt in after.filters] == ["trial"], "its filter goes, the others stay"
    assert all("joint_side" not in (layer.group_by or []) for layer in after.layers)
    assert "joint_side" not in after.key_order and "joint_side" not in after.roles
    assert after.figure_by == gait.FIGURE_KEYS, "the figures are untouched"


def test_a_plot_that_names_no_project_key_has_nothing_to_take_out():
    assert _board(_wanted())["unuse"] == {}


# --- "Not used" for the table's columns (board.set_aside; user, 2026-12-15) -------


def _columns_keyed_by_joint() -> PlotSpec:
    """Only ``joint`` is read from the column names, so LHIP and RHIP are
    told apart by ColName alone: it has a chip (6 columns, 3 joints)."""
    spec = PlotSpec(layers=[gait.layer()], derived_keys={"joint": gait.DERIVED_KEYS["joint"]}, figure_level="cycle")
    if "ColName" not in _board(spec)["layers"][gait.VARIABLE]["rows"]["mark"]:
        spec = _move(spec, "ColName", "mark")[1]
    return spec


def test_the_columns_can_be_set_aside_and_are_then_averaged_and_out_of_the_rows():
    spec = _columns_keyed_by_joint()
    report = _board(spec)
    assert report["layers"][gait.VARIABLE]["rows"]["mark"][-1] == "ColName"
    assert report["set_aside"] == {}
    offer = report["aside"]["ColName"]
    assert offer["available"] and offer["reason"] is None

    after = board.apply_patch(spec, offer["patch"])
    assert after.set_aside == ["ColName"]
    assert all("ColName" not in (layer.group_by or []) for layer in after.layers)
    report = _board(after)
    rows = report["layers"][gait.VARIABLE]["rows"]
    assert all("ColName" not in keys for keys in rows.values()), "its chip is in Not used only"
    assert set(report["set_aside"]) == {"ColName"} and "ColName" not in report["aside"]
    assert report["keys"]["ColName"]["kind"] == "columns", "the Not used row reads its label here"
    # One mark per joint now, holding the two sides' columns. This layer
    # does not summarise, so each record is still drawn (2 lines per joint,
    # no longer told apart); a summarising layer draws their mean.
    counts = report["layers"][gait.VARIABLE]["counts"]
    assert (counts["marks"], counts["records_min"], counts["records_max"]) == (3, 2, 2)
    assert _drawn(after)["marks"] == 6


def test_set_aside_columns_come_back_averaged_or_straight_to_a_row():
    spec = _columns_keyed_by_joint()
    spec = board.apply_patch(spec, _board(spec)["aside"]["ColName"]["patch"])
    report = _board(spec)
    # A click on its chip: back in Averaged together, the figure unchanged.
    back = board.apply_patch(spec, report["set_aside"]["ColName"])
    assert back.set_aside == []
    assert "ColName" in _board(back)["layers"][gait.VARIABLE]["rows"]["average"]
    assert _drawn(back) == _drawn(spec)
    # Or dragged to a row: it is used again, there.
    _, moved = _move(spec, "ColName", "mark")
    assert moved.set_aside == []
    after = _board(moved)
    assert "ColName" in after["layers"][gait.VARIABLE]["rows"]["mark"] and after["set_aside"] == {}


def test_only_the_columns_are_offered_not_used_never_a_schema_key():
    """A key of the records' address is always in a row (user, 2026-12-15);
    a project's derived key in use has its own way out (``unuse``)."""
    from dataclasses import replace

    assert set(_board(_columns_keyed_by_joint())["aside"]) == {"ColName"}
    report = _board(replace(_wanted(), uses=["joint_side"]))
    assert report["aside"] == {} and set(report["unuse"]) == {"joint_side"}


def test_unkeyed_columns_can_be_set_aside_and_are_averaged_into_each_mark():
    """ColName with no key read from the names (ROM_df's "ROM - Left" and
    "ROM - Right", scistack-debug.log 2026-12-15): refused until then
    ("nothing to average them into"), which left "Not used" unusable for
    such a table. Allowed: the stored role averages the columns."""
    spec = PlotSpec(layers=[gait.layer()], figure_level="cycle")
    report = _board(spec)
    offer = report["aside"]["ColName"]
    assert offer["available"] and offer["reason"] is None
    assert offer["patch"]["roles"]["ColName"] == "collapse"

    after = board.apply_patch(spec, offer["patch"])
    assert after.set_aside == ["ColName"]
    report = _board(after)
    rows = report["layers"][gait.VARIABLE]["rows"]
    assert all("ColName" not in keys for keys in rows.values()), "its chip is in Not used only"
    assert set(report["set_aside"]) == {"ColName"}
    assert report["layers"][gait.VARIABLE]["counts"]["panels"] == 1, "no longer a panel per column"


def test_unkeyed_columns_can_be_averaged_and_moved_back_to_a_row():
    spec = PlotSpec(layers=[gait.layer()], figure_level="cycle")
    move, averaged = _move(spec, "ColName", "average")
    assert move["patch"]["roles"]["ColName"] == "collapse"
    assert "ColName" in _board(averaged)["layers"][gait.VARIABLE]["rows"]["average"]
    _, split = _move(averaged, "ColName", "mark")
    assert getattr(split.roles["ColName"], "value", split.roles["ColName"]) == "group"
    assert "ColName" in _board(split)["layers"][gait.VARIABLE]["rows"]["mark"]
    _, panels = _move(averaged, "ColName", "panel")
    assert "ColName" in _board(panels)["layers"][gait.VARIABLE]["rows"]["panel"]


def test_the_members_list_says_when_a_mark_is_a_mean_across_the_columns():
    """Only the user knows whether a mean of the columns is meant (left and
    right of one quantity) or nonsense (different quantities): the list
    says it is one, and names the columns."""
    spec = PlotSpec(layers=[gait.layer()], figure_level="cycle")
    split = sp.mark_members(spec, build_layer_table(spec, gait.table_for), gait.VARIABLE)
    assert split["columns_note"] is None, "a panel per column averages none of them"

    averaged = _move(spec, "ColName", "average")[1]
    members = sp.mark_members(averaged, build_layer_table(averaged, gait.table_for), gait.VARIABLE)
    assert "ColName" in members["averaged"]
    note = members["columns_note"]
    assert "mean across the table's" in note and "ColName is averaged" in note
    assert repr(gait.COLUMNS[0]) in note


def test_columns_set_aside_that_a_layer_still_splits_by_are_shown_where_they_are_drawn(monkeypatch):
    from dataclasses import replace

    from scistacklog import Log

    said: list[str] = []
    real = Log.warn
    monkeypatch.setattr(Log, "warn", lambda message, *args, **kw: (said.append(message % args), real(message, *args, **kw))[1])
    spec = replace(_columns_keyed_by_joint(), set_aside=["ColName"])
    report = _board(spec)
    assert "ColName" in report["layers"][gait.VARIABLE]["rows"]["mark"]
    assert report["set_aside"] == {}
    assert any("set aside but still split by a layer" in line and "ColName" in line for line in said)
