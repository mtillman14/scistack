"""Keys that must agree: ``PlotSpec.key_matches`` (``reduction.MatchKeys``).

The user's case (2026-12-12): ``EMG`` is a struct with one field per sided
muscle (LHAM, RHAM, LRF, RRF), recorded per gait cycle, and ``side`` says
which leg each cycle is. Wanted: one figure per muscle (HAM, RF) holding an
L line and an R line, where the L line is the L muscle on L cycles and the R
line the R muscle on R cycles. ``derived_keys`` reads ``Muscle`` and
``MuscleSide`` from the field names; ``key_matches=[("MuscleSide", "side")]``
drops the contralateral rows, which no per-column filter can (keeping
MuscleSide in {L, R} and side in {L, R} keeps all four combinations).

A trace is flat at 100*muscle + 10*(field side) + cycle, so every mean below
is worked out by hand.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

import scistackplot as sp
from scistackplot import DerivedKey, Layer, LongTable, PlotKind, PlotSpec, Slot
from scistackplot.export.codegen import generate_plot_function
from scistackplot.export.reduction_code import emit_match_keys, emit_plan
from scistackplot.reduce.layers import build_layer_table
from scistackplot.reduce.reduction import MatchKeys, filter_steps
from scistackplot.reduce.resolve import apply_filters

KEYS = ["subject", "trial", "cycle"]
TRIALS, CYCLES = ["1", "2"], ["1", "2", "3", "4"]
MUSCLES, SIDES = ["HAM", "RF"], ["L", "R"]
COLUMNS = [f"{side}{muscle}" for muscle in MUSCLES for side in SIDES]
N = 5
MUSCLE = {column: column[1:] for column in COLUMNS}
MUSCLE_SIDE = {column: column[0] for column in COLUMNS}


def _cycle_side(cycle: str) -> str:
    """Odd cycles are left-leg cycles, even ones right."""
    return "L" if int(cycle) % 2 else "R"


def _height(column: str, cycle: str) -> float:
    return 100 * MUSCLES.index(MUSCLE[column]) + 10 * SIDES.index(MUSCLE_SIDE[column]) + int(cycle)


def _emg() -> LongTable:
    """As the source hands it over with ``side`` joined: every field of every
    cycle, both the leg's own muscles and the other leg's."""
    rows = [
        {
            "subject": "01", "trial": t, "cycle": c, "side": _cycle_side(c),
            "ColName": column, "EMG": [_height(column, c)] * N,
        }
        for t in TRIALS for c in CYCLES for column in COLUMNS
    ]
    return LongTable.from_frame(
        pd.DataFrame(rows), factors=["subject", "trial", "side", "cycle", "ColName"], measures=["EMG"],
        name="EMG",
        # A joined label sits just above the key it is recorded at
        # (``reduce.layers``): side is a key between trial and cycle.
        schema_levels=["subject", "trial", "side", "cycle"], field_factors=["ColName"],
    )


def table_for(variable, groupings):
    return _emg()


DERIVED_KEYS = {"Muscle": DerivedKey(None, MUSCLE), "MuscleSide": DerivedKey(None, MUSCLE_SIDE)}


def _spec(**fields) -> PlotSpec:
    fields.setdefault("key_matches", [("MuscleSide", "side")])
    return PlotSpec(
        layers=[Layer("EMG", PlotKind.LINE, {"value": Slot("EMG")}, group_by=["Muscle", "side"], colour_by="side")],
        derived_keys=DERIVED_KEYS,
        figure_level="Muscle",
        key_order=["Muscle", "side", "subject", "trial", "cycle"],
        **fields,
    )


def _lines(figure) -> dict[str, float]:
    """Each coloured line's height at x = 0."""
    (panel,) = figure.panels
    first = panel.frame[panel.frame["__x"] == 0]
    return {str(colour): round(float(y), 6) for colour, y in zip(first["__color"], first["__y"])}


# --- the owner ---------------------------------------------------------------------


def test_a_row_is_kept_where_the_two_keys_agree():
    frame = pd.DataFrame({"MuscleSide": ["L", "L", "R", "R"], "side": ["L", "R", "L", "R"]})
    assert MatchKeys("MuscleSide", "side").mask(frame).tolist() == [True, False, False, True]


def test_a_row_missing_either_key_is_kept():
    """Another layer's rows have no MuscleSide: nothing to disagree with."""
    frame = pd.DataFrame({"MuscleSide": ["L", None, "R", np.nan], "side": ["R", "L", None, None]})
    assert MatchKeys("MuscleSide", "side").mask(frame).tolist() == [False, True, True, True]


def test_the_keys_are_compared_as_text():
    frame = pd.DataFrame({"a": [1, 2], "b": ["1", "3"]})
    assert MatchKeys("a", "b").mask(frame).tolist() == [True, False]


def test_a_pair_naming_a_missing_column_constrains_nothing(caplog):
    frame = pd.DataFrame({"side": ["L", "R"], "y": [1.0, 2.0]})
    pair = MatchKeys("MuscleSide", "side")
    assert not pair.applies(frame.columns) and pair.mask(frame).all()
    spec = PlotSpec.of("y", key_matches=[("MuscleSide", "side")])
    with caplog.at_level(logging.WARNING):
        assert len(apply_filters(frame, spec)) == 2
    assert "keys compared (MuscleSide = side) ignored: no column ['MuscleSide']" in caplog.text


def test_the_pairs_are_filter_steps_after_the_value_filters():
    spec = _spec(filters=[sp.model.spec.Filter("trial", include=["1"])])
    kinds = [type(step).__name__ for step in filter_steps(spec).steps]
    assert kinds == ["ValueFilter", "MatchKeys"]
    assert filter_steps(_spec(key_matches=[])).of_type(MatchKeys) == []


# --- the user's figure ------------------------------------------------------------


def test_each_muscle_is_drawn_on_its_own_legs_cycles_only(caplog):
    spec = _spec()
    with caplog.at_level(logging.DEBUG):
        table = build_layer_table(spec, table_for)
        figures = sp.resolve(spec, table)
    assert not table.layer_notes, table.layer_notes
    assert [str(f.figure_key["Muscle"]) for f in figures] == MUSCLES, "one figure per muscle"
    for figure in figures:
        muscle = str(figure.figure_key["Muscle"])
        assert figure.color_factor == "side"
        expected = {
            side: float(np.mean([_height(f"{side}{muscle}", c) for c in CYCLES if _cycle_side(c) == side]))
            for side in SIDES
        }
        assert _lines(figure) == expected, "the L line is the L muscle on L cycles, the R line the R muscle on R cycles"
    # HAM by hand: LHAM on cycles 1 and 3 is 1 and 3; RHAM on 2 and 4 is 12 and 14.
    assert _lines(figures[0]) == {"L": 2.0, "R": 13.0}
    # 2 trials x 4 cycles x 4 fields, half of them the other leg's.
    assert "keys compared (MuscleSide = side): 32 -> 16 row(s)" in caplog.text
    assert figures[0].reduction.of_type(MatchKeys) == [MatchKeys("MuscleSide", "side")]


def test_without_the_pair_both_legs_muscles_are_averaged_into_each_line():
    """What the figure was before: the L line is LHAM AND RHAM on L cycles."""
    spec = _spec(key_matches=[])
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    # L cycles 1, 3: LHAM 1, 3 and RHAM 11, 13 -> 7. R cycles 2, 4: 2, 4, 12, 14 -> 8.
    assert _lines(figures[0]) == {"L": 7.0, "R": 8.0}


def test_keys_that_never_agree_say_so_instead_of_an_unexplained_empty_figure(caplog):
    """The spelling case: the cycle's side is recorded "Left" / "Right"."""
    frame = pd.DataFrame({"MuscleSide": ["L", "R"], "side": ["Left", "Right"], "y": [1.0, 2.0]})
    spec = PlotSpec.of("y", key_matches=[("MuscleSide", "side")])
    with caplog.at_level(logging.WARNING):
        assert apply_filters(frame, spec).empty
    assert "MuscleSide never equals side: MuscleSide has ['L', 'R'], side has ['Left', 'Right']" in caplog.text


# --- export equals preview ---------------------------------------------------------


def _run(lines: list[str], frame: pd.DataFrame) -> pd.DataFrame:
    namespace: dict = {"df": frame.copy(), "pd": pd}
    exec("\n".join(lines), namespace)  # noqa: S102
    return namespace["df"]


@pytest.mark.parametrize(
    "frame",
    [
        pd.DataFrame({"MuscleSide": ["L", "L", "R", None], "side": ["L", "R", None, "R"], "y": [1.0, 2.0, 3.0, 4.0]}),
        pd.DataFrame({"MuscleSide": [1, 2], "side": ["1", "3"], "y": [1.0, 2.0]}),
        pd.DataFrame({"side": ["L", "R"], "y": [1.0, 2.0]}),
    ],
    ids=["agree-disagree-missing", "text-comparison", "column-absent"],
)
@pytest.mark.parametrize("equal", [True, False], ids=["agree", "differ"])
def test_the_emitted_pair_keeps_the_rows_the_preview_keeps(frame, equal):
    pair = MatchKeys("MuscleSide", "side", equal)
    pd.testing.assert_frame_equal(_run(emit_match_keys(pair), frame), frame[pair.mask(frame)])


def test_the_exported_function_states_the_pair():
    spec = _spec()
    source = generate_plot_function(spec, build_layer_table(spec, table_for))
    assert emit_plan(filter_steps(spec))[-1].strip() in source
    assert "df['MuscleSide'].astype(str) == df['side'].astype(str)" in source


# --- the spec field ----------------------------------------------------------------


def test_the_pairs_survive_the_round_trip_and_an_older_spec_has_none():
    spec = _spec()
    raw = spec.to_dict()
    assert raw["key_matches"] == [["MuscleSide", "side"]]
    assert PlotSpec.from_dict(raw).key_matches == [("MuscleSide", "side")]
    older = _spec(key_matches=[]).to_dict()
    assert "key_matches" not in older
    assert PlotSpec.from_dict(older).key_matches == []


# --- keys that must DIFFER (the third element "ne") -----------------------------------


def test_a_differ_pair_keeps_the_rows_where_the_keys_are_not_the_same():
    frame = pd.DataFrame({"MuscleSide": ["L", "L", "R", None], "side": ["L", "R", "L", "R"]})
    pair = MatchKeys.of(("MuscleSide", "side", "ne"))
    assert pair == MatchKeys("MuscleSide", "side", equal=False) and pair.sign == "≠"
    assert pair.mask(frame).tolist() == [False, True, True, True], "a row missing a key is kept here too"
    assert MatchKeys.of(("MuscleSide", "side")).equal and MatchKeys.of(["MuscleSide", "side", "eq"]).equal


def test_each_muscle_on_the_other_legs_cycles(caplog):
    spec = _spec(key_matches=[("MuscleSide", "side", "ne")])
    with caplog.at_level(logging.INFO):
        figures = sp.resolve(spec, build_layer_table(spec, table_for))
    # HAM by hand: L cycles 1 and 3 keep RHAM (11, 13); R cycles 2 and 4 keep LHAM (2, 4).
    assert _lines(figures[0]) == {"L": 12.0, "R": 3.0}
    assert "keys compared (MuscleSide ≠ side): 32 -> 16 row(s)" in caplog.text


def test_two_pairs_are_both_applied():
    """Agree AND differ on the same keys leaves nothing: several pairs mean AND."""
    frame = pd.DataFrame({"MuscleSide": ["L", "R"], "side": ["L", "L"], "y": [1.0, 2.0]})
    spec = PlotSpec.of("y", key_matches=[("MuscleSide", "side"), ("MuscleSide", "side", "ne")])
    assert apply_filters(frame, spec).empty


def test_keys_that_never_differ_say_so(caplog):
    frame = pd.DataFrame({"MuscleSide": ["L", "R"], "side": ["L", "R"], "y": [1.0, 2.0]})
    spec = PlotSpec.of("y", key_matches=[("MuscleSide", "side", "ne")])
    with caplog.at_level(logging.WARNING):
        assert apply_filters(frame, spec).empty
    assert "MuscleSide always equals side: MuscleSide has ['L', 'R'], side has ['L', 'R']" in caplog.text


def test_a_differ_pair_survives_the_round_trip_and_an_unknown_comparison_is_refused():
    spec = _spec(key_matches=[("MuscleSide", "side", "ne")])
    raw = spec.to_dict()
    assert raw["key_matches"] == [["MuscleSide", "side", "ne"]]
    assert PlotSpec.from_dict(raw).key_matches == [("MuscleSide", "side", "ne")]
    raw["key_matches"] = [["MuscleSide", "side", "eq"]]
    assert PlotSpec.from_dict(raw).key_matches == [("MuscleSide", "side")], "agree is stored as two elements"
    raw["key_matches"] = [["MuscleSide", "side", "<"]]
    with pytest.raises(ValueError, match="neither 'eq'"):
        PlotSpec.from_dict(raw)


def test_the_exported_function_states_a_differ_pair():
    spec = _spec(key_matches=[("MuscleSide", "side", "ne")])
    source = generate_plot_function(spec, build_layer_table(spec, table_for))
    assert "df['MuscleSide'].astype(str) != df['side'].astype(str)" in source


def test_a_comparison_that_keeps_no_row_reaches_the_figure_as_a_warning():
    """The GUI shows ``data_warnings``: the empty figure names its cause."""
    frame = pd.DataFrame({"MuscleSide": ["L", "R"], "side": ["Left", "Right"], "y": [1.0, 2.0]})
    spec = PlotSpec.of("y", key_matches=[("MuscleSide", "side")])
    from scistackplot.reduce.resolve import key_match_warnings

    (message,) = key_match_warnings(frame, spec)
    assert message.startswith("MuscleSide never equals side: MuscleSide has ['L', 'R'], side has ['Left', 'Right']")
    assert key_match_warnings(frame, PlotSpec.of("y", key_matches=[("MuscleSide", "side", "ne")])) == []
    assert key_match_warnings(frame, PlotSpec.of("y", key_matches=[("Muscle", "side")])) == [], "a missing column constrains nothing"


def test_the_figure_caption_says_which_rows_it_holds():
    """Under the preview: a figure of half the rows names the comparison."""
    spec = _spec(key_matches=[("MuscleSide", "side"), ("Muscle", "subject", "ne")])
    figures = sp.resolve(spec, build_layer_table(spec, table_for))
    assert {"key": "Only where", "value": "MuscleSide = side, Muscle ≠ subject"} in figures[0].caption
    plain = _spec(key_matches=[])
    assert all(item["key"] != "Only where" for item in sp.resolve(plain, build_layer_table(plain, table_for))[0].caption)
