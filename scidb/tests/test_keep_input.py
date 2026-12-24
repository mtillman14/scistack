"""``scidb.Keep``: one input filtered by a derived key
(docs/claude/derived-key-input-filters.md).

The data is a gait study: each cycle is one struct record with a field per
joint side (LHIP, RHIP, LKNEE, RKNEE) and belongs to the left or right leg
(``Events.side``). "Ipsi" is the joint on the cycle's own side. Subjects are
uneven: S02 has fewer cycles, and one cycle has no recorded side."""

import json

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor

from scidb import (
    AcrossVariants,
    BaseVariable,
    DerivedKeyRefused,
    EachOf,
    Fixed,
    Keep,
    Merge,
    Variant,
    check_combo_state,
    check_node_state,
    configure_database,
    delete_derived_key,
    for_each,
    set_derived_key,
    set_variable_key,
    set_where_key,
)
from scidb.provenance import status as st
from scidb.provenance.save import compute_input_selectors
from scidb.run.keep_input import blank_like

KEYS = ["subject", "task", "cycle"]
JOINTS = ("LHIP", "RHIP", "LKNEE", "RKNEE")
SIDES = {"S01": {"1": "L", "2": "R", "3": "L"}, "S02": {"1": "R", "2": None}}
N = 4


class KeepAngles(BaseVariable):
    pass


class KeepEvents(BaseVariable):
    pass


class KeepAgg(BaseVariable):
    pass


class KeepAgg2(BaseVariable):
    pass


class KeepDown(BaseVariable):
    pass


class KeepTyped(BaseVariable):
    pass


def _value(subject, cycle, joint):
    return int(subject[1:]) * 100 + int(cycle) * 10 + JOINTS.index(joint)


@pytest.fixture
def db(tmp_path):
    _scifor.set_schema([])
    db = configure_database(tmp_path / "keep.duckdb", KEYS)
    for subject, cycles in SIDES.items():
        for cycle, side in cycles.items():
            at = {"subject": subject, "task": "ROM", "cycle": cycle}
            KeepAngles.save({j: np.full(N, float(_value(subject, cycle, j))) for j in JOINTS}, **at)
            if side is not None:
                KeepEvents.save({"side": side, "speed": 1.5}, **at)
    set_derived_key("joint_side", {j: j[0] for j in JOINTS}, db=db)
    set_variable_key("KeepEvents", "side", name="side", db=db)
    set_where_key("joint_laterality", "joint_side == side", true="Ipsi", false="Contra", db=db)
    yield db
    _scifor.set_schema([])
    db.close()


def _agg(received):
    def agg(structs):
        structs = structs if isinstance(structs, list) else [structs]
        received.append(structs)
        return {j: np.vstack([s[j] for s in structs]) for j in structs[0]}

    return agg


def _run(spec, received=None, outputs=(KeepAgg,), fn=None, **kw):
    fn = fn or _agg([] if received is None else received)
    kw.setdefault("subject", [])
    kw.setdefault("task", [])
    return for_each(fn, {"structs": spec}, list(outputs), **kw)


def _kept(structs) -> list[dict]:
    """``{field: value or None (blank)}`` per record."""
    return [{f: None if np.isnan(v).all() else v[0] for f, v in s.items()} for s in structs]


# --- what the function receives ----------------------------------------------


def test_only_the_ipsilateral_joints_of_each_cycle_reach_the_function(db):
    received = []
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), received)
    assert len(received) == 2
    first, second = received
    assert all(list(s) == list(JOINTS) for s in first + second), "names and order are unchanged"
    assert all(v.shape == (N,) for s in first + second for v in s.values()), "blanked at the same size"
    assert _kept(first) == [
        {"LHIP": 110, "RHIP": None, "LKNEE": 112, "RKNEE": None},
        {"LHIP": None, "RHIP": 121, "LKNEE": None, "RKNEE": 123},
        {"LHIP": 130, "RHIP": None, "LKNEE": 132, "RKNEE": None},
    ]
    assert _kept(second) == [{"LHIP": None, "RHIP": 211, "LKNEE": None, "RKNEE": 213}], (
        "S02's cycle 2 has no recorded side, so it is neither and is left out"
    )


def test_the_log_says_what_was_kept(db, caplog):
    with caplog.at_level("INFO"):
        _run(Keep(KeepAngles, joint_laterality="Ipsi"))
    line = next(r.getMessage() for r in caplog.records if "agg.structs: keep" in r.getMessage())
    assert "keep joint_laterality = Ipsi (joint_side == side): 5 record(s) x 4 field(s)" in line
    assert "8 value(s) kept, 8 blanked, 1 record(s) left out" in line
    assert any("have no recorded side" in r.getMessage() for r in caplog.records)


def test_each_kind_of_key_filters(db):
    set_derived_key("cohort", {"S01": "young", "S02": "old"}, source="subject", db=db)
    set_derived_key("leg", {"L": "left", "R": "right"}, source="side", db=db)
    set_where_key("not_left", 'side != "L"', true="yes", false="no", db=db)

    def kept(**keys):
        received = []
        _run(Keep(KeepAngles, **keys), received, skip_computed=False)
        return [_kept(call) for call in received]

    assert [len(c) for c in kept(joint_side="L")] == [3, 2]
    assert kept(joint_side="L")[0][0] == {"LHIP": 110, "RHIP": None, "LKNEE": 112, "RKNEE": None}
    (young,) = kept(cohort="young")
    assert [r["RHIP"] for r in young] == [111, 121, 131], "a key of the location blanks no field"
    assert [[r["LHIP"] for r in c] for c in kept(side="L")] == [[110, 130]]
    assert [[r["LHIP"] for r in c] for c in kept(leg="right")] == [[120], [210]]
    assert [[r["LHIP"] for r in c] for c in kept(not_left="yes")] == [[120], [210]]
    assert kept(joint_laterality="Contra", joint_side="L") == [
        [{"LHIP": 120, "RHIP": None, "LKNEE": 122, "RKNEE": None}],
        [{"LHIP": 210, "RHIP": None, "LKNEE": 212, "RKNEE": None}],
    ], "several keys: all of them"


def test_only_the_wrapped_input_is_filtered(db):
    seen = {}

    def two(a, b):
        seen["a"], seen["b"] = a, b
        return 1.0

    for_each(two, {"a": Keep(KeepAngles, joint_side="L"), "b": KeepAngles}, [KeepAgg], subject=["S01"], task=[])
    assert _kept(seen["a"])[0]["RHIP"] is None
    assert _kept(seen["b"])[0]["RHIP"] == 111


def test_a_call_per_cycle_and_the_order_of_wrappers(db):
    received = []

    def one(s):
        received.append(s)
        return 1.0

    for spec in (
        Keep(Fixed(KeepAngles, cycle="1"), joint_side="R"),
        Fixed(Keep(KeepAngles, joint_side="R"), cycle="1"),
    ):
        received.clear()
        for_each(one, {"s": spec}, [KeepAgg], subject=["S01"], task=[], cycle=["2"], skip_computed=False)
        assert _kept(received) == [{"LHIP": None, "RHIP": 111, "LKNEE": None, "RKNEE": 113}]

    received.clear()
    for_each(one, {"s": Keep(KeepAngles, joint_laterality="Ipsi")}, [KeepAgg], subject=[], task=[], cycle=[])
    assert len(received) == 4, "the cycle with no side does not run"


def test_with_a_column_selection_and_for_columns(db):
    received = []

    def col(x):
        received.append(x)
        return 1.0

    for_each(col, {"x": Keep(KeepAngles["LHIP"], joint_laterality="Ipsi")}, [KeepAgg], subject=["S01"], task=[], cycle=[])
    assert [np.ravel(x)[0] for x in received] == [110, 130], "a cycle whose chosen column is blank is left out"
    received.clear()
    for_each(col, {"x": Keep(KeepAngles.for_columns(["LHIP", "RHIP"]), joint_side="L")}, [KeepAgg2],
             subject=["S01"], task=[], cycle=["1"])
    assert sorted(np.isnan(np.ravel(x)[0]) for x in received) == [False, True]


def test_an_as_table_input_with_nothing_kept_does_not_run(db):
    set_derived_key("cohort", {"S01": "young", "S02": "old"}, source="subject", db=db)
    received = []
    _run(Keep(KeepAngles, cohort="old"), fn=lambda structs: received.append(structs) or 1.0, as_table=True)
    assert [len(t) for t in received] == [2]


def test_across_variants_keeps_its_added_columns(db):
    def scale(s, k):
        return {j: v * k for j, v in s.items()}

    for_each(scale, {"s": KeepAngles, "k": EachOf(1.0, 2.0)}, [KeepTyped], subject=["S01"], task=[], cycle=[])
    received = []
    _run(Keep(AcrossVariants(KeepTyped), joint_side="L"), fn=lambda structs: received.append(structs) or 1.0, as_table=True)
    assert sorted(received[0]["scale.k"].unique()) == [1.0, 2.0]
    assert received[0]["RHIP"].map(lambda v: np.isnan(v).all()).all()
    received.clear()
    _run(Keep(Variant(KeepTyped, k=2.0), joint_side="L"), fn=lambda structs: received.append(structs) or 1.0, as_table=True)
    assert len(received[0]) == 3 and received[0]["LHIP"].iloc[0][0] == 220


@pytest.mark.parametrize(("value", "check"), [
    (np.array([1.0, 2.0]), lambda b: b.shape == (2,) and np.isnan(b).all()),
    (np.ones((2, 3), dtype=int), lambda b: b.shape == (2, 3) and np.isnan(b).all()),
    (np.array([True, False]), lambda b: b.dtype.kind == "f" and np.isnan(b).all()),
    (3, lambda b: np.isnan(b)),
    (True, lambda b: np.isnan(b)),
    ([1, 2, 3], lambda b: isinstance(b, list) and len(b) == 3 and np.isnan(b).all()),
    ("text", lambda b: b is None),
    (np.array(["a", "b"]), lambda b: b is None),
    (None, lambda b: b is None),
    (pd.Timestamp("2026-01-01"), lambda b: b is pd.NaT),
])
def test_what_a_blanked_value_becomes(value, check):
    assert check(blank_like(value))


def test_stored_values_of_every_shape_are_blanked_at_their_size(db):
    at = {"subject": "S01", "task": "ROM", "cycle": "1"}
    KeepTyped.save({"LHIP": np.ones((3, 2)), "RHIP": np.ones((3, 2)), "LKNEE": 7, "RKNEE": 7}, **at)
    received = []
    for_each(lambda s: received.append(s) or 1.0, {"s": Keep(KeepTyped, joint_side="L")}, [KeepAgg], **{k: [v] for k, v in at.items()})
    (s,) = received
    assert np.asarray(s["LHIP"]).shape == np.asarray(s["RHIP"]).shape
    assert s["LKNEE"] == 7 and np.isnan(s["RKNEE"])
    assert np.isnan(np.asarray(s["RHIP"], dtype=float)).all()


def test_a_nested_struct_is_filtered_by_its_fields(db):
    at = {"subject": "S01", "task": "ROM", "cycle": "1"}
    KeepTyped.save({"LHIP": np.ones(3), "RHIP": np.ones(3), "LKNEE": {"x": 1.0}, "RKNEE": {"x": 1.0}}, **at)
    received = []
    for_each(lambda s: received.append(s) or 1.0, {"s": Keep(KeepTyped, joint_side="L")}, [KeepAgg], **{k: [v] for k, v in at.items()})
    (s,) = received
    assert set(s) == set(JOINTS) and s["LKNEE"] == {"x": 1.0} and s["RKNEE"] is None
    assert np.isnan(s["RHIP"]).all() and not np.isnan(s["LHIP"]).any()


# --- identity, skipping, status ----------------------------------------------


def test_an_unfiltered_input_stores_what_it_always_did():
    assert compute_input_selectors({"a": KeepAngles, "b": KeepAngles["LHIP"]}) == {
        "a": None, "b": '{"columns": ["LHIP"]}',
    }


def test_the_filter_is_recorded_on_the_edge_with_its_definition(db):
    _run(Keep(KeepAngles, joint_laterality="Ipsi"))
    rows = db._duck.fetchall("SELECT DISTINCT selector FROM _invocation_input WHERE param_name = 'structs'")
    (stored,) = [json.loads(r[0]) for r in rows]
    assert stored["keep"] == {"joint_laterality": "Ipsi"}
    definition = stored["keep_definitions"]["joint_laterality"]
    assert definition["where"]["left"] == "joint_side" and set(definition["reads"]) == {"joint_side", "side"}


def test_a_second_run_skips_and_another_value_does_not(db):
    ipsi, contra, again = [], [], []
    fn_of = {"r": ipsi}

    def agg(structs):
        fn_of["r"].append(structs)
        return float(len(structs) if isinstance(structs, list) else 1)

    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=agg)
    fn_of["r"] = again
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=agg)
    assert len(ipsi) == 2 and again == []
    fn_of["r"] = contra
    _run(Keep(KeepAngles, joint_laterality="Contra"), fn=agg)
    assert len(contra) == 2
    n = db._duck.fetchone(
        "SELECT count(DISTINCT io.invocation_id) FROM _invocation_output io "
        "JOIN _record r ON r.record_id = io.output_record_id WHERE r.type = 'KeepAgg'"
    )[0]
    assert n == 4, "both filters' results are on record"
    fn_of["r"] = whole = []
    _run(KeepAngles, fn=agg)
    assert len(whole) == 2, "no filter is another computation again"


def _agg_len(structs):
    return float(len(structs) if isinstance(structs, list) else 1)


def _down(x):
    return x + 1.0


def _states(db, fn, out):
    vs = st.step_status(db, fn, [out]).outputs[0]
    return {loc.location["subject"]: loc.state for loc in vs.locations}


def test_an_edited_key_makes_its_results_and_theirs_out_of_date(db):
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    for_each(_down, {"x": KeepAgg}, [KeepDown], subject=[], task=[])
    assert _states(db, _agg_len, KeepAgg) == {"S01": "present", "S02": "present"}
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "green"
    assert _states(db, _down, KeepDown) == {"S01": "present", "S02": "present"}

    # joint_laterality itself is untouched: a key it reads changed.
    set_derived_key("joint_side", {**{j: j[0] for j in JOINTS}, "LHIP": "R"}, db=db)
    vs = st.step_status(db, _agg_len, [KeepAgg]).outputs[0]
    assert {loc.state for loc in vs.locations} == {"outdated"}
    assert "joint_laterality it was filtered by has changed" in vs.locations[0].detail
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "red"
    assert check_combo_state(_agg_len, [KeepAgg], {"subject": "S01", "task": "ROM"}, db=db) == "stale"
    assert _states(db, _down, KeepDown) == {"S01": "outdated", "S02": "outdated"}, "and what was made from it"

    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    assert _states(db, _agg_len, KeepAgg) == {"S01": "present", "S02": "present"}
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "green"


def test_a_key_pinned_to_a_numbered_version_says_which_key_and_how_to_repair_it(db):
    """User, 2026-12-24: ``side`` was stored on ``v2`` before numbered versions
    went (2026-12-17). The run failed deep in a load, naming no key."""
    from scidb.store.derived_keys import derived_key, problem_of

    set_variable_key("KeepEvents", "side", variant={"Code:split": "v2", "Run:split": "distribute=cycle"}, db=db)
    assert "KeepEvents at code version v2 of split" in problem_of(derived_key("side", db))
    assert problem_of(derived_key("joint_side", db)) is None
    with pytest.raises(DerivedKeyRefused, match=r"input 'structs'.*derived key side.*Use the current variant") as refused:
        _run(Keep(KeepAngles, joint_laterality="Ipsi"))
    # The repair it names works.
    assert "scidb.set_variable_key('KeepEvents', 'side', name='side')" in str(refused.value)
    set_variable_key("KeepEvents", "side", name="side", db=db)
    got = []
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), got)
    assert len(got) == 2
    assert problem_of({**derived_key("side", db), "variable": {"variable": "X", "variant": {"Code:f": "3d37c2f"}}}) is None


def test_a_deleted_key_is_out_of_date_and_an_error_to_run(db):
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    delete_derived_key("joint_laterality", db=db)
    assert set(_states(db, _agg_len, KeepAgg).values()) == {"outdated"}
    with pytest.raises(DerivedKeyRefused, match="no derived key 'joint_laterality'"):
        _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)


def test_a_new_cycle_makes_only_its_subject_out_of_date(db):
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    at = {"subject": "S02", "task": "ROM", "cycle": "3"}
    KeepEvents.save({"side": "L", "speed": 1.0}, **at)
    KeepAngles.save({j: np.full(N, 1.0) for j in JOINTS}, **at)
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "red"
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "green"
    assert KeepAgg.load(subject="S02", task="ROM").data == 2.0


def test_a_place_the_filter_empties_owes_nothing_until_its_data_or_key_changes(db):
    set_derived_key("cohort", {"S01": "young", "S02": "old"}, source="subject", db=db)
    spec = Keep(KeepAngles, cohort="young")
    _run(spec, fn=_agg_len)
    assert _states(db, _agg_len, KeepAgg) == {"S01": "present"}
    assert not st.step_status(db, _agg_len, [KeepAgg]).needs_running
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "green"

    at = {"subject": "S02", "task": "ROM", "cycle": "9"}
    KeepAngles.save({j: np.full(N, 1.0) for j in JOINTS}, **at)
    assert "S02" in _states(db, _agg_len, KeepAgg), "new data there: asked again"
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "red"
    _run(spec, fn=_agg_len)
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "green"

    set_derived_key("cohort", {"S01": "young", "S02": "young"}, source="subject", db=db)
    assert check_node_state(_agg_len, [KeepAgg], db=db)["state"] == "red"
    _run(spec, fn=_agg_len)
    assert _states(db, _agg_len, KeepAgg) == {"S01": "present", "S02": "present"}


def test_two_variants_of_a_filtered_input_are_two_calls_and_read_green(db):
    """A filter is not a column selection: it does not pool variants."""
    def scale(s, k):
        return {j: v * k for j, v in s.items()}

    for_each(scale, {"s": KeepAngles, "k": EachOf(1.0, 2.0)}, [KeepTyped], subject=[], task=[], cycle=[])
    calls = []

    def count(structs):
        calls.append(structs)
        return 1.0

    _run(Keep(KeepTyped, joint_side="L"), fn=count)
    assert len(calls) == 4
    assert check_node_state(count, [KeepAgg], db=db)["state"] == "green"


# --- refusals ----------------------------------------------------------------


@pytest.mark.parametrize(("keys", "message"), [
    ({"laterality": "Ipsi"}, "no derived key 'laterality'. Derived keys: joint_laterality"),
    ({"joint_laterality": "ipsi"}, "never 'ipsi'. Its values: Ipsi, Contra"),
    ({"side": "Left"}, "side is never 'Left'. Its values: L, R"),
    ({"muscle_side": "L"}, "this input has none of them"),
    ({"session_phase": "base"}, "reads session, which is no schema key and no derived key"),
])
def test_a_filter_that_cannot_mean_anything_is_refused(db, keys, message):
    set_derived_key("muscle_side", {"LHAM": "L", "RHAM": "R"}, db=db)
    set_derived_key("session_phase", {"pre": "base"}, source="session", db=db)
    with pytest.raises(DerivedKeyRefused, match=message):
        _run(Keep(KeepAngles, **keys))


def test_a_categorical_key_with_two_values_at_one_place_is_refused(db):
    def label(s, k):
        return k

    for_each(label, {"s": KeepAngles, "k": EachOf("a", "b")}, [KeepTyped], subject=[], task=[], cycle=[])
    set_variable_key("KeepTyped", None, name="label", db=db)
    with pytest.raises(DerivedKeyRefused, match=r"label has more than one value at subject=S01"):
        _run(Keep(KeepAngles, label="a"))


def test_a_key_recorded_deeper_than_the_input_is_refused(db):
    KeepTyped.save({j: 1.0 for j in JOINTS}, subject="S01", task="ROM")
    with pytest.raises(DerivedKeyRefused, match="not saved per cycle"):
        _run(Keep(KeepTyped, side="L"))


def test_what_keep_cannot_wrap():
    with pytest.raises(TypeError, match="Merge"):
        Keep(Merge(KeepAngles, KeepEvents, name="m"), side="L")
    with pytest.raises(TypeError, match="EachOf"):
        Keep(EachOf(KeepAngles, KeepEvents), side="L")
    with pytest.raises(TypeError, match="one value per key"):
        Keep(KeepAngles, side=["L", "R"])
    with pytest.raises(ValueError, match="at least one derived key"):
        Keep(KeepAngles)


def test_a_filter_inside_a_merge_is_refused(db):
    with pytest.raises(TypeError, match="cannot be inside a Merge"):
        _run(Merge(Keep(KeepAngles, side="L"), KeepEvents, name="m"))


def test_a_field_the_key_does_not_name_is_blanked_with_a_warning(db, caplog):
    at = {"subject": "S01", "task": "ROM", "cycle": "1"}
    KeepTyped.save({"LHIP": np.ones(3), "RHIP": np.ones(3), "time": np.arange(3.0)}, **at)
    received = []
    with caplog.at_level("WARNING"):
        for_each(lambda s: received.append(s) or 1.0, {"s": Keep(KeepTyped, joint_side="L")}, [KeepAgg], **{k: [v] for k, v in at.items()})
    assert np.isnan(received[0]["time"]).all()
    assert any("joint_side does not name time" in r.getMessage() for r in caplog.records)


def test_each_of_two_filters_runs_both(db):
    received = []
    _run(EachOf(Keep(KeepAngles, joint_side="L"), Keep(KeepAngles, joint_side="R")), received)
    assert len(received) == 4


def test_a_dry_run_with_a_filter(db):
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), dry_run=True)


# --- the data preview, and which run made a step's results -------------------


@pytest.mark.parametrize("columns", [None, ["LHIP", "RHIP"]])
@pytest.mark.parametrize("keep", [{"joint_laterality": "Ipsi"}, {"joint_laterality": "Contra", "side": "R"}])
def test_the_preview_shows_what_a_run_is_given(db, keep, columns):
    from scidb.inspect import Inspector

    received = []
    spec = Keep(KeepAngles if columns is None else KeepAngles[columns], **keep)
    for_each(lambda t: received.append(t) or 1.0, {"t": spec}, [KeepAgg], subject=[], task=[], as_table=True)
    run = pd.concat(received)
    preview = Inspector(db).preview(KeepAngles, columns=columns, keep=keep)
    assert preview.n_rows == len(run)
    assert "Kept only" in preview.note and "nothing left are not passed" in preview.note
    for column in preview.columns:
        blank = sum(bool(np.isnan(v).all()) for v in run[column.name])
        texts = [r[column.name] for r in preview.rows]
        assert sum("NaN" in str(t) for t in texts) == blank


def test_a_preview_refuses_what_a_run_refuses_and_can_be_empty_at_a_location(db):
    from scidb.inspect import Inspector

    with pytest.raises(DerivedKeyRefused, match="Its values: Ipsi, Contra"):
        Inspector(db).preview(KeepAngles, keep={"joint_laterality": "ipsi"})
    empty = Inspector(db).preview(KeepAngles, keep={"side": "L"}, location={"subject": "S02"})
    assert empty.n_rows == 0 and empty.rows == []


def test_two_steps_of_one_function_have_their_own_last_run(db):
    from scidb.provenance.query import filtered_functions, latest_runs

    assert filtered_functions(db._duck) == set()
    _run(Keep(KeepAngles, joint_laterality="Ipsi"), fn=_agg_len)
    _run(Keep(KeepAngles, joint_laterality="Contra"), fn=_agg_len, outputs=(KeepAgg2,))
    for_each(_down, {"x": KeepAgg}, [KeepDown], subject=[], task=[])
    assert filtered_functions(db._duck) == {"_agg_len"}
    last = latest_runs(db._duck, ["_agg_len", "_down"])
    kept = {v: e["selectors"]["structs"]["keep"]["joint_laterality"] for v, e in last["_agg_len"]["by_output"].items()}
    assert kept == {"KeepAgg": "Ipsi", "KeepAgg2": "Contra"}
    assert last["_agg_len"]["selectors"]["structs"]["keep"] == {"joint_laterality": "Contra"}
    assert last["_down"]["selectors"] == {} and set(last["_down"]["by_output"]) == {"KeepDown"}

    # Run again without the filter, everything up to date or not: that is now its last run.
    _run(KeepAngles, fn=_agg_len)
    assert latest_runs(db._duck, ["_agg_len"])["_agg_len"]["by_output"]["KeepAgg"]["selectors"] == {}
