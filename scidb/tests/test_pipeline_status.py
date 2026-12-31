"""GitHub #28: pipeline introspection in a scientist's words.

Plan: ``.claude/plan-pipeline-introspection.md``. Doc: ``docs/claude/pipeline-status.md``.

Stage 1  scoped exclusions (``variable=``), the mark presets, for_each honouring them
Stage 2  key roles (planning keys; formerly between keys) and planned locations
Stage 3  ``scidb.provenance.status``: location states and the step verdict, with
         parity against ``check_node_state`` (needs running) and
         ``check_combo_state`` (each state)
Stage 4  findings (computed in the run), the outdated flag, "what's new"
Stage 5  ``delete_plan`` location targets, bulk "clean up outdated"
"""

import numpy as np
import pytest

import scifor as _scifor
from scidb import BaseVariable, configure_database, for_each
from scidb.provenance import findings as fnd
from scidb.provenance import status as st
from scidb.provenance.state import check_combo_state, check_node_state
from scidb.store import exclusions as ex
from scidb.store.key_roles import key_roles, planning_keys, set_key_role, set_key_roles
from scifor.project import schema_order

SCHEMA = ["subject", "trial"]


class PsRaw(BaseVariable):
    pass


class PsOther(BaseVariable):
    pass


class PsFilt(BaseVariable):
    pass


class PsBoth(BaseVariable):
    pass


class PsOut(BaseVariable):
    pass


def ps_scale(signal):
    return signal * 2.0


def ps_pair(a, b):
    return a + b


def ps_fragile(signal):
    if float(np.ravel(signal)[0]) > 5:
        raise ValueError("too big")
    return signal


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    schema_order.clear_cache()
    _scifor.set_schema([])
    yield
    _scifor.set_schema([])
    schema_order.clear_cache()


@pytest.fixture
def db(tmp_path):
    database = configure_database(tmp_path / "ps.duckdb", SCHEMA)
    yield database
    database.close()


def _states(vs: st.VariableStatus) -> dict:
    return {tuple(loc.location[k] for k in vs.keys): loc.state for loc in vs.locations}


def _seed(subjects=("S01", "S02"), trials=("t1", "t2"), cls=PsRaw, value=1.0):
    for s in subjects:
        for t in trials:
            cls.save(np.array([value, value + 1.0]), subject=s, trial=t)


def _run(fn=ps_scale, inputs=None, outputs=(PsFilt,), **kw):
    for_each(fn, inputs or {"signal": PsRaw}, list(outputs), subject=[], trial=[], **kw)


# ---------------------------------------------------------------------------
# Stage 1: scoped exclusions
# ---------------------------------------------------------------------------


class TestScopedExclusions:
    def test_variable_scope_of_a_class_is_its_name(self):
        # Regression: a variable class overloads == (VariableFilter, truthy),
        # so `variable == ""` once turned every class scope into "everything".
        assert ex.variable_scope(PsRaw) == "PsRaw"
        assert ex.variable_scope("PsRaw") == "PsRaw"
        assert ex.variable_scope("") is None
        assert ex.variable_scope(None) is None

    def test_unscoped_and_wildcard_cells_are_none_not_nan(self, db):
        """Regression (2026-11-21): with a scoped and an unscoped row listed
        together, pandas made the unscoped ``scoped_to`` NaN, which the MATLAB
        wrapper's table conversion showed as the text "NaN"."""
        ex.exclude_schema("withdrew", db=db, subject="S01")
        ex.exclude_schema("emg bad", db=db, variable=PsRaw, subject="S01")
        df = ex.list_exclusions(db=db)
        assert sorted(df["scoped_to"], key=str) == [None, "PsRaw"]
        assert list(df["trial"]) == [None, None]  # the wildcard key

    def test_dict_entry_point_takes_the_scope(self, db):
        """The MATLAB wrappers' path: ``*_schema_dict(keys, reason, None,
        variable=...)`` (scimatlab +scidb/+internal/exclusion_args.m)."""
        ex.exclude_schema_dict({"subject": "S01"}, "emg bad", None, variable="PsRaw")
        assert list(ex.list_exclusions(db=db)["scoped_to"]) == ["PsRaw"]
        ex.include_schema_dict({"subject": "S01"}, "fixed", None, variable="PsRaw")
        assert len(ex.list_exclusions(db=db)) == 0

    def test_mark_presets_dict_forms(self, db):
        """The MATLAB wrappers' path for the presets
        (scimatlab +scidb/mark_missing_expected.m, mark_present_expected.m)."""
        ex.mark_missing_expected_dict({"subject": "S01"}, "PsRaw")
        df = ex.list_exclusions(db=db)
        assert list(df["scoped_to"]) == ["PsRaw"]
        assert list(df["reason"]) == [ex.MARKED_MISSING_REASON]
        assert ex.mark_present_expected_dict({"subject": "S01"}, "PsRaw") is True
        assert len(ex.list_exclusions(db=db)) == 0
        # Nothing excludes it now: already expected, nothing written.
        assert ex.mark_present_expected_dict({"subject": "S01"}, "PsRaw") is False

    def test_scoped_row_is_listed_with_its_variable(self, db):
        ex.exclude_schema("emg bad", db=db, variable=PsRaw, subject="S01", trial="t1")
        df = ex.list_exclusions(db=db)
        assert list(df["scoped_to"]) == ["PsRaw"]

    def test_unscoped_question_ignores_scoped_rows(self, db):
        ex.exclude_schema("emg bad", db=db, variable="PsRaw", subject="S01")
        assert ex.exclusion_status([{"subject": "S01", "trial": "t1"}], SCHEMA, db) == [False]
        assert ex.exclusion_status(
            [{"subject": "S01", "trial": "t1"}], SCHEMA, db, outputs=["PsRaw"]
        ) == [True]
        assert ex.exclusion_status(
            [{"subject": "S01", "trial": "t1"}], SCHEMA, db, outputs=["PsOther"]
        ) == [False]

    def test_for_each_skips_a_location_scoped_to_its_input(self, db):
        _seed()
        _seed(cls=PsOther)
        ex.exclude_schema("emg bad", db=db, variable=PsRaw, subject="S01", trial="t1")
        _run()
        _run(inputs={"signal": PsOther}, outputs=(PsBoth,))
        assert PsFilt.load(subject="S01", trial="t2") is not None
        with pytest.raises(Exception):
            PsFilt.load(subject="S01", trial="t1")
        # A step reading another variable is not affected.
        assert PsBoth.load(subject="S01", trial="t1") is not None

    def test_scoped_include_reopens_a_global_exclusion_for_one_variable(self, db):
        ex.exclude_schema("bad trial", db=db, subject="S01", trial="t1")
        ex.include_schema("emg was fine", db=db, variable="PsRaw", subject="S01", trial="t1")
        combo = [{"subject": "S01", "trial": "t1"}]
        assert ex.exclusion_status(combo, SCHEMA, db, inputs=["PsRaw"]) == [True], (
            "the global exclusion still governs everything else the step reads"
        )
        (o,) = ex.governing_overrides(combo, SCHEMA, db, variable="PsRaw")
        assert o.included and o.variable == "PsRaw"

    def test_mark_presets(self, db):
        ex.mark_missing_expected(PsRaw, db=db, subject="S02")
        (e,) = ex.governing_exclusions([{"subject": "S02", "trial": "t1"}], SCHEMA, db, outputs=["PsRaw"])
        assert e.reason == ex.MARKED_MISSING_REASON
        assert e.inherited_from("PsFilt") == "PsRaw"
        assert ex.mark_present_expected(PsRaw, db=db, subject="S02") is True
        assert ex.mark_present_expected(PsRaw, db=db, subject="S02") is False

    def test_a_schema_key_named_variable_makes_the_keyword_ambiguous(self, tmp_path):
        d = configure_database(tmp_path / "v.duckdb", ["variable", "trial"])
        try:
            with pytest.raises(ValueError, match="ambiguous"):
                ex.exclude_schema("x", db=d, variable="PsRaw", trial="1")
            ex.exclude_schema_dict({"variable": "emg"}, "x", db=d, variable="PsRaw")
            assert ex.override_history(d)[0].variable == "PsRaw"
        finally:
            d.close()


# ---------------------------------------------------------------------------
# Stage 2: key roles (planning keys)
# ---------------------------------------------------------------------------


class TestKeyRoles:
    def test_declared_explicitly_and_read_in_schema_order(self, db):
        assert planning_keys(db) == []
        assert key_roles(db) == {"subject": "crossed", "trial": "crossed"}
        assert set_key_role(db, "subject", "planning") is True
        assert set_key_role(db, "subject", "planning") is False
        assert planning_keys(db) == ["subject"]
        assert set_key_roles(db) == ["subject"]
        assert planning_keys(db) == []
        with pytest.raises(ValueError, match="at least one must be crossed"):
            set_key_roles(db, planning=["subject", "trial"])
        with pytest.raises(ValueError, match="one role"):
            set_key_roles(db, planning=["subject"], ragged=["subject"])
        with pytest.raises(ValueError, match="not a key role"):
            set_key_role(db, "trial", "between")

    def test_planned_locations_take_levels_within_each_group(self, db):
        PsRaw.save(1.0, subject="S01", trial="t1")
        PsRaw.save(1.0, subject="S01", trial="t2")
        PsRaw.save(1.0, subject="S02", trial="t3")
        crossed = st.planned_locations(db, SCHEMA)
        assert len(crossed) == 6
        set_key_role(db, "subject", "planning")
        within = st.planned_locations(db, SCHEMA)
        assert sorted((p["subject"], p["trial"]) for p in within) == [
            ("S01", "t1"), ("S01", "t2"), ("S02", "t3"),
        ]

    def test_a_ragged_key_needs_no_planning_key(self, db):
        """Ragged alone: trials found under each subject, never crossed."""
        PsRaw.save(1.0, subject="S01", trial="t1")
        PsRaw.save(1.0, subject="S02", trial="t2")
        set_key_role(db, "trial", "ragged")
        got = sorted((p["subject"], p["trial"]) for p in st.planned_locations(db, SCHEMA))
        assert got == [("S01", "t1"), ("S02", "t2")]

    def test_one_call_has_one_planned_location(self, db):
        assert st.planned_locations(db, []) == [{}]


# ---------------------------------------------------------------------------
# Stage 3: states and verdict, with parity
# ---------------------------------------------------------------------------


@pytest.fixture
def states_db(db):
    """(S01,t1) present · (S01,t2) outdated (input re-saved) · (S01,t3) new
    (input added after the run) · (S02,t1) excluded · (S02,t2) present ·
    (S02,t3) missing input (no PsRaw there)."""
    _seed()
    _run()
    PsRaw.save(np.array([7.0, 8.0]), subject="S01", trial="t2")
    PsRaw.save(np.array([9.0, 9.0]), subject="S01", trial="t3")
    ex.exclude_schema("sensor fell off", db=db, subject="S02", trial="t1")
    return db


class TestLocationStates:
    def test_one_of_each(self, states_db):
        v = st.step_status(states_db, ps_scale, [PsFilt])
        states = _states(v.outputs[0])
        assert states == {
            ("S01", "t1"): st.PRESENT,
            ("S01", "t2"): st.OUTDATED,
            ("S01", "t3"): st.NEW,
            ("S02", "t1"): st.EXCLUDED,
            ("S02", "t2"): st.PRESENT,
            ("S02", "t3"): st.MISSING_INPUT,
        }
        out = {tuple(l.location.values()): l for l in v.outputs[0].locations}
        assert out[("S01", "t2")].outdated_by == st.INPUTS_CHANGED
        assert out[("S02", "t3")].missing_input == "PsRaw"
        assert out[("S02", "t1")].exclusion["reason"] == "sensor fell off"

    def test_state_counts_add_up_to_the_planned_locations(self, states_db):
        """The node's coverage bar draws these (2026-12-23)."""
        v = st.step_status(states_db, ps_scale, [PsFilt])
        assert v.state_counts == {
            st.PRESENT: 2, st.OUTDATED: 1, st.NEW: 1, st.EXCLUDED: 1, st.MISSING_INPUT: 1,
        }
        assert sum(v.state_counts.values()) == len(v.outputs[0].locations)
        assert v.to_dict()["state_counts"] == v.state_counts
        assert v.coverage_text() == "2 up to date, 1 outdated, 1 missing input, 1 new, 1 excluded"

    def test_step_view_puts_inputs_beside_outputs(self, states_db):
        from scidb.provenance.data_view import step_view

        v = st.step_status(states_db, ps_scale, [PsFilt])
        view = step_view(states_db, v)
        raw, filt = view["columns"]
        assert (raw["variable"], raw["role"]) == ("PsRaw", "input")
        assert (filt["variable"], filt["role"]) == ("PsFilt", "output")
        assert view["verdict"]["status_line"] == v.status_line()
        at = "subject=S02|trial=t3"
        assert at in view["locations"]
        assert filt["cells"][at]["state"] == st.MISSING_INPUT
        assert raw["cells"].get(at, {}).get("state") != st.PRESENT, "why it is missing, one column left"
        states = [c["state"] for c in filt["cells"].values()]
        assert {s: states.count(s) for s in set(states)} == v.state_counts

    def test_each_state_agrees_with_check_combo_state(self, states_db):
        v = st.step_status(states_db, ps_scale, [PsFilt])
        expected = {
            st.PRESENT: "up_to_date",
            st.OUTDATED: "stale",
            st.NEW: "missing",
            st.NOT_RUN: "missing",
            st.MISSING_INPUT: "missing",
        }
        for loc in v.outputs[0].locations:
            if loc.state == st.EXCLUDED:
                continue
            got = check_combo_state(ps_scale, [PsFilt], loc.location, db=states_db)
            assert got == expected[loc.state], (loc.location, loc.state, got)

    def test_needs_running_agrees_with_check_node_state(self, states_db):
        v = st.step_status(states_db, ps_scale, [PsFilt])
        node = check_node_state(ps_scale, [PsFilt], db=states_db)
        assert v.needs_running == (node["state"] == "red") is True

    def test_verdict_word_and_reasons(self, states_db):
        v = st.step_status(states_db, ps_scale, [PsFilt])
        assert v.word == st.NOT_COMPLETE
        assert [r.kind for r in v.reasons] == [st.MISSING_INPUT, st.INPUTS_CHANGED]
        assert v.new == 1 and v.excluded == 1
        assert v.chip() == "↓ 1 missing input"
        assert v.new_chip() == "＋1 new · run to include"
        assert "＋1 new to process" in v.status_line()


class TestVerdictLifecycle:
    """Resolved 5: never run, then run, then a subject added."""

    def test_not_run_then_succeeded_then_new_subject(self, db):
        _seed(subjects=("S01",))
        before = st.step_status(db, ps_scale, [PsFilt], inputs={"signal": PsRaw})
        assert before.word == st.NOT_COMPLETE
        assert [r.kind for r in before.reasons] == [st.NOT_RUN]
        assert before.needs_running
        assert check_node_state(ps_scale, [PsFilt], inputs={"signal": PsRaw}, db=db)["state"] == "red"

        _run()
        done = st.step_status(db, ps_scale, [PsFilt])
        assert done.word == st.SUCCEEDED
        assert done.present == done.counted == 2
        assert not done.needs_running
        assert check_node_state(ps_scale, [PsFilt], db=db)["state"] == "green"
        assert done.chip() == ""

        _seed(subjects=("S02",))
        later = st.step_status(db, ps_scale, [PsFilt])
        # New data never makes a finished step look broken; it needs running.
        assert later.word == st.SUCCEEDED
        assert later.new == 2
        assert later.needs_running
        assert check_node_state(ps_scale, [PsFilt], db=db)["state"] == "red"
        new_at = sorted(
            tuple(loc.location.values())
            for loc in later.outputs[0].locations if loc.state == st.NEW
        )
        assert new_at == [("S02", "t1"), ("S02", "t2")]

    def test_unresolvable_level_reads_not_run_without_counts(self, db):
        v = st.step_status(db, "never_defined_fn", ["PsFilt"])
        assert v.word == st.NOT_COMPLETE
        assert v.reasons[0].kind == st.NOT_RUN and v.reasons[0].count is None
        assert v.status_line().startswith("✕ Not complete")
        assert "0 of 0" not in v.status_line()


class TestFailedAndMissingInput:
    def test_failed_keeps_the_error_text(self, db):
        PsRaw.save(np.array([1.0]), subject="S01", trial="t1")
        PsRaw.save(np.array([9.0]), subject="S01", trial="t2")
        for_each(ps_fragile, {"signal": PsRaw}, [PsFilt], subject=[], trial=[])
        v = st.step_status(db, ps_fragile, [PsFilt])
        out = {tuple(l.location.values()): l for l in v.outputs[0].locations}
        assert out[("S01", "t2")].state == st.FAILED
        assert "too big" in (out[("S01", "t2")].error or "")
        assert v.reasons[0].kind == st.FAILED and v.chip() == "✕ 1 failed (User Code Error)"

    def test_missing_input_names_the_input(self, db):
        PsRaw.save(1.0, subject="S01", trial="t1")
        PsRaw.save(2.0, subject="S01", trial="t2")
        PsOther.save(1.0, subject="S01", trial="t1")
        for_each(ps_pair, {"a": PsRaw, "b": PsOther}, [PsBoth], subject=[], trial=[])
        v = st.step_status(db, ps_pair, [PsBoth])
        out = {tuple(l.location.values()): l for l in v.outputs[0].locations}
        assert out[("S01", "t2")].state == st.MISSING_INPUT
        assert out[("S01", "t2")].missing_input == "PsOther"
        assert not v.needs_running

    def test_scoped_exclusion_is_inherited_by_the_output(self, db):
        _seed()
        ex.exclude_schema("emg bad", db=db, variable=PsRaw, subject="S01", trial="t1")
        _run()
        v = st.step_status(db, ps_scale, [PsFilt])
        out = {tuple(l.location.values()): l for l in v.outputs[0].locations}
        loc = out[("S01", "t1")]
        assert loc.state == st.EXCLUDED
        assert loc.exclusion["inherited_from"] == "PsRaw"
        assert "inherited from PsRaw" in loc.detail
        assert v.word == st.SUCCEEDED and v.chip() == "⊘ 1 excluded"


class TestCodeChanged:
    def test_an_edited_function_reads_code_changed(self, db):
        _seed(subjects=("S01",))
        _run()

        def ps_scale_v2(signal):
            return signal * 3.0

        ps_scale_v2.__name__ = "ps_scale"
        v = st.step_status(db, ps_scale_v2, [PsFilt])
        assert {l.state for l in v.outputs[0].locations} == {st.OUTDATED}
        assert v.reasons[0].kind == st.CODE_CHANGED
        assert v.chip().startswith("✎ code changed")
        assert v.needs_running == (check_node_state(ps_scale_v2, [PsFilt], db=db)["state"] == "red")

    def test_an_edited_upstream_function_outdates_everything_made_from_it(self, db):
        # The invariant (2026-12-12): nothing reads current while what it was
        # made from is outdated. ps_scale -> PsOut -> ps_end -> PsBoth -> ps_end2.
        _seed(subjects=("S01",))
        _run(ps_scale, {"signal": PsRaw}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])

        def ps_scale_v2(signal):
            return signal * 3.0

        ps_scale_v2.__name__ = "ps_scale"
        same = {"ps_scale": ps_scale, "ps_end": ps_end}
        edited = {"ps_scale": ps_scale_v2, "ps_end": ps_end}

        before = st.step_status(db, "ps_end", [PsBoth], fn_registry=same)
        assert {l.state for l in before.outputs[0].locations} == {st.PRESENT}

        up = st.step_status(db, "ps_scale", [PsOut], fn_registry=edited)
        assert {l.state for l in up.outputs[0].locations} == {st.OUTDATED}
        down = st.step_status(db, "ps_end", [PsBoth], fn_registry=edited)
        locs = down.outputs[0].locations
        assert {l.state for l in locs} == {st.OUTDATED}
        assert {l.outdated_by for l in locs} == {st.INPUTS_CHANGED}
        assert all("ps_scale" in l.detail and "again first" in l.detail for l in locs)
        assert down.needs_running
        # The data view's column reads the same verdict.
        column = st.location_status(db, "PsBoth", fn_registry=edited)
        assert {l.state for l in column.locations} == {st.OUTDATED}

    def test_an_upstream_function_the_registry_lacks_is_not_judged(self, db):
        _seed(subjects=("S01",))
        _run(ps_scale, {"signal": PsRaw}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])
        v = st.step_status(db, "ps_end", [PsBoth], fn_registry={"ps_end": ps_end})
        assert {l.state for l in v.outputs[0].locations} == {st.PRESENT}


# ---------------------------------------------------------------------------
# Node colour vs status chip (plan-duckdb-owned-state C3 / G4)
# ---------------------------------------------------------------------------

_FLAKY = {"boom": False}


def ps_flaky(signal):
    if _FLAKY["boom"]:
        raise ValueError("boom")
    return signal


def ps_gain(signal, k):
    return signal * k


def ps_end(m):
    return m + 1.0


def ps_load(filepath):
    with open(filepath) as fh:
        return float(fh.read())


def _both(db, fn, outputs, **kw) -> tuple[bool, bool]:
    """(node colour is red, step_status.needs_running), same arguments."""
    node = check_node_state(fn, outputs, db=db, **kw)
    v = st.step_status(db, fn, outputs, **kw)
    return node["state"] == "red", v.needs_running


def _loader_files(root, pairs):
    for s, t in pairs:
        (root / s).mkdir(parents=True, exist_ok=True)
        (root / s / f"{t}.txt").write_text("1.0")
    from scifor import PathInput

    return PathInput("{subject}/{trial}.txt", root_folder=str(root), name="{subject}/{trial}.txt")


class TestNodeColourAgreesWithChip:
    """Cases where ``check_node_state`` (the colour) and ``step_status``
    (the chip's ``needs_running``) must give the same answer."""

    def test_all_run(self, db):
        _seed()
        _run()
        assert _both(db, ps_scale, [PsFilt]) == (False, False)

    def test_exclusion_added_after_the_run(self, db):
        _seed()
        _run()
        ex.exclude_schema("bad", db=db, subject="S01", trial="t1")
        assert _both(db, ps_scale, [PsFilt]) == (False, False)

    def test_variants_scoped_by_call_id(self, db):
        from scidb.provenance import query as pq

        _seed()
        _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsFilt], subject=["S01"], trial=[])
        got = {}
        for c in pq.function_variant_configs(db._duck, "ps_gain"):
            cid = pq.config_call_id("ps_gain", c)
            got[c["constants"]["k"]] = _both(db, ps_gain, [PsFilt], call_id=cid)
        assert got == {1.0: (False, False), 2.0: (True, True)}

    def test_an_input_that_gained_a_version(self, db):
        """v0.4.71's CI: the step below a new Parameter value stayed ✅. The new
        version replaces nothing, so no record it read was superseded."""
        _seed()
        _run(ps_gain, {"signal": PsRaw, "k": 1.0}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])
        assert _both(db, ps_end, [PsBoth]) == (False, False)
        for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsOut], subject=["S01"], trial=["t1"])
        assert _both(db, ps_end, [PsBoth]) == (True, True)
        v = st.step_status(db, ps_end, [PsBoth])
        assert _states(v.outputs[0])[("S01", "t1")] == st.OUTDATED
        assert _states(v.outputs[0])[("S01", "t2")] == st.PRESENT
        _run(ps_end, {"m": PsOut}, [PsBoth])
        assert _both(db, ps_end, [PsBoth]) == (False, False)

    def test_an_input_with_two_versions_both_read(self, db):
        _seed()
        for k in (1.0, 2.0):
            _run(ps_gain, {"signal": PsRaw, "k": k}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])
        assert _both(db, ps_end, [PsBoth]) == (False, False)

    def test_distributed_missing_trial_needs_no_run(self, db):
        PsRaw.save(np.arange(2.0), subject="S01")
        for_each(ps_rows, {"signal": PsRaw}, [PsFilt], subject=["S01"], distribute="trial")
        for i in range(1, 4):
            PsOther.save(np.array([1.0]), subject="S01", trial=str(i))
        assert _both(db, ps_rows, [PsFilt]) == (False, False)

    def test_a_hand_save_upstream_then_a_rerun(self, db):
        """v0.4.71's CI (TestAfterOneChange): the step below re-ran on the hand
        save, and its result from the replaced value stays as another version.
        A run cannot remove it, so it may not ask for one."""
        _seed()
        _run(ps_scale, {"signal": PsRaw}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])
        PsOut.save(np.array([42.0, 42.0]), subject="S01", trial="t1")
        assert _both(db, ps_end, [PsBoth])[1] is True
        _run(ps_end, {"m": PsOut}, [PsBoth])
        assert _both(db, ps_end, [PsBoth])[1] is False

    def test_loader_with_uneven_files(self, db, tmp_path):
        """S02 has no t2 on disk, so nothing is owed there (v0.4.71's CI: the
        loader was red right after a run that loaded every file)."""
        from scidb.provenance.state import clear_discovery_cache

        clear_discovery_cache()
        root = tmp_path / "files"
        pi = _loader_files(root, [("S01", "t1"), ("S01", "t2"), ("S02", "t1")])
        for_each(ps_load, {"filepath": pi}, [PsOut], subject=[], trial=[])
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (False, False)
        v = st.step_status(db, ps_load, [PsOut], inputs={"filepath": pi})
        assert _states(v.outputs[0])[("S02", "t2")] == st.MISSING_INPUT
        # The file arrives: now it is owed.
        _loader_files(root, [("S02", "t2")])
        clear_discovery_cache()
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (True, True)
        for_each(ps_load, {"filepath": pi}, [PsOut], subject=[], trial=[])
        clear_discovery_cache()
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (False, False)

    def test_unreachable_files_read_cant_tell(self, db, tmp_path):
        """A disconnected drive must not be reported as "no file" (found on a
        real project, 2026-12-21), nor turn the loader red."""
        import shutil

        from scidb.provenance.state import clear_discovery_cache

        def gap():
            clear_discovery_cache()
            v = st.step_status(db, ps_load, [PsOut], inputs={"filepath": pi})
            return next(l for l in v.outputs[0].locations if l.location == {"subject": "S02", "trial": "t2"})

        root = tmp_path / "files"
        pi = _loader_files(root, [("S01", "t1"), ("S01", "t2"), ("S02", "t1")])
        for_each(ps_load, {"filepath": pi}, [PsOut], subject=[], trial=[])
        assert gap().detail == "no file to load here"
        shutil.rmtree(root)
        assert gap().state == st.MISSING_INPUT
        assert "can't tell" in gap().detail
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (False, False)

    def test_loader_fully_loaded(self, db, tmp_path):
        from scidb.provenance.state import clear_discovery_cache

        clear_discovery_cache()
        pi = _loader_files(tmp_path / "files", [("S01", "t1"), ("S01", "t2")])
        for_each(ps_load, {"filepath": pi}, [PsOut], subject=["S01"], trial=["t1", "t2"])
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (False, False)

    def test_missing_input_needs_no_run(self, db):
        PsRaw.save(1.0, subject="S01", trial="t1")
        PsRaw.save(2.0, subject="S01", trial="t2")
        PsOther.save(1.0, subject="S01", trial="t1")
        for_each(ps_pair, {"a": PsRaw, "b": PsOther}, [PsBoth], subject=[], trial=[])
        assert _both(db, ps_pair, [PsBoth]) == (False, False)

    def test_never_run(self, db):
        assert _both(db, ps_scale, [PsFilt], inputs={"signal": PsRaw}) == (True, True)
        _seed()
        assert _both(db, ps_scale, [PsFilt], inputs={"signal": PsRaw}) == (True, True)

    def test_states_fixture(self, states_db):
        assert _both(states_db, ps_scale, [PsFilt]) == (True, True)

    def test_unscoped_variants_one_partial(self, db):
        _seed()
        _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsFilt], subject=["S01"], trial=[])
        assert _both(db, ps_gain, [PsFilt]) == (True, True)

    def test_loader_with_an_unloaded_file_on_disk(self, db, tmp_path):
        from scidb.provenance.state import clear_discovery_cache

        root = tmp_path / "files"
        pi = _loader_files(root, [("S01", "t1"), ("S01", "t2")])
        for_each(ps_load, {"filepath": pi}, [PsOut], subject=["S01"], trial=["t1", "t2"])
        _loader_files(root, [("S02", "t1")])
        clear_discovery_cache()
        assert _both(db, ps_load, [PsOut], inputs={"filepath": pi}) == (True, True)


class TestOneInstance:
    """A step is judged on its OWN runs (user's rule, 2026-12-21). By name and
    output alone, an instance that had never run read "succeeded" from another
    instance's records."""

    def _sites(self, db, fn="ps_gain"):
        from scidb.provenance import query as pq

        return {
            (c["input_types"].get("signal"), c["constants"].get("k")): pq.config_call_id(fn, c)
            for c in pq.function_variant_configs(db._duck, fn)
        }

    def _judge(self, db, cls, call_id, fn=ps_gain):
        return st.step_status(db, fn, [PsFilt], call_id=call_id, inputs={"signal": cls})

    def _two(self, second_trials=("t1", "t2")):
        """ps_gain reading PsRaw everywhere, and reading PsOther for some."""
        _seed(), _seed(cls=PsOther, value=5.0)
        _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        for_each(ps_gain, {"signal": PsOther, "k": 1.0}, [PsFilt],
                 subject=["S01", "S02"], trial=list(second_trials))

    def test_an_instance_that_never_ran_is_not_run(self, db):
        _seed(), _seed(cls=PsOther, value=5.0)
        _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        ran = self._judge(db, PsRaw, set(self._sites(db).values()))
        never = self._judge(db, PsOther, ())
        assert (ran.word, ran.needs_running) == (st.SUCCEEDED, False)
        assert (never.word, never.needs_running) == (st.NOT_COMPLETE, True)
        assert _states(never.outputs[0]) == {
            (s, t): st.NOT_RUN for s in ("S01", "S02") for t in ("t1", "t2")
        }

    def test_each_instance_counts_its_own_locations(self, db):
        self._two(second_trials=("t1",))
        sites = self._sites(db)
        a = self._judge(db, PsRaw, sites["PsRaw", 1.0])
        b = self._judge(db, PsOther, [sites["PsOther", 1.0]])
        assert (a.present, a.counted, a.needs_running) == (4, 4, False)
        assert (b.present, b.counted, b.needs_running) == (2, 4, True)

    def test_running_one_instance_never_reddens_the_other(self, db):
        """Same constants, same output, same locations: one variant to a load,
        so each save replaces the other's. Each has still done its work."""
        self._two()
        a_site, b_site = (self._sites(db)[k, 1.0] for k in ("PsRaw", "PsOther"))
        for _ in range(2):
            a, b = self._judge(db, PsRaw, a_site), self._judge(db, PsOther, b_site)
            assert not a.needs_running and not b.needs_running
            _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        assert any("saved over by another ps_gain" in n for n in a.notes + b.notes)
        # A hand save is nobody's run: the step's own result is gone.
        PsFilt.save(np.array([9.0, 9.0]), subject="S01", trial="t1")
        assert self._judge(db, PsRaw, a_site).needs_running

    def test_same_inputs_different_parameter_values(self, db):
        _seed()
        _run(ps_gain, {"signal": PsRaw, "k": 20.0})
        for_each(ps_gain, {"signal": PsRaw, "k": 30.0}, [PsFilt], subject=["S01"], trial=[])
        sites = self._sites(db)
        assert not self._judge(db, PsRaw, sites["PsRaw", 20.0]).needs_running
        assert self._judge(db, PsRaw, sites["PsRaw", 30.0]).needs_running
        # One node holding both values: the partly run one is not hidden.
        both = self._judge(db, PsRaw, sites.values())
        assert both.needs_running
        assert _states(both.outputs[0])["S02", "t1"] == st.NOT_RUN
        assert "1 of 2" in {l.location["subject"]: l.detail for l in both.outputs[0].locations}["S02"]

    def test_a_value_is_not_expected_where_its_own_input_has_no_data(self, db):
        _seed(), _seed(subjects=("S01",), cls=PsOther, value=5.0)
        _run(ps_gain, {"signal": PsRaw, "k": 1.0})
        _run(ps_gain, {"signal": PsOther, "k": 1.0})
        v = st.step_status(db, ps_gain, [PsFilt])
        assert (v.word, v.needs_running) == (st.SUCCEEDED, False)

    def test_an_edit_outdates_every_instance(self, db):
        self._two()

        def ps_gain(signal, k):
            return signal * k + 1.0

        for (cls, _k), site in self._sites(db).items():
            v = self._judge(db, {"PsRaw": PsRaw, "PsOther": PsOther}[cls], site, fn=ps_gain)
            assert [r.kind for r in v.reasons] == [st.CODE_CHANGED]

    @pytest.mark.parametrize("saved_before", [True, False])
    def test_a_failure_belongs_to_the_instance_that_failed(self, db, saved_before):
        _seed(), _seed(cls=PsOther, value=5.0)
        _run(ps_flaky)
        if saved_before:
            _run(ps_flaky, {"signal": PsOther})
        _FLAKY["boom"] = True
        try:
            _run(ps_flaky, {"signal": PsOther}, skip_computed=False)
        finally:
            _FLAKY["boom"] = False
        sites = self._sites(db, "ps_flaky")
        a = self._judge(db, PsRaw, sites["PsRaw", None], fn=ps_flaky)
        b = self._judge(db, PsOther, [sites["PsOther", None]] if saved_before else (), fn=ps_flaky)
        assert (a.word, a.needs_running) == (st.SUCCEEDED, False)
        assert [r.kind for r in b.reasons] == [st.FAILED]

    def test_a_loaders_unloaded_file_is_new(self, db, tmp_path):
        from scidb.provenance.state import clear_discovery_cache

        root = tmp_path / "files"
        pi = _loader_files(root, [("S01", "t1")])
        _run(ps_load, {"filepath": pi}, [PsOut])
        _loader_files(root, [("S02", "t1")])
        clear_discovery_cache()
        v = st.step_status(db, ps_load, [PsOut], inputs={"filepath": pi})
        assert _states(v.outputs[0]) == {("S01", "t1"): st.PRESENT, ("S02", "t1"): st.NEW}
        assert (v.word, v.new, v.needs_running) == (st.SUCCEEDED, 1, True)
        ex.exclude_schema("not wanted", db=db, subject="S02", trial="t1")
        clear_discovery_cache()
        assert not st.step_status(db, ps_load, [PsOut], inputs={"filepath": pi}).needs_running


def _change_added_value(chain):
    chain.gains.append(2.0)
    chain.run_gain()


def _change_added_value_at_one_location(chain):
    for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsOut], subject=["S01"], trial=["t1"])
    chain.gains.append(2.0)


def _change_raw_resaved(chain):
    PsRaw.save(np.array([5.0, 6.0]), subject="S01", trial="t1")


def _change_raw_resaved_and_first_step_run(chain):
    _change_raw_resaved(chain)
    chain.run_gain()


def _change_raw_at_a_new_location(chain):
    _seed(subjects=("S03",))


def _change_new_location_reached_the_first_step(chain):
    _change_raw_at_a_new_location(chain)
    chain.run_gain()


def _change_middle_saved_by_hand(chain):
    PsOut.save(np.array([42.0, 42.0]), subject="S01", trial="t1")


def _change_middle_made_by_another_function(chain):
    _run(ps_scale, {"signal": PsRaw}, [PsOut])


class TestAfterOneChange:
    """Run a three-step chain, change one thing, and ask of EVERY step whether
    it needs running: the verdict (which colours the canvas) may not say no
    where ``check_node_state`` says yes, unless a step above it says yes.
    Then run the chain and both say no.

    The canvas moved from the one check to the other in v0.4.71 with only their
    known differences compared; an input that gained a version was missed.
    """

    class Chain:
        def __init__(self):
            self.gains = [1.0]

        def run_gain(self):
            for k in self.gains:
                _run(ps_gain, {"signal": PsRaw, "k": k}, [PsOut])

        def run(self):
            self.run_gain()
            _run(ps_end, {"m": PsOut}, [PsBoth])
            _run(ps_scale, {"signal": PsBoth}, [PsFilt])

    STEPS = ((ps_gain, PsOut), (ps_end, PsBoth), (ps_scale, PsFilt))

    @pytest.mark.parametrize("change", [
        _change_added_value, _change_added_value_at_one_location,
        _change_raw_resaved, _change_raw_resaved_and_first_step_run,
        _change_raw_at_a_new_location, _change_new_location_reached_the_first_step,
        _change_middle_saved_by_hand, _change_middle_made_by_another_function,
    ], ids=lambda f: f.__name__.removeprefix("_change_"))
    def test_no_step_reads_up_to_date_that_is_not(self, db, change):
        _seed()
        chain = self.Chain()
        chain.run()
        assert [_both(db, fn, [out]) for fn, out in self.STEPS] == [(False, False)] * 3
        change(chain)
        answers = {fn.__name__: _both(db, fn, [out]) for fn, out in self.STEPS}
        above = False
        for name, (old, new) in answers.items():
            assert new or above or not old, f"{name} reads up to date: {answers}"
            above = above or new
        assert above, f"nothing needs running after the change: {answers}"
        chain.run()
        after = {fn.__name__: _both(db, fn, [out])[1] for fn, out in self.STEPS[1:]}
        assert not any(after.values()), after


class TestNodeColourDivergesFromChip:
    """Where ``check_node_state`` and the step verdict differ, pinned.

    The canvas colour follows the verdict (2026-12-21), so none of this shows
    on a canvas any more. ``check_node_state`` still answers ``Pipeline.plan``
    and scripts. Each test asserts ``(its state is red, needs_running)``, so a
    change to either side is made on purpose.
    """

    def test_input_at_a_location_excluded_before_the_run(self, db):
        # Colour ignores exclusions: the excluded input location is an
        # expected invocation that never ran -> red forever.
        _seed()
        ex.exclude_schema("bad", db=db, subject="S01", trial="t1")
        _run()
        assert _both(db, ps_scale, [PsFilt]) == (True, False)

    def test_input_scoped_exclusion_before_the_run(self, db):
        _seed()
        ex.exclude_schema("bad", db=db, variable=PsRaw, subject="S01", trial="t1")
        _run()
        assert _both(db, ps_scale, [PsFilt]) == (True, False)

    def test_failed_rerun_keeps_older_record(self, db):
        # Colour: the expected invocation is still present. Status: the
        # newest outcome here is a failure newer than the record -> ✕.
        _seed()
        _run(ps_flaky)
        _FLAKY["boom"] = True
        try:
            for_each(ps_flaky, {"signal": PsRaw}, [PsFilt], subject=["S01"], trial=["t1"],
                     skip_computed=False)
        finally:
            _FLAKY["boom"] = False
        assert _both(db, ps_flaky, [PsFilt]) == (False, True)

    def test_grandparent_input_resaved(self, db):
        # Colour predicts from DIRECT inputs only; status walks the whole
        # upstream closure (changed_inputs) -> ↻ inputs changed.
        _seed()
        _run(ps_scale, {"signal": PsRaw}, [PsOut])
        _run(ps_end, {"m": PsOut}, [PsBoth])
        PsRaw.save(np.array([5.0, 6.0]), subject="S01", trial="t1")
        assert _both(db, ps_end, [PsBoth]) == (False, True)

    def test_hand_save_replaces_one_output(self, db):
        # Colour: the invocation's output row is still there. Status: the
        # current record is the hand save, not this step's -> ○ not run.
        _seed()
        _run()
        PsFilt.save(np.array([42.0, 42.0]), subject="S01", trial="t1")
        assert _both(db, ps_scale, [PsFilt]) == (False, True)



# ---------------------------------------------------------------------------
# Stage 4: findings, outdated flag, what's new
# ---------------------------------------------------------------------------


def ps_nan(signal):
    out = np.asarray(signal, dtype=float).copy()
    if out[0] > 5:
        out[1] = np.nan
    return out


def ps_all_nan(signal):
    return np.full(3, np.nan)


def ps_mean(signal):
    return float(np.mean(signal))


class TestFindings:
    def test_an_odd_result_is_stored_and_is_no_warning(self, db):
        """Odd results are not shown for now (user, 2026-12-24)."""
        PsRaw.save(np.array([1.0, 2.0]), subject="S01", trial="t1")
        PsRaw.save(np.array([9.0, 2.0]), subject="S01", trial="t2")
        for_each(ps_nan, {"signal": PsRaw}, [PsFilt], subject=[], trial=[])
        rid = PsFilt.load(subject="S01", trial="t2").record_id
        assert fnd.findings_for_records(db, [rid])[rid][0]["kind"] == fnd.NAN_INTRODUCED
        v = st.step_status(db, ps_nan, [PsFilt])
        assert [loc.state for loc in v.outputs[0].locations] == [st.PRESENT, st.PRESENT]
        assert (v.word, v.chip()) == (st.SUCCEEDED, "")

    def test_a_key_in_the_plural(self):
        assert [st._plural(k) for k in ("subject", "class", "study", "day")] == ["subjects", "classes", "studies", "days"]

    def test_all_nan(self, db):
        PsRaw.save(np.array([1.0]), subject="S01", trial="t1")
        for_each(ps_all_nan, {"signal": PsRaw}, [PsFilt], subject=[], trial=[])
        rid = PsFilt.load(subject="S01", trial="t1").record_id
        kinds = [f["kind"] for f in fnd.findings_for_records(db, [rid])[rid]]
        assert kinds == [fnd.ALL_NAN]

    def test_findings_of_before_a_clear_do_not_come_back(self, db):
        """scistack-debug.log 2026-12-17: 52 false "all NaN" findings. The
        same content saved again after a clear has the same record id; its
        old findings are history, like the failures of before the clear."""
        from scidb.store.clear_data import clear_data

        PsRaw.save(np.array([1.0, 2.0]), subject="S01", trial="t1")
        for_each(ps_scale, {"signal": PsRaw}, [PsFilt], subject=[], trial=[])
        rid = PsFilt.load(subject="S01", trial="t1").record_id
        stale = fnd.Finding("PsFilt", rid, {"subject": "S01", "trial": "t1"}, fnd.ALL_NAN, "PsFilt is all NaN here")
        fnd.write_findings(db, "ps_scale", ["PsFilt"], [stale], "run-before-the-clear")
        assert [f["kind"] for f in fnd.findings_for_records(db, [rid])[rid]] == [fnd.ALL_NAN]

        clear_data(db, "debugging")
        PsRaw.save(np.array([1.0, 2.0]), subject="S01", trial="t1")
        for_each(ps_scale, {"signal": PsRaw}, [PsFilt], subject=[], trial=[])
        assert PsFilt.load(subject="S01", trial="t1").record_id == rid, "the same content is the same record"
        assert fnd.findings_for_records(db, [rid]) == {}

    def test_outlier_across_siblings(self, db):
        for i in range(10):
            PsRaw.save(np.array([1.0 + 0.01 * i]), subject=f"S{i:02d}", trial="t1")
        PsRaw.save(np.array([500.0]), subject="S99", trial="t1")
        for_each(ps_mean, {"signal": PsRaw}, [PsOut], subject=[], trial=[])
        rid = PsOut.load(subject="S99", trial="t1").record_id
        assert [f["kind"] for f in fnd.findings_for_records(db, [rid]).get(rid, [])] == [fnd.OUTLIER]

    def test_healthy_records_write_nothing(self, db):
        _seed(subjects=("S01",))
        _run()
        n = db._duck.fetchone("SELECT COUNT(*) FROM _run_outcome WHERE outcome = 'finding'")[0]
        assert n == 0

    def test_check_saved_does_not_write(self, db):
        found = fnd.check_saved(db, [fnd.SavedOutput("PsFilt", "r1", {"subject": "S01"}, np.array([]))])
        assert [f.kind for f in found] == [fnd.EMPTY]
        assert db._duck.fetchone("SELECT COUNT(*) FROM _run_outcome")[0] == 0


class TestOutdatedFlag:
    def test_card_made_by_old_code_is_outdated(self, db):
        from scidb.inspect.variant_cards import outdated_cleanup, variant_outdated

        _seed(subjects=("S01",))
        _run()

        def ps_scale_v2(signal):
            return signal * 3.0

        ps_scale_v2.__name__ = "ps_scale"
        rows = variant_outdated(db, "PsFilt", {"ps_scale": ps_scale_v2})
        assert [r["outdated"] for r in rows] == [True]
        assert "current code is ps_scale" in rows[0]["text"]
        assert [r["outdated"] for r in variant_outdated(db, "PsFilt", {"ps_scale": ps_scale})] == [False]
        assert [r["outdated"] for r in variant_outdated(db, "PsFilt")] == [None]

        plan = outdated_cleanup(db, {"ps_scale": ps_scale_v2})
        (cand,) = plan["candidates"]
        assert cand["variable"] == "PsFilt" and cand["records"] == 2
        assert cand["warn"] and not cand["ticked"], "the only variant is the default: say so"

    def test_cleanup_refuses_a_variant_that_is_no_longer_outdated(self, db):
        """"Clean up outdated…" listed V1 as outdated (code edited); the edit
        was then reverted, so V1 is current again. Until 2026-12-20 the delete
        compared the database with itself and deleted V1 anyway
        (.claude/plan-gui-state-one-owner.md, stage 1)."""
        from scidb.inspect.mutate import Mutator
        from scidb.inspect.variant_cards import outdated_cleanup

        _seed(subjects=("S01",))
        _run()

        def ps_scale_v2(signal):
            return signal * 3.0

        ps_scale_v2.__name__ = "ps_scale"
        (cand,) = outdated_cleanup(db, {"ps_scale": ps_scale_v2})["candidates"]

        with pytest.raises(ValueError, match=r"V1 of PsFilt is no longer outdated"):
            Mutator(db).delete_outdated([cand["target"]], "cleanup", {"ps_scale": ps_scale})
        assert PsFilt.load(subject="S01", trial="t1") is not None, "nothing was deleted"

        # Still outdated at delete time: deleted, in one call.
        result = Mutator(db).delete_outdated([cand["target"]], "cleanup", {"ps_scale": ps_scale_v2})
        assert result.operation == "delete_variant"
        assert result.extra["by_variable"] == {"PsFilt": 2}

    def test_cards_handed_in_give_the_same_answer(self, db):
        """The canvas build hands in the cards it built for current_variants
        rather than building them twice (2026-12-08); the flag must not depend
        on which way the cards came."""
        from scidb.inspect.variant_cards import build_variant_cards, variant_outdated

        _seed(subjects=("S01",))
        _run()

        def ps_scale_v2(signal):
            return signal * 3.0

        ps_scale_v2.__name__ = "ps_scale"
        for registry in ({"ps_scale": ps_scale_v2}, {"ps_scale": ps_scale}, None):
            cards = build_variant_cards(db, "PsFilt", include_runs=False, detail=False)
            assert variant_outdated(db, "PsFilt", registry, cards=cards) == variant_outdated(
                db, "PsFilt", registry
            )


# ---------------------------------------------------------------------------
# Stage 5: per-location delete
# ---------------------------------------------------------------------------


class TestDeleteAtLocations:
    def test_a_location_selection_restricts_the_seed_records(self, db):
        from scidb.store.variant_delete import delete_plan, delete_variant

        _seed()
        _run()
        full = delete_plan(db, [{"variable": "PsFilt"}])
        here = delete_plan(db, [{"variable": "PsFilt", "locations": {"include": [[["subject", "S01"]]]}}])
        assert full.seed_by_variable == {"PsFilt": 4}
        assert here.seed_by_variable == {"PsFilt": 2}
        delete_variant(db, here.targets, "erroneous", expect_fingerprint=here.fingerprint)
        assert PsFilt.load(subject="S02", trial="t1") is not None
        with pytest.raises(Exception):
            PsFilt.load(subject="S01", trial="t1")


# ---------------------------------------------------------------------------
# Stage 9: Try on… (nothing written, not even _run_summary)
# ---------------------------------------------------------------------------


def ps_noisy(signal):
    print("hello from the function")
    return np.asarray(signal, dtype=float) * 2.0


class TestTry:
    def test_try_returns_outputs_and_writes_nothing(self, db):
        from scidb.run.try_step import try_step

        _seed(subjects=("S01",))
        n_records = db._duck.fetchone("SELECT COUNT(*) FROM _record")[0]
        res = try_step(
            ps_noisy, {"signal": PsRaw}, [PsFilt], db=db,
            locations={"include": [[["subject", "S01"], ["trial", "t1"]]]},
            subject=[], trial=[],
        )
        assert res.total_rows == 1
        assert res.rows[0]["location"] == {"subject": "S01", "trial": "t1"}
        assert res.rows[0]["outputs"]["PsFilt"]["shape_text"] == "2"
        assert "hello from the function" in res.printed
        assert db._duck.fetchone("SELECT COUNT(*) FROM _record")[0] == n_records
        assert db._duck.fetchone("SELECT COUNT(*) FROM _run_summary")[0] == 0
        assert db._duck.fetchone("SELECT COUNT(*) FROM _run_outcome")[0] == 0

    def test_try_computes_findings_without_storing_them(self, db):
        from scidb.run.try_step import try_step

        PsRaw.save(np.array([1.0]), subject="S01", trial="t1")
        res = try_step(ps_all_nan, {"signal": PsRaw}, [PsFilt], db=db, subject=[], trial=[])
        assert [f["kind"] for f in res.findings] == [fnd.ALL_NAN]
        assert db._duck.fetchone("SELECT COUNT(*) FROM _run_outcome")[0] == 0


# ---------------------------------------------------------------------------
# CLI: one ``status`` subcommand owns the name (overview, or a step verdict)
# ---------------------------------------------------------------------------


class TestStatusCli:
    """Regression: a second ``status`` subparser for the verdict collided with
    the overview (``conflicting subparser: status``) and broke every CLI
    command, since the parser is built whole. One subcommand, two forms."""

    def test_the_parser_builds_with_both_forms(self):
        from scidb.inspect.cli import build_parser

        build_parser()  # raised argparse.ArgumentError before the fix

    def test_bare_status_is_the_overview_and_fn_is_the_verdict(self, db, tmp_path, capsys):
        import json

        from scidb.inspect.cli import main

        _seed(subjects=("S01",))
        _run()
        db.close()
        path = str(tmp_path / "ps.duckdb")

        assert main(["--db", path, "status", "--json"]) == 0
        overview = json.loads(capsys.readouterr().out)
        assert "n_records" in overview

        assert main(["--db", path, "status", "ps_scale", "--json"]) == 0
        verdict = json.loads(capsys.readouterr().out)
        assert verdict["function_name"] == "ps_scale"

        assert main(["--db", path, "status", "ps_scale"]) == 0
        assert capsys.readouterr().out.startswith("ps_scale: ")


def ps_gain(signal, k):
    return signal * k


def _sig_text(selection):
    from scidb.run.bindings import variant_signature

    return variant_signature(selection)


class TestDataViewVariants:
    """The data view focused on one variable is variant-aware
    (scidb.provenance.data_view._variant_choice; user decision 2026-12-02)."""

    def test_choices_pooled_by_default_with_two_current_variants_and_one_on_request(self, db):
        from scidb.provenance.data_view import data_view

        _seed(subjects=("S01",), trials=("t1", "t2"))
        for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsFilt], subject=[], trial=[])
        for_each(ps_gain, {"signal": PsRaw, "k": 3.0}, [PsFilt], subject=[], trial=["t1"])
        view = data_view(db, ["PsFilt"])
        v = view["variant"]
        assert [c["ordinal"] for c in v["choices"]] == [1, 2]
        assert all(c["label"].startswith(f"V{c['ordinal']}") for c in v["choices"])
        assert v["selected"] is None, "two current variants (no pin): pooled"

        v2 = v["choices"][1]
        focused = data_view(db, ["PsFilt"], variants={"PsFilt": v2["selection"]})
        assert focused["variant"]["selected_card_id"] == v2["card_id"]
        (col,) = focused["columns"]
        present = {k for k, c in col["cells"].items() if c["state"] == st.PRESENT}
        assert present == {"subject=S01|trial=t1"}, "V2 (k=3) was only run at t1"
        assert focused["variant"]["run"]["function_name"] == "ps_gain"

        pooled = data_view(db, ["PsFilt"], variants={"PsFilt": {}})
        assert pooled["variant"]["selected"] is None

    def test_a_selection_asked_back_over_the_wire_still_names_its_card(self, db):
        """Regression: the GUI sends a card's selection back through the
        browser's JSON, which writes k=3.0 as 3. Matched by signature text,
        no card was found and the picker snapped back to pooled."""
        from scidb.provenance.data_view import data_view

        _seed(subjects=("S01",), trials=("t1", "t2"))
        for_each(ps_gain, {"signal": PsRaw, "k": 2.0}, [PsFilt], subject=[], trial=[])
        for_each(ps_gain, {"signal": PsRaw, "k": 3.0}, [PsFilt], subject=[], trial=["t1"])
        v2 = data_view(db, ["PsFilt"])["variant"]["choices"][1]
        # What JSON.stringify sends for {k: 3.0}: the float as an int.
        wire = {k: (int(v) if isinstance(v, float) and v.is_integer() else v) for k, v in v2["selection"].items()}
        assert _sig_text(wire) != _sig_text(v2["selection"]), "the fixture must exercise the float->int rewrite"
        focused = data_view(db, ["PsFilt"], variants={"PsFilt": wire})
        assert focused["variant"]["selected_card_id"] == v2["card_id"]
        assert focused["variant"]["selected"] == v2["selection"], "the card's own (Python) selection is used"
        (col,) = focused["columns"]
        present = {k for k, c in col["cells"].items() if c["state"] == st.PRESENT}
        assert present == {"subject=S01|trial=t1"}

    def test_full_view_has_no_variant_picker(self, db):
        from scidb.provenance.data_view import data_view

        _seed(subjects=("S01",), trials=("t1",))
        _run()
        assert data_view(db)["variant"] is None


def ps_split(signal):
    """One call per subject whose rows ``distribute`` saves one per trial."""
    return np.array([[1.0, 2.0], [3.0, 4.0]])


class TestDataViewSavedLevel:
    """The data view lists data where it is SAVED, not where the step runs.

    The bug (2026-12-06, ``loadGaitRiteOneFile``): run per subject/session
    with ``distribute=True``, it saved 10 trials, but the Data view showed
    one cell at subject=1/session=1, the run's location, with every trial
    folded in. That is right for a run record, wrong for a data view.
    """

    def _distributed(self, db):
        for s in ("S01", "S02"):
            PsRaw.save(np.array([1.0, 2.0]), subject=s)
        for_each(ps_split, {"signal": PsRaw}, [PsFilt], subject=["S01"], distribute="trial")

    def test_a_distributed_output_has_one_row_per_saved_trial(self, db):
        from scidb.provenance.data_view import data_view

        self._distributed(db)
        view = data_view(db, ["PsFilt"])
        (col,) = view["columns"]
        assert col["keys"] == ["subject", "trial"], "the keys its records carry"
        assert col["run_keys"] == ["subject"], "the keys the step runs at"
        s01 = {k: c for k, c in col["cells"].items() if k.startswith("subject=S01|")}
        assert len(s01) == 2, col["cells"]
        assert all(c["state"] == st.PRESENT and len(c["record_ids"]) == 1 for c in s01.values())
        assert col["cells"]["subject=S02|trial=(all)"]["state"] == st.NOT_RUN
        assert sorted(view["locations"]) == sorted(col["cells"]), "focused rows are the cells"
        assert col["footer"] == "2/3", "the footer counts the rows: 2 saved trials + S02 not run"

    def test_the_full_view_shows_each_trial_its_own_cell(self, db):
        from scidb.provenance.data_view import data_view

        self._distributed(db)
        view = data_view(db)
        col = next(c for c in view["columns"] if c["variable"] == "PsFilt")
        trial_rows = [k for k in view["locations"] if k.startswith("subject=S01|trial=")]
        assert len(trial_rows) == 2
        assert all(r in col["cells"] for r in trial_rows)
        assert len({col["cells"][r]["record_ids"][0] for r in trial_rows}) == 2
        focused = data_view(db, ["PsFilt"])
        assert set(focused["locations"]) <= set(view["locations"]), \
            "the full view lists what the focused view lists, the not-run (all) row included (2026-12-08)"

    def test_a_step_that_saves_where_it_runs_is_unchanged(self, db):
        from scidb.provenance.data_view import data_view

        _seed()
        _run()
        (col,) = data_view(db, ["PsFilt"])["columns"]
        assert col["keys"] == col["run_keys"] == ["subject", "trial"]
        assert len(col["cells"]) == 4


def ps_rows(signal):
    """One call per subject; ``distribute`` saves one record per row (trial)."""
    return np.ones((len(np.ravel(signal)), 2))


class TestDistributedMissingTrials:
    """A distributed output reads ∅ missing where OTHER data has a trial it lacks.

    The user's case (2026-12-06, ``afl_from_PC.duckdb``): GaitRite loaded per
    session from a PathInput saves trials 1-10 (distribute=True); EMG / XSENS
    then save trials 1-11. Trial 11 is in ``_schema`` now, so LoadedGAITRite
    must read ∅ missing there (it showed nothing, footer 10/10), until the
    user excludes it as missing on purpose.
    """

    @staticmethod
    def _load(subject, n):
        PsRaw.save(np.arange(float(n)), subject=subject)
        for_each(ps_rows, {"signal": PsRaw}, [PsFilt], subject=[subject], distribute="trial")

    @staticmethod
    def _other(subject, n):
        for i in range(1, n + 1):
            PsOther.save(np.array([1.0]), subject=subject, trial=str(i))

    @staticmethod
    def _col(db, subject="S01"):
        from scidb.provenance.data_view import data_view

        (col,) = data_view(db, ["PsFilt"])["columns"]
        cells = {k: c for k, c in col["cells"].items() if k.startswith(f"subject={subject}|")}
        return col, cells

    def test_the_users_three_steps(self, db):
        # 1. Only the 10 GaitRite trials are known: all good.
        self._load("S01", 10)
        col, cells = self._col(db)
        assert col["footer"] == "10/10", col["cells"]
        assert {c["state"] for c in cells.values()} == {st.PRESENT}
        assert st.step_status(db, "ps_rows").word == st.SUCCEEDED

        # 2. EMG brings 11 trials: trial 11 is missing for the GaitRite output.
        self._other("S01", 11)
        col, cells = self._col(db)
        assert col["footer"] == "10/11", col["cells"]
        missing = [k for k, c in cells.items() if c["state"] == st.MISSING]
        assert missing == ["subject=S01|trial=11"], cells
        assert "trial=11" in cells[missing[0]]["detail"]
        v = st.step_status(db, "ps_rows")
        assert v.word == st.NOT_COMPLETE and v.chip() == "∅ 1 missing", v.status_line()
        assert v.reasons[0].locations == [{"subject": "S01", "trial": "11"}]
        assert not v.needs_running, "running the same file again adds no trial"

        # 3. Missing on purpose: excluded for this variable only.
        ex.exclude_schema("missing on purpose", db, variable="PsFilt", subject="S01", trial="11")
        col, cells = self._col(db)
        assert cells["subject=S01|trial=11"]["state"] == st.EXCLUDED
        assert col["footer"] == "10/10"
        assert st.step_status(db, "ps_rows").word == st.SUCCEEDED

    def test_trials_are_compared_within_each_planning_group(self, db):
        self._load("S01", 10)
        self._other("S01", 11)
        self._load("S02", 8)
        self._other("S02", 8)
        # Crossed (the default): S02 is expected to have trials 9-11 too.
        _col, s02 = self._col(db, "S02")
        assert sum(c["state"] == st.MISSING for c in s02.values()) == 3
        # subject a planning key: each subject's trials come from its own data.
        set_key_role(db, "subject", "planning")
        col, s02 = self._col(db, "S02")
        assert {c["state"] for c in s02.values()} == {st.PRESENT}, s02
        _col, s01 = self._col(db, "S01")
        assert [k for k, c in s01.items() if c["state"] == st.MISSING] == ["subject=S01|trial=11"]
        assert col["footer"] == "18/19"

    def test_a_step_not_run_somewhere_stays_one_cell(self, db):
        """Only run locations the step SAVED at are split per trial."""
        self._load("S01", 2)
        PsRaw.save(np.arange(3.0), subject="S02")
        self._other("S02", 3)
        _col, s02 = self._col(db, "S02")
        assert list(s02) == ["subject=S02|trial=(all)"], s02
        assert s02["subject=S02|trial=(all)"]["state"] in (st.NOT_RUN, st.NEW)


class TestDataViewFullRows:
    """The full Data view lists every location a focused view lists (one
    rule, ``data_view._row_locations``), so "Expand all" shows every key's
    status across every variable.

    The bug (2026-12-08): the full view's rows were the ``_schema`` rows
    non-NULL at EVERY key, so a planning group whose data is saved per
    session (group B below) had no row at all, nor did a planned session
    nothing was saved at. Plan: ``.claude/plan-data-view-full-rows.md``.
    """

    KEYS = ["group", "subject", "session", "trial"]

    @pytest.fixture
    def arms(self, tmp_path):
        """Group A saves trials (PsRaw; S2 has no POST); group B saves
        sessions (PsOther; S4 has no FIT). ``group`` is a planning key."""
        database = configure_database(tmp_path / "arms.duckdb", self.KEYS)
        for s, sessions in (("S1", ("BL", "POST")), ("S2", ("BL",))):
            for se in sessions:
                for t in ("1", "2"):
                    PsRaw.save(np.array([1.0]), group="A", subject=s, session=se, trial=t)
        for s, se in (("S3", "BL"), ("S3", "FIT"), ("S4", "BL")):
            PsOther.save(np.array([1.0]), group="B", subject=s, session=se)
        set_key_roles(database, planning=["group"])
        yield database
        database.close()

    def test_full_view_rows_include_every_focused_views_rows(self, arms):
        from scidb.provenance.data_view import data_view

        full = set(data_view(arms)["locations"])
        for name in ("PsRaw", "PsOther"):
            focused = set(data_view(arms, [name])["locations"])
            assert focused <= full, f"{name}: {sorted(focused - full)} missing from the full view"

    def test_a_group_saved_per_session_has_rows(self, arms):
        from scidb.provenance.data_view import data_view

        view = data_view(arms)
        rows = set(view["locations"])
        assert "group=B|subject=S3|session=BL" in rows
        assert "group=B|subject=S4|session=FIT" in rows, "planned, not saved: still a row"
        other = next(c for c in view["columns"] if c["variable"] == "PsOther")
        assert other["cells"]["group=B|subject=S4|session=FIT"]["state"] == st.NOT_RUN
        raw = next(c for c in view["columns"] if c["variable"] == "PsRaw")
        assert not any(k.startswith("group=B|") for k in raw["cells"]), \
            "a trial-level variable plans nothing in a group with no trials: the GUI shows '·'"

    def test_a_variable_not_in_a_groups_design_is_excluded_there_once(self, arms):
        """PsOther is planned in group A (its subjects and sessions exist
        there) and reads not run. One scoped exclusion at the group row
        makes the whole group ⊘ and drops it from expected."""
        from scidb.provenance.data_view import data_view

        def other():
            return next(c for c in data_view(arms)["columns"] if c["variable"] == "PsOther")

        before = other()
        assert before["cells"]["group=A|subject=S1|session=BL"]["state"] == st.NOT_RUN
        assert before["footer"] == "3/8"
        ex.exclude_schema("not part of arm A", arms, variable="PsOther", group="A")
        after = other()
        assert {c["state"] for k, c in after["cells"].items() if k.startswith("group=A|")} == {st.EXCLUDED}
        assert after["footer"] == "3/4"


# ---------------------------------------------------------------------------
# What changed, when, and what to run (scidb.provenance.changed_inputs)
# ---------------------------------------------------------------------------


class CiRaw(BaseVariable):
    pass


class CiSide(BaseVariable):
    pass


class CiMid(BaseVariable):
    pass


class CiFar(BaseVariable):
    pass


class CiEnd(BaseVariable):
    pass


def ci_mid(x, k):
    return x * k


def ci_far(m, s):
    return m + s


def ci_end(y):
    return y - 1


class TestWhatChangedAndWhatToRun:
    """raw -> ci_mid -> ci_far (also reads CiSide) -> ci_end. Subject 3 has no
    CiSide, so its later places are missing an input."""

    @pytest.fixture
    def chain(self, tmp_path):
        from scidb.provenance.state import clear_discovery_cache

        clear_discovery_cache()
        database = configure_database(tmp_path / "ci.duckdb", ["subject"])
        for s in ("1", "2", "3"):
            CiRaw.save(float(s), subject=s)
        for s in ("1", "2"):
            CiSide.save(1.0, subject=s)
        self.mid(2)
        self.far()
        self.end()
        yield database
        database.close()
        clear_discovery_cache()

    @staticmethod
    def mid(k):
        for_each(ci_mid, {"x": CiRaw, "k": k}, [CiMid], subject=[])

    @staticmethod
    def far():
        for_each(ci_far, {"m": CiMid, "s": CiSide}, [CiFar], subject=[])

    @staticmethod
    def end():
        for_each(ci_end, {"y": CiFar}, [CiEnd], subject=[])

    @staticmethod
    def said(db, fn, out):
        """``{subject: sentence}`` of the outdated places, times as TIME."""
        import re

        v = st.step_status(db, fn, outputs=[out])
        (o,) = v.outputs
        return {
            loc.location["subject"]: re.sub(r"\d\d:\d\d", "TIME", loc.detail)
            for loc in o.locations if loc.state == st.OUTDATED
        }

    def test_the_list_of_steps_shrinks_as_each_is_run(self, chain):
        assert self.said(chain, ci_end, CiEnd) == {}
        CiRaw.save(50.0, subject="1")
        assert self.said(chain, ci_mid, CiMid) == {"1": "CiRaw changed at TIME, after this was made (TIME)"}
        assert self.said(chain, ci_end, CiEnd) == {
            "1": "CiRaw changed at TIME, 3 steps before this one. Run ci_mid, then ci_far, then this step."
        }
        self.end()  # too early: still behind
        assert "Run ci_mid, then ci_far" in self.said(chain, ci_end, CiEnd)["1"]
        self.mid(2)
        assert self.said(chain, ci_end, CiEnd) == {
            "1": "CiMid changed at TIME, 2 steps before this one. Run ci_far, then this step."
        }
        self.far()
        assert self.said(chain, ci_end, CiEnd) == {"1": "CiFar changed at TIME, after this was made (TIME)"}
        self.end()
        assert self.said(chain, ci_end, CiEnd) == {}

    def test_two_branches_changed_at_once(self, chain):
        CiRaw.save(50.0, subject="1")
        CiSide.save(9.0, subject="1")
        assert self.said(chain, ci_end, CiEnd) == {
            "1": "CiRaw and CiSide changed (last at TIME), in earlier steps. "
                 "Run ci_mid, then ci_far, then this step."
        }

    def test_a_new_parameter_value_reaches_every_later_step(self, chain):
        """Until 2026-12-26 only ci_far was told; ci_end said "succeeded"."""
        self.mid(3)
        assert set(self.said(chain, ci_far, CiFar)) == {"1", "2"}
        sentence = "CiMid has a version here that ci_far has not used yet. Run ci_far, then this step."
        assert self.said(chain, ci_end, CiEnd) == {"1": sentence, "2": sentence}
        self.far()
        assert "CiFar has a version here that ci_end has not used yet" in self.said(chain, ci_end, CiEnd)["1"]
        self.end()
        for fn, out in ((ci_mid, CiMid), (ci_far, CiFar), (ci_end, CiEnd)):
            assert self.said(chain, fn, out) == {}, "both values in use on purpose: nothing is behind"

    def test_a_value_run_at_one_place_only(self, chain):
        for_each(ci_mid, {"x": CiRaw, "k": 7}, [CiMid], subject=["2"])
        assert set(self.said(chain, ci_end, CiEnd)) == {"2"}

    def test_how_it_stands_now_is_one_sentence(self, chain):
        import re

        def said():
            v = st.step_status(chain, ci_end, outputs=[CiEnd])
            text = " · ".join(p["text"] for p in v.standing())
            assert [p["state"] for p in v.standing()][0] == "present"
            return re.sub(r"\d\d:\d\d", "TIME", text)

        assert said().startswith("2 of ")
        CiFar.save(5.0, subject="1")
        assert "↻ 1 out of date: CiFar changed at TIME, after this was made (TIME)" in said()
        CiFar.save(6.0, subject="2")
        assert "↻ 2 out of date: CiFar changed" in said()
