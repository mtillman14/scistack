"""A replaced Parameter value's records are not used by later runs
(.claude/plan-replaced-values-do-not-flow.md, user decision 2026-12-16).

``sheet = "a"`` ran, then the declaration became ``"b"`` and it ran again. An
unnamed input gets b's records only. The old ones are kept, and a load that
names them still gets them. The declaration is a real entities file: it is
what a script reads.
"""

from __future__ import annotations

import json
import logging
import os

import pytest
from scidb import AcrossVariants, BaseVariable, Variant, configure_database, for_each
from scidb.inspect.variant_cards import build_variant_cards
from scidb.model.exceptions import NotFoundError
from scidb.project import entities
from scidb.provenance.query import (
    expected_invocations_for_function,
    present_invocation_schema_pairs,
)
from scidb.run.foreach_config import _compute_fn_hash
from scidb.store import canvas_facts
from scidb.store.variant_pins import pin_variant


class RvTable(BaseVariable):
    pass


class RvOther(BaseVariable):
    pass


class RvBmi(BaseVariable):
    pass


class RvGroup(BaseVariable):
    pass


def rv_read(sheet, n):
    return f"{sheet}:{n}"


def rv_bmi(table):
    return f"bmi({table})"


def rv_group(bmi):
    return f"group({bmi})"


@pytest.fixture
def project(tmp_path, monkeypatch):
    """``declare(sheet=["a"])`` writes the entities file this process reads."""
    monkeypatch.chdir(tmp_path)
    (tmp_path / "scistack.toml").write_text('entities_file = "e.toml"\n')

    def declare(**values):
        lines = [f"{name} = {list(value)!r}" for name, value in values.items()]
        (tmp_path / "e.toml").write_text("[parameters]\n" + "\n".join(lines) + "\n")
        entities.clear_cache()
        got = entities.load_for_project().parameters
        assert {n: list(p.values) for n, p in got.items()} == {
            n: list(v) for n, v in values.items()
        }, "the fixture wrote a file scidb reads differently"

    db = configure_database(tmp_path / "rv.duckdb", ["subject"])
    yield declare
    db.close()
    entities.clear_cache()
    os.chdir("/")


def _read(sheet, *, output=RvTable, parameter="sheet", subjects=("1", "2")):
    for_each(
        rv_read,
        inputs={"sheet": sheet, "n": 1},
        outputs=[output],
        parameter_names={"sheet": parameter} if parameter else None,
        subject=list(subjects),
    )


def _bmi(table=RvTable, subjects=("1", "2")):
    """What rv_bmi was called with, by running it."""
    calls = []

    def rv_bmi(table):
        calls.append(table)
        return f"bmi({table})"

    for_each(
        rv_bmi, inputs={"table": table}, outputs=[RvBmi], subject=list(subjects),
        skip_computed=False,
    )
    return sorted(calls)


class TestWhatTheStepBelowGets:
    def test_a_replaced_value_is_not_used(self, project, caplog):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b")
        with caplog.at_level(logging.INFO):
            assert _bmi() == ["b:1", "b:1"]
        assert any("sheet" in m and "'a'" in m and "replaced" in m for m in caplog.messages)

    def test_an_added_value_flows_beside_the_first(self, project):
        project(sheet=["a", "b"])
        _read("a")
        _read("b")
        assert _bmi() == ["a:1", "a:1", "b:1", "b:1"]

    def test_a_value_taken_out_of_a_list_stops(self, project):
        project(sheet=["a", "b"])
        _read("a")
        _read("b")
        project(sheet=["b"])
        assert _bmi() == ["b:1", "b:1"]

    def test_putting_the_value_back_brings_its_records_back(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b")
        project(sheet=["a"])
        assert _bmi() == ["a:1", "a:1"]

    def test_where_the_new_value_has_not_run_there_is_nothing(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b", subjects=["1"])
        assert _bmi() == ["b:1"], "subject 2 is skipped, not run on the old table"

    def test_matlabs_float_is_the_declared_integer(self, project):
        project(sheet=[6])
        _read(6.0, parameter="sheet")
        assert _bmi() == ["6:1", "6:1"]

    def test_the_same_argument_fed_by_two_parameters(self, project):
        """read_excel.sheet_name is one argument name for both steps, so the
        argument cannot decide; the Parameter recorded on each step does."""
        project(rom=["ROM"], demo=["D1"])
        _read("ROM", parameter="rom", output=RvOther)
        _read("D1", parameter="demo")
        project(rom=["ROM"], demo=["D2"])
        _read("D2", parameter="demo")
        assert _bmi(RvOther) == ["ROM:1", "ROM:1"]
        assert _bmi(RvTable) == ["D2:1", "D2:1"]

    def test_a_wrong_value_recorded_under_the_parameter(self, project):
        """The 52 ROM rows saved as Demographics."""
        project(demo=["D1"])
        _read("ROM", parameter="demo")
        _read("D1", parameter="demo")
        assert _bmi() == ["D1:1", "D1:1"]

    def test_two_steps_down(self, project):
        project(sheet=["a"])
        _read("a")
        _bmi()
        project(sheet=["b"])
        _read("b")
        _bmi()
        seen = []

        def rv_group(bmi):
            seen.append(bmi)
            return bmi

        for_each(rv_group, inputs={"bmi": RvBmi}, outputs=[RvGroup], subject=["1", "2"])
        assert sorted(seen) == ["bmi(b:1)", "bmi(b:1)"]


class TestWhatIsLeftAlone:
    def test_an_undeclared_name_and_a_plain_constant(self, project):
        project(other=[1])
        _read("a")  # recorded under `sheet`, which nothing declares
        _read("b", parameter=None)
        assert _bmi() == ["a:1", "a:1", "b:1", "b:1"]


class TestWhatTheCanvasSays:
    """Decisions 1 and 2: unticking a value, and rewiring a step."""

    def test_an_unticked_value_stops_only_under_that_canvas(self, project):
        project(sheet=["a", "b"])
        _read("a")
        _read("b")
        with canvas_facts.within({"unused": {"*": {"sheet": ["a"]}}}):
            assert _bmi() == ["b:1", "b:1"]
        assert _bmi() == ["a:1", "a:1", "b:1", "b:1"], "a script has no ticks"

    def test_a_value_is_unused_for_the_variable_named_only(self, project):
        """Each tab picks its own values of one Parameter: "a" is not what this
        tab's sheets use, and is still what RvTable was read from elsewhere."""
        project(sheet=["a", "b"])
        _read("a")
        facts = {"unused": {"*": {"sheet": ["a", "b"]}, "RvTable": {"sheet": []}}}
        with canvas_facts.within(facts):
            assert _bmi() == ["a:1", "a:1"]
        with canvas_facts.within({"unused": {"RvTable": {"sheet": ["a"]}}}):
            assert _bmi() == []

    def test_a_rewired_step_uses_the_new_parameters_records(self, project):
        project(rom=["ROM"], demo=["D1"])
        _read("ROM", parameter="rom")
        _read("D1", parameter="demo")
        facts = {"fed_by": {"RvTable": {"rv_read.sheet": ["demo"]}}}
        with canvas_facts.within(facts):
            assert _bmi() == ["D1:1", "D1:1"]

    def test_a_renamed_parameter_keeps_its_results(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet_name=["a"], sheet=["other"])
        with canvas_facts.within({"fed_by": {"RvTable": {"rv_read.sheet": ["sheet_name"]}}}):
            assert _bmi() == ["a:1", "a:1"]

    def test_the_facts_survive_the_trip_through_matlab(self, project):
        project(sheet=["a", "b"])
        _read("a")
        _read("b")
        canvas_facts.set_ambient(json.dumps({"unused": {"*": {"sheet": ["a"]}}}))
        try:
            assert _bmi() == ["b:1", "b:1"]
        finally:
            canvas_facts.set_ambient(None)


class TestAskingForItStillWorks:
    @pytest.fixture
    def replaced(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b")

    def test_load(self, replaced):
        assert RvTable.load(subject="1").data == "b:1", "was: ambiguous, two variants"
        assert RvTable.load(subject="1", sheet="a").data == "a:1"

    def test_a_named_variant_and_across_variants(self, replaced):
        assert _bmi(Variant(RvTable, sheet="a")) == ["a:1", "a:1"]
        assert _bmi(AcrossVariants(RvTable), subjects=["1"]) == ["a:1", "b:1"]

    def test_a_pin_on_the_old_value_wins(self, replaced):
        pin_variant(_db(), RvTable, {"rv_read.sheet": "a", "rv_read.n": 1}, reason="compare")
        assert _bmi() == ["a:1", "a:1"]

    def test_nothing_current_is_not_found(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        with pytest.raises(NotFoundError):
            RvTable.load(subject="1")


def _db():
    from scidb.store.database import get_database

    return get_database()


class TestEveryoneAgrees:
    def test_node_state_expects_what_the_run_gets(self, project):
        project(sheet=["a"])
        _read("a")
        for_each(rv_bmi, inputs={"table": RvTable}, outputs=[RvBmi], subject=["1", "2"])
        fn_hash = _compute_fn_hash(rv_bmi)

        def missing():
            expected = expected_invocations_for_function(_db(), "rv_bmi", fn_hash)
            ran = _db()._duck.fetchall(
                "SELECT invocation_id FROM _invocation WHERE function_name = 'rv_bmi'"
            )
            present = present_invocation_schema_pairs(_db()._duck, [r[0] for r in ran])
            return len(expected - present)

        assert missing() == 0
        project(sheet=["b"])
        _read("b")
        assert missing() == 2, "b's tables have not been through rv_bmi"
        for_each(rv_bmi, inputs={"table": RvTable}, outputs=[RvBmi], subject=["1", "2"])
        assert missing() == 0, "and the old value does not keep it waiting"

    def test_the_replaced_cards_are_not_current(self, project):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b")
        cards = build_variant_cards(_db(), "RvTable").cards
        assert {c.selection["rv_read.sheet"]: c.is_default for c in cards} == {
            "a": False,
            "b": True,
        }


class TestAnArgumentTheFunctionNoLongerTakes:
    """A canvas says what each function takes now (canvas_facts ``arguments``).
    parse(df, group_col) became parse(df) on 2026-12-17: the old records must
    not be read beside the new ones. No Parameter need be declared."""

    def _old_and_new(self):
        for_each(
            rv_read, inputs={"sheet": "a", "n": 1}, outputs=[RvTable], subject=["1", "2"]
        )

        def rv_read_now(sheet):
            return f"{sheet}:now"

        rv_read_now.__name__ = "rv_read"
        for_each(rv_read_now, inputs={"sheet": "a"}, outputs=[RvTable], subject=["1", "2"])

    def test_its_records_are_not_used(self, project):
        self._old_and_new()
        with canvas_facts.within({"arguments": {"rv_read": ["sheet"]}}):
            assert _bmi() == ["a:now", "a:now"]

    def test_unstated_changes_nothing(self, project):
        self._old_and_new()
        assert sorted(set(_bmi())) == ["a:1", "a:now"]
        with canvas_facts.within({"arguments": {"another": []}}):
            assert sorted(set(_bmi())) == ["a:1", "a:now"]

    def test_naming_the_value_still_reaches_them(self, project):
        self._old_and_new()
        with canvas_facts.within({"arguments": {"rv_read": ["sheet"]}}):
            assert _bmi(Variant(RvTable, n=1)) == ["a:1", "a:1"]


class TestOneCanvasBuildReadsThemOnce:
    """Every step of a canvas build asked the whole-project questions again:
    about 100 reads of the replaced values for 28 steps (2026-12-21,
    .claude/plan-get-pipeline-pileup.md 3b). Inside current_record_snapshot
    they are read once (``provenance.query._shared_read``), and again as soon
    as anything they were read from changes."""

    #: How the two reads of replaced_inputs start (shapes are cut short).
    READS = ("SELECT DISTINCT inv.function_name, ii.param_name",
             "SELECT DISTINCT ii.invocation_id, inv.function_name, ii.param_name")

    def _steps(self, n):
        """*n* call sites of rv_bmi below a replaced value (one per constant)."""
        from scidb.provenance.query import config_call_id, function_variant_configs

        def rv_bmi(table, k):
            return f"bmi({table},{k})"

        for k in range(n):
            for_each(rv_bmi, inputs={"table": RvTable, "k": k}, outputs=[RvBmi],
                     subject=["1", "2"])
        sites = {
            config_call_id("rv_bmi", c)
            for c in function_variant_configs(_db()._duck, "rv_bmi")
        }
        return [{"fn": rv_bmi, "call_id": s, "outputs": [RvBmi]} for s in sorted(sites)]

    def _replaced_then(self, project, n):
        project(sheet=["a"])
        _read("a")
        project(sheet=["b"])
        _read("b")
        return self._steps(n)

    def test_the_answers_are_the_same_and_the_reads_do_not_grow_per_step(self, project, caplog):
        from sciduckdb import statement_tally
        from scidb import check_node_state
        from scidb.provenance.query import current_record_snapshot

        nodes = self._replaced_then(project, 4)
        _read("b", subjects=("3",))  # a new subject: some steps owe work
        db = _db()

        def reads(tally):
            return sum(
                st.count for shape, st in tally.by_shape.items() if shape.startswith(self.READS)
            )

        def judge():
            return [
                check_node_state(n["fn"], n["outputs"], db=db, call_id=n["call_id"])
                for n in nodes
            ]

        with statement_tally("each") as each:
            alone = judge()
        with caplog.at_level(logging.INFO, logger="scidb.provenance.query"):
            with current_record_snapshot(db._duck), statement_tally("shared") as shared:
                together = judge()
        assert together == alone
        assert {s["state"] for s in alone} == {"red"}
        assert reads(each) > 2 * len(nodes)
        assert reads(shared) == 2
        assert any("[shared_read]" in m and "replaced_inputs" in m for m in caplog.messages)

    def test_a_change_inside_the_build_is_seen(self, project):
        from scidb.provenance.query import current_record_snapshot, replaced_inputs
        from scidb.store.variant_pins import default_records_by_schema

        project(sheet=["a", "b"])
        _read("a")
        _read("b")
        db = _db()

        def answers():
            return replaced_inputs(db._duck), default_records_by_schema(db, "RvTable")

        with current_record_snapshot(db._duck):
            seen = [answers()]
            project(sheet=["b"])  # the declaration
            seen.append(answers())
            with canvas_facts.within({"unused": {"*": {"sheet": ["b"]}}}):  # the canvas
                seen.append(answers())
            seen.append(answers())
            _read("b", subjects=("3",))  # the database
            seen.append(answers())
            last = seen[-1]
        assert last == answers()
        assert seen[0] == ({}, None)
        # Both subjects ran as one invocation per value.
        assert len(seen[1][0]) == 1 and len(seen[2][0]) == 2 and seen[3] == seen[1]
        assert len(seen[1][1]) == 2 and len(last[1]) == 3
