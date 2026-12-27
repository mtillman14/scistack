"""A run uses its Parameters' CURRENT values and nothing else
(domain/parameter_values.py, .claude/plan-parameter-current-values.md).

The bug: a new pandas.read_excel step wired to ``sheet_name_demographics`` ran
with ``'ROM'``, the value another step of the same function had used, and saved
52 ROM rows as Demographics (scistack-debug.log 2026-12-16, run dnlkwzod).
"""

from __future__ import annotations

import logging

import numpy as np
import pytest
from scidb import BaseVariable, Parameter, for_each
from scidb.model.parameter import Parameter as _P

from scistack_gui.domain.parameter_values import ParameterValues, ran_with
from scistack_gui.project import registry
from scistack_gui.runtime.db import get_db
from scistack_gui.services.execution_service import (
    derive_fn_targets,
    derive_target_for_node,
    no_targets_message,
    plan_pipeline,
    run_pipeline,
)


class RomTable(BaseVariable):
    pass


class Demographics(BaseVariable):
    pass


def read_sheet(signal, sheet_name):
    return np.asarray([float(len(sheet_name))])


class TestTheRule:
    def test_declared_values_are_the_values(self):
        assert ParameterValues({"hz": Parameter(6, 10)}).values("hz") == [6, 10]
        assert ParameterValues({"hz": Parameter(6)}).problem("hz") is None

    def test_no_value_is_a_problem_naming_the_parameter(self):
        assert ParameterValues({"hz": _P()}).values("hz") == []
        assert "'hz' has no value yet" in ParameterValues({"hz": _P()}).problem("hz")

    def test_undeclared_is_a_problem_naming_the_parameter(self):
        assert ParameterValues({}).values("hz") == []
        assert "'hz' is not declared" in ParameterValues({}).problem("hz")

    def test_a_refused_declaration_says_why(self):
        assert "schema key" in ParameterValues({}).problem("group", {"group": "named like the schema key"})

    def test_combinations_are_the_product_with_fixed_arguments(self):
        out = ParameterValues({"pa": Parameter(1, 2)}).combinations({"a": "pa"}, {"b": 9})
        assert out == [{"a": 1, "b": 9}, {"a": 2, "b": 9}]
        assert ParameterValues({}).combinations({}) == [{}]

    def test_ran_with_takes_matlab_numbers_and_never_a_bool(self):
        assert ran_with({"a": 6.0}, {"a": 6})
        assert not ran_with({"a": 8}, {"a": 6})
        assert not ran_with({"a": 1}, {"a": True})
        assert not ran_with({}, {"a": 6})

    def test_ran_with_needs_the_same_arguments(self):
        """A run that took one more argument is another call (2026-12-17)."""
        assert ran_with({}, {})
        assert not ran_with({"a": 6, "removed": 1}, {"a": 6})
        assert not ran_with({"removed": 1}, {})


def _declare(name, *values):
    registry._parameters[name] = Parameter(*values)


def _node(client, node_id, parameter, output, *, arg="sheet_name"):
    """A hand-placed read_sheet node fed by *parameter*, writing *output*."""
    client.put(f"/api/layout/in_{node_id}", json={
        "x": 0, "y": 0, "node_type": "variableNode", "label": "RawSignal"})
    client.put(f"/api/layout/{node_id}", json={
        "x": 10, "y": 0, "node_type": "functionNode", "label": "read_sheet"})
    client.put(f"/api/layout/out_{node_id}", json={
        "x": 20, "y": 0, "node_type": "variableNode", "label": output})
    client.put(f"/api/edges/e1_{node_id}", json={
        "source": f"in_{node_id}", "target": node_id, "target_handle": "in__signal"})
    client.put(f"/api/edges/e2_{node_id}", json={
        "source": f"param__{parameter}", "target": node_id, "target_handle": f"in__{arg}"})
    client.put(f"/api/edges/e3_{node_id}", json={
        "source": node_id, "target": f"out_{node_id}"})


def _ran(output, value, parameter):
    from conftest import RawSignal

    for_each(
        read_sheet,
        inputs={"signal": RawSignal, "sheet_name": value},
        outputs=[output],
        parameter_names={"sheet_name": parameter},
        subject=[1, 2],
        session=["pre", "post"],
    )


@pytest.fixture
def sheets(client):
    registry._functions["read_sheet"] = read_sheet
    _declare("sheet_name_ROM", "ROM")
    _declare("sheet_name_demographics", "Demographics")
    _ran(RomTable, "ROM", "sheet_name_ROM")
    yield client


def _values(db, node_id, arg="sheet_name"):
    return [t["constants"].get(arg) for t in derive_target_for_node(db, node_id)]


class TestARunUsesItsOwnParameter:
    def test_a_new_step_never_takes_another_steps_value(self, sheets, populated_db, caplog):
        _node(sheets, "fn__demo", "sheet_name_demographics", "Demographics")
        with caplog.at_level(logging.INFO):
            assert _values(populated_db, "fn__demo") == ["Demographics"]
        assert any(
            "argument 'sheet_name': 'sheet_name_demographics' = ['Demographics'] (only value; 1 of 1 declared)" in r.getMessage()
            for r in caplog.records
        )

    def test_a_rerun_does_not_repeat_a_wrong_recorded_value(self, sheets, populated_db):
        """The bad run recorded ROM under sheet_name_demographics itself."""
        _ran(Demographics, "ROM", "sheet_name_demographics")
        _node(sheets, "fn__demo", "sheet_name_demographics", "Demographics")
        assert _values(populated_db, "fn__demo") == ["Demographics"]

    def test_an_edited_value_replaces_the_recorded_one(self, sheets, populated_db):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        assert _values(populated_db, "fn__rom") == ["ROM"]
        _declare("sheet_name_ROM", "ROM_UE")
        assert _values(populated_db, "fn__rom") == ["ROM_UE"]

    def test_an_added_value_runs_beside_the_recorded_one(self, sheets, populated_db):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        _declare("sheet_name_ROM", "ROM", "ROM_UE")
        targets = derive_target_for_node(populated_db, "fn__rom")
        assert {t["constants"]["sheet_name"]: bool(t.get("call_id")) for t in targets} == {
            "ROM": True,  # the recorded row, so it is skipped when up to date
            "ROM_UE": False,
        }


def _step_view(client, node_id):
    r = client.post("/api/data-view", json={"part": "step", "function_name": "read_sheet", "node_id": node_id})
    assert r.status_code == 200, r.text
    return r.json()


class TestTheStepViewSaysWhyItCannotRun:
    """2026-12-27: a Parameter with no value was only in the Runs list."""

    def test_a_parameter_with_no_value_before_and_after_it_gets_one(self, sheets, populated_db):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        assert _step_view(sheets, "fn__rom")["cannot_run"] is None
        registry._parameters["sheet_name_ROM"] = _P()
        said = _step_view(sheets, "fn__rom")["cannot_run"]
        assert "'sheet_name_ROM' has no value yet" in said
        assert said in no_targets_message(populated_db, "read_sheet", "fn__rom"), "the run's own words"
        _declare("sheet_name_ROM", "ROM")
        assert _step_view(sheets, "fn__rom")["cannot_run"] is None

    def test_an_input_with_no_data(self, sheets):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        sheets.put("/api/layout/in_fn__rom", json={
            "x": 0, "y": 0, "node_type": "variableNode", "label": "Demographics"})
        assert "Demographics has no data" in _step_view(sheets, "fn__rom")["cannot_run"]

    def test_a_refused_run_is_reported_on_its_step(self, monkeypatch):
        from types import SimpleNamespace

        from scistack_gui.services import run_service

        sent = []
        monkeypatch.setattr(run_service, "push_message", sent.append)
        run = SimpleNamespace(run_id="r1", node_id="fn__rom", function_name="read_sheet")
        run_service._end_run_early(run, "no value yet", "no targets")
        assert sent[0]["reports"] == [
            {"node_id": "fn__rom", "function_name": "read_sheet", "run_ids": [], "reason": "no value yet"}
        ]


class TestNoValueStopsTheRun:
    def test_undeclared(self, sheets, populated_db):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        del registry._parameters["sheet_name_ROM"]
        assert derive_target_for_node(populated_db, "fn__rom") == []
        message = no_targets_message(populated_db, "read_sheet", "fn__rom")
        assert "'sheet_name_ROM' is not declared" in message

    def test_declared_with_no_values(self, sheets, populated_db):
        _node(sheets, "fn__rom", "sheet_name_ROM", "RomTable")
        registry._parameters["sheet_name_ROM"] = _P()
        assert derive_target_for_node(populated_db, "fn__rom") == []
        message = no_targets_message(populated_db, "read_sheet", "fn__rom")
        assert "'sheet_name_ROM' has no value yet" in message

    def test_a_script_constant_must_be_declared_to_run_from_the_canvas(self, client, populated_db):
        del registry._parameters["low_hz"]
        assert derive_fn_targets(populated_db, "bandpass_filter") == []

    @pytest.mark.parametrize("declared", [None, _P()])
    def test_a_pipeline_run_refuses_rather_than_leaving_the_step_out(
        self, client, populated_db, declared
    ):
        """The step has no targets, so it was skipped and the run succeeded."""
        client.get("/api/pipeline")
        registry._parameters.pop("low_hz")
        if declared is not None:
            registry._parameters["low_hz"] = declared
        with pytest.raises(ValueError, match="'bandpass_filter': Parameter 'low_hz'"):
            run_pipeline(populated_db, "main")
        # Looking at the plan is still allowed, and it says why.
        [entry] = plan_pipeline(populated_db, "main")
        assert "'low_hz'" in entry["skip_reason"]


class TestTheNode:
    def _param(self, client, name):
        nodes = client.get("/api/pipeline").json()["nodes"]
        return next(n["data"] for n in nodes if n["data"].get("label") == name)

    def _fn_state(self, client):
        nodes = client.get("/api/pipeline").json()["nodes"]
        return next(
            n["data"]["run_state"] for n in nodes if n["data"].get("label") == "bandpass_filter"
        )

    def test_an_overwritten_value_is_not_shown(self, client):
        assert [v["value"] for v in self._param(client, "low_hz")["values"]] == ["20"]
        _declare("low_hz", 30)
        assert [v["value"] for v in self._param(client, "low_hz")["values"]] == ["30"]

    def test_a_current_value_keeps_its_record_count(self, client):
        [row] = self._param(client, "low_hz")["values"]
        assert row["record_count"] > 0 and row["checked"] and row["is_current_source_value"]

    def test_an_undeclared_parameter_shows_no_value_and_says_so(self, client):
        del registry._parameters["low_hz"]
        data = self._param(client, "low_hz")
        assert data["values"] == [] and data["not_declared"] is True

    def test_a_step_whose_value_changed_is_not_up_to_date(self, client):
        assert self._fn_state(client) == "green"
        _declare("low_hz", 30)
        assert self._fn_state(client) != "green"

    def test_a_step_rewired_to_another_parameter_is_judged_by_that_one(self, client):
        """Its old runs recorded the first Parameter's name."""
        _declare("other_hz", 99)
        nodes = client.get("/api/pipeline").json()["nodes"]
        node = next(n["id"] for n in nodes if n["data"].get("label") == "bandpass_filter")
        edge = next(
            e for e in client.get("/api/pipeline").json()["edges"]
            if e["source"].startswith("param__low_hz")
        )
        client.request("DELETE", f"/api/edges/{edge['id']}", json={
            "source": edge["source"], "target": edge["target"], "target_handle": edge["targetHandle"]})
        client.put("/api/edges/rewired", json={
            "source": "param__other_hz", "target": node, "target_handle": "in__low_hz"})
        assert self._fn_state(client) != "green"
        assert _values(get_db(), node, "low_hz") == [99]

    def test_a_replaced_value_does_not_keep_the_step_waiting(self, client):
        """New data arrives after 20 was replaced by 30. Only 30 is run on it;
        20's missing run must not hold the step back."""
        from conftest import FilteredSignal, RawSignal, bandpass_filter

        def run(subject):
            for_each(
                bandpass_filter,
                inputs={"signal": RawSignal, "low_hz": 30},
                outputs=[FilteredSignal],
                parameter_names={"low_hz": "low_hz"},
                subject=subject,
                session=["pre", "post"],
            )

        # The canvas run that used 20 recorded the Parameter's name.
        for_each(
            bandpass_filter,
            inputs={"signal": RawSignal, "low_hz": 20},
            outputs=[FilteredSignal],
            parameter_names={"low_hz": "low_hz"},
            subject=[1, 2],
            session=["pre", "post"],
            skip_computed=False,
        )
        _declare("low_hz", 30)
        run([1, 2])
        assert self._fn_state(client) == "green"
        for session in ("pre", "post"):
            RawSignal.save(np.ones(10), subject=3, session=session)
        assert self._fn_state(client) == "red"
        run([3])
        assert self._fn_state(client) == "green"
