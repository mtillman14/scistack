"""A removed argument stays in history and nowhere else.

Regression (2026-12-17): ``parse_df_rom(df, group_column_name, ...)`` became
``parse_df_rom(df)``. Its three Parameter lines were already disconnected, yet
the node still drew all four ports and the run still passed all four values
("unexpected keyword argument 'group_column_name'"), because both read them
from the earlier run's record.
"""

from __future__ import annotations

import numpy as np
import pytest
from scidb import BaseVariable, Parameter, for_each

from scistack_gui.project import registry
from scistack_gui.services.execution_service import derive_target_for_node
from scistack_gui.services.layout_service import disconnect_removed_arguments


class Below(BaseVariable):
    pass


class Parsed(BaseVariable):
    pass


def four(signal, group_col, joint_col):
    return np.asarray([1.0])


def one(signal):
    return np.asarray([2.0])


four.__name__ = one.__name__ = "parse_rom"


def _run(fn, **constants):
    from conftest import RawSignal

    return for_each(
        fn,
        inputs={"signal": RawSignal, **constants},
        outputs=[Parsed],
        parameter_names={c: c for c in constants},
        subject=[1, 2],
        session=["pre", "post"],
    )


@pytest.fixture
def step(client):
    """The step ran with three arguments and is on the canvas."""
    registry._functions["parse_rom"] = four
    registry._parameters["group_col"] = Parameter("Group")
    registry._parameters["joint_col"] = Parameter("Joint")
    _run(four, group_col="Group", joint_col="Joint")
    assert _node(client)["data"]["input_ports"] == ["signal", "group_col", "joint_col"]
    return client


def _node(client):
    nodes = client.get("/api/pipeline").json()["nodes"]
    [node] = [n for n in nodes if n["data"].get("label") == "parse_rom"]
    return node


@pytest.mark.parametrize("refreshed", [True, False])
def test_removed_arguments_are_neither_drawn_nor_passed(step, populated_db, refreshed):
    registry._functions["parse_rom"] = one
    if refreshed:  # what Refresh Code does; a restart alone does not
        disconnect_removed_arguments(populated_db)
    node = _node(step)
    assert node["data"]["input_ports"] == ["signal"]
    assert node["data"]["constant_params"] == []
    assert list(node["data"]["input_params"]) == ["signal"]
    [target] = derive_target_for_node(populated_db, node["id"])
    assert target["constants"] == {}
    assert list(target["bindings"]) == ["signal"]
    edges = step.get("/api/pipeline").json()["edges"]
    assert {e["targetHandle"] for e in edges if e["target"] == node["id"]} == {"in__signal"}


def test_the_old_call_does_not_keep_the_step_waiting(step, populated_db):
    registry._functions["parse_rom"] = one
    disconnect_removed_arguments(populated_db)
    assert _node(step)["data"]["run_state"] != "green"
    _run(one)
    node = _node(step)
    assert node["data"]["run_state"] == "green"
    [target] = derive_target_for_node(populated_db, node["id"])
    assert target["constants"] == {} and target["call_id"]


def test_a_step_below_gets_only_the_new_results(step, populated_db):
    """The old records hold another variant (group_col=Group), so without the
    rule the step below runs twice per location, once on each."""
    from scidb import within_canvas_facts

    from scistack_gui.services.canvas_facts_service import CanvasFacts

    registry._functions["parse_rom"] = one
    disconnect_removed_arguments(populated_db)
    _run(one)
    got = []

    def below(parsed):
        got.append(float(np.asarray(parsed).ravel()[0]))
        return np.asarray([0.0])

    with within_canvas_facts(CanvasFacts(populated_db).on("main")):
        for_each(
            below, inputs={"parsed": Parsed}, outputs=[Below],
            subject=[1, 2], session=["pre", "post"],
        )
    assert got == [2.0] * 4


def test_the_canvas_run_calls_the_function_as_it_reads_now(step, populated_db):
    """The reported run, through the run's own input builder."""
    from scistack_gui.services.execution_service import build_run_inputs

    registry._functions["parse_rom"] = one
    disconnect_removed_arguments(populated_db)
    node = _node(step)
    [target] = derive_target_for_node(populated_db, node["id"])
    assert list(build_run_inputs(target, "parse_rom", populated_db, node["id"])) == ["signal"]


def test_an_argument_that_stays_keeps_its_parameter(step, populated_db):
    def parse_rom(signal, joint_col):
        return np.asarray([3.0])

    registry._functions["parse_rom"] = parse_rom
    disconnect_removed_arguments(populated_db)
    node = _node(step)
    assert node["data"]["input_ports"] == ["signal", "joint_col"]
    assert node["data"]["run_state"] != "green"
    [target] = derive_target_for_node(populated_db, node["id"])
    assert target["constants"] == {"joint_col": "Joint"}


def test_kwargs_keeps_what_was_recorded(step, populated_db):
    def parse_rom(signal, **options):
        return np.asarray([3.0])

    registry._functions["parse_rom"] = parse_rom
    node = _node(step)
    assert {"group_col", "joint_col"} <= set(node["data"]["input_ports"])
    [target] = derive_target_for_node(populated_db, node["id"])
    assert set(target["constants"]) == {"group_col", "joint_col"}
