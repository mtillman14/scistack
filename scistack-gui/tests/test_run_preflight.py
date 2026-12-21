"""A run is refused BEFORE it starts when it has nothing to work on.

Plan: .claude/plan-run-preflight.md stage 2 (2026-12-21). From the log: a
MATLAB loader wired to an undeclared PathInput was sent with no argument and
failed at all 8 places; a stated `trial` with no values was silently dropped.

The case the user pinned: a loader in a scope with no data yet (Within
task=6MWT, no 6MWT record) is NOT refused — making that data is the run.
"""

import numpy as np
import pytest
from scidb import BaseVariable, PathInput, configure_database
from scidb.run.schema_level import RULE_STATED, SchemaLevel

import scistack_gui.services.key_scope_service as kss
from scistack_gui.project import registry as _registry
from scistack_gui.services import execution_service as ex


class PreflightRaw(BaseVariable):
    schema_version = 1


@pytest.fixture
def emg_db(tmp_path):
    """subject/task/trial; data saved at task ROM only, never at a trial."""
    db = configure_database(tmp_path / "pf.duckdb", ["subject", "task", "trial"])
    for s in ("S1", "S2"):
        PreflightRaw.save(np.arange(3.0), subject=s, task="ROM", db=db)
    yield db
    db.close()


@pytest.fixture
def within_6mwt(monkeypatch):
    monkeypatch.setattr(kss, "node_values", lambda db, node_id, stated=None, tab=None: {"task": ["6MWT"]})


@pytest.fixture
def emg_template():
    _registry._path_inputs["emgPath_6MWT"] = PathInput(
        "{subject}_{task}/EMG/{trial}.mat", name="emgPath_6MWT"
    )
    yield "emgPath_6MWT"
    _registry._path_inputs.pop("emgPath_6MWT", None)


def _reads(name):
    return [{"bindings": {"x": {"kind": "variable", "ref": name}}}]


def _loads(pi_name):
    return [{"bindings": {"emgFilePath": {"kind": "pathinput", "ref": pi_name}}}]


def test_an_input_with_data_runs(emg_db):
    assert ex.run_preflight(emg_db, None, "filt", _reads("PreflightRaw")) is None


def test_an_input_with_no_data_within_the_scope_is_refused(emg_db, within_6mwt):
    problem = ex.run_preflight(emg_db, "fn__filt__x", "filt", _reads("PreflightRaw"))
    assert problem is not None
    assert "PreflightRaw has no data within task = 6MWT" in problem


def test_an_input_made_earlier_in_the_same_run_is_not_refused(emg_db, within_6mwt):
    assert (
        ex.run_preflight(emg_db, "n", "filt", _reads("PreflightRaw"), produced={"PreflightRaw"})
        is None
    )


def test_a_loader_in_a_scope_with_no_data_yet_runs(emg_db, within_6mwt, emg_template):
    """Within task=6MWT, nothing saved at 6MWT, `trial` stated with no
    values anywhere: the loader makes them from its files, so it runs."""
    level = SchemaLevel.of(["subject", "task", "trial"], emg_db.dataset_schema_keys)
    assert (
        ex.run_preflight(emg_db, "fn__load__x", "load", _loads(emg_template), level, RULE_STATED)
        is None
    )


def test_a_stated_key_with_no_values_is_refused(emg_db):
    """D2: `trial` stated, no record holds one, no file template names it."""
    level = SchemaLevel.of(["subject", "task", "trial"], emg_db.dataset_schema_keys)
    problem = ex.run_preflight(emg_db, None, "filt", _reads("PreflightRaw"), level, RULE_STATED)
    assert problem is not None and "stated key(s) trial" in problem
    # A level the user did not state is never refused for this.
    assert ex.run_preflight(emg_db, None, "filt", _reads("PreflightRaw"), level, "inputs") is None


def test_a_key_the_scope_states_counts_as_having_values(emg_db, within_6mwt):
    """`task` has values anyway here; the scope alone is enough for a key
    the database does not hold yet."""
    level = SchemaLevel.of(["subject", "task"], emg_db.dataset_schema_keys)
    assert ex.run_preflight(emg_db, "n", "load", [], level, RULE_STATED) is None


class _Resolved:
    def __init__(self, path_inputs):
        self.path_input_params = path_inputs


def test_an_undeclared_path_input_is_the_wiring_reason(emg_template):
    """2026-12-21: emgPath_6MWT was drawn from a recorded run only."""
    assert ex._path_input_blocker(_Resolved({"emgFilePath": emg_template})) is None
    reason = ex._path_input_blocker(_Resolved({"emgFilePath": "xsensPath_6MWT"}))
    assert reason is not None and "'xsensPath_6MWT' is not declared" in reason
