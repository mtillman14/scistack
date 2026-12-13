"""The function node's "Use last-run code" (step_status_service.restore_offer
/ restore_function_code): a MATLAB ``.m`` file put back to the version that
made the stored data. scimatlab.restore owns the rule
(scimatlab/tests/test_restore.py); these pin that the GUI offers it only
when it would work and that the handler reaches it.

Why (2026-12-12): a database copied to a machine whose checkout is behind
reads "code changed" for every function edited since.
"""

import json

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor
from scidb.store.database import configure_database
from scifor import matlab_loop
from scimatlab.bridge import for_each_prepare, for_each_save, register_matlab_variable
from scimatlab.source_hash import hash_source_bytes

from scistack_gui.services import step_status_service as svc

V1 = "function out = rfcDouble(x)\nout = x * 2;\nend"
V2 = "function out = rfcDouble(x)\nout = x * 3;\nend"


def _matlab_run(db, text: str, gain: float) -> None:
    prep = for_each_prepare(
        "rfcDouble", hash_source_bytes(text.encode("utf-8")),
        {"x": {"kind": "var_type", "type_name": "RfcRaw"}}, ["RfcOut"],
        {"subject": [1]}, db=db, source_text=text,
    )
    desc = {
        "fn_name": "rfcDouble", "fn_nargin": -1, "fn_nargout": 1, "call_nargout": 1,
        "outputs": {"kind": "default"},
        "metadata": [{"key": "subject", "values": {"numbers": [0, 1]}}],
        "schema_keys": [],
        "options": {"where": [], "locations": "", "record_id_column": ""},
        "inputs": [],
    }
    plan = json.loads(matlab_loop.plan(json.dumps(desc), np.asarray([1.0], dtype="<f8").tobytes())["json"])
    matlab_loop.assemble(plan["token"], json.dumps({
        "completed": 1, "skipped": 0, "elapsed": 0.1, "failures": [], "stop": [],
        "output_skips": [], "group_columns": [], "no_data_groups": [], "distribute_from_column": 0,
    }))
    matlab_loop.close(plan["token"], "")
    rows = [{**dict(c.items()), "RfcOut": np.array([1.0, 2.0]) * gain} for c in prep["full_combos"]]
    for_each_save(prep["handle"], [pd.DataFrame(rows)], save=True)


@pytest.fixture
def behind(tmp_path):
    """A database whose newest data is from V2, and a checkout still at V1."""
    from scistack_gui.matlab import registry as matlab_registry

    _scifor.set_schema([])
    db = configure_database(tmp_path / "rfc.duckdb", ["subject"])
    raw = register_matlab_variable("RfcRaw")
    register_matlab_variable("RfcOut")
    db.save_variable(raw, np.array([1.0, 2.0]), subject=1)
    _matlab_run(db, V1, 2.0)
    _matlab_run(db, V2, 3.0)
    path = tmp_path / "rfcDouble.m"
    path.write_text(V1)
    before = dict(matlab_registry._matlab_functions)
    matlab_registry._matlab_functions.clear()
    matlab_registry.load_from_sources([path])
    yield db, path
    matlab_registry._matlab_functions.clear()
    matlab_registry._matlab_functions.update(before)
    _scifor.set_schema([])
    db.close()


def test_offered_then_restored_then_no_longer_offered(behind):
    from scistack_gui.matlab import registry as matlab_registry

    db, path = behind
    offer = svc.restore_offer(db, "rfcDouble")
    assert offer is not None and "would become" in offer["text"]
    assert path.read_text() == V1, "an offer writes nothing"

    res = svc.restore_function_code(db, "rfcDouble")
    assert res["ok"] and res["action"] == "restored" and res["backup"] is None
    assert path.read_text() == V2
    # The registry now holds the restored file, so the state check sees it.
    assert matlab_registry.get_matlab_function("rfcDouble").source_hash == hash_source_bytes(V2.encode())
    assert svc.restore_offer(db, "rfcDouble") is None


def test_the_step_reads_code_changed_until_restored(behind):
    from scidb.provenance.status import CODE_CHANGED, step_status

    db, _path = behind
    registry = svc._status_registry(db, ["rfcDouble"])
    v = step_status(db, "rfcDouble", ["RfcOut"], fn_registry=registry)
    assert v.reasons[0].kind == CODE_CHANGED
    svc.restore_function_code(db, "rfcDouble")
    registry = svc._status_registry(db, ["rfcDouble"])
    v = step_status(db, "rfcDouble", ["RfcOut"], fn_registry=registry)
    assert not v.reasons and not v.needs_running


def test_a_function_that_is_not_a_matlab_file_is_refused_in_words(behind):
    db, _path = behind
    assert svc.restore_offer(db, "bandpass_filter") is None
    res = svc.restore_function_code(db, "bandpass_filter")
    assert res["ok"] is False and "not a MATLAB function" in res["text"]
