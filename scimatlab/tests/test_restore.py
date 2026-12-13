"""``scimatlab.restore.restore_last_run``: a ``.m`` file put back to the
version that last saved data (a database copied to a machine whose checkout
is behind read "code changed" for every function edited since, 2026-12-12)."""

import json

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor
from scidb.store.database import configure_database
from scifor import matlab_loop
from scifor.project import schema_order

from scimatlab import restore as rs
from scimatlab.bridge import for_each_prepare, for_each_save, register_matlab_variable
from scimatlab.source_hash import hash_source_bytes

V1 = "function out = rsDouble(x)\nout = x * 2;\nend"
V2 = "function out = rsDouble(x)\nout = x * 3;\nend"
NEVER_RUN = "function out = rsDouble(x)\nout = x * 99;\nend"


def _matlab_run(db, text: str, gain: float) -> None:
    """One MATLAB run of rsDouble.m holding *text*, as the bridge sees it:
    for_each_prepare (digest + text) -> the loop -> for_each_save."""
    prep = for_each_prepare(
        "rsDouble",
        hash_source_bytes(text.encode("utf-8")),
        {"x": {"kind": "var_type", "type_name": "RsRaw"}},
        ["RsOut"],
        {"subject": [1]},
        db=db,
        source_text=text,
    )
    desc = {
        "fn_name": "rsDouble", "fn_nargin": -1, "fn_nargout": 1, "call_nargout": 1,
        "outputs": {"kind": "default"},
        "metadata": [{"key": "subject", "values": {"numbers": [0, 1]}}],
        "schema_keys": [],
        "options": {"where": [], "locations": "", "record_id_column": ""},
        "inputs": [],
    }
    numbers = np.asarray([1.0], dtype="<f8").tobytes()
    plan = json.loads(matlab_loop.plan(json.dumps(desc), numbers)["json"])
    matlab_loop.assemble(plan["token"], json.dumps({
        "completed": 1, "skipped": 0, "elapsed": 0.1,
        "failures": [], "stop": [], "output_skips": [], "group_columns": [],
        "no_data_groups": [], "distribute_from_column": 0,
    }))
    matlab_loop.close(plan["token"], "")
    rows = [{**dict(c.items()), "RsOut": np.array([1.0, 2.0]) * gain} for c in prep["full_combos"]]
    for_each_save(prep["handle"], [pd.DataFrame(rows)], save=True)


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
    database = configure_database(tmp_path / "rs.duckdb", ["subject"])
    raw = register_matlab_variable("RsRaw")
    register_matlab_variable("RsOut")
    database.save_variable(raw, np.array([1.0, 2.0]), subject=1)
    _matlab_run(database, V1, 2.0)  # v1 ran,
    _matlab_run(database, V2, 3.0)  # then the edited v2
    yield database
    database.close()


def _hash(text: str) -> str:
    return hash_source_bytes(text.encode("utf-8"))


def _file(tmp_path, text: str, newline: str = "\n"):
    folder = tmp_path / "code" / "sub"
    folder.mkdir(parents=True)
    path = folder / "rsDouble.m"
    path.write_bytes(text.replace("\n", newline).encode("utf-8"))
    return path


def test_a_stale_checkout_is_put_back_to_the_version_that_last_ran(db, tmp_path):
    path = _file(tmp_path, V1)  # this machine never pulled the edit
    (row,) = rs.restore_last_run(db, tmp_path / "code")
    assert row["action"] == rs.RESTORED
    assert (row["from_hash"], row["to_hash"]) == (_hash(V1), _hash(V2))
    assert path.read_text() == V2
    # v1 is in the database, so nothing was lost and nothing is backed up.
    assert row["backup"] is None and list(path.parent.glob("*.bak")) == []
    # Again: nothing to do.
    (row,) = rs.restore_last_run(db, tmp_path / "code")
    assert row["action"] == rs.UNCHANGED


def test_a_file_that_never_ran_is_kept_beside_the_restored_one(db, tmp_path):
    path = _file(tmp_path, NEVER_RUN)
    (row,) = rs.restore_last_run(db, tmp_path / "code")
    assert row["action"] == rs.RESTORED and path.read_text() == V2
    backup = path.with_name(f"rsDouble.m.{_hash(NEVER_RUN)[:12]}.bak")
    assert row["backup"] == str(backup) and backup.read_text() == NEVER_RUN


def test_dry_run_writes_nothing(db, tmp_path):
    path = _file(tmp_path, NEVER_RUN)
    (row,) = rs.restore_last_run(db, tmp_path / "code", dry_run=True)
    assert row["action"] == rs.WOULD_RESTORE and "would be kept" in row["text"]
    assert path.read_text() == NEVER_RUN and list(path.parent.glob("*.bak")) == []


def test_the_files_own_line_endings_are_kept(db, tmp_path):
    path = _file(tmp_path, V1, newline="\r\n")
    (row,) = rs.restore_last_run(db, tmp_path / "code")
    assert row["action"] == rs.RESTORED
    assert path.read_bytes() == V2.replace("\n", "\r\n").encode("utf-8")
    assert rs.restore_last_run(db, tmp_path / "code")[0]["action"] == rs.UNCHANGED


def test_no_file_and_two_files_touch_nothing(db, tmp_path):
    (tmp_path / "code").mkdir()
    assert rs.restore_last_run(db, tmp_path / "code")[0]["action"] == rs.NO_FILE
    a = _file(tmp_path, V1)
    other = tmp_path / "code" / "rsDouble.m"
    other.write_text(V1)
    (row,) = rs.restore_last_run(db, tmp_path / "code")
    assert row["action"] == rs.AMBIGUOUS
    assert a.read_text() == V1 and other.read_text() == V1


def test_a_database_path_is_opened_read_only(db, tmp_path):
    path = _file(tmp_path, V1)
    db.close()
    (row,) = rs.restore_last_run(tmp_path / "rs.duckdb", tmp_path / "code")
    assert row["action"] == rs.RESTORED and path.read_text() == V2


def test_one_function_by_its_own_path(db, tmp_path):
    path = _file(tmp_path, V1)
    offer = rs.restore_function(db, "rsDouble", path, dry_run=True)
    assert offer["action"] == rs.WOULD_RESTORE and path.read_text() == V1
    assert rs.restore_function(db, "rsDouble", path)["action"] == rs.RESTORED
    assert path.read_text() == V2
    assert rs.restore_function(db, "never_ran", path) is None
