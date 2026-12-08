"""The save path is append-only (plan WP A6, .claude/plan-duckdb-owned-state.md).

* ``_variables`` is an append-only log keyed by ``variable_name``; every save
  path records its dtype through ONE function,
  ``scidb.store.record_store.record_variable_dtype``. An unchanged dtype
  appends nothing; a changed one appends one row and keeps the old one.
* A PathInput's stored spec follows moved files through the
  ``_pathinput_spec`` log; ``_constant`` is write-once. Readers see the
  latest spec through the ``_constant_current`` view.
* The latest run's declared Parameter name for an existing edge goes to the
  ``_invocation_input_name`` log; ``_invocation_input`` is write-once.
  Readers see the latest name through ``_invocation_input_current``.
* ``DuckConnection.bulk_update`` (an UPDATE) is gone.

Every test body runs under the append-only guard: any UPDATE / DELETE /
upsert on the way raises.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor

from scidb import BaseVariable, PathInput, configure_database, for_each
from scidb.provenance import query as pq
from scidb.store.record_store import record_variable_dtype
from sciduckdb.append_only import guard_enabled

SUBJECTS = ["01", "02"]


@pytest.fixture
def db(tmp_path):
    """A database whose every statement after the open runs under the
    append-only guard. The open itself is not guarded: it still runs
    writes other work packages convert (A5's key-order seed)."""
    _scifor.set_schema([])
    db = configure_database(tmp_path / "a6.duckdb", ["subject"])
    with guard_enabled():
        yield db
    _scifor.set_schema([])
    db.close()


class NativeSig(BaseVariable):
    pass


class BatchSig(BaseVariable):
    pass


class CodecSig(BaseVariable):
    """Custom serialization: saved through ``_save_columnar``."""

    def to_db(self) -> pd.DataFrame:
        return pd.DataFrame({"t": np.asarray(self.data, dtype=float)})

    @classmethod
    def from_db(cls, df: pd.DataFrame):
        return df["t"].to_numpy()


class FromFile(BaseVariable):
    pass


class Scaled(BaseVariable):
    pass


def _log_rows(db, name: str) -> list[tuple]:
    return db._duck.fetchall(
        "SELECT dtype, removed FROM _variables__log WHERE variable_name = ? ORDER BY seq",
        [name],
    )


def _view_dtype(db, name: str):
    row = db._duck.fetchone("SELECT dtype FROM _variables WHERE variable_name = ?", [name])
    return None if row is None else json.loads(row[0])


# ---------------------------------------------------------------------------
# _variables: one function, append-if-changed
# ---------------------------------------------------------------------------


class TestVariablesLog:
    def test_each_save_path_records_one_dtype_row(self, db):
        """Native (save), columnar (custom save) and batch (save_batch) all
        land one row in the log and show in the view."""
        NativeSig.save(np.arange(3.0), db=db, subject="01")
        CodecSig.save(np.arange(3.0), db=db, subject="01")
        db.save_batch(BatchSig, [(np.arange(3.0), {"subject": s}) for s in SUBJECTS])
        for cls in (NativeSig, CodecSig, BatchSig):
            assert len(_log_rows(db, cls.__name__)) == 1, cls.__name__
            assert _view_dtype(db, cls.__name__) is not None
        assert _view_dtype(db, "CodecSig") == {"custom": True}

    def test_resaving_the_same_data_is_a_no_op(self, db):
        NativeSig.save(np.arange(3.0), db=db, subject="01")
        db.save_batch(BatchSig, [(np.arange(3.0), {"subject": s}) for s in SUBJECTS])
        log_before = db._duck.fetchone("SELECT count(*) FROM _variables__log")[0]
        records_before = db._duck.fetchone("SELECT count(*) FROM _record")[0]
        NativeSig.save(np.arange(3.0), db=db, subject="01")
        db.save_batch(BatchSig, [(np.arange(3.0), {"subject": s}) for s in SUBJECTS])
        assert db._duck.fetchone("SELECT count(*) FROM _variables__log")[0] == log_before
        assert db._duck.fetchone("SELECT count(*) FROM _record")[0] == records_before

    def test_unchanged_dtype_appends_nothing_and_a_change_appends_one(self, db):
        duck = db._duck
        assert record_variable_dtype(duck, "Probe", json.dumps({"mode": "a"})) is True
        assert record_variable_dtype(duck, "Probe", json.dumps({"mode": "a"})) is False
        assert _log_rows(db, "Probe") == [(json.dumps({"mode": "a"}), False)]

        assert record_variable_dtype(duck, "Probe", json.dumps({"mode": "b"})) is True
        assert [r[0] for r in _log_rows(db, "Probe")] == [
            json.dumps({"mode": "a"}),
            json.dumps({"mode": "b"}),
        ]
        assert _view_dtype(db, "Probe") == {"mode": "b"}
        assert duck.fetchall("SELECT count(*) FROM _variables WHERE variable_name = 'Probe'") == [(1,)]

    def test_a_dtype_change_keeps_the_description(self, db):
        from scidb.store import tables

        from sciduckdb import append_log

        append_log.append(
            db._duck,
            tables.VARIABLES.log,
            [{"variable_name": "Probe", "dtype": "{}", "description": "kept"}],
        )
        record_variable_dtype(db._duck, "Probe", json.dumps({"mode": "b"}))
        assert db._duck.fetchone(
            "SELECT description FROM _variables WHERE variable_name = 'Probe'"
        ) == ("kept",)

    def test_a_removed_registration_is_a_tombstone(self, db):
        """MATLAB ``BaseVariable.clear`` removes a registration this way
        (its DELETE on ``_variables`` would hit the view)."""
        from scidb.store import tables

        from sciduckdb import append_log

        NativeSig.save(np.arange(3.0), db=db, subject="01")
        assert append_log.remove(
            db._duck, tables.VARIABLES.log, [{"variable_name": "NativeSig"}]
        ) == 1
        assert _view_dtype(db, "NativeSig") is None
        assert [r[1] for r in _log_rows(db, "NativeSig")] == [False, True]
        # Saving again registers it afresh.
        NativeSig.save(np.arange(3.0), db=db, subject="02")
        assert _view_dtype(db, "NativeSig") is not None

    def test_list_variables_still_reports_created_at(self, db):
        NativeSig.save(np.arange(3.0), db=db, subject="01")
        df = db.list_variables()
        assert list(df.columns) == ["variable_name", "created_at", "description"]
        assert df.loc[df.variable_name == "NativeSig", "created_at"].notna().all()

    def test_no_other_writer_of_variables(self):
        """All three save paths go through ``record_variable_dtype``: no
        ``INSERT INTO _variables`` anywhere else (source or tests)."""
        repo = Path(__file__).resolve().parents[2]
        pattern = re.compile(r"INTO\s+_variables\b", re.IGNORECASE)
        hits = []
        for dirpath, dirnames, filenames in os.walk(repo):
            # Skip hidden folders (.git, .claude, venvs) and installed code.
            dirnames[:] = [
                d for d in dirnames
                if not d.startswith(".") and d not in {"node_modules", "site-packages", "__pycache__"}
            ]
            for filename in filenames:
                if not filename.endswith((".py", ".m")):
                    continue
                path = Path(dirpath) / filename
                if path.resolve() == Path(__file__).resolve():
                    continue
                text = path.read_text(encoding="utf-8", errors="ignore")
                hits += [
                    f"{path.relative_to(repo)}:{text.count(chr(10), 0, m.start()) + 1}"
                    for m in pattern.finditer(text)
                ]
        assert hits == []


# ---------------------------------------------------------------------------
# PathInput spec: the log follows moved files; _constant is write-once
# ---------------------------------------------------------------------------


def _tree(root: Path, text: str) -> Path:
    for subject in SUBJECTS:
        (root / subject).mkdir(parents=True, exist_ok=True)
        (root / subject / "a.txt").write_text(text)
    return root


def read_number(filepath):
    with open(filepath) as handle:
        return float(handle.read().strip())


def _run_pathinput(root: Path) -> None:
    for_each(
        read_number,
        {"filepath": PathInput("{subject}/a.txt", root_folder=str(root), name="FileA")},
        [FromFile],
        subject=SUBJECTS,
    )


class TestPathInputSpecLog:
    def test_moved_files_show_the_new_spec_and_the_log_keeps_the_old(self, db, tmp_path):
        first = _tree(tmp_path / "first", "1")
        _run_pathinput(first)
        constant_before = db._duck.fetchall("SELECT * FROM _constant ORDER BY record_id")
        [(rid, n)] = db._duck.fetchall(
            "SELECT record_id, count(*) FROM _pathinput_spec__log GROUP BY record_id"
        )
        assert n == 1

        moved = _tree(tmp_path / "moved", "1")
        _run_pathinput(moved)

        specs = [
            r[0]
            for r in db._duck.fetchall(
                "SELECT value_repr FROM _pathinput_spec__log WHERE record_id = ? ORDER BY seq",
                [rid],
            )
        ]
        assert len(specs) == 2
        assert str(first) in specs[0] and str(moved) in specs[1]
        # Readers see the latest spec.
        [(current,)] = db._duck.fetchall(
            "SELECT value_repr FROM _constant_current WHERE record_id = ?", [rid]
        )
        assert str(moved) in current
        [inv] = {
            r[0]
            for r in db._duck.fetchall(
                "SELECT io.invocation_id FROM _invocation_output io "
                "JOIN _invocation i USING (invocation_id) WHERE i.function_name = 'read_number'"
            )
        }
        assert str(moved) in pq.invocation_path_inputs(db._duck, inv)["filepath"]
        # _constant itself is write-once.
        assert db._duck.fetchall("SELECT * FROM _constant ORDER BY record_id") == constant_before

    def test_rerun_over_the_same_files_appends_nothing(self, db, tmp_path):
        root = _tree(tmp_path / "data", "1")
        _run_pathinput(root)
        _run_pathinput(root)
        assert db._duck.fetchone("SELECT count(*) FROM _pathinput_spec__log")[0] == 1


# ---------------------------------------------------------------------------
# Declared names: the latest run's naming, append-only
# ---------------------------------------------------------------------------


def scale(signal, factor):
    return signal * factor


def _run_named(name: str) -> None:
    for_each(
        scale,
        inputs={"signal": NativeSig, "factor": 2},
        outputs=[Scaled],
        subject=SUBJECTS,
        parameter_names={"factor": name},
    )


class TestDeclaredNameLog:
    def test_a_renamed_parameter_appends_and_the_edge_stays(self, db):
        for s in SUBJECTS:
            NativeSig.save(np.arange(3.0), db=db, subject=s)
        _run_named("first")
        edges_before = db._duck.fetchall("SELECT * FROM _invocation_input ORDER BY ALL")
        assert db._duck.fetchone("SELECT count(*) FROM _invocation_input_name__log")[0] == 0

        _run_named("first")  # same name: nothing to record
        assert db._duck.fetchone("SELECT count(*) FROM _invocation_input_name__log")[0] == 0

        _run_named("second")
        logged = db._duck.fetchall("SELECT DISTINCT declared_name FROM _invocation_input_name__log")
        assert logged == [("second",)]
        names = {
            r[0]
            for r in db._duck.fetchall(
                "SELECT declared_name FROM _invocation_input_current WHERE param_name = 'factor'"
            )
        }
        assert names == {"second"}
        assert db._duck.fetchall("SELECT * FROM _invocation_input ORDER BY ALL") == edges_before

        _run_named("first")  # back to the first name: the log records the change
        names = {
            r[0]
            for r in db._duck.fetchall(
                "SELECT declared_name FROM _invocation_input_current WHERE param_name = 'factor'"
            )
        }
        assert names == {"first"}


def test_bulk_update_is_gone():
    from sciduckdb import DuckConnection

    assert not hasattr(DuckConnection, "bulk_update")
