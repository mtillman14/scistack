"""Clearing every record while keeping the pipeline (``scidb.store.clear_data``).

``.claude/plan-clear-data.md``; user decisions 2026-10-21. What is pinned:

1. **The plan writes nothing**, and the clear removes exactly what it counted.
2. **Only the variables' data goes** (``<Type>_data`` and ``_record_save``,
   plan D8); lineage, locations (``_schema``), the run log, the variable
   registrations, exclusions, tombstones and pin rows stay, and one cleared
   marker is appended.
3. **A re-run after a clear reproduces the same record ids** (content
   identity is untouched).
4. **An emptied table takes a new column set** on the next save.
5. **All or nothing**: a failure, a changed plan or a missing reason deletes
   nothing.
6. Pins are released; one tombstone is written; ``--backup`` copies the file.
7. **A GUI project is refused** (its canvas is partly derived from history).
8. **Every scidb table is classified** as cleared or kept, so a new history
   table cannot survive a clear unnoticed.
"""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import scifor as _scifor
from scidb import BaseVariable, ColumnSetChangedError, configure_database, for_each
from scidb.store import clear_data as clear_mod
from scidb.store.clear_data import (
    CLEARED_TABLES,
    KEPT_TABLES,
    ClearRefused,
    clear_data,
    clear_plan,
)
from scidb.store.exclusions import exclude_schema
from scidb.inspect.cli import main as cli_main
from scidb.store.variant_delete import tombstones
from scidb.store.variant_pins import active_pins, pin_history, pin_variant

SCHEMA = ["subject", "trial"]
SUBJECTS = ["01", "02"]


class CdRaw(BaseVariable):
    pass


class CdFiltered(BaseVariable):
    pass


class CdTable(BaseVariable):
    pass


def cd_bandpass(signal, low_hz):
    return np.asarray(signal) * float(low_hz)


def _seed(db):
    for subject in SUBJECTS:
        CdRaw.save(np.array([1.0, 2.0]), subject=subject, trial=1)
    for low in (10, 20):
        for_each(
            cd_bandpass, {"signal": CdRaw, "low_hz": low}, [CdFiltered],
            subject=list(SUBJECTS), trial=[],
        )


def _build(path):
    _scifor.set_schema([])
    db = configure_database(path, SCHEMA)
    _seed(db)
    return db


@pytest.fixture
def db(tmp_path):
    database = _build(tmp_path / "cd.duckdb")
    yield database
    database.close()
    _scifor.set_schema([])


def _n(db, sql: str) -> int:
    return int(db._duck.fetchone(sql)[0])


def _rids(db, type_name: str) -> set:
    """Records of the type that have data (a clear keeps the `_record` rows
    as lineage, plan D2, D8)."""
    return {
        r for (r,) in db._duck.fetchall(
            "SELECT DISTINCT r.record_id FROM _record r JOIN _record_save s "
            "ON s.record_id = r.record_id WHERE r.type = ?",
            [type_name],
        )
    }


def _snapshot(db) -> dict:
    duck = db._duck
    return {
        t: _n(db, f'SELECT COUNT(*) FROM "{t}"')
        for t in list(CLEARED_TABLES) + ["_run", CdRaw.table_name(), CdFiltered.table_name()]
        if duck.table_exists(t)
    }


class TestPlan:
    def test_the_plan_writes_nothing_and_counts_by_variable(self, db):
        before = _snapshot(db)
        plan = clear_plan(db)
        assert _snapshot(db) == before
        assert plan.by_variable == {"CdFiltered": 4, "CdRaw": 2}
        assert plan.total_records == 6
        assert plan.runs_kept >= 2
        assert plan.table_rows[CdFiltered.table_name()] == 4
        assert not plan.has_canvas


class TestClear:
    def test_records_and_history_go_the_run_log_stays(self, db):
        runs_before = _n(db, "SELECT COUNT(*) FROM _run")
        variables_before = db._duck.fetchall("SELECT * FROM _variables ORDER BY 1")
        clear_data(db, "debugging")
        for table in CLEARED_TABLES:
            if db._duck.table_exists(table):
                assert _n(db, f'SELECT COUNT(*) FROM "{table}"') == 0, table
        assert _n(db, f'SELECT COUNT(*) FROM "{CdFiltered.table_name()}"') == 0
        assert _n(db, "SELECT COUNT(*) FROM _run") == runs_before
        assert db._duck.fetchall("SELECT * FROM _variables ORDER BY 1") == variables_before
        # The views are still queryable.
        assert _n(db, f'SELECT COUNT(*) FROM "{CdFiltered.view_name()}"') == 0

    def test_a_rerun_reproduces_the_same_record_ids(self, db):
        raw, filtered = _rids(db, "CdRaw"), _rids(db, "CdFiltered")
        clear_data(db, "debugging")
        assert _rids(db, "CdFiltered") == set()
        _seed(db)
        assert _rids(db, "CdRaw") == raw
        assert _rids(db, "CdFiltered") == filtered

    def test_an_emptied_table_takes_a_new_column_set(self, db):
        CdTable.save(pd.DataFrame({"a": [1.0, 2.0]}), subject="01", trial=1)
        with pytest.raises(ColumnSetChangedError):
            CdTable.save(pd.DataFrame({"b": [1.0]}), subject="02", trial=1)
        clear_data(db, "new columns")
        CdTable.save(pd.DataFrame({"b": [1.0]}), subject="02", trial=1)
        assert db.stored_data_columns(CdTable.table_name()) == ["b"]

    def test_the_locations_and_lineage_stay(self, db):
        """Plan D8 (2026-12-07) supersedes the 2026-11-17 decision to empty
        ``_schema``: the database never deletes a row (D1), and the kept
        ``_record`` rows (lineage, D2) point at these locations."""
        schema_rows = _n(db, "SELECT COUNT(*) FROM _schema")
        records = _n(db, "SELECT COUNT(*) FROM _record")
        invocations = _n(db, "SELECT COUNT(*) FROM _invocation")
        clear_data(db, "debugging")
        assert _n(db, "SELECT COUNT(*) FROM _schema") == schema_rows
        # The stored location rows stay; which of them COUNT is plan D16
        # (TestLocationsAfterAClear).
        assert len(db._duck.distinct_schema_values("subject")) == len(SUBJECTS)
        assert _n(db, "SELECT COUNT(*) FROM _record") == records
        assert _n(db, "SELECT COUNT(*) FROM _invocation") == invocations
        assert _n(db, "SELECT COUNT(*) FROM _data_clear") == 1

    def test_declarations_and_audit_survive_pins_are_released(self, db):
        exclude_schema("bad subject", db=db, subject="02")
        pin_variant(db, CdFiltered, {"cd_bandpass.low_hz": 10}, "the good one")
        assert "CdFiltered" in active_pins(db)
        overrides = _n(db, "SELECT COUNT(*) FROM __scidb_schema_overrides")

        result = clear_data(db, "debugging")
        assert result.released_pins == ["CdFiltered"]
        assert active_pins(db) == {}
        assert len(pin_history(db, "CdFiltered")) == 1, "the pin row is kept"
        assert _n(db, "SELECT COUNT(*) FROM __scidb_schema_overrides") == overrides
        (stone,) = tombstones(db)
        assert stone.reason == "debugging"
        assert stone.targets == [{"all": True}]
        assert stone.by_variable == {"CdFiltered": 4, "CdRaw": 2}


CALLS: list = []


def cd_count(signal):
    CALLS.append(np.asarray(signal).tolist())
    return np.asarray(signal)


def _run_all(**kw):
    """for_each over every stored subject (`subject=[]`); returns the calls."""
    CALLS.clear()
    for_each(cd_count, {"signal": CdRaw}, [CdTable], subject=[], trial=[], **kw)
    return list(CALLS)


def _expected_subjects(db, variable) -> list:
    from scidb.provenance.expectation import expectation

    return [r.values.get("subject") for r in expectation(db, variable).rows]


class TestLocationsAfterAClear:
    """Plan D9 and D16 (2026-12-08). The spirit of v0.4.27's
    ``test_the_data_addresses_go_too`` (user, 2026-11-17), now without
    deleting `_schema` rows: after a clear, ``for_each(subject=[])`` does not
    iterate the old subjects and nothing is "expected but missing" there."""

    def test_after_a_clear_nothing_is_iterated_or_expected(self, db):
        from scidb.provenance.expectation import expectation

        clear_data(db, "debugging")
        assert db.distinct_schema_values("subject") == []
        assert db.distinct_schema_combinations(SCHEMA) == []
        assert _run_all(skip_computed=False) == []
        assert _rids(db, "CdTable") == set(), "no empty results saved"
        for variable in ("CdRaw", "CdFiltered"):
            result = expectation(db, variable)
            assert result.rows == [], [(r.values, r.status) for r in result.rows]
            assert result.problems == []

    def test_a_cleared_input_is_absent_even_where_other_data_is_new(self, db):
        """Subject 05 gets new data of another variable after the clear, so
        it is a location; the cleared input still has no data there (D9)."""
        clear_data(db, "debugging")
        CdTable.save(np.array([9.0]), subject="05", trial=1)
        assert db.distinct_schema_values("subject") == ["05"]
        assert _run_all(skip_computed=False) == []

    def test_a_new_save_after_a_clear_is_the_only_location(self, db):
        from scidb.provenance.expectation import expectation

        clear_data(db, "debugging")
        CdRaw.save(np.array([3.0]), subject="03", trial=1)
        assert db.distinct_schema_values("subject") == ["03"]
        assert _run_all() == [[3.0]]
        assert _expected_subjects(db, "CdTable") == ["03"]
        result = expectation(db, "CdRaw")
        assert [(r.values.get("subject"), r.status) for r in result.rows] == [("03", "present")]
        assert result.problems == []

    def test_a_resave_at_an_old_location_counts_again(self, db):
        clear_data(db, "debugging")
        CdRaw.save(np.array([1.0, 2.0]), subject="02", trial=1)
        assert db.distinct_schema_values("subject") == ["02"]
        assert _run_all() == [[1.0, 2.0]]

    def test_the_rule_is_a_no_op_without_a_clear(self, db):
        """Never cleared: every stored location counts, as before D16, even
        one whose only record is a lineage-only internal record or another
        variable's."""
        CdTable.save(np.array([9.0]), subject="05", trial=1)
        assert db.distinct_schema_values("subject") == ["01", "02", "05"]
        assert db.distinct_schema_values("subject") == db._duck.distinct_schema_values("subject")
        assert db.distinct_schema_combinations(SCHEMA) == db._duck.distinct_schema_combinations(SCHEMA)
        # 05 has no CdRaw: skipped, never called with an empty array.
        assert _run_all() == [[1.0, 2.0], [1.0, 2.0]]


class TestDeletedInputIsAbsent:
    """Plan D9: a record whose data a variant delete removed is absent for
    for_each's input loading: no call with an empty array."""

    def _delete_raw(self, db, subjects):
        from scidb.store.variant_delete import delete_variant

        rids = [
            r for (r,) in db._duck.fetchall(
                "SELECT r.record_id FROM _record r JOIN _schema s ON s.schema_id = r.schema_id "
                "WHERE r.type = 'CdRaw' AND s.subject IN ("
                + ", ".join("?" * len(subjects)) + ")",
                list(subjects),
            )
        ]
        delete_variant(db, [{"variable": "CdRaw", "record_ids": rids}], "bad file")

    def test_one_location_deleted(self, db):
        self._delete_raw(db, ["02"])
        assert _run_all(skip_computed=False) == [[1.0, 2.0]]

    def test_every_location_deleted(self, db):
        self._delete_raw(db, SUBJECTS)
        assert _run_all(skip_computed=False) == []
        assert _rids(db, "CdTable") == set(), "no empty results saved"
        assert _expected_subjects(db, "CdRaw") == []

    def test_a_never_saved_input_is_never_an_empty_call(self, db):
        class CdNever(BaseVariable):
            pass

        CALLS.clear()
        for_each(cd_count, {"signal": CdNever}, [CdTable], subject=[], trial=[])
        assert CALLS == []


class TestAtomic:
    def test_a_failure_deletes_nothing(self, db, monkeypatch):
        before = _snapshot(db)

        def failing(*_a, **_k):
            raise RuntimeError("simulated failure")

        monkeypatch.setattr("scidb.store.variant_delete.write_tombstone", failing)
        with pytest.raises(RuntimeError, match="simulated"):
            clear_data(db, "x")
        assert _snapshot(db) == before
        assert tombstones(db) == []

    def test_a_changed_plan_is_refused(self, db):
        before = _snapshot(db)
        with pytest.raises(ValueError, match="changed since the plan"):
            clear_data(db, "x", expect_fingerprint="0000000000000000")
        assert _snapshot(db) == before

    def test_a_reason_is_required(self, db):
        with pytest.raises(ValueError, match="reason"):
            clear_data(db, "  ")


class TestCanvasAndBackup:
    def test_a_gui_project_is_refused(self, db):
        db._duck.execute("CREATE TABLE _pipelines (pipeline_id VARCHAR)")
        before = _snapshot(db)
        assert clear_plan(db).has_canvas
        with pytest.raises(ClearRefused, match="GUI canvas"):
            clear_data(db, "x")
        assert _snapshot(db) == before
        clear_data(db, "x", allow_canvas=True)
        assert _n(db, "SELECT COUNT(*) FROM _record_save") == 0

    def test_backup_copies_the_file_first(self, db):
        result = clear_data(db, "x", backup=True)
        path = result.backup_path
        assert path is not None and path.is_file() and path.stat().st_size > 0
        assert path.name.startswith(db.dataset_db_path.name + ".bak-")
        assert path.suffix != ".duckdb", "discovery must never mistake it for a project"

    def test_backup_holds_every_record_and_never_reopens_the_live_file(self, db, monkeypatch):
        """Windows locks an open DuckDB file exclusively, so a file copy of it
        failed with PermissionError (2026-11-17). Simulate that lock: any
        attempt to open the live file outside DuckDB raises. The backup must
        still succeed, and hold the data as it was before the clear."""
        import builtins
        from pathlib import Path

        import duckdb

        live = str(Path(db.dataset_db_path).resolve())
        real_open = builtins.open

        def locked_open(file, *a, **k):
            if isinstance(file, (str, Path)) and str(Path(file).resolve()) == live:
                raise PermissionError(13, "Permission denied", str(file))
            return real_open(file, *a, **k)

        monkeypatch.setattr(builtins, "open", locked_open)
        records_before = _n(db, "SELECT COUNT(*) FROM _record")
        filtered_before = _n(db, f'SELECT COUNT(*) FROM "{CdFiltered.table_name()}"')
        result = clear_data(db, "x", backup=True)
        monkeypatch.undo()

        assert _n(db, "SELECT COUNT(*) FROM _record_save") == 0
        con = duckdb.connect(str(result.backup_path), read_only=True)
        try:
            assert con.execute("SELECT COUNT(*) FROM _record").fetchone()[0] == records_before
            assert (
                con.execute(f'SELECT COUNT(*) FROM "{CdFiltered.table_name()}"').fetchone()[0]
                == filtered_before
            )
        finally:
            con.close()


class TestClassification:
    def test_every_scidb_table_is_classified(self, db):
        """Every table a used database holds (data tables aside) is either
        emptied or kept with a reason in ``clear_data``."""
        exclude_schema("x", db=db, subject="02")
        pin_variant(db, CdFiltered, {"cd_bandpass.low_hz": 10}, "x")
        clear_data(db, "x")  # creates the tombstone table too
        duck = db._duck
        data_tables = {t for (t,) in duck.fetchall("SELECT DISTINCT table_name FROM _registered_types")}
        from sciduckdb.append_log import LOG_SUFFIX

        # An append-only table is classified under its declared name (the
        # view readers query), not its ``<name>__log`` storage (WP A6).
        tables = {
            t.removesuffix(LOG_SUFFIX)
            for (t,) in duck.fetchall(
                "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main'"
            )
        }
        # An append-only table is stored as `<name>__log` behind a view `<name>`.
        tables = {t[: -len("__log")] if t.endswith("__log") else t for t in tables}
        unclassified = sorted(tables - data_tables - set(CLEARED_TABLES) - set(KEPT_TABLES))
        assert unclassified == [], (
            "classify each table where it is declared, in scidb/store/tables.py "
            "(TableDecl cleared=True, or kept_reason=...)"
        )

    def test_kept_and_cleared_do_not_overlap(self):
        assert not set(CLEARED_TABLES) & set(KEPT_TABLES)
        assert "_run" in KEPT_TABLES and "_run_invocation" in KEPT_TABLES
        # Plan D8: a clear deletes only the variables' data. Besides every
        # `<Type>_data` table, that is the save events, and nothing else.
        assert CLEARED_TABLES == ("_record_save",)


@pytest.fixture
def db_path(tmp_path):
    path = tmp_path / "cd_cli.duckdb"
    _build(path).close()
    _scifor.set_schema([])
    return path


class TestCli:
    def test_dry_run_then_clear(self, db_path, capsys):
        base = ["--db", str(db_path)]
        rc = cli_main(base + ["clear-data", "--reason", "debug", "--json"])
        out = capsys.readouterr().out
        assert rc == 0, out
        plan = json.loads(out)
        assert plan["by_variable"] == {"CdFiltered": 4, "CdRaw": 2}

        rc = cli_main(base + ["clear-data", "--reason", "debug"])
        assert "Nothing was deleted" in capsys.readouterr().out

        rc = cli_main(base + ["clear-data", "--reason", "debug", "--yes",
                              "--fingerprint", plan["fingerprint"]])
        out = capsys.readouterr().out
        assert rc == 0, out
        assert "clear_data" in out and "kept" in out

    def test_cli_refuses_a_gui_project(self, db_path, capsys):
        import duckdb

        con = duckdb.connect(str(db_path))
        con.execute("CREATE TABLE _pipelines (pipeline_id VARCHAR)")
        con.close()
        rc = cli_main(["--db", str(db_path), "clear-data", "--reason", "x", "--yes"])
        captured = capsys.readouterr()
        assert rc == 1
        assert "GUI canvas" in captured.err


def test_module_reads_the_table_registry():
    """The classification is read from scidb.store.tables, not restated."""
    from scidb.store import tables

    assert clear_mod.CLEARED_TABLES == tables.cleared_tables()
    assert clear_mod.KEPT_TABLES == tables.kept_tables()
    assert all(KEPT_TABLES.values()), "every kept table says why"
