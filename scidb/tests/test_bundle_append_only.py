"""Bundle import and export in an append-only database (plan WP A7, D13).

The promises:

* ``table_copy.load`` refuses a target table that holds rows, names it and
  its row count, and writes nothing (it never empties a table);
* an append-only log table travels as its whole log, loads in its original
  ``seq`` order and is renumbered from the target's ``_append_seq``;
* an import makes a new database WITHOUT starter rows: it holds exactly the
  bundle's rows;
* export redaction transforms values while copying (no UPDATE/DELETE, even
  in the scratch copy) and still refuses an export that leaks a path.

The table_copy and redaction calls run under the append-only guard. The
end-to-end import runs without it: ``configure_database`` still deletes
from ``_schema_key_order`` (key_orders.py, another work package's table).
"""

from __future__ import annotations

import json

import numpy as np
import pytest

from sciduckdb import LogTable, append_log
from sciduckdb.connection import DuckConnection

from scidb.project import table_copy
from scidb.project.bundle import ExportOptions, import_project
from scidb.project.path_redaction import PathRedaction, redact_tables

from test_bundle import BundleOut, _export, _with_history, project  # noqa: F401

POS = LogTable(
    "_t_positions",
    columns={"pipeline_id": "VARCHAR", "node_id": "VARCHAR", "x": "DOUBLE"},
    keys=("pipeline_id", "node_id"),
)
OTHER = LogTable("_t_other", columns={"k": "VARCHAR", "v": "VARCHAR"}, keys=("k",))


def _log_rows(duck, log):
    return duck.fetchall(
        f'SELECT pipeline_id, node_id, x, removed, change_id, seq FROM "{log.log_name}" ORDER BY seq'
    )


def test_load_refuses_a_target_table_with_rows_and_writes_nothing():
    a = DuckConnection(":memory:")
    a.execute("CREATE TABLE t_a (k VARCHAR PRIMARY KEY)")
    a.execute("CREATE TABLE t_b (k VARCHAR)")
    a.execute("INSERT INTO t_a VALUES ('x')")
    a.execute("INSERT INTO t_b VALUES ('y')")
    files = table_copy.dump(a, ["t_b", "t_a"])
    a.close()

    b = DuckConnection(":memory:")
    b.execute("CREATE TABLE t_a (k VARCHAR PRIMARY KEY)")
    b.execute("INSERT INTO t_a VALUES ('mine'), ('also mine')")
    try:
        with pytest.raises(table_copy.TargetNotEmptyError) as err:
            table_copy.load(b, files)
        assert err.value.nonempty == {"t_a": 2}
        assert "t_a (2 row(s))" in str(err.value)
        # Nothing written: t_b (listed first) was never created, t_a untouched.
        assert not b.fetchall("SELECT 1 FROM duckdb_tables() WHERE table_name = 't_b'")
        assert b.fetchall("SELECT k FROM t_a ORDER BY k") == [("also mine",), ("mine",)]
    finally:
        b.close()


def test_a_log_table_loads_in_seq_order_renumbered_from_the_target():
    a = DuckConnection(":memory:")
    append_log.ensure_log(a, POS)
    append_log.ensure_log(a, OTHER)
    with a.change("c1"):
        append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 1.0}])
    append_log.append(a, OTHER, [{"k": "a", "v": "1"}])  # interleaves seq
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "2", "x": 2.0}])
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 5.0}])
    append_log.remove(a, POS, [{"pipeline_id": "p", "node_id": "2"}])
    source = _log_rows(a, POS)
    source_view = a.fetchall('SELECT * FROM "_t_positions" ORDER BY node_id')
    files = table_copy.dump(a, ["_t_positions"])  # the VIEW name dumps the log
    a.close()

    spec = json.loads(files[table_copy.TABLES_FILE])
    assert list(spec["tables"]) == ["_t_positions__log"]
    assert spec["tables"]["_t_positions__log"]["log"] is True

    b = DuckConnection(":memory:")
    append_log.ensure_log(b, POS)
    append_log.ensure_log(b, OTHER)
    # The target's sequence has already moved on (other tables wrote).
    append_log.append(b, OTHER, [{"k": str(i), "v": "x"} for i in range(7)])
    used = b.fetchone('SELECT max(seq) FROM "_t_other__log"')[0]
    try:
        out = table_copy.load(b, files)
        loaded = _log_rows(b, POS)
        # Same history, same order; only seq differs, contiguous past the target's.
        assert [r[:5] for r in loaded] == [r[:5] for r in source]
        new_seqs = [r[5] for r in loaded]
        assert new_seqs == list(range(used + 1, used + 1 + len(source)))
        assert out["renumbered"]["_t_positions__log"] == {
            "to": [new_seqs[0], new_seqs[-1]],
            "block": {"from": [source[0][5], source[-1][5]], "to": [new_seqs[0], new_seqs[-1]]},
        }
        assert b.fetchall('SELECT * FROM "_t_positions" ORDER BY node_id') == source_view
        # The sequence continues after the loaded history: no collision.
        append_log.append(b, POS, [{"pipeline_id": "p", "node_id": "3", "x": 3.0}])
        assert _log_rows(b, POS)[-1][5] > new_seqs[-1]
    finally:
        b.close()


def test_seq_tables_are_renumbered_together_keeping_the_global_order():
    """Two logs and a write-once table drawing seq from ``_append_seq`` (the
    shape of ``_data_clear``) are renumbered as ONE block: the interleaving of
    their rows across tables survives the import (history stays linear)."""
    a = DuckConnection(":memory:")
    append_log.ensure_log(a, POS)
    append_log.ensure_log(a, OTHER)
    a.execute(
        "CREATE TABLE _t_marker (seq BIGINT DEFAULT nextval('_append_seq') PRIMARY KEY, "
        "reason VARCHAR NOT NULL)"
    )
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 1.0}])
    a.execute("INSERT INTO _t_marker (reason) VALUES ('first clear')")
    append_log.append(a, OTHER, [{"k": "a", "v": "1"}])
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 2.0}])
    a.execute("INSERT INTO _t_marker (reason) VALUES ('second clear')")

    def order(duck):
        return [r[0] for r in duck.fetchall(
            "SELECT what FROM ("
            "SELECT seq, 'pos ' || CAST(x AS VARCHAR) AS what FROM _t_positions__log UNION ALL "
            "SELECT seq, 'other ' || v FROM _t_other__log UNION ALL "
            "SELECT seq, 'marker ' || reason FROM _t_marker) ORDER BY seq"
        )]

    source = order(a)
    files = table_copy.dump(a, ["_t_positions", "_t_marker", "_t_other"])
    a.close()
    spec = json.loads(files[table_copy.TABLES_FILE])
    assert spec["tables"]["_t_marker"]["seq"] is True
    assert "log" not in spec["tables"]["_t_marker"]

    b = DuckConnection(":memory:")
    b.execute("CREATE SEQUENCE _append_seq")
    b.execute("SELECT nextval('_append_seq') FROM range(40)")  # the target moved on
    try:
        out = table_copy.load(b, files)
        assert order(b) == source
        assert min(lo for lo, _ in (r["to"] for r in out["renumbered"].values())) == 41
        assert set(out["renumbered"]) == {"_t_positions__log", "_t_marker", "_t_other__log"}
    finally:
        b.close()


def test_a_log_table_loads_into_a_database_that_lacks_it():
    a = DuckConnection(":memory:")
    append_log.ensure_log(a, POS)
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 1.0}])
    files = table_copy.dump(a, ["_t_positions"])
    a.close()

    b = DuckConnection(":memory:")
    try:
        table_copy.load(b, files)
        assert b.fetchall('SELECT node_id, x FROM "_t_positions"') == [("1", 1.0)]
    finally:
        b.close()


def test_a_table_whose_default_draws_a_sequence_loads_where_the_sequence_is_missing():
    """``_schema``'s ``schema_id`` defaults to ``nextval('_schema_id_seq')``
    (WP B1); the export's scratch database has no such sequence, so the load
    creates it before the table (A11 straggler: GUI export with hidden
    locations failed with "_schema_id_seq does not exist")."""
    a = DuckConnection(":memory:")
    a.execute("CREATE SEQUENCE t_id_seq START 1")
    a.execute("CREATE TABLE t_ids (id INTEGER PRIMARY KEY DEFAULT nextval('t_id_seq'), v VARCHAR)")
    a.execute("INSERT INTO t_ids (v) VALUES ('x'), ('y')")
    files = table_copy.dump(a, ["t_ids"])
    a.close()

    b = DuckConnection(":memory:")
    try:
        table_copy.load(b, files)
        assert b.fetchall("SELECT id, v FROM t_ids ORDER BY id") == [(1, "x"), (2, "y")]
        assert b.fetchone("SELECT count(*) FROM duckdb_sequences() WHERE sequence_name = 't_id_seq'")[0] == 1
    finally:
        b.close()


def test_redaction_transforms_while_copying_and_flags_leftovers():
    a = DuckConnection(":memory:")
    a.execute("CREATE TABLE _constant (record_id VARCHAR PRIMARY KEY, value_type VARCHAR, value_repr VARCHAR)")
    spec = {"__type": "PathInput", "name": "RAW", "template": "{subject}.csv",
            "root_folder": "/exporter/data"}
    a.execute("INSERT INTO _constant VALUES ('r1', 'PathInput', ?), ('r2', 'int', '3')",
              [json.dumps(spec)])
    a.execute("CREATE TABLE notes (k VARCHAR PRIMARY KEY, text VARCHAR, n INTEGER)")
    a.execute("INSERT INTO notes VALUES ('a', 'ran from /exporter/data/S01', 1), ('b', 'clean', 2)")
    files = table_copy.dump(a, ["_constant", "notes"])
    a.close()

    redaction = PathRedaction("/home/me/project")
    out, left = redact_tables(files, redaction, "history")
    assert left == []
    assert ("history/_constant", "r1") in redaction.report.hidden

    c = DuckConnection(":memory:")
    try:
        table_copy.load(c, out)
        value = json.loads(c.fetchone("SELECT value_repr FROM _constant WHERE record_id = 'r1'")[0])
        assert value["root_folder"] == "{project_data}" and value["template"] == "{subject}.csv"
        assert c.fetchone("SELECT value_repr FROM _constant WHERE record_id = 'r2'")[0] == "3"
        assert c.fetchall("SELECT k, text, n FROM notes ORDER BY k") == [
            ("a", "ran from <PathInput RAW>/S01", 1), ("b", "clean", 2),
        ]
    finally:
        c.close()

    # A location no rule or needle covers is reported (the export refuses).
    other = PathRedaction("/home/me/project")
    other.note("/elsewhere/raw", "PathInput X")
    b = DuckConnection(":memory:")
    b.execute("CREATE TABLE leak (k VARCHAR, blob VARCHAR[])")
    b.execute("INSERT INTO leak VALUES ('a', ['/elsewhere/raw/S01'])")
    leak_files = table_copy.dump(b, ["leak"])
    b.close()
    _, left = redact_tables(leak_files, other, "history")
    assert left == [("history/leak.blob", "PathInput X", 1)]


def test_import_into_a_fresh_folder_holds_exactly_the_bundles_rows(project, tmp_path):  # noqa: F811
    from scidb.store import tables as table_registry

    root, db = _with_history(project)
    expect = {}
    for t in table_registry.history_tables() + table_registry.data_tables():
        if db._duck.table_exists(t):
            expect[t] = sorted(map(repr, db._duck.fetchall(f'SELECT * FROM "{t}"')))
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    db.close()

    report = import_project(out, tmp_path / "copy")

    from scidb.store.database import get_database

    target = get_database()
    try:
        assert report.sections["history"]["live"] is True
        assert target.starter_rows is False
        for t, rows in expect.items():
            got = sorted(map(repr, target._duck.fetchall(f'SELECT * FROM "{t}"')))
            assert got == rows, t  # no starter rows, nothing lost
        loaded = BundleOut.load(subject="S01", session="1")
        assert np.array_equal(np.asarray(loaded.data), np.array([2.0, 4.0]))
    finally:
        target.close()


def test_the_cleared_marker_travels_with_the_history(project, tmp_path):  # noqa: F811
    """``_data_clear`` (plan D8) is bundled with the history it governs, and
    its seq is renumbered from the importing project's ``_append_seq``."""
    from scidb.store.deleted_records import last_clear, write_clear_marker

    root, db = _with_history(project)
    written = write_clear_marker(db._duck, "tomb-1", "test clear")
    out = _export(project, tmp_path, options=ExportOptions(include_data=True))
    db.close()

    report = import_project(out, tmp_path / "copy")

    from scidb.store.database import get_database

    target = get_database()
    try:
        assert "_data_clear" in report.sections["history"]["history"]["tables"]
        marker = last_clear(target._duck)
        assert marker is not None
        assert (marker.tombstone_id, marker.reason, marker.cleared_at) == (
            written.tombstone_id, written.reason, written.cleared_at,
        )
        lo, hi = report.sections["history"]["history"]["renumbered"]["_data_clear"]["to"]
        assert lo <= marker.seq <= hi
    finally:
        target.close()


def test_a_view_over_a_log_travels_only_with_its_log():
    """A section that lists every view (the data section) but not a log's
    table must not carry that log's view: loading it would name a missing
    ``__log`` table (seen when the GUI pipeline tables became logs, WP A3)."""
    a = DuckConnection(":memory:")
    append_log.ensure_log(a, POS)
    append_log.append(a, POS, [{"pipeline_id": "p", "node_id": "1", "x": 1.0}])
    a.execute("CREATE TABLE t_plain (k VARCHAR)")
    a.execute("CREATE VIEW v_plain AS SELECT * FROM t_plain")
    files = table_copy.dump(a, ["t_plain"], ["_t_positions", "v_plain"])
    a.close()

    spec = json.loads(files[table_copy.TABLES_FILE])
    assert list(spec["views"]) == ["v_plain"]
    b = DuckConnection(":memory:")
    try:
        table_copy.load(b, files)
        assert b.fetchall("SELECT count(*) FROM v_plain") == [(0,)]
    finally:
        b.close()
