"""TableDecl's append-only option (plan-duckdb-owned-state.md §3.1, WP A1).

A declared append-only table is created as ``<name>__log`` plus a view
``<name>`` of the current rows, and an older project file that holds the
table in its plain shape is refused on open (no migration in beta).
"""

import pytest

from sciduckdb import OldTableShapeError, append_log
from scidb.model.exceptions import TableDeclarationError
from scidb.store import tables
from scidb.store.sciduck import SciDuck

DECL = tables.declare(
    tables.TableDecl.log_table(
        "_a1_probe_positions",
        owner="tests",
        columns={"node_id": "VARCHAR", "x": "DOUBLE"},
        keys=("node_id",),
        statements=("CREATE INDEX IF NOT EXISTS _a1_probe_x ON _a1_probe_positions__log (x)",),
    )
)


def test_declared_log_table_is_created_as_log_plus_view(tmp_path):
    assert DECL.append_only and DECL.log.keys == ("node_id",)
    duck = SciDuck(tmp_path / "a1.duckdb", dataset_schema=["subject"])
    try:
        assert tables.ensure(duck, DECL.name) == 1
        assert tables.ensure(duck, DECL.name) == 1  # idempotent
        kinds = dict(duck.fetchall(
            "SELECT table_name, table_type FROM information_schema.tables "
            "WHERE table_name LIKE '_a1_probe_positions%'"
        ))
        assert kinds == {"_a1_probe_positions": "VIEW", "_a1_probe_positions__log": "BASE TABLE"}
        append_log.append(duck, DECL.log, [{"node_id": "a", "x": 1.0}])
        append_log.append(duck, DECL.log, [{"node_id": "a", "x": 2.0}])
        assert duck.fetchall("SELECT node_id, x FROM _a1_probe_positions") == [("a", 2.0)]
        assert duck.fetchone("SELECT count(*) FROM _a1_probe_positions__log") == (2,)
    finally:
        duck.close()


def test_old_shape_table_is_refused_on_open(tmp_path):
    path = tmp_path / "old.duckdb"
    duck = SciDuck(path, dataset_schema=["subject"])
    duck.execute("CREATE TABLE _a1_probe_positions (node_id VARCHAR, x DOUBLE)")
    duck.close()
    for read_only in (False, True):
        duck = SciDuck(path, dataset_schema=["subject"], read_only=read_only)
        try:
            with pytest.raises(OldTableShapeError, match="table _a1_probe_positions has the old shape"):
                tables.ensure(duck, DECL.name)
        finally:
            duck.close()


def test_log_name_must_match_the_declaration():
    from sciduckdb import LogTable

    with pytest.raises(TableDeclarationError, match="LogTable is named"):
        tables.TableDecl(
            "_a1_other", (), owner="tests",
            log=LogTable("_a1_wrong", {"k": "VARCHAR"}, ("k",)),
        )
