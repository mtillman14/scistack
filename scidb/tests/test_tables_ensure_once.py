"""``tables.ensure`` runs a table's DDL once per open of the file.

Why: the GUI's stores ensure their tables on nearly every read. On
2026-12-08 one canvas build ran 1306 statements, 1140 of them
``CREATE ... IF NOT EXISTS`` no-ops taking 47% of the build
(``.claude/plan-get-pipeline-perf.md``). These tests hold the three
conditions under which skipping the DDL stays correct: the same open, the
same schema keys, and a CREATE that cannot be rolled back.
"""

import pytest

from sciduckdb import statement_tally
from scidb.store import tables
from scidb.store.sciduck import SciDuck

PROBE = tables.declare(
    tables.TableDecl(
        "_ensure_once_probe",
        ("CREATE TABLE IF NOT EXISTS _ensure_once_probe (a INTEGER)",),
        owner="tests",
    )
)


def _creates(fn) -> int:
    with statement_tally("t") as tally:
        fn()
    return tally.by_kind.get("CREATE", [0])[0]


@pytest.fixture
def duck(tmp_path):
    d = SciDuck(tmp_path / "e.duckdb", dataset_schema=["subject"])
    yield d
    d.close()


def test_second_ensure_on_the_same_open_runs_no_ddl(duck):
    assert _creates(lambda: tables.ensure(duck, PROBE.name)) == 1
    assert _creates(lambda: tables.ensure(duck, PROBE.name)) == 0
    assert tables.ensure(duck, PROBE.name) == 1  # still reported as ensured


def test_reopen_ensures_afresh(duck):
    tables.ensure(duck, PROBE.name)
    duck.close()
    duck.reopen()
    assert duck.open_memo == {}
    assert _creates(lambda: tables.ensure(duck, PROBE.name)) == 1


def test_ensure_inside_a_transaction_is_not_remembered(duck):
    """A CREATE in a transaction that rolls back is undone; remembering it
    would make every later ensure skip a table that is not there."""

    class Boom(Exception):
        pass

    with pytest.raises(Boom):
        with duck.transaction("probe"):
            tables.ensure(duck, PROBE.name)
            raise Boom
    assert not duck.table_exists(PROBE.name)
    assert _creates(lambda: tables.ensure(duck, PROBE.name)) == 1
    assert duck.table_exists(PROBE.name)


def test_other_schema_keys_run_the_ddl_again(duck):
    tables.ensure(duck, PROBE.name, schema_keys=["subject"])
    assert _creates(lambda: tables.ensure(duck, PROBE.name, schema_keys=["subject", "trial"])) == 1


def test_another_connection_has_its_own_memory(tmp_path, duck):
    tables.ensure(duck, PROBE.name)
    other = SciDuck(tmp_path / "other.duckdb", dataset_schema=["subject"])
    try:
        assert _creates(lambda: tables.ensure(other, PROBE.name)) == 1
    finally:
        other.close()


def test_a_table_ensured_before_a_transaction_costs_nothing_inside_it(duck):
    """One settings save ran 1080 CREATEs (2026-12-23): inside a transaction
    nothing remembered was used. What is remembered was created outside one,
    so no rollback can undo it."""
    tables.ensure(duck, PROBE.name)

    def inside():
        with duck.transaction("probe"):
            tables.ensure(duck, PROBE.name)

    assert _creates(inside) == 0
