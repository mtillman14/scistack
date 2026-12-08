"""``pipeline_store._seed_root`` reads the root rows once per open of the file.

It ran on every ``_ensure_tables`` call, 19 times per canvas build
(2026-12-08, ``.claude/plan-get-pipeline-perf.md``). The memo lives in
``DuckConnection.open_memo``; a removal of any pipeline or hypothesis row
forgets it, and so does a reopen.
"""

from sciduckdb import statement_tally
from scistack_gui.ids import ROOT_SCOPE
from scistack_gui.stores import pipeline_store


def _seed_reads(db) -> int:
    with statement_tally("t") as tally:
        pipeline_store._seed_root(db)
    return sum(
        st.count for shape, st in tally.by_shape.items() if "FROM _pipelines WHERE" in shape
    )


def test_root_rows_are_read_once_per_open(populated_db):
    pipeline_store._ensure_tables(populated_db)
    assert _seed_reads(populated_db) == 0


def test_a_pipeline_removal_makes_it_check_again(populated_db):
    pipeline_store._ensure_tables(populated_db)
    pipeline_store._remove(
        populated_db, pipeline_store.PIPELINES, [{"pipeline_id": "no_such_pipeline"}], "test"
    )
    assert _seed_reads(populated_db) == 1
    assert _seed_reads(populated_db) == 0


def test_a_removed_root_is_seeded_again(populated_db):
    """The memo must never hide a missing root row."""
    pipeline_store._ensure_tables(populated_db)
    pipeline_store._remove(
        populated_db, pipeline_store.PIPELINES, [{"pipeline_id": ROOT_SCOPE}], "test"
    )
    pipeline_store._ensure_tables(populated_db)
    duck = pipeline_store._duck(populated_db)
    assert duck.fetchone(
        "SELECT count(*) FROM _pipelines WHERE pipeline_id = ?", [ROOT_SCOPE]
    )[0] == 1


def test_reopen_checks_again(populated_db):
    pipeline_store._ensure_tables(populated_db)
    duck = pipeline_store._duck(populated_db)
    duck.close()
    duck.reopen()
    assert _seed_reads(populated_db) == 1
