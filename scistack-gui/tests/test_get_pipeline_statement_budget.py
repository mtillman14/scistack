"""How many SQL statements one canvas build runs (``get_pipeline``).

A 3–5 s ``get_pipeline`` for ~10 nodes (scistack-debug.log 2026-12-08) was
~40 steps of 50–150 ms, many repeating the same read: node config 5x,
Visibility 3x, positions 2x, one variable's current records twice
(``.claude/plan-get-pipeline-perf.md``). This prints the build's statement
tally and guards that the count does not grow. Phase 2 of the plan lowers
``BUDGET`` as each repeat is removed.
"""

from sciduckdb import statement_tally
from scistack_gui.services.pipeline_service import get_pipeline_graph

#: Statements one build of the populated_db canvas may run. Measured 1306 on
#: 2026-12-08 (1140 of them `CREATE ... IF NOT EXISTS` re-ensuring tables that
#: already exist: 47% of the build). 166 once tables.ensure ran each table's
#: DDL once per open; 147 once the root-row check did too; 126 once the
#: outdated check reused canvas_variants' cards; 122 once the build read
#: scidb_current_record() once (current_record_snapshot; all 2026-12-08);
#: 101 once DuckConnection.table_exists remembered its answers (2026-12-18,
#: .claude/plan-get-pipeline-pileup.md); 79 once an exact repeat was answered
#: from memory (sciduckdb.read_memo, 2026-12-26).
#: Plus ~10% headroom. Lower it as repeats are removed; never raise it
#: without saying why here.
BUDGET = 87


def test_one_canvas_build_stays_within_its_statement_budget(populated_db, capsys):
    get_pipeline_graph(populated_db, "main")  # first build: tables, caches
    with statement_tally("get_pipeline") as tally:
        get_pipeline_graph(populated_db, "main")
    with capsys.disabled():
        print("\n" + tally.summary(top=15))
    if BUDGET is not None:
        assert tally.count <= BUDGET, tally.summary(top=10)


#: Statements a tab that draws none of the steps may run. Below ``BUDGET``
#: because its steps are not checked (3a of the plan above): 79 on 2026-12-21,
#: then 50 once the variant details were read only for the variables drawn
#: (3d), 45 with sciduckdb.read_memo (2026-12-26). Plus ~10% headroom.
EMPTY_TAB_BUDGET = 50


def test_a_tab_that_draws_no_step_does_not_pay_for_them(populated_db, capsys):
    from scistack_gui.stores import pipeline_store

    tab = pipeline_store.create_hypothesis(populated_db, "empty")
    get_pipeline_graph(populated_db, tab)
    with statement_tally("get_pipeline") as tally:
        get_pipeline_graph(populated_db, tab)
    with capsys.disabled():
        print("\n" + tally.summary(top=3))
    assert tally.count <= EMPTY_TAB_BUDGET, tally.summary(top=10)
