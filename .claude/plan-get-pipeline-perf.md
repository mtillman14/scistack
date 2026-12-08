# Plan: why `get_pipeline` takes 3–5 s for ~10 nodes

Source: `/workspace/scistack-debug.log`, 2026-12-08 12:31–12:36, project `afl.duckdb`
(local disk, `C:\Users\...\afl.duckdb`), 14 records per variable, 3 functions.

## Findings (from the log)

- No single hot spot. The ~3.3 s solo call at 12:34:15 (log line 31879; no concurrent
  RPCs) is ~40 steps of 50–150 ms each.
- Phase breakdown (solo call):
  | Phase | ms |
  |---|---|
  | initial loads (node config x2, Visibility, edge_view) | ~390 |
  | pipeline_variants + aggregate | ~200 |
  | pending constants/values + Visibility again | ~150 |
  | run states (`check_multiple_nodes_state`) | ~650 |
  | parameter maps | ~100 |
  | canvas_variants (3x `_find_record`) | ~620 |
  | merge / scope filter / document view | ~230 |
  | second pass (config x2, Visibility, positions, placement status) | ~440 |
  | step_status outdated (FilteredEMG `_find_record` again) | ~230 |
- Repeated work in every call (same counts in all 3 calls sampled):
  - `get_node_configs`: 5x (each is about 5 `load_statements` queries; returns 0 nodes)
  - `Visibility.load`: 3x (~90 ms each)
  - `read_positions_by_scope`: 2x
  - `variant_cards(FilteredEMG)`: 4x, `_find_record(FilteredEMG, latest)`: 2x
  - `_build_upstream_closure`: 6x
  - project config (`scistack.toml` on a UNC share) found 4x
- `_find_record(..., latest)`: SQL 14 ms, **collapse 95–145 ms** for 14 rows. Collapse is
  `_current_record_verdicts` → the `scidb_current_record()` macro over the whole type.
  `current_records_by_schema` (same macro) costs 85–100 ms for 14 rows.
- Every RPC **reopens** the DuckDB file (`lock ACQUIRED (reopen)`), so each build starts
  with a cold buffer cache. Not yet measured how much that costs.
- sciduckdb has **no per-statement timing**, so the log can't separate SQL execution,
  macro planning and Python time.

## Phase 1: diagnostics (do first, no behaviour change)

1. **sciduckdb (owner of statement execution):** time every `fetchall`/`fetchdf`/
   `fetchone`/`execute` inside the lock. Add a contextvar-scoped `statement_tally()`
   context manager that collects (count, total ms, per-SQL-shape totals). DEBUG-log any
   statement over 25 ms with truncated SQL.
2. **get_pipeline (run_service / pipeline build):** wrap the build in `statement_tally()`
   and log one `[timing] get_pipeline` line: phase totals, statement count, SQL ms vs
   wall ms, top 5 SQL shapes by total time.
3. Log the time of the first statement after a reopen (cold cache) against later ones.
4. User reruns the same canvas refresh; we read the numbers.

## Phase 2: fixes (decided after Phase 1 numbers)

- **Load once per build:** one per-build snapshot of node configs, Visibility,
  positions and per-variable current verdicts, passed down to consumers. The loaders stay
  the single owners of each concept; the build only stops re-asking. Covers the
  5x/3x/2x/2x repeats and the second "filter to scope" pass.
- **outdated-variants check:** reuse canvas_variants' FilteredEMG result instead of
  recomputing it.
- **`scidb_current_record()` cost:** if Phase 1 shows the macro itself is ~100 ms,
  `EXPLAIN ANALYZE` it on the user's DB (Python commands supplied to the user) and fix in
  scidb.
- **Reopen per RPC:** if the cold cache costs a lot, consider keeping the connection
  open between RPCs. Needs care with the MATLAB-writer lock handoff, so it's a separate
  decision.

## Tests

- Integration test: build a small fixture pipeline, run `get_pipeline` under
  `statement_tally()`, and assert an upper bound on statement count (regression guard
  against re-adding repeated loads).
- Unit test for `statement_tally()` (nesting, thread/contextvar isolation).

## Status (2026-12-08)

Phase 1 implemented (not committed):
- `sciduckdb/src/sciduckdb/statement_timing.py`: `statement_tally()`, `record()`, `sql_shape()`.
- `sciduckdb/src/sciduckdb/connection.py`: every locked statement (+ BEGIN/COMMIT) calls
  `_note_statement`; `_n_since_open` reset on reopen.
- `scistack-gui/scistack_gui/server.py`: one tally per RPC; `RPC <<` lines end with
  `sql: N stmt in X ms, lock wait Y ms`; RPCs >= `SLOW_RPC_MS` log `[sql-tally]` summary.
- Tests: `sciduckdb/tests/test_statement_timing.py`, two in
  `scistack-gui/tests/test_rpc_logging.py`, `scistack-gui/tests/test_get_pipeline_statement_budget.py`
  (BUDGET = 1440).

First local measurement (populated_db fixture, Linux, warm second build):
1306 statements, SQL 2066 of 2273 ms wall (91%).
**CREATE 1140x = 1064 ms (47%)**: `_ensure_tables`-style `CREATE ... IF NOT EXISTS`
re-run on every read (266x `CREATE SEQUENCE IF NOT EXISTS _append_seq`, 19x each
pipeline-store table and index). SELECT 156x = 891 ms; the costliest single shape is
`scidb_current_record()` verdicts (4x, ~180–290 ms).

Next: the user's real log line from the Windows machine, then Phase 2 starting with
"ensure tables once per connection" (owner: `scidb.store.tables.ensure`).

## Phase 2 progress (2026-12-08, without a new GUI log, by user's choice)

Measured with `scistack-gui/tests/test_get_pipeline_statement_budget.py` (statement
counts; wall times on this machine were unreliable, load average ~40–50).

| Step | Statements per build |
|---|---|
| Before | 1306 (1140 CREATE) |
| 1. `tables.ensure` skips a table already ensured on this open | 166 |
| 2. `pipeline_store._seed_root` reads the root rows once per open | 147 |
| 3. Outdated check reuses `canvas_variants`' cards | 126 |
| 4. One `scidb_current_record()` read per build (`current_record_snapshot`) | 122 |

- One owner for "remember until reopen": `DuckConnection.open_memo` (sciduckdb),
  a fresh dict on every `reopen()`. Consumers: `scidb.store.tables` (`_ENSURED`) and
  `pipeline_store` (`_ROOT_SEEDED`). Neither remembers anything learned inside a
  transaction; `_remove` on `_pipelines`/`_hypotheses` forgets the root memo.
- `variant_outdated(..., cards=)`; `canvas_variants` returns `(payload, built)`;
  `attach_step_verdicts(..., variant_cards=)`.
- Tests: `scidb/tests/test_tables_ensure_once.py`,
  `scistack-gui/tests/test_root_seed_memo.py`,
  `TestOutdatedFlag::test_cards_handed_in_give_the_same_answer`; BUDGET = 139.

Step 4 (current-record macro):
- Profile (4 records, 4 invocations): one call ~35 ms best-of-5; with profiling 75 ms of
  which binding 14 ms + optimizer 24 ms (join_order 13.6 ms), CPU 18 ms for 514
  intermediate rows, 122 MB allocated. A fixed per-call cost, not data: so fewer calls,
  not SQL tuning.
- `scidb.provenance.query.current_record_snapshot(duck)`: inside it, `current_record_ids`,
  `current_records_by_schema_batch` and `latest_at_location_batch` share ONE all-types
  read (`_current_record_rows`), filtered by type in Python. Re-reads after any write
  (`DuckConnection.write_count`, new); `include_excluded` readers bypass it; ContextVar.
- Opened by `pipeline_service.get_pipeline_graph` around `build_graph`.
- Equivalence pinned in `scidb/tests/test_current_record_view.py`: every oracle scenario
  also checks the readers inside a snapshot; plus re-read-after-write and
  include_excluded tests. Build SQL: 4–5 macro calls (~400–800 ms under load) -> 1 (45 ms).

Remaining, by cost (after step 4):
- `scidb_record_variant(record_ids) WHERE run_option_stale` 1x (~24 ms): leave.
- `table_exists` 25x: positive answers could live in `open_memo` (cleared on DROP/
  rollback). Small win.
- `_intent` 15x: `get_node_configs` twice per build, 5 aspects each (could be one query
  with `aspect IN (...)`).
