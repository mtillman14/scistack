# Plan: stop `get_pipeline` builds piling up on tab switches

## Problem (from scistack-debug.log, 2026-12-18 16:24–16:29)
- 22 `get_pipeline` builds ran at once, each 255–504 s, about 90% of it lock wait on the one DuckDB connection.
- One build alone costs about 45 s (about 20 s SQL, 1,300–1,700 statements).
- Every tab switch and every `dag_updated` starts a build; nothing shares or stops the ones already running.
- Only one of the 22 results was drawn. The rest were discarded by the client after they returned.

## Phase 1: one build at a time per canvas (the main fix)
- Owner: `pipeline_service.get_pipeline_graph` (the entry both the RPC and HTTP adapters already call). No second owner in `server.py` or the frontend.
- Single-flight: a request whose key (scope, run_states, include_history) matches a build in flight waits for that build's result instead of starting another.
- A `dag_updated` that arrives mid-build marks the key dirty, so exactly one rebuild follows; waiters get the fresh one. This keeps "a refresh after a write sees the write".
- Frontend, `PipelineDAG.fetchPipeline`: at most one request in flight plus one queued (latest scope wins). A superseded queued request is never sent.
- Result: N quick tab switches cost at most 2 builds, not N.

## Phase 2: abandon builds nobody is waiting for
- When the canvas leaves a scope, the client sends `abandon_pipeline_build(scope)`; the service sets a flag for that key if it has no other waiters.
- `build_graph` checks the flag at its natural cut points (between call sites in `check_multiple_nodes_state`, between graph phases) and raises a private `BuildAbandoned`, which the handler answers as a discarded reply.
- No thread killing, no mid-statement interruption. The `graduate_manual_node` write stays inside its own transaction, so an abandoned build leaves nothing half-written.
- Skip this phase if Phase 1's numbers are good enough (decide from the log).

## Phase 3: make one build cheaper (each step measured before the next)
- `information_schema.tables` existence checks: about 80 per build; answer once per build from the existing per-build snapshot.
- `scidb_current_record()` still read twice per build at 1.1 s each despite `current_record_snapshot`; find the second reader and route it through the snapshot.
- Per-call-site queries in `expected_invocations` (`pinned_defaults`, `variant_configs`) and `_build_upstream_closure`: batch across the 26 call sites in the scidb layer.
- `pathinput_discover`: 189 walks of `Y:\` in 4 minutes; share one walk per build.

## Deliberately not doing
- No cache of finished graphs across requests. The graph also depends on source files, the function registry and the file system, not just the db revision, so a revision-keyed cache would show stale state. Revisit only if Phases 1–3 leave a lone build too slow.
- No change to one-thread-per-request in `server.py`.

## Logging (NOTE 2)
- One INFO line per `get_pipeline` request: `built` / `joined in-flight build` / `abandoned`, with waiter count and build ms.
- Client `report_canvas_refresh` gains `coalesced` (requests folded into this one).
- `RPC >> get_pipeline` already logs the start; keep it so a pile-up is visible from the first line.

## Tests (targeted only)
- Service: 5 concurrent same-key requests run `build_graph` once; a dirty mark mid-build causes exactly one rebuild; different scopes do not share.
- Service: an abandoned key stops at the next cut point and writes nothing.
- Frontend unit: 6 rapid scope switches send at most 2 `get_pipeline` calls and draw the last scope.
- One e2e journey: switch across 4 hypothesis tabs quickly, assert the final canvas and the request count from the log.

## Order and check
- Phase 1, then you rerun the tab-switching session and send the log; Phase 2 and 3 are decided from that.

## Status (2026-12-18): Phase 1 done, Phases 2 and 3 wait for a new log
- Server: `pipeline_service.get_pipeline_graph` runs one build per (db, scope, options) with one queued behind it (`_running` / `_queued`).
- Changed from the plan above: no "dirty" mark. The server does not see every change notice (the extension sends `db_watcher`, `matlab_run_end`, `server_restart` itself), so a request never joins a build that started before it arrived; it shares the queued one. Same rule as `frontend/src/requestCoalescer.ts`.
- Frontend: `components/DAG/latestOnly.ts`, used by `PipelineDAG.fetchPipeline`: one refresh out, one waiting, the last ask wins.
- Log: `[pipeline] get_pipeline scope=…: built in N ms for N request(s)` / `shared a queued build with N other request(s)`; the canvas refresh line adds `stood in for N earlier request(s) that were never sent`.
- Tests: `tests/test_get_pipeline_single_flight.py`, `tests/test_client_canvas.py`, `frontend/src/components/DAG/latestOnly.test.ts`, `tests/e2e/test_gui_tab_switch_journey.py`.
- Bundles rebuilt (standalone and webview).
- Known limit until Phase 2: a tab switch still waits for the build already running (about 45 s alone on the real project) before its own starts.

## Phase 3 progress (2026-12-18)
- Done: `DuckConnection.table_exists` remembers its answers until a statement that may add or remove a table runs (`sciduckdb.append_only.may_change_tables`, checked in `GuardedConnection`, which every statement passes) or the file is reopened. `VersionedStore.table_exists` now asks it instead of running its own query. populated_db build: 126 -> 101 statements; `BUDGET` lowered to 111. Tests: `sciduckdb/tests/test_table_exists_memo.py`.
- No change needed: the second `scidb_current_record()` read. The log shows 41 "re-read after a write" against only 11 writes (adoption rows from the builds themselves). `write_count` is per connection, so each build's write made every other concurrent build read again. With one build at a time (Phase 1) that cause is gone; check the `[current_record] snapshot served … from N read(s)` line in the next log.
- Not started: batching the per-call-site queries (`pinned_defaults`, `variant_configs`, `_build_upstream_closure`), sharing one `pathinput_discover` walk per build.
