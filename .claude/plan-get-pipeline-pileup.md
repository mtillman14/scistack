# Plan: stop `get_pipeline` builds piling up on tab switches

*Updated 2026-12-21 (13:24 log): 3a does not help the `main` tab, so 3b is built (status at the end; not yet measured on the AFL project). 3c is next. 13:33–13:40 log: small tabs measured; the connection bug and 3d (variant details per tab) fixed from it, see the end.*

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

## Phase 3: make one build cheaper (revised 2026-12-21; each step measured before the next)

Why revised: the 2026-12-21 logs show every build checks the colour of all 29 steps in the project (295 combinations, 23–29 s), whatever the tab draws. The `main` tab draws no function node (one pipeline box) and the `task = bioimpedance` tab draws 2, yet both builds took 33–40 s. Lock wait was 0 ms, so this is the work itself, not waiting.

**3a. Check only the steps the tab needs (do first).**
- Today `graph_service._compute_run_states` asks scidb's `check_multiple_nodes_state` about every call site in the project, then the build throws away the ones not on this tab (`scope_filter`).
- After: it asks only about (1) the steps drawn on this tab, (2) the steps inside pipeline boxes drawn on it (a box's colour is rolled up from them, `scope_service._steps_inside`), and (3) every step upstream of (1) or (2), because a red upstream step turns everything downstream red.
- Example: the bioimpedance tab asks about `plot_smmi_norms`, `load_json` and the `pandas.read_excel` call that writes `Demographics`: about 3 of 29, so the build should drop from about 40 s to a few seconds. The `main` tab's box holds 13 steps plus their upstream, so main gains less.
- The membership owner stays `scope_filter.node_scope`; the upstream walk reuses the cascade's own edges (`propagate_run_states`' inputs). No second owner of "what is on this tab".
- A step that wasn't asked has no colour at all, never a default green. Any reader that finds one missing logs it at WARN (that would be a bug in the set chosen above).
- Layer: GUI (which canvas nodes to ask about). scidb's check itself is unchanged.

**3b. Batch the per-step queries inside the check (scidb), after 3a is measured.** `expected_invocations` (8–15 s of the check) and its `pinned_defaults` (5–12 s) still run one set of queries per step; batch them across the steps asked about.

**3c. Function hashes (scidb), only if still visible after 3a/3b.** `function_hash` grew from about 2 s to 3–5 s per build; hash each function once per build.

Removed from this phase (from the evidence):
- ~~Share one `pathinput_discover` walk per build~~: each walk now costs 0.02–0.13 s.
- ~~The second `scidb_current_record()` read~~: closed. The 2026-12-21 log shows one read per build in 7 of 8 builds (it was 2–6 while builds overlapped).

## Risks of 3a (adversarial pass)
- **Two owners?** No: tab membership stays `scope_filter.node_scope`, box contents stay `scope_service._steps_inside`, the upstream walk uses the cascade's own inputs.
- **History leaking into live state?** A step that wasn't checked gets no colour, never an old or default one; a reader that finds one missing logs WARN.
- **New bug class:** a reader that needs a colour from outside the chosen set (for example a variable drawn here whose producer sits on another tab). It's covered by including every step upstream of what's drawn; the WARN catches anything missed.
- **Database or Python?** The set is chosen in Python from data the build already holds; the check itself (SQL) just runs fewer times.
- **What gets deleted:** nothing user-visible. The build stops computing colours it then threw away.

## Deliberately not doing
- No cache of finished graphs across requests. The graph also depends on source files, the function registry and the file system, not just the db revision, so a revision-keyed cache would show stale state. Revisit only if Phases 1–3 leave a lone build too slow.
- No change to one-thread-per-request in `server.py`.

## Logging (NOTE 2)
- 3a: one INFO per build: `[run_state] scope=… checking N of M call site(s): D drawn, B inside pipeline boxes, U upstream (skipped: …first 5 names)`, and a WARN if any reader asks for the colour of a step that wasn't checked.
- One INFO line per `get_pipeline` request: `built` / `joined in-flight build` / `abandoned`, with waiter count and build ms.
- Client `report_canvas_refresh` gains `coalesced` (requests folded into this one).
- `RPC >> get_pipeline` already logs the start; keep it so a pile-up is visible from the first line.

## Tests (targeted only)
- 3a: a tab whose step's upstream producer sits on another tab and is red still draws that step red; a pipeline box still rolls up its members' colours; a tab with 2 steps asks scidb about only those plus their upstream (assert the call-site list). `scistack-gui/tests/test_get_pipeline_statement_budget.py`: add a scoped build with a lower budget. Existing colour tests to run: `scistack-gui/tests/test_colour_vs_chip_log.py` and `scistack-gui/tests/test_library_fork_chain.py` (a step's red must not reach another canvas).
- Service: 5 concurrent same-key requests run `build_graph` once; a dirty mark mid-build causes exactly one rebuild; different scopes do not share.
- Service: an abandoned key stops at the next cut point and writes nothing.
- Frontend unit: 6 rapid scope switches send at most 2 `get_pipeline` calls and draw the last scope.
- One e2e journey: switch across 4 hypothesis tabs quickly, assert the final canvas and the request count from the log.

## Order and check
- Phase 1 (done), then 3a, then a new log on your AFL tabs to measure; 3b and 3c are decided from that. Phase 2 waits for a log with rapid tab switching (none so far).

## CI tripwires
- `scistack-gui/tests/test_get_pipeline_statement_budget.py` (the budget should drop; lower it).
- `scistack-gui/tests/test_library_fork_chain.py` and `test_library_share.py` (cross-canvas colour).
- GUI bundles: 3a is backend-only, so no rebuild.

## Decisions
- **D1. After 3a, go straight on to 3b, or measure first?** (a) Measure on a new AFL log, then decide 3b/3c; (b) do 3a and 3b together. **Recommend (a):** 3a may remove most of the cost on small tabs, and 3b is a bigger scidb change.

## Not in this plan
- The export collision of 2026-12-21 (`export_pipeline` failed with \"connection is busy\" while a canvas build ran): set aside for now, by your call.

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

## Evidence (2026-12-21 logs)
- 8 + 4 builds, one at a time (Phase 1 holds), 15–45 s each, lock wait 0–63 ms, about 1,240–1,300 statements each.
- `check_multiple_nodes_state: 29 call site(s), 295 combo(s)` on every tab, 9–29 s: `expected_invocations` 8–15 s, `pinned_defaults` 5–12 s, `function_hash` 1.4–5.3 s, `discovery_gate` 1.2–3.1 s.
- Phase 2: only 3 tab switches, none rapid; no evidence for or against.

## Status of 3a (2026-12-21): done, not yet measured on the AFL project
- `graph_service._steps_to_check` chooses the steps; `_compute_run_states(only=…)` asks scidb about those. scidb is unchanged.
- "Drawn on this tab" is read through `scope_filter.resolve_scope_view`, not `node_scope` as written above: it is the narrowing the finished graph goes through, and a step can be drawn on several tabs, for which `node_scope` names only one. Box contents: `scope_service._steps_inside` (through `steps_inside_placements`). Upstream: `run_state.with_upstream`, over the cascade's own edges.
- Two additions to the set the plan named: the producers of variables drawn here without their step, and, for a hand-placed step that has never run, every step of the same function (its colour is read from whichever step recorded its wiring, possibly on another tab).
- Hidden steps and old wirings are no longer asked about: the cascade already ignored them.
- Not asked = no `run_state`, for steps and for variables a skipped step produces; WARN `needs the colour of N node(s) that were not checked` from the canvas, a pipeline box or a never-run node.
- Statement budget: `main` of the test project draws every step, so its budget stays 111; a tab that draws no step has its own, 87 (79 measured).
- Tests: `tests/test_steps_to_check.py` (includes: every canvas draws the colours a full check gives), `tests/test_get_pipeline_statement_budget.py`.
- To measure: `[run_state] scope=… checking N of M call site(s)` beside `[pipeline] get_pipeline scope=…: built in N ms` in the next log.

## Evidence (2026-12-21 13:24–13:28 log, first one with 3a)
- 7 builds, all of `main`, 30.1–41.5 s each (33–40 s before 3a). Lock wait at most 1.9 s. About 1,200–1,340 statements each.
- 3a saves almost nothing on `main`: 30 of 31 call sites checked (15 inside pipeline boxes, 15 upstream).
- The check, over the 6 builds logged whole: 21.2–28.3 s. `expected_invocations` 10.1–15.0 s, of which `pinned_defaults` 6.4–9.6 s; `function_hash` 2.8–4.8 s; `discovery_gate` 2.2–3.9 s.
- Phase 1 holds: three extra refresh requests were folded into later ones.
- Colour vs chip (`plan-gui-state-one-owner.md` D4): 0 of 1 disagree, 7 times, always `SPM_Analysis`. One node is not enough to decide 2b.
- Not in this log: any other tab (3a on a small tab), rapid tab switching (Phase 2), any run.
- Also seen, not in this plan: `create_glue` 21.0 s and `save_glue` 38.8 s, about 50 ms of it SQL: each reloads the whole project (31 modules, 636 `.m` files on a network drive).

## Status of 3b (2026-12-21): built, not yet measured on the AFL project
- Cause: the steps did not need different queries batched; each asked the same whole-project questions again. "Which Parameter values are no longer in use" (`replaced_inputs`) ran its two queries about 100 times each per build (about 5.3 s of SQL), and the default records of `LoadedGAITRite` were read 7 times.
- Changed from the plan above: the answers are shared inside the build's existing `current_record_snapshot` (`provenance.query._shared_read`), not batched across steps. Shared: `replaced_inputs`, `_replaced_invocations`, `function_variant_configs`, `default_records_by_schema`.
- An answer is dropped as soon as the database, the declared Parameters or the canvas facts change. Outside a build nothing is shared.
- To measure: `[shared_read] <name>: N ask(s), M read(s) in … ms`, one INFO line per build, beside `pinned_defaults` in the `check_multiple_nodes_state` timing line.
- Tests: `scidb/tests/test_replaced_values.py::TestOneCanvasBuildReadsThemOnce`.

## Evidence (2026-12-21 13:33–13:40 log; v0.4.70, so 3a but not 3b)
- Small tabs: the check fell to 3.7–4.6 s (4 of 31 call sites on the bioimpedance tab), but the builds still took 14.5–20.3 s. In an 18.0 s one: check 4.6 s, variant details 6.2 s (12 variables; the tab draws 2), step verdicts 3.0 s, reading the history 1.5 s.
- Phase 2: one 20.6 s build was discarded because the tab had changed; the client folded 4 requests into the next. Cheaper builds first.
- "connection is busy with another call": 16 requests failed from 2026-12-18 on, including both canvas refreshes after the last two runs. Cause: `DuckConnection.commit_log_present` used the connection without `_lock`, once after every reopen.

## Status of 3d and the connection bug (2026-12-21): built, not yet measured on the AFL project
- Connection: `commit_log_present` takes `_lock` (`sciduckdb/tests/test_fetch_locking.py`). It is probably also the export collision listed under "Not in this plan"; same error, not reproduced through export.
- 3d: `variant_cards_service.attach_canvas_variants` runs on the graph after it is narrowed to its canvas, so there is no second rule for "drawn here". To measure: `[pipeline] canvas_variants: N variable(s) (D drawn here, S only inside submodules) of T with records, in … ms`.
- Next candidates: step verdicts (`resolve` is 1.0–1.3 s per step; 3b may lower it) and 3c.

## Evidence (2026-12-21 16:05–16:21 log; v0.4.71: 3a, 3b, 3d, connection fix)
- 18 builds. `main`: 7.0–8.7 s (30–41 s on 13:24; about 1,000–1,100 statements, was 1,200–1,340). Small tabs: 3.7–6.4 s (14.5–20.3 s on 13:33). One 9.9 s build of a 3-step tab carried 2.8 s of lock wait behind a run.
- 3a on small tabs: the bioimpedance tab checks 2 of 31 call sites; `main` still checks 27 of 31 (15 inside boxes, 12 upstream).
- 3b: `[shared_read]` lines show `replaced_inputs` read once per build (3–4 asks), `variant_configs` 36 asks → 13 reads on `main`; `[current_record] snapshot served 48 reader call(s) from 1 read(s)`.
- 3d: `canvas_variants` 10–470 ms (0–3 variables drawn of 12 with records); variant details are no longer the largest part.
- Step verdicts now take 0.04–0.5 s each (`step_status` TOTAL); `pipeline_variants` 1.4 s, of which `annotate` 1.2 s, is the largest single piece left.
- Connection bug: 0 "connection is busy" in this log. A MATLAB session holding the file (16:18) gave "Can't open a connection ... with a different configuration": a separate issue (the GUI and MATLAB opened the file with different settings), not this plan's.
- Status: Phase 3 is done for now; 3c (function hashes) is not needed. Next candidate only if asked: `pipeline_variants.annotate`.
