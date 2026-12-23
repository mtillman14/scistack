# Plan: faster and fewer canvas refreshes

You asked for faster canvas refreshes, and whether some actions refresh the whole canvas when they don't need to. Some do, but skipping them saves little. The bigger gain is making the refreshes that follow every new node or edge cheaper.

Baseline (2026-12-23 log, `main`, nothing else running): 18.6 s, 2,092 SQL statements. 11.9 s of that is checking each step's status ("does this step need running?").

## What triggers refreshes (83 with a logged trigger)
- **Needed in full:** a finished run. Results changed, so statuses must be rechecked.
- **Needed, but not in full:** new edge (21 refreshes, 819 s) and new node (11, 251 s). Each one rechecks every step. Example: at 11:15, one new edge cost 61 s. Moving a node already causes no refresh.
- **Not needed:**
  - A MATLAB run refreshes twice, once from the server and once from the extension (14:00 and 14:03, about 10 s extra each).
  - "New function" redraws a canvas that doesn't use the function yet (11:20, 53 s).
  - "Refresh from file" always redraws, even if the file is unchanged (3 refreshes with no other edit, 137 s). The log can't say how many were unchanged.

## Stage 1: stop repeating reads within one refresh (scidb)
- Share `_build_upstream_closure` (everything a result was made from) through the existing `_shared_read`, keyed by the set of records and the depth. It ran 117 times with 18 distinct result shapes. Saves **up to 3 s** of 18.6 s; less if equal shapes were different records.
- Do the same for the next two repeats: the `_intent` lookup (166 times, 0.6 s) and the per-variable key count (60 times, 0.5 s).

## Stage 2: parse `scistack.toml` only when it changes (scifor)
- `read_scistack_section` remembers the parsed file until its modified time or size changes, and doesn't remember a file changed in the last 2 s (the rule folder listings already use).
- Parsing has one owner, `config.py`. `schema_order._cache` stays (changed while implementing): it also keeps config warnings to once per edit.
- Saves about 1 s normally, and **up to about 10 s** when the network share is slow. A quick file check per lookup remains.

## Stage 3: skip refreshes that change nothing (GUI)
- MATLAB run: the server's `dag_updated` and the extension's deferred one become one refresh, sent after MATLAB releases the database. The extension's stays for runs the server never hears finish (a MATLAB crash, or a command you paste yourself).
- "New function": update the function list only. The notice says the graph did not change, and `PipelineDAG` ignores it; the side panels still update. The canvas still redraws if a node already has that name, or for the project's first function (configuring its folder reloads everything).
- MATLAB run end (changed while implementing): `run_done` carries `refresh_follows` when the server sends its own refresh next, and only then does the extension drop its own. Runs that end early or crash send no refresh, so there the extension still does.
- "Refresh from file": compare the function's code hash and arguments before and after, and disconnected edges. If all match, send no refresh.

## Stage 3b: use two existing features in more places (scidb, GUI; added 2026-12-23)
- One flag on a request handler opens `current_record_snapshot` for that request, as the canvas build already does. Set it on `get_schema_level`, `run_report`, `node_location_tree`, `data_view`, `get_pipeline_plan` and `generate_matlab_pipeline_command`. Each runs the same slow query 4-20 times today. Up to about 200 s of the log's SQL time.
- Table setup (`tables._run`) skips tables it already created on this open, inside a transaction too; it still remembers new ones only outside a transaction, because a rollback could undo them. One `put_node_config` ran 1,080 `CREATE` statements (2 s of 5.9 s).
- Tests: each flagged request gives the same answer with and without the snapshot; a table created in a rolled-back transaction is created again.

## Stage 4 (only if D1 says so): a new node or edge rechecks only the steps it affects (GUI)
- Example: connecting `Demographics` to `estimate_vo2max` rechecks that step and everything downstream. Other steps keep their last status.
- A kept status is used only if no data, function code, settings, exclusions or input files changed since. Any doubt means a full check.

## Logging
- The existing "built in N ms" line gains: `scistack.toml` parses and time, and whether a debugger is attached (`debugpy.is_client_connected()`). This tests the unexplained slowdown (18.6 s vs 51.8 s).
- `[shared_read]` already prints asks and reads, so Stage 1's real saving will be visible.
- Each skipped refresh logs one line with its reason.

## Tests (targeted)
- Stage 1: new `scidb/tests/test_shared_closure.py`: same statuses with and without sharing; a write mid-refresh drops the shared answer. Lower `BUDGET` in `scistack-gui/tests/test_get_pipeline_statement_budget.py`.
- Stage 2: extend `scifor/tests/test_project_config_file.py`: an edited file is re-read; an unchanged one is parsed once.
- Stage 3: extend `scistack-gui/tests/test_client_canvas.py` and the extension tests: one refresh per MATLAB run, and still one after a MATLAB crash; none for an unchanged file; one when an argument was renamed.
- CI tripwires: `tools/guard_tests.py`, statement budget, bundle freshness (Stage 3 needs a rebuild), canvas browser journeys.
- Nothing you can see is removed, except the redraws listed in Stage 3.

## Risks
- **Stale status:** Stages 1–2 can't outlive a refresh or a file change. Stage 4 can, which is why it waits. The 2026-12-18 plan rejected reusing whole graphs between refreshes for this reason.
- **Two owners:** parsing the config has one owner (`config.py`); `schema_order._cache` holds only what it derives. No stage adds an owner.
- **Losing what the old cache caught:** hand edits, a deleted file, a broken file and a project without `[schema_keys]` must behave as now; a test compares old and new on each before the old cache is deleted.
- **SQL instead of Python?** One SQL query for every step's lineage would save more, but changes how status is computed. Sharing the existing answer is simpler; revisit after measuring.
- **A missed refresh** (Stage 3): only the three cases above are skipped; everything else still refreshes.
- **Shared answers being modified:** the callers I read only read them; I'll check the rest before sharing.

## Not in this plan
- The 92 s "show mode" refusal.
- Keeping shared answers when a write only moved a node (39 of 84 refreshes re-read after a write). Measure first: the `[shared_read] ... dropped` lines show how often.

## Expected gain (estimates from the log, not measured)
- One `main` refresh: 18.6 s to about 14 s at best; a slow one, 52 s to about 34 s at best.
- Skipped refreshes: at most about 8% of total refresh time.
- Together: roughly 20-35% less total refresh time.

## Decisions (settled 2026-12-23)
- **D1: (a).** Do Stages 1-3, use the GUI for a session, then decide on Stage 4.
- **D2: (a).** "Refresh from file" on an unchanged file: no redraw, with a short "No changes found" message.
