# The Diff: tiles that add up and tell the whole story

After a run, every schema key combo the run covered lands in exactly one tile, and the tiles add up to the total. Each row says why its combo is there. Odd results are hidden throughout the GUI.

Example, your `aggTableData` crash. Today: nothing is stored and the pane still shows the Dec 22 run as "Succeeded". After: "✕ Failed before it started · Setup Error: the derived key `side`…", Run ended early 1, Excluded 1, Total 2.

## The tiles
A new result is compared with what was there before the run started. The first tile that fits wins.
- **Excluded:** you excluded it, universally, for this output, or for an earlier variable. Also when all of its trials are excluded.
- **Missing data:** not excluded, but an input has nothing to give there. The row names the input.
- **Run ended early:** cancelled, stopped at an error, or crashed before reaching it.
- **Error:** tried, but no result was saved. Parts: Setup, Load, User Code, Save, SciStack Error.
- **New schema key combos:** this step had no result there.
- **Matches existing:** it already had a result from the same inputs and code. Parts: skipped; reran, values same; ⚠ reran, values differ.
- **Changed inputs**, **Changed code**, **Changed inputs and code:** each split into values differ / same.

## Checked on your database (read-only)
- The stored history can tell new, matching and changed results apart, and whether values differ. My trial query over all of it took 0.05 s.
- Only internal helper records lack the fingerprint used to compare values, so no new record of values is needed.
- New storage is needed for one thing: the combos a run set out to cover.

## Stages
**1. Store what each run covers (scidb, scimatlab)**
- Write the run's "started" row before inputs are loaded, for Python and MATLAB, with its expected combos. A crash while preparing then leaves a failed run with its reason.
- Expected combos come from `planned_locations`, the planning / crossed / ragged rule the lower section uses, narrowed to what you selected. This replaces the separate "does this place exist" check in the missing-data code.
- Log: expected, excluded, missing and to-run counts, plus where a crash happened.

**2. Sort errors into the five parts (scifor, scidb, scimatlab)**
- `classify_blame` stays the one owner; its MATLAB twin follows the same shared case file.
- Wrong arguments become Setup Error. Failed `from_db()` or input reading becomes Load Error. Unusable return values, "must return a figure" and failed saves become Save Error.
- An error raised by Python code that your MATLAB function called becomes User Code Error.
- Example: `parse_df_mmt` called without 4 of its arguments (40 combos) reads "SciStack error" today, and would read "Setup Error".
- SciStack Error is used only when nothing else fits, and logs which rule decided.

**3. Decide each combo's tile (scidb)**
- Rewrite `run_outcomes.py` as the only owner of tiles, parts, row text and totals. The GUI only displays them.
- The comparison with earlier results is one database query, not a Python loop.
- "Previous result" means the latest one with the same settings, such as `cutoff` = 20; if there is none, the latest one there.
- The total explains repeats: "40 combos + 12 repeats = 52: 12 combos ran once per value of `cutoff` (20, 30)".
- Anything unassigned shows as "2 combos unaccounted for" and logs an error naming them.
- Outside the total: "21 others weren't part of this run: 20 not selected, 1 added since".

**4. Show it (GUI)**
- New tiles, with parts as on/off switches that filter the table below, plus one "values differ" button across all tiles.
- Remove the "Up to date", "Returned value", "Not saved" and "Not in this run" tiles.
- Lower section (user, 2026-12-24): remove the whole verdict line ("Not complete - 0 of 1 up to date - inputs changed (1) - 1 excluded") and its reason buttons. The tiles under it say the same. The tiles and each row's reason stay: only they show that something changed after the run.
- Rebuild both committed bundles.

**5. Hide odd results (scidb status, then GUI)**
- Stop turning a result into a "warning" in `status.py`, so the GUI and the command line agree. Findings are still computed and stored.
- Remove the node's ⚠ chip, "Succeeded with warnings", and the ⚠ lines in the cell pane and Try popup.
- "What looks odd?" becomes "Problems with this run".

## Tests (targeted)
- One test builds each kind of run and checks that the tiles equal the total: normal, partial selection, cancelled, stop on error, early crash, several settings, all trials excluded, failed save, several outputs.
- A comparison test runs the old and new missing-data rules side by side before the old one is deleted.
- Extend `test_run_outcomes.py`, `test_run_lifecycle.py`, `test_pipeline_status.py`, `test_blame_cases.py`, `test_bridge_run_summary.py`, `dataView.test.ts`, `stepVerdict.test.ts` and `test_step_view_journey.py`.
- Tripwires: `tools/guard_tests.py`, bundle freshness, log table validation, statement budget, golden snapshots.
- `TestBlameCases.m` needs MATLAB, which I don't have here, so you or CI must run it.
- Finally, replay your real runs on a copy of `afl.duckdb` and check every total.

## Risks
- **Replacing the missing-data check:** today it handles a step that runs once for the whole dataset, values you typed that exist nowhere, a partial selection, `Fixed` inputs and data filters. All keep their answer except places never saved for any variable: today they aren't counted, and now they count if expected. The comparison test covers each.
- **Looking at history:** earlier results are read only to pick a tile. The lower section still reads only current results.
- **What you lose:** warnings about odd values, such as all-NaN results, are no longer visible anywhere until we add them back.
- **Older runs** didn't store their expected combos or all reasons. They show "not recorded" and no promised total, and keep their old error labels.
- **More "Missing data" than before**, because never-saved combos now count. If trial counts vary by subject, `trial` must be set as ragged.
- **Uncommitted work:** my earlier fixes are uncommitted, beside edits to `query.py`, `save.py` and `db_load.py` that I didn't make. Those need settling before stage 1.

## Decisions (settled)
- **D1. Steps that load files:** the expected combos are those from the designations plus any files found. A trial with no file shows as "Missing data · no file found".
- **D2. Results you cleared:** a rerun there counts as "New schema key combos".
- **D3. Group headings:** none for now.

## Not in this plan
Saving long runs in batches, warnings about outdated inputs, relabelling old errors, and a release.
