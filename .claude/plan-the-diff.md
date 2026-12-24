# Plan: The Diff, outcome tiles, and a step order that follows the path

*Drafted 2026-12-23. Status: approved the same day (D1a, D2a, D3a, D4a, and stage 7); implemented. Follows `.claude/plan-step-view.md` (shipped in v0.4.85).*

## 1. The request

Four changes to the step view:

1. The arrows walk the path through the node you clicked (its ancestors, itself,
   its descendants), in topological order. A click on a new node rebuilds the path.
2. "Last run" becomes "The Diff: Latest Run". Every possible outcome of a schema key
   combination gets its own fixed, coloured tile, dull at 0 and bright otherwise.
   Clicking a tile shows or hides its rows in the table. A button shows or hides all.
3. "Changed since the previous run" goes away. "Inclusions and exclusions" goes
   away: Excluded becomes a tile, "Locations selected" a settings row.
4. "Inputs, outputs and settings of this run" becomes readable at a glance.

Settled in conversation: tiles are on/off switches, all on at the start; Diff tiles
(what the run did) and Now tiles (how it stands today) stay separate and both filter
one table; an exclusion finer than the step is a mark on the row, not "Excluded".

## 2. What the code does today

- **Order.** `stepsInOrder` sorts every function node on the canvas and picks the
  alphabetically first step that is ready, so it hops between branches. In a loop it
  takes the alphabetically first step left, even one downstream of the loop. Not
  yet reproduced on your pipeline.
- **Known per combination:** computed, failed (with who can fix it), computed but not
  saved, no data found by the loop. Already up to date can be read from the run's graph.
- **Not known:** combinations removed before the loop. An excluded one, or one whose
  input has no record, is only counted in the log (`foreach_prepare._existing_combos`,
  `_expand_combos`). So "Missing data" and "Excluded" need new records.
- **The filter shows every row when nothing is switched on** (`dataView.filterRows`).
  "Hide all" has to mean no rows.

## 3. What you will see

```
 ◂ filterDelsys    SegmentedEMG    timeNormalizeData ▸    3 of 7 in the path through SegmentedEMG
┌ THE DIFF: LATEST RUN   23 Dec 10:47 ▾ ───────────────────────────────────────┐
│ ⚠ Partly failed   16 combinations: 14 computed, 2 failed.                    │
│                                                                 [ Hide all ] │
│ WORKED        ✓ 12 New result    = 1 Same result     ! 1 Worked, but look    │
│ DIDN'T RUN    ↷ 0 Up to date     ↓ 3 Missing data    ⊘ 4 Excluded            │
│               … 0 Not reached    · 0 Not in this run                         │
│ WENT WRONG    ✕ 2 Your code      ✕ 0 Returned value  ✕ 0 Setup               │
│               ✕ 0 Not saved      ✕ 0 SciStack error                          │
│ ✕ 2  Index exceeds array bounds      [traceback]                             │
└──────────────────────────────────────────────────────────────────────────────┘
┌ NOW ─────────────────────────────────────────────────────────────────────────┐
│ ✓ 14 Up to date   ~ 0 Outdated   ✕ 2 Failed   ...               [ Hide all ] │
│ location        This run           FilteredEMG   →  SegmentedEMG             │
│ PLT003 6MWT 11  ✕ Your code            ✓               ✕                     │
└──────────────────────────────────────────────────────────────────────────────┘
```
*(Numbers are made up. The status line counts what the run started, as today: 12 + 1 + 1
+ 2 = 16. The 3 missing and 4 excluded never started, so only the tiles show them.)*

**Outcomes** (each combination gets exactly one):

| Tile | Meaning | Colour |
|---|---|---|
| New result | Ran, and saved a result that was not there before | calm green |
| Same result | Ran, and saved exactly what was already there | calm green |
| Worked, but look | Saved, and a check found something odd (empty, NaN, shape, outlier) | bright amber |
| Up to date | Not run: nothing it depends on had changed | calm blue |
| Missing data | An input has no data here, found before or during the run. The row names the input when known | bright amber |
| Excluded | Not run: you excluded it. The row gives your reason | calm grey |
| Not reached | The run was cancelled, or stopped at the first error | bright amber |
| Not in this run | A row of the table this run was not asked to cover | calm grey |
| Your code | Your function raised an error | bright red |
| Returned value | SciStack could not use the value your function returned | bright red |
| Setup | A problem with the setup or the data | bright red |
| Not saved | Computed, but the save dropped it. The row says why | bright red |
| SciStack error | A bug in SciStack, not in your code, or an error it could not classify (the row says which) | bright purple |

- **Counts** are combinations. A row covering several (two variants at one location)
  shows its worst outcome and lists the rest on hover.
- **On and off** is shown by an outline, separate from bright and dull. A tile at 0
  can still be switched.
- **Seeing only failures:** Hide all, then click the failure tile. A row shows when
  its Diff tile is on **and** one of its Now states is on.
- **Finer exclusions:** "New result · 1 trial excluded", with the reason on hover.
- **An older run** reads "The Diff: Run of Dec 21, 14:05". A run stored before this
  change shows "not recorded" instead of a number on Missing data and Excluded.

**Details** (still folded): one aligned row per item. Settings at their default share one line.

```
IN   ▦ Variable    emg      RawEMG         2000×8
IN   ◆ Parameter   cutoff   20
OUT  ▦ Variable    FilteredEMG   V2        2000×8    Open ▸
SET  ⚙ locations = subject 01–05
SET  ⚙ on_error = stop                     (4 others at default ▸)
```

**Order.** With `A → B → D` and `A → C → D`, clicking B gives `A, B, D`; clicking D
gives `A, B, C, D`. A branch is finished before the next one starts. The arrows and
an input's heading move inside the path and never rebuild it. (Built with one
exception: an input made by a step outside the path starts that step's own path.)

## 4. Stages

1. **Step order (GUI frontend).** `pathThrough(graph, nodeId)` in `pipelineTreeCore.ts`,
   beside `stepsInOrder`, sharing one sort: depth-first, a loop kept together, ties by
   canvas position, then label. `StepViewContext` holds the clicked node. The Steps tab
   keeps the whole canvas, with the same sort. First a failing test for each of the two
   faults in section 2.
2. **Record what never reached the loop (scidb).** `foreach_prepare` hands the recorder
   the excluded combinations (with reason) and those with a missing input (with its
   name). `RunRecorder.finish` writes them to `_run_outcome` as `excluded` and
   `missing_input`, and the unfinished ones of a cancelled or stopped run as
   `not_reached`. The summary notes that these were recorded, which is how "0" is told
   from "not recorded". MATLAB runs use the same prepare and recorder.
3. **One owner of outcomes (scidb).** New `provenance/run_outcomes.py`: the tiles (order,
   label, glyph, meaning, group) and `outcomes_of(run)`, one outcome per combination,
   from queries only. `run_report` returns `outcomes`, shaped like a table column so
   the existing row rules apply (a subject-level outcome shows dimmed on its trials).
4. **The Diff (GUI frontend).** The title, the tiles, the button, the "This run" column.
   One `Tiles` component for both the Diff and Now, and for the Data popup's filter row.
5. **Details and removals (GUI frontend, scidb).** The aligned rows. Remove the two
   sections and what only they used (section 6).
6. **Docs.** `run-report.md`, `pipeline-status.md`, `data-view-variant-picker.md`.
7. **Data preview popup** (added with the approval). A variable's name in the details
   opens one table: the lower of the two there were. The heading names the variable, with
   the DuckDB type below; what the upper table said is on hover; 500 rows instead of 50.

## 5. Decisions

- **D1. How big are problem tiles?** a) all tiles the same size, colour does the work
  **(recommended: a fixed grid is easiest to learn)**; b) "Went wrong" larger.
- **D2. The Data popup's filter buttons.** a) same tiles and Hide all button there
  **(recommended: one component, one behaviour)**; b) leave the popup as it is.
- **D3. Excluded rows in the Now table.** Today they start hidden. a) everything starts
  on, Excluded too **(recommended: one rule for all tiles)**; b) Excluded starts off.
- **D4. The code that compared a run with the previous one** (`combo_changes`). Nothing
  but the removed section uses it. a) delete it, git keeps it **(recommended)**;
  b) keep it unused.

## 6. Risks and checks

1. **Two owners?** The tiles come only from `run_outcomes.py`; counts in the status
   line stay `RunSummary`'s. A test asserts, for every kind of run, that the tiles add up
   to the status line's total plus the combinations that never started.
2. **History leaking into today's state.** The main risk. `outcomes.latest_outcomes`
   reads every `_run_outcome` row but findings, so a new `excluded` or `missing_input`
   row would hide an older `failed` and change node colours. It must read only
   `failed`, `no_data` and `not_saved`. Test first: node states are identical before
   and after stage 2.
3. **Simplest version?** Excluded could be worked out later from the exclusion history,
   but not which combinations the run would have covered. Recording is plainer.
4. **False alarms.** "Missing data" counts what the run was asked to cover. With no
   "Within" on the tab, a 6MWT-only step also counts Grip and MMT, as the canvas does.
   It is amber, not red, and names the input.
5. **An arrow mistaken for a click.** The arrows select the node on the canvas, and so
   does a click. Only a click may rebuild the path, or it would change under you. Tested.
6. **Exclusions that are not applied.** When a call gives every key's values itself, or
   files on disk decide the combinations, `_existing_combos` skips its exclusion filter
   and says so in the log. Stage 2 checks whether such a run computes excluded
   combinations. If it does, that is a separate bug: I will report it to you, and the
   tile will show what really happened.
7. **Database size and speed.** Up to one small row per dropped combination per run.
   Written in one bulk insert, timed in the log.
8. **Not in the tiles:** NaN carried over from an input, and shapes read on request.
   They stay under "What looks odd?".
9. **Removed:** "Changed since the previous run", "Inclusions and exclusions", the
   outlined filter buttons, and `combo_changes` if D4a (`run_local_start` moves to
   `run_summary.py`). **Lost:** the direct comparison with the previous run.
   Expected / Not expected marks were already hidden and stay in the CLI.

## 7. Logging

- `[run_outcomes] run=… fn=…: new=12 same=1 … total=23 in N ms`, and a WARN when the
  tiles do not add up to the run's own counts.
- `[outcomes] … stored N excluded, N missing input (by input: …), N not reached in N ms`.
- `[StepView] path through X: N step(s): A, B, C`; `[StepView] tiles on: …; N of M rows shown`.

## 8. Tests

- **New:** `scidb/tests/test_run_outcomes.py`: each outcome once, on uneven data (a
  subject with fewer trials, a missing file), for a step that reads files and one that
  reads variables; a cancelled run; an old run; an exclusion below the step's level;
  node states unchanged by the new rows.
- **Extend:** `test_run_report.py`, `test_run_summary.py`, `test_pipeline_status.py`,
  `test_live_view_guard.py`; the MATLAB bridge's run-summary tests;
  `test_run_report_service.py`; `pipelineTreeCore.test.ts`, `dataView.test.ts`,
  `runReportTypes.test.ts`; `e2e/test_step_view_journey.py`.
- **CI tripwires:** `tools/guard_tests.py`, scidb boundary, statement budget, bundle
  freshness, the browser journeys that read node colour or the Data popup's filters.

## 9. Not in this plan

Following one location across the canvas; comparing any two runs; the slow canvas
status check; the "mixed results" warning, which still judges today's database.
