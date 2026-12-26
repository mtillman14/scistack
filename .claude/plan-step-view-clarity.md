# Step view: say what changed, make "Now" clear, give plots their own view

*Drafted 2026-12-26, revised the same day with your answers. Status: approved 2026-12-26; implemented 2026-12-26; not committed. Follows `.claude/plan-diff-tiles.md` (shipped in v0.4.87).*

## 1. The request

You went through the Step view of six nodes and found places where it doesn't say enough
(which value changed, which variable a message is about), says it twice (the two rows of
tiles), or says something that doesn't fit (plots, "0 computed", 2 combos but 29 trials).
This plan covers all of them. A Step view for submodules is left for a later plan, as you suggested.

## 2. Your questions, answered

Checked in the log and on a copy of `/workspace/afl.duckdb`. That copy ends on Dec 24, so
today's runs are known only from the log.

| You saw | What is going on |
|---|---|
| `read_excel`, PLT003: "values differ" | One value changed: `HR Post (bpm)` at minute 6 went from **91 to 130**. The distance (763.8) and minutes 1–5 are the same. The call and code were the same, so the likely cause is an edit to the Excel file. |
| "Total: Not recorded for this run" | The run is from Dec 23. Storing which combos a run sets out to cover was added on Dec 24. What it left out was never stored, so it can't be filled in. A new run gets a total: today's `load_json` says "Total: 1 combo". |
| What "Now" is | The upper box is what **one run** did and never changes. "Now" is how the step stands in the database **at this moment**. They differ only if something changed after the run. Nothing on screen says that, so the tiles look like repeats. |
| `plot_6MWT…`: "12 Changed code", but "1 outdated" | Both are true, at different times. The plot ran at 13:21 with new code. At 13:34 `read_excel` ran again and changed the 91 to 130, so the PLT003 minute 6 figure is now out of date. |
| "12 values same" on that plot | Meaningless. A plot's stored "value" is its **file path**, so this only says the path didn't change. |
| `plot_vo2max`: minutes 1–5 "Missing data" | Two causes. **A bug:** plot nodes never pass their own settings to "Now", so a minute filter on a plot would be ignored. **And** in the Dec 24 copy, the filter for minute 6 is on `estimate_vo2max`; `plot_vo2max` has none. |

**Two things you didn't ask about**

- **Plot nodes are always red.** The same bug means they never get a status ("no verdict" in the log).
- **The 12 `plot_6MWT_distance_with_CI` figures go to 2 files.** `plots/PLT003/E01/6MWT_distance.png`
  has no minute in its name, so each minute overwrites the last. The log's 10 warnings for this node fit that.

## 3. What you will see

**A changed value** (`read_excel`, PLT003):

```
before  = Matches existing · ⚠ reran, values differ · The same inputs and code gave another value…
after   = Matches existing · ⚠ reran, values differ · HR Post (bpm) at minute 6: 91 → 130
```
Clicking the row lists every changed value: location, column, before, now. For an array it
says how many numbers differ and the largest difference. The rest of the sentence moves to the hover text.

**A changed input** (`estimate_vo2max`, PLT003):

```
before  ↻ Changed inputs · values differ · hr_at_end_of_6MWT: newer data
after   ↻ Changed inputs · values differ · Distance_6MWT → hr_at_end_of_6MWT: HR Post (bpm) 91 → 130
```
Each input column also lists the arguments it feeds under its name (`Distance_6MWT` /
`hr_at_end_of_6MWT, walk_distance_m`), and the changed input's cell is marked in that row.
Clicking the row also shows the step's own result, before and now. An argument whose column didn't
change (`walk_distance_m`) is no longer listed as "newer data".

**"Now"** loses its tiles. One sentence replaces them, and each count is a link that shows only those rows:

```
before  NOW   [✓ 11 present] [↻ 1 outdated] [✕ 0 failed] [∅ 0 missing] …
after   HOW IT STANDS NOW   11 of 12 up to date · ↻ 1 out of date: Distance_6MWT changed at 13:34, after this figure was drawn (13:22)
```
The figure meant is PLT003, minute 6. It was drawn from the old heart rate (91); then `read_excel` ran again
and saved 130. Minutes 1–5 were saved again too, with the same values, so their figures stay up to date.
With several out of date, the times are on each row and the sentence reads "↻ 3 out of date: Distance_6MWT changed".

**When the change is further upstream** (`Distance_6MWT` → `estimate_vo2max` → `plot_vo2max`), the sentence names
what changed and what to run, in order, and each row does the same for its own combo:

```
↻ 1 out of date: Distance_6MWT changed at 13:34, 2 steps before this one. Run estimate_vo2max, then this step.
```
Once `estimate_vo2max` has been run again: "Estimated_VO2max changed at …, after this figure was drawn. Run this step."

It is the status line the canvas node already uses, so the two can't disagree. It is right whichever
run the dropdown shows, and when no run is recorded.

**A plot step** (`plot_vo2max`):

```
One figure per: subject › session › task › minute          10 not selected (minute 1–5)
THE DIFF   [✓ 0 Drawn for the first time] [= 0 Already drawn] [↻ 1 Redrawn: new data] [✕ 1 Error] …
location          This run               Estimated_VO2max   Figure
PLT003 … 6        ↻ Redrawn: new data    ✓                  ✓ up to date   6MWT_estimated_vo2max.png  Open
PLT005 … 6        ✕ list index out of…   ✓                  ✕ failed
```
- `Figure_vo2max` is no longer shown as a variable. The column is "Figure".
- Minutes 1–5 are "not selected" because `estimate_vo2max`, which makes the input, leaves them out (D5). Tick them
  there again and, until they have data, they are listed here as "↓ Missing data".
- A redrawn figure also says **picture changed** or **same picture** (D2). A figure drawn before this ships has
  nothing to compare with, so it says neither.
- The Figure column also says when the file is gone, or now holds another combo's figure.
- For `plot_6MWT…`, a line above the table: "⚠ 12 figures are saved to 2 files, so each minute
  overwrites the last. Add {minute} to the file name, or draw one figure per subject, session and task."

**Smaller texts**

| Where | Before | After |
|---|---|---|
| Run dropdown | `Latest: … 0 computed` | `Latest: … all skipped` (mixed: `3 computed, 9 skipped`) |
| Older run | `Total: not recorded for this run` | `2 combos ran. This run is from before SciStack recorded what a run leaves out. Run it again for a full total.` |
| `loadGaitRiteOneFile` | `2 New schema key combos` | `2 New schema key combos → 29 trials`, and on each row how many that file gave. "Trials" is not fixed text: it is the key the output is saved per, below the keys the step runs per. For `splitTrialsByGaitCycle…` it reads "→ 39 cycles"; with two such keys, "→ 40 results, per trial and cycle" |

## 4. Stages

1. **Plots are judged by their own settings (GUI service).** `attach_step_verdicts` skips a node
   with no outputs. Removing a figure's box from the canvas takes it off the plot's outputs, and all of yours are
   removed. (Corrected while implementing: plots whose box is drawn were already judged.) A plot always records its
   figure, so it is judged on it, box or no box. Plots then get a status, a colour and their own location filter.
   *Checked on the copy:* with minutes 1–5 left out, `plot_vo2max` goes from "1 of 12, 10 missing
   input" to "1 of 2, 10 not selected".
2. **Left out by an earlier step (scidb, then GUI service).** The canvas already tells scidb a few facts only
   it knows (`scidb.store.canvas_facts`), for Python and MATLAB runs and for the status. Add one: per
   variable, which locations the steps making it leave out. The status and the run's record both read it.
3. **Before → now values (scidb, then GUI).** `earlier_results` already pairs each new result with the one it
   is compared to; it returns every paired record instead of one. One query then lists the differing columns.
   Small runs show it in the row, large ones when you click, by the size rule the view already uses.
4. **Messages name the variable (scidb, then GUI).** `input_changes` gives variable, argument and
   column. The out-of-date reason names the input and both times instead of "an input was re-saved".
   The check already looks at every earlier step (tested), but returns only yes or no. It will also return
   which variable changed, when, and which steps between it and this one are out of date there.
   **One gap to close (tested):** when an earlier step runs with a new Parameter value (k = 2, then 3), only the
   step right after it is marked out of date. Steps further on still say "Succeeded" until that one is run again.
   `status._unread_inputs` compares direct inputs only; it will follow the same chain as the re-saved check.
5. **Picture fingerprints (scidb, scimatlab).** Computed when a figure is saved, stored in a new table (one row
   per save) and in the file's stamp.
6. **Plot steps (scidb, then GUI).** `run_outcomes` gets plot wording for the same tiles, with "picture changed /
   same picture" in place of "values differ / same". The file check moves out of `collect_report` into one
   function that the report, the sidebar and the Step view all read.
7. **"How it stands now" (GUI).** Remove the lower tiles; add the sentence with links. The tiles in
   the Data popup stay.
8. **Smaller texts (scidb).** The run's short count, the older-run total, and "→ 29 trials". The dropdown
   stops building its own text.
9. **Docs and bundles.** Update `run-report.md`, `pipeline-status.md`, `plotting-leaf-nodes.md`; rebuild both bundles.

### What the database does, and what stays in Python

| Work | Where |
|---|---|
| Which earlier result to compare with, and whether it differs | Database (already) |
| Which values changed, old and new | **Database.** Tried on the copy: found the 91 → 130 in 20 ms. Counting the differing numbers of two 200,000-number arrays took 15 ms |
| How many trials or cycles each run saved | **Database**, one grouped count |
| Which figures share one file | **Database**, one grouped count. Tried: 2 files, 6 minutes each |
| Did the picture change | **Database**, comparing two stored fingerprints |
| Making the fingerprint; checking that a file exists and whose stamp it has | Python: it needs the figure or the file |
| Which locations earlier steps leave out | Python: the canvas settings and their matching rule live there, and there are only a few |

This drops the Python comparison module from the first draft.

## 5. Decisions (settled 2026-12-26)

- **D1. The lower tiles:** replaced by the sentence and links.
- **D2. Did the picture change?** Store a fingerprint. Today's stamp holds the record's id, inputs and time, but
  nothing about the picture. It goes in the file's stamp as you asked, **and** in the database, which is what gets compared:
  a redraw overwrites the old file, and for `plot_6MWT…` that file holds another minute's figure.
  - PNG: a hash of the image data, leaving out the metadata. This works for MATLAB too.
  - SVG, PDF, EPS: their bytes differ on every save (tested), so the drawn pixels are hashed instead.
  - A MATLAB or self-saved figure with no PNG: "can't tell if the picture changed".
- **D3. Several figures saved to one file:** warn only.
- **D4. A deleted figure file:** Step view only.
- **D5. A step follows the filters of the steps before it:** where the input **has no data** because
  every step that makes it leaves that location out, it counts as "not selected", through any number of steps.
  Where the input **does** have data, the step still runs. Without that limit, following a filter could stop
  steps that work today: `splitTrialsByGaitCycle…` is set to PLT003 only, and everything after it would skip PLT005
  even where PLT005 has good data. No run computes more or less than it does now.

## 6. Risks

- **Two owners?** The plan removes two: the dropdown's own count text and the second row of tiles.
  All new sentences come from scidb. A figure's state stays `status`'s; the file check is a separate fact beside it.
- **History leaking into today's state?** Earlier values are read only to explain a run's row. "Now" never reads them.
- **Colours will change.** Up-to-date plots turn from red to green. `plot_6MWT…` and `plot_vo2max`
  stay red, for real reasons.
- **More steps read out of date than before,** after a new Parameter value two or more steps back. They were out of
  date already; only the status didn't say so. Keeping both values in use on purpose must not mark anything: a
  test covers it.
- **Values that differ in storage only** (a changed column type, for example): the row says so, and
  never shows an empty list. Blank equals blank.
- **An earlier result that was deleted since:** "the earlier value was deleted".
- **Speed.** Comparing reads data, so only small runs do it unasked. Figure files are checked when a
  plot's Step view opens, never when the canvas is drawn. Stage 1 adds one status per plot to each
  canvas refresh; the log will show the cost.
- **What you lose:** showing any mix of states in the lower table (say, failed and missing together); a link shows
  one state at a time. The Data popup keeps its tiles for that.
- **A fingerprint can change without your data changing,** for example after a matplotlib update or with random
  jitter. It says the picture differs, not why, and it never makes a figure out of date.
- **Two steps make one variable:** a location counts as left out only when both leave it out.
- **A filter you lift counts at once,** because the canvas's current setting is read, never an earlier run's.
- **Scripts** have no canvas, so nothing changes for them.
- **Moving the file check:** `collect_report` covers a missing file, a file overwritten by another figure, a file
  with no stamp, and other file types. The shared function keeps all four, with a test for each.

## 7. Logging

- `[changes] run=… Distance_6MWT: 1 of 24 value(s) differ at 1 of 12 location(s) in N ms`
- `[step_status] N verdict(s), M not judged: [node: reason]`, so a skipped node can't go unnoticed again.
- `[left_out] Estimated_VO2max: 10 location(s) left out by estimate_vo2max (minute 1–5)`
- `[picture] plot_…: N same, M changed, K not comparable; fingerprints made in N ms`
- `[figure_files] plot_…: 12 figure(s), 2 file(s), 10 overwritten, 0 missing in N ms`, a warning when files are shared.

## 8. Tests

- **`scistack-gui/tests/test_step_status_service.py`, `test_plot_node_runs.py`:** a plot node gets a status,
  turns green when up to date, and its minute filter moves minutes between "not selected" and "missing" when set and lifted.
- **`scidb/tests/test_run_outcomes.py`:** one changed cell among many; arrays; blanks; a changed type; a deleted
  earlier value; two arguments from one variable where only one column changed; plot wording; 2 files → 29 trials.
- **`scidb/tests/test_run_summary.py`, `test_run_report.py`:** the short count, and the older-run text.
- **`scidb/tests/test_pipeline_status.py`:** the out-of-date reason names the input; a change two and three steps back names
  the steps to run, in order, and the list shrinks as each is run; two branches changed at once; a new Parameter value two steps back.
- **`scidb/tests/test_figure_identity.py`:** two combos sharing one file; a missing file; the same picture twice, and a changed
  one, as PNG, SVG and PDF; two minutes in one file are each compared with their own earlier picture.
- **`scidb/tests/test_step_selection_status.py`:** left out by the step before, and by one two steps back; lifted; two makers;
  a location that still has data runs; the run's tiles and the status agree. A MATLAB run gets the same fact.
- **`dataView.test.ts`, `runReportTypes.test.ts`, `tests/e2e/test_step_view_journey.py`:** the links filter rows; a plot step in the browser.
- **CI tripwires:** `tools/guard_tests.py`, bundle freshness, statement budget (stage 1 adds queries), golden snapshots.
- **At the end:** replay your runs on a copy of the database and compare with the table in section 2.

## 9. Not in this plan

A Step view for submodules; comparing any two runs; noticing that an input file's contents changed
before a run; speeding up the Step view's lower table (2.4–2.7 s in today's log,
nearly half of it waiting for the database), which deserves its own measured plan; fixing `plot_vo2max`'s own error (`list index out of range` at PLT005 minute 6); a release.
