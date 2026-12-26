# Plan: a Step view for submodules

Status: approved and implemented 2026-12-26 (all stages, uncommitted). What was built differs from the text below in two places:

- **A cell shows the worst state, not its own.** The mock-up drew a cell's own mark beside the step's
  (`↻ filterXSENS ✕`). Built: `✕ filterXSENS`, and the record's own state is in the text you get by clicking
  it. This way the bar, the counts, the row filter and the cell are one answer.
- **Stage 0b does one of its three questions** ("when was each record saved"). The other two (what the
  project states, when each step last ran; together about 0.13 s on the measured copy) would have needed the
  database's filtering repeated in Python, a second owner of those rules, for little time.

## 1. What you asked for

"Can we please plan how to implement something like the Step view for submodules?"
Because: "A submodule was red and I couldn't tell why. And there were 44 records in
the output variables and I couldn't easily tell the status of each record like I can
in one function node's Step view."

So: one panel for a submodule that says **why it is red**, lists **its steps**, and shows
**every record of its outputs with its status**. Already settled by you:

- both a list of steps and one table for the whole submodule (Q1 c);
- each step's line shows that step's own latest run, with its time (Q2 a);
- a nested submodule is one line that opens its own view (Q3 a).

## 2. What you will see

### On the submodule itself

Today: its name, a border and fill in its steps' worst colour, and badges for unconnected ports. The
reason for a red is only in the hover text, as step names. New, in the places a function node has them:

```
┌──────────────────────────────┐
│ ⧉ pipeline                   │
│ segment_emg_joint_angles     │
│ [██████████████████████████░░]   44 red (failed) · 4 grey (not there yet), of 48
│ ✕ filterXSENS: 18 failed     │   click → Step view
│ ▶ Run  ⎘ Duplicate  </>  ⚙   │
└──────────────────────────────┘
```

- **The bar** has one unit per record place that comes out of the submodule (here 48: 44 cycles, and
  4 trials with no cycles yet), like a function node's bar. Each unit takes the **worst state of any
  step inside that leads to it**, in a function node's four colours: green up to date, yellow out of
  date, red failed, grey not there yet. Excluded places take no room.
- Example: `SegmentedXSENS` at a cycle is out of date (yellow by itself), but `filterXSENS` failed at
  that cycle's trial, so the unit is red. A bar made from the outputs alone would show yellow, or even
  green when an older result is still there.
- **The line under it** names the step to look at first, with "+1 more" if there are others. It also
  covers what a bar can't show: a red step that leads to no output (`plot_…: ✕ 2 failed`), and a red that
  comes from outside (`waits on LoadedGAITRite`). So a red submodule always says why.
- A nested submodule gets the same bar and line on its own parent canvas.

### The Step view

Open it by right-clicking a submodule → **Step view…**, or by clicking a submodule while
the panel is already open.

The example is your `segment_emg_joint_angles` on the 6MWT tab, with the states your log
recorded today at 13:58. Today the node is red and only its hover text names steps.
Run times and run counts below are illustrative, and so is the link
between the 4 missing GAITRite trials and the 4 missing inputs.

```
segment_emg_joint_angles                                    Open every run ☑   ×

STEPS                          how it stands now                       latest run
✕ preprocess_xsens  (2 steps)  filterXSENS: ✕ 18 failed                today 13:50
✓ preprocess_emg    (3 steps)  nothing to run                          23 Dec 14:00
✓ loadGaitRiteOneFile          25 of 29 up to date · ∅ 4 missing       22 Dec 10:07  2 computed
✕ splitTrials… → SegmentedXSENS   0 of 48 up to date · ↻ 44 out of date · ↓ 4 missing input   22 Dec 10:52  …
✕ splitTrials… → SegmentedEMG     0 of 48 up to date · ↻ 44 out of date · ↓ 4 missing input   22 Dec 10:51  …
✕ timeNormalizeData → SegmentedXSENS_TimeNormalized   0 of 44 up to date · ↻ 44 out of date   …
✕ timeNormalizeData → SegmentedEMG_TimeNormalized     0 of 44 up to date · ↻ 44 out of date   …

HOW IT STANDS NOW                                            Within: task = 6MWT
Starts at:  filterXSENS (✕ 18 failed)
            splitTrials… → SegmentedEMG (↻ 44 out of date: FilteredEMG changed at 23 Dec 14:00)
            loadGaitRiteOneFile (∅ 4 missing: trials 12–15 of PLT003, which other data has)
Run, in this order:  filterXSENS, splitTrials… (×2), timeNormalizeData (×2)

Location                      SegmentedXSENS    SegmentedXSENS_TimeNorm…  SegmentedEMG   …
PLT001 E01 6MWT 1 · cycle 1   ↻ filterXSENS ✕   ↻ filterXSENS ✕           ↻ splitTrials… ↻
…one row per cycle…
```

- **A step's line.** "How it stands now" is the same text as in that step's own Step view.
  When one function is used twice, the line adds what it writes, so the two can be told apart.
- **The name in a bad cell** is the step in the worst state among those that lead to that record. If
  several are equally bad, it is the furthest upstream. The bar uses the same answer. The 44 cycles of `SegmentedXSENS_TimeNormalized` are out of date because
  `FilteredXSENS` changed, and the step that makes it, `filterXSENS`, has since failed: that is what to
  fix first. Clicking a cell shows the full sentence, as it does now.
- **Counts filter the rows**, as in a step's view ("↻ 44 out of date" keeps those rows).
- **Red from outside.** If every step inside is up to date but something they read is not, the
  line says "waits on LoadedGAITRite, not up to date", and the panel says that nothing inside
  needs to run. Today this looks red with no reason anywhere.
- **The table's columns** are what comes out of the submodule's output ports. A **Show every
  variable inside** switch (off at first) adds the rest: `RawXSENS`, `FilteredXSENS`, `RenamedEMG`, … It changes
  the columns only, never the bar or the counts. Variables going in come first. Yours has only paths and Parameters going in, so it has output columns only.
- **No "This run" column**: each step has its own latest run, so there is no single run to compare.

**Clicking a step's line** opens that step's normal Step view in the same panel. The canvas
stays where it is (D1 a). The header then reads:

```
◂ segment_emg_joint_angles   ◂ preprocess_emg   splitTrials… → SegmentedXSENS   splitTrials… ▸      Open on the canvas ▸
```

- `◂ segment_emg_joint_angles` goes back one level. From a step in `preprocess_xsens` it goes to
  `preprocess_xsens`, then to `segment_emg_joint_angles`.
- The arrows walk the submodule's list.
- **Open on the canvas ▸** goes into the submodule, where the step's settings are.

## 3. How it works

1. **The list costs nothing extra.** Drawing a submodule node already judges every step inside
   it to get its colour. Those answers are thrown away except for the colour. The node will now
   carry them. The list and the colour are the same data, so they cannot disagree.
2. **The table asks again when opened.** It needs every location, which is too much to put on a
   node. The panel sends back each step's own question (`judged_as`, as a step's view does now)
   and scidb returns one combined table.
3. **The worst step behind a record: one rule, in scidb.** For one output record, look at the step that
   made it and every inner step above that, at the same place (the keys both have). Take the worst
   state, by the order a function node already uses to combine its outputs. On a tie, take the furthest
   upstream. This one answer gives the bar's unit, the name in the cell and "Starts at".
   - It looks past steps that are up to date: a step can be fine while one above it failed on its last
     run and its older result is still there.
   - Different levels: a cycle matches its trial. Going the other way, any bad cycle counts.
   - Excluded places are ignored.
   - "Missing" and "no file to load here" count only for a record that is itself missing. Your
     `loadXSENSOneFile` has no files at 18 places; it is not blamed for `filterXSENS` failing.
   - A cause outside the submodule is not searched for. The cell's sentence already names the variable.
4. **The bar costs no extra queries.** While the canvas is built, every step's full answer, place by
   place, is in memory. Today it is cut down to counts straight away. The rule runs before that.

### Measured on a copy of your database (8 of the 10 inner steps)

| | time |
|---|---|
| The list | 0 s (already computed); about 1.4 KB per step added to the canvas reply (87 KB now) |
| All steps' latest runs | 0.02 s |
| Judging the steps one at a time | 3.2 s |
| Judging them with one shared read of the current records | **1.5 s** |

The list and the bar are there at once and the table follows in roughly 2 s, less with stage 0. The two `splitTrials…`
steps were not judged on my copy (most likely because their MATLAB files aren't on this machine), so the
real time will be a little higher. The switch in the table needs no new request.

### Can the work move into the database?

Measured on the same copy, judging those 8 steps: 1.9 s, of which **1.73 s (about 90%) is already inside
DuckDB**. So moving calculations into SQL would gain almost nothing. The time goes into **672 separate
queries**, about 84 a step and 2.6 ms each. The way to speed it up is to ask fewer:

| Kind of query | Queries | Time |
|---|---|---|
| Exact repeats: same question, same values ("has the data been cleared?" 33 times) | 355 | 0.63 s |
| Same question, different values (one step's or one record's at a time) | 246 | at most 0.70 s |
| Asked once | 71 | 0.40 s |

- **Do, stage 0a: never ask an exact repeat.** While a set of steps is judged, the connection remembers
  each answer and hands it out again; any write forgets them all. One place, no query is rewritten.
  672 → 317 queries, about 1.9 → 1.3 s.
- **Do, stage 0b: ask three simple questions for everything at once.** When was each record saved (40
  left), what does the project state (45), when did each step last run (8). About 0.15 s more.
- **Not now: one "what is upstream" query for all steps.** The largest left (about 0.2 s), but it rewrites
  how a step is judged up to date, where a mistake shows a stale result as green.
- The canvas judges its steps the same way, so it gains too. By how much was not measured.
- **Can't move:** whether a step's code changed and which files exist are read from disk. The database
  can't see them.
- **Shouldn't move:** saving each record's status in a table. It would be quick to read, but wrong as soon
  as a file, a Parameter or an input changed, and it would be a second owner of the status.
- **Stays in Python:** the worst-step rule. It works on answers already in memory, a few hundred
  lookups, and one of its inputs (code changed) never reaches the database.

## 4. Stages

Each can be tested and used without the next.

**Stage 0: fewer queries.** Can ship on its own.
- 0a (sciduckdb, switched on by scidb's `current_record_snapshot`): repeats are answered from memory. Only
  plain reads; never a query with a clock, a random value or a sequence. Callers get their own copy, so
  one can't change another's answer. `write_count` drops everything, as it does for the shared answers today.
- 0b (scidb): the three questions of section 3 asked once for all steps or records.

**Stage 1: the worst-step rule and the combined table (scidb).**
- New small module `provenance/step_group.py`: several verdicts → the worst step behind each output
  record, the counts for the bar (`state_counts`, the same shape as a verdict's), "Starts at" and "Run, in
  this order".
- New `data_view.steps_view(db, verdicts, outputs=…)`: every variable's column straight from each verdict,
  marked as in, out or inside, plus the above.

**Stage 2: the node carries its steps and its bar (GUI backend).**
- `domain/ports.py`: which variable comes out of each output port, by the existing port tracing. With no
  output port, what the last inner steps write.
- `attach_step_verdicts` hands the full verdicts on to `scope_service.build_pipeline_nodes`, which puts on
  each submodule node: `inside` (its steps and nested submodules in pipeline order, each with label, state,
  verdict, `judged_as`), the bar's counts, and the line under the bar. Same steps as the colour uses.
- `graph_service._colour_nodes` returns, next to each state, which inputs are not up to date ("waits on").
  Today that is only written to the log, and not for steps on other canvases.
- `run_state_members` is replaced by `inside`; the hover text reads that.

**Stage 3: asking for the table (GUI backend).**
- `data_view` part `submodule`: judges each step inside its own canvas's scope, all under one shared read,
  then calls `steps_view`.
- `run_report` part `latest`: the newest stored run of each step, by the same query that a step's own view
  uses to pick its latest run.

**Stage 4: the node and the panel (frontend).**
- `PipelineNode`: the bar and the line. The function node's bar becomes one shared component, so both use
  the same colours and grouping.
- The "Show every variable inside" switch, remembered while the page is open.
- `SubmoduleView.tsx`: the list, then the table with the existing `LocationTable`, `CellPane`
  and count filters. The list line and the run summary's line become one component.
- `StepViewContext`: opens a submodule; remembers the way back; a step reached from a list
  carries its own data, so it isn't judged as "every use of this function".
- Right-click menu entry; click while the panel is open.
- In a step's table, clicking an input made inside a submodule opens that submodule's view. Now
  it only prints "Double-click it on the canvas to go in".

**Stage 5: docs and bundles.** `docs/claude/run-report.md` and `submodule-ports.md`; rebuild both bundles.

## 5. Risks

1. **Two owners?** The colour, the list and the table all come from `step_status`. Colour,
   list and bar are one computation. The bar and the cells use one rule. The table is a second call with the same question, so it can be
   newer than the node for a moment; it is asked again on every canvas refresh, as a step's view is.
   A step's line and its own view both use `standing()`. "Latest run" uses the same query.
2. **History leaking in?** No. States are the current records only. The latest run's line is
   history and is labelled with its time.
3. **Simplest version?** The simplest is the list alone. It explains the red but not the 44
   records, so it doesn't meet your Q1. Stage 1 plus the list could ship first if you want it sooner.
   A plainer rule for "where it starts" would reuse the existing "what changed" chain. It names
   the wrong step when a step above failed but its older result is still there, which is your
   `filterXSENS` case.
4. **New kinds of bug:** a wrong step named (tests below cover each case in section 3); a click
   on a line while the canvas is refreshing (the step keeps the data it was opened with until
   the canvas has it); a submodule on two tabs (every question is asked from the open tab, as now).
5. **What is deleted?** `run_state_members`; the "Double-click it on the canvas to go in" text.
   Nothing you can do today is lost.
6. **Replacing a check?** None. No colour rule changes: the same nodes are red before and after. A red node
   can still have an all-green bar (a red side step, or a red from outside); the line under it says so.
   Stage 0 changes how often a question is asked, not the answer: a test compares every step's verdict
   with remembering on and off, after each of a save, a clear, a Parameter change and an exclusion.
7. **Hidden steps** don't count towards the colour today, so they aren't in the list either.
8. **Layer.** Status, the table and "where it starts": scidb. What is inside, ports, tabs: GUI
   backend. Layout and clicks: frontend.

## 6. Logging

- `[scope_service] placement … bar: 44 failed, 4 missing input of 48; worst steps: filterXSENS=44, loadGaitRiteOneFile=4`
- When a set of steps has been judged: `queries asked=317, repeats answered from memory=355, dropped by a write=0`.
- `[steps_view] 10 step(s), 4 output column(s), 48 row(s); bar 44 failed, 4 missing input` (scidb)
- `[timing] steps_view: TOTAL=… (judge=…, inputs=…, starts_at=…)`
- `[submodule_view] segment_emg_joint_angles tab=6MWT: node red, view red; 5 to run: …`, and a **WARN**
  when the view and the node's colour disagree. The panel sends the colour it is drawn with.
- `[scope_service] placement …: red from 10 step(s)` gains `waits on […]` and the number of hidden steps left out.
- Browser console: `[StepView] open submodule … from=menu|canvas|input`, `back to …`.

## 7. Tests (targeted)

New:
- `scidb/tests/test_step_group.py`: a step up to date with a failed one above it (the unit is red);
  a failed step two levels up with its older result still there; coarser
  and finer levels; a loader with no file, above a failed record and above a missing one; excluded places; two makers; a cause outside; uneven data.
  Also: run, change one thing, ask again, run, ask again.
- `scidb/tests/test_current_record_snapshot.py`: the stage 0 comparison; a repeat after a write is asked again; a changed copy doesn't change the next answer.
- `scidb/tests/test_pipeline_status.py`: `steps_view`'s cells equal each step's own `step_view` cells.
- `scistack-gui/tests/test_submodule_step_view.py`: the list's worst state equals the node's colour;
  the node's bar equals the table's counts; an all-green bar on a red node always has a line saying why;
  one submodule on two tabs, red on one only; nested; a hidden red step; red only from an outside
  variable; a variable both used inside and coming out (your `SegmentedXSENS`); no output port.
- `scistack-gui/tests/e2e/test_submodule_step_view_journey.py`: right-click a red submodule → "Starts at"
  → filter to the bad rows → open the inner step → back → nested → back twice → Open on the canvas.
- Frontend unit tests: way back, arrows over the list, line labels when a function is used twice.

Existing, rerun because they cover touched code: `test_submodule_tabs.py`, `test_submodule_ports.py`,
`test_step_status_service.py`, `test_node_colour_rule.py`, `test_run_state.py`,
`e2e/test_step_view_journey.py`, `e2e/test_xsens_submodule_journey.py`, `test_steps_to_check.py` (reads `run_state_members`), `dataView.test.ts`.

## 8. CI tripwires

`tools/guard_tests.py` always; `test_get_pipeline_statement_budget.py` (stage 2 must add no
statements; stage 0 should lower the count, and the budget with it); `test_scidb_boundary.py` (reach `steps_view` through `Inspector`); golden snapshots
if the node payload is pinned; bundle freshness; browser journeys that read node colours.

## 9. Decisions

Settled by you, 2026-12-26:
- **D1: a.** A click on a step's line changes only the panel; the canvas stays.
- **D2: a, with a switch for b.** What goes in and comes out; "Show every variable inside" adds the rest.
- **D3: a.** After ▶ Run, the run summary opens, as now.
- **D4: a.** One unit of the bar is one place (one gait cycle), coloured by its worst output, as on a
  function node. `segment_emg_joint_angles`: 48. (Not chosen: one unit per record of each output, up to 192.)

## 10. Not in this plan

- Running only the steps that need it from this panel (a "Run these" button).
- The arrows in a normal Step view stopping at submodules.
- A combined "what did the last run do" for the whole submodule (your Q2 a).
- Any change to what makes a node red.
- One "what is upstream" query for all steps at once (section 3).

## 11. Ideas considered

Two rounds: 7 agents, then 3 on the two open questions. I checked each kept idea's evidence in the code.

| # | Angle | Idea | Verdict |
|---|---|---|---|
| 1 | Architecture | Combined table in scidb; the GUI only says which steps are inside | Kept |
| 2 | Architecture | scidb helper for each step's latest run | Kept in part: the existing query already does it, called once per step |
| 3 | Architecture | Colour rollup stays in the GUI and nested lines reuse it | Kept |
| 4 | Reuse | Build the list from existing owners of membership, verdict and order | Kept, except the order: the frontend's needs a canvas that isn't open |
| 5 | Reuse | Extend the per-location status, no second one | Kept |
| 6 | Reuse | Send the deciding steps to the node | Already there (`run_state_members`); replaced by the fuller `inside` |
| 7 | Security | The server works out the steps itself instead of trusting the browser's list | Dropped: it needs a whole canvas build (seconds). A step's view already sends its question back, and this is a local single-user tool |
| 8 | Security | Reuse the existing guards for filters and function names | Kept (nothing new accepts expressions) |
| 9 | Performance | Reuse the verdicts from the canvas build | Kept for the list. The table needs every location, so it asks again |
| 10 | Performance | One shared read for the whole view | Kept: measured, 3.2 s → 1.5 s |
| 11 | Performance | One aggregate query for run times | Dropped: the simple way takes 0.02 s |
| 12 | Logging/tests | A log line comparing the view with the node's colour | Kept |
| 13 | Logging/tests | Tests for two tabs, nested, hidden steps | Kept |
| 14 | Logging/tests | Frontend test that the row names the step | Merged into the browser journey: scidb writes the name |
| 15 | User experience | A "responsible step" column, with row filters | Kept as a name in each cell: two outputs in one row can start at different steps |
| 16 | User experience | Header with a way back | Kept |
| 17 | User experience | One opening sentence saying why | Kept as "Starts at" and "Run, in this order" |
| 18 | Simplicity | No new panel; reuse the run summary's list | Kept in part: same panel and line, but its own view, since the table is needed too |
| 19 | Simplicity | Merge each step's own table instead of a new calculation | Kept: columns come straight from each verdict |
| 20 | Round 2, experience | The canvas stays; the panel keeps its way back | Kept (D1). It replaced my own first idea, going into the submodule |
| 21 | Round 2, experience | Responsible step as first column, clickable; count filters | Same as 15; filters kept |
| 22 | Round 2, experience | The submodule's line says the reason itself | Kept for nested submodules ("filterXSENS: ✕ 18 failed") |
| 23 | Round 2, simplicity | Store the responsible step on each record's status when it is made | Dropped: it names only one step up, or needs the walk anyway. Its warning about failed steps with older results shaped the rule |
| 24 | Round 2, simplicity | No special cases for levels, outside steps, loaders | Kept in part: one walk, with the loader exception stated |
| 25 | Round 2, tests | Red only from an outside variable: say so, test it | Kept ("waits on …") |
| 26 | Round 2, tests | A row must not blame a step whose own record is fine | Kept as a test: cells use the record's own state, never the inherited colour |
| 27 | Round 2, tests | Hidden red step: test and log | Kept |
| 28 | You | A bar on the submodule: each record takes the worst state of its steps | Kept. It also improved the rule in section 3, which used to stop at the first step that was up to date |
