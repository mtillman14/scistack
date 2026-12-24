# Plan: step view, run summary and coverage bar

*Drafted 2026-12-23. Status: APPROVED 2026-12-23, all stages, D1a D2a D3a D4a. Swarm: 1 round, 7 Haiku agents.*

## 1. The request

You lose track of what a run did: how many combinations ran or failed, why they
failed, where each variable has data and where it does not, and what is up to
date. You want one place beside the canvas that answers this for one function
at a time, with arrows to walk through the pipeline in order.

Already decided by you:

- The step view replaces the Run Report popup. The Data popup stays.
- A run of several steps starts on a short summary listing every step.
- `SegmentedEMG` is only meant for 6MWT; its Grip / MMT / Pinch / ROM rows are false alarms.

Out of this plan: following one trial across the whole canvas, and new port shapes.

## 2. What I found (each checked in the code or the log)

1. **The false alarms are a bug.** Your 6MWT tab already says `task = 6MWT`, and
   the canvas node counts only that. The Data popup never applies the tab's
   setting (`step_status_service.data_view`, part `view`; `status.location_status`
   takes no location filter).
2. **The Run Report mixes past and present.** Its headline and counts describe the
   run. The reasons under them come from `status.run_verdict`, which judges the
   database as it is *now*. Open last week's run and you see today's problems under
   last week's headline.
3. **That same call is slow.** 4.3 s of a 6.1 s report (`scistack-debug.log.5:35520`).
4. **The Steps tab's order can be wrong.** `stepsInOrder` only follows function →
   variable → function. It does not follow a line that passes through a glue or
   merge node or a submodule, so such steps can be listed out of order. The arrows
   would inherit this.
5. **"Present" has two meanings.** A step's count leaves outdated data out
   (`status.verdict_of`); the Data popup's `40/92` footer includes it
   (`data_view._column`).

## 3. What you will see

### The step view, below the canvas

```
 ◂ filterDelsys   splitTrialsByGaitCycle…   timeNormalizeData ▸     step 7 of 12   ✕
 Within: task = 6MWT
┌ LAST RUN  23 Dec 10:47 ▾ ────────────────────────────────────────────────────────┐
│ ⚠ Partly failed   19 combinations: 14 computed, 2 failed, 3 no data.              │
│ ✕ 2  Index exceeds array bounds      PLT003 6MWT 11, PLT005 6MWT 4   [traceback]  │
│ ▸ Changed since the previous run   ▸ Inputs, outputs and settings of this run     │
└──────────────────────────────────────────────────────────────────────────────────┘
┌ NOW ─────────────────────────────────────────────────────────────────────────────┐
│ ✕ Not complete · 14 of 19 up to date · ✕ 2 failed · ↓ 3 missing input             │
│ location              FilteredEMG   LoadedGAITRite  →  SegmentedEMG               │
│ PLT003 6MWT 10             ✓              ✓                ✓                      │
│ PLT003 6MWT 11             ✓              ✓                ✕                      │
│ PLT005 6MWT 4              ✓              ·                ↓ LoadedGAITRite        │
└──────────────────────────────────────────────────────────────────────────────────┘
```
*(Numbers are made up; names are yours.)*

- **LAST RUN** never changes once the run is over. The ▾ picks an older run.
- **NOW** is the database at this moment. It always has its own box and heading.
- Clicking an input's column heading opens the step that made it. An input no step
  on this canvas made says where it comes from (a file, saved by hand, or a submodule).
- The arrows move through the function nodes of the open canvas, and select and
  centre each node. The right sidebar then shows that node's settings as it does
  today, so the step view does not repeat them.
- Clicking a cell opens the same detail pane the Data popup has.

### The run summary, in the same panel

```
 RUN  23 Dec 10:47 · 4 steps
 ✓ loadDelsysEMGOneFile    19 combinations: 19 computed.
 ⚠ splitTrialsByGaitCycle… 19 combinations: 14 computed, 2 failed, 3 no data.
 ✕ timeNormalizeData       did not start: <reason>
```
Clicking a row opens that step, on that run. "◂ Run summary" goes back.

### The coverage bar, on each function node

A thin bar: green up to date, amber outdated, red failed, grey not there yet.
Hovering gives the counts in words. No bar on a step that has nothing to count.

### Before and after

| | Now | After |
|---|---|---|
| Data popup on `SegmentedEMG`, from the 6MWT tab | 8 red rows for Grip, MMT, Pinch, ROM | Those rows are gone. Header: "Within: task = 6MWT · Show everything" |
| Opening an older run | Its headline, with today's problems underneath | Only what that run did |
| After running 4 steps | Nothing opens unless "Open after every run" is ticked | The panel shows 4 lines, one per step |

## 4. Stages

Each stage works alone and is one commit. Words used below: a tab's **key scope** is
its "Within: task = 6MWT" setting; a step's **planned locations** are the places it is
expected to have data; a **call site** is one particular use of a function, so two
nodes of the same function are judged separately.

**Stage 1. The Data popup respects the tab (scidb, then GUI).**
- `location_status` applies the ambient key scope, using the same
  `key_scope.with_scope` → `LocationFilter` route as `step_status`. This includes
  raw variables (`_raw_status`) and data saved by another function
  (`_add_data_saved_elsewhere`), which are built separately.
- The `view` part enters the scope of the tab that asked. Every request already
  names its tab (`domain.tabs.current_tab`), so nothing new is sent. The reply says
  which scope was used, for the header, and takes one flag: show everything.
- The command line has no tab, so its output does not change.

**Stage 2. The answers the step view needs (scidb).**
- `run_report` adds the failed and no-data locations per reason, from
  `_run_outcome` (one query; today they come only with the slow `data` part).
- `StepVerdict` gains `state_counts` (locations per state), counted where
  `verdict_of` already counts them.
- The data view gains one function for a step: its verdict, a column per input
  (`location_status`) and a column per output (the verdict's own outputs, so the
  table and the node cannot disagree).

**Stage 3. The step view (GUI).**
- The `step` part of the `data_view` handler, which no frontend code calls today,
  returns the stage 2 answer. It is judged with the same inputs as the canvas
  (`attach_step_verdicts`): the node's own call sites, scope and saved selection.
  Those lines become one shared helper.
- `StepPanel` goes under the canvas in `App.tsx`. `ResizeHandle` only does widths
  today; it learns heights.
- The location table is lifted out of `DataViewPopup` into its own component, used
  by both. The Run Report's sections move into the LAST RUN box.
- `stepsInOrder` learns to follow glue, merge and submodule nodes. The Steps tab
  and the arrows both use it.
- `run_report` stops calling `run_verdict`, now that NOW shows the current state. The
  report keeps the run's own verdict, counts, changes and findings. (Doing this in
  stage 2 would leave the old popup without its reasons in between.)
- First paint uses the verdict already on the node and the stored run; the table
  fills in after. A reply for a step you have already left is dropped (`LatestOnly`).

**Stage 4. The run summary (GUI).**
- A new `runs` part on the `run_report` handler returns the stored counts for
  several run ids in one query. (Today the page asks for a full report per step.)
- `run_done.reports` keeps steps that left no stored run, with the reason, so a
  step that never started is listed instead of silently missing.

**Stage 5. The coverage bar (GUI).** `FunctionNode` draws `verdict.state_counts`.
The numbers arrive with the canvas, so it costs no query.

**Stage 6. Remove what it replaces.** See section 6.

## 5. Risks

1. **Two owners?** Counts and wording for a run stay in `run_summary`; for the present
   in `status`. The GUI counts nothing. Step order has one owner after stage 3.
   The two meanings of "present" (finding 5) stay in scidb, so the step view says
   "up to date" and shows no `x/y` footer under its table.
2. **History leaking into the present?** This plan removes one leak (finding 2). One
   overlap is legitimate: a ✕ in NOW means the newest attempt there failed and
   nothing has been saved since. Its detail names that run.
3. **Simplest version?** Your idea, unchanged, plus two boxes and click-to-producer.
   I left out settings, because the sidebar already shows them.
4. **Database or Python?** New reads are single queries. No new cache.
5. **Speed.** One step's status took about 1 s on average in your log and up to 7.6 s,
   and input columns add to that. The top of the panel appears at once, but **the table
   may take a few seconds per step**. Stage 3 logs each phase, so we can speed up
   what is actually slow.
6. **New kinds of bug.** (a) A tab's scope hiding data you wanted to see: the header
   always names the scope and offers "Show everything". (b) A submodule used on two
   tabs: the scope is the tab you are on, as for runs.
7. **What the old report's reasons caught.** Cancelled and stopped: still in the run's own
   verdict. Failed: LAST RUN, by reason. Missing, missing input, not run, code changed and
   inputs changed: all describe the present, so they appear in NOW.
8. **Layer.** Every state, count and sentence comes from scidb. The GUI does layout and navigation.

## 6. What gets removed

| Removed | Where its job goes |
|---|---|
| `RunReportPopup.tsx` (its sections move) | LAST RUN box |
| `tabsToOpen`, the popup's tab strip | run summary |
| Reasons in the report's banner; `run_verdict` inside `run_report` | NOW box. `scidb run-report` no longer prints them; `Inspector.run_verdict` and its command stay |
| `FailuresPanel` as its own window | LAST RUN box. Its traceback view moves there; the red badge and VS Code's "Show failures" open the step view |

Kept: `openRunReport` and the VS Code message names, re-pointed at the step view.
Tracebacks are only held in memory today, so after a restart a failure shows its
reason and locations but no traceback, as now.

One situation to preserve: a step where **nothing ran** opens the window by itself
today, whatever the setting. It must still do so.

## 7. Logging

Counts and variable names only; no subject ids in the new lines.

- `[data_view] <var>: within task = 6MWT: N of M planned location(s) shown`
- `[step_view] <fn> node=<id>: <status line>; N input column(s), N output column(s)`,
  plus a `[timing] step_view` line naming each phase
- `[run_report] part=runs: N run(s), N step(s) without a stored run`
- Browser console: `[StepView] open <node> from=<arrow|input|badge|run>`, and replies dropped as late

## 8. Tests (targeted)

| Stage | File | What it pins |
|---|---|---|
| 1 | `scidb/tests/test_key_scope.py` | a column within `task = 6MWT` has no cell at another task: step output, raw variable, data another function saved |
| 1 | `scistack-gui/tests/test_key_scope_api.py` | the view uses the asking tab; "show everything" lifts it |
| 2 | `scidb/tests/test_run_report.py` | failed locations come per reason |
| 3 | `scidb/tests/test_run_report.py` | editing the function after a run does not change that run's report |
| 2 | `scidb/tests/test_pipeline_status.py` | `state_counts` add up to the planned locations |
| 3 | `scistack-gui/tests/test_step_status_service.py`, `test_two_instances.py` | the step part and the canvas node give the same verdict, also with two nodes of one function |
| 3 | `frontend/src/sidePanel/pipelineTreeCore.test.ts` | order through glue, merge and submodule nodes |
| 4 | `scistack-gui/tests/test_run_report_service.py` | several runs in one call; a step that never started is listed |
| 4 | `runReportTypes.test.ts` | "nothing ran" still opens the panel |
| 6 | `scistack-gui/tests/e2e/test_gui_smoke.py` | double-clicking a run card opens the step view (replaces the popup test) |

**CI tripwires:** `tools/guard_tests.py`; `test_bundle_freshness.py` (rebuild the
bundles); `test_scidb_boundary.py`; `test_get_pipeline_statement_budget.py`;
`test_handler_shares_reads.py`; the browser journeys.

**Docs:** update `pipeline-status.md`, `run-report.md`, `tab-scope.md`, `left-panel.md`.

## 9. Not in this plan

- Following one location across the canvas.
- **The slow canvas status check.** In your log, 19 steps took between 12 and 59 s per
  canvas build. It deserves its own plan; it affects everything, not only this view.
- Storing tracebacks in the database.
- Port shapes, colours or labels.

## 10. Decisions

**D1. Where does the panel go?**
a) **Below the canvas (recommended):** the table is wide and the right side already holds the sidebar.
b) Beside the canvas.

**D2. When does it open after a run?**
a) **After every run, with a tick to turn that off (recommended).** You turned this off
for the popup, but a docked panel does not cover the canvas.
b) Only when something failed or nothing ran.

**D3. Does the full ▦ Data popup also follow the tab?**
a) **Yes, with "Show everything" one click away (recommended):** one rule for both views.
b) Only when opened on one variable or step. The full popup keeps showing all tasks,
and keeps the false alarms.

**D4. Does the separate Failures window go away?**
a) **Yes (recommended):** why something failed then has one home.
b) Keep it and link to it. Less work, but two places.

## 11. Ideas considered

| # | Angle | Idea | Verdict | Reason |
|---|---|---|---|---|
| 1 | Architecture | Group a multi-step run in scidb | Kept, changed | By the run ids `run_done` already sends, not `group_id`: I did not confirm that MATLAB steps share one |
| 2 | Architecture | Coverage bar from the node's verdict | Kept | `present` / `counted` are already there; split by state needs `state_counts` |
| 3 | Architecture | Public "which step made this" lookup in scidb | Dropped | Clicking an input navigates the canvas, so the drawn lines are the right source |
| 4 | Reuse | Retire `failed = skipped - no_data` | Dropped | It is the run's own count, stored once, not a competing answer |
| 5 | Reuse | One owner for step order | Kept, changed | The canvas graph owns it (`stepsInOrder`), because the arrows walk nodes; a scidb order knows only recorded variables |
| 6 | Reuse | Producer from the backend | Dropped | Same as 3 |
| 7 | Vision | Show only planned locations; name the scope | Kept | Stage 1 |
| 8 | Vision | Separate "last run" and "now", each dated | Kept | The core of the design; finding 2 confirms the mix-up is real |
| 9 | Vision | Make "outdated" visible | Kept | Bar segment and the NOW line |
| 10 | Performance | Cache verdicts with a generation counter | Dropped | A new way to show stale data. The node's verdict gives the first paint without one |
| 11 | Performance | Verdict first, rows after | Kept | Stage 3 |
| 12 | Performance | One database pass for "superseded" over the canvas | Left for its own plan | Real cost, but it is the canvas's problem, see section 9 |
| 13 | Logging | `[step_view]` line per open | Kept | Section 7 |
| 14 | Logging | Pin the false-alarm fix in scidb and the GUI | Kept, moved | Into the key-scope test files, which own the rule |
| 15 | Logging | List tests tied to the popup first | Kept | Sections 6 and 8 |
| 16 | Simplicity | Reuse the report's body; postpone click-to-producer and the bar | Kept in part | Reuse yes. Both postponed parts are small and you asked for them |
| 17 | Simplicity | Re-point `openRunReport`, keep message names | Kept | Section 6 |
| 18 | Simplicity | Fold in the Failures window | Kept as D4 | Your call |
| 19 | Security | Limit which files a traceback link may open | Dropped | Not new: the step view reuses the Failures window's existing link, and the frames come from your own code |
| 20 | Security | No subject ids in the new INFO log lines | Kept | The new lines carry counts only. Existing lines that name locations stay: you debug from them |
