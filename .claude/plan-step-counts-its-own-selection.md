# Plan: a step counts only the locations it is set to run

*2026-12-21. Status: approved with D1 (a); stages 1 and 2 done.*

## The request

PLT003 and PLT005 need different ways of splitting trials into gait cycles, so
two steps will save to the same variable, each set to run one subject. The data
is then complete, but each step stays red because it counts the other step's
subject as "not run". A step should count only the locations it is set to run,
without hiding data that nobody has computed. Warning about two functions writing
the same place is out of this plan (last section).

## What happens today

The **location selection** is the choice of locations in a step's settings
panel (the project's two split steps say `subject = PLT003`). It is saved with
the step. The Run button, a pipeline run and exported code all use it. The only
reader that ignores it is the one that counts what is missing.

There is no "just this once" selection: what is picked is what is saved and what
every later run uses. So it can be read as "this is what the step is for".

| Step (project data, with today's fixes) | Today | With this plan |
|---|---|---|
| EMG split, set to PLT003 | ✕ 44 of 47 present · 3 not run | ✅ 44 of 44 present · 3 not selected |
| XSENS split, set to PLT003 | ✕ 44 of 47 present · 3 not run | ✅ 44 of 44 present · 3 not selected |
| EMG `timeNormalizeData`, no selection | ✕ 44 of 45 · 1 missing input | the same, until PLT005 is split |
| Data view of `SegmentedEMG` | PLT005 trials 1-3 "not run" | the same, until PLT005 is split |

The "44 of 44" numbers were measured on a copy of the project's database, by
passing the selection to the existing `step_status(locations=...)`.

## How missing data stays visible

1. The step says how many locations its selection leaves out ("3 not
   selected") in a small grey chip, as it does for "excluded". It does not turn
   the step red. A more important chip ("2 not run") takes its place, and the
   count is then in that chip's hover text.
2. The Data view is about the variable, not about one step, so it ignores the
   selection and keeps listing PLT005 until some step saves it.
3. The next step (no selection of its own) stays red with "missing input".

## Design

- **scidb, `provenance/status.py`.** `step_status(locations=...)` already
  narrows the count and is what a run's own verdict uses. One addition: the
  verdict carries `not_selected`, the number of expected locations the selection
  removed. Locations outside the tab's "Within" setting are not counted there:
  they are another tab's business, as now. So the tab's scope is applied first,
  then the selection.
- **GUI backend, `services/step_status_service.py`.** `attach_step_verdicts`
  passes the node's saved `schemaSelection` as `locations=`, beside the
  `schemaLevel` it already passes. The variant rows inside the node use the same
  call, so they agree with it.
- **The chip.** `StepVerdict.chip()` picks one chip: the top reason, else
  warnings, else "excluded". "Not selected" comes last. It must be a chip: a step
  with no chip has no hover text either, so a finished step would say nothing.
- **GUI frontend, `DAG/FunctionNode.tsx`, `DAG/stepVerdict.ts`.** The grey style
  exists ("info"). A click on the chip opens the Data view on the locations with
  no data, instead of on "excluded", the current fallback.

No new setting, screen, table or stored value.

## Settled while building

- A stored run holds the tab's "Within" merged into its selection, so a run
  report does not say "not selected": it could not tell the two apart.
- A location that is excluded and also not selected counts as excluded only.
- A tab also colours steps that sit on other canvases, and copied only their level
  (`graph_service._on_their_own_canvas`). It now copies the selection too, or a
  step would change colour with the tab.
- The settings saved under a function's name apply to one old kind of node only,
  so the node's own settings, as drawn, are what the count reads.

## Stages

1. **scidb:** `not_selected` on the verdict, in `chip()` and `status_line()`.
2. **GUI:** pass the selection; the chip's click; rebuild both bundles.

## Logging

- `[status] <fn>: N of M expected location(s) not selected (selection: subject =
  PLT003)` at INFO, only when N > 0.
- The existing `[status] <fn> call_id=...` line prints the status line, so it shows
  the count too.

## Tests (targeted)

New, scidb, `tests/test_step_selection_status.py`, with uneven data (3 trials
for one subject, 2 for the other):

- Two functions, one variable, one subject each: both green, both say what is
  not selected, the Data view all present, the next step reads both.
- Only the first has run: it is green, the Data view still says "not run" for
  the other subject, and the next step still needs running.
- A selected location that has not run stays red (the wrong green to guard).
- An input re-saved at a selected location: needs running. At a location not
  selected: does not.
- A loader with a selection: a new file for an unselected subject is "not
  selected", not "new".
- A tab's "Within" and a selection together: only the selection's part counts.
- No selection, and an empty one: exactly today's answer.

New, GUI, in `tests/test_steps_to_check.py`: a node's saved selection reaches its
verdict and its variant rows; the same function on another node without a
selection is unaffected; every canvas gives the step the same colour
(`test_every_canvas_draws_the_colours_a_full_check_gives` is the pattern). In
`stepVerdict.test.ts`: the grey tone and what a click opens.

Existing: `test_pipeline_status.py`, `test_run_report.py`,
`test_data_view_dataset_level.py`, `test_data_saved_elsewhere.py`,
`test_pipeline_call_sites.py`, `test_pipeline_without_run_states.py`,
`stepVerdict.test.ts`.

## CI tripwires

`tools/guard_tests.py`; bundle freshness; the browser journeys that read node
colours (this changes them, and so do the fixes in commit 2445213f, for which
they have not run yet).

## Risks

- **Two owners?** No. The selection keeps its one owner (the node's saved
  settings), and `scifor.locations.LocationFilter` stays the one rule for what
  it matches. A reader that disagreed starts agreeing. One thing to settle in
  stage 2: a node with no saved settings of its own is drawn with settings saved
  under its function's name (`graph_builder`, `saved_configs.get(fn)`), but a
  pipeline run does not use those. The count must use what the pipeline run uses.
- **History as live state?** No: the selection read is the node's current one.
  The verdict of a past run keeps using the selection that run had.
- **A forgotten selection.** Someone picks one subject to try a step and forgets.
  Today the step is red; with this plan it is green and says "N not selected".
  This is the real cost, and D1 is about it.
- **The variable's box turns green early.** A variable takes the worst colour of
  the steps that made its data, so `SegmentedEMG` turns green before PLT005 is
  split. The next step stays red.
- **Filters** (the "where" rows in a step's settings) also narrow a run and stay
  uncounted, as today.
- **Simplest version?** Yes: an existing argument, passed from one more place.
  Nothing to move into SQL: the filter runs on a list already in memory.
- **Removed:** nothing. No old rule is replaced, only given an argument.

## Decisions

**D1. Should a step whose selection leaves locations out be green?**
- (a) **Recommended:** green, and it says "3 not selected". A step that did all
  it was set to do is finished, and the Data view and the next step show the gap.
- (b) Green only if another step has saved data at those locations. It catches a
  forgotten selection, but a step's colour then depends on other steps, and it
  stays red for a subject left out on purpose.

## Not in this plan

- A warning when a step runs where another function already saved the same
  variable. In a test, running the old split on PLT005 after the new one
  replaced cycles 1-2 and left the new one's cycle 3, mixing the two. Worth its
  own small plan.
- Counting filters.
- A "Within" setting per step.
