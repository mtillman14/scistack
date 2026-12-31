# Run report

*Written 2026-11-15. Plan: `.claude/plan-run-report-popup.md` (GitHub issue #17).
Owner: `scidb/provenance/run_report.py`. Tests: `scidb/tests/test_run_report.py`,
`scidb/tests/test_run_summary.py`.*

## The question

After a function ran, what did the run do? Each input and output at every
schema-key combination (size, shape, value, status), the settings used, the
exclusions in force, NaNs and other missing data. The point is verifying a run
that "succeeded", so the report is read **from the database afterwards** (user
decision): it describes what the run left behind.

Failures also reach the node badge, Problems and RemedyDialog
(`error-surfacing.md`). The report lists failed and no-data locations by
reason (`not_produced`).

## Derived vs stored

| What | Where it comes from |
|---|---|
| The run's calls, their input and output records, identity-bearing options (`distribute`, `as_table`, `for_columns`, `across_variants`, level), function hash and stored source, constants, PathInput specs, selectors | the graph: `_run` → `_run_invocation` → `_invocation` / `_invocation_input` / `_invocation_output` |
| Counts, timing, cancelled / stopped, `locations=`, `on_error`, `skip_computed`, `save`, failure reasons, output skips | **`_run_summary`** (new), written by the run |
| Failed and no-data locations of this run | `_run_outcome.run_id` (new column) |
| Exclusions in force | the append-only override history, as of the run's start |
| Marks, locations still missing | `scidb.provenance.expectation` |
| Shapes, sizes, NaN / blank / empty / constant cells | read from the run's records when asked: `scidb.inspect.cells.record_cells` + `describe_value` (cell kinds are `scicanonicalhash._cells`') |

No shape or size is stored.

## `_run_summary` (owner `scidb/provenance/run_summary.py`)

One row per `for_each` execution, **including a run that saved nothing** (which
writes no `_run` row). `run_id` is the `_run` row's when there is one, so the
two join. `group_id` is the journal run (`run=<id>` in the debug log; EachOf
alternatives share it). History bundle; emptied by Clear data.

`RunRecorder`:

* **Python:** `scidb.run.foreach._run_concrete` creates it before prepare,
  chains `recorder.wrap(...)` into the caller's `progress_fn` (it reads
  scifor's `combo_skip` and `summary` events), the save calls
  `recorder.saved(run_id, n)` (`foreach_save._save_results`, via
  `state.run_recorder`), and a `finally` after the save calls `finish`, so a
  stopped, cancelled or failed run is recorded too. A dry run records nothing.
  It replaced the `OutcomeCollector` that `_for_each_execute` used to hold.
* **MATLAB:** `scimatlab.bridge.for_each_prepare` creates it and notes
  `scifor.matlab_loop.last_token()`. `matlab_loop.assemble` keeps the finished
  loop's events in the Python loop's shapes; `for_each_save` takes the events
  of the loop planned after that mark (`take_run_events_after`), feeds the
  recorder and finishes it. A cleanup call with no finished loop records no
  summary. `on_error` is not known on this path.
  Lifecycle rows (`_run_event`, `scidb.provenance.run_lifecycle`):
  `for_each_prepare` calls `recorder.start` (so `_run`, `_run_summary` and
  `_run_event` share one id), and the run is always ended: `for_each_save`
  ends it in a `finally` (finished; failed when the save raises or the
  `.m`'s loop catch passes `loop_error`), and `+scidb/for_each.m` holds an
  `onCleanup` calling `for_each_end(handle)`, which ends a run whose handle
  was never consumed (Ctrl-C, or an error between prepare and the save) as
  cancelled; after a save it is a no-op.
* `finish` never raises (a WARN), and then sends one **`run_recorded`**
  progress event with the `run_id`. That is how a caller learns which report
  to open: the GUI run thread (kept off `run_progress`) and a pipeline's step
  report (`entry["run_ids"]`).

`RunSummary.status_line()` and `.verdict` are THE wording of the counts
(`.not_saved`, from `notes["save_skips"]`, counts in both).

## `_run_path_folder` (owner `scidb/provenance/save.py`)

`(run_id, path_input, folder)`: the real folder each PathInput read from, since
the stored spec keeps only the root's name and `machine.toml` can change.
Written with the run, Python and MATLAB alike. No row for data in the project
folder. Display only ("read from Y:/..." on the input's row): no status, hash
or identity reads it. A bundle leaves it empty unless locations are included.

## The report (two calls, by cost)

| `Inspector` | CLI | Cost |
|---|---|---|
| `run_reports(fn, outputs=, limit=)` | `scidb run-report FN --list` | one query |
| `run_report(run_id)` | `scidb run-report FN [--run ID]` | queries only |
| `run_report_data(run_id, status=, limit=)` | `... --locations [--status S] [--csv PATH]` | loads the run's records, one load per variable |

`run_report`: header, settings, input rows (every argument: `kind` =
variable / parameter / constant / path_input, `kind_label`; a variable adds
records, variants and selectors, the others `values`), output cards (record
counts, `data_kind` from `sciduckdb.describe_data_kind`, and `variants`: the
variant cards holding this run's records, each with its V-number `label` from
`variant_cards.card_label` and the `selection` the Data popup filters by),
exclusions, marks, attention items that need no data, `not_produced` (failed
and no-data locations by reason, at most 20 each), `outcomes` ("The Diff", below), the stored findings, and `verdict_legend`.

**Run verdict** (`RunSummary.verdict`: ok / partial / failed / nothing_ran /
stopped / cancelled): its glyph, label and one-line meaning are
`run_summary.VERDICT_GLYPHS` / `_LABELS` / `_MEANINGS` (the one owner;
`verdict_legend()` is the banner's hover legend). The summary's wire form
carries `verdict_glyph` and `verdict_label`. `run_report_data`: per variable its columns (dtypes,
shapes, cell counts); per combination each input's and output's shape, size,
inline scalar value and findings; attention items only the data can raise.

**Attention** (`Attention.text` is the wording; `problem` or `note`):
cancelled, stopped, failed reasons, no data, outputs skipped, draft, computed
but nothing saved, more than one function version, locations still missing
(`expectation()`), suspect cells, NaN the function introduced vs carried from
an input, and, **judged by data kind** (user decision 2026-12-02):

| data kind | odd when |
|---|---|
| scalar | an outlier (run-time finding) |
| vector | never for its length (lengths vary by design) |
| 2D matrix | its column count differs (`shapes`) |
| N-D array | its shape differs (`shapes`) |
| dict | a field is blank at some locations and present at others (`fields`) |
| string | nothing shape-related |

The shape part of the rule is `findings.comparable_shape` (used by the
run-time check and `_variable_profile`'s `fixed_shapes`). A result the save
drops (a dict whose key set differs from the batch's, an empty table, a
scalar where the column stores a vector) is reported (2026-12-02):
`save_batch(skipped={})` hands back `{slot: reason}` (reasons recorded in
`BatchRows.skip_reasons` by `_validate_batch_items`), `foreach_save` passes
each to `RunRecorder.save_skipped`, and the run stores them as
`notes["save_skips"]` ([{variable, reason, count, locations ≤ 20}]).
`RunSummary.not_saved` counts them; any makes the run verdict **partial**
("Partly failed", user decision) and adds "N computed but not saved" to the
status line; the report lists each group as a `not_saved` **problem**. Each
dropped location also gets a `_run_outcome` row, `outcome='not_saved'`,
`output_types=[that variable]` (`outcomes.record_not_saved`, written in
`RunRecorder.finish`), so the Data popup's cell there reads ✕ failed with
"<fn> computed this when run on …, but it was NOT saved: <reason>"
(`status._failures` takes `failed` and `not_saved`). The
batch's reference columns are its FIRST item's, so if the odd one out comes
first, the others are the ones reported (with "unexpected keys").

**Mixed results** (`mixed_saves`, a problem, 2026-12-21): a place this run
saved at also holds results of another function or of an earlier run
(`scidb.provenance.mixed`, `pipeline-status.md`).

**Numbered by row order** (`numbered_by_row`, a problem, 2026-12-21): a file
loader run with `distribute`. The condition and the wording are
`scifor.distribute.row_order_warning`; the run's log (WARN), this report and
the step's notes (the chip's hover text) show it. Splitting saved data is not
flagged: there the row order defines the key.

**"What this run wrote":** an invocation's output slots append across runs, so
per (invocation, type, location) the report takes the record with the newest
`_record_save` at or before the run's `_run.timestamp`. An older run's report
therefore keeps describing its own records. Both timestamps are local-clock
ISO strings from the same process.

## The Diff: one tile per combination (`scidb.provenance.run_outcomes`)

*Rewritten 2026-12-24, `.claude/plan-diff-tiles.md`. Tests: `scidb/tests/test_run_outcomes.py`.*

Every combination a run covers is in exactly one tile, and the tiles add up to
the total. `run_outcomes.TILES` owns the tiles (order, words, glyph, tone,
meaning, parts); the GUI only shows them. The first that fits wins:

| Tile (parts) | When | Read from |
|---|---|---|
| Excluded | an exclusion governs it (everywhere, this output, or an earlier variable), or everything it would combine is excluded | `excluded` rows; `no_data` rows named in `notes["all_excluded"]` |
| Missing data | not excluded, but an input has nothing there; the row names it | `missing_input`, `no_data` rows |
| Run ended early | cancelled, stopped, or crashed before reaching it | `not_reached` rows |
| Error (Setup, Load, User Code, Save, SciStack Error) | tried, nothing saved | `failed` rows by `blame`; every `not_saved` row is a Save Error (`outcomes.ERROR_LABELS`) |
| New schema key combos | an output had no result there | the run's records against `query.earlier_results` |
| Matches existing (skipped; reran, values same; ⚠ reran, values differ) | a result from the same inputs and code was there | `up_to_date` rows; the same comparison |
| Changed inputs, Changed code, Changed inputs and code (values differ / same) | a result was there, from other inputs / code; the row says what changed (`query.input_changes`) | the same comparison |
| Ran without saving (only when used) | a draft, or a step with no output | `not_kept` rows |

* **What a run covers** (`scidb.provenance.run_coverage`): `status.run_locations`,
  the planning / crossed / ragged rule the Now table judges by, narrowed to the
  values and `locations=` of the call, plus the files a loader found. So a
  crossed trial nobody saved is Missing data; make the key ragged if trial
  counts vary. Settled before anything loads, so a run that fails while
  preparing still has it: its combinations are "Run ended early", and
  `RunSummary.failed_early` / `ending()` give the reason.
* **Compared with** what was saved there before the run started: the result of
  the very same call, else of the same inputs, else the newest with the same
  settings (this step's and earlier steps' Parameters, `branch_params_batch`),
  else the newest. Code is this function's own. One SQL query.
* **What it replaced** (2026-12-26). The result compared with is not always the
  one that was in use: a step that read `emgPath_6MWT`, then `emgPath_STS`, then
  `emgPath_6MWT` again is "reran, values same" (as the first load) while the data
  in use changed. `query.in_use_before` finds the newest save of the same variant
  before the run; when another call made it, the row adds "replaced the result in
  use, which had other values (emgFilePath: emgPath_STS → emgPath_6MWT)". The tile
  does not change. Logged as `[run_outcomes] … the result in use before the run
  was not the one compared with`.
* **Before and now** (`provenance/value_changes.py`, 2026-12-26). `earlier_results`
  pairs each new record with the one it is compared with; one query per variable
  finds the columns that differ. The row says `Distance_6MWT → hr_at_end:
  HR Post (bpm) 91 → 130`; an argument whose column did not change is not
  listed. `result` is this step's own value before and now, `changed` the inputs
  to mark in the row. A run comparing more than `COMPARE_MAX` (200) results
  shows `compare: true` instead, and `place_changes` (`run_report` part
  `changes`) compares the one row that is clicked.
* **A `plot_` step** has the same tiles in its own words (`tiles_of`): "Drawn for
  the first time", "Already drawn", "Redrawn: new data". Its stored value is a
  file name, so its parts are about the picture (`run/pictures.py`, below).
* **A step that saves below its level** says how many: "2 New schema key combos →
  29 trials". The word is the key the results are saved per (`_saved_below`).
* **Each value of this step's own Parameter is a run of its own** (EachOf), so a
  second value's first run reads "Changed inputs · cutoff: 20 → 30".
* **The total** (`outcomes.total`): places from `notes["expected"]`, started
  combinations from `RunSummary.total`; a gap is shown ("2 combos unaccounted
  for") and logged as an ERROR. If the run's results were cleared or deleted
  since, it says that instead. "+ 4 repeats": one place ran once per version of
  an input. "N others weren't part of this run" compares with what is expected
  now, outside the total.
* **A save is all or nothing**: when it breaks, `RunRecorder._explain_unsaved`
  makes every computed combination a Save Error.
* **A step that runs once over everything** has no location for a
  `_run_outcome` row; its rows are in `notes["whole_dataset"]`.
* **These rows are history.** `outcomes.latest_outcomes` reads only `failed`,
  `no_data` and `not_saved`; were `excluded` read as status, an exclusion
  lifted since would hide the failure under it.
* **Runs from before 2026-12-24** have no `notes["expected"]`: the total says
  "2 combos ran. This run is from before … Run it again for a full total.", counts no row places are added from the summary, and stored
  blames keep their old sorting. Before 2026-12-23, Missing data and Excluded
  show "?" at 0.
* **Exclusions apply however the combinations were chosen** (`foreach_prepare.
  _existing_combos`): `[]`, values named by the call or a tab's "Within", or
  files on disk.

## Did a redraw change the picture? (`scidb.run.pictures`)

A fingerprint per saved figure, one row per save in `_figure_picture` and in the
file's stamp (`picture`). It is taken the moment the figure is written
(`note_picture`), because stamps are only added once every figure is drawn, and
by then a file several combinations share holds the last one. MATLAB calls the
same function after `exportgraphics`. A PNG is hashed by its image data; an SVG,
PDF or EPS has other bytes on every save, so matplotlib's pixels are hashed
instead; other kinds (a MATLAB PDF, an EPS from another library) read "not
compared", as do figures from before 2026-12-26. A changed picture never makes a
figure out of date.

## Limits

* `run_report_data` has no rows for up-to-date, excluded or not-selected
  combinations: the run did not touch them. `outcomes` has all but the last.
* A run that saved nothing has no inputs or outputs to describe.
* A combination whose inputs have no record is left out before the loop
  (prepare), so it is not in `RunSummary.total`. The Diff's total has it.
* A run whose process was killed has no summary, so no tiles: only its
  "crashed" line.
* Exclusion times are stored as local wall time (an aware datetime bound to a
  TIMESTAMP column); `_override_time_utc` converts them to compare with the
  run's UTC start.
* Input variants are not resolved above 20,000 input records.
* A pooled input with several current variants is not flagged.

## GUI

* `services/run_report_service.py`: calls `Inspector` only. One handler,
  `run_report`, with `part` = `list` / `summary` / `data` / `runs` (the stored
  counts of several run ids in one query, for the run summary) / `changes` (one
  combination, before and now). The picker shows `RunSummary.short_count()`.
* `run_done.reports = [{node_id, function_name, run_ids, reason}]`: every
  step the run covered, in run order (`reports_wire`). A step with no stored
  run (never started, or failed before its first combination) has no `run_ids`
  and a `reason`; steps a cancel or a raise kept from starting come from
  `Pipeline.last_run_not_started`. Python single-node run: from
  `run_recorded`. Pipeline run: the step report's `tag` + `run_ids`. MATLAB
  (terminal watcher and sidecar): `matlab_reports_since(dispatched_at,
  node_id)` reads the MATLAB rows stored since dispatch, because the bridge
  runs in MATLAB's process and nothing tells the GUI their ids.

### The step view (2026-12-23, `.claude/plan-step-view.md`)

A panel below the canvas (`components/StepView/`), one step at a time. It
replaced the run report window and the Failures window. Two boxes:

| Box | Shows | Source |
|---|---|---|
| **The Diff: Latest Run** (`LastRun.tsx`; an older run: "Run of <time>") | what one stored run did: its verdict and why it ended early, the tiles and their total, failures and missing input data by reason (`not_produced`), problems with the run, its inputs, outputs and settings; a picker for older runs | `run_report` parts `list`, `summary`, `data` |
| **How it stands now** (`StepNow.tsx`) | the database at this moment: its inputs and outputs side by side at every location the tab covers; the first column, "This run", is The Diff's | `data_view` part `step` (`scidb.provenance.data_view.step_view`) |

* **The report never says how the step stands today.** Until 2026-12-23 it
  carried `status.run_verdict`, so editing a function made an old run's report
  call its results outdated. One item is still judged now: `mixed_saves`.
* **Now cannot disagree with the node.** The canvas build puts the question it
  asked on the node (`data.judged_as`: outputs, own call sites, inputs, level,
  selection); the step view sends it back and `step_status_service._judge`
  answers both. Which call sites are a node's own is only known to a build.
  A step that is not on the open canvas is judged over every use of the
  function, and the box says so.
* **Now is one sentence** (user, 2026-12-26; its tiles looked like The Diff's):
  `StepVerdict.standing()`, the status line's own counts, an outdated part also
  saying what changed. Each count is a link that keeps only those rows, and
  again shows all. It filters by the output columns only
  (`dataView.judgedColumns`): counted per row over every column, one outdated
  result read from 44 cycles showed "44 outdated".
* **A plot step** (`data_view._figures`): "One figure per: …", the column
  "Figure" with its file, and a warning when figures share a file. The file is
  checked by `provenance/figure_files.py`, the one owner for this view, the
  sidebar and `scidb report`; a missing or overwritten file is told and never
  makes the step red (user decision D4).
* **Order and producers:** the arrows walk `pipelineTreeCore.pathThrough`: the
  clicked step's ancestors, itself and its descendants, in the order of
  `stepsInOrder` (which the Steps tab uses for the whole canvas): a branch is
  finished before the next starts, ties by canvas position. Only a click (on a
  node, a card, the menu) starts a path (`StepViewContext.pathNode`); the
  arrows and an input's heading (`inputSource`) move along it. A step reached
  outside the path starts its own. Both follow variables, glue, merge and
  submodule nodes.
* **Tiles** (`components/Tiles.tsx`: The Diff and the Data popup). Dull
  at 0, filled = on, dashed = off, everything on at first, one button for
  Hide all / Show all. A tile with parts is switched by its parts; its title
  switches them all, and The Diff's "Values differ" ("Picture changed" for
  a plot) shows only those parts. A row shows when one of its outcomes in the run
  AND one of its states today are on (`dataView.filterRows`); nothing on shows no row.
  A row has a state per column, so switching one state off hides only the rows
  that have no other. To see one kind: Hide all, then its tile.
* **Tracebacks are in memory only** (`NodeFailuresContext`), so they show for
  a node's latest run while the page is open; an older run shows its stored
  reasons and locations.
* **Ways in** (`context/StepViewContext.tsx`): right-click → **📋 Step view…**;
  a status chip, or a step in the left panel's Steps tab (`StepTarget.states`: only
  those rows; `useLocationRows` holds the filter); the red badge; VS Code's "Show failures"; a Runs card's double-click
  (`openRunReport.ts`; VS Code relays `side_open_run_report` →
  `open_run_report`); while open, a click on another function node.
* **After a run** it opens by itself: one step on that step, several on the
  **run summary** (`runRows`: a line per stored run, plus the steps that left
  none, with the reason). The tick **Open after every run** turns that off
  (on by default, user decision 2026-12-23; kept in localStorage). A step
  where nothing ran opens it either way (`opensByItself`).

A submodule's bar, the line under it and its own Step view: `docs/claude/submodule-step-view.md`.

## Zero combinations: why nothing ran

*2026-12-21, `.claude/plan-run-went-wrong.md`. Owner:
`scidb/provenance/narrowing.py`. Tests: `scidb/tests/test_narrowing.py`.*

A run can end normally with zero combinations. `_for_each_prepare` fills one
`Narrowing` as it goes and the run's recorder stores it in
`_run_summary.notes["narrowing"]`, only when a step removed something or the
total is zero:

* **keys**: each iterated key, its values (6 kept) and where they came from:
  `caller`, `scope` (`key_scope`), `database`, `disk`.
* **steps**, with counts before and after: `discovery` (no file matches the
  template), `existing` (no saved data at that combination), `exclusions`,
  `inputs` (no input rows there), `selection` (scifor's `locations=` filter).
* **missing** (zero only): keys none of whose values the database has, and the
  values it does have. One query per key, never on a run that has combinations.

`explain_zero` is THE wording. `RunRecorder.finish` logs it (so the console,
the GUI's run console and MATLAB show it), and `_summary_attention` shows it
as the `zero_combinations` problem. A new step that can remove combinations
must call `narrowing.step`; until it does, the zero is a `[narrowing]` WARN
("No step SciStack records removed the combinations").

The existing-data filter is skipped when no key was passed as `[]`, for
example when the scope supplies the only key. The zero then shows up at the
`inputs` step, which looks up the missing key too.

**MATLAB:** `+scidb/for_each.m` never enters its loop with 0 combinations, so
no summary event arrives. `_end_matlab_run` records the run anyway when prepare
left nothing and nothing was up to date.

## Diagnostics to grep

| Where | Line |
|---|---|
| scidb | `[run_summary] run=<id> group=<id> fn=… total=… computed=… not_saved=N wrote in N ms`, then `[run_summary] run=<id> X: N computed result(s) not saved: <reason>` per group |
| scidb | `[narrowing] fn: Nothing ran: 0 combinations.` + one line per reason (WARN when unexplained); DEBUG `[narrowing] fn: keys: …; steps: …` on every run |
| scidb | `[run_report] run=<id> fn=…: N invocation(s) … graph N ms, cards N ms` and `[run_report] data run=<id> … load N ms` |
| scidb | `[coverage] <fn>: N combination(s) expected at …, N excluded`; `[run_outcomes] run=… new=… error/setup=…; Total: …` (ERROR when some are unaccounted for) |
| scidb | `[changes] …`: values compared; `[picture] N compared: …`; `[picture] <fn>: N fingerprint(s) made in N ms`; `[figure_files] <var>: N figure(s), M file(s), …` |
| scidb | `[cells] record_cells(X): N of M record(s) from K loaded row(s)` |
| scifor (MATLAB) | `[matlab-events] token N: kept K skip event(s) + summary` / `events taken (mark M)` |
| bridge | `[bridge] for_each_save: handle=N: no finished loop, run not recorded` |
| GUI | `[run_thread] run recorded as <id>`; `[run_report] part=… in N ms` (`part=summary` names the verdict); `[run_report] MATLAB run dispatched … stored N run(s)` |
| GUI | `[run_report] N of M step(s) left no stored run: […]`; `[step_view] <fn> node=…: <status line>` |
| scidb | `[step_view] <fn>: …; N input column(s), …` and `[timing] step_view(<fn>)` |
| browser console | `[StepView] open <node> from=<menu, arrow, input, badge, canvas, run, summary, runs tab>`; `[StepView] run_done <id>: N line(s), every-run=…, opening`; `[StepView] reply for … dropped` |
