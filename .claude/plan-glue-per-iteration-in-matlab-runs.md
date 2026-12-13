# Plan: glue runs per iteration in MATLAB runs too (2026-12-12)

Follows `.claude/plan-glue-per-iteration-default-26-12-10.md`, which flipped the
default for Python runs only.

## Goal

One rule everywhere: a glue node receives the same slice its consuming function
receives, once per iteration. Whole-table stays a library-only opt-in
(`whole_table=True`). MATLAB glue in a Python run stays refused (user decision,
2026-12-12).

## Why (the case that found it)

`afl.duckdb`, 2026-12-11 16:25: `glue_convert_gait_events_seconds_to_samples`
(Python) feeds the MATLAB step `splitTrialsByGaitCycle_…`. It was called once
with the whole `LoadedGAITRite` table (`_invocation.glue_whole_table = True`),
its body read `df["seconds"].iloc[0]`, and only PLT003 trial 1 was converted.
Trials 2–11 were segmented with seconds used as sample indices: one sample per
cycle, saved without any error.

## What a MATLAB run does today (verified in code)

| Glue | Head | Where it runs | Mode |
|---|---|---|---|
| Python | variable | Python prepare, `glue.fuse_glue` | whole table, forced: `+scidb/for_each.m:1779` sends `whole_table = matlab_run_glue_whole_table()` |
| MATLAB | variable | `+scidb/for_each.m:apply_matlab_glue`, between prepare and the loop | whole table, always ("ignores the mode", `glue.check_per_iteration_glue_reachable` docstring) |
| either | PathInput | in the loop, `_input_transforms` | per distinct path (unchanged by this plan) |
| either | constant | before / in prepare | once (unchanged) |

So in a MATLAB run **no variable-fed glue is per iteration, in either
language**. A MATLAB glue's identity already says per-iteration (its
`chain_hash` has no `:whole`, its set signature is `PER_ITERATION_SIGNATURE`)
while its body runs on the whole table: the stored mode and the real mode
disagree today.

The per-iteration site already exists in the MATLAB loop:
`+scifor/for_each.m:851` applies `opts.input_transforms.(name)` to the value
`prepare_value` returns, inside the per-combo try/catch. PathInput glue uses it
in both languages (`build_path_glue_transforms`, `bridge.apply_path_glue`).

## Design

Use that one site for variable-fed glue in both languages.

- **Python prepare** (`glue.fuse_glue`) already splits each chain into
  `bulk_chain` and `per_combo_chain` and computes identity for both. With
  `whole_table` no longer forced, the chain lands in `state.per_combo_glue`.
  Prepare reports it: `prep['iteration_glue'] = {param: 'python' | 'matlab'}`.
- **MATLAB glue**: `+scidb/for_each.m` installs
  `transforms.(param) = @(v) apply chain with apply_one_glue`. `apply_matlab_glue`
  (pre-loop) keeps only chains marked whole-table.
- **Python glue**: new bridge entry `scimatlab.bridge.apply_iteration_glue(handle,
  param, value)`, the twin of `apply_path_glue`. It calls
  `glue.apply_glue_chain(value, state.per_combo_glue[param], …)`, the same call
  the Python loop makes at `foreach.py:1088`. The MATLAB transform is
  `from_python(apply_iteration_glue(handle, param, to_python(v)))`.
- **One owner per concept**
  - "which chain runs per iteration": `glue.per_combo_chain` (unchanged).
  - "applying a chain to one value, with the row and schema-key contract":
    `glue.apply_glue_chain` (Python bodies), `apply_one_glue` (MATLAB bodies).
  - "what one iteration's value is": `+scifor/for_each.m:prepare_value`
    (MATLAB loop), the Step-16 wrapper (Python loop). Glue never re-slices.
- **Deleted**: `glue.matlab_run_glue_whole_table`, and
  `check_per_iteration_glue_reachable` once every input shape has a site (see
  Stage 1). `as_in_matlab_run` (the GUI's "Test glue") stops rewriting the mode.

## Decisions to confirm

| # | Question | Proposed |
|---|---|---|
| M1 | Whole-table opt-in from MATLAB | Python-glue struct may carry `whole_table = true` (already on the wire). A MATLAB function-handle glue has no way to say it: always per iteration. No new syntax. |
| M2 | Existing results | No migration (as on 2026-12-10). A Python glue in a MATLAB run changes `chain_hash` (`:whole` dropped), so its consumers read as needing a re-run once. MATLAB glue identity does not change, but its output can (it now gets one slice). |
| M3 | Glue bodies written for the whole table | They break or change. The 2026-12-08 GUI-saved bodies of this project are per-slice already; the gait-events glue goes back to `dict in, dict out`. |
| M4 | Value shape handed to Python glue | `to_python` of the MATLAB value. Stage 3 has a test that this equals what a Python run hands the same glue for the same record; where it cannot (MATLAB column vector vs 1-D array), the difference is documented, not papered over. |

## Stages

### Stage 0: say where each glue runs (logging first, NOTE 2)
- One INFO line per run and per glued param, both runtimes, same wording:
  `[glue] '<param>': <name> (<language>) runs <per iteration | once on the whole
  table (N rows) | once per path | once (constant)>`.
- WARN when a whole-table glue returns a table in which exactly one row of the
  piped column changed and N > 1 (the `.iloc[0]` signature). Cheap: compare
  object identity / equality per row of the changed columns only.
- Tests: `scidb/tests/test_glue.py` (log capture).

### Stage 1: the loop site covers every input shape (scifor MATLAB)
- Today the transform is skipped for `iterate`-shaped inputs
  (`+scifor/for_each.m:844`, `prepare_data`) and Merge inputs are refused
  per combo. Read `prepare_data` / `distribute` paths and decide per shape:
  apply the transform to each iterated value, or keep a refusal naming the
  shape. No shape may drop a glue silently.
- Rename the option's comment from "PathInput-fed glue" to "per-iteration
  input transforms". No behaviour change for PathInput glue.
- Tests: MATLAB unit tests under `scimatlab/tests/matlab/` for a transform on
  each shape.

### Stage 2: MATLAB glue per iteration
- `build_glue_chains` / prepare: report `iteration_glue`.
- `+scidb/for_each.m`: build the transform from `glue_handles` for variable
  heads; drop them from `apply_matlab_glue`.
- Stored mode now matches the real one; no identity change.
- Tests: MATLAB integration test, 3 trials, a glue that multiplies its input:
  each trial's own value is converted; a glue that errors on trial 2 fails
  trial 2 only.

### Stage 3: Python glue per iteration in a MATLAB run
- `+scidb/for_each.m:1779`: stop sending `whole_table` unless the struct says
  so (M1).
- `scimatlab/bridge/entry.py`: `apply_iteration_glue`; prepare keeps
  `state.per_combo_glue` and no longer calls the reachability gate for shapes
  Stage 1 covered.
- Delete `matlab_run_glue_whole_table`; update `as_in_matlab_run` and the GUI
  "Test glue" caller (`scistack_gui`), which then hands the glue one slice.
- Regression test named for this bug (`scimatlab/tests/test_bridge_glue.py` +
  a MATLAB integration test): a per-slice Python glue (dict in, dict out, extra
  input `fs`) on a 3-trial variable with a column selection, MATLAB consumer:
  all 3 trials converted; `_invocation.glue_whole_table` is not True.
- M4 test: same glue, same record, Python run vs MATLAB run: the glue sees
  equal values.

### Stage 4: docs
- `docs/claude/free-code-glue-nodes.md`: amend the 2026-12-10 note, the
  "Which language runs where" table and §1; `node-rekey-and-per-node-glue.md`
  log table gains the Stage 0 line.
- `docs/gui-manual-testing-todo.md`: re-run the afl pipeline's split step and
  check trials 2–11 have about 1600 samples per cycle.

## Risks

- **Per-iteration bridge cost.** One MATLAB→Python→MATLAB round trip per combo
  per glued input. Small values (gait events) are cheap; a large array per
  combo is not. Stage 0's line logs total glue time so it is visible.
- **Conversion fidelity** (M4).
- **Hot spots**: `scidb/run/foreach.py` is not edited (its site already exists);
  `+scidb/for_each.m` and `+scifor/for_each.m` are. Read
  `docs/claude/grugbrain-principles.md` before Stage 1.

## Verification

- Python: `.venv-linux/bin/python -m pytest scidb/tests/test_glue.py
  scidb/tests/test_glue_identity.py scimatlab/tests/test_bridge_glue.py`.
- MATLAB: the user runs `run_tests()`; results in `test-failures.txt` /
  `test-console.log`.

## Adversarial review (2026-12-12, before Stage 0)

Read against the code; one vector tested empirically. Changes to the plan are
marked **→**.

| # | Vector | Finding | Change |
|---|---|---|---|
| R1 | Glue applied twice, or not at all | Today two places decide where a chain runs: Python's `fuse_glue` split, and `apply_matlab_glue`, which runs every MATLAB handle whatever the mode. If both stay deciders, a chain can run pre-loop AND in the loop (seconds × fs × fs) or in neither. | **→** Prepare is the only decider. It reports, per param, `bulk` or `iteration`; MATLAB installs exactly what it is told. Test: body call count equals the number of combos, for both languages. |
| R2 | The consumer gets a different shape than without glue | A Python glue's result returns through `from_python`, not through the table conversion the un-glued value takes. Row vs column vectors, struct vs cell, double vs int can differ. `splitTrialsByGaitCycle_…` does `sort([LHS; RHS])`: a row vector there is a silent wrong answer or a size error. | **→** New invariant test, both languages: an identity glue leaves the consumer's value `isequal` to the un-glued one, for a scalar, a vector, a struct with vector fields, and a table. M4 is widened to this. |
| R3 | Glue silently dropped on some input shapes | The transform is skipped for `iterate`-shaped inputs (`for_columns`). | Already Stage 1. **→** Stage 1 must land before Stage 3 removes the reachability gate; until a shape has a site the gate keeps refusing it by name. |
| R4 | Inputs delivered whole to every combo (`d.per_combo == false`, e.g. Fixed or an aggregated table) | The transform runs once per combo on the same full table: correct ("what the consumer receives") but N conversions of one table for Python glue. | **→** Stage 0's line logs calls and total seconds per param so it is visible. No cache (say no until measured). |
| R5 | A broken glue now fails every combo instead of stopping the run once | Matches the Python loop (`test_row_changing_per_iteration_glue_fails_every_iteration`), and can leave a partly saved step. | Accepted, documented. `on_error` already governs it. |
| R6 | Stage 0's "only one row changed" WARN | Unreliable: the gait-events glue mutates row 0's dict IN PLACE, so before and after are the same object and compare equal. A real check needs a deep copy or a hash of every cell, per run. | **→** WARN dropped. Stage 0 is the INFO line only; after Stage 3 whole-table is a library opt-in. |
| R7 | In-place mutation compounding across iterations (a coarser variable broadcast to several combos, glue multiplies in place) | Tested in a Python run (subject-level dict, 3 sessions, a glue that multiplies in place): 15.0 in all three, no compounding. The MATLAB→Python path converts a fresh value per call. | None. **→** Keep it as a regression test in Stage 3 for the bridge path. |
| R8 | Stale but green (M2) | A MATLAB glue keeps its identity while its input changes from the whole table to one slice, so old results stay "current". | Accepted (no migration). This project's glue is all Python, whose identity does change. Documented in Stage 4. |
| R9 | Stage 2/3 half-landed | If MATLAB stops sending `whole_table` before the bridge has `apply_iteration_glue`, the gate refuses every Python-glued MATLAB run. | **→** The `for_each.m` change, the bridge entry and the gate change are one commit. |
| R10 | Two transforms for one param | `_input_transforms` holds one handle per param. A PathInput head and a variable head cannot be the same param, so no collision today. | **→** Error if a param would get two. |
| R11 | GUI "Test glue" for a MATLAB consumer | It will hand the glue a Python-run slice, not `to_python` of the MATLAB value. Where R2's test documents a difference, the test glue can pass and the run differ. | **→** Stage 4 documents it next to M4. |
| R12 | Prediction vs run | Today the GUI predicts a per-iteration chain hash for this glue while the MATLAB run stores the `:whole` one (log: `glue prediction … whole_table=False` beside `True`). After Stage 3 they agree. | None: a reason to do it. |

Checked and clear: no `parfor` in `+scifor/for_each.m`; the prepare handle
outlives the loop (freed at save); extra inputs (`fs`) already live on the
`GlueSpec` in the prepare state; `prepare_data` raises `scifor:NoData` before
the transform, so a no-data combo never reaches a glue.

Stage 0 as amended: the INFO line only (site, language, mode, rows; calls and
seconds where the site is the loop).

**Stage 0 status (2026-12-12): done, MATLAB line not run here.**
- `glue.site_line` (the one owner of the wording) with `SITE_PER_ITERATION` /
  `SITE_WHOLE_TABLE`. `fuse_glue` logs one INFO line per Python node, replacing
  the count line ("N node(s) per iteration, M on the whole table"), which for a
  MATLAB chain said "per iteration" while the body ran on the whole table.
- `+scidb/for_each.m:apply_matlab_glue` logs the same line for a MATLAB node
  (`glue_input_rows` gives the table height). Needs `run_tests()` on the Mac.
- `glue.PerIterationGlue` / `per_iteration_glue`: the Python loop's
  per-iteration site now goes through it and logs `ran per iteration: N
  call(s), Xs in total` after the run summary. Stage 3's bridge entry calls
  the same object.
- Only the two variable-head sites are worded here; PathInput and constant
  glue keep their existing lines.
- Test: `scidb/tests/test_glue.py::TestFusionThroughForEach::test_the_log_says_where_each_glue_runs`.
- Suites: scidb glue 103 passed, scimatlab bridge glue 20 passed, GUI glue 30
  passed (run per package: one invocation across packages collides on
  `conftest`).

**Stage 1 status (2026-12-12): done, MATLAB not run here.**
- Shapes, read in `+scifor/for_each.m`: every non-iterate input (data, Merge,
  path, pathinput_loader, a table delivered whole to every combo) already
  passes through `prepare_value` and then the transform. Only `iterate`
  (for_columns) inputs skipped it.
- `run_column_iteration` takes `transforms`; new `call_group` applies an
  iterate input's transform to each column group's value, inside the group's
  try, then calls fn. This is where the Python loop applies it (its glue is in
  the fn wrapper, called once per group).
- Tests: `scimatlab/tests/matlab/scifor/TestSciforInputTransforms.m` (data,
  as_table, for_columns, a failing transform, an untransformed neighbour);
  Python parity `test_per_iteration_glue_on_a_for_columns_input_runs_per_group`.

**Stage 2 status (2026-12-12): done, MATLAB not run here.**
- R1: `glue.fuse_glue` is the only decider. `for_each_prepare` returns
  `iteration_glue: {param: language}` (from `GlueFusion.per_combo`) in place
  of `glue_chains`; `+scidb/for_each.m:build_glue_transforms` installs exactly
  those as `_input_transforms` (`iteration_glue_matlab`), and errors if a
  param would get two transforms (R10). `apply_matlab_glue` (pre-loop,
  whole table) is gone.
- `GlueSpec(language="matlab", whole_table=True)` is refused: no site runs a
  MATLAB body on the whole table, so the stored mode is the mode that ran.
- A MATLAB chain's column selection is no longer applied in prepare: the
  loop applies it per combo, then the glue.
- `site_line` is logged by `fuse_glue` for both languages (the MATLAB call
  added in Stage 0 is removed); `glue.iteration_summary_line` owns the
  after-run line, logged by `PerIterationGlue` and by
  `log_iteration_glue_stats` in MATLAB.
- Tests: `TestGlueIteration.m` (every iteration converted, a failing glue
  fails one iteration, identity glue leaves the value unchanged (R2), rerun
  skips / a new subject runs one call), `TestGlueColumnSelection.m`
  rewritten; Python `test_matlab_glue_cannot_be_whole_table`,
  `TestColumnSelectionWithMatlabGlue`. Suites: scidb glue 125, scimatlab 453.

**Stage 3 status (2026-12-12): done, MATLAB not run here.**
- `+scidb/for_each.m` no longer forces `whole_table` on Python glue; it is
  sent only when the glue struct states it (M1).
- `scimatlab.bridge.apply_iteration_glue(handle, param, value)`: the run's
  `glue.PerIterationGlue` (on `ForEachState.iteration_glue_runners`), called
  by the MATLAB transform `from_python(apply_iteration_glue(..., to_python(v)))`.
  An unknown param raises instead of passing the value through.
- Removed: `check_per_iteration_glue_reachable`,
  `GluePerIterationUnreachableError`, `matlab_run_glue_whole_table`,
  `as_in_matlab_run`. GUI "Test glue" no longer rewrites the mode for a
  MATLAB consumer (R11: it hands the glue the Python-run value, whose
  container type can differ from `to_python` of MATLAB's value).
- Tests: bridge `TestPerIterationPythonGlueInAMatlabRun` (table left alone,
  every iteration converted + summary line, dict value, whole_table opt-in,
  unknown param errors); `TestGlueIteration.m` Python-glue cases (gait-events
  regression, identity shape R2/M4, in-place mutation R7, failing glue);
  GUI `test_matlab_consumer_glue_runs_per_location`.
  Suites: scidb glue 173, scimatlab 457, GUI glue 128.

**Stage 4 status (2026-12-12): done.** `docs/claude/free-code-glue-nodes.md`
(2026-12-12 amendment, "Per-iteration glue in a MATLAB run", language table,
§4c, Test glue caveat R11, log line 13) and `docs/gui-manual-testing-todo.md`.
Open: nothing in this plan was run in MATLAB; `run_tests()` is the first item
on the manual list.
