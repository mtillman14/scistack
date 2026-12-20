# Next work — 2026-12-20 (third run): is it my code, my setup, or both?

Focus, from you: "It's particularly unclear what causes errors when running code I wrote. I often don't know if
there's a logic error in the code, if there's a configuration error in SciStack, or both." Items that help answer
that question at the moment a run fails went up; everything else went down or was cut.

Rounds: 2 (8 agents, then 4). Round 2 didn't change the top of the ranking, so there was no round 3. Every claim
below was checked against the code (one with a probe script) before it was kept.

**Read this first.** `scistack-debug.log` (2026-12-18 16:24–16:29) has no run failures in it: 0 ERROR, 0 Traceback,
56 WARN. It predates two changes: the get_pipeline pile-up fix (81365f7a), and the demotion of the
`[graph_builder] … match no node` WARN to DEBUG (`graph_builder.py:4157-4166`, citing this log). So the evidence
below comes from the code, not from a real failed run. A failed run of yours, with its `run=<id>`, would be the best
next evidence for item 1.

## What already exists

SciStack already labels every failure with who can fix it (`docs/claude/error-surfacing.md` §7, one owner:
`scifor.failures.classify_blame`): "Error in your function F", "Problem with your setup or data", "Fixable in your
function F", "No data", "SciStack internal error, not caused by your code". The labels appear in the Failures panel,
the Problems panel, the notification and `scistack.log`. The gaps below are where that system gives a wrong answer,
or gives too little to answer "both".

## Shortlist

### 1. Setup mistakes are labelled "SciStack internal error, not caused by your code"
- **What:** Many of `for_each`'s refusals of a bad configuration are plain `ValueError`/`KeyError`, not
  `ActionableError`. The blame rule therefore calls them internal. That points you away from the real cause, a
  setting you can change.
- **Why now:** It's the one place where the existing labels are actively wrong, and it's exactly your question.
- **Evidence:** probe script (scratchpad `blame_probe.py`): `DistributeError` and `MissingSchemaKeyError`
  (`scifor/src/scifor/distribute.py:27,34`, both plain `ValueError`) → `blame=internal`. Other refusals of the same
  kind in `scifor/src/scifor/foreach.py`: `:1051` "distribute requires a schema", `:1083` "distribute=… is not a
  schema key", `:1193` for_columns inputs not zipped, `:1205` for_columns with distribute, `:2866`/`:2922`
  "Column(s) … not found. Available columns: …". Round 2 sorted 22 raise sites: about 20 are setup refusals, 2 are
  ambiguous, none is clearly internal. The precedent is `ColumnGroupsError(ActionableError, ValueError)`
  (`scifor/src/scifor/column_selection.py:194`).
- **Value:** H. **Effort:** M. Give each clear setup refusal an `(ActionableError, ValueError|KeyError)` class,
  keeping its base (about 78 test files use `pytest.raises(ValueError)`) and `scifor_fatal`. Leave the ambiguous
  sites alone. Add a case per class to `docs/claude/blame-cases.json`.
  - Risks: `failures.py:497` and `:776` and `scidb/model/exceptions.py:173` branch on `isinstance(ActionableError)`.
  - A `KeyError` subclass quotes its message when printed.
  - Native MATLAB refusals need their own identifier convention (`+scifor/failure_from_mexception.m:55`).
  - Rejected shortcut: "anything in the prepare_inputs stage = setup". That stage also runs your `select_rows` hook
    (`foreach.py:1530-1547`), so a bug in your own code would read as setup.
- **Next:** a plan.

### 2. Show what your function received, next to every failure
- **What:** When a call fails, scifor already writes `received: signal=ndarray[float64] 1200x3, events=DataFrame 4x5
  (…)` (types, sizes and column names, never values), but only into the debug log's WARN. Put it on the failure
  record so the Failures panel, the run console and `scistack.log` show it.
- **Why now:** The traceback says where it broke; this says whether your function got what you expected. A wrong
  shape or a missing column means setup; the right inputs and a wrong result mean the logic. That's the "both"
  answer that blame alone can't give (error-surfacing.md §7: "blame says where an error was raised, not its root
  cause").
- **Evidence:** `scifor/src/scifor/foreach.py:161` (`got = … describe_received(received)` goes only into
  `Log.warn`); `:1490` passes `received=`. `ComboFailure` (`scifor/src/scifor/failures.py:316`) has no such field.
  The only test, `scifor/tests/test_logging.py:394-406`, checks the WARN text.
- **Value:** H. **Effort:** S–M. Change list:
  - `ComboFailure` gets `received: str = ""`, plus `to_dict`/`from_dict`.
  - `+scifor/failure_from_mexception.m` gets `'received', ''` in the same change, because
    `scimatlab/tests/test_matlab_failure_record_shape.py:40-45` requires equal key sets.
  - One line each in `_console_block` (`run_failures.py:49`), the journal's failure block and `FailuresPanel.tsx`.
  - Risks: cap its length, since `describe_received` has no total cap. Never fold it into the group's `reason` key.
  - Where each input came from (variable, variant) isn't visible at `foreach.py:1490`. That would come later, from
    scidb.
- **Next:** a plan.

### 3. A documented way to re-run one failing location on its own
- **What:** Add a section "Reproduce one failure" to `docs/guide/reading-your-log.md`. It shows how to take a
  failure's location label (`subject=2204674, trial=3`) and run `try_step(fn, inputs, outputs,
  locations={"include": [[["subject", "2204674"], ["trial", "3"]]]})`, which saves nothing.
- **Why now:** Running the one failing location in plain Python is how you separate your code from SciStack. The
  tool exists, but nothing links a failure to it.
- **Evidence:** `scidb/src/scidb/run/try_step.py:108`, documented only in
  `docs/getting-started/checking-your-pipeline.md:79-91`, without the `locations=` format. Location labels are
  `", ".join(k=v)` (`scifor/src/scifor/foreach.py:152`). `LocationFilter.of` accepts `{"include": [prefix…]}`
  (`scifor/src/scifor/locations.py:140-190`), and values compare as strings. `reading-your-log.md` has no mention of
  reproducing a failure.
- **Value:** H. **Effort:** S (docs only).
  - Caveats to write down: the label must name every schema key, or it matches every lower location. `try_step`
    still runs your code (it just doesn't save).
  - Follow-up, S–M: `try_step` could also return each call's input description (like `GlueProbe`,
    `try_step.py:140`). Today it returns only outputs (`describe_try`, `:56`).
  - Later: a "Try this location" button in the Failures panel. No RPC exists yet; GUI Try goes through `start_run`
    with `try=true`.
- **Next:** a plan (short).

### 4. A glue input wired from an input port is dropped without saying so
- **What:** When a glue node's extra input is wired from something the resolver can't bind (today: a submodule input
  port), the GUI logs a WARN and drops the edge. scidb then refuses the run with `GlueUnboundParameterError`:
  "required parameter ['sampling_rate_hz'] has no input … needs an extra input (a constant or a single-valued
  Parameter)". You see a wire on the canvas, and the error says there isn't one. Make the refusal name the edge and
  why it was dropped.
- **Why now:** It happens in your gait pipeline (36 WARNs in the log). It's a configuration error that reads like a
  contradiction.
- **Evidence:** `scistack-gui/scistack_gui/domain/edge_resolver.py:744-762` (WARN, `continue`);
  `scidb/src/scidb/run/glue.py:392-415` (the refusal text names no edge); log: `[edge_resolver] glue node
  'glue_convert_gait_events_seconds_to_samples': extra input 'sampling_rate_hz' is fed by
  inputPortNode__delsys_sampling_frequency__…, which is not a bindable source`.
- **Value:** H for your pipeline. **Effort:** S for the message: the GUI refuses the run with the reason, since only
  the GUI knows about the edge. Check first that the link dict doesn't feed a glue hash.
- **Repeat:** binding a port as a real source is item 2 of this morning's shortlist (`.claude/next-work-2026-12-20.md`,
  M effort, not yet planned). This item is the S part: tell the user. It's worth doing even if binding comes later,
  because other unbindable sources hit the same path.
- **Next:** a plan, or fold into the port-binding plan.

### 5. A run that fails while a step is starting is blamed on the wrong node
- **What:** When a pipeline run raises, the GUI attributes the failure to the last entry of the run report. A step
  appends its entry only after `opts["db"] = self._db_for(...)`, so a failure there lands on the previous node.
  A failure before the step loop lands on no node, so there's no badge, only the Problems panel.
- **Why now:** A badge on the wrong node sends you to debug the wrong function: a "my code or SciStack?" confusion
  that the GUI creates.
- **Evidence:** `scistack-gui/scistack_gui/services/run_service.py:1780-1786` (`last = report[-1]`);
  `scidb/src/scidb/run/pipeline.py:1410` (`_db_for`) runs before `report.append(entry)` at `:1431`. Errors inside
  `for_each` (including the glue refusal) are attributed correctly, because the entry exists by then.
- **Value:** M. **Effort:** S. Append the entry before anything in the step can raise. Add a test: a step whose
  setup raises gets the badge.
- **Next:** a plan (small); could ride along with item 1.

### 6. Two renderers of the "at file:line in fn" line
- **What:** `run_failures.format_user_frame_dict` (`scistack-gui/scistack_gui/services/run_failures.py:68`) words
  the user frame next to scifor's `format_user_frame` (`scifor/src/scifor/failures.py:889`). Keep one.
- **Value:** L–M (NOTE 4; no drift seen yet). **Effort:** S.
- **Next:** ride along with item 2, which touches the same console block.

## Already planned (not new)
- Nothing in a live plan covers items 1–6. The nearest:
  - The "Copy debug details" GUI action was left undone in `.claude/scientist-facing-log-plan.md` (status line).
    Not repeated here: items 2 and 3 give you the same answer without a copy-paste step.
  - Binding a port as a glue source is a repeat of this morning's shortlist item 2 (no plan yet).

## Ideas considered
| Angle | Idea | Kept/dropped | Reason |
| --- | --- | --- | --- |
| Bugs, Fit | Setup refusals get blame=internal | Kept (#1) | Probe confirmed; round 2 sorted the raise sites. Found while checking the pack, not by an agent; agents sharpened it. |
| Bugs, Fit | Stage-based rule (prepare_inputs ⇒ setup) | Dropped | Round 2: that stage runs your `select_rows` hook, so your bugs would read as setup. |
| Feature, Fit, Tests, Bugs | `received` on the failure record | Kept (#2) | Four angles proposed it; verified at `foreach.py:161` and `:1490`. |
| Fit | Where each input came from (variable, variant, record) | Deferred into #2 | Not available at the call site; needs scidb plumbing. Do the name/type version first. |
| Docs, Perf, Fit | Reproduce one location with try_step (docs) | Kept (#3) | Verified the `locations=` format. |
| Perf | "Re-run this location" GUI button | Merged into #3 as a later step | M effort, no RPC; the docs version gets 80% of it. |
| Fit | "Copy as Python" snippet with exact inputs | Dropped for now | L: needs a loader per input source and a decision about values. #3 covers it. |
| Bugs, Feature, Maint., Perf | Unbindable glue edge is a silent WARN | Kept (#4) | Verified; the message is the S part, binding is a repeat. |
| Maint. | Move pre-run config checks into one scidb owner | Dropped | Only one live case (the glue edge, #4); the graph_builder orphan WARN is already DEBUG and judged not actionable. Revisit if a second case appears. |
| Feature | Count of config WARNs per run beside failures | Dropped | Depends on #4; once #4 refuses with a reason, there's nothing left to count. |
| Tests | Regression test for the edge_resolver WARN | Folded into #4 | It's part of that fix (NOTE 2). |
| Tests | graph_builder orphan WARN | Dropped | Already demoted to DEBUG, with tests (`test_api.py:2038`); the log predates it. |
| Bugs | Run-level failure attributed to `report[-1]` | Kept (#5) | Round 2 confirmed the N-1 and no-node cases in `pipeline.py`. |
| Maint. | One renderer of the user frame | Kept (#6) | Verified both functions. |
| Security | Exception messages can carry data values; `describe_received` doesn't | Dropped | Nothing is exported or shared today; decide when "Copy debug details" is built. |
| Security | Test that pins `describe_received` as value-free | Dropped | L value; #2's tests will cover the field's shape. |
| Docs | Document config WARNs that only reach the debug log | Dropped | #4 makes the one real case a visible refusal instead. |
| Docs | GUI page for the Failures panel; stale row in `user-docs-gaps.md` | Dropped for now | Doesn't answer your question directly; can ride along with #3. |
| Perf | Failure recording cost | Dropped | Only the first failure per reason extracts a traceback; no hot-path cost. |
| Bugs | MATLAB pipeline failures go to "other" (no badge) | Dropped for now | Known and documented gap (error-surfacing.md §2); no evidence you hit it. |

## Evidence pack
- `scistack-debug.log`: 2026-12-18 16:24:55 → 16:29:08, 29,374 lines; 0 ERROR, 0 Traceback, 56 WARN (36 edge_resolver
  unbindable glue extra, 19 graph_builder orphans, 1 aggregate_pipeline_variants). Predates 81365f7a and the orphan
  demotion.
- `docs/claude/error-surfacing.md`, `docs/claude/logging-architecture.md`: the existing blame and failure system.
- `scifor/src/scifor/failures.py` (`classify_blame`, `failure_from_exception`, `describe_received`),
  `scifor/src/scifor/foreach.py` (`:136-185`, `:1484-1492`, raise sites), `scifor/src/scifor/distribute.py`.
- Probe: `/tmp/claude-1000/s/410221304993/scratchpad/blame_probe.py` → both distribute errors are `internal`.
- `scistack-gui/scistack_gui/services/run_failures.py`, `run_service.py:1780-1786`, `domain/edge_resolver.py:744-762`;
  `scidb/src/scidb/run/glue.py:392-415`, `scidb/src/scidb/run/pipeline.py:1404-1431`, `scidb/src/scidb/run/try_step.py`.
- Churn (fix commits, 60 days): GUI bundles, `graph_service.py` (6), `execution_service.py` (6), `PipelineDAG.tsx` (5).
- Plans: `.claude/scientist-facing-log-plan.md` ("Copy debug details" not done), `.claude/plan-error-surfacing-26-10-26.md`.
- Known gaps: two xfails (`test_latest_same_invocation.py:156`, `test_variant_pin_node_state.py:124`), unrelated to
  errors; no relevant TODOs.
- Earlier runs today: `.claude/next-work-2026-12-20.md`, `.claude/next-work-2026-12-20-gui-state.md`.
