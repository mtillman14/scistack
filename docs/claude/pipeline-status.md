# Pipeline status: did that step work? (GitHub #28)

*Written 2026-11-20. Plan: `.claude/plan-pipeline-introspection.md`. Tests:
`scidb/tests/test_pipeline_status.py`, `scistack-gui/tests/test_step_status_service.py`,
`frontend/src/components/DAG/stepVerdict.test.ts`,
`frontend/src/components/DataView/dataView.test.ts`,
`frontend/src/sidePanel/pipelineTreeCore.test.ts`.*

This is the live doc for per-location state and the step verdict. It
supersedes, as GUI entry points, `schema-location-status.md` (the location
picker's four colours), `expected-locations.md`, `data-inventory.md` and the
Coverage popup; those docs stay for the scidb code and CLI they describe.
The canvas colour follows this verdict too: `function-node-colour.md`.

## The questions, and the one surface that answers each

| Question | Surface | Owner |
|---|---|---|
| Did that step / run work? | node reason chip and coverage bar, the step view's "Now", Activity Bar Steps tab | `scidb.provenance.status.step_status` |
| What did one run do, at each combination? | the step view's "The Diff", the run summary (`run-report.md`) | `scidb.provenance.run_report`, `run_outcomes` |
| Why not, and where? | a reason → the Step view filtered to those states | same |
| What data do I have? | the data view (▦ Data), one column per variable; footer `present/expected` (expected = planned locations minus excluded); the rows are the locations the shown columns have cells at, in every view (`data_view._row_locations`, one rule): the full view lists every variable's planned locations at any depth, so "Expand all" shows every key's status as a focused view does, and focused on one variable it lists only that variable's locations (until 2026-12-08 the full view listed only `_schema` rows non-NULL at every key, so session-level data had no row: `.claude/plan-data-view-full-rows.md`). Variables in different planning groups: a variable whose keys have no values in a group plans nothing there (`·`); one planned in a group it is not part of reads ○ / ↓ there, rolled up on the group's row, where **Exclude <var> only…** marks the whole group ⊘ and uncounted (no new rule: the footer and step verdict read the same planned locations); a coarser variable on a finer row (subject-level on a trial row) shows its own cell DIMMED (`dataView.inheritedFrom`, the one owner; the tooltip and pane say where it is saved), since the data view has no iteration and the value is not saved per trial (2026-12-08); a column is listed at the keys its records are SAVED at (`status.saved_keys`: the step's level, or deeper for `distribute`, e.g. run per session, a row per trial); status plans those saved locations by THE rule (`status._at_saved_keys`, under each run location the step saved at), so a trial other data has but the output lacks is ∅ missing; its footer counts those cells (10 saved trials, trial 11 in RawEMG -> 10/11; excluded -> 10/10) and heads its column "status", with a "Data type:" line (`sciduckdb.describe_data_kind`, e.g. "dict of vectors") and a variant picker (`data_view._variant_choice`: the asked variant, else the one current variant, else all pooled; "Run report ▸" opens that variant's newest run) — see [data-view-variant-picker.md](data-view-variant-picker.md) | `scidb.provenance.data_view.data_view` |
| What is the value here / what made it? | data view cell → right pane | `inspect.preview` + `data_view.cell_detail` |
| Does a result look odd? | nothing shows it (user, 2026-12-24); computed and stored | `scidb.provenance.findings` |
| What is left out, why, since when? | ⊘ cells, tree "Exclusions (N)" | `scidb.store.exclusions` |
| Is any of my data from old code? | variable chip "N outdated variants", Clean up outdated… | `inspect.variant_cards.variant_outdated` / `outdated_cleanup` |
| Will my in-progress function work? | 🧪 Try on… (saves nothing) | `scidb.run.try_step` |

## Vocabulary (one owner each)

**Planned locations** of a step's output (`status.planned_locations`): built
from the step's iteration keys by each key's **role** (`scidb.store.key_roles`,
declared explicitly in the Schema Keys dialog): planning groups, crossed
values found in each group, ragged values each variable has under each condition, plus
the not-recorded (`—`) locations that exist. The exact rule is
[planning-keys.md](planning-keys.md) (formerly "between keys"; strata by
`inventory.strata_of`). The keys come from the
step's iteration level (`run.schema_level.resolve_schema_level`: stated >
recorded > inputs). Never from the output's own records. Read live on every
call; nothing is cached (Stage 0 decided: measure first, the `[timing]
step_status(<fn>)` line names each phase).

**Location states** (`status.STATES`, glyphs are shapes):

| | state | rule (first match wins) |
|---|---|---|
| ⊘ | excluded | an exclusion governs it: global, scoped to the output, or inherited from an input |
| ✕ | failed | the newest `_run_outcome` failure here is newer than the record here (or there is no record) |
| ↻ | outdated | a record of this step is here, but its `function_hash` is not the current source (code changed) or an input was re-saved since (`changed_inputs.replaced_inputs_behind`), or a function anywhere upstream was edited since it made the data this was computed from (`status._upstream_code_changed`, 2026-12-12: reads ↑ inputs changed, the detail names the function) |
| ✓ | present | a record of this step is here |
| ↓ | missing input | no record, and an input has no record matching here |
| ∅ | missing | a step that saves below its level (`distribute`) saved at the run location but not at this saved location, which the planned-locations rule expects (other data has it). Never asks for a run; exclude it if expected |
| ＋ | new | no record, inputs present, the step ran before, and the inputs here were saved after its last run |
| ○ | not run | no record, inputs present, otherwise |

**Nothing reads current while what it was made from is outdated.** The
upstream comparison uses the hash stored on each ancestor invocation
(`code_versions_batch`) against `fn_registry`, so the caller must hand in the
upstream functions too: the GUI's `step_status_service._status_registry` adds
`status.recorded_functions(db)`. Glue functions are not compared (their stored
hash is the glue spec's own recipe). The variant cards' "outdated"
still judges a function's own code only. Log: `[status] <var>:
N of M record(s) made from data an edited upstream function produced: …`.

**Nothing reads current while its input has a version it has not used**
(`status._unread_inputs`, 2026-12-21). A new Parameter value upstream makes a
second version that replaces nothing, so `changed_inputs.replaced_inputs_behind` does not see it.
Compared only at the places the step's records read from, with "current" being
what an unnamed load returns. Log: `[status] <fn>: N location(s) have a version
of [...] it has not read`.

**A file loader owes only the files that exist** (`status._unloaded_files`,
2026-12-21). The planned set is every combination of the key values; a planned
place with no file reads ↓ missing input ("no file to load here") and needs no
run.
An old failure at a place with no file and no record is not shown either
(2026-12-21, `status._failures_with_a_file`): a run with a wrong data folder
failed everywhere it tried. It stays while no file at all can be found.

"Code changed" needs the function object (`fn_registry`); with only a name it
cannot be seen and only re-saved inputs read ↻. MATLAB proxies hash through
`function_hash_for`, as `check_node_state` does.

**Step verdict** (`status.verdict_of`): over the planned locations, worst
state per location across outputs. ✅ succeeded (every counted location ✓),
else ✕ not complete with reasons in the fixed order ⏸ cancelled > ⏸ stopped > ✕ failed > ∅
missing > ↓ missing input > ○ not run > ✎ code changed > ↑ inputs changed. Counted =
planned − excluded − new. **＋ new is never part of the word**: it is the
second chip (`＋4 new · run to include`: it says what to do, because a ✅ on a red node otherwise looks contradictory). A step with no level reads "○ not run" with no count,
never "0 of 0". `needs_running` is true for any ✕ ○ ＋ ↻ or a step that never
ran; parity with `check_node_state` is pinned by tests.

**A step's own location selection** (`step_status(locations=)`, 2026-12-21)
narrows what is counted, and the verdict says what it leaves out:
`not_selected`, a grey "◌ 3 not selected" chip when nothing matters more. It
never turns the step red (user decision D1). A location outside the tab's
"Within" is not listed, nor is an excluded one. A stored run's verdict has no
`not_selected`: its `locations` hold the tab's scope merged in. The Data view is
about the variable and ignores the selection. The GUI passes the node's saved
`schemaSelection`, which every run of it uses, on whichever canvas it sits
(`attach_step_verdicts`, `graph_service._on_their_own_canvas`). Tests:
`scidb/tests/test_step_selection_status.py`, `scistack-gui/tests/test_steps_to_check.py`.

**Mixed results** (`StepVerdict.mixed`, `mixed_chip`, 2026-12-21, owner
`scidb.provenance.mixed`): a step that returns several results per call (a trial
split into cycles) replaces only those it returns again, and the rest stay
current. So a place holds results of two functions, or cycles left over from an
earlier run that returned more, and the next step reads all of them. Records are
compared within one `variant_key`, so Parameter values side by side are not a
mix. Its own chip (`⚠ 2 trials mixed`), so a reason never hides it, and never
part of the word: running the step again removes nothing. Also a `mixed_saves`
problem in the run report, a `[mixed]` WARN after the save, and "Delete
leftovers…" in the Step view (the very places the chip counts) and in the Data
view of the variable (`mixed.cleanup_of`: all but each place's newest save). Tests: `scidb/tests/test_mixed_saves.py`.

Resolved 5 of the plan said "a ✅ step flips to ○ N not run (new
locations)"; the verdict rules ("new data never makes a finished step look
broken") were taken as the later decision: it stays ✅ with `＋N new`, and the
node turns red (needs running). The lifecycle test pins this.

### Why a step cannot run (2026-12-27)

The step view's "How it stands now" opens with "✕ This step can't run: ..." when
a Run would be refused: a Parameter with no value, a PathInput not declared, a
removed line, an input Variable with no data within the tab. The words are the
run's own (`execution_service.cannot_run_reason` = `_wiring_blocker`, then the
data part of `run_preflight`), sent as `cannot_run` in the `step` part of
`data_view`. It is not a location state and is not part of the verdict.

A run refused before its first location (`run_service._end_run_early`) sends
`run_done.reports` with no `run_ids` and the reason, so the step view opens on
that step and The Diff says why. Until then only the Runs list had it. Tests:
`test_parameter_current_values.py::TestTheStepViewSaysWhyItCannotRun`,
`tests/e2e/test_cannot_run_journey.py`.

### One instance of a function (2026-12-21)

A canvas node is judged on its OWN runs: same function, inputs, outputs and
Parameter values. `step_status(call_id=...)` takes one call site or several;
an EMPTY collection means "never ran", whatever another node of the function
saved. `None` pools every use (CLI, data view).

- **Who picks them:** `graph_service._own_call_ids` → `graph_builder.own_call_ids`.
  The wiring id gives function, inputs and outputs; it has no Parameter in it,
  so call sites are then kept by the VALUE of the Parameter drawn in. An
  argument with no line drawn does not count against a run.
- **Partly run values:** with k = 20 and 30 on one node, a location only one of
  them reached is ○ not run ("1 of 2 variants"), where that value's own inputs
  have data (`_unfinished_sites`).
- **Failures:** `_run_outcome` rows name only function and output. Each run
  stores its `call_id` and `input_types` in `_run_summary.settings`
  (`RunRecorder.prepared`), and `outcomes.other_site_runs` leaves out the runs
  of other instances. Runs from before that count for every instance.
- **Saved over by a sibling:** `scale(A) -> Out` and `scale(B) -> Out` with equal
  constants are ONE variant (the key holds input locations, not types), so a
  load returns only the newer. Each has still done its work:
  `query.replaced_by_another_site`, with a note on the verdict.
- **Loaders:** files on disk with no record are ＋ new (`_unloaded_files`, over
  `state._discovery_gate`).

Tests: `scidb/tests/test_pipeline_status.py::TestOneInstance`,
`scistack-gui/tests/test_two_instances.py`.

## Data the newest function did not save (2026-12-21)

A step's verdict and a variable's column ask different questions, so they may
differ at one location:

- **"What must this step run?"** (`step_status`, the node's colour and chip)
  looks only at the step's own runs.
- **"Where is there data?"** (`location_status`, the data view's column) also
  counts current records another function made or that were saved by hand,
  because a load returns them.

Example: `f` saved `O` at S1, then `g` saved `O` at S2. `g`'s node says ○ not
run at S1; the data view says ✓ at S1, "saved by f, not checked against g".
Owner: `status._add_data_saved_elsewhere`. An exclusion stays ⊘. A location
where `g` failed stays ✕ and gains the other data. Tests:
`scidb/tests/test_data_saved_elsewhere.py`.

## Scoped exclusions (`variable=`)

`exclude_schema(reason, variable=V, **keys)` / `include_schema(...)` store the
scope in `__scidb_schema_overrides.variable` (NULL = everything). Asked about
V, unscoped rows and V-scoped rows compete under the one most-specific rule
(`most_specific_match`).

**It carries all the way downstream** (user decision, 2026-12-22; until then
one step). `governing_exclusions(combos, keys, db, outputs=, inputs=)` is the
one owner. V is excluded at a location when its governing row excludes it, or
else when anything it was computed from is excluded there. Details that are
easy to get wrong:

- An include scoped to V stops the inheritance at V. An UNSCOPED include does
  not: it only cancels an unscoped exclusion.
- A step passes its declared `inputs`. Everything above them, and a reader
  asking about a variable (`inputs=None`), comes from
  `provenance.query.live_type_graph`: current records only, so an old wiring
  excludes nothing, and before a step has run nothing is known.
- The graph is `direct_input_types`, which resolves glue per record. Never
  `variable_type_edges`: its one `__glue__` node joins every glued source to
  every glued output. `variant_pins` reads the same owner, over all calls.
- Going up through a variable keeps only the keys it is saved at. A bad trial
  behind a subject mean must not exclude the subject's other trials
  normalised by that mean.
- With several outputs, a step skips a location if any output is excluded.

**Averages.** A step running above its input's level leaves the excluded rows
out: `exclusions.excluded_below_level`, asked by the run
(`foreach_prepare._drop_excluded_rows`) and by the prediction of what a run
would read (`query._predict_config_invocations`). They must agree or the node
is red for ever. A `Fixed` input is left alone. Excluding or re-including a
trial re-saves nothing, so `changed_inputs.replaced_inputs_behind` cannot see it:
`provenance/excluded_inputs.changed_by_exclusions` does, and the result reads
↑ inputs changed. The skip gate asks it too
(`foreach._replaced_after_exclusion_change`): exclude, run, include, run finds
the first result again, and skipping would leave the newer, wrong one current.

Plots leave out the same locations (`scistackplotdb.load._drop_excluded_rows`).
`Variable.load()` does not. Tests: `scidb/tests/test_exclusions_downstream.py`,
`scistackplotdb/tests/test_schema_exclusions.py`.

Presets: `mark_missing_expected` (scoped exclusion, reason "marked missing as
expected") and `mark_present_expected` (scoped include). A dataset with a
schema key named `variable` must use `exclude_schema_dict(..., variable=)`.
MATLAB (2026-11-21): `scidb.exclude_schema(R, 'subject', 1, 'variable', V)`
and `include_schema(...)`, read by `+scidb/+internal/exclusion_args.m` (the
one owner of the pair rules; V a name or a BaseVariable instance; in a
dataset with a schema key `variable` the pair is that key). Tests:
`scimatlab/tests/matlab/scidb/TestScopedExclusions.m`. `list_exclusions`
returns None, never NaN, for NULL cells so the MATLAB table shows `missing`.
The presets: `scidb.mark_missing_expected(V, 'subject', 3)` and
`written = scidb.mark_present_expected(V, ...)`, arguments read by
`+scidb/+internal/mark_args.m`, calling `mark_missing_expected_dict` /
`mark_present_expected_dict` (the owners; the keyword forms wrap them).

## Findings (`scidb.provenance.findings`)

Computed once, in the run, while the values are in memory
(`foreach_save._check_findings` → `RunRecorder.add_findings` → written with
the run id in `finish`). Stored only when something is wrong, as
`_run_outcome` rows with `outcome='finding'`, `record_id`, `finding` (kind).
Kinds: empty, all NaN, NaN introduced (input cells read once per input
variable, only for outputs with NaN), shape mismatch (vs the most common
shape of sibling locations, compared only in the part the data kind fixes:
`findings.comparable_shape`, THE rule; a vector's length never, a 2D
matrix's column count, an N-D array's whole shape), outlier (`|x − median| / MAD > OUTLIER_MAD`, at
least `OUTLIER_MIN_N` values). Siblings = this run's outputs + the
variable's current records (one load, skipped above `SIBLING_LOAD_MAX`).
Every `_run_outcome` reader that means "why is this missing" skips finding
rows (`latest_outcomes`, the run report's outcome rows). A record's findings
are those of the newest run that wrote any for it. Direct saves get none and
read "not checked".

## Try (`scidb.run.try_step`)

`for_each(save=False)` inside `run_summary.recording_suppressed()`: no
records, no `_run_summary`, no `_run_outcome`. `describe_try` turns the
result table into per-location value previews and runs `check_saved`
without writing. The GUI starts an ordinary run with `run_options.try =
true` (`run_service._RunOpts.try_run`); `run_done.try_results` carries the
report. Python only; MATLAB nodes say so.

## Deleting

`delete_plan` targets may carry `locations` (a `LocationFilter` mapping) that
restricts that target's seed records; downstream, trash and undo are
unchanged. `outdated_cleanup` lists every outdated card (unknown flags are
never candidates) with its `delete_plan` counts and a warning on the default
or pinned variant; the GUI deletes the ticked ones in one `delete_variant`
call (`cleanup_outdated` handler): one tombstone, one Ctrl Z.

## What changed, and what to run (2026-12-26, `provenance/changed_inputs.py`)

An outdated location's detail names the variable that changed, when, and, when
it is further upstream, the steps to run in order: "CiRaw changed at 13:34, 3
steps before this one. Run ci_mid, then ci_far, then this step." The list
shrinks as each is run. A new Parameter value two or more steps back counts too
(`unread_behind`); until then only the step right after it did.

## Left out by an earlier step (2026-12-26, `provenance/left_out.py`)

A location an earlier step's own selection leaves out is "not selected" here
too, but only where this step's input has no data (user decision D5): data that
is there is still used. Which step selects what is a canvas fact (`makers` in
`store/canvas_facts.py`), stated by the GUI for the status, Python runs and
MATLAB runs. A script's run has no such fact and says missing input. The run's
record and The Diff read the same rule (`notes["left_out_before"]`).

## Counts per state, and "within" (2026-12-23)

`StepVerdict.state_counts` is the number of planned locations in each state
(`coverage_text()` in words). The node's coverage bar draws it
(`stepVerdict.coverageParts`): green up to date, yellow
outdated, red failed, grey not there yet; excluded locations take no room.

A step's "N of M up to date" leaves outdated data out; a data view column's
`present/expected` footer counts it. So the step view's table has no footer.

The data view is limited to the asking tab's key scope (`tab-scope.md`).

## GUI wiring

- `services/step_status_service.attach_step_verdicts` puts `data.verdict`
  (no locations) on every function node, and `attach_outdated_variants` puts
  `data.outdated_variants` on variable nodes, during `build_graph`; the GUI-only reason "✂ input not
  connected" is prepended in the same chip and changes nothing else: the word
  and `needs_running` stay scidb's (2026-12-21). `needs_running` is also the
  node's colour (`function-node-colour.md`). The graph also carries
  `exclusions` for the tree.
- One read handler `data_view` with parts `view` / `step` / `cell` /
  `outdated` / `cleanup_plan` / `roles`; writes: `cleanup_outdated`,
  `set_key_roles`, and `exclude_schema_combo` / `include_schema_combo`
  with an optional `variable`.
- Hidden, not deleted: `SHOW_LEGACY_DATA_ENTRIES` (Inventory, Coverage, View
  Schema Locations) in `DataView/openDataView.ts`; `SHOW_EXPECTED_LOCATIONS`
  (popup, marks, ✕N/🏷N badges, which are no longer fetched) in
  `Expectation/expectationTypes.ts`.
- The data view is its own component (`DataView/DataViewPopup.tsx`), not a
  third mode of `SchemaLocationPicker`; its row/cell rules are `dataView.ts`.
- A cell's glyph is its state; its tooltip (`title`) is NOT:
  `"<Var>: <detail || state>"`, so a cell with a detail (∅ missing:
  "<fn> saved <Var> at … but not at …") never names its state there. Tests
  and scrapers read the glyph (`status.GLYPHS`, the one owner); the title is
  for messages only. Since the full view lists every planned location
  (2026-12-08), a location without data is a row (∅, ○, ↓), not an absent
  one: count gaps from ∅ rows, never from rows that are missing. The Best
  Player e2e journey J1 broke on both (2026-12-08;
  `test_best_player_journeys.games_missed_per_player`).
- UI simplification (2026-11-21, `.claude/plan-ui-simplification.md`):
  - The filter row IS the legend (`Tiles`, `run-report.md`, 2026-12-23):
    every state from the reply's `states` with its number of locations,
    tooltip `meanings` (`status.MEANINGS`, the one owner;
    `dataView.legendEntries`). ＋ new stays its own state (the node chip and
    its click-through use it).
  - The view opens with every state on, excluded too (user decision
    2026-12-23; from 2026-12-08 excluded started hidden). A chip's
    click-through still opens with only its own states; a request with no
    states (`[]`) opens with all. Only a filter that leaves something out
    auto-expands every kept row. A leaf row is kept when any column's cell
    there has a state that is on; nothing on keeps no row.
  - One word in the cell pane: Exclude here… / Exclude V only… (Include
    again… / Include V again… on ⊘). "Mark missing / present as expected"
    are API presets (Python, MATLAB), not GUI buttons.
  - One preview: the cell pane's Preview… opens `DataPreviewPopup` at that
    location (`DataPreviewTarget.location`), mounted inside the data view so
    it stacks on top; the variable menu's "Preview data…" is gone.
  - Plot… (the cell pane, or right-click a cell): Plot Studio with one
    figure per the level the variable is selected at, opened on that
    location's figure, unfiltered; see
    [plot-layers-and-levels.md](plot-layers-and-levels.md), "Opening at a
    location".
  - Function menu: ▶ Run until here and 🧪 Try on… (saves nothing)
    together, a divider, then the read-only entries.
  - Header: 🔄 Refresh Code, Report, ▦ Data, Schema keys, ⋯ (Restart
    Python, Paths, Clear data, Report bug: `HeaderMoreMenu.tsx`, which owns
    those dialogs' open state).
- Activity Bar: the Steps tab of the left panel (`extension/src/sidePanel.ts`
  + `frontend/src/sidePanel/`, see `left-panel.md`), fed by every root-canvas
  `get_pipeline` reply the host forwards (`dagPanel.ts` → `relayGraph`), so no
  endpoint.

## Diagnostics to grep

| Where | Line |
|---|---|
| scidb | `[status] <fn> call_id=…: ✅ Succeeded · … (needs_running=…)` and `[timing] step_status(<fn>)` |
| scidb | `[scidb] schema exclusions: removed N excluded combo(s) …; by scope {…}` |
| scidb | `[findings] N saved record(s): M finding(s) {…}`, `[findings] <fn>: stored N finding(s) for run …` |
| scidb | `[run_outcomes] run=… fn=…: new=12 …; Total: 16 combos in … ms`; `[outcomes] <fn>: stored N left-out location(s) {…}, missing input: {…}` |
| scidb | `[left_out] <var>: …` |
| browser | `[StepView] path through …`, `[StepView diff] tiles on: …`, `[StepView] filter: …; N of M row(s) shown` |
| scidb | `[outdated] <var>: N of M variant(s) outdated` |
| GUI | `[step_status] N verdict(s), F failed, in … ms (slowest …)` |
| GUI | `[data_view] part=… in … ms`; `[run_thread] Try: save off, nothing recorded` |
| browser | `[DataView] open …`, `[DataView] N column(s) …`, `[Try] run_done …` |
| extension | `[tree] <db>: N step(s), M need running` |

## A checkout that is behind: `scimatlab.restore.restore_last_run` (2026-12-12)

A database copied to a machine whose `.m` files are older than the ones that
ran (edits never pushed) reads ↻ code changed for those functions, and now
for everything downstream of them. `restore_last_run(db_or_path, folder,
functions=None, dry_run=False)` rewrites each `<function>.m` under `folder`
to the version that most recently saved data (`query.last_run_versions`),
from the text every run stores (`_function_source`, `query.function_source`).

- MATLAB files only; a Python function is stored as its body, not its file.
- A file that is not itself a stored version (edits that never ran) is first
  copied to `<name>.m.<hash12>.bak`.
- The file's own line endings are kept. Nothing is written to the database.
- Rows: unchanged / restored / would restore / no file / ambiguous / no
  source stored. Log: `[restore] <fn>: …`. Tests: `scimatlab/tests/test_restore.py`.
- In the GUI: a function node whose verdict has a `code_changed` reason and
  whose file can be restored carries `data.restore_code = {text}`
  (`step_status_service.restore_offer`, a dry run) and draws "↩ Use last-run
  code" (`FunctionNode.tsx`, `data-testid="restore-code-chip"`). Confirming
  calls the `restore_function_code` handler, which writes the file, re-reads
  the MATLAB registry entry and refreshes the canvas. Not on the undo stack.
  Tests: `scistack-gui/tests/test_restore_function_code.py`,
  `tests/e2e/test_restore_code_journey.py` (browser).
