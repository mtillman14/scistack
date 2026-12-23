# Plan: see a submodule's steps from outside, and set which keys each runs over per tab

Written 2026-12-23. Status: approved 2026-12-23 with D1a, D2a, D3a. Stage 1 ships by itself first.

## Request

Selecting a submodule on a tab should show how each of its steps will run there,
without opening it. Where a step needs different schema keys on this tab than on
another, you set that from the same place, and the steps stay shared.

Settled 2026-12-23 (not reopened here): automatic dropping applies to steps inside
submodules only; a step's own settings still change every tab; an undecided key warns
and does not block Run; with no "Within" and no matching fork nothing is dropped.

**Scope call:** one stage was added (stage 1). Without it, per-tab keys would hide
results that already exist.

## Words used

| Word | Meaning |
|---|---|
| Keys a step runs over | The step is called once per combination of these (`subject, session, task, trial`) |
| Within | The key values a tab is limited to (`task = STS`) |
| Fork | A branch in the Schema Keys drawing saying which keys a task uses |
| Per-tab setting | The new one: "on this tab, this step runs over these keys" |

## What is wrong today

**1. One tab's run hides the other tab's results.** Tested on a scratch database with
one step, `tl_norm`, writing one variable, `TlNorm`:

| After | 6MWT results that load | STS results that load |
|---|---|---|
| 6MWT run once per cycle | 4 | none yet |
| then STS run once per trial | **none** (4 still stored, marked out of date) | 2 |

Cause: a run with a new set of keys makes every older result of that function and
variable out of date, wherever it is (`scidb_current_run_options`, `query.py`). That
rule is right when one tab is re-run differently, and wrong across tabs. It does not
need a submodule: two separate steps on two tabs that call one function and write one
variable hit it too.

**2. One tab's run changes the other tab's default.** With no keys set on a step, it
uses the ones it last ran over. After the STS run above, 6MWT's default loses `cycle`
and its status says it needs running. Two functions read this history separately:
`query.recorded_schema_keys` (runs) and `status._recorded_level` (colours).

**3. Settings are split.** The sidebar's `params` box and the ⚙ popup on the node
write the same values. Neither shows which keys a step runs over.

## What you will see

Selecting `preprocess_emg` on **5x STS** (illustrative; `normalize` and the fork are
made up to show each case):

    preprocess_emg on 5x STS · Within task = STS
    Keys this tab uses: subject, session, task, trial   (from the Schema Keys fork)

    loadDelsysEMGOneFile   subject, session, task, trial   set in the submodule
    filterDelsys           subject, session, task, trial   as it last ran on this tab
    normalize              subject, session, task, trial   cycle dropped: STS does not use it   [Change]
    average                subject, session, task          set in the submodule                 [Change]

- Each row opens to show its filters, location selection and constants (read-only),
  with a link to the step.
- **[Change]** opens the usual key checkboxes. Saved, the row reads
  "changed on this tab", with **Use the submodule's keys** to undo it.
- **A key no step covers:** if the fork has `joint`, no step here runs over `joint`,
  and a step's input has it, that row says "`joint` not used: each call gets all
  joints together". **[Keep as is]** records that as your choice; [Change] adds it.
  Steps that merely run coarser than others, like `average`, are not flagged.
- **No Within, or no fork:** one line says "No key is dropped automatically: this tab
  has no Schema Keys fork", with a link to the drawing.
- Steps of a nested submodule are listed under its name.

**Your project today:** the log says `chain_for({'task': ['STS']}): no scoped order and
no record`. STS has no fork, so nothing is dropped until you draw one. [Change] works
without it.

## The rule (one owner: `scidb.run.schema_level.resolve_schema_level`)

1. The per-tab setting, if there is one. Used exactly as set.
2. Otherwise the submodule's answer, as today: set on the step > as it last ran >
   what its inputs have > every key. "As it last ran" now means **on this tab**.
3. From the answer to 2, remove keys this tab's fork leaves out, unless this tab's own
   records use the key.

`resolve_schema_level` gains `tab_level=` and `tab_keys=`, and returns the dropped keys.
Everything that asks which keys a step runs over already goes through it.

## Stages

Each stage is one commit and works on its own.

### Stage 1 (scidb): run history knows which Within it ran in

- New table `_run_scope (run_id, scope)`, written beside `_run_step` from
  `key_scope.current()`. An existing database gains it on open. A run with no row counts
  as having no Within.
- **Out-of-date rule:** a result is out of date for its run options only if a newer run
  with other options had a Within that includes the result's location (`key_scope.matches`).
  A run without a Within still covers everything, as now. Done in SQL, in
  `scidb_current_run_options()` and `scidb_record_variant()`; `variant_identity_batch`,
  which applies the rule a second time in Python, reads the same answer.
- **"As it last ran":** one function, `recorded_schema_keys`, looking only at runs inside
  the current Within. `status._recorded_level` keeps only the "when" part.

### Stage 2 (scidb): the rule above

- `resolve_schema_level(tab_level=, tab_keys=)`; `step_status` passes them on.
- `key_orders`: a function returning a fork's keys, or None when no fork is drawn.
  `chain_for` alone can't be used: with no fork it answers from records, so a tab holding
  only subject-level data would drop `trial` from its loader.

### Stage 3 (scistack-gui backend): store it, use it everywhere

- **Stored** in `_intent` as a new aspect, `tab_level`: the step, the tab, the keys. The
  store already handles undo, duplicating a tab, and a step's id changing. Not on the
  placement's `binding`: MATLAB runs refuse a placement that has one.
- One reader, `tab_level_service.for_node(db, node_id)`, returns the setting and the
  tab's keys, using `tabs.tab_for`. Called inside `default_schema_level` and by
  `step_status_service`, so Python runs, MATLAB runs, exports, colours and the settings
  panel agree. Canvas builds read all settings in one query.
- **Key names** are checked against the schema on save. Renaming or deleting a schema key
  follows into this aspect (`canvas_snapshot.rename_schema_keys_in_place`).
- **No tab named** (submodule opened from the sidebar) and tabs differ on a step: no
  colour, and Run refuses naming the tabs. Same as differing connections today.
- A read-only library submodule can have per-tab settings: they belong to your tab.
- Handlers: `placement_steps` (read), `set_tab_level` (write; no keys = undo).

### Stage 4 (frontend): the panel

- `PipelineSettingsPanel` shows the step list, then the constants (the existing
  `TunablesPanel`), then key mapping and `iterate` under "Advanced", unchanged.
- A step's own settings panel, opened from a tab with a per-tab setting, says
  "5x STS runs this over ...; changes here affect the other tabs".
- **Removed:** the ⚙ popup on the node (⚙ now selects the node), and the `params` box (D2).

### Stage 5: docs

`submodule-ports.md`, `iteration-level-identity.md` (out-of-date rule), `tab-scope.md`,
`gui-run-options-flow.md`, `decisions.md`, `docs/sharing/libraries.ui.md`.

## Risks

- **Two owners?** The two readers of "as it last ran" become one, and the two editors of
  constants become one. No second rule for keys is added.
- **History in live state?** Stage 1 removes a leak of that kind. A stored per-tab setting
  naming a key that no longer exists is ignored with a WARN.
- **Stage 1 is the risky one.** It changes which results count as current, for every load.
  Cases the old rule catches, which must not change: a tab re-run with other keys; a
  distribute change that leaves an extra trial behind; two outputs at two levels; a run
  with no Within after a run with one. The old and new rules are compared on these before
  the old one goes.
- **Still shared between tabs:** results that name no task (saved per subject). Both tabs
  write the same place, so the newer replaces the older, as today.
- **Older runs** have no recorded Within, so they count as covering everything. Your
  existing 6MWT results stay current when STS runs, because the newer STS run has one.
- **Speed.** The out-of-date rule runs on every load and canvas build. The number of
  different Withins is small. The step list is fetched only on selecting a submodule, and
  does not compute status (one status pass took 3.5 s for 5 steps in your log).
- **Changing keys doesn't change what a function expects.** Code that needs data already
  cut into cycles may fail or be wrong without `cycle`. That needs ⎘ Duplicate.
- **Changing a tab's keys makes that tab's earlier results of the step out of date** once it
  runs again, as changing them on the step does now. Other tabs keep theirs.
- **New kinds of bug:** a new reader that skips `default_schema_level` would miss the per-tab
  setting (the test comparing all routes guards this); a run started with the wrong Within
  would now leave old results current instead of replacing them (the run's Within is logged).
- **Lost:** setting a connected constant from outside (D2). Nothing else.
- **Simplest version?** Dropping alone, with no per-tab setting, would be smaller, but does
  nothing until a fork is drawn and can't handle an added key.

## Logging

- `[schema-level]` (existing line) adds `tab=5x STS set=[...]` and `dropped=['cycle'] (not in the fork for task = STS)`.
- INFO `[tab-level] normalize on 5x STS: [subject, session, task, cycle] -> [subject, session, task]`.
- WARN when the submodule or its tab is run (running one step alone does not look at the
  other steps, so only the panel says it): `normalize: joint is used by this tab but by no step here; each call gets all of it`. Also in the run report.
- DEBUG `[run-options] TlNorm: N result(s) out of date, M kept because the newer run was within task = STS`.

## Tests (targeted)

New:
- `scidb/tests/test_run_scope_currency.py`: the scratch test above; the four unchanged cases; each tab's default stays its own.
- `scidb/tests/test_schema_level.py` (add): order of the rule; no fork drops nothing; a key the tab's records use is kept; a per-tab setting is not trimmed.
- `scistack-gui/tests/test_tab_level.py`: one submodule on two tabs. Python run, MATLAB command, MATLAB pipeline, status and settings panel give the same keys; nested; library; no tab named; undo; key rename; a flagged key warns and a submodule run goes ahead; `average` is not flagged.
- Frontend: a unit test for the row text.

Existing to run: scidb `test_iteration_level_identity`, `test_current_record_view`,
`test_run_option_variants`, `test_schema_level_branches`, `test_key_scope`, `test_key_chain`;
GUI `test_submodule_tabs`, `test_schema_level_routes`, `test_schema_level_service`,
`test_step_status_service`, `test_library_tunables`, `test_key_scope_api`,
`test_matlab_pipeline_execution`.

Only you can confirm it against real MATLAB: one pipeline run from each tab.

**CI tripwires:** `tools/guard_tests.py`; table list and bundle sections for `_run_scope`;
statement budgets of `get_pipeline` and the MATLAB command; generated API types; rebuilt
bundles; browser journeys that click ⚙.

## Not in this plan

- Renaming keys between projects (key mapping) and its run gaps.
- Editing filters or other run options from outside.
- Two placements on one tab with different keys.
- Carrying per-tab settings in an exported hypothesis or submodule file; export says which
  were left out.
- A badge on the node for an undecided key: it would need every inner step's keys on every
  canvas build.

## Decisions

**D1. How should stage 1 decide which results a run replaces?**
- a) Record each run's Within, and replace only inside it. **Recommended**: matches what
  the run was asked to do.
- b) Replace only at locations the new run wrote. Simpler, but brings back the fixed bug
  where a leftover trial 4 from an old run stayed current.

**D2. The `params` box can also override a constant that is already connected; ⚙ can't.**
- a) Remove the box, and with it that ability. **Recommended**: connect another Parameter
  through a port instead, which is per tab and works in MATLAB. A saved override stays
  visible with a Clear button.
- b) Keep it under "Advanced".

**D3. Ship stage 1 by itself first?**
- a) Yes. **Recommended**: it fixes a bug that can already hide results, and it is the part
  most worth trying on real data before building on it.
- b) No, everything together.

## Ideas considered

One round of 7 agents. No second round: every angle returned something usable, and the
main open question (stage 1) was settled by a test.

| # | Angle | Idea | Verdict |
|---|---|---|---|
| 1 | Architecture | The drop rule lives in scidb beside `resolve_schema_level` | Kept |
| 2 | Architecture | Store the setting in the GUI layer by tab and step | Kept |
| 3 | Architecture | Extend `get_schema_level` to return the whole overview | Part kept: same resolver, separate read, since that handler answers for one step with unsaved values |
| 4 | Reuse | One function gives every reader the per-tab answer | Kept: routes take the step's keys from different places today |
| 5 | Reuse | Build on the existing constants panel | Kept |
| 6 | Reuse | Store the setting in the placement's `binding` | Dropped: MATLAB refuses bindings, and it is per placement, not per tab |
| 7 | Reuse | Merge the two readers of "as it last ran" | Kept; the leak between tabs was confirmed by test |
| 8 | Security | Check key names on save; ignore unknown ones | Kept |
| 9 | Security | Send keys to MATLAB only through the existing generators | Already so: keys are resolved before the script is written |
| 10 | Security | Decide what an export reveals | Dropped: the setting holds key names, no subjects; it isn't exported |
| 11 | Performance | Don't compute status when opening the panel | Kept |
| 12 | Performance | Read all per-tab settings in one query | Kept for canvas builds |
| 13 | Performance | Overview in one database round trip | Dropped as a rule: resolving a step takes several reads; measure first |
| 14 | Logging | Say dropped and changed keys on the `[schema-level]` line | Kept |
| 15 | Tests | One submodule, two tabs, Python and MATLAB agree | Kept |
| 16 | Tests | Last-run keys that name a dropped key | Kept |
| 17 | Experience | A reason beside each step's keys | Kept, per step rather than per key |
| 18 | Experience | Say why nothing was dropped | Kept; the STS tab is this case today |
| 19 | Experience | Badge on the node for undecided keys | Dropped: cost, see "Not in this plan" |
| 20 | Simplicity | Dropping only, no per-tab setting | Dropped: you asked for the setting, and it is what works without a fork |
| 21 | Simplicity | Remove the ⚙ popup | Kept; the component stays, the project-wide view uses it |
| 22 | Simplicity | Delete the key mapping editor | Dropped: placing a library can set a mapping, and MATLAB then asks you to clear it there |
| - | (main model) | One tab's run hides the other's results | Stage 1; no agent found it |
