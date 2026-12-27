# A submodule's steps choose their level, locations and filters per tab

*Drafted 2026-12-26. Approved the same day with D1a and D2a. Status: stages 0-5 built; 6 waits for the user.*

## 1. The request

`preprocess_emg` is one linked submodule on two tabs, 6MWT and 5x STS. Its steps and
inside wiring stay linked. Three settings of each step should not be: its **level** (which
schema keys it iterates), its **location selection** ("only PLT003") and its **where-filters**.
Each tab gets its own, and a step not yet run in a tab gets its level chosen automatically,
as any other node does. You also saw the submodule green on 5x STS before anything had run
there. And you asked whether this holds up in code, without the GUI.

Two words used below. **Within** is what a tab covers, set on the tab (`task = STS`); in code it is
`scidb.within_key_scope`. A **live** record is one whose data is still there (not deleted).

Other settings (run options, column choices, output names, port defaults) stay shared.

## 2. What you will see

**Levels**

| Step, on 5x STS | Before | After |
|---|---|---|
| `loadDelsysEMGOneFile` | subject, session, task, trial (set by hand for 6MWT) | subject, session in the panel; its records also carry `task = STS`, from the tab |
| `renameFields`, `filterDelsys` | subject, session, task, trial (6MWT's `RawEMG` has trials) | subject, session, task |

On 6MWT all three keep subject, session, task, trial.

**Colour.** `preprocess_emg` on 5x STS, never run there: before = green, "nothing counted";
after = red, "loadDelsysEMGOneFile: not run".

**Step view on 5x STS.** Before = rows at `trial=(all)`, `trial=[]` and `trial=—`.
After = one row per subject, with no trial column.

**Settings panel, for a step inside a submodule that is on several tabs.** One line:
"Level, locations and filters apply to the 5x STS tab only."

## 3. Does it work in code, without the GUI?

Yes. Code has no tabs and no hidden settings: you write the keys in each call. I ran the
two-task pattern in plain Python on a small database:

| How the STS call is written | 6MWT results afterwards |
|---|---|
| inside `with scidb.within_key_scope({"task": ["STS"]}):` | still current; both tasks load |
| `for_each(..., task=["STS"])` with no `with` | **marked out of date**; a plain load returns only STS |

The second row is today's behaviour, not something this plan causes. A run with no Within
replaces that step's older results *everywhere* when its level differs. The log says so, but
as INFO, so it is easy to miss. Stage 5 makes it a warning and documents the pattern.

- **Exported Python scripts** already write each step's level and put the steps inside
  `within_key_scope`. **Exported MATLAB scripts** do the same with `set_ambient`. They use the
  same level rule as a run, so stages 2 and 3 correct them too.
- **Reusing steps in code:** write a function that takes the keys, and call it once per task.
  A shared `scidb.Pipeline` can't drop a key per use (`bind(iterate=)` only replaces a key's
  values). Not changed here.

## 4. The rule

**Another tab's history or settings never answer for this tab.** Four places break it today:

| Place | Owner | Fix |
|---|---|---|
| a hand-set level, selection or filter | `intent_store` | stored per tab |
| an input's level | `scidb.run.schema_level.input_levels` | live records inside the scope only |
| the keys a step's output is saved at | `status.saved_keys` | records inside the scope only |
| "has this step run?" | `status.verdict_of` | see stage 1 |

## 5. Stages

Each is one commit and is testable alone. The working tree holds other uncommitted work
(PathInput data folders); that is committed or set aside first.

**Stage 0. Blank keys from MATLAB (`scimatlab`, `scidb`).**
- MATLAB hands a blank key back as `[]`. `bridge/entry.py` turns it into `None` in the key
  columns, once, before saving.
- A save whose key value is a list is refused, naming the key. Lists stay legal in loads
  (`trial=[1, 2]`), so the check sits in the save path, not in `_split_metadata`.
- Still needed after stage 2: a variable with trials on only some records *inside one tab*
  takes the same path.

**Stage 1. Never green when nothing ran (`scidb`).**
- `verdict_of` already says "not run" when it has nothing to count, yet returns
  `needs_running=False`. The two become one: the reason "not run" means it needs running.
- When a step has nothing to count, and what each case becomes:

| Case | Before | After |
|---|---|---|
| ran only on another tab, or its results here were deleted | green | red, "not run" |
| a loader whose path matches no file | green if it has any history, else red | red, "not run" |
| its own location selection leaves nothing in this tab | same | red, "not run" |
| every location excluded on purpose | green | green: nothing is left to do |

  A test runs all four through the old and new rule before the old one goes.

**Stage 2. Levels read inside the tab (`scidb`).**
- `input_levels` counts only records that still have data and lie inside the current Within.
  With no Within it counts all live records.
- `status.saved_keys` gets only the records inside the Within.
- The GUI's `default_schema_level` enters the node's scope before asking.

**Stage 3. A chain that has not run yet (`scidb` rule, GUI facts).**
- All steps' levels are chosen before the first one runs. On a new tab `RawEMG` has no
  records yet, so `renameFields` would have no level to read and would iterate *every* key.
- New: an input with no live record in this tab takes the level **planned** for the step that
  makes it, found by walking the tab's wiring upstream. Real records always win over a plan.
- A maker's planned output level = its own level, plus its `distribute` key, plus a scope key
  the save adds (`task`). That last part reuses the save's own rule (`named_keys`).

**Stage 4. Settings per tab (GUI backend and panel).**
- `domain/tabs.py` gets `settings_scope(db, canvas)`, the one owner of "where are these three
  settings kept": the canvas itself for a tab, `<submodule>@<tab>` for a submodule.
- `intent_store` writes and reads the three settings there. No table changes.
- A submodule opened from the sidebar, on several tabs, with no tab named: the three show as
  not set, and saving them is refused with "open it from a tab". Run already refuses this way.
- Copies follow: duplicating a tab copies its rows; extracting to a submodule moves them;
  ⎘ Duplicate copies this tab's rows; deleting a placement leaves them, as undo needs them.
- Placing or pasting a submodule on a further tab copies nothing: it starts automatic. Settings
  made on a submodule before it is on any tab go to the first tab it is put on.
- A library submodule keeps the settings it ships with, on every tab. They can't be edited
  today, and still can't.
- Readers that ask for every canvas at once (`execution_service`, `canvas_facts_service.makers`,
  `plot_instance_service`) ask for the current tab instead. `makers` matters most: it
  explains why a location was left out, which now depends on the tab.

**Stage 5. Code-only use (`scidb`, docs).**
- WARN when a call names key values (`task=["STS"]`), has no Within, and puts results at
  *other* values out of date. It names how many, where, and `within_key_scope`.
- A user docs page, "One analysis on two tasks", with the tested pattern in Python and its MATLAB
  spelling (`py.scidb.store.key_scope.set_ambient`).
- Update `tab-scope.md`, `submodule-ports.md`, `planning-keys.md` and `decisions.md`.

**Stage 6. Your database (after you update).** Remove the two `RenamedEMG` records at
`trial=[]`. They block every step that reads trials from the database, on 6MWT too. I test
the removal on a copy first and give you the exact clicks or command. Then run
`preprocess_emg` on 5x STS.

## 6. Risks

- **Two owners?** No. The level rule stays in `resolve_schema_level`; the storage place gets
  one owner, `settings_scope`.
- **History leaking in?** That is the bug being removed. A setting never falls back to
  another tab's.
- **Your proposal, changed in one way:** you suggested assigning levels when the submodule is
  placed and wired. The plan works them out each time they are asked for, as other nodes do.
  A stored assignment would go stale when a path or wire changed.
- **A planned level can be too coarse.** A function that returns a table with its own `trial`
  column is saved per trial, which can't be known before it runs. The next step then runs once
  per session. *Corrected while building:* it also stays there, because the level a step last
  ran at outranks its inputs. The log line names the key to tick. It is INFO, not WARN: a step
  that averages over trials on purpose looks the same.
- **Results may read "out of date" once.** A step whose automatic level changes is a new
  computation. In your project the 6MWT levels stay the same.
- **Database or Python?** Levels stay one SQL query; the Within becomes part of its `WHERE`. Only the
  upstream walk (stage 3) is Python, because the wiring lives in the GUI.
- **Speed.** It must join the
  shared-read cache with the scope in its key, or one tab gets another's answer.
- **Deleted:** reading one shared copy of the three settings for a submodule you built (D1). No
  migration code. Lost: setting a filter once for every tab; it must now be set on each.

## 7. Logging

| Line | Says |
|---|---|
| `[schema-level] … within task = STS … input levels … planned from <step>` | the level, its rule, and what it was read from |
| `[schema-level] <step> last ran once per [..], but its inputs also vary by [..] here` | the plan was too coarse |
| `[tab_settings] <node>: level/locations/filters from tab <tab>` or `automatic` | whose settings were used |
| `[status] … nothing to count: not run (needs_running=True)` | the colour rule |
| `[bridge] N blank key value(s) from MATLAB read as "not recorded": ['trial']` | stage 0 |
| `[replaced] WARN … named task = ['STS'] without a Within …` | stage 5 |

## 8. Tests (targeted)

| Stage | New tests in | Also run |
|---|---|---|
| 0 | `scimatlab/tests/test_bridge_schema_keys.py`: a result with `[]` in `trial` saves NULL. `scidb/tests/test_unrecorded_key.py`: a list is refused. MATLAB: a missing combo value in `scifor/TestKeyMatchCases.m` (cases 19–21), which **you** run | `test_bridge.py` |
| 1 | `scidb/tests/test_pipeline_status.py`: ran on another task, nothing here → needs running; all excluded → unchanged | `test_step_group.py`, `test_loader_unnamed_key_status.py`, `test_submodule_step_view.py` |
| 2 | `scidb/tests/test_schema_level.py`, `test_key_scope.py`: one variable, two tasks, two levels; deleted records don't count; STS Step view has no trial | `test_run_scope_currency.py`, `test_schema_level_branches.py`, `test_ragged_shared.py` |
| 3 | `scistack-gui/tests/test_schema_level_service.py`: an unrun three-step chain; a `distribute` in the middle | `test_schema_level_routes.py` |
| 4 | `scistack-gui/tests/test_submodule_tabs.py`: each of the three settings on two tabs; duplicate, extract, no tab named; `makers` per tab; the library case | `test_intent_store.py`, `test_libraries.py`, `test_scope_resolve.py`, `test_export_round_trip.py` |
| 5 | `scidb/tests/test_run_scope_currency.py`: both rows of section 3's table | `test_code_export.py` |

One browser journey: the same submodule on two tabs, level set on one, automatic on the other.

**CI tripwires:** `tools/guard_tests.py`, `test_scidb_boundary.py`, the statement budget
(stage 3 walks upstream), generated API types and both GUI bundles (stage 4).

## 9. Not in this plan

- Run options, column choices or output names per tab.
- Editing a library submodule's settings per tab.
- Dropping a key in `Pipeline.bind`.
- Renaming the `emgPath_6MWT` input port. You can do that yourself; it changes no results.

## 10. Decisions

**D1. The three settings already stored on `preprocess_emg` and `segment_emg_joint_angles`.**
They don't record which tab they were for.
- **a. Stop using them; every tab starts automatic (recommended).** This is what you asked for,
  with no fallback rule. You would redo one thing: "only PLT003" on the two `splitTrials…`
  steps, if you still want it. Otherwise those steps also process PLT005 on their next run.
  The loader's hand-set level isn't missed: automatic gives 6MWT the same keys.
- b. Keep them for tabs with no setting of their own. Nothing to redo on 6MWT, but 5x STS keeps
  the `trial` level until you reset it, and every later tab inherits it.

**D2. `for_each(..., task=["STS"])` in code, with no Within.**
- **a. Warn, and keep the behaviour (recommended).** Treating named values as a Within would
  also change `subject=["P1"]`: after a run at a new level, the other subjects' old-level
  results would stay current beside it, unnoticed.
- b. Treat the named values as the Within.
