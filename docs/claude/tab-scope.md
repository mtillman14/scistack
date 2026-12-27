# Tab scope (key scope) and key chains

One dataset can hold groups that use different keys: walking tasks use
`subject, session, task, trial, cycle`; `task = ROM` uses
`subject, session, task, group, joint, movement`. Schema keys stay one
unordered set (see `branched-schema-keys.md`); two optional statements say
how a project divides them.

## 1. Key scope: where a tab runs

**Owner:** `scidb.store.key_scope` (table `_key_scope`, one row per scope id
and key). A scope is `{key: [values]}`, e.g. `{"task": ["ROM"]}`. Optional:
a tab with none behaves exactly as before.

- A value need not exist in the database; the first save creates it. The GUI
  marks it "new" so a typo is seen.
- **How it reaches a run.** The GUI enters `key_scope.within(values)`
  (`key_scope_service.node_scope` / `pipeline_scope`) around `for_each`,
  `plan` and `step_status`. Generated MATLAB and exported scripts call
  `set_ambient` / `within_key_scope`. It is ambient because
  `expand_schema_keys` refuses `schema_keys=` together with key kwargs.
- **What it does.** `apply_to_iterables`: a scoped key that is iterated takes
  the scope's values (so `task` iterates `ROM` even with no ROM record and no
  `{task}` in the PathInput template; `scifor.fix_discovered_combos` adds the
  key to discovered files). `with_scope`: merged into `locations=` as a
  `LocationFilter`, narrowing combos and loaded rows. Values the call names
  itself are intersected with the scope; an empty result warns.
- Status counts ("N missing") use the same scope, so a ROM node no longer
  counts walking locations.
- A submodule canvas has its own scope id (`intent_store.scope_of_node`). When it
  states none, the tab it is run from says it, for one step and for a run of the
  whole submodule alike (`key_scope_service._canvas_values`, the one rule). Until
  2026-12-23 the whole-submodule run read only its own canvas and ran every task.
  In the log: `[key_scope] pipeline <id>: within {'task': ['STS']}`, then in a MATLAB run
  `[scope] ambient scope: task = STS`.

- **What a run replaces.** Re-running a step over other keys, or with other run options,
  puts its older results out of date only inside the tab's scope
  (`iteration-level-identity.md`, "A run replaces results only inside its key scope").

## What each tab has of its own on a shared submodule (2026-12-26)

Rule: **another tab's history or settings never answer for this tab.**

| Question | Owner | Read inside the tab |
|---|---|---|
| a step's stated level, locations, where-filters | `intent_store._location_statements` (scope spelling: `domain.tabs.settings_scopes`) | kept under `<submodule>@<tab>`; a library submodule's stay on its canvas |
| an input's level | `scidb.run.schema_level.input_levels` | live records inside the Within |
| a Parameter's values | `domain.parameter_values` (`parameter-values-per-tab.md`) | that tab's choice, one per Parameter |
| that level before the input exists | `execution_service._planned_input_level` | the level planned for the step that makes it, plus `distribute` and what a loader takes from the Within (`schema_level.output_level`) |
| the keys an output is saved at | `status.saved_keys` | records inside the Within |
| has it run here | `status.verdict_of` | nothing to count = not run, unless left out on purpose |

Wiring, run options, column choices and output names stay shared.

- **Placing or pasting** a submodule on a further tab starts automatic. **Duplicating a tab**
  copies its settings (`copy_tab_settings`). A submodule set up before it is placed keeps
  them on its first tab (`settle_new_placement`).
- **No tab named** (several hold it): the settings read as unset and setting one is refused
  (`TabNotNamed`).
- An export's statement carries `tab` (`canvas_snapshot`), so each tab's settings travel.
- **Limit:** a function that returns a table with a further key column saves finer than its
  plan. The step after it then runs too coarse, and keeps that level, because the level it
  last ran at outranks its inputs. The log says which key to tick (`last ran once per`).
- In the log: `[tab_settings]`, `[schema-level] ... within ...`, `level planned from`.

In code there are no tabs: `docs/guide/two-tasks.md`.

## Using another task's data in a scoped tab

The case: a tab scoped to `task = 6MWT` normalizes its EMG by a reference
taken from `task = MMT`. **Nothing overrides a tab's scope** (decided
2026-12-16); the reference is computed in a tab of its own:

1. Tab scoped to `task = MMT`: load and filter the EMG, with `task` ticked.
2. Same tab: a step that computes the reference (e.g. max per muscle) with
   only `[subject, session]` ticked. `with_scope` narrows the rows it reads to
   MMT, and its record names no task.
3. Tab scoped to `task = 6MWT`: connect that variable to the normalize step.
   `key_scope.matches` keeps a location that names no task, and the coarser
   input broadcasts to every 6MWT trial (`coarse-level-inputs.md`).

Give the reference its own variable: its records do not say they came from
MMT, so the name should (`EMG_MMT_max`).

**When the step needs the raw MMT signal:** in code,
`Fixed(FilteredEMG, task="MMT")`. `narrow_inputs` leaves a `Fixed` input
alone, so it reads outside the scope while the run stays inside it. The GUI
has no control for this on an ordinary function input; if it is needed, it
belongs on that input ("read from: task = MMT").

**Rejected: an override on the PathInput.** It would fix loading only (the
next step would still skip the MMT records), a PathInput is shared by every
tab that uses it, and "Within: task = 6MWT" would stop being true.

### The Data view follows the scope too (2026-12-23)

The Data popup and the step view show only locations inside the asking tab's
scope; the header says "Within: task = 6MWT", with **Show everything** beside
it in the popup. Before, a step run only for 6MWT had a red row for every Grip,
MMT, Pinch and ROM location while its node said it was complete.

Owner: `scidb.provenance.data_view._scope_filter`, passed to
`status.location_status(location_filter=)`, which applies it to a step's own
output, a raw variable, and data another function or a hand saved. The GUI only
enters the scope (`step_status_service.data_view`). A command line has no tab,
so it shows everything. The location picker (`provenance/locations.py`) also
calls `location_status` and stays unlimited, because the filter is an argument.
Test: `scidb/tests/test_key_scope.py::TestTheDataViewInsideAScope`.

### A file not loaded yet (2026-12-27)

A file whose path does not name the scoped key is listed at the scope's value,
by the run's own rule (`status._in_scope_places` calls
`scifor.fix_discovered_combos`), and reads failed when the step's last run failed
there. Before, a workbook that failed its first load read "task (all)", new, under a
step called succeeded. Test: `test_key_scope.py::TestAFileNotLoadedInsideAScope`.

### A scope value the database lacks

Fine for a loader: its first save creates the value. A step that **reads**
variables and iterates the scoped key has nothing to run on: every combination
names a value with no data (`plot_smmi_norms` under `task = bioimpedance`,
2026-12-21). The run ends with zero combinations and says which key is to blame
and what the database has (`run-report.md`, "Zero combinations"). A step that
does not iterate the scoped key still runs: a location that names no task is
inside every task scope.

### What a PathInput does under a scope

| Template | `task` iterated | Result under `task = MMT` |
|---|---|---|
| has `{task}`, matches several tasks | yes | only the MMT files run |
| has `{task}`, pinned to MVC by `key_regex` | yes | nothing runs; WARN `PathInput found N file(s), all at task = MVC` (`scifor.fix_discovered_combos`) |
| no `{task}` (including a literal `MVC` folder) | yes | every file found is saved at `task = MMT` |
| no `{task}` | no | saved with no task |

The third row mislabels files when a literal folder name is another task: use
`{task}` with `key_regex` (`pathinput-filtering-one-key-value.md`).

## 2. Key chain: which keys a group uses

**Owner:** `scidb.store.key_orders`. A scoped key order is the group's chain;
its scope may hold several values (`{"task": ["6MWT", "10MWT"]}`).
`chain_for(scope_values)` = keys of the matching scoped orders, plus keys the
scope's records name (the data is the truth), or `None` when nothing says.

Consumers: `level_choices(..., chain=)` (level checkboxes in a scoped tab
offer only the chain, plus anything already ticked); the scope editor's
value suggestions (`stated_values`).

## 3. Lanes: the schema canvas

Plan: `.claude/plan-schema-lanes.md` (2026-12-27).

A **lane** is one path of keys from first to last, drawn on the schema canvas
(the header's Schema Keys dialog) and stored as a scoped key order. The user
draws lanes; which values use them can be typed or left to the data.

| Drawn | Means | Owner |
|---|---|---|
| a node | a schema key; several nodes may be the SAME key, one per lane | `schema_keys_change` |
| the order the drawing reads in | the default key order | `key_orders` |
| a lane, "Lanes are labelled by: task" | a scoped order, `{"task": ["ROM", "MMT"]}` | `key_orders` |
| a lane saying "no task yet" | the same with no value, `{"task": []}`: it waits for data | `key_orders` |
| lanes labelled by "nothing (unlabelled lanes)" | declared branches: every lane applies to all data | `schema_tree_store` |
| the selected key's role choice | its role | `key_roles` |

**Which lane does a task's data use?** `key_orders.assign_lanes`, for each
distinct set of keys the task's CURRENT records name (`key_scope.live_key_sets`):

1. A lane the task already has lists all those keys: nothing to do.
2. Else exactly one lane has exactly those keys, or else exactly one lane lists
   them all: the task is added to it.
3. Else (several fit, or none) nothing is assigned, and the log says why.

A task is never moved or removed by this, and it may be on several lanes
(6MWT is on trial/cycle and on minute). A task removed from a lane by hand is
added again if later data fits only that lane. The rule as data:
`lane-match-cases.json`. It runs after every save of a run
(`foreach_save._save_results`, Python and MATLAB) and after a canvas save, and
never fails either. Log prefix `[lanes]`.

The label key (`key_orders.lane_key`): the key stored lanes use, else the key
most tabs' scopes use, else none.

**The drawing** (`keyChainGraph.ts`): lanes share nodes until they split and
never rejoin. Dragging to a key that already follows another draws that key
again; so does "Add key" with an existing name. Rename, role and "Remove key"
act on every copy; "Remove from this lane" on one. Values belong to the lane,
never to an edge. `savePlan` pairs drawn and stored lanes by their KEYS, so a
lane nobody touched is not written.

One save, `save_schema_drawing` (`schema_keys_service`): keys, then lanes (one
transaction), then `assign_lanes`, then roles. A refused key change writes
nothing; a later refusal says the keys were changed. Positions are not kept.

- A key records name shows a lock: it can be moved, not renamed or removed.
- Drawing lanes sets the label key's role to planning; the user can change it.
- Labelled lanes declare the keys as one list, so a stored branched tree is
  replaced when the keys change (the canvas warns).

## Limits

- Scope values are compared as trimmed text, case-sensitive.
- The MATLAB route is wired (`scimatlab.bridge.entry.for_each_prepare`) but
  was not run against MATLAB.

Tests: `scidb/tests/test_key_scope.py`, `test_key_chain.py`, `test_schema_lanes.py`,
`scistack-gui/tests/e2e/test_schema_lanes_journey.py`,
`scistack-gui/tests/test_key_scope_api.py`, frontend `keyScope.test.ts`,
`keyChainGraph.test.ts`.
