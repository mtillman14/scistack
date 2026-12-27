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

The **schema canvas** is the header's Schema Keys dialog (since 2026-12-15,
`.claude/plan-schema-canvas-first.md`). Every key is one node:

| Drawn | Means | Owner |
|---|---|---|
| a node (added, renamed, removed) | a schema key | `schema_keys_change` |
| the order the drawing reads in | the default key order | `key_orders` |
| a fork with no condition | declared branches | `schema_tree_store` |
| a fork whose edges name values (`task = ROM`) | key chains (scoped orders) | `key_orders` |
| the selected key's role choice | its role | `key_roles` |

`keyChainGraph.ts` translates stored ↔ graph (`graphOfSchema`,
`declarationOfGraph`, `chainsOfGraph`, `pathsTo`). One save,
`save_schema_drawing` (`schema_keys_service`): keys, then chains (one
transaction), then roles. A refused key change writes nothing; a later
refusal says the keys were changed. Positions are not kept.

- A key records name shows a lock (`schema_key_proposal`'s `used_keys`):
  it can be moved, not renamed or removed.
- Giving an edge its first condition on a key sets that key's role to
  planning in the drawing; the user can change it before saving.
- A drawing with chains declares the keys as one list, so a stored branched
  tree is replaced when the keys change (the canvas warns).
- Below the canvas: the selected key's path(s) from its origin key.

## Limits

- Scope values are compared as trimmed text, case-sensitive.
- The MATLAB route is wired (`scimatlab.bridge.entry.for_each_prepare`) but
  was not run against MATLAB.

Tests: `scidb/tests/test_key_scope.py`, `test_key_chain.py`,
`scistack-gui/tests/test_key_scope_api.py`, frontend `keyScope.test.ts`,
`keyChainGraph.test.ts`.
