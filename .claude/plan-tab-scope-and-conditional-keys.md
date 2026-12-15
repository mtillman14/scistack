# Plan: name rules, tab scope, conditional schema branches

Written 2026-12-15. Status: awaiting approval. Nothing is built.

Source: `scistack-debug.log` of 2026-12-15 (ROM tab added beside 6MWT) and the
design discussion of the same day.

## The case

One dataset, two hypothesis tabs:

| Tab | Keys it uses |
|---|---|
| 6MWT | subject, session, task (= 6MWT), trial, cycle |
| ROM | subject, session, task (= ROM), group, joint, movement |

The ROM file template is
`{subject}_{session}/data/{subject}_{session} Manually Entered Data.xlsx`: it
names no task.

## What the log shows

| # | Symptom | Cause | Confidence |
|---|---|---|---|
| 1 | Plot Studio does not open: `KeyError: "['group', 'joint', 'movement'] not in index"` (`scistackplotdb/load.py:484`, run=fd706966) | `ROM_df` stores data columns `Group`, `Joint`, `Movement`; `RecordStore.long_frame` selects them beside the keys `group`, `joint`, `movement`. DuckDB compares names ignoring case, so the key columns come back renamed. The "a schema key is an address, never data" rule (`scifor/foreach.py`, `collisions`) compares names exactly, so it let them through. | likely, not reproduced |
| 2 | Derived key `joint` (kind `columns`) and schema key `joint` both exist | `derived_keys` refuses a derived key named like a schema key; adding a schema key named like a derived key is not checked | confirmed in code |
| 3 | Parameters `group`, `joint`, `movement` share names with schema keys | no check | confirmed in log |
| 4 | ROM records are saved at `task = 6MWT` | `task` is iterated, is not in the template, and was resolved from the database, which holds one value | confirmed in log (`resolved 'task' from database: 1 values`) |
| 5 | `parse_df_rom`: 26 of 2964, "2938 missing" | new keys default to the crossed role, so every group x joint x movement is expected in each subject/session/task | confirmed in log (`planned_locations`: `crossed=['group', 'joint', 'movement']`) |

## Stage 1: names (unblocks Plot Studio)

One rule: **a name means one thing, compared ignoring case.**

1a. **Reproduce first.** A test that saves a frame with a `Group` column into a
dataset with a `group` key and calls `load_variable`. If it does not fail, the
cause of symptom 1 is something else: stop and diagnose from the frame's actual
columns (add a DEBUG line in `load_variable` listing the fetched columns
against the expected ones; keep it).

1b. **A column that equals a schema key ignoring case is that key.** Owner: one
function in scifor beside `_spread_decision` (the existing exact-match test
becomes its only caller's input). Consequences, both already the rule for an
exact match:
- the combination pins the key: the column is dropped before saving (existing WARN);
- the combination does not pin it: rows are filed by it (existing spread).

Note for the ROM data: `read_excel`'s `Joint` and `Movement` columns then file
`ROM_df` per group, joint and movement directly.

1c. **Loader guard.** `load_variable` raises a message naming the variable and
the colliding columns when a stored table still has one (data saved before 1b),
and says to re-run the step. No silent rename.

1d. **One owner of "who has this name"**: a small function in `scidb.store`
(`name_owners(db, name)` -> schema key / derived key / parameter, casefolded).
Consumers:
- `derived_keys` name check (replaces its own schema-key test);
- `validate_schema_keys` / `change_schema_keys` / `extend_schema_keys`: a new or
  renamed schema key that is a derived key or a parameter is refused, naming it;
- parameter declaration (entities file load and the GUI's create): a parameter
  named like a key is refused.

1e. **Opening a project that already conflicts** (this one) is not refused: a
WARN lists each conflict and what to rename.

1f. **A derived key rename follows into saved plots** (`PlotSpec.uses` and the
filters on it), in the same transaction as the formulas. Then renaming derived
`joint` to `xsens_joint` leaves no plot showing a ✕.

1g. **GUI**: the Schema Keys dialog shows scidb's refusal and, for a derived
key conflict, a "Rename the derived key…" button.

Logging: INFO `[names] refused: 'joint' is already a derived key (columns)`;
WARN on open per conflict; INFO per plot updated by a rename.

Tests (scidb, real DuckDB): each direction of each refusal; case differences;
the loader guard; rename follows into a saved plot. scifor: 1b for pinned and
unpinned keys.

User actions after stage 1: rename derived `joint`; rename the three parameters
in `scistack_entities.toml` (for example `group_column`).

## Stage 2: tab scope

Optional per tab; a tab without one behaves as today.

**What it is.** A list of `key = value(s)` stated on a hypothesis tab, for
example `task = ROM`. Every step run from the tab reads and writes only inside
it, and the tab's status counts only locations inside it.

**Owner.** scidb's intent store, one statement per canvas scope (a new aspect,
subject = the pipeline). One reader function, `scope_key_values(db, scope)`.

**Runs.** No new `for_each` argument: `for_each(..., task=["ROM"])` already
exists. The scope's values are added where the GUI builds a call (`CallSite`),
so single runs, pipeline runs, the Python export and the MATLAB generator all
get them from one place, and exported code reads `task=["ROM"]`.

**Loaders.** Today an iterated key that is not a template placeholder drops
the discovered combos and falls back to the product of all values
(`resolve_pathinput_discovery`), which invents subject/session pairs with no
file. Change: keys given explicitly and absent from the template are crossed
with the discovered combos instead. A value new to the database is legal; it
exists after the first save.

**Status.** `planned_locations`, the step verdict and the data view take the
scope as a filter. A step in a scoped tab resolves a scoped key from the scope,
never from the database.

**To verify before building:** whether explicit key values enter `call_id`
(they should not need to: the locations differ).

**GUI.** A chip in the tab header ("Within: task = ROM"); a popup with a key
select and a value box with autocomplete from existing and declared values and
a "new" badge.

Logging: INFO `[scope] <tab>: task = ['ROM'] (stated on the tab)` at each run
and status build; INFO when a loader crosses discovered combos with scope keys.

Tests: a loader whose template lacks `task` saves at `task = ROM` in an empty
database; a second tab's status ignores those locations; exported code names
the value; a tab with no scope is unchanged.

User actions after stage 2: delete the 26 `ROM_df` and 26 `ROM_df_parsed`
records at `task = 6MWT`, scope the tabs, re-run. Until stage 3, set `group`,
`joint`, `movement` to **ragged** in the Schema Keys dialog (fixes symptom 5).

## Stage 3: conditional branches

Supersedes "Decided against declaring structure per group" in
`docs/claude/branched-schema-keys.md` (2026-12-06). Record the new decision in
`docs/claude/decisions.md`.

**Model.** An edge of the key tree may carry the values of its parent key under
which it holds. A key may then have several parents, at most one under any
given values.

**Text form** (extends the existing commas-and-semicolons grammar; a `[...]`
after a key conditions the step to the next key):

```
subject, session, task[6MWT, 10MWT], trial, cycle; subject, session, task[ROM], group, joint, movement
```

Key names may not contain `[` or `]`.

**Unchanged.** The tree is still only a default: a record's key set is the
truth and code is never refused. Roles stay as they are.

**How readers cope.** `SchemaTree` gains one method, `under(values)`, which
returns an ordinary single-parent tree for those values. The ~24 existing
readers keep working on a plain tree; a reader that has a location or a tab
scope calls `under` first. A reader with neither gets the first-declared parent.

**Validation.** Refused, naming the key: two edges into one key that can both
hold for the same values.

**Storage.** `_schema_key_parent` gains the condition (owner unchanged:
`schema_tree_store`). The bundle manifest's `schema_parents` carries it.

**Consumers that change:**
- level checkboxes in a scoped tab: the chain under the scope
  (`subject, session, task, group, joint, movement` for ROM);
- `planned_locations`: a key off a planning group's chain is not expected there;
- `distribute` default target;
- the default display order per planning group is read from the tree; stored
  scoped orders remain as overrides;
- the tab scope's value box offers the values edges name.

Tests: `schema-branch-cases.json` gains conditional cases (shared by scifor,
frontend and extension tests, as today); `under` for each declared value and
for an undeclared one; the 10MWT case (`task[10MWT] > speed > trial` beside
`task[6MWT] > trial`).

## Stage 4: schema canvas

A second editor over the stage 3 declaration, in the Schema Keys pane: keys
listed on the right, dragged onto a canvas, one node per key, edges drawn
between ports, the condition values set on an edge. It reads and writes the
same text form through the same handler; it owns no rule.

## Order and size

| Stage | Depends on | Layers |
|---|---|---|
| 1 names | none | scifor, scidb, plot loader, small GUI |
| 2 tab scope | none | scidb, scifor (loader combos), GUI |
| 3 conditional branches | 2 for the scoped consumers | scifor, scidb, GUI text box |
| 4 canvas | 3 | GUI |

One stage, one commit; suites run between stages.

## Docs to write

- `docs/claude/name-rules.md` (stage 1)
- `docs/claude/tab-scope.md` (stage 2; scope vs `key_regex` vs roles)
- update `branched-schema-keys.md`, `decisions.md` (stage 3)

---

## As built (2026-12-15), after the adversarial review

Decisions that replaced parts of the plan above:

- **Stage 1 crash fix is SQL aliasing only.** `RecordStore.long_frame` selects
  schema keys under private aliases, so a data column `Group` beside the key
  `group` no longer collides. The rule "a column equal to a key ignoring case
  IS the key" is deferred. 1f (derived-key renames following into saved
  plots) is cut.
- **Stage 2 scope travels as an ambient value plus `LocationFilter`.**
  `expand_schema_keys` refuses `schema_keys=` with explicit key kwargs, so the
  GUI enters `key_scope.within(values)` around the run; `for_each`,
  `step_status` and the MATLAB bridge merge it into `locations`. The call's
  own values are intersected with the scope (never override it).
- **Stage 3 has no conditional tree edges and no `task[ROM]` grammar.** A
  scoped key order IS its group's chain (`key_orders.chain_for`), a scope may
  hold several values (`{"task": ["6MWT", "10MWT"]}`), and the keys the
  scope's records name are added to the chain.
- **Stage 4 canvas is an editor over those scoped orders** and stores nothing
  else. Node positions are laid out on open, not kept.

Owners: names `scidb.store.key_names`; scope store + rule
`scidb.store.key_scope`; chains `scidb.store.key_orders`. Notes:
`docs/claude/name-rules.md`, `docs/claude/tab-scope.md`.

Not done: a "Rename the derived key…" button (the refusal text names the
fix); MATLAB route is untested here (no MATLAB); bundles not rebuilt.
