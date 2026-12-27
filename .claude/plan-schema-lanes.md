# Plan: schema key lanes

Status: IMPLEMENTED 2026-12-27; approved with D1 (a), D2 (a). Swarm: 1 round, 7 angles.

## The request

Using the same schema keys in several tasks is awkward on the schema canvas: a key can
be drawn once, so chains that share keys get merged and the canvas asks for conditions
at several levels ("cannot be drawn exactly", "group branches here", "Two chains are
for ..."). The user wants to draw lane A, draw lane B, save with no questions, and have
SciStack work out from the saved data which task uses which lane.

Settled with the user: lanes share nodes until they split and stay separate after; two
nodes of one key are the same key (one column, one role, one rename); a lane can be
saved with no task; the matching rule below.

**One change to the user's proposal.** They proposed a condition on the lowest edge that
tells two lanes apart. The label is drawn on exactly that edge, but the tasks are stored on
the lane, so there is one place to edit and no edge can be the wrong one.

Out of this plan: different roles per lane, and matching on hand saves (see the end).

Examples below use two setups: the user's simplified lanes A (`... group, joint, movement`)
and B (`... group, movement`), and the real project, where the second lane is
`... group, func_movement, repetition`.

## Words used here

- **Lane**: one full path of keys, first to last. Today's "key chain" / scoped key order.
- **Waiting lane**: a lane with no task yet.
- **Lane key**: the key whose values are assigned to lanes. For this project: `task`.
- **Key set**: the keys one saved record names.

## What the user will see

Lanes for the real project, after the change:

    subject → session → task ─┬→ trial → cycle                   6MWT, 10MWT
                              ├→ minute                          6MWT
                              ├→ grip_pinch_side                 Grip, Pinch
                              └→ group ─┬→ joint → movement      ROM, MMT
                                        └→ func_movement → repetition   functional_bilateral

| | Before | After |
|---|---|---|
| Opening this schema | three messages, Save blocked | no message |
| Second `movement` | "movement is already a key." | a second `movement` node in the other lane |
| Lane with no task | cannot be saved as a lane | saved, labelled "no task yet" |
| First load of `functional_bilateral` saved per group and movement (lane B waiting) | nothing | run output: `task = functional_bilateral now uses the lane subject / session / task / group / movement` |
| Changing a lane's tasks | find the right edge(s) | click anywhere in the lane's own part, edit one "Tasks" box |

**Drawing a second copy of a key.** Dragging from `group` to a `movement` that already
follows `joint` makes a second `movement` after `group` (lanes never rejoin). "Add key"
with an existing name also adds a copy.

**Labelled or unlabelled lanes** (wording settled with the user). A fork with no condition
means "declared branches" today: every path applies to all data (each brand has items AND
people). One control above the canvas says which is meant: **Lanes are labelled by:
[task ▾]**, with **"nothing (unlabelled lanes)"** as a choice. "No task yet" is a labelled
lane waiting for data; an unlabelled lane never gets a label. A schema stored with branches
opens on "nothing" and behaves as today: a key cannot be in two unlabelled lanes, and the
canvas then suggests choosing a label key. Python and the docs keep the word "branches".
Switching a schema that has labelled lanes to "nothing" says, before saving, which lanes
will be deleted.

## The matching rule

For each distinct key set a task's LIVE records name (cleared, deleted, replaced and
excluded records do not count):

1. One of the task's lanes includes all those keys: do nothing.
2. Else exactly one lane has exactly those keys, or, failing that, exactly one lane
   includes them all: add the task to that lane.
3. Else assign nothing. The run output says why: "fits 2 lanes, so it waits for data
   that tells them apart", or "no lane has the keys ...".

A task may be in several lanes (6MWT is in two). A task is never removed or moved. A
record that names no task is skipped.

| Case | Result |
|---|---|
| ROM at group, joint, movement; ROM in A | nothing |
| functional_bilateral at group, movement; B waiting | added to B (exact), though A includes those keys |
| functional_bilateral at task only (today's real state) | fits every lane: waits |
| ROM mean at group, movement; ROM in A | nothing: A includes them |
| 6MWT at minute, already in the trial/cycle lane | also added to the minute lane |
| two lanes with the same keys in another order | waits; the user can type the task |
| STS at trial | added to the trial/cycle lane (only one includes trial) |

**Live records only is essential.** `_schema` in the real database still lists 26 6MWT
locations at group/joint/movement with no live record. Matching on `_schema` would put
6MWT in the ROM lane.

## Design

### Storage: no new table

`_schema_key_order.scope` already holds a lane's tasks: `{"task": ["ROM", "MMT"]}`. A
waiting lane is `{"task": []}`. It names the lane key, matches no location, and is
distinct from a named display order (scope NULL). `_scope_text` must stop dropping an
empty list. Renames and key deletion already follow the scope's key names.

### Owners

| Concept | Owner |
|---|---|
| lanes, the matching rule, the default lane key | `scidb.store.key_orders` |
| the live key sets per task (one SQL query) | `scidb.store.key_scope`, beside `current_records_within` |
| when matching runs | `foreach_save._save_results` (Python and MATLAB), `save_schema_drawing` |
| drawing ↔ lanes | `keyChainGraph.ts`: translation only, no matching |

- `fit(key_set, lanes, held)`: the pure rule above.
- `assign_lanes(db, types=None)`: read lanes; none: return. Read live key sets (a run
  passes its output variables, a drawing save passes none = all), apply `fit`, write.
- `lane_key(db)`: the key existing lanes use; else the key most tabs' "Within" uses; else
  None, and the canvas starts on "nothing".
- `_order_for` (Data view nesting): among the lanes matching a row's task, one that
  includes all the row's keys wins; then the most specific scope, as today. So a 6MWT
  `minute` row and a 6MWT `trial` row each nest in their own lane.
- `chain_for` keeps its rule (a task's lanes add up; no lane and no data: every key is
  offered). Only its data half changes, to live records (Risk 2).
- `stated_values` skips an empty task list.

### In a run

After the save has committed, in its own transaction, inside try/except: a failure is a
WARN and never touches the saved data. Skipped when the run saved nothing or the
database is read-only. The write re-reads the lane inside its transaction, so a GUI and
a MATLAB session cannot overwrite each other's assignment.

### The canvas

- A drawing node has its own id and a key; several nodes may have one key. Lanes are
  drawn as a tree: shared first keys once, then one path per lane.
- Tasks belong to a LANE, not an edge. The label shows on the first connection only that
  lane uses. Shared connections have no condition to fill in.
- Rename, role and "remove key" act on the key (every copy). "Remove from this lane"
  removes one copy.
- A lane that is the start of another lane gets its own last node, so every stored set
  of lanes can be drawn.
- `savePlan` pairs drawn and stored lanes by their KEYS, not their tasks, so an
  assignment made while the dialog was open is not overwritten by an untouched lane.
- Still refused: a key twice in one lane, a loop, two identical lanes. In "nothing" mode,
  a key with two parents (scifor's rule).

## Stages

1. **scidb, rule and storage.** `key_orders`: empty scope lists, `fit`, `assign_lanes`,
   `lane_key`, `_order_for`; `key_scope`: live key sets; exports. Cases in
   `docs/claude/lane-match-cases.json`.
2. **scidb, run.** The call in `_save_results`, and the run-output lines.
3. **GUI backend.** `save_schema_drawing` accepts waiting lanes, then calls `assign_lanes`
   (covers "loaded first, drew the lane later"); the dialog's data includes `lane_key`.
4. **Canvas.** Rewrite the graph model in `keyChainGraph.ts`; `SchemaCanvas.tsx`: copies,
   lane strip, "Lanes are labelled by" control.
5. **Docs and bundles.** `key-orders.md`, `tab-scope.md`, `branched-schema-keys.md`; rebuild
   the standalone and webview bundles; one browser journey.

Stages 1-3 are usable without 4 (from Python).

## What gets deleted

- `keyChainGraph.ts`: `drawsExactly`, conditions on edges and their merging in
  `graphOfChains`, the problems "branches here", "nothing says which values this chain is
  for", "Two chains are for", "its conditions ... allow no value".
- `SchemaCanvas.tsx`: the "cannot be drawn exactly" warning and the per-edge condition editor.
- **Lost:** typing a condition on a key other than the lane key. A stored one (made with
  `scidb.set_key_order`) is kept and shown, not editable here.

### What each old canvas check caught, and what answers it now

| Old message | Caught | Now |
|---|---|---|
| "cannot be drawn exactly" | stored lanes the one-node-per-key drawing would change | cannot happen: every stored set of lanes has a drawing. Test: draw, read back, compare |
| "X branches here, so say which values" | a branch with no task | a waiting lane, labelled |
| "nothing says which values this chain is for" | a whole path with no task | the same |
| "Two chains are for task = ROM" | one task in two lanes | allowed: 6MWT already is |
| "its conditions on task allow no value" | conditions on two edges that cancel out | cannot happen: one task list per lane |
| (none) | two lanes with the same keys in the same order | new: refused, "these two lanes are the same" |

Before the old functions are deleted, a test runs old and new on the same stored orders
(the real five, and every case in `keyChainGraph.test.ts`) and compares the lanes read back.

## Logging

- INFO `[lanes] task = functional_bilateral now uses the lane <keys> (saved: <key set>, exact)`
- INFO `[lanes] task = X saved at <key set>: fits N lanes, waiting` / `no lane has these keys`
- DEBUG `[lanes] assign_lanes(types=...): N lane(s) (M waiting), K key set(s), W written in T ms`
- WARN `[lanes] not matched, the saved data is unaffected: <error>`
- Browser console: `[SchemaCanvas] drawn: N nodes for K keys, L lane(s), M waiting`

## Tests (targeted)

New:
- `scidb/tests/test_schema_lanes.py`: every row of `lane-match-cases.json`; a waiting lane
  round-trips and is not a named order; the user's workflow (save A and B with no task,
  load and distribute, B is assigned); a cleared record is not matched (the 26 leftovers);
  a failing match leaves the run's data saved; a read-only database; Data view nesting for
  a task in two lanes.
- `keyChainGraph.test.ts`: the user's five stored lanes draw and read back unchanged with no
  problems; ROM/functional_bilateral with two `movement` nodes; a lane that starts another;
  an untouched waiting lane writes nothing. Replaces the tests at :23, :126, :133, :174.
- `scistack-gui/tests/test_schema_drawing_api.py`: a waiting lane saves; a lane drawn after
  its data is assigned on save.
- e2e `test_schema_lanes_journey.py`: draw two lanes, save, load, reopen, see the task.

Existing files to run: `test_key_orders.py`, `test_key_chain.py`, `test_key_scope.py`,
`test_append_only_bookkeeping.py`, `test_key_order_suggest.py`, `test_key_orders_api.py`,
`test_key_scope_api.py`, e2e `test_ragged_shared_journey.py`.

CI tripwires: `tools/guard_tests.py`; scidb boundary / `SUPPORTED_MODULES` (new exports);
raw-lineage-SQL guard (the live query); get_pipeline statement budget (87; no new reads
there); bundle freshness; generated API types.

## Risks

1. **Two owners?** No. The canvas stops judging tasks; scidb alone matches. Tasks sit in
   one place (the lane) instead of on several edges.
2. **History leaking in?** The reason matching uses live records, with a test.
   `keys_named_within` (which keys a tab offers) reads `_schema` and has this same flaw
   today: a 6MWT tab may be offered `group`. Stage 1 switches it to the same live query.
3. **Simplest version?** Working lanes out on every read, storing nothing, is less code but
   lets one odd file move a task silently. Rejected with the user.
4. **Database or Python?** One SQL query for key sets (94 ms on the real database for all
   47+ variables; a run asks only for its outputs). The rule is a few subset checks.
5. **New bug classes.** (a) A partial fit can assign a task the user did not expect (STS →
   trial/cycle); it only adds offered keys and is said in the run output. (b) Two nodes with
   one key: every canvas action must say whether it is about the key or the copy.
6. **Data at risk?** No. A lane decides offered level checkboxes and row nesting only; no
   record, hash or status reads it.
7. **Layer.** Rule, storage and trigger in scidb; only drawing in the GUI.

## Not in this plan

- Different roles per lane for one key (settled: one role).
- Matching on a hand save (`Var.save()`): a loop of saves would run it each time. The next
  save of the drawing picks that data up. A re-run where everything is already up to date
  saves nothing, so it does not match either.
- Removing the unused key-order suggestions and named display orders. Separate cleanup.
- A browser editor for conditions on several keys at once.

## Decisions

**D1. How is the lane key chosen?**
- **(a) Recommended:** SciStack picks it (existing lanes, else the tabs' "Within"), shown in
  the "Lanes are labelled by" control and changeable. For this project it is `task`, no question asked.
- (b) Always the last key before the split. No control, but for lanes A and B alone it
  would pick `group`, which is wrong.

**D2. You take a task off a lane, then a later run saves data that fits only that lane.**
- **(a) Recommended:** it is added again, and the run output says so. The data really uses
  that lane, and nothing extra has to be remembered.
- (b) SciStack remembers your removal and never adds it back. More to store, and a place
  to undo it is needed.

## Ideas considered

| # | Angle | Idea | Verdict |
|---|---|---|---|
| 1 | Logging/tests | One log line per lane decision | Kept; "fits several" is INFO, not WARN: shallow data is normal |
| 2 | Logging/tests | The rule as a shared cases file | Kept |
| 3 | Logging/tests | Replace the tests that pin the old canvas rule | Kept |
| 4 | Architecture | Lanes and matching in `key_orders` | Kept |
| 5 | Architecture | Match inside the save's transaction | Changed: right moment, but after the commit; a lane must not undo a save |
| 6 | Architecture | The GUI stops judging matches | Kept for tasks; it still refuses identical lanes and loops |
| 7 | Reuse | Keep `_schema_key_order`; mark waiting lanes | Kept; the mark is `{"task": []}`, no new column |
| 8 | Reuse | One key-set function; take run key sets from the save plan | Part kept: one live query for runs and drawings. Merging `inspect/api.py`'s copy is unrelated |
| 9 | Reuse | Reuse "most specific wins" for "exact beats partial" | Dropped: that ranks how many keys a scope names, not how keys fit a lane |
| 10 | Security | Lane step can never fail or undo a run | Kept |
| 11 | Security | Never write a task value that comes from data | Dropped: that is the feature. Values go in as bound JSON text, never SQL; key names are checked against the schema |
| 12 | Security | Re-check inside the transaction; skip read-only | Kept |
| 13 | Performance | Judge distinct key sets, not records | Kept |
| 14 | Performance | No cost when nothing was saved or no lanes exist | Kept |
| 15 | Performance | Do not call `keys_named_within` from matching | Kept; it also counts dead locations |
| 16 | UX | Say whether a plain fork is branches or lanes; show "no task yet" | Kept as the "Lanes are labelled by" control and lane label |
| 17 | UX | Draw lane B into the existing `movement` node, no copy | Dropped: the user chose separate lanes |
| 18 | UX | Per-lane task list and a "not this lane" action | Task list kept; the action is editing that list (D2) |
| 19 | Simplicity | Tasks belong to the lane; drop edge conditions | Kept: removes the multi-level conditions entirely |
| 20 | Simplicity | Remove suggestions and named orders first | Dropped here: public API, unrelated |
| 21 | Simplicity | One rule for `_order_for`, `chain_for` and matching | Part kept: `_order_for` uses the fit. `chain_for` adding lanes up is right for a task in two lanes |
