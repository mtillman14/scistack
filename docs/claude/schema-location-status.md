# What "green" means, and at what granularity

> **GUI superseded 2026-11-20 (GitHub #28):** the GUI's per-location answer is now
> `scidb.provenance.status` (eight states, the step verdict) and the data view;
> see [pipeline-status.md](pipeline-status.md). Since 2026-12-21 the picker
> (`location_states`) reads that same answer, `status.location_status`, and only
> turns it into a tree of four colours.

> Written 2026-09-13, ahead of the schema location picker
> (`.claude/plan-schema-location-picker.md`).
>
> **Status: implemented as `scidb/provenance/locations.py` (`location_states`) the same
> day; tests in `scidb/tests/test_locations.py` are written but have not been
> run.** The batch primitives named in §"Batching is the whole implementation"
> are real functions in `provenance_query.py`: `variant_keys_batch`,
> `current_records_by_schema_batch`, `latest_at_location_batch`,
> `changed_inputs.replaced_inputs_behind`.
>
> Prerequisite reading:
> `archive/bipartite-provenance.md` (the graph these all query),
> `schema-hierarchy-contiguity.md` (what a location *is*).
>
> The system has **three different green/red answers** living in three modules,
> each correct for its own question and none substitutable for another. They were
> written at different times for different callers and nothing states their
> relationship, so this document does. The picker needs a **fourth** granularity
> that did not exist — per (variable, variant, location) — and the point of
> writing this first is that the fourth must be *derived from* the same
> primitives rather than become a fourth opinion.

## The three that exist

| # | Question | Granularity | Answer | Home |
|---|---|---|---|---|
| 1 | Does this pipeline node need running? | per **function** (per call site) | `green` \| `red`, binary | `state.check_node_state` |
| 2 | Is this one output current? | per **(function, schema combo, branch params)** | `up_to_date` \| `stale` \| `missing` | `state.check_combo_state` |
| 3 | Is there data here at all? | per **(variable, schema_id)** | a count | `Inspector.schema_tree` / `_record` counts |

### 1. Node state is binary *on purpose*, and it is about the recipe

`check_node_state` is green iff **every expected invocation is present**, where
the expected set is derived live by `expected_invocations_for_function` — never
persisted (`_for_each_expected` was deleted precisely because a predicted id
that must later equal a separately realized id is a drift hazard).

Consequences that surprise people:

- Editing a function body changes `function_hash`, which changes every expected
  `invocation_id`, so the node goes red **even though every output record is
  still there and still valid**. Red here means "the current recipe has not been
  run on these inputs", not "your data is wrong".
- Grey/partial was removed. A node that ran 19 of 20 subjects is red, the same
  as one that never ran. This is the deliberate trade that makes node state
  cheap and unambiguous, and it is exactly the resolution the picker exists to
  restore — *which* subject, and why.
- A **PathInput-only loader's expected set cannot come from the graph**. With no
  DB input to enumerate, un-run combos leave no trace, so expected == realized
  by construction and the graph alone can never report one partially run. Since
  Stage 1c, `check_node_state` asks the **filesystem** as well
  (`state._discovery_gate`), so the badge a user sees does go red when files on
  disk have never been loaded. The graph's own answer is unchanged and still
  reads green there — the two are deliberately separate, and
  `test_the_graph_alone_still_cannot_see_the_shortfall` pins that.

### 2. Combo state is the per-location answer, and it costs

`check_combo_state(fn, outputs, schema_combo, branch_params)` is the only
existing per-location verdict. It is three-state, and its two halves have very
different characters:

- **`missing`** — `find_record_id` returns nothing for the combo. A pure
  presence test; exact and cheap.
- **`stale`** — either (a) the function's own hash differs from the stored one,
  or (b) `_has_superseded_ancestor` finds an ancestor record_id whose location
  now holds a newer record.

Half (a) is **not trusted for every function**: `trusts_hash = not hasattr(fn,
"hash")` excludes MATLAB proxies, whose hashing pipeline produces false
mismatches (`.claude/defer-function-hash-staleness.md`). Half (b) is a BFS with
per-ancestor DB round trips — correct, and unusable per-location across a study
(the N+1 rule in `batched-provenance-hot-paths`).

### 3. Record counts answer a different question entirely

`schema_tree` counts `_record` rows per `schema_id` across **all** variables and
**all** variants, excluding `excluded` rows. It answers "is this location
populated", which is not "is my variable correct here". It is listed because its
*tree-building* is reusable even though its *numbers* are not.

## The fourth: per (variable, variant, location)

This is what a scientist actually asks — "is `FilteredEMG`, as produced by the
variant I am looking at, good at subject 03 trial 7?" — and no existing call
signature expresses it. `check_combo_state` comes closest but is keyed on the
*function*, takes one combo, and knows nothing about a plotting-layer variant
selection.

### The four states, and why exactly these

| state | means | data view states |
|---|---|---|
| **green** | data here for this variant | ✓ present, ⚠ warning |
| **amber** | data here, but its step should run again | ↻ outdated, ✕ failed on a re-run, ○ only some variants run |
| **red** | no data here, and there should be | ∅ missing, ○ not run, ↓ missing input, ＋ new, ✕ failed |
| **grey** | excluded, for every variable or for this one | ⊘ excluded |

- **A function-body edit is amber** (user decision D2, 2026-12-21; until then
  it stayed green). The data view calls it outdated, and one location must not be
  green in one view and outdated in the other. The status owner already leaves
  out functions whose hash can't be trusted (`_Step.trusts_hash`). The version
  used is still shown per location.
- **Grey does not count in the denominator.** An exclusion is a decision the
  user already made and justified; rendering it red would make their own
  bookkeeping read as a permanent defect, and the header verdict would never go
  green again on any real project.

### The denominator

One owner: `scidb.provenance.status.location_status(variable)`, the data view's
column ([planning-keys.md](planning-keys.md) has the rule). It covers planned
locations by key role, exclusions scoped to the variable, files on disk never
loaded, trials saved below the level a step runs at, and data saved by another
function or by hand. `tests/test_picker_agrees_with_data_view.py` holds the two
views together.

- **Paths have no "not recorded" or "all" step.** Such a location is the shorter
  path of its other keys (`subject=S2`), the one form a selection can store.
- **When the plan can't be worked out** (over `MAX_PLANNED`, or an unknown
  level), the locations that hold data are listed with the reason.
- **Not covered:** when two loaders write one variable, only the newest one's
  files on disk are checked.
- Expected / Not expected marks (`expected-locations.md`) are not read here.

Until 2026-12-21 the picker worked this out itself, from each producing
function's expected runs plus `expectation()`. It ignored key roles and
exclusions made for one variable, so it disagreed with the data view.

### Roll-up

A parent's dot is green iff no descendant is amber or red; its counts are
`green / (green + amber + red)` over all leaves beneath it, grey excluded. A
parent with **zero** non-grey descendants is grey itself, not green — green with
an empty denominator says "all of nothing is fine", which is not an answer. It is the
one arithmetic mistake that would make the header verdict meaningless.

Non-contiguous saves (`schema_tree`'s NULL-key path handling) put a
`speed`-keyed node directly under `subject`, as a sibling of `timepoint` nodes.
The tree carries `key` as well as `value` per node for exactly this reason;
rows must render the key name, not just the value, or two different dimensions
appear as one list.

## Batching is the whole implementation

Per-location status over a study is a fixed number of batched queries, never a
loop over `check_combo_state` (`status.variable_status`, whose phases are in the
`[timing]` lines). `TestAgreesWithCheckComboState` still checks the result
location for location.

## Where this must live

`scidb`. It is a statement about the provenance graph, and the GUI is one of at
least three callers (the picker, `scidb locations` on the CLI, and `scidb
report`). CLAUDE.md NOTE 3, and the standing invariant from
`observability-api-design.md`: the facade shapes and renders, it does not
compute a second opinion. If a question here cannot be answered from the
primitives, that is a gap in the graph model — not something to patch in a
webview.

## The fifth question: several variables at once

> Added 2026-09-14 with `intersect_location_states`, Stage 2 of
> `.claude/plan-schema-key-picker-and-level-order.md`.

A **function node** has no single variable. It has inputs, and the question it
asks is "where can this run?" — which is the INNER JOIN of its inputs' location
sets. `location_states` cannot answer it at any granularity, because every one
of its four states is scoped to one variable.

`intersect_location_states(variables, …)` runs `location_states` per variable
and merges:

| | |
|---|---|
| **which locations** | those EVERY variable has or should have, joined on the schema keys they share (below). One an input should have but lacks is red; one nothing says it should have is absent. |
| **what state** | the worst across the variables, so green-here-and-red-there reads red. |
| **except grey** | an excluded location stays grey. The exclusion is a decision the user made and justified; reddening it because some variable has no record there argues with them. |
| **`record_id` / `code_version`** | `None`. Several records sit at an intersected location and naming one would be a lie the renderer cannot qualify. |

**Inputs at different levels (2026-12-23).** `Demographics` per `[subject,
session]` and `Distance_6MWT` per `[subject, session, task, minute]` join on
subject and session, and the tree keeps `task` and `minute`: an input without a
key serves every value of it, as in a run (`coarse-level-inputs.md`,
`location-filter-semantics.md`). So `minute=6` can be picked for a run that
iterates `[subject, session, task]`. When several of one variable's locations
cover a joined one, excluded wins, then the best state (a session's record
serves its planned but unsaved trial). Until this date whole locations had to be
equal, so the pane had no `minute` at all. The INFO line names each input's keys
and how many of its locations matched.

An input saved with no schema keys (one table of norms for the whole dataset)
applies to every location. The tree is built from keys, so that location has no
node; its state is `LocationTree.dataset_state`, and the join reads it as the
location `()`. An input with no locations at all does empty the pane, and a note
names it.

Three consequences worth knowing before calling it:

- **Cost is linear in the inputs.** `location_states` measured 9.5 s on a
  419-location variable (2026-09-13), so a four-input node is four of those.
  Per-variable timings are logged (`[timing] intersect_location_states(A ∩ B):
  …`) precisely so "the pane is slow" can be answered with "because of input
  B", rather than guessed at.
- **One variable delegates**, returning `location_states`' own tree rather than
  a wrapper — so a one-input node costs exactly what it used to.
- **The variant applies to every variable.** A per-variable variant selection is
  the plotting layer's question; a node runs on whatever its inputs currently
  are.

Leaves, not parents, are intersected. Intersecting interior nodes as well would
keep a subject whose every trial was dropped — the tree is rebuilt from the
surviving leaves by the same `_build_tree` the single-variable path uses, so
the roll-up rules above hold unchanged.
