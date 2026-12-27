# Branched schema keys

Plan: `.claude/plan-branched-schema-keys.md`. Rules as data:
`docs/claude/schema-branch-cases.json` (read by `scifor/tests/test_schema_tree.py`,
`frontend/.../schemaLevelBoxes.test.ts`, `schemaText.test.ts` and
`extension/src/schemaKeysText.test.ts`).

## The one idea

**The tree is a default. The key set is the truth.**

Real datasets branch: `brand > category > item` beside `brand > location > person`.
Two databases would lose lineage, variants and plots across the boundary, so one
database holds both.

- *Truth:* a record's location is the SET of keys it names. Any set is legal,
  including one from two branches (a `Purchase` at brand, category, item,
  location, person). Whether two things combine is always decided by comparing
  key sets, never by the tree.
- *Default:* the tree (`parent_of`) only picks sensible defaults and what to
  offer first: which level checkboxes to show, where `distribute` goes, what an
  empty variable is expected at.

The tree never forbids anything. There is no firewall between branches.

## Branches and lanes

The schema canvas draws both as lanes. A branch is an **unlabelled lane**: it
applies to all data and may not repeat a key of another branch. A lane
labelled by a key (`task = ROM`) is a scoped key order, may repeat keys, and
is not a branch: docs/claude/tab-scope.md §3.

## Declaring it

One list per branch, the same form everywhere:

```python
configure_database("app.duckdb", [
    ["brand", "category", "item"],
    ["brand", "location", "person"],
])
```

```matlab
scidb.configure_database("app.duckdb", {["brand","category","item"], ["brand","location","person"]})
```

A plain list is one branch (what it always was). Where there is one text box
(VS Code prompts, the GUI wizard, `--schema-keys`) commas separate keys and
semicolons separate branches: `brand, category, item; brand, location, person`.

Refused, naming the key: a key with two different parents, a key repeated in a
branch, an empty branch. Keys are ordered by first appearance, so a parent always
precedes its children.

## Owners

| Concept | Owner |
|---|---|
| key ORDER (columns, sort, default nesting) | `dataset_schema_keys`, the flat list, unchanged |
| parents, ancestry, coherence, default level, offered keys | `scifor.schema.SchemaTree` |
| the text form (split / format) | `scifor.parse_schema_text` / `format_schema_text` |
| stored parents | `_schema_key_parent`, via `scidb.store.schema_tree_store` (written only by create, `change_schema_keys`, `extend_schema_keys`) |
| which keys a run iterates | `scidb.run.schema_level` (calls the tree) |
| what key set a variable lives at | `scidb.model.filters.schema_id_key_set` (the keys its records name, nothing added) |
| valid `distribute` targets, the option's spelling | `scifor.distribute.distribute_target_choices`, `distribute_option` |
| which keys are used / unused | `scidb.store.emptiness.key_usage` |
| can A attach to B (plots, stats) | `scistackplotdb.hierarchy.join_kind` (key-set subset) |

`_schema` is still one wide table, a column per key, NULL where a record does not
name the key. No storage change, no identity change. Reopening with a different
tree raises `SchemaKeysMismatchError` naming the keys whose parent differs. A
bundle carries the tree as `project.schema_parents` in its manifest; the table
itself is not bundled (an import's key map could rename a parent out from under
it).

## The rules

`S(x)` is the key set of a variable. A *chain* is a key and its ancestors.

| Rule | Statement |
|---|---|
| broadcast | A attaches to B iff `S(A)` is a subset of `S(B)`. A coarse input's all-NULL key columns are dropped (`[coarse-input]` in the log), so it filters only on keys it names. |
| coherent | A key set is coherent iff it lies on one chain, or is a subset of some bound input's key set. |
| default level | The union of the inputs' key sets if coherent; otherwise the keys EVERY input carries. Item + person inputs default to `[brand]`; adding a Purchase input gives all five. A dataset-level input (no keys) neither adds nor narrows. |
| offered keys | A checkbox is offered iff adding it to each input's key set stays coherent. |
| disabled tick | An offered key whose tick would make the current selection incoherent is disabled, with a reason. |
| code is never refused | `schema_keys=[...]` and explicit key iterables accept any set. |
| distribute target | The single child of the deepest iterated key. Several children: raise, naming them. No child: the old error. In a returned table, the table's own columns pick among several children. |
| empty variable's keys | `chain(registered level)`, not a list prefix. |

## Changing the tree of a dataset that holds data

**A used key keeps its name; everything else can change** (2026-12-06; until
then used keys also kept their parent and position). A NULL in a key column
means "this record does not name this key", and a record's key set is the
truth, so:

- a NEW key changes the meaning of nothing that exists, wherever it goes:
  appended (`extend_schema_keys(db, paths)`) or inserted between used keys
  (`change_schema_keys`);
- ANY key can be re-parented or moved. A move writes the stored default
  order (`_schema_key_order`, docs/claude/key-orders.md) and rewrites no
  table: column order means nothing, and locations are looked up by key set
  (`schema_level` is gone: plan-order-free-keys.md B, D);
- a key no record and no run names can be renamed or deleted
  (`key_usage` says which); a used key cannot.

Identity: record ids, schema ids and stored invocation ids are unchanged
(`test_extend_schema_keys.py`: `test_used_keys_can_be_reordered`,
`test_a_new_key_can_be_inserted_between_used_ones`). A step's iteration
level is a sorted key set (plan-order-free-keys.md A), so a reorder re-runs
nothing.

Opening with the same key SET in another order, or with other parents, is
accepted: the stored order and tree are the dataset's (INFO log;
`schema_tree_store.reconcile`). A different key set is refused.

GUI: the Schema Keys dialog is the schema canvas (docs/claude/tab-scope.md):
a fork with no condition is two branches; scidb's refusal is shown as the
error.

An empty dataset is the case where every key is unused and takes the full
rebuild. Intent rows naming a deleted key (exclusions, expectation marks) block
the delete until removed; they follow a rename. Both calls close the database:
the caller's key list is stale, so reopen it (the GUI reopens itself).

## Where it shows

- **Level checkboxes** (`FunctionSettingsPanel`): rendered from the panel payload's
  `offered` and `disabled`; no rule in the frontend.
- **Plot Studio / Stat Studio**: any key from any branch can be a grouping factor
  of a table that carries it. A factor attaches when its keys are a subset of the
  table's; its nesting depth is its position in the flat key order. Stat covariate
  joins already matched on "every key it names is a column of the rows".
- **Location trees** (picker, coverage, inventory): built from the VARIABLE's own
  populated keys in flat order, so a person-level variable never shows `category`.

## Appending a key to data that exists

Old records leave the new key blank. Where the new key is named by some of a
variable's records, the old ones are **not recorded** at it (`—`): still
processed and expected where they sit, and planned exactly as if the key had
been declared in place ([planning-keys.md](planning-keys.md)).

## Direction (2026-12-06): structure comes from the data

Plan: `.claude/plan-structure-from-data.md`.

The motivating case is datasets where each planning group has its own keys. For
example, with planning keys `subject, session, task`, 10MWT names `speed, trial,
cycle`, 6MWT names `trial, cycle`, and balance names `eyes, shoes, trial`. These are
declared as ONE flat list (the union of keys) plus roles. They can't be declared as
branches: `trial` would need two parents.

- **Decided against declaring structure per group or with several parents.**
  "Sibling keys with a shared child" (balance: `eyes`, `shoes` > `trial`) is what
  *crossed* keys plus a *ragged*/nested key already say. A declared graph would be a
  second owner of structure next to roles, flat order and records.
- **Rule going forward:** where data exists, a record's key set decides. The tree
  answers only no-data questions (an empty variable's expected keys, the `distribute`
  default, the first step's checkboxes).
- **Built (2026-12-06):**
  - A variable's key set is the keys its records name (`schema_id_key_set`).
    The old ancestor padding (left over from the linear "level index") broke
    the broadcast rule: a `{subject, trial}` filter on a `{subject, speed,
    trial}` target was judged the same level, failed coverage, and
    `load(as_df=True, where=)` returned an empty frame
    (`test_where.py::TestFilterSkippingAKey`).
  - A `where=` that cannot apply raises instead of being swallowed into an
    empty frame (`db_load.load_all_as_df`; "no match" is still `NotFoundError`).
  - `for_each(..., distribute="trial")` (Python and MATLAB) states the target,
    past keys the data never names. Identity-bearing like the iteration level:
    a version key `__distribute_to` and a `distribute_to` invocation term
    (ids for `True` unchanged), stored in `_invocation.distribute_to` and read
    back through `graph.distribute_sql`. Label `distribute=trial`. GUI: the
    Distribute select (off or a key), listing `get_schema_level`'s
    `distribute_targets` (`test_distribute_named_target.py`, cases in
    `distribute-cases.json`). Since the same day (`plan-order-free-keys.md`
    stage C) a name is REQUIRED: `distribute=True` is refused.
  - A used key can be re-parented and moved; new keys can be inserted (above).

## Not in the plan (backlog)

- A key with two parents (`parent_of` stays single-valued).
- Iterating the cross product of two branches when no input carries both.
- Joining two branches THROUGH a linking variable without the measure itself
  carrying both.
- ~~A node-and-edge diagram editor for the schema.~~ Built 2026-12-15: the schema canvas.
