# Plan: schema key order only affects display

*Drafted 2026-12-06. Follows `.claude/plan-structure-from-data.md` (built,
`95aa7c58`). Background: `docs/claude/branched-schema-keys.md` ("Direction").*

## Goal

After this plan, the order you type the schema keys in changes **nothing a record
means and no step's identity**. It only decides display: column order, sorting,
location trees, nesting depth in Plot Studio. That makes a key-order suggestion
from PathInput templates (next plan) safe to re-apply at any time.

Three things depend on order today, and each stage removes one:

| Depends on order | Where | Stage |
|---|---|---|
| A step's iteration level is hashed in dataset order | `compute_invocation_id` (`level:` term), the `__level` version key (record ids), `run_options_label` (`level=a/b`, compared for pins and for which run is current) | A |
| `schema_level` = "the deepest named key in list order", stored per location and used to look locations up | `_schema.schema_level`, `_variables.schema_level`, `get_or_create_schema_id`, `batch_get_or_create_schema_ids`, `_infer_schema_level` | B |
| `distribute=True` targets "the key below the iterated ones" by the tree | `scifor.foreach._distribute_target`, `scifor.distribute.resolve_target` (walks tree children) | C |

## Stage A: the iteration level is a set

- **Owner:** a new `scidb.provenance.graph.level_term(level) -> list[str] | None`,
  returning the keys sorted (or None when there is no level). Every identity use
  calls it:
  - `compute_invocation_id`: `level:{canonical_hash(level_term(level))}`;
  - `CallSite.to_config_keys`: `__level = level_term(self.level)` (so record ids
    are order-free too);
  - `run_options_label`: spells `level=` from `level_term`. `run_options_label_matches`
    compares through the same function, so a pin written in the old spelling
    (`level=subject/session`) still matches.
- `_invocation.iteration_level` keeps the dataset-order list for display.
  Anything that hashes it goes through `level_term`.
- **Identity:** a new identity for every step that iterates two or more keys
  whose dataset order is not alphabetical. Those steps re-run once. Single-key
  levels, one-call steps and alphabetically ordered levels are unchanged.
- **Tests:** `test_iteration_level_identity.py` gains "a reorder leaves the
  invocation id unchanged" (run, `change_schema_keys` to swap two iterated keys,
  re-run with `skip_computed=True`: nothing runs). Also pin matching with both
  spellings.
- **Logging:** the existing `compute_invocation_id` DEBUG line prints the sorted
  level.

## Stage B: locations are looked up by key set; `schema_level` goes

- `get_or_create_schema_id(key_values)` and `batch_get_or_create_schema_ids`
  look rows up by key values plus "every other key column is NULL". That
  condition already pins the key set, so `schema_level = ?` in the WHERE clause
  is redundant today.
- Drop `_schema.schema_level` and `_variables.schema_level` (beta: no migration).
  Callers stop computing `_infer_schema_level`, which is deleted:
  `db_save.py`, `db_save_batch.py`, `foreach_save.py`, `record_store.py`.
- Readers that showed it switch to the key set:
  - `scidb inspect` (`inspect/api.py`, `render.py`) shows a variable's key set
    (`schema_id_key_set`) and groups locations by key set;
  - `expectation.py` (hidden Expected Locations) reads the variable's key set;
  - `verify.py` and `sciduck.py`'s column checks stop excluding `schema_level`.
- `schema_keys_change`: a reorder still rebuilds the keyed tables in the new
  column order (the column order IS the stored key order, checked on open), but
  `_recompute_schema_levels` is deleted.
- **Identity:** unchanged. Record ids hash key values, never `schema_id` or
  `schema_level`.
- **Tests:** a save at an existing location after a reorder finds its row
  (already in `test_extend_schema_keys.py`; keep it). Plus a save naming the same
  keys in a different kwarg order finds one row. Update tests that select
  `schema_level` from `_schema`.
- **Logging:** `[sciduck] schema id for {keys}: found/new`, at DEBUG.

## Stage C: `distribute` always names its target

- **API:** `for_each(..., distribute="trial")` only. `distribute=True` raises at
  the for_each entry, naming the choices:
  `distribute needs the schema key the pieces are saved at, e.g. distribute="trial"
  (choices here: speed, trial, cycle)`. Choices come from
  `distribute_target_choices`. MATLAB gets the same error from the Python owner.
- **One spelling, one rule:**
  - `scifor.distribute.distribute_option` stays the spelling and still READS
    `True`, because stored rows from before this plan say `distribute=true` and
    must still label and recompute;
  - the refusal lives only in `scifor.foreach._distribute_target` (the entry rule).
- **The rule gets simpler (no tree):**
  - the target is the named key;
  - it must not be iterated, and must not be a column of the returned table
    (carrying it means the rows already have their address: turn distribute off);
  - every other key column the table carries is part of each row's address,
    wherever it sits in the order.
  - Deleted: the tree walk in `resolve_target`, the "carried key below the
    target" refusal, the "several children" ambiguity, and the "top of the schema
    when nothing is iterated" default. A name covers all of them.
- **Readers of a level from a distributed run** (`recorded_schema_keys`,
  `iterated_keys_for_invocations`): drop the target by name. The "True drops the
  deepest key" branch is removed, along with its handling of rows from before
  this plan.
- **GUI:**
  - the Distribute checkbox and "Save pieces at" dropdown become ONE select:
    `off | <key>…`, from `distribute_targets`;
  - a stored `true` (an older node) shows as "choose a key" and the node's badge
    warns. A run refuses with the message above;
  - the duplicate-location remedy's "Number the rows" sends
    `DuplicateLocationError.distribute_target` as the key (still the tree's
    suggestion: only a suggestion, shown in the button text). When it is None,
    the button opens the node's settings at the Distribute select;
  - `set_distribute` refuses `True`;
  - exports write the key (`code_export_service`, `matlab_command_format`).
- **Shared cases:** `distribute-cases.json`: every case states `distribute`. The
  ambiguity and "below the target" cases become "target is a carried column"
  and "carried key anywhere is address". Both language runners read it.
- **Test sweep:** about 230 `distribute=True` call sites in 38 test files
  (Python and MATLAB), changed mechanically to the key each test means. A test
  that relied on the tree picking the key gets the key that was picked.
- **Identity:** unchanged for named runs. No new `distribute=True` runs can be
  made. Old rows keep their ids.
- **Logging:** the INFO `resolve_distribute_target: '<key>' (named; iterated
  [...])` line stays. A refused `True` logs WARN with the node or function name.

## Stage D: key orders are stored data, not column positions (several allowed)

Today the key ORDER is the physical column order of `_schema`, checked on every
open (`sciduck._validate_schema_columns`). After A-C nothing but display reads
it, so it can be data:

- **Table** `_schema_key_order(order_name VARCHAR, scope VARCHAR, position
  INTEGER, key VARCHAR)`, primary key `(order_name, position)`. It's an intent
  table, bundled, written only by the owner below.
  - `order_name`: `"default"` always exists. It is what `dataset_schema_keys`
    returns, and its rows are written by create, `change_schema_keys` and
    `extend_schema_keys`.
  - `scope`: NULL, or a JSON object of planning-key values the order is for
    (`{"task": "10MWT"}`). One preset order per planning group is a scoped row
    set. An unscoped non-default order is a named preset the user picks.
  - An order lists any subset of the keys. Keys it leaves out follow, in the
    default order.
- **Owner:** `scidb.store.key_orders`:
  - `key_order(db, name="default")`;
  - `key_order_for(db, location)`: the scoped order whose scope matches the
    location's planning-key values, else the default;
  - `set_key_order(db, name, keys, scope=None)`, `delete_key_order(db, name)`
    (the default cannot be deleted), `key_orders(db)`.
  - Validation: known keys only, no repeats.
  Exported as `scidb.key_order` / `scidb.set_key_order`.
- **Physical columns stop meaning order:**
  - the open check compares the key SET, not the order;
  - a new key is a plain `ALTER TABLE ... ADD COLUMN` plus default-order rows;
  - a reorder writes rows only, with no table rebuild. `_rebuild_in_key_order`
    is deleted.
  - Insert anywhere, reorder and delete-unused all become metadata-plus-column
    operations.
- **Readers:**
  - every reader of `dataset_schema_keys` gets the default order, unchanged in
    shape;
  - in this plan the per-group orders are read only by the data view's location
    tree and the Coverage/Inventory trees, through `key_order_for`. They group
    by planning key already, so each group shows in its own order. Plot Studio
    and the run paths keep the default.
- **GUI:**
  - the Schema Keys dialog's text box edits the default order;
  - an "Orders" list underneath adds, edits and deletes named or per-group
    orders. A per-group order is chosen from the existing planning-group values
    (from `inventory.strata_of`);
  - rules stay in scidb, and refusals are shown.
- **Identity:** none (display only, after A-C).
- **Tests:**
  - a reorder rewrites no table (row counts and `schema_id`s identical, no DROP
    in the log);
  - opening with the keys in another order succeeds;
  - a scoped order is used for its group and the default elsewhere;
  - deleting the default is refused;
  - the bundle carries the orders.
- **Logging:** `[key_orders] set <name> scope=<scope>: [...]` at INFO, and the
  chosen order per tree at DEBUG.

## What still reads the order after this plan (accepted)

- Display: columns, sorting, location trees, Plot Studio nesting depth.
- No-data defaults from the tree: an empty variable's expected keys
  (`chain(registered level)`), the first step's offered checkboxes, the remedy's
  suggested distribute key. Each is a suggestion the user can change, and none
  is stored as identity.

## Owners (NOTE 4)

| Concept | Owner |
|---|---|
| the iteration level as identity | `graph.level_term` |
| which location a key set and values name | `sciduck.get_or_create_schema_id` (key set + values; no level) |
| a variable's key set | `filters.schema_id_key_set` (unchanged) |
| the distribute option's spelling | `scifor.distribute.distribute_option` (unchanged) |
| valid distribute targets, and the refusal of `True` | `distribute_target_choices`, `scifor.foreach._distribute_target` |

## Order of work

A, then B, then C, then D. Each is committed on its own with its tests. A and B
are small and independent; C is the big sweep; D needs A-C (order must already be
display-only). Docs: `branched-schema-keys.md`,
`iteration-level-identity.md`, `distribute-vs-spread.md`,
`gui-run-options-flow.md`, `schema-hierarchy-contiguity.md`.

## Next plan (not here)

`suggest_key_order(db)` from PathInput templates (folder depth, then left to
right; conflicts shown, never voted). Keys no template names go at the BOTTOM
by default (user decision 2026-12-06): `cycle` is in no template like
`{subject}/{trial}.ext` because one file holds many cycles, so it is finer than
every templated key. Among themselves they keep the default order.
Plus a "Suggest order from PathInputs" button in the Schema Keys dialog. After this plan, applying it costs no re-runs.

## Status

- **A (built, `3e3360e0`)**: `graph.level_term`. Tests: `test_iteration_level_identity.py::TestOrderFree`,
  `test_reordering_the_keys_does_not_rerun_a_step`. One plotdb test updated for the
  sorted label.
- **B (built, `a54b36a9`)**: locations by key set; `_schema.schema_level` and
  `_variables.schema_level` dropped (an old database drops them on open and its
  variable views are re-created). `scidb inspect` shows key sets
  (`subject/session`). Expected Locations: a registered variable with no records
  expects nothing (an unknown one still raises). Tests:
  `test_sciduck.py::TestKeySetLookup`, `test_a_database_made_before_opens_and_loses_schema_level`.
  Not done: a bundle exported before B still carries `schema_level` columns.
- **C (built)**: `distribute=True` is refused by `for_each` (both languages)
  and by `layout_service.set_distribute`, naming the choices; a stored `True`
  still labels and recomputes. `resolve_target` takes the named key: the table
  must not carry it; carried = its non-iterated key columns. GUI: one
  Distribute select (off / key; an old `true` reads "choose a key" and badges
  amber); the duplicate popup's button names its key. MATLAB tests rewritten
  with keys (not run here: no MATLAB); Python call sites rewritten from a
  recorded run of what `True` resolved to. Tests:
  `test_distribute_named_target.py::test_true_is_refused_naming_the_choices`,
  `test_distribute_cases.py::test_a_named_target_does_not_move_when_carried_columns_differ`,
  `test_distribute_option.py::test_set_distribute_refuses_true`.
- **D (built)**: `_schema_key_order` owned by `scidb/store/key_orders.py`;
  exported `scidb.key_order(s)`, `key_order_for`, `set_key_order`,
  `delete_key_order`. The open check compares key SETS; the stored default
  order and tree win on open (same key set in another order or with other
  parents is accepted, INFO log). A reorder writes order rows only
  (`_rebuild_in_key_order` deleted). Renames follow into orders and scopes.
  Data view: `orders` + `location_orders`, GUI `buildRows` nests each location
  in its order. Schema Keys dialog: "Key orders (display)" section. Not done:
  orders are not bundled (an import writes the default); Coverage/Inventory,
  Plot Studio and runs use the default. Doc: docs/claude/key-orders.md.
