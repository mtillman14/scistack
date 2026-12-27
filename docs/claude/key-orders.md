# Stored key orders

Since 2026-12-06 (`.claude/plan-order-free-keys.md` stage D) the order of the
schema keys is **data**, not the physical column order of `_schema`. After
stages A-C nothing a record means and no step's identity depends on it: it
decides display only (columns, sorting, location trees, nesting depth).

## The table and its owner

`_schema_key_order(order_name, scope, position, key)`, owned by
`scidb.store.key_orders` (every rule lives there):

| order | scope | meaning |
|---|---|---|
| `default` | NULL | the dataset's key list: `DatabaseManager.dataset_schema_keys` |
| any name | JSON of planning-key values, e.g. `{"task": "10MWT"}` | how that planning group shows: a **lane** (docs/claude/tab-scope.md §3) |
| any name | JSON with no value, `{"task": []}` | a lane waiting for a task's data |
| any name | NULL | a named preset |

- An order may list a subset of keys; the rest follow in the default order
  (`complete`).
- Refused (`KeyOrderRefused`, a `ValueError`): unknown keys, repeats, an empty
  name or list, a scope naming a non-key, setting or deleting `default`.
- `default` is written by creation, `change_schema_keys` and
  `extend_schema_keys` (`write_default`), and from the declared list on the
  first writable open of a database that has none. Renames follow into every
  order and scope (`rename_keys`); a deleted key leaves the presets, and a
  scoped order whose scope names it is removed.
- The stored default and tree WIN on open: the same key set declared in
  another order (or with other parents) opens, with an INFO line naming both
  (`schema_tree_store.reconcile`). A different key set is
  `SchemaKeysMismatchError` (`SciDuck._validate_schema_columns` compares sets).

## API

```python
import scidb
scidb.key_order()                                   # the default
scidb.set_key_order("10MWT", ["task", "speed"], scope={"task": "10MWT"})
scidb.key_order_for({"subject": "S1", "task": "10MWT"})  # most specific scope wins
scidb.key_orders()                                  # [{name, scope, keys}], default first
scidb.delete_key_order("10MWT")
```

## Readers

- The data view (`scidb.provenance.data_view`) sends `orders` (distinct, the
  default first) and `location_orders` (an index per row location); the GUI's
  `buildRows` nests each location in its own order.
- Everything else (Coverage/Inventory, Plot Studio, the run paths) still uses
  the default.
- GUI: the schema canvas (docs/claude/tab-scope.md) draws and saves the
  default order and the scoped orders. Named presets (unscoped orders) have
  no GUI since 2026-12-15: use `scidb.set_key_order`. Handlers
  `get_key_orders`, `set_key_order`, `delete_key_order` remain
  (`scistack_gui/api/schema.py`).

## Suggested orders (from PathInput templates)

`scidb.suggest_key_orders()` proposes a default order and one per planning
group from the PathInput templates. The dialog's **Suggest from PathInputs**
panel was removed with the canvas-first dialog (2026-12-15); the handlers and
`keyOrderSuggestion.ts` remain, unused by the GUI. The rule, the groups, the
apply and the GUI panel: docs/claude/key-order-suggestions.md.

## Not done

- Orders are not in a bundle (like `_schema_key_parent`); an import writes the
  default from the manifest's keys.
- Suggesting the tree (parents) from templates.

Tests: `scidb/tests/test_key_orders.py`, `scistack-gui/tests/test_key_orders_api.py`,
`test_extend_schema_keys.py::test_used_keys_can_be_reordered`,
`test_schema_tree_store.py::test_reopening_a_branched_database_with_the_flat_list_keeps_the_stored_tree`,
`dataView.test.ts` ("each location nests in its own key order"),
`scidb/tests/test_key_order_suggest.py`, `keyOrderSuggestion.test.ts`.
