# PathInput key-order suggestions

How scistack suggests a schema key order from the PathInput templates that load
the data, one order for the whole dataset and one per planning group. Plan:
`.claude/plan-suggest-key-order.md`. Stored orders themselves (the table, the
default, scoped orders): `docs/claude/key-orders.md`.

Key order is display only (`.claude/plan-order-free-keys.md` A-D): it decides
how rows nest and sort, never what a record means or a step's identity. So a
suggestion costs nothing to apply or undo: no table is rewritten, nothing
re-runs.

## Owners

| Concept | Owner |
|---|---|
| The ordering rule | `scidb.store.key_order_suggest.suggest_order` (pure) |
| Which templates, which groups | `scidb.store.key_order_suggest.suggest_key_orders` |
| Storing what the user ticked or edited | `scidb.store.key_order_suggest.apply_key_order_suggestion` |
| PathInputs declared but never run | GUI: `schema_keys_service._declared_templates` (registry) |
| Panel rows, ticks, apply body | GUI: `frontend/src/components/keyOrderSuggestion.ts` |

The GUI decides nothing about order. It renders scidb's reply and sends back
what is in the rows.

## The rule (`suggest_order`)

1. **Rank within a template**: folder depth, then left to right within a
   segment (`/` or `\`). For `{subject}/{session}/{task}_{trial}.csv` the order
   is subject, session, task, trial. A repeated placeholder counts once, at
   its first place. Format specs (`{trial:02d}`) are fine.
2. **Pairs**: each template gives "a before b" for every two of its
   placeholders that are schema keys. Placeholders that are not schema keys
   are reported in `unknown_placeholders` and not placed.
3. **Conflicts are shown, never voted on.** If any template says a < b and
   another says b < a, the pair is a `templates` conflict (`a_first` and
   `b_first` name the templates on each side). The pair then keeps the current
   default order. Pairs the templates agree on still count.
4. **Bottom**: keys no template names go last, in default order (`unnamed`).
   `cycle` is in no `{subject}/{trial}.ext` because one file holds many cycles,
   so it is finer than every templated key.
5. **Top**: planning keys no template names go first (`top`). They are
   constant across a group's files (a literal folder, or
   `for_each(task=["10MWT"])`), so they are the coarsest key there. In a scoped
   suggestion the scope's own keys always lead, even when a template names
   them.
6. **Tree (default only)**: the default must keep parents before children
   (`SchemaTree.from_parents`). Tree edges always win. A template pair against
   the tree is a `tree` conflict ("the tree puts subject above task"). Scoped
   orders are display presets and are not held to the tree.
7. **Ties** (no edge either way) keep the current default order, so a
   suggestion never shuffles keys it knows nothing about. The sort is Kahn's,
   picking `(band: top / middle / bottom, default position)`. A cycle (template
   pairs chaining against the tree) is broken at its lowest key and reported
   as `cycle`.

Return shape:

```python
{"order": [...], "conflicts": [{"a", "b", "kind", "a_first", "b_first"}],
 "top": [...], "unnamed": [...], "unknown_placeholders": {label: [...]},
 "sources": [labels]}
```

## Templates and groups (`suggest_key_orders`)

- **Recorded PathInputs**: every invocation's PathInput inputs
  (`provenance.query.invocation_edges_batch`, which sees through glue). Each
  spec is parsed by `provenance.graph.parse_path_input_spec`. A spec stored
  with only its name takes its template from `extra_templates` by name, or is
  skipped (DEBUG).
- **Groups**: for each recorded PathInput, the planning-key values of the
  locations its calls SAVED at, projected onto the planning keys its template
  does NOT name.
  - A key the template names varies across its files, so it is not what
    makes a group. Without this, a planning `subject` would make one group
    per subject x task.
  - A PathInput that saved under two groups counts toward both.
  - One that names every planning key contributes to the default only.
- **Declared only** (`extra_templates`, from the GUI registry; an `EachOf` is
  one template per alternative, labelled `Name#1`, `Name#2`): no group is
  known, so they count toward the default only (`declared_only`).
- **The default** hears every template; each group hears its own.

Return shape:

```python
{"default": suggestion,
 "groups": [{"scope": {"task": "10MWT"}, "name": "task=10MWT",
             "suggestion": suggestion, "stored": [...] | None,
             "same_as_default": bool}],
 "planning_keys": [...], "declared_only": [...]}
```

`stored` is the order already saved under the group's auto name, completed
with the default's other keys.

## Worked example

Keys `subject, task, speed, trial`; `task` is a planning key.

- `TenMWT = "{subject}/{speed}/{trial}.txt"` run with `task=["10MWT"]`
- `SixMWT = "{subject}/{trial}.txt"` run with `task=["6MWT"]`

| | Suggested order | Why |
|---|---|---|
| `task=10MWT` | task, subject, speed, trial | scope first; then the template |
| `task=6MWT` | task, subject, trial, speed | speed is named by no 6MWT template, so it goes last |
| default | subject, task, speed, trial | `task` would lead (an unnamed planning key), but the linear tree keeps `subject` above it |

To get `task` first in the default too, re-parent in the key list
(`task` as the root) and suggest again.

## Applying (`apply_key_order_suggestion(db, default=, groups=)`)

Applying stores what the user left in each ticked row. That may be the
suggestion or an edit of it.

- **Groups** (`[{scope, keys}]`) go through `key_orders.set_key_order` under
  `auto_order_name(scope)` (`task=10MWT`).
  - Applying again replaces those orders. An order the user named themselves
    is never touched.
  - The rules are `set_key_order`'s: known keys, no repeats. An order may list
    a subset of the keys.
- **The default** must list every key once and respect the tree; otherwise it
  is refused with `KeyOrderRefused`, and nothing is stored.
  - It is applied last, through `change_schema_keys`, which writes only the
    order rows and **closes the database**. `closed` in the result says so;
    the GUI service reopens it.
  - A default equal to the current one is skipped.

## GUI

Schema Keys dialog, "Key orders (display)", **Suggest from PathInputs**:

- **Rows**: one for the default, then one per group. Each row shows its
  current or stored order ("now: ...") and an editable order: a text field
  (comma or `/` separated) plus ↑/↓ per key.
- **Row details**:
  - `from:` the templates it came from;
  - which keys were placed first and which last;
  - unknown placeholders;
  - conflicts, in amber.
- **Starting ticks** (`pickRows`): a row starts ticked only when applying it
  changes something and overwrites no edit.
  - The default is unticked when it equals the current order.
  - A group is unticked when it is `same_as_default`, already stored, or
    stored with a different order ("stored order differs (edited?)").
- **Apply selected** sends `applyBody(rows)`. A refusal is shown as scidb
  wrote it. A changed default fires `SCHEMA_KEYS_CHANGED_EVENT`.
- **Handlers**: `suggest_key_orders` (GET) and `apply_key_order_suggestion`
  (POST), both at `/api/project/schema-keys/order-suggestion`.

## Logging

- `[key_order_suggest]` at INFO:
  - template and group counts, and the final orders;
  - each conflict;
  - `applied default=... groups=[...]`;
  - refusals, at WARN.
- Each template's ranked keys at DEBUG.
- `[schema_keys]` in the GUI service: the number of declared PathInputs, and
  the reopen after a default change.

## Not done

- Suggesting the tree (parents) from templates. Folder nesting is evidence of
  order, not of a 1:many relationship.
- Re-suggesting automatically when a PathInput is added.
- Orders are not bundled (`docs/claude/key-orders.md`).

## Tests

- `scidb/tests/test_key_order_suggest.py`:
  - the rule: rank, bottom, top, conflicts, tree, scope, unknown
    placeholders;
  - groups from recorded runs, declared-only templates, stored orders;
  - applying: auto names, edits, refusals, no table rewritten, no re-run.
- `scistack-gui/tests/test_key_orders_api.py`: suggest → apply an edited
  group → refuse a bad default.
- `scistack-gui/frontend/src/components/keyOrderSuggestion.test.ts`:
  starting ticks, apply body, parse/move, conflict lines.
