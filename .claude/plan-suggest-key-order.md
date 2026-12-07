# Plan: suggest key orders from PathInput templates (per planning group)

Follows `.claude/plan-order-free-keys.md` (A-D built). Key order is display
only and stored as data (`_schema_key_order`: a `default` order plus scoped
orders, one per planning group). Applying an order rewrites no table and
re-runs nothing, so a suggestion is free to try and free to undo.

## Goal

Read the order the keys "naturally" have from the PathInput templates that load
the data, and offer it:

- as the **default** order, from every template;
- as **one scoped order per planning group**, from the templates that loaded
  that group's data, when it differs from the default (10MWT files nested
  `{subject}/{speed}/{trial}.csv`, 6MWT files `{subject}/{trial}.csv`).

The suggestion is only a proposal. The user sees it, its conflicts and where
each part came from, and applies some or all of it.

## The ordering rule (one owner: `scidb.store.key_order_suggest`)

For one template (an `EachOf` is one template per alternative):

1. Split on `/`. A placeholder's **rank** is `(folder depth, position within
   its segment)`: `{subject}/{session}/{task}_{trial}.csv` gives subject <
   session < task < trial.
2. Each template gives **precedence pairs** `a before b` for every two
   placeholders that are schema keys. Placeholders that are not schema keys are
   ignored and reported (`unknown_placeholders`).

Combining templates:

3. **Conflicts are shown, never voted on.** If one template says `a before b`
   and another `b before a`, the pair is a conflict. It names both sides and
   the templates on each, and contributes no edge: the two keys keep their
   current default order relative to each other.
4. The orders come from a topological sort of the remaining edges. Ties (no
   edge either way) go by the current default order, so a suggestion never
   shuffles keys it knows nothing about.
5. **Keys no template names go to the BOTTOM** (user decision 2026-12-06):
   `cycle` is in no template like `{subject}/{trial}.ext` because one file holds
   many cycles, so it is finer than every templated key. Among themselves they
   keep the default order.
6. **Exception, planning keys go to the TOP** (proposed; confirm): a planning
   key that a group's templates don't name is constant across that group's
   files (fixed by a literal folder or by `for_each(task=["10MWT"])`). It is the
   coarsest key there, not the finest. In a scoped order, the scope's own keys
   come first. In the default order, planning keys that no template names come
   first, in default order.
7. **The default must respect the tree** (parents before children:
   `SchemaTree.from_parents`). Tree edges are added and always win. A template
   pair that contradicts the tree is reported as a conflict of kind `tree`
   ("the tree puts `speed` under `task`"). Re-parenting is not suggested;
   that's the Schema Keys text box. Scoped orders are display-only presets
   and are NOT held to the tree.

Pure function, no database:

```python
suggest_order(templates: list[Template], *, default: list[str],
              parent_of: dict | None, planning: list[str],
              scope: dict | None = None) -> OrderSuggestion
# Template = (label, template_text)
# OrderSuggestion = {order, conflicts: [{a, b, kind, a_first: [labels], b_first: [labels]}],
#                    unnamed: [keys placed at the bottom], top: [planning keys placed first],
#                    unknown_placeholders: {label: [names]}, sources: [labels]}
```

## Where the templates and the groups come from

`suggest_key_orders(db, extra_templates=()) -> KeyOrderSuggestions` in
`scidb.store.key_order_suggest`:

- **Recorded PathInputs** (scidb owns this): every stored `__pathinput__`
  spec (`provenance.graph.parse_path_input_spec`, which gives the template),
  and the planning-key values of the locations its consuming invocations
  saved at. One query joins the spec record → its invocations → their output
  records' `_schema` rows, projected onto `planning_keys(db)`. A PathInput
  that loaded 10MWT and 6MWT data counts toward both groups.
- **Declared but never run** (the GUI passes these as `extra_templates`,
  from `registry.code_declared_path_inputs()` and the entities file): no
  group is known, so they count toward the default only. They are listed
  as such.
- A stored spec with only the name (`to_key()`, no template) is skipped
  with a DEBUG line.

The result is `{default: OrderSuggestion, groups: [{scope, suggestion,
stored: list | None, same_as_default: bool}], planning_keys}`. `stored` is the
scoped order already saved under the auto name, if any. A group whose suggestion equals the
default is listed but flagged `same_as_default` (nothing to store). With no
planning keys there are no groups.

## Applying

`apply_key_order_suggestion(db, default: list | None, groups: list[{scope, keys}])`:

1. The scoped orders first, through `set_key_order`. Each is named after its
   scope (`"task=10MWT"`). Applying again replaces an order of that name; an
   order the user named themselves is never touched.
2. Then the default, through `change_schema_keys(db, tree with the new key
   order)`: the same key set with the same parents, so it only writes order
   rows. It closes the database (existing behaviour; the GUI already reopens
   it).

Each step logs at INFO. A refusal (stale suggestion, key changed meanwhile)
comes back as the scidb error text.

## GUI

- Handler `suggest_key_orders` (read) and `apply_key_order_suggestion`
  (write, `notify_dag_updated`, not undoable: applying the previous order is
  the way back). GUI layer: it only collects the declared-but-never-run
  PathInputs and calls scidb.
- Schema Keys dialog, "Key orders" section: a **Suggest from PathInputs**
  button opens a panel:
  - the suggested default beside the current one, with a checkbox;
  - one row per planning group: scope, its currently stored order (if any),
    the suggested order, a checkbox (unticked and greyed when
    `same_as_default`);
  - **every suggested order is editable before applying**: a text field
    pre-filled with the suggestion (comma-separated) plus ↑/↓ per key.
    "Apply selected" sends the field's keys as they stand, so an edited order
    is validated by scidb exactly like a typed one (`set_key_order`;
    `change_schema_keys` for the default, which must still respect the
    tree). The panel adds no rule of its own; a refusal is shown on its row;
  - a group whose STORED order differs from the fresh suggestion (likely
    hand-edited) starts unticked and says "stored order differs (edited?)",
    so re-applying never silently overwrites an edit;
  - conflicts listed under each row in scidb's words ("`speed` before
    `trial` in 10MWT_files; after it in old_layout");
  - keys placed at the bottom or top, and why;
  - **Apply selected**.
- The frontend decides nothing about order; it renders what scidb returns.

## Logging

- `[key_order_suggest] <n> template(s) (<recorded>, <declared>), <g> group(s)`
  at INFO.
- Per template, its pairs at DEBUG.
- Each conflict at INFO.
- The final default and per-group orders at INFO.
- Applying: `[key_order_suggest] applied default=... groups=[...]` at INFO.

## Tests

Pure (`scidb/tests/test_key_order_suggest.py`):

- depth then left-to-right; an `EachOf` is several templates;
- untemplated `cycle` goes last; an untemplated planning key goes first;
- a conflict between two templates is reported with both labels, and the pair
  keeps the default order;
- a template contradicting the tree gives a `tree` conflict, and the default
  still satisfies `SchemaTree.from_parents`;
- the scoped order ignores the tree, and its scope key is first;
- unknown placeholders are reported, not placed.

Database:

- two PathInputs run for task=10MWT and task=6MWT give two groups with
  different orders;
- a PathInput spanning both groups counts in both;
- declared-only templates count toward the default only;
- applying an EDITED order stores the edit, not the suggestion; an edited
  default that breaks the tree is refused with scidb's message;
- the suggestion reports each group's stored order, so the panel can flag
  "stored order differs";
- applying stores `task=10MWT` scoped orders and the default, with no table
  rewritten and no step re-run (`test_reordering_the_keys_does_not_rerun_a_step`
  pattern).

GUI: a handler test (suggest → apply → `get_key_orders`). Frontend: none of
its own (render only).

## Stages

1. **A**: the pure `suggest_order` and its tests.
2. **B**: `suggest_key_orders(db, extra_templates)`, reading recorded specs and
   their groups, with database tests.
3. **C**: `apply_key_order_suggestion`, with tests.
4. **D**: GUI handlers and the dialog panel, with a handler test.
5. **E**: docs (`docs/claude/key-orders.md` gains a "Suggested orders"
   section), then commit and push per stage.

## Status (2026-12-07)

- **A-C (built, `2a71aedd`)**: `scidb.store.key_order_suggest`
  (`suggest_order`, `suggest_key_orders`, `apply_key_order_suggestion`),
  exported from `scidb`. Group scopes are projected onto the planning keys a
  template does not name. Tests: `scidb/tests/test_key_order_suggest.py`
  (18).
- **D (built)**: handlers `suggest_key_orders` / `apply_key_order_suggestion`
  (`api/project.py`, `services/schema_keys_service.py`). The panel is in
  `SchemaKeysDialog.tsx`; the row logic is in `keyOrderSuggestion.ts`
  (+ test). Handler test in `test_key_orders_api.py`.
- **E (built)**: `docs/claude/key-orders.md` "Suggested orders".

## Not in this plan

- Suggesting the TREE (parents) from templates. Parents only pick defaults
  now, and a folder nesting is evidence of order, not of a 1:many
  relationship.
- Applying automatically when a PathInput is added (could come later as a
  "new suggestion available" badge).
- Bundling orders.

## Decisions to confirm

1. Planning keys that a group's templates don't name go to the top (rule 6).
2. The default order respects the tree, and scoped orders don't (rule 7).
3. A group comes from where its data was SAVED (recorded runs), not from
   literal folder names in the template.
4. Auto-named scoped orders (`task=10MWT`) are replaced on re-apply; orders
   the user named are never touched.

All four confirmed by the user (2026-12-07). Added then: suggestions are
editable in the panel before applying (above), and an already-stored order
that differs from the fresh suggestion starts unticked.
