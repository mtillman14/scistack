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
- A submodule canvas has its own scope id (`intent_store.scope_of_node`).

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
