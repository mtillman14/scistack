# Plan: the Schema Keys dialog is the canvas

*Drafted 2026-12-15. Status: built 2026-12-15 with roles option A (every key's
role can still be set by hand). Not run here: the Python tests
(`scistack-gui/tests/test_schema_drawing_api.py`), the regeneration of
`api-schema.json` / `api-types.ts`, and the dialog in a browser. The old
`save_key_chains` handler was removed (one owner of the canvas save).*

## Goal

The header's "Schema keys…" dialog opens straight onto the key DAG. The keys
text box, the "Key roles" dropdown wall and the "Key orders (display)" list
go. Keys are added, renamed, removed and rearranged on the canvas; scidb still
decides what a dataset that holds data allows, and its refusal is shown as
sent. Below the canvas: the ordered path from the origin key to the selected
key.

## What the drawing means (one owner each; the canvas stores nothing)

| Drawn | Means | Owner (unchanged) |
|---|---|---|
| a node | a schema key | `scidb.store.schema_keys_change` |
| left-to-right order of the drawing (topological, ties by the current order) | the default key order | `key_orders` (`default`) |
| a fork with NO condition (`brand → category`, `brand → location`) | declared branches (the tree) | `schema_tree_store` |
| a fork WITH conditions (`task = ROM`) | scoped orders = key chains | `key_orders` (scoped) |
| node positions | nothing; laid out on open | none |

Today an unconditional fork is reported as a problem and the tree can only be
edited as text. Giving it the tree's meaning is what lets the text box go.
A key with two unconditional parents is refused by scidb, as now.

## Stages

1. **Graph model** (`keyChainGraph.ts`, pure, vitest):
   - `graphOfSchema(orders, branches)`: draw the tree when there are no
     chains (today: only the flat default).
   - `declarationOfGraph(graph, currentOrder)`: the branches / flat list to
     send to `change_schema_keys`, and the renames.
   - `pathsTo(graph, key)`: every origin-to-key path, each with the
     conditions met on the way (for the strip below the canvas).
   - unconditional forks stop being a problem; a mixed fork (some edges
     conditioned, some not) stays one.
2. **Canvas** (`SchemaCanvas.tsx`):
   - every key is always on the canvas; the side key list goes.
   - "+ Add key" (a node with an editable name); double-click a name to
     rename; Backspace removes the key. A key that records name shows a lock
     and keeps its name (scidb's rule; the per-key `used` flag is added to
     `schema_key_proposal` from `emptiness.key_usage`).
   - selected key: `subject → session → task → speed` below the canvas, one
     line per path, with its condition when there is one.
   - selected edge: the condition editor that exists.
3. **One save** (`api/schema.py` handler `save_schema_drawing`, service in
   `schema_keys_service`): keys first (`change_schema_keys`, which reopens the
   database), then the chains in the existing `save_key_chains` transaction,
   then roles. A refusal at the first step writes nothing. Logged per step.
   The "Schema keys changed" result page stays.
4. **Dialog** (`SchemaKeysDialog.tsx`): header mode renders the canvas only
   (wider, taller). Kept: the "derived key named like a schema key" fix
   (shows only on a clash) and the remedy mode (a failed node choosing which
   data columns are keys: a different job, unchanged). Removed from the
   dialog: `KeyRoles`, `KeyOrders`, `SuggestPanel`.
5. **Tests and docs**: `keyChainGraph.test.ts` (new translations),
   `test_key_orders_api.py` / a new `test_schema_drawing_api.py` (save order,
   refusal writes nothing), the e2e journeys that click "Key roles" or the
   text box, `docs/claude/tab-scope.md`, `key-orders.md`, `planning-keys.md`,
   `changing-schema-keys.md`. Rebuild the bundles.

## What is lost from the dialog (still in scidb / Python)

- Named presets (unscoped orders): `scidb.set_key_order`.
- "Suggest from PathInputs": `scidb.suggest_key_orders`. Could come back as
  one canvas button ("Lay out from PathInputs") later.

## Open decision: roles

The structure says one thing for certain: **a key that forks by value is
planning** (each `task` value has its own keys, so it has its own expected
values). Nothing else is in the drawing:

- `subject → session`: "each subject has their own sessions" (planning) and
  "every subject does every session" (crossed) draw the same.
- `speed → trial`: crossed and ragged draw the same.

They cannot be read from the data either: a role says what is EXPECTED, and a
missing recording is exactly the case where the data and the expectation
differ (`key_roles`: "Declared explicitly, always").

- **A (recommended).** Fork-by-value keys are planning, set by the save, not
  by the user. For any other key, the strip below the canvas (where the path
  shows) carries one plain-words choice for the selected key: "Expected
  values of `trial`: the same in every condition / its own set per `trial`
  group / whatever was recorded". The node shows a small tag when it is not
  the default. No wall of dropdowns, no role vocabulary.
- **B.** Give layout a meaning: keys drawn side by side are crossed, keys in
  a line are nested. Nothing is declared, but display order and expectation
  become one drawing (they can disagree: `subject / session / task` display
  with `task` planning), chains through a diamond need a new rule, and it is
  a second, larger change to scidb.
- **C.** No control at all: fork keys planning, everything else crossed,
  ragged only from Python. Trial counts that differ would read as missing.

## Risks

- Python is not installed in this environment: backend tests are written but
  run by the user.
- `change_schema_keys` and the chain save are two writes; ordered so a
  refusal leaves nothing half-written, but not one transaction.
