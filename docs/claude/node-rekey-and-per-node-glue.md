# Node re-keying, wiring claims, and per-node vs per-function edge resolution

*Written 2026-12-10, from `scistack-debug.log` (runs 15:59–16:02). Two bugs
showed up together: a phantom `splitTrialsByGaitCycle_…` node on the main
canvas, and the EMG call's glue getting the XSENS sampling rate. Companion to
`node-identity.md` (§7, §10) and `free-code-glue-nodes.md`.*

---

## 1. Re-keying a hand-placed node

A node dragged onto the canvas gets a short id, `fn__{fn}__{6 chars}` (for
example `…__u22c72`). That id is **outside the function-node id grammar**
(`ids.parse_fn_node_id` returns None). Once the node is run, its dispatch
record makes it the claimant of a history wiring. Then
`node_identity.resolve_identities` gives it a grammar id **once**:

- **Pure decision:** `node_identity.resolve_identities` mints the new id with
  `node_wiring.mint_node_id`. The new id is **random** (allocated, not hashed),
  and the old→new pair goes into `plan.rekeys`.
- **Persist:** `graph_service._resolve_node_identity` does this part.
  - It calls `pipeline_store.rebase_node(old, new)` and
    `layout.rebase_node_positions(old, new)` for each re-key. Together they
    move nodes, config, intent statements, `_node_wiring` rows, edges and
    positions.
  - It writes each `plan.to_record` row with `node_wiring.record(...)`. A
    re-key adds a row `(new, wiring, scope_of(old))`.

Both `build_graph` and `ensure_node_identities` (the Run path) call
`_resolve_node_identity`.

### The race (seen 2026-12-10 15:59:11)

Each build reads the association table, decides, and then writes. Two builds
ran on two threads at once (thread ids 51460 and 58728). Both read the table
before either one wrote, so both planned a re-key of `u22c72`:

| build | minted id | `rebase_node` moved | wrote wiring row |
|---|---|---|---|
| A | `…a7d24de21ce5491f` | everything (nodes 1, configs 1, statements 3, wiring 2, edges 3, positions 1) | `(a7d24de…, fe74dd5…, pipe_f2741…)` |
| B | `…bde3d62ed9fe4205` | **nothing** (all zeros) | `(bde3d62…, fe74dd5…, scope=main)` |

Build B did two things wrong:

- **It wrote a wiring row anyway.** Moving nothing means `u22c72` was already
  gone, so B should have dropped its re-key.
- **That row landed on main.** `scope_of(old)` could not find `u22c72` any
  more and fell back to the root scope, `main`.

From then on `bde3d62…` was a real claimant of wiring `fe74dd5…`. It had no
`_pipeline_nodes` row, so it was drawn as a history-derived node on `main`.
`a7d24de…` claimed the same wiring, which fired the warning "Two or more …
nodes are wired identically". You see the phantom only when `main` is next
refreshed, which in this log was 16:02:07, after an unrelated run.

**Invariant violated:** a re-key must happen at most once per old id. A
re-key that moves nothing must not leave a claim behind.

### What else a re-key can leave behind (seen 2026-12-16)

Both came from running the Best Player browser journey on a slowed browser.

- **A build holding the old id.** Build B read the canvas, waited for A's
  re-key, then carried on with the id A had replaced. Adoption found the step
  "missing" and stored the old id again: the step was drawn twice. Now the
  canvas is read *inside* the identity lock (`graph_service._identity_turn`),
  and `adoption.write` drops any node that has a redirect.
  Tests: `tests/test_pipeline_call_sites.py`, `..._overtaken_by_another_...`
  and `..._id_that_was_replaced`.
- **A panel holding unsaved text.** The sidebar panels were keyed by node id,
  so the permanent id arriving rebuilt the panel and dropped what was being
  typed. Panels that edit a declaration (path input, parameter, glue, function
  code) are now keyed by its **name**. Merge and port panels edit the node, so
  they stay keyed by id.
  Test: `tests/e2e/test_gui_stale_node_edge.py`, `..._typed_while_the_fold_...`.

**Rule:** anything kept across a graph build (an id in memory, React state)
must survive the id changing under it.

---

## 2. Per-node vs per-function edge resolution

`edge_resolver.resolve_function_edges(fn_node_ids=…)` resolves the bindings,
outputs, glue chains and glue extras for a **set** of node ids. It returns one
`ResolvedEdges`, with a single slot per parameter:

- `glue_chains[param]`
- `glue_extras[param][glue_name][arg]`

If the set contains two nodes of the same function, their entries merge, and
for the glue extras **the last node wins**.

Almost every caller passes `{node_id}`. Examples:

- `execution_service.derive_target_for_node`
- `execution_service` (two other call sites)
- `graph_service` (per node)
- `custom_plot_service`

The **MATLAB command service** was the exception (as of 2026-12-10). Its
`_fn_node_ids(function_name, …)` collects **every** node with that function's
label. Every MATLAB collector goes through `_resolve_matlab_wiring`, which uses
that set:

- `_collect_variable_inputs`
- `_collect_sweep_params`
- `_collect_declared_names`
- `_collect_glue_chains`
- `_collect_edge_path_inputs`
- `infer_manual_fn_param_to_class`
- `infer_manual_fn_output_types`

So with two `splitTrials…` nodes (EMG with `fs ← delsys_sampling_frequency`,
XSENS with `fs ← xsens_sampling_frequency`), the EMG run was generated with
`fs = 100.0`. The log shows it at 16:01:32.818:
`extra inputs {'fs': 100.0}`. Meanwhile `derive_target_for_node` for the same
node correctly said `delsys_sampling_frequency` (2000).

The per-step loop in `generate_matlab_pipeline_command` has the same exposure,
because it calls the same collectors with `fn_label`.

**Rule:** anything that becomes one call of one node resolves edges with
`fn_node_ids={node_id}`. A function-wide set is never right once a function can
be placed twice.

## 3. Where to look in the log

| question | grep |
|---|---|
| did a node get re-keyed, to what | `re-keying it to`, `re-keyed function node` |
| did a re-key move anything | `rebase_node … -> …: {'nodes': N` |
| who claims a wiring | `now runs as wiring`, `stated_wiring_claims`, `wired identically` |
| what the MATLAB run actually got | `[scidb] [glue] … extra inputs` |
| what the node SHOULD get | `derive_target_for_node(…)` followed by `resolve_function_edges: bindings=…` |

## 4. What was built (2026-12-10)

### Per-node MATLAB wiring (§2)

`matlab_command_service._matlab_node_ids(fn, edges, nodes, node_id)` is the
one place that decides which node ids a MATLAB call reads.

- **With a `node_id`:** it returns `{node_id}`.
- **Without one:** it falls back to the old function-wide set. It logs WARN
  if that set holds more than one node, and INFO otherwise.

`_resolve_matlab_wiring` and every `_collect_*` helper take `node_id`, and so
does `resolve_path_input_params`. Both `generate_matlab_command` and the
per-step loop of `generate_matlab_pipeline_command` pass it in. The
`glue chains` INFO line now names the node and each element's extra inputs.

Tests are in `tests/test_glue_extra_inputs_gui.py::TestOneMatlabCallReadsOneNode`.

### Serialized identity resolution (§1)

`graph_service._resolve_node_identity` takes `_IDENTITY_LOCK`, an `RLock`,
around the read-decide-write. It logs INFO if it waited more than 50 ms. The
body moved to `_resolve_node_identity_unlocked`. The lock is held only for
identity resolution, never for a whole build.

**Backstop:** a re-key whose `rebase_node` and `rebase_node_positions` both
moved nothing logs WARN "moved nothing", and its new id's `to_record` rows are
dropped. This catches races the lock cannot see, such as another process.

**Known leftover:** a build that read `manual_nodes` before the lock can
still draw the old short id for that one response. The next refresh is
correct.

Tests are in `tests/test_pipeline_call_sites.py`:

- `test_concurrent_builds_mint_one_id_for_a_hand_placed_node` (two threads
  and a barrier; it fails on the old code)
- `test_a_re_key_that_moved_nothing_records_no_claim`
- `test_a_hand_placed_node_is_re_keyed_once_by_stale_builds`
