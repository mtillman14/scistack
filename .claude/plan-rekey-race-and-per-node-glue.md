# Plan: re-key race (phantom node) + MATLAB glue resolved per function

Background: `docs/claude/node-rekey-and-per-node-glue.md`. The evidence is in
`scistack-debug.log`, 2026-12-10 15:59:11 to 16:02:07.

---

## Bug 2 (do first — it corrupts data): MATLAB command resolves edges per function

**Root cause.** In `scistack-gui/scistack_gui/services/matlab_command_service.py`,
`_fn_node_ids(function_name, …)` returns every node with that function's
label. `_resolve_matlab_wiring` passes that set to `resolve_function_edges`,
which merges the nodes' bindings and glue extras, and the last one wins. Every
other caller already passes `{node_id}`.

**Fix (one choke point):**
1. **`_resolve_matlab_wiring`:** change it to take `node_id` and resolve with
   `fn_node_ids={node_id}`.
   - Do the same for the two `infer_manual_fn_*` calls in
     `generate_matlab_command`, which currently pass `_fn_node_ids(...)`.
   - Thread `node_id` through `_collect_variable_inputs`,
     `_collect_sweep_params`, `_collect_declared_names`,
     `_collect_glue_chains`, `_collect_edge_path_inputs` and
     `resolve_path_input_params`.
   - Use LSP `findReferences` on each function before changing it.
2. **`generate_matlab_command`:** pass `params["node_id"]`.
   **`generate_matlab_pipeline_command`** (the per-step loop at about lines
   1203–1260): pass the loop's `node_id` instead of `fn_label`.
3. **No `node_id`:** keep the function-wide `_fn_node_ids` only for that case,
   if any caller still reaches it. When it does, log INFO naming the function
   and how many nodes were merged. If several nodes are merged, log WARN: "N
   nodes of '{fn}' merged into one MATLAB call; glue extras from the last one
   win". If `findReferences` shows no caller without a `node_id`, delete
   `_fn_node_ids` instead (grug: fewer paths).
4. **Logging:** add the `fn_node_ids` set to the existing
   `generate_matlab_command: … glue chains` INFO line, so the log shows which
   node the chain came from.

**Tests**: integration, in `scistack-gui/tests/test_glue_extra_inputs_gui.py`,
or in a new `test_matlab_glue_per_node.py` if the fixtures don't fit.
- **Two nodes, two rates:** two nodes of one function. Each feeds the same
  Python glue through `fs`; node A takes `fs` from Parameter `rate_a=2000`,
  node B from `rate_b=100`.
  - `generate_matlab_command(node_id=A)` gives `fs == 2000` in the glue chain.
  - With `node_id=B`, `fs == 100`.
  - Each call's `variable_inputs` holds only that node's own data input.
- **Pipeline command:** the same setup through
  `generate_matlab_pipeline_command`, checking each step's `glue`.
- **Regression for the log case:** the EMG node's chain must not mention
  `xsens_sampling_frequency`.

**Data follow-up (you):** after the fix, re-run
`splitTrialsByGaitCycle_NoMatching_IgnoreExtraGaitEvents` on the FilteredEMG
node. The 16:01 `SegmentedEMG` rows were cut with `fs = 100`, and every
earlier EMG run of this node may have been too: check the
`[scidb] [glue] … extra inputs` line of each earlier run.

---

## Bug 1: two concurrent builds re-key the same node

**Root cause.** `graph_service._resolve_node_identity` reads the
associations, decides, and then writes, with no lock. Two builds on two
threads both planned a re-key of `u22c72`, and each minted a different random
id. The second `rebase_node` moved nothing, but its `to_record` row was still
written, with `scope=main` (the fallback scope for a node that no longer
exists). That row is the phantom node.

**Fix:**
1. **Serialize identity resolution.** Add a module-level
   `_IDENTITY_LOCK = threading.Lock()` in `graph_service`. Hold it in
   `_resolve_node_identity` from reading `node_wiring.associations` /
   `current_wiring_by_node` until the last `node_wiring.record`.
   - `build_graph` and `ensure_node_identities` both go through this function,
     so the lock is the single owner.
   - The second build then re-reads, sees `a7d24de…` as the recorded
     claimant, and plans no re-key.
   - Log DEBUG with how long the lock was waited for. A long wait is worth
     seeing.
2. **Guard, as a backstop against another process or stale caller inputs.**
   Inside the lock, before acting on each `plan.rekeys` entry, check that
   `old` still has a `_pipeline_nodes` row or a `_node_wiring` row.
   - **If it has neither:** skip the rebase, drop every `to_record` row for
     `new`, and log WARN: "re-key {old}→{new} skipped: {old} no longer exists
     (already re-keyed by another build?)".
   - **If it exists but `rebase_node` returns all zeros:** treat it the same
     way and log WARN. A re-key that moved nothing must not leave a claim.
3. **No migration or auto-repair** for the stray `bde3d62…`. Remove it on the
   main canvas yourself; it has no data of its own. If it can't be removed
   through the GUI, I'll give you a one-off Python command to retire its
   `_node_wiring` row.

**Tests** (in `scistack-gui/tests/test_node_identity.py`, as integration tests
against a real DB):
- **Re-key happens once:** hand-place a node with a short id, record a run
  claim for it, then call `_resolve_node_identity` twice with the **same
  pre-captured** `manual_nodes` / `manual_edges`. This is the sequential
  version of the race.
  - Exactly one re-key is logged and performed.
  - `_node_wiring` holds no row for any id other than the first minted one.
  - No node is placed in `main`.
- **Real threads:** the same setup with two threads released by a
  `threading.Barrier`. After both finish, exactly one grammar id exists for
  the node.
- **Guard:** construct a plan whose re-key `old` is absent from the DB, and
  check that nothing is recorded for `new` and that a WARN is logged.

---

## Order and scope

1. Bug 2 (fix and tests). It is a data-correctness bug.
2. Bug 1 (fix and tests).
3. Run `scistack-gui/tests` with `.venv-linux/bin/python -m pytest` and check
   the LSP diagnostics.
4. Update `docs/claude/node-rekey-and-per-node-glue.md` with what was built.

Out of scope: the 16:01 "Two or more … wired identically" warning flow itself.
It reported the ambiguity correctly.
