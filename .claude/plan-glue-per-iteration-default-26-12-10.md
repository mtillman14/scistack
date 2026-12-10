# Plan: glue runs per iteration by default (2026-12-10)

## Goal

A glue node should receive the same slice its consuming function receives, one
call per iteration, the way functions already run. Running once on the whole
loaded table becomes the opt-in.

Payoff beyond matching what users expect: the virtual glue record no longer
needs the whole-input-set signature for per-iteration glue. **Adding a trial
then computes only that trial**, where today every glued row gets a new virtual
rid and every downstream result recomputes.

Out of scope (user decision, 2026-12-10):
- Existing projects. No migration and no compatibility shim. A glue saved under
  the old default may recompute or change output. That is accepted.
- MATLAB glue. Not supported today. The MATLAB side only gets the mechanical
  key rename (Stage 1) so the bridge keeps parsing.

## Facts this plan rests on (verified in code)

- `GlueSpec.per_schema_key: bool = False` (`scidb/run/glue.py:175`) is the
  only owner of the default. `bulk_chain` / `per_combo_chain` (`glue.py:977-984`)
  split a chain on it, and `fuse_glue` (`glue.py:~1240`) applies the bulk part to
  the loaded table and leaves the per-combo part for the Step-16 wrapper.
- **The GUI never sets the flag.** `execution_service.py:2461-2490` builds
  `GlueSpec` without it, and `graph_builder.py:3939` hardcodes
  `"per_schema_key": False` for display. Flipping the default flips every GUI
  glue with no GUI change.
- Per-iteration application already works: `test_per_schema_key_glue_runs_on_the_sliced_value`
  (`scidb/tests/test_glue.py:626`). Merge and PerComboLoader inputs already go
  down this path.
- The virtual record is created for **both** modes at the fusion point
  (`glue.py:1337`, `virtual_rid_map`), and **both** fold in
  `input_set_signature` over the whole input set. For per-iteration glue that
  signature protects nothing: the consumer's own invocation already binds its
  slice's rids, so a grown slice already changes its `invocation_id`.
- `chain_hash` (`glue.py:430`) hashes `name:hash` only. **The mode is not part
  of identity today**, so toggling it would not recompute anything. This is a
  latent bug, fixed in Stage 2.
- **NOTE 4 problem:** node-state prediction (`provenance/query.py:_glue_virtualize`,
  line ~4185) calls `input_set_signature` + `compute_glue_record_id` directly
  instead of going through `virtual_rid_map`. Its docstring says the two agree
  because both use `virtual_rid_map`, but they don't. Once the signature depends
  on the mode, the prediction must get the mode too, or every per-iteration glue
  node reads falsely red.
- The prediction gets its chain from two places: specs (`query.py:4775`, via
  `normalize_glue`) and stored hop edges (`query.py:2934`, from
  `glue_source_batch`, which reads `_invocation.function_name/function_hash`).
  The stored hop does not record the mode.

## Decisions

| # | Decision | Choice |
|---|---|---|
| G1 | Default | Per iteration |
| G2 | Flag name | Rename `per_schema_key` → `whole_table: bool = False`, so the opt-in is positive and the default is `False`. (Keeping the name with `True` as the default would also work, but `per_schema_key=False` is a confusing way to say "whole table".) |
| G3 | Signature | One owner, `glue.glue_set_signature(rids, whole_table)`: the whole-set signature when any element of the chain is whole-table, a fixed sentinel (`"per-iteration"`) otherwise. `virtual_rid_map` and `_glue_virtualize` both call it, and neither calls `input_set_signature` directly any more. |
| G4 | Mode in identity | `chain_hash` folds each element's mode in (`name:hash:whole` vs `name:hash`), so flipping the toggle recomputes. |
| G5 | Mode on the stored hop | New nullable column `_invocation.glue_whole_table BOOLEAN`, added the same way `distribute_to` was (`store/tables.py:690`), written by the glue-hop save path and returned by `glue_source_batch`. NULL reads as False. |
| G6 | Chain ordering | Unchanged: whole-table elements must come before per-iteration ones (`_validate_chain`). |
| G7 | Schema-key protection and row contract | Unchanged in both modes. |
| G8 | GUI | Drop the hardcoded `per_schema_key` from `graph_builder.py`, and drop the badge in `GlueNode.tsx`. Nothing in the GUI can set the flag, so both describe nothing. A GUI toggle is a separate feature, if anyone asks for it. |

## Stages

### Stage 1: rename the flag and flip the default (scidb, bridge)
- `glue.py`: `whole_table: bool = False`; update the `GlueSpec` docstring,
  `bulk_chain`, `per_combo_chain`, `_validate_chain`'s message, and the
  "ignored for constants/PathInput" log (`glue.py:772`).
- `scimatlab/bridge/wire.py:124` and `entry.py:716`: the dict key becomes
  `whole_table`. Read the default from `GlueSpec` (`spec.get("whole_table")`
  passed only when present), so the default has one owner.
- `+scidb/for_each.m:1710,1773,1813`: rename the key string only.
- Tests: rename the call sites in `scidb/tests/test_glue.py` and
  `scimatlab/tests/test_bridge_glue.py`. Existing tests that relied on
  whole-table without saying so (they read across rows or count calls) get
  `whole_table=True` explicitly. Run the suites and read the failures before
  changing them.

**Stage 1 status (2026-12-10): done.** Found during it: a MATLAB run never
applies per-iteration glue. `state.per_combo_glue` is read only by the Python
loop (`foreach.py:~1088`), so Python glue left for the per-combo site in a
MATLAB run was silently dropped. Before this change that could only happen for
Merge/PerComboLoader inputs, because `+scidb/for_each.m` always sent
`per_schema_key=false`. Resolution:
- `+scidb/for_each.m` now sends `whole_table=true` for Python glue, which keeps
  today's MATLAB behavior.
- New gate `glue.check_per_iteration_glue_reachable` (raising
  `GluePerIterationUnreachableError`), called from
  `scimatlab.bridge.entry.for_each_prepare`, refuses Python glue left for the
  per-combo site in a MATLAB run, naming the param and glue. Merge and
  PerComboLoader inputs with Python glue in a MATLAB run are now refused instead
  of dropped.
- Tests: `TestPerIterationReachability` (`scidb/tests/test_glue.py`) and
  `TestPerIterationGlueInAMatlabRun` (`scimatlab/tests/test_bridge_glue.py`).

### Stage 2: identity (scidb)
- `chain_hash` folds the mode in (G4).
- Add `glue_set_signature(rids, whole_table)` (G3) and route `virtual_rid_map`
  through it.
- `_invocation.glue_whole_table` column (G5): written by the glue-hop save in
  `provenance/save.py` (variable head, `~1265`; constant and PathInput heads,
  `_write_head_glue_hop`, `~1296`), read in `glue_source_batch`, and carried
  through the edges at `query.py:1779/1795/1808`.
- `query.py`: the `glue_chains` tuple gains the mode, `(chain_hash, names,
  whole_table)`, at both build sites (`2934`, `4775`). Update the readers at
  `2989` and `3114`. `_glue_virtualize` calls `glue_set_signature`, and its
  docstring caveat about `where=` narrowing applies only to whole-table chains.
- `provenance/graph.py:compute_glue_record_id` docstring: the third component is
  the mode-dependent signature.

**Stage 2 status (2026-12-10): implemented.** Departures from the text above:
- The mode travels as a separate config key, `glue_whole_table: {param: bool}`
  (`call_site_cfg`, the prediction configs, `config_from_inputs`), not as a third
  element of the `glue_chains` tuple. Readers that unpack `(hash, names)`,
  including `config_call_id`, are untouched, and the mode stays out of the
  call id (it is in `chain_hash`, so a version, like an edited body).
- `_invocation.glue_whole_table` is written only on variable-headed hops (NULL
  elsewhere). `store/rename.py` does not carry it: it rebuilds ordinary
  invocations with `compute_invocation_id`, never glue hops.
- New owners in `glue.py`: `chain_whole_table`, `glue_set_signature`,
  `PER_ITERATION_SIGNATURE`. `input_set_signature` now has exactly one caller.
- Tests: `scidb/tests/test_glue_identity.py`. Primitives for both modes, adding
  a subject computes only that subject, flipping the mode recomputes, the hop
  stores its mode, and `TestNodeState` parametrized over both modes (including
  a new-subject staleness count from the stored mode).

### Stage 3: GUI cleanup
- `graph_builder.py:3939` and `GlueNode.tsx:27,88` (G8). Rebuild the frontend
  bundle the usual way.

**Stage 3 status (2026-12-10): done, bundle NOT rebuilt.** `graph_builder.py`
no longer sends a mode field and `GlueNode.tsx` no longer shows a badge; `tsc
--noEmit` is clean. `scistack_gui/static/` was left alone because the working
tree has unrelated uncommitted PlotStudio changes that a rebuild would bundle.
Rebuild with the next ordinary frontend build.

### Stage 4: docs
- `docs/claude/free-code-glue-nodes.md`: D4, §1 (fusion point: whole-table only;
  per-iteration is the Step-16 site), §2 (signature depends on the mode, and
  why per-iteration doesn't need it), the logging list, and an amendment note
  at the top.

**Stage 4 status (2026-12-10): done.** `free-code-glue-nodes.md`: amendment
note, D4, §1 (two application sites, MATLAB refusal, what per-iteration glue
receives), §2 ("Which set signature"), §3 (per-iteration row breach), §4a
table, §5 run sketch, §6 log lines 13–15. Also `docs/api/scidb.md` (the
`GlueSpec` signature and argument table).

## Logging (NOTE 2)

- One INFO line per glued param at fusion:
  `[glue] '<param>': <n> node(s) per iteration, <m> on the whole table`.
- The existing `glue prediction:` DEBUG line in `_glue_virtualize` adds
  `whole_table=` so a falsely-red node can be traced to a mode mismatch between
  the save path and the prediction.
- Save path: DEBUG line with `chain_hash`, the mode, and the signature used, so
  the two sides can be compared from logs alone.

## Tests (NOTE 2, integration-first)

In `scidb/tests/test_glue.py` / `test_glue_identity.py`:
1. **Default is per iteration:** a `[subject, trial]` dataset, a trial-level
   function, glue with no flag. The glue sees exactly one trial's rows per call
   and is called once per trial.
2. **Adding a trial recomputes only that trial (the payoff):** run, add a trial,
   re-run. The consumer re-runs for the new trial only.
3. **Whole-table still pays for the set:** same as 2 with `whole_table=True`.
   Every trial re-runs.
4. **Flipping the mode recomputes (G4):** same body, flag toggled, and every
   record is stale.
5. **Prediction agrees with save (G3, G5):** for both modes, a node is not red
   right after a run, from both prediction sources (specs and stored hop edges).
   This is the regression test for the NOTE 4 divergence.
6. **Ordering rule kept:** whole-table after per-iteration is still refused.
7. `glue_set_signature` unit test: the sentinel for per-iteration chains, the
   set signature for any chain with a whole-table element.

## Risks

- Per-iteration glue on a table-shaped input with many iterations is N small
  pandas calls instead of one. Acceptable: the consumer already makes N calls.
  The Stage-1 INFO line makes it visible if it ever matters.
- Glue that silently relied on reading across rows now sees one slice. Covered
  by the out-of-scope decision. The fix for a user is `whole_table=True`.
