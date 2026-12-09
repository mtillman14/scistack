# Plan: constant extra inputs on glue nodes — 2026-12-08 (rev 2)

Revised after an adversarial review (same day). The use case is a **constant**
(a Parameter or a literal value) feeding a glue's second parameter. Variable
extras are out of scope. Their design is recorded at the end so a later
session does not rediscover the traps.

## The problem

A glue node draws one input handle per parameter (`GlueNode.tsx:40`), so the
canvas lets a user wire `def glue_scale(emg, factor)` with two edges. The run
then follows only the **first edge in the edge list**
(`edge_resolver.resolve_glue_chain`, ~line 660):

- the other edge is dropped, with only a log WARNING;
- `GlueSpec.call` runs `fn(value)` → `TypeError` mid-run;
- "first" is edge-list order, not parameter order, so the constant can end up
  piped instead of the table.

scidb's `GlueSpec.extra_inputs` (`glue.py:128`) can hold the value, but it is
**not part of identity**: `_compute_glue_hash` ignores it. Changing the
constant would therefore leave results green and stale (free-code-glue-nodes.md
§2).

## Decisions

| # | Decision | Choice |
|---|---|---|
| E1 | What may feed an extra | A **single-valued Parameter** or a literal constant. A multi-valued Parameter, a variable, a PathInput, a Merge or another glue on an extra handle are **refused by name**, never dropped |
| E2 | Which input is piped | The glue's **first parameter**. The GUI decides it from `fn_params_from_registry` and **always passes `pipe_param` explicitly**, so scidb never infers it for a GUI run. An unknown signature (`fn_arguments` → `[]`) is a refusal, never a fallback to edge order |
| E3 | Identity | One owner: `GlueSpec.extras_hash` = `canonical_hash` of the extras (each unwrapped by `parameter.single_value`). `chain_hash` folds it in **only when non-empty**. Every glue rid derivation (variable, Parameter and PathInput heads) and `__glue_hashes` therefore pick it up with no new code. A glue with no extras keeps **byte-identical** hashes, so existing results do not go stale on upgrade |
| E4 | Call site / variant label | New call-site key `__glue_extras = {fn_param: {glue_name: {glue_param: raw value}}}`, emitted **only when present** (like `__path_outputs`), and added to `_CALL_ID_INCLUDED_KEYS`. This mirrors `__constants`: a changed constant is a new call site with a readable label, not an unlabeled new version |
| E5 | Missing extras | New scidb check in `normalize_glue`: every **required** parameter of a Python glue must be bound (piped + extras), or a `GlueUnboundParameterError` names the glue and the parameter. This turns the mid-run `TypeError` into a refusal before anything runs. It also guards any path that rebuilds a target without its extras (history-built targets in `variant_resolver` / `adoption`) |
| E6 | MATLAB | Python glue with constant extras runs in both run languages: the constants travel in the `build_glue_chains` struct. **MATLAB-authored glue with extras is refused** by `check_glue_executable` in v1 (positional MATLAB calls; a small follow-up if needed) |
| E7 | GUI data shape | No dict running parallel to `glue_chains`. `resolve_glue_chain` returns **links** (`name`, `pipe_param`, `extras`). `ResolvedEdges` stores the links, and `glue_chains` (names) becomes a **derived property** of them, so the 88 name-only readers are untouched and nothing can drift |

## Status (2026-12-08)

Stages 1, 1b, 2 and 3 are implemented and uncommitted (2026-12-08). Targeted tests pass:
scidb glue/identity 226, scimatlab bridge glue 64, GUI glue 47. The full
suite is left to CI.

- **E3 changed during implementation:** extras fold into `GlueSpec.hash`
  (body hash + `extras_hash`), not into `chain_hash`. `hash` is the only input
  to both `chain_hash` and `chain_hashes`, so this one owner also covers the
  `__glue_hashes` version key and the stored glue invocation hash.
- **E5 moved:** the binding check is `check_glue_bindings`, called in prepare,
  not in `normalize_glue`, which node-state prediction also calls.
- **E4 is done (Stage 1b, below),** through the graph and one backward
  mapping (`query.call_site_cfg`). Building it exposed a pre-existing bug:
  `invocation_call_ids_batch` (trace trees) built its own config without
  `across_variants`, `path_outputs` or the display-constant filter, so its
  call ids disagreed with the canvas's for those calls. Fixed by routing all
  three backward readers through `call_site_cfg`; pinned in
  `test_identity_parity.py::TestAcrossVariantsIsAFact`.
- **Stage 2 must also pass `glue_extras`** to the GUI's `variant_resolver`
  `CallSite`, or the canvas's call id for a glue with extras will not match.

## Stage 1b: E4 through the graph (decided 2026-12-08)

The forward and backward sides of call-id computation are deliberate
(content ids must be recomputable before a run; decisions.md ~915). But the
backward side has **two** mappings from history to `CallSite` fields
(`query.config_call_id` and `query.pipeline_variants`), and history holds only
what it records. Glue extras are recorded nowhere, so E4 cannot be read back.

1. **Record extras with the existing constant mechanism.** `_add_glue_hop`
   writes each extra as a `__constant__` input edge on the glue invocation
   (param name marks it as an extra of that glue). No new record type.
2. **One backward mapping.** `glue_source_batch` returns the extras.
   `pipeline_variants` gets its call id from `config_call_id` instead of
   building its own `CallSite`. First confirm that this changes no existing
   call id (existing parity tests plus a pinned id).
3. **Forward:** `CallSite.glue_extras` → `__glue_extras`, emitted only when
   present, filled by `ForEachConfig`. The GUI's `variant_resolver` follows in
   Stage 2.
4. **Tests:** forward `to_call_id` == `config_call_id` == the
   `pipeline_variants` call id for a glue with extras; a changed constant is a
   sibling variant whose label shows the value; existing call ids unchanged.

## Stages (one commit each; the user runs the suites between them)

### Stage 1: scidb

- `GlueSpec.extras_hash` (E3); `chain_hash` folds it when non-empty.
- `normalize_glue` / `_validate_chain`:
  - unwrap each extra with `single_value`, and refuse one that is still an
    `EachOf` (a multi-valued Parameter), naming it;
  - refuse a variable class or a PathInput as an extra value (E1);
  - check that required parameters are bound (E5).
- `check_glue_executable`: refuse MATLAB glue with extras (E6).
- `ForEachConfig`: emit `__glue_extras` (E4).
- Find the one owner of variant labels and confirm it shows `__glue_extras`.
  If labels read only `__constants`, add it there rather than in a second
  place.
- The `EachOf` recursion in `for_each` forwards `glue=` unchanged; extras ride
  inside the specs. Add a test anyway: this recursion has dropped glue once
  before.
- Logging: INFO per glue with extras (the names and raw values); DEBUG
  `extras_hash` and `chain_hash`.
- Tests (`scidb/tests/test_glue.py`, through `for_each`, real DuckDB):
  1. A constant extra reaches the glue, and the output reflects it.
  2. Changing the extra makes it recompute (`skip_computed` does not skip); an unchanged one skips.
  3. The same holds for a variable head, a Parameter head and a PathInput head.
  4. **Upgrade safety:** a glue with no extras has the same `chain_hash` as before (pinned value).
  5. Node-state prediction after a run is green: prediction builds specs from `glue=` (`query.py:4755`), so it sees the same extras.
  6. Each refusal raises its named error: multi-valued Parameter, variable extra, unbound parameter, MATLAB glue with extras.
  7. A multi-valued Parameter on the *consumer* still fans out, with the glue and its extras in each branch.

### Stage 2: the GUI resolves and runs extras

- `resolve_glue_chain` returns links (E7):
  - the piped edge is the one on `in__<first param>` (E2);
  - every other edge whose handle names a signature parameter becomes an
    extra, resolved by `resolve_source_binding` (the existing owner);
  - the kind of an extra's source is checked against E1 *here*, so the
    refusal is a clear message on the canvas and not only at run time;
  - an edge on a handle **not** in the signature keeps today's stale-edge
    warning (test C4).
- The target carries the links where it carries `glue_chains` today
  (`execution_service` ~641/1012). `build_run_glue` builds
  `GlueSpec(..., pipe_param=..., extra_inputs=...)`. A Parameter extra is
  resolved by the same per-binding code `build_run_inputs` uses (extract it at
  its natural cut if it isn't callable per binding today, rather than writing
  a second resolver).
- Tests (`scistack-gui/tests/test_glue_nodes.py`):
  1. Two edges become a piped input plus an extra, **in either edge order**.
  2. A stale handle still warns.
  3. A glue with an unknown signature is refused, not resolved by edge order.
  4. A variable on an extra handle is refused, and the run report shows why.
  5. API integration: Parameter → glue extra; the run output reflects it; changing the Parameter makes the node red.

### Stage 3: display, export, MATLAB command

- GlueNode marks the piped handle (display only).
- `code_export_service` emits `pipe_param=` / `extra_inputs=` so the exported
  script computes the same identity.
- `matlab_command_service` and `+scidb/for_each.m:build_glue_chains`: the
  Python glue struct carries `pipe_param` and `extra_inputs` to prepare and to
  `scimatlab.bridge.apply_path_glue`.
- Tests: export text; the MATLAB command carries the extras; Python glue with
  a constant extra on a PathInput head in a MATLAB run.

### Docs

`docs/claude/free-code-glue-nodes.md`: §4 (the extras rules, E1/E2/E5), §2
(E3 identity), plus the deferred variable-extras design below.

## Diagnostics

- `[edge_resolver]` INFO per glue node: the piped edge and each extra with its source kind.
- `[glue]` INFO: the extras each glue received; DEBUG `extras_hash` / `chain_hash`.
- If a node is falsely red after a run, compare the save-side and prediction-side `chain_hash` in the DEBUG lines.

## Deferred: variable extras (do not build without a use case)

From the review, for whoever picks this up:

- **Identity belongs in the graph, not a new hash.** Record each extra's
  records as input edges of the glue invocation (`provenance/save.py:_add_glue_hop`)
  and derive the virtual rid from them. A Python-side signature would need a
  matching rebuild in prediction, and history would need the edges anyway.
- **Variants:** a whole-table load of a variable with more than one variant
  has duplicate rows per key. Refuse it, or require a pinned variant.
- **`where=` / schema filters** are written against the consumer's variables.
  Define what applies to an extra at another schema level before loading one.
- **MATLAB run, PathInput head:** Python glue runs per path through the bridge,
  in MATLAB's loop. A table loaded during prepare is not available there unless
  it is stored somewhere.
- **Per-schema-key glue** would receive the whole extra table on every combo
  (combos × table size); this needs a timing log line.
