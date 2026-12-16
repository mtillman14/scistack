# Plan: a Parameter has only its current values

Date: 2026-12-16. Status: approved and built 2026-12-16. Differences are in "As built" below.

## The bug

`scistack-debug.log`, run `dnlkwzod` (14:05:50): a new `pandas.read_excel` node,
wired to Parameter `sheet_name_demographics` (declared `'Demographics'`), ran with
`sheet_name='ROM'` and saved 52 ROM rows (2 subjects x 26) as `Demographics`.

`execution_service._infer_wired_constants` reuses values from any other call of the
same function, matched by ARGUMENT name, before it looks at the declaration.
A re-run repeats it: `derive_target_for_node` returns the recorded rows of the
node's wiring with their old constants, and a wiring id leaves constants out.

## Decisions (user, 2026-12-16)

1. History never chooses a value for a run.
2. No value to use is an error, not a fallback.
3. An overwritten value does not appear on the Parameter node. It stays in the
   database's history.

These replace:

- decision 2 of `plan-constant-source-of-truth-26-08-22.md` (a value that left
  source but has history stays visible on the node);
- the part of D1 in `plan-canvas-as-document.md` where recorded rows supply the
  constants. Recorded rows still supply selectors, pooling and exact number types.

## The rule, with one owner

New pure function in `scistack_gui/domain/parameter_values.py`:
`current_values(name, declared, pending, stated)`.

| Parameter | Current values |
|---|---|
| Declared, has values | exactly the declared values |
| Declared, no values | error naming the Parameter |
| Not declared, created by a script constant (`low_hz=20`) | pending if any, else stated on the canvas |
| Was declared, no longer is | error naming the Parameter |
| None of the above | error naming the Parameter |

- The settings panel edits the declaration, and nothing in the frontend calls
  `put_pending_constant`, so pending values matter only for undeclared
  Parameters (pipeline discovery, bundle import).
- An undeclared Parameter keeps all its stated values: there is no declaration to
  say which were overwritten and which are a sweep.
- "Was declared" comes from history's recorded `parameter_names`. Confirm in
  stage 1 that this separates the two undeclared cases. If it does not, stop and
  ask; do not guess.

Consumers, none of which may keep its own order:
`derive_target_for_node`, `wired_parameter_values` (glue extras),
`custom_plot_service`, `graph_builder.build_parameter_nodes`, and the hand-placed
Parameter values in `graph_service`.

## Stages (one commit each; the user runs the suites between them)

Before starting: `graph_service.py`, `adoption.py` and `ParameterSettingsPanel.tsx`
have uncommitted changes. Commit or set those aside first.

### Stage 1: logging, failing tests, the owner

- Log once per wired argument at INFO: argument, Parameter, chosen values, source
  (declared / pending / stated).
- Unit tests for each row of the table above.
- Integration tests, failing at first:
  1. Two `read_excel`-style nodes on different Parameters; the second, never run,
     gets its own value.
  2. Re-run after a bad run recorded `ROM` under `sheet_name_demographics`: uses
     `Demographics`.
  3. Declared 6 ran, declaration changed to 8, re-run: uses 8 only.
  4. Declared `[6]` ran, declaration becomes `[6, 10]`: both are targets.
  5. No value, and a Parameter that is no longer declared: error, function not
     called.

### Stage 2: runs use current values

- `derive_target_for_node`: build the combinations from current values. For each,
  use the recorded row if its wired constants match, else build from the edges.
  Compare only arguments fed by a Parameter or a port default.
- `_with_port_defaults` becomes the one-value case of the same match.
- Match numbers the way scidb does (6 and MATLAB's 6.0 are the same value), so
  unchanged steps still skip. Find and reuse scidb's rule (`declared_spelling`);
  do not write a second one.
- Delete the history tier and `_infer_wired_constants`. Fold
  `apply_pending_overrides` into the owner, at all its callers (run, compile,
  code export, MATLAB).
- `build_run_inputs`: a wired but undeclared Parameter with no value raises. Today
  it warns and leaves the argument out, so `read_excel` would load the first sheet.
- `custom_plot_service`: drop its `history_constants` fallback. Plot Studio keeps
  its "has no value yet" note rather than raising.

### Stage 3: the node shows current values

- `build_parameter_nodes` and hand-placed nodes list current values only. A
  current value keeps its record count and its tick.
- A Parameter whose declaration is gone shows no values and says it is no longer
  declared.
- Adoption stops storing recorded values for declared Parameters.
- The Variants table builds its combinations from the node's values, so it follows.
  Confirm it, and the node's run state after an edit (6 ran, 8 declared: not up to
  date). Add a test for each.
- Rebuild the frontend bundles only if frontend code changes.

### Stage 4: docs

Update `scistack-gui-pending-constants.md`, `canvas-as-document-explained.md` and
the superseded decision in `plan-constant-source-of-truth-26-08-22.md`.

## Existing tests that change

- `test_graph_builder.py`: `test_new_source_value_appended_and_tagged` and
  `test_source_edit_leaves_stale_db_history_row_intact` assert the old display;
  reverse them.
- `test_pipeline_scopes.py::test_never_run_wiring_reuses_known_constant_value_without_staging`
  and `test_execution_service.py::test_inferred_known_value_excluded_when_hidden`:
  still expect 20, now from the canvas's stated value. They may need a canvas build
  first, so that adoption has stored it.

## Effects on the current project

- `group`, `joint` and `movement` are rejected at load because they share a name
  with schema keys, yet `parse_df_rom` is wired to them and runs on recorded
  values. After stage 2 it stops with an error until they are renamed in
  `scistack_entities.toml` (for example `group_name`) and rewired.
- The 52 ROM records saved as `Demographics` are not repaired by this. Clear them,
  then run the node again.

## Commands for the user

```
cd scistack-gui
python -m pytest tests/test_execution_service.py tests/test_pipeline_scopes.py tests/test_graph_builder.py tests/test_canvas_document.py tests/test_glue_extra_inputs_gui.py
python -m pytest tests
```

## As built

- **Undeclared always stops the run** (user, 2026-12-16). History cannot tell a
  deleted declaration from a script constant (a GUI run records a "declared name"
  for both), so the table's undeclared rows became one: an error.
- That left staged ("pending") and stated values with no reader, so they were
  deleted rather than kept as a second owner.
- The "not up to date" mark reuses the staged-row mechanism, fed by current values.
