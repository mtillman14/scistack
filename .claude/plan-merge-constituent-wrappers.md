# Plan: Merge constituent wrappers on the canvas (Fixed, Variant, AcrossVariants)

*Drafted 2026-12-03. Status: built 2026-12-03 (all stages). Option B of the
identity audit (docs/claude/merge-node.md, "Identity audit").*

**Build notes / deviations:** an excluded name a part lacks is IGNORED (not
an error), matching plain inputs' `excl_columns` -- one rule. scidb's bulk
loader also dropped `excl_columns` when re-wrapping a loaded selection
(plain inputs too); fixed in `run/foreach_load.py`. scidb's flat export now
applies `excl` too. An unparseable constituent keeps its recorded spelling as
its key (so history and canvas identities still match) and a canvas run
refuses. The spec helpers are exported from `scidb` (GUI boundary). **Stage
0's AcrossVariants check FAILED and is not fixed:** a Merge constituent's
variant groups are pooled silently, wrapped or not, with no branch_param
column (xfail(strict) tests; needs a design decision). MATLAB suite not run.

## Goal

A Merge run from code with wrapped constituents, e.g.

```python
Merge(Fixed(Gait["stride"], session="BL"), Variant(Force, method="a"),
      AcrossVariants(Emg), name="gfe", how="left")
```

is drawn from history, adopted, and re-run from the canvas as the SAME Merge:
same key (identity) and same data. The canvas shows each port's wrappers;
columns stay editable (as built today), and a wrapper can be removed, but
there is no UI to add or edit a pin (out of scope; pins come from code).

Also out of scope: wrappers on plain (non-Merge) inputs, which have their
own paths. Adding or editing a pin/exclusion from the GUI stays code-only
for every input (user 2026-12-03); a possible later feature is ONE "fix a
key to a value" (`Fixed`) control for every input port, Merge or plain.

## Findings this plan rests on (probed 2026-12-03)

1. History -> canvas drops every wrapper but a plain column selection
   (`Fixed(Gait, session='BL')` is redrawn as `Gait`): different key AND the
   pin silently lost on a canvas run.
2. Inside a Merge, `excl_columns` and `iterate=True` (`for_columns`,
   groups) are silently IGNORED by `for_each` (`excl=["b"]` still delivers
   `b`; iterate acts as a plain selection), but both change the key. The
   flat-table export DOES apply `excl`, so one Merge delivers different
   columns by path.
3. `Fixed(Variant(X, ...)).to_key()` embeds `repr(Variant)` -- an object
   address -- because `Fixed.to_key` only unwraps a type or a
   ColumnSelection. Non-deterministic identity, code runs included.
   (`Variant.to_key` and `AcrossVariants.to_key` already use the inner
   `to_key()`.)
4. Code export has no literal for `Fixed` / `Variant` (Python or MATLAB).
5. `AcrossVariants` runs inside a Merge; whether it actually pools per
   constituent was NOT shown (the probe data had no variants).

## Stage 0 - scifor/scidb fixes the canvas work depends on

Tests first, each failing before its fix (NOTE 2):

- **Refuse for_columns inside a Merge.** `scifor.Merge.__init__` raises on a
  constituent ColumnSelection with `iterate=True` or `groups`: "for_columns
  is not applied inside a Merge; pass the other variable as a second
  argument, or loop over the merged columns in the function". Same check in
  MATLAB `+scifor/Merge.m` / `+scidb/Merge.m`. (Decided 2026-12-03: high
  cost in hot spots, workarounds exist, no use seen.)
- **Honour excluded columns inside a Merge.** `excl_columns` (`Gait` minus
  `cadence`) is applied today by the flat-table export but ignored by
  `for_each`. `select_constituent_columns(df, columns, schema_keys, label,
  excl=())` becomes THE rule for both: columns `[]` = all data columns, then
  minus `excl` (a missing excluded column is an error naming the available
  ones), keys kept as now. Callers: scifor `_prepare_merge`, scidb
  `_resolve_per_combo_merge`, `scifor/csv_export` (its
  `_apply_exclusions` use folds in). MATLAB twin: `merge_tables` gains
  `'Exclude'` (per part, like `'Columns'`) applied in `select_columns`.
  Spec: `merge-cases.json` case 28 (`exclude`, aligned with parts) -- case
  6's shared data column resolved by excluding it on one side. Plus a scidb
  `for_each` value test (fails today: the excluded column arrives).
- **Deterministic nested keys.** `Fixed.to_key` uses the inner `to_key()`
  whenever it exists (as Variant/AcrossVariants do). Test:
  `Fixed(Variant(X, m="a"), s=1).to_key()` is stable and spelled
  `Fixed(Variant(X, m='a'), s=1)`.
- **AcrossVariants pools inside a Merge.** scidb test with two variants of a
  constituent at an aggregating level: the joined table has both variants'
  rows and the branch-param column; without the wrapper the call splits.
  If it does not pool, fix in `foreach_load` (the Merge branch recurses into
  `_load_input`, so the pooled flag must survive to the constituent's
  auto-split) before going on.

## Stage 1 - one owner for a constituent spec

A constituent is described as data (JSON, the node config and the binding
both carry it):

```json
{"type": "Gait", "columns": ["stride"], "excl": [],
 "wrappers": [{"kind": "fixed", "values": {"session": "BL"}},
              {"kind": "variant", "values": {"method": "a"}},
              {"kind": "across_variants"}]}
```

`wrappers` is OUTERMOST FIRST, so any nesting code can write round-trips
(`Fixed(Variant(...))` and `Variant(Fixed(...))` differ in key). `columns`
`[]` = all data columns; `excl` (omitted when empty) is removed from them.
`AcrossVariants` around a selection is already an error in code, so a spec
with both is refused by `constituent_from_spec` with that message.

Owners, in `scidb/model/merge.py` (beside `scidb.Merge`):

- `constituent_from_spec(spec, resolve) -> object`: builds
  `Fixed`/`Variant`/`AcrossVariants`/`ColumnSelection` around
  `resolve(spec["type"])`. The run (`resolve` = registry class) and the GUI
  key (`resolve` = a name stub, `type(name, (), {})`) both call it, so the
  canvas key is `Merge(*objs, name=, how=).to_key()` BY CONSTRUCTION. This
  replaces `edge_resolver.merge_ref_tables`' string building and
  `scifor.column_selection.selection_key` as the GUI's spelling route
  (`selection_key` stays as `ColumnSelection.to_key`'s helper).
- `constituent_spec_from_key(spelling) -> spec | None`: THE parser of one
  constituent's `to_key()` spelling (`Fixed(...)`, `Variant(...)`,
  `AcrossVariants(...)`, `X[[...], iterate=False]`,
  `X[[...], iterate=False, excl=[...]]`, `X`), values via
  `ast.literal_eval`. `parse_merge_spec` returns `constituents` (one spec
  each, `None` when unparseable) in place of the `columns` list added this
  morning. Round-trip test: for every shape above,
  `constituent_from_spec(constituent_spec_from_key(k)).to_key() == k`.
- DEBUG logs: parsed spec per constituent; WARN on an unparseable one.

## Stage 2 - GUI backend

- **Storage:** node config `mergeInputs: {"m0": {"columns": [...],
  "excl": [...], "wrappers": [...]}}` keyed by slot id, REPLACING `mergeColumns` (built
  today, uncommitted: one concept, one key). Writer
  `edge_resolver.merge_inputs_config`, reader `merge_node_inputs`. The type
  comes from the wired edge, never from config.
- **Binding:** `merge_binding(name, how, tables, inputs=None)`; `ref.inputs`
  aligned with `tables`, omitted when every port is a bare whole variable.
  `merge_binding_key` -> stage 1's object route. `merge_ref_columns` reads
  `inputs[i].columns`.
- **Run inputs:** `execution_service.build_run_inputs` ->
  `constituent_from_spec(spec, registry.get_variable_class)`.
- **History -> canvas:** `merge_specs_from_history` / `build_merge_nodes`
  carry per-slot specs (`inputs`, `recorded_inputs`); adoption writes
  `mergeInputs`; a stated `mergeInputs` wins (graph_service). A constituent
  whose spelling did not parse marks the node `unreproducible: [port
  numbers]`, and a canvas run of a function it feeds stops with "port N of
  Merge 'x' was written in code as <spelling>, which the canvas cannot
  rebuild; run it from code" (no silent rebuild).
- **MATLAB command** (`matlab_command_format._format_merge_input`):
  `scidb.Fixed(Gait("stride"), "session", "BL")`,
  `scidb.Variant(Force(), "method", "a")`, `scidb.AcrossVariants(Emg())`,
  nested in wrapper order. One renderer for a constituent spec, used by
  both the live-binding and history paths.
- **Code export:** `_py_literal` / `_matlab_literal` gain `Fixed` and
  `Variant` (the objects `build_run_inputs` now returns); MATLAB spelling
  identical to the command formatter's (a test in each, as for selections).
- **MATLAB exclusions:** MATLAB has no `excl` on a BaseVariable column
  selection today; check `+scidb/BaseVariable.m`. If absent, the command
  formatter refuses a port with `excl` ("run it from Python or list the
  columns") rather than dropping it -- logged, tested.
- **Clash check** (`variable_service.merge_columns`): reads `columns` and
  `excl` from `mergeInputs` (delivered = selected-or-available minus
  excl); it also returns each slot's `excl` and `wrappers` for display.

## Stage 3 - frontend

- `MergeSettingsPanel`: per port, the column checklist (as today) plus a
  read-only chip per wrapper -- `Fixed session=BL`, `Variant method=a`,
  `pooled across variants`, `all except cadence` -- each with a remove (×)
  that writes `mergeInputs` without it. Tooltip: set in code. The clash
  warning stays as it is (untick the column, which writes `columns`).
- `MergeNode` port label: `1. Gait ⟨"stride"⟩ · Fixed` (wrapper kinds only,
  details in the panel); one helper `mergePortLabel` (pure, node-tested).
- An `unreproducible` node shows a warning line like `conflict` does.

## Tests

| Where | What |
|---|---|
| `scifor/tests` | Merge refuses iterate/groups constituents; nested `Fixed(Variant)` key stable; case 28 (exclude) |
| `scimatlab` MATLAB suite | the same refusal; case 28 through `merge_tables` `'Exclude'` |
| `scidb/tests` | excluded column absent in `for_each` (both scidb paths) and export agrees |
| `scidb/tests/test_merge_identity.py` | add Fixed(Variant) and AcrossVariants to the identity table |
| `scidb/tests` (new) | AcrossVariants pools inside a Merge (two variants) |
| `scidb/tests` | spec <-> key round trip for every wrapper shape and nesting |
| `scistack-gui/tests/test_merge_node.py` | history -> canvas key equality for plain, selection, Fixed, Variant, AcrossVariants, nested; run inputs build the wrappers; MATLAB command and code export literals; unparseable -> unreproducible + refused run; removing a wrapper changes the key |
| frontend node tests | port label with wrappers |

## Docs

- `merge-node.md`: owners table (constituent spec owner and parser,
  `mergeInputs`), close the identity-audit gap, Known limits (no UI to add
  pins).
- `column-selection.md` "Inside a Merge": a column list and/or exclusions;
  for_columns/groups refused.
- `merge-cases.json` header: the `exclude` field.
- `variant-selection.md` / `AcrossVariants` docstring: per-constituent use
  in a Merge, now drawable on the canvas.

## Decided

- Option B (carry the wrappers) over A (flag and refuse) -- user 2026-12-03.
- AcrossVariants is in scope -- user 2026-12-03.
- Excluded columns are honoured inside a Merge; for_columns/groups are
  refused -- user 2026-12-03.
- No migration handling (beta).
