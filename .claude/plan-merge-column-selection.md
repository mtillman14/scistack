# Plan: per-port column selection on the GUI Merge node

*Drafted 2026-12-03. Status: built 2026-12-03 (all stages). Deviations: case 27 puts `select` at case level aligned with `parts` (like `drop`), not inside a part (a part is column -> values); the MATLAB twin is `select_columns` in `+scifor/merge_tables.m` (there is no `prepare_merge.m`); the handler is `get_merge_columns`; `describeColumnSelection` moved to `Sidebar/columnSelectionText.ts` so the node and node tests can share it. MATLAB suite not run.*

## Goal

Each port of a canvas Merge node can pick which columns of its variable it
contributes, exactly like code's `Merge(Gait["stride", "cadence"], Force, ...)`.
A data column clashes only when it is delivered by two ports (selected in
both, or one side has no selection = all columns). The panel flags a clash
before the run; the run itself is still policed by `merge_frames`.

Out of scope: a preview of the merged result (separate plan), `for_columns` /
groups inside a Merge, reordering ports.

## Stage 0 - prerequisite bug: a selection inside a Merge drops its join keys

`scifor/foreach.py:2959` does `part_df = part_df[column_selection]`, which
also removes varying schema-key columns (e.g. `trial`), so
`Merge(Gait["stride"], Force)` at a subject-level combo would pair rows by
position or fail on row counts. `scidb/run/foreach_common._resolve_per_combo_merge`
has its own copy of the same cut. Stage 2 makes this reachable from the GUI,
so fix it first.

1. **Test first.** `docs/claude/merge-cases.json` gains an optional per-part
   `"select"` (list or null). Case 27: schema `[subject, trial]`, drop on both,
   left `{subject, trial, a, b}` select `["a"]`, right `{subject, trial, c}`:
   expect `{trial, a, c}` joined by trial. The Python and MATLAB runners apply
   `select` between `drop_constant_keys` and `merge_frames`. Plus a scidb
   value test in `scidb/tests/test_merge_one_to_many.py`. Run to confirm the
   failure before fixing.
2. **One owner:** `scifor.merge.select_constituent_columns(df, columns,
   schema_keys, label)`: keeps the schema-key columns present plus the
   selected ones; the one "Column(s) ... not found" message. Used by
   `scifor/foreach._prepare_merge` and `scidb/run/foreach_common._resolve_per_combo_merge`
   (both copies deleted). `scidb/csv_export` already keeps keys separately:
   check, switch if it can. MATLAB `+scifor/prepare_merge` twin, held by case 27.
3. Logging: DEBUG `[merge] <label>: selected [...], kept keys [...]`.

## Stage 1 - the clash rule as a callable

`scifor.merge.column_clashes(columns_by_label, key_columns) -> {col: [labels]}`.
`_merge_two` calls it (no behaviour change, `merge-cases.json` stays green);
the GUI check (stage 3) calls it too, so the panel and the run cannot disagree.

## Stage 2 - binding and identity (GUI backend)

- **Storage:** node config `mergeColumns: {"m0": ["stride"], ...}`, keyed by
  slot id (never reused, so a disconnect does not shift selections). Empty or
  absent = whole variable, same rule as `columnSelections`.
- **Binding:** `merge_binding(name, how, tables, columns=None)`; `ref.columns`
  is a list aligned with `tables`, OMITTED when no port has a selection, so
  every existing Merge keeps its identity. `resolve_merge_node` reads it.
- **Identity:** `merge_binding_key` must spell a selected port exactly as
  `ColumnSelection.to_key()` (`Gait[['stride'], iterate=False]`). Extract
  `scifor.column_selection.selection_key(name, columns, iterate)` as the one
  spelling; `ColumnSelection.to_key` and `merge_binding_key` both call it.
  Unlike a plain variable's selection (kept OUT of call_id, see
  column-selection.md), the recorded `__merge__` key DOES contain it, so here it
  must be IN. Test: canvas key == `Merge(Gait["stride"], Force, name=, how=).to_key()`.
- **Consumers:** `execution_service.build_run_inputs` builds `Gait[cols]`;
  `matlab_command_format` renders `Gait(["stride"])`; `code_export_service`
  py/MATLAB literals.
- **History -> canvas:** `parse_merge_spec` adds `columns` per table, parsed
  from the spelling; adoption writes `mergeColumns` beside `mergeHow`;
  `graph_builder` puts per-slot columns in the node data.

## Stage 3 - pre-run check endpoint

`merge_columns(node_id)` -> per slot `{variable, available, selected,
delivered}` (available from `variable_service.input_columns`) plus `clashes`
from stage 1's `column_clashes`, with the dataset schema keys. INFO log of
clashes found.

## Stage 4 - frontend

- `MergeSettingsPanel`: the "Inputs (join order)" list becomes one row per
  port with a column checklist (Select all / Deselect all) and the existing
  **Preview** button (`openDataPreview({variable, columns})`). Factor the
  checklist out of `FunctionSettingsPanel.ColumnSelectRow` into a shared
  `ColumnChecklist` (natural cut: two users). No iterate/groups/ColName.
- Amber warning per clash: "'cadence' comes from ports 1 and 2: untick it on
  one, or the run fails."
- `MergeNode` port label: `1. Gait ⟨2 columns⟩` via `describeColumnSelection`.

## Tests

| Where | What |
|---|---|
| `scifor/tests/test_merge_cases.py`, `TestMergeCases.m` | cases 25-27 |
| `scidb/tests/test_merge_one_to_many.py` | coarse->fine copying by value; selection keeps keys |
| `scistack-gui/tests/test_merge_node.py` | binding with columns; key == code key; no-selection binding unchanged; run inputs; MATLAB command; history round trip |
| vitest | clash message; port label |

## Docs

`merge-node.md` (owners table, known limits), `column-selection.md` (Merge section).
