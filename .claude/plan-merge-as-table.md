# Plan: a Merge is delivered like any other table input (`as_table=`)

*Drafted 2026-12-03. Status: awaiting approval.*

## Goal

After a Merge is joined, the function it feeds receives it the way it would
receive an ordinary table variable:

| `as_table` for the Merge's argument | The function receives |
|---|---|
| `False` (the default, except `stat_` functions) | the joined table with EVERY schema-key column dropped (`filter_keys`), then the usual unwrap: one row and one data column -> the value; one data column -> a column array; otherwise a table of the data columns |
| `True` or names the argument | the joined table with EVERY schema-key column, including the constant ones the join dropped (refilled from the combo) |

Keys stay what the join uses. They are only removed (or completed) at
delivery, after `where=`.

Out of scope: the flat-table exports (`to_csv`/`as_df`), which have no
`as_table` and keep the shared key columns; `for_columns` on a Merge.

## Today (2026-12-03)

- **Python** `scifor.foreach._prepare_input` sends a Merge to
  `_prepare_merge` BEFORE `as_table` is read and returns the joined frame as
  it is: constant keys dropped by the join, varying keys (e.g. `trial`)
  kept. `as_table` has no effect.
- **scidb per-combo loader** (`foreach_common._resolve_per_combo_merge`,
  called from `run/foreach.py` ~l.1020) builds the same frame outside
  scifor's `_prepare_input`; `_normalize_variable_inputs` passes it through.
  `as_table` has no effect here either.
- **MATLAB** `+scifor/for_each.m` `prepare_merge` ADDS EVERY schema key back
  (from the combo or the dropped constants) whatever `as_table` says. So
  today the two languages already disagree: Python `trial, x, v1`, MATLAB
  `subject, trial, x, v1`.
- A plain table input with `as_table=False` loses all keys
  (`_extract_data` in both languages). MATLAB's `extract_data` docstring says
  varying keys are kept; the code drops them all (`setdiff(col_names,
  schema_keys)`). Fix the comment.

## Stage 1 - tests first (they fail today)

1. **scifor** (`scifor/tests/test_merge_as_table.py`, new): a DataFrame
   schema `[subject, trial]`, `Merge(trial_df, subject_df)` iterated per
   subject:
   - `as_table=False` -> the function gets a DataFrame of `x, v1` only (no
     `subject`, no `trial`);
   - `as_table=True` and `as_table=["merged"]` -> `subject, trial, x, v1`;
   - iterated per subject x trial with one data column after the join ->
     the scalar, as a plain input would be.
2. **scidb** (`scidb/tests/test_merge_one_to_many.py`): rewrite
   `test_selected_merge_ignores_as_table` into the two expectations above;
   the existing tests that read `df["trial"]` pass `as_table=True` (they
   check the join, not the delivery). Add one per-combo-loader case (a
   constituent without bulk load) so the second scidb path is held too.
3. **MATLAB** (`TestForEach` or the scifor for_each suite): the same three
   cases on MATLAB tables, so the languages are held to one answer.
4. Run them and confirm the failures before changing code (NOTE 2).

## Stage 2 - one owner for delivery

`scifor.foreach.deliver_merged(merged, dropped, metadata, filter_keys,
as_table)`:
- `as_table`: prepend the key columns the join left out (`dropped` from
  each part's `drop_constant_keys`, else the combo's `metadata` value), in
  schema order, then the rest;
- otherwise `_extract_data(merged, filter_keys, False)`. One rule with plain
  inputs, never a copy of it.
- DEBUG log: `[merge] <name>: delivered as_table=<bool> -> <shape/columns>`.

Consumers:
- `_prepare_input`: pass `as_table` (and `mapping_cols` stays unused for a
  Merge) into the Merge branch; `_prepare_merge` returns `(merged, dropped)`.
- `scidb/run/foreach_common._resolve_per_combo_merge`: same call, with the
  param's `as_table` from the plan (the call site in `run/foreach.py` knows
  the param name and `as_table_set`).
- MATLAB twin: `prepare_merge` ends by calling `extract_data(merged,
  schema_keys, d.as_table, ...)` and refills keys only when `d.as_table`.
  `describe_input` must carry `d.as_table` for a merge descriptor (check
  how `iter_as_table` / `d.as_table` are filled for tables, ~l.810).

## Identity

Unchanged. `as_table` is already a run option in the call identity and the
Merge key is unchanged; delivery is not identity. No migration or re-run
handling (beta rule, user decision 2026-12-03).

## Stage 3 - GUI

No new UI: the function node's run options already offer `as_table`. Check
`gui-run-options-flow.md` that a name list (`as_table=["merged"]`) reaches a
Merge-fed argument, and that the generated MATLAB command and code export
spell it. Add one `build_run_inputs`/command test if not covered.

## Docs

- `merge-node.md`: "What a Merge is" says the function receives the table
  "exactly as if `combined` were an ordinary table-valued variable": make
  that true and add the delivery table above; remove the known-limit
  wording from the 2026-12-03 Q&A if any.
- `for-each-input-unwrapping.md` / `scifor-for-each-internals.md`: a Merge
  goes through the same delivery as a table input.
- `+scifor/for_each.m` `extract_data` comment (stale, see Today).

## Tests

| Where | What |
|---|---|
| `scifor/tests/test_merge_as_table.py` (new) | as_table False / True / named; scalar unwrap |
| `scidb/tests/test_merge_one_to_many.py` | both scidb paths; existing tests opt into as_table |
| MATLAB for_each suite | the same cases |
| `scistack-gui/tests` | as_table name list reaches a Merge-fed argument (if not covered) |

## Decided

- `stat_` functions default `as_table=True`, so a Merge into a `stat_`
  function gets every key, constant ones included (user, 2026-12-03).
- No migration stage (user, 2026-12-03): beta.
