# Plan: an emptied variable is free to change shape (2026-12-16)

*Status: approved 2026-12-16 with stage 4 added; built the same day.*

User ask: after "Delete V1" or "Clear data", the variable's column names and
types still show. Does that stop a new run from changing them? Should the
table, or its data columns, be dropped?

## Findings (read from code; not run, DuckDB is not installed here)

- Column NAMES do not block: `_check_column_set` rebuilds an empty table when
  the names differ (tests: `test_column_set_changed.py`, `test_clear_data.py`).
- **Gap 1.** It returns early when the names match. Types are then reconciled
  by `_reconcile_column_types`, for DataFrames only. An emptied scalar, array
  or dict variable keeps its old types: scalar -> vector should fail, integer
  -> fraction would probably be rounded silently. A `to_db` variable has the
  same gap. A dict -> DataFrame change with the same names also keeps
  `record_id PRIMARY KEY`, which a multi-row frame violates.
- **Gap 2.** Delete, re-run with other columns, then Ctrl Z:
  `_restore_conflicts` checks that the table exists, not its columns. The
  `INSERT ... BY NAME` fails with a raw DuckDB error or, if the new columns are
  a superset, succeeds with blanks in the new ones.
- **Gap 3.** The Data view shows the old type of an empty variable as current.
- **Duplicate owner.** `_data_kind` exists in both `provenance/data_view.py`
  and `provenance/run_report.py`.

## Decision: keep the tables at delete time

Not dropping them, nor their columns, because:
- undo re-inserts the rows into the existing table;
- SQL on the variable's view keeps returning no rows instead of an error;
- column names also live in `_variables.dtype`, which the column pickers read,
  so selections can still be set up before re-running.

The variables stay listed: they are part of the pipeline the user kept.

The rule: **an empty table has no shape of its own; the next save decides it.**

## Stage 1. Rebuild an empty table on the next save (scidb)

- New `RecordStore.has_rows(type_name)`: does `<Type>_data` hold any row
  (`SELECT EXISTS`). The one owner of "this table is empty", used by stages 1
  and 3. It reads the table itself, because it decides whether a DROP is safe.
- `_check_column_set`: ask `has_rows` FIRST. No rows -> drop the view and
  table, whatever the names and types; the caller's create-if-missing builds
  it. No comparison of types or storage kind is needed. With rows, the
  existing checks are unchanged.
- INFO log: old columns and types, and that the save's values now decide them.
- Cost: one `EXISTS` per `save_batch`.

Variants share one table, so this applies only once NO variant has data.

Tests (`test_column_set_changed.py`), each through the real `delete_variant`
or `clear_data`, then save, then load:
- scalar -> vector; integer -> fraction (exact value comes back); number -> text;
- dict with the same keys and new types; dict -> multi-row DataFrame, same names;
- a `to_db` variable with a new column type;
- V1 deleted while V2 has data: still `ColumnSetChangedError`;
- a save whose every record is skipped leaves the table as it was;
- `for_each` end to end: run, delete, change the function's output, run again.

## Stage 2. Undo checks the columns first (scidb)

`variant_delete._restore_conflicts`: for each trashed `<Type>_data` file,
compare its columns (`DESCRIBE SELECT * FROM read_parquet(...)`, new helper in
`trash.py`) with the live table's. A conflict when:
- the column names differ, in either direction;
- a type differs and `column_type_change(live, trashed)` is not `"same"`.

Message: `<Variable> was saved again with different columns since this delete
(added ..., missing ...)`. The GUI's undo already calls `restore_conflicts`
before writing, so it needs no change.

Tests (`test_variant_delete.py`):
- delete, re-save with new columns, restore: refused, nothing written;
- the same for a superset of columns, and for a changed type;
- delete, re-save with the same columns at another location: restore works;
- GUI: Ctrl Z reports the conflict and leaves rows and files alone.

Known limit: a dict re-saved as a DataFrame with identical names and types is
not caught, since the trash does not record the storage kind.

## Stage 3. The Data view says "no data" (scidb + GUI)

- scidb: one `data_kind(db, name)` replaces the two `_data_kind` copies. Its
  reply gains `has_data` (from `has_rows`).
- GUI: `DataKind.has_data`; `dataView.ts dataKindText` returns
  `no data (last saved as: <kind>)` when false. The column header's tooltip
  uses `dataKindText` too, so the two cannot disagree. Never saved: unchanged.

Tests: scidb (saved -> true; after delete and after clear -> false; after a
re-save -> true with the new type); `dataView.test.ts` for the text.

## Stage 4. No save changes a value (sciduckdb + scidb)

Added on approval. Reproduced first: with rows still stored, 2.7 saved into an
integer variable became 3. Wider than suspected: also inside ONE batch (a
for_each whose first result is an integer), for arrays (tables included), and
on load, where the last save's integer dtype truncated earlier fractions.

- sciduckdb: `widened_type` (numpy promotion) behind `column_type_change`, now
  for arrays too; numbers into BOOLEAN are refused; `merged_column_meta` keeps
  one metadata that fits old and new records; `join_record_columns` types a
  batch of dicts / single values over every record, `_with_batch_dtype` a
  table's array columns.
- scidb: `_reconcile_column_types` runs for dicts and single values too. A
  blank value fits any column.
- Tests: `test_no_value_changes_on_save.py`.

## Docs

- `docs/claude/variable-column-set.md`: the new rule, the type gap, why the
  tables are kept, the variants caveat, the undo check.
- `docs/claude/deleting-entries-with-data.md`: the new restore conflict.
- `docs/gui-manual-testing-todo.md`: delete V1, see "no data", re-run with a
  new type, Ctrl Z.

## Order and risk

Stages are independent; 1 first, since it is the actual bug. Main risk: stage
1 drops a table, but only with no rows, and the append-only guard separately
refuses `DROP TABLE` on a table that holds rows.

The user runs pytest. The standalone and webview bundles need a rebuild after
stage 3; the working tree already has uncommitted bundle changes.

## Out of scope

Different columns per variant, ALTER-based schema evolution (declined
2026-10-01). A dict re-saved as a table with the same names while rows exist
still fails with a raw DuckDB key error (loud, nothing written).
