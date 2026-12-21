# A variable keeps the columns of its first save

*Written 2026-10-01, types and emptied variables added 2026-12-16. Read this before changing how a DataFrame or dict variable's
table is created or saved into.*

## How a variable's columns are fixed

Each variable is one DuckDB table, `<Type>_data`: `record_id` plus one column
per data column (a DataFrame's columns, or a dict's keys, or `value`). The
first save creates the table from that save's columns. `_variables.dtype` holds
the variable's single column list, and loading rebuilds every record's
DataFrame from it (`_assemble_df_from_records_and_data`). There is no
per-record column set, which is why one table cannot hold records with
different columns.

## What happens when a later save's columns differ

`DatabaseManager._check_column_set(table_name, variable_class, columns)` is the
one owner. `save_batch` calls it before its create-if-missing block
(`_prepare_batch_table`, and `_ensure_columnar_table` for a `to_db` variable).
Every save is a `save_batch` (single-vs-batch-save-load.md).

| situation | result |
|---|---|
| table holds no rows | table and view dropped, rebuilt from this save: names, types and storage kind (INFO log) |
| same column set | goes on to the type check below |
| different, table holds records | `ColumnSetChangedError`, nothing written |

The error names the columns added and missing and how many records exist. It
gives the two ways out: save the output into a **new variable**, or **delete
the variable's existing records** (GUI: Variants popup -> Delete, which deletes
`<Type>_data` rows and cascades downstream) and run again. The empty-table
rebuild is what makes the second one work.

In a `for_each` run the error is caught per output and re-raised inside
`OutputSaveError` (see `matlab-run-completion.md`), so a MATLAB run is reported
failed with this message.

## An emptied variable has no shape of its own

After a delete or a clear the table stays, with its old columns, until the
next save rebuilds it. `RecordStore.has_rows` is the one owner of "empty".

- **Why the table is not dropped at delete time:** undo re-inserts the rows
  into it; SQL on the variable's view keeps returning no rows instead of "does
  not exist"; and the column names also live in `_variables.dtype`, which the
  column pickers read, so selections can be set up before re-running.
- **Variants share one table.** Deleting V1 while V2 has data frees nothing:
  a different column set is still refused.
- **The Data view says so:** `RecordStore.data_kind` (the one owner, also used
  by the run report) carries `has_data`; false reads "no data (last saved
  as: ...)".
- **Undo after a re-run:** the live table may have changed shape since, so
  `variant_delete._shape_conflict` refuses a restore whose rows no longer fit
  (other names, or a type that is not `"same"`). Not caught: a dict re-saved
  as a table with identical names and types (the trash has no storage kind).

Until 2026-12-16 only the NAMES were compared, so an emptied variable kept its
old types: scalar -> vector failed, and 2.7 was stored as 3.

## Types: a save never changes a value to fit

`DatabaseManager._reconcile_column_types` runs right after the column-set
check, for tables, dicts and single values (not `to_db`). The rule is
sciduckdb's `column_type_change(stored, incoming)`; arrays are judged by their
element type:

| answer | example | result |
|---|---|---|
| `same` | BIGINT into DOUBLE | stored as it is |
| `widen` | DOUBLE into BIGINT, DOUBLE[] into FLOAT[] | column becomes `widened_type` (numpy's promotion) |
| `as_text` | number into VARCHAR | stored as text |
| `wrap` | DOUBLE into DOUBLE[], DOUBLE[] into DOUBLE[][] | tables only: stored as a vector of length 1 / a one-row matrix (`struct-columns.md`) |
| `refuse` | text into a number, array into a scalar column, number into BOOLEAN | `ColumnTypeChangedError`, nothing written |

A column with no values yet takes any type. A blank (None / NaN) dict field
or single value fits any column and changes nothing.

**Within one batch** the first record does not decide alone:
`join_record_columns` (dicts, single values) and `_batch_column_type` (tables)
widen over every record.

**On load** too: there is one metadata per column, and every record is cast to
it. `merged_column_meta` therefore widens its dtypes to hold the old and new
records. With the last save's `int64` alone, an earlier `[1.5, 2.7]` loaded as
`[1, 2]`.

Consequence: integers saved beside fractions load as floats (3 -> 3.0).

Until 2026-12-16 all this ran for table columns of plain numbers only. Single
values, dicts and arrays were cast silently (2.7 -> 3; in a dict of vectors,
[1.5, 2.7] -> [1, 2]). Values stored that way are not recoverable from the
database: re-run the step.

## Before 2026-10-01

- A **new** column failed as DuckDB `Binder Error: Table "X_data" does not have a
  column with name "..."`, which said nothing about why.
- A **missing** column *succeeded*. The insert left it NULL, and the
  `_variables.dtype` overwrite dropped it from the column list, so OLD records
  loaded without it. That was silent data loss on read.

## Not done (user decision 2026-10-01)

Schema evolution (ALTER TABLE ADD COLUMN, a union column list, per-record
column sets) and a confirm-and-delete popup were both considered and declined.
The message explains the fix instead.

Tests: `scidb/tests/test_column_set_changed.py`,
`scidb/tests/test_no_value_changes_on_save.py`,
`scidb/tests/test_variant_delete.py::TestRestoreIntoAChangedShape`.
