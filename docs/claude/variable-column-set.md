# Which columns a variable's table has

*Written 2026-10-01; struct records with their own fields added 2026-12-31. Read this before
changing how a DataFrame or dict variable's table is created, saved into or read raw.*

**In short:** a TABLE variable keeps the columns of its first save. A STRUCT variable
(MATLAB struct / Python dict) takes any fields, and each record keeps its own.

## How a variable's columns are fixed

Each variable is one DuckDB table, `<Type>_data`: `record_id` plus one column
per data column (a DataFrame's columns, or a dict's keys, or `value`). The
first save creates the table from that save's columns. `_variables.dtype` holds
the variable's column list: for structs the union over its records, which is what
the column pickers list.

## Struct records with their own fields

PLT003 has RVL, LVL, RHAM and PLT004 has RGM, LGM, RHAM: both save into `RawEMG`, apart or
in one run, and each loads with its own fields.

- A blank cell cannot mean "not a field of this record", because a saved NaN number is
  stored as NULL too. So the table gets one hidden column, **`__fields VARCHAR[]`**: the
  record's own stored columns, in its order. Owner: `sciduckdb/own_fields.py`.
- It is added the first time records differ (`_add_struct_fields`), with a `DEFAULT` that is
  the columns stored until then, which fills the old rows. Undo of an older delete gets the
  default too. `dtype_meta["own_fields"]` says the table has it. No such column = every
  record has every column.
- The save logs a WARN naming the new and missing fields, once per new SET of fields
  (INFO when records with that set exist). That line is the only sign of a field renamed by
  mistake.
- Field names that differ only by case are refused: DuckDB would store them in one column.

What reads see:

| reader | a field the record lacks |
|---|---|
| `load()`, `load_all_as_df` (packed) | not in the struct |
| `for_each` input | not in the struct (`run/own_fields.py` folds each record into one struct cell, the nested-struct route, so neither loop changed) |
| several records to one call | a list of dicts / MATLAB cell array of structs |
| `as_table=True`, a whole variable inside `Merge`, `layout="spread"` | the column is there, blank |
| a selected field, `Merge` and `for_columns` included | "no data" for that location |
| plots | no row (`VariableFrame.own_fields`); exported code drops it (`FactorInfo.partial`) |
| data checks (`inspect/cells.py`), `verify` | not counted, not compared |

**A new reader of the raw table** (`SELECT *`, `information_schema`) must hide `__fields`
(`without_own_fields`, `take_own_fields`) and must not count an absent field as blank. Code that
COPIES rows (trash, rename, bundles) must keep it.

## What happens when a later save's columns differ

`DatabaseManager._check_column_set(table_name, variable_class, columns)` is the
one owner. `save_batch` calls it before its create-if-missing block
(`_prepare_batch_table`, and `_ensure_columnar_table` for a `to_db` variable).
Every save is a `save_batch` (single-vs-batch-save-load.md).

| situation | result |
|---|---|
| same column set | goes on to the type check below |
| different, stored and new are both structs | columns added, each record keeps its own fields (above) |
| different, table holds no rows | table and view dropped, rebuilt from this save (INFO log) |
| different, a table or `to_db` variable with records | `ColumnSetChangedError`, nothing written |

The error names the columns added and missing and how many records exist. It
gives the two ways out: save the output into a **new variable**, or **delete
the variable's existing records** (GUI: Variants popup -> Delete, which deletes
`<Type>_data` rows and cascades downstream) and run again. The empty-table
rebuild is what makes the second one work.

In a `for_each` run the error is caught per output and re-raised inside
`OutputSaveError` (see `matlab-run-completion.md`), so a MATLAB run is reported
failed with this message.

## An emptied variable

After a delete or a clear the table stays, with its old columns, until the
next save.

- **Why the table is not dropped at delete time:** undo re-inserts the rows
  into it; SQL on the variable's view keeps returning no rows instead of "does
  not exist"; and the column names also live in `_variables.dtype`, which the
  column pickers read, so selections can be set up before re-running.
- **Other column names** rebuild the table (`_check_column_set`); **other
  types** convert the empty column (`_reconcile_column_types`).
- **Variants share one table.** Deleting V1 while V2 has data frees nothing:
  a different column set is still refused.
- **Undo after a re-run:** `variant_delete._restore_conflicts` refuses rows
  whose types no longer fit the live table. Rows from before a `deepen` are
  wrapped (`trash.insert_files`). Different column NAMES are not checked yet.

*Not built, though planned in `.claude/plan-empty-variable-columns.md`:
`RecordStore.has_rows`, one `data_kind` owner, and the Data view's "no data
(last saved as ...)".*

## Types: a save never changes a value to fit

*Rewritten 2026-12-22. The 2026-12-16 version described code that was never
committed (only this page was); these rules are in the code now.*

`DatabaseManager._reconcile_column_types` runs right after the column-set
check, for tables, dicts and single values (not `to_db`). The rule is
sciduckdb's `column_type_change(stored, incoming)`; arrays are judged by their
element type:

| answer | example | result |
|---|---|---|
| `same` | BIGINT into DOUBLE | stored as it is |
| `widen` | DOUBLE into BIGINT, DOUBLE[] into FLOAT[] | column becomes `widened_type` (numpy's promotion) |
| `as_text` | number into VARCHAR | stored as text |
| `wrap` | DOUBLE into DOUBLE[], DOUBLE[] into DOUBLE[][] | stored as a vector of length 1 / a one-row matrix |
| `deepen` | DOUBLE[] into DOUBLE, DOUBLE[][] into DOUBLE[] | column converted one level deeper, stored values wrapped |
| `refuse` | text into a number, a matrix into a number column | `ColumnTypeChangedError`, nothing written |

`wrap` and `deepen` are the only shape changes, one level at a time and never
back; a vector is a matrix row only when its length is the column count
(`struct-columns.md`). A column with no values yet takes any type. A blank
(None / NaN) dict field or single value fits any column and changes nothing.
Numbers and BOOLEAN count as `same`, as before.

**Within one batch** the first record does not decide alone:
`join_record_columns` (dicts, single values) and `_batch_column_type` (tables)
judge every record. A record that does not fit is skipped for dicts and single
values, and refuses the save for tables.

**On load** there is one metadata per column, and every record is cast to it.
`merged_column_meta` therefore widens its dtype to hold the old and new
records. With the last save's `int64` alone, an earlier `[1.5, 2.7]` loaded as
`[1, 2]`.

Consequence: integers saved beside fractions load as floats (3 -> 3.0), and a
variable given arrays of several dtypes loads them all with the one that holds
them all.

Values rounded before this (2.7 stored as 3) are not recoverable from the
database: re-run the step.

## Before 2026-10-01

- A **new** column failed as DuckDB `Binder Error: Table "X_data" does not have a
  column with name "..."`, which said nothing about why.
- A **missing** column *succeeded*. The insert left it NULL, and the
  `_variables.dtype` overwrite dropped it from the column list, so OLD records
  loaded without it. That was silent data loss on read.

## Not done

On 2026-10-01 the user declined any change of columns. For structs that was replaced on
2026-12-31 (`decisions.md` D-2026-12-31-2). Still so for **tables**, where a rename (`L_Idx`
to `A_Idx`) is the likelier cause, and for structs inside a table column. A field is never
removed from the table, so pickers keep listing it after its last record is deleted.

Tests: `scidb/tests/test_struct_own_fields.py`,
`scistackplotdb/tests/test_struct_own_fields_plots.py`,
`scidb/tests/test_column_set_changed.py`,
`scidb/tests/test_struct_field_shapes.py`,
`scidb/tests/test_dataframe_leading_missing_column.py`.
