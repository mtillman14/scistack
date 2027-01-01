# Plan: each struct record keeps its own fields

*Drafted 2026-12-31. Replaces the 2026-10-01 "no schema evolution" decision,
for struct outputs only.*

## Request

Subject 1 has EMG on muscles 1-10, subject 2 on muscles 11-20. Both must save
into `RawEMG`, and each subject must load back with exactly its own muscles.
Today the second subject is refused (separate runs) or skipped with only a
warning (same run).

Scope: outputs that are a **struct** (MATLAB struct / Python dict), like
`RawEMG`. Outputs that are **tables**, and structs held inside a table column,
keep today's rules.

## What changes for the user

Example: PLT003 has RVL, LVL, RHAM. PLT004 has RGM, LGM, RHAM.

| | today | after |
|---|---|---|
| save PLT004 after PLT003 | `ColumnSetChangedError` | saved; warning names new RGM, LGM and missing RVL, LVL |
| save both in one run | PLT004 skipped, run "finished" | both saved, same warning |
| records already stored | must be deleted | kept, unchanged |
| `RawEMG().load()` (MATLAB) | - | 1xN `BaseVariable` array; each `.data` is a struct with that record's own fields only |
| `RawEMG().load(as_table=true)` | - | one row per record; the `RawEMG` column is a cell array of structs, each with its own fields |
| `RawEMG.load()` (Python) | - | list; each `.data` is a dict with its own keys only |
| `RawEMG.load(as_df=True)` | - | one row per record; `data` holds the dicts |
| `for_each` input `RawEMG` | - | the function gets the record's own fields only |
| `for_each` input with `as_table=true` | - | one column per muscle in ANY record; blank where a record lacks it |
| `for_each` input `RawEMG("RVL")` | - | PLT003 runs; PLT004 is "no data: RawEMG has no field RVL here" (D3) |
| column pickers | - | list every muscle in any record |
| plots | - | a muscle's panel shows only the records that have it |

A field that was saved blank (`[]`, NaN) is still a field: it loads as blank.
A field that was never saved does not appear.

## Design

**Where a record's own fields are kept.** An empty database cell cannot mean
"not a field of this record": a saved NaN number is stored as an empty cell
too (checked 2026-12-31: `{a: 1.0, b: NaN}` stores `b` as NULL). So the data table
gets one hidden column, `__fields VARCHAR[]`: the record's own stored columns,
in the order it was saved.

- It is added only when a variable first has records with different fields.
  A variable whose records all match has no such column and costs nothing.
  Rule: no `__fields` column = every record has every column.
- `ALTER TABLE ... ADD COLUMN "__fields" VARCHAR[] DEFAULT [<stored columns>]`
  fills the existing rows in one statement. No migration script.
- It lives in the data table, so delete, undo and project bundles are expected
  to carry it with the row. Undo of a delete made before the column existed
  gets the DEFAULT, which is the right list. Stage 4 tests all three.

**Owners.**

| concept | owner |
|---|---|
| name of the hidden column, and telling it from data | `sciduckdb` (new, beside the `__tz` companions) |
| may this save's fields go into this table; adding columns | `DatabaseManager._check_column_set` (same owner, new answer) |
| a record's own fields on load | one new helper in `scidb/store/db_load.py`, used by both decoders |
| all fields of a variable | `_variables.dtype` (unchanged): the union, so pickers follow |

**When fields may differ:** stored variable and incoming value are both
structs (`multi_column`). Every other mismatch still raises
`ColumnSetChangedError`: tables, `to_db`, a struct into a table variable.
Types stay as strict as now: `RHAM` as text where it is stored as a vector is
still `ColumnTypeChangedError`.

## Stages

**1. Save (sciduckdb, scidb).**
- `infer_data_columns`: a struct batch's columns are the union over its
  records, each typed from the records that have it.
- `record_schema_mismatch`: no longer rejects missing or extra struct fields.
  An empty struct is still skipped.
- `_check_column_set`: adds the new columns and `__fields`; recreates the view.
- `_reconcile_column_types`: merged metadata keeps stored columns this save
  lacks (today it is rebuilt from the save alone, which was the old silent
  data loss). Includes `path_map` for nested structs.
- The Arrow fast path writes NULL for an absent field.
- All in the save's transaction: a failed save leaves no new columns.

**2. Load (scidb).** `_decode_records` and the bulk load's packed layout drop
the fields that are not the record's own. The spread layout keeps the union
and carries `__fields` for stage 3.

**3. for_each (scidb, scifor, MATLAB).** The struct rebuilt per combination
(`scifor` `_extract_data` / mapping rows, `matlab_loop.py`, `for_each.m`)
uses the record's own fields. `__fields` never reaches user code. Selecting an
absent field raises the existing `NoDataError`. `for_columns` skips absent
muscles the same way.

**4. Readers of the raw table.** Hide `__fields` from: `stored_data_column_types`,
`inspect/api.py`, `record_store.py`, `value_changes.py`, `model/query.py`,
`scistackplotdb/load.py`, the GUI's `variable_service.py`, and the variable's
SQL view. Plots drop absent cells. Check `rename.py`, `table_copy.py`,
`path_redaction.py` and `trash.py`, which must KEEP it.

**5. Docs.** Rewrite `variable-column-set.md` and section 3 of
`multi-column-save-schema.md`; add the decision to `decisions.md`; shorten the
`ColumnSetChangedError` text to the cases left.

## Logging

- WARN, once per save: `[save] RawEMG: fields differ between records: 2 new
  (RGM, LGM), 2 not in this save (RVL, LVL); 16 stored record(s) keep theirs`
- INFO: columns added to the table, with the time taken.
- DEBUG on load: number of distinct field sets and records in each.
- INFO: `no data` reason naming the variable and the absent field.

## Tests (targeted)

New `scidb/tests/test_struct_own_fields.py`: separate saves; one batch; both
orders; load, as_df and for_each return own fields; NaN and `[]` fields stay;
nested structs; matrix fields; selection of an absent field; `for_columns`;
old records' ids and values unchanged; failed save adds no column; delete,
undo and bundle round trip. New MATLAB case in `scimatlab/tests/matlab/scidb`
(run by CI or the user: no MATLAB here). New plot case in `scistackplotdb/tests`.

Existing, to run: `test_column_set_changed.py`, `test_clear_data.py`,
`test_empty_table_returns.py`, `test_struct_field_shapes.py`,
`test_for_columns.py`, `test_integration.py::TestSaveBatchSchemaValidation`
(`test_skips_partial_keys_record` changes to "saves"),
`scistackplotdb/tests/test_schema_key_data_columns.py`,
`tests/integration/test_dag_runs.py` (check whether its case is a struct).

CI tripwires: `tools/guard_tests.py`, append-only guard (`ALTER ... ADD`),
statement budget, golden snapshots, MATLAB/Python loop parity.

## Risks

- **What the old check caught:** renamed fields (`L_Idx` to `A_Idx`), a file
  that parsed only half its muscles, two functions writing unrelated structs
  into one variable. For structs these now save, with the WARN. Tables, where
  the 2026-10-01 rename happened, are still refused.
- **Two owners?** `__fields` (one record) and `_variables.dtype` (the union)
  answer different questions. A test asserts the union equals the columns.
- **Old values leaking?** A muscle stays in the pickers after the last record
  holding it is deleted, as columns already do for emptied variables.
- **New bug class:** a reader of the raw table that shows `__fields` or treats
  an absent field as blank. Stage 4 lists the readers found by search.
- **Simpler version considered:** fill absent muscles with `[]`. Rejected:
  every later function would have to handle empty muscles, and a NaN could not
  be told from "not recorded".
- **Downstream:** a function that assumes `data.RVL` exists fails for PLT004
  with MATLAB's own error. That is correct; use `isfield`/`fieldnames`.

## Decisions

**Settled by the user 2026-12-31: D1 (a), D2 (a), D3 (a), and `__fields` is
kept rather than storing NaN as NaN (SQL averages, no NaN for text/integers).**

- **D1. Which outputs?** (a) structs only **(recommended)**: covers EMG and
  keeps the rename check for tables; (b) tables too.
- **D2. How loud is a difference?** (a) log warning, save proceeds
  **(recommended)**; (b) refuse unless the variable is marked as allowing it.
- **D3. Selecting several muscles when a subject lacks one?** (a) "no data"
  for that subject **(recommended)**: the function never gets fewer columns
  than it asked for; (b) run with that column blank.

## Not in this plan

Tables with differing columns; structs inside table columns (they stay JSON
when rows differ); renaming a field across records; removing unused columns.

## As built (2026-12-31)

- **Stage 3 changed no loop.** A record that differs is folded into one struct cell before
  the loop (`scidb/run/own_fields.py`), the route nested structs already take. `for_each.m`
  changed only for `share_limits` over struct cells.
- MATLAB's no-data line for an absent field is the generic one; the log names the field.
- The WARN becomes INFO when records with the same set of fields exist.
- Added: field names differing only by case are refused.
- Added: the data checks and `verify` ignore fields a record lacks; exported figure code
  drops them.
