# Plan: store a struct-valued table column as one column per field

Status: proposed 2026-12-11, not approved. No code written.

## Problem

A function returns a table with a struct-valued column (`segmented_data`, fields
`RHAM`, `RRF`, ...). In DataFrame mode a dict cell is typed `JSON`
(`sciduckdb/codec.py`, `_infer_duckdb_type`), so:

- the plot loader lists it as text (`_OPAQUE_TYPES`) and it cannot be plotted;
- nothing at save time says so.

A struct returned directly (dict mode) is already flattened to one column per
leaf (`_flatten_dict`, `path_map`). The two modes disagree.

## History (Chesterton)

- Feb 2026 (`0557c1d2`): `_flatten_struct_columns` / `_unflatten_struct_columns`
  added in scidb for GAITRite tables. Array leaves were JSON strings.
- Feb 2026 (`4f85f5b8`, dataframe storage redesign): DataFrames moved to native
  per-column types. The flatten CALL was dropped; dict cells fell through to
  JSON. No decision about struct columns is recorded.
- Today: `_flatten_struct_columns` has no caller. `_unflatten_struct_columns` is
  still read by `_deserialize_custom_subdf` for old `custom` records.

## Rule

A table column is flattened when every non-empty cell in the batch is a scalar
struct with the same leaf paths. It is stored as columns named
`<col>.<leaf.path>`, each typed like any other table column (a vector leaf is
`DOUBLE[]`). A load rebuilds the struct column, so the saved table round-trips.

Anything else (struct arrays, rows with different fields) stays JSON, with one
WARN per save naming the column and the reason.

## Owner

`sciduckdb/codec.py`, beside `_flatten_dict` / `unflatten_dict`:

- `expand_struct_columns(df) -> (df, struct_columns)`
- `nest_struct_columns(df, struct_columns) -> df`
- `dtype_meta["struct_columns"] = {col: {"paths": [...], "position": n}}`;
  `df_columns` keeps the ORIGINAL names.

## Stages (one commit each)

1. **Find the choke points.** Saves type frames in `db_save._save_native` and
   `db_save_batch.save_batch`, and hash before that. Loads rebuild frames in
   three places (`db_load` x2, the bulk chunk path). Decide whether one
   save-side and one load-side call can serve all of them; if not, say so
   before writing code.
2. **Codec functions + tests** (sciduckdb): round trip, nested structs, vector
   leaves, missing cells, non-uniform cells stay JSON with the WARN.
3. **Mixed scalar / vector cells.** `_batch_column_type` types a column from
   its first non-empty cell. A batch holding both a scalar and a vector in one
   column must become `DOUBLE[]` with scalars stored as length-1. Needed for
   the user's data regardless of flattening.
4. **Save + load wiring** (scidb), logging the expansion at INFO. Integration
   test: `for_each(distribute=...)` returning a table with a struct column,
   then load, then ColumnSelection of the struct column by its original name.
5. **MATLAB round trip**: a `TestTableRoundTrip` case (table with struct column
   in, same table out).
6. **Plot**: test that the leaves are numeric fields of the `ColName` factor.
7. **Retire** the dead `_flatten_struct_columns`; write
   `docs/claude/struct-columns.md`.

## Open decisions

- Rebuild the struct on load (proposed) or leave flat `col.leaf` columns.
- Existing variables that already hold a JSON struct column (GAITRite): their
  next save brings a different column set. Proposed: no migration; the save
  says what changed and the user re-runs.
- `startHSidx` is a scalar field beside 1-D fields. Out of scope here.

## Stage 1 findings (2026-12-11)

Decision: the struct IS rebuilt on load (user, 2026-12-11).

### Save side: no scidb change needed

Both save paths (`db_save._save_native`, `db_save_batch`) take their columns
from `codec.infer_data_columns` and their values from
`codec.dataframe_to_storage_rows` / `codec.bulk_df_to_storage_rows`. Expanding
inside the codec covers both. The content hash is taken from the ORIGINAL
frame before either call, so record ids do not depend on the expansion.

### Load side: one rebuild site

Frames are rebuilt in two places, not three (`foreach_load.py:309` only reads
column names):

- `db_load.load()`, dataframe branch (per record)
- `db_load._assemble_df_from_records_and_data` (bulk fast path)

`load_all_as_df` already leaves the fast path for `custom` and `nested`
variables and goes through `_load_as_df_via_iterator` -> `load()`. Adding
`struct_columns` to that bailout leaves `load()` as the only rebuild site.
Cost: bulk loads of such a variable take the slower per-record path.

Direct readers of `<Type>_data` (plot `RecordStore.long_frame`, GUI
`variable_service`) see the flat leaf columns, which is what plotting wants.

### Simplifications

- IN this work: `dataframe_to_storage_rows` (per cell) and
  `bulk_df_to_storage_rows` (per column) are two implementations of one
  conversion and already differ (only bulk wraps a scalar into an array
  column, counts NaN, logs datetimes). Make the single-frame function call the
  bulk one. Needs the existing codec tests green first.
- IN this work: the four identical 10-line bailout calls in `load_all_as_df`
  become one condition with a logged reason.
- NOT in this work (backlog, hot spot): `save()` / `_save_native` duplicates
  `save_batch` (own CREATE TABLE, row-by-row INSERT, record rows). Whether
  `save()` can be `save_batch` of one item is unverified (`index=`, direct-save
  kwargs, custom path, duplicate-location check).
- NOT in this work: merging `load()`'s dataframe branch with the fast path.

## Progress

- 2026-12-11 `cb597dac`: the two simplifications (one table-to-rows
  conversion; one bulk-load bail-out owner, `_bulk_load_fallback_reason`).
- 2026-12-11 stage 2: codec functions `expand_struct_columns` /
  `nest_struct_columns`, detection in `infer_data_columns`
  (`_find_struct_columns`), expansion in `bulk_df_to_storage_rows`.
  `struct_columns` is `{column: {stored column: path}}`.
  The scidb load wiring from stage 4 (bail-out reason + the rebuild in
  `load()`) moved INTO this commit: the codec change alone made scidb save
  flattened columns that loaded back as an empty struct column.
  Tests: `sciduckdb/tests/test_struct_table_columns.py`,
  `scidb/tests/test_struct_table_columns.py`.

Left for stage 4: INFO line at save, `for_each(distribute=...)` integration
test, ColumnSelection / `for_columns` of a struct column by its own name
(`data_column_names` answers None for these variables today, like nested
dicts).

## Found on the way, NOT fixed here

- FIXED 2026-12-11 (own commit, with a blank BOOLEAN cell that made `load()`
  raise): a blank cell of a TEXT column in a table loaded as the text `'nan'` through
  `load()` and as float NaN through the bulk path (checked 2026-12-11 with
  `pd.DataFrame({"name": ["a", None]})`). `storage_to_python` does
  `str(value)` on the NaN that `fetchdf` returns for NULL.
- A blank cell of a VECTOR column is stored `[NULL]` and loads `[NaN]`.
- `_flatten_dict` drops a field whose value is an empty struct (dict mode);
  the table path refuses such a column instead (stays JSON, WARN).
- A save whose struct column is missing in EVERY row is typed as an empty text column, so it does not match stored field columns (untested edge).
- 2026-12-11 stage 3: `_numbers_among_vectors` in `_batch_column_type`. A
  column (or struct field) holding numbers AND 1-D numeric vectors is a
  vector column; a lone number is stored, and loads back, as a vector of
  length 1. Element type holds every cell (int vector + 2.5 -> DOUBLE[]).
  Untouched: numbers beside length-1 arrays only, text beside vectors,
  numbers beside matrices. A stored scalar column still refuses a later
  save of vectors (`column_type_change`: depth differs).
  Tests: `sciduckdb/tests/test_mixed_scalar_vector_cells.py`.
- 2026-12-11 stage 4: the INFO line naming the stored field columns (codec,
  once per save) and `scidb/tests/test_struct_table_columns_foreach.py`:
  `for_each(distribute=...)` returning a table with a struct column, the next
  step receiving the table whole or the struct by `Var["segmented_data"]`,
  and a re-run skipped as up to date.
  A stored field column is NOT selectable by its stored name
  (`Var["segmented_data.RHAM"]`): the table's own names are the interface.

Still open: stage 5 (MATLAB round trip test), stage 6 (plot test), stage 7
(retire `_flatten_struct_columns`, write docs/claude/struct-columns.md).

Seen in passing, not touched:
- Python refuses `distribute="cycle"` when the returned table has a `cycle`
  column; the MATLAB run in the log saved such a table. Parity unchecked.
- That refusal, and a column selection naming a column that does not exist,
  are reported as "SciStack internal error, not caused by your code".
- 2026-12-11 stages 5-7: MATLAB tests added to `TestTableRoundTrip.m`
  (`StructTableVar`; WRITTEN BUT NOT RUN, no MATLAB in the devcontainer);
  `scistackplotdb/tests/test_struct_table_columns.py`; the dead
  `_flatten_struct_columns` writer and its two helpers removed, the old reader
  kept and documented; `docs/claude/struct-columns.md` written.

Status: all seven stages done. Open: the user runs the MATLAB suite and the
full scidb suite.
