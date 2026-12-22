# Struct-valued table columns

Built 2026-12-11 from `.claude/plan-flatten-struct-table-columns.md`.

## The rule

A table (DataFrame) column that holds a struct (a dict) in every row is stored
as one DuckDB column per leaf field, named `<column>.<dot.path>`:

| table column `segmented_data` holds | stored columns |
|---|---|
| `{RHAM: vector, RRF: vector}` | `segmented_data.RHAM DOUBLE[]`, `segmented_data.RRF DOUBLE[]` |
| `{left: {stance: 0.6}, label: "a"}` | `segmented_data.left.stance DOUBLE`, `segmented_data.label VARCHAR` |

Each field column is typed like any other table column. Loading rebuilds the
struct, so code sees the table it saved. A struct returned on its own (not in
a table) was already stored this way (`multi_column` mode, `_flatten_dict`).

Before this, such a column was `JSON`. The plot loader treats JSON as text, so
`SegmentedEMG.segmented_data` was listed under "SegmentedEMG (text)" and no
muscle could be plotted (scistack-debug.log 2026-12-11).

## What stays JSON

The column stays one JSON column, with one WARN per save naming the column and
the reason, when:

- the rows do not all have the same fields
- a field is a struct array (a list of structs)
- a struct, or a struct inside it, has no fields
- some rows hold a struct and others hold something else
- a field column's name is already a column of the table

## Owner: `sciduckdb/codec.py`

| function | does |
|---|---|
| `_find_struct_columns` (in `infer_data_columns`) | decides, over the whole batch; logs INFO (flattened) or WARN (stays JSON) |
| `expand_struct_columns` (in `bulk_df_to_storage_rows`) | struct column -> field columns, for the values |
| `nest_struct_columns` | field columns -> struct column, on load |

`dtype_meta["struct_columns"]` is `{column: {stored column: [path, ...]}}`.
`dtype_meta["df_columns"]` keeps the table's own names; `dtype_meta["columns"]`
lists the stored ones.

scidb's part is small:

- **Save**: nothing. Both save paths type and convert through the codec. The
  content hash is taken from the table as given, so record ids do not depend
  on the expansion.
- **Load**: two callers of `nest_struct_columns`, one per decoder
  (single-vs-batch-save-load.md): `_decode_records` rebuilds one record's
  table, and the bulk fast path (`_assemble_df_from_records_and_data`)
  rebuilds every record's rows in one call. Until 2026-12-11 the bulk load
  sent these variables record by record; a 400-record, 8000-row load measured
  0.53 s that way and 0.10 s in bulk. `data_column_names` answers with the
  table's own columns (`df_columns`), not the stored field columns.

Readers of the data table itself (`RecordStore.long_frame` for plots, the GUI
data view) see the field columns. That is what plotting needs: each is a level
of the `ColName` field factor.

## Selecting a struct column

A `ColumnSelection` selects the whole struct, by the table's own column name.
There is no selection of one field; the function reads the field.

`table_data_columns(dtype_meta)` (`scidb/store/db_load.py`, exported as
`scidb.table_data_columns` for the GUI) owns "which
columns does this variable's table have". It answers `df_columns` for these
variables. Its readers:

- `DatabaseManager.data_column_names` (what a load returns; `for_columns`)
- the GUI column picker, `variable_service.input_columns` (function node
  Inputs, Merge ports, glue panel)

Until 2026-12-11 the picker read `dtype_meta["columns"]` itself and offered
the 10 stored fields of `SegmentedEMG.segmented_data`. A run with them ticked
failed in all 44 iterations: `Column 'segmented_data.RHAM' not found`
(scistack-debug.log). A node config saved before the fix still names the
fields; open the node's Inputs and tick `segmented_data` (or Deselect all).

The not-found error (`scifor/foreach.py` `_apply_column_selection`, MATLAB
`+scifor/for_each.m` `apply_column_selection_on_table`) now adds, when the
missing name is `<column>.<something>`, that the column holds a struct and
should be selected itself.

The plot catalog and the data view still list the stored field columns
(previous section). That is a different question: which numeric fields exist.

Tests: `scistack-gui/tests/test_input_columns.py`,
`scifor/tests/test_foreach_standalone.py`
(`test_selecting_a_field_of_a_struct_column_...`),
`TestSciforForEachFeatures.m` (`test_column_selection_of_struct_*`).

## Numbers beside vectors

`_numbers_among_vectors` (stage 3): a column, or a struct field, that holds a
number in some rows and a 1-D numeric vector in others is a vector column. A
lone number is stored, and loads back, as a vector of length 1. The element
type holds every cell (an integer vector beside 2.5 is `DOUBLE[]`).

Not covered: numbers beside length-1 arrays only (typed from the first cell,
either type stores them), text beside vectors, numbers beside matrices.

A later save follows the same rule in either order: see "Across saves" below.

## Vectors beside matrices

`_vectors_among_matrices` (2026-12-21): `to_python.m` hands every MATLAB
vector over as 1-D, so an N x 2 field with N = 1 (`leftStanceStartStop` of a
trial with one stance) arrives as a vector of length 2 beside matrices. The
column is a matrix column; the vector is stored, and loads back, as a matrix
of one row. This holds only when the vector's length is the column count of
every matrix; otherwise the save raises a `TypeError` naming the column. An
empty cell (`[]`, 0 x 0) fits a vector or a matrix column.

## Fields of one struct

`_match_neighbours` (2026-12-22): a vector field becomes a matrix field when
the matrix fields beside it, in the same struct, all have one column count and
every vector has that length. It is what tells that one record's `TA` (1x2)
beside `HAM` (Nx2) is a matrix: `SPM_EMG_6MWT`, scistack-debug.log 2026-12-22.
It holds for a plain struct and for a struct in a table column; a nested struct
compares only its own fields.

- MATLAB then gets 1x2 back. A 1-D vector loads as a column, so it was 2x1.
- Square matrices count too (user decision): `t` (3x1) beside `R` (3x3) comes
  back as 1x3.
- Numbers are never changed by their neighbours. `{peak: 3.2, trace: [...]}`
  keeps `peak` as `DOUBLE`, or it could no longer be plotted as a scalar.
  `peak` becomes a vector only when some record's `peak` is one.
- When every field has one row, nothing says "matrix": all are `DOUBLE[]`
  until a later record shows it.

## Across saves

A save in which EVERY row has one stance holds only numbers and vectors, so on
its own it is typed `DOUBLE` / `DOUBLE[]`. A deeper stored column stands
(`column_type_change`: `wrap`, applied by `_reconcile_column_types`): numbers
go into a `DOUBLE[]` column as vectors of length 1, vectors into a `DOUBLE[][]`
column as one-row matrices when their length is the column count of every
stored matrix (`_fits_wrapped` reads it from the data). Refused when the
element type cannot hold the values (2.5 into `BIGINT[]`).

The other order (`deepen`, 2026-12-22): the first save has only single rows and
a later one has vectors / matrices. The column is converted one level deeper
with one `ALTER TABLE` in the save's transaction, and each stored value is
wrapped (`deepen_sql`, the SQL twin of `_vector_cell_to_storage`). Stored
vectors become rows only when all of them, and the incoming matrices, share one
length; otherwise `ColumnTypeChangedError`. Never two levels at once, never
back.

Undo follows: `trash.insert_files` wraps rows deleted before the conversion
with the same SQL, and `_restore_conflicts` refuses them when their lengths do
not fit.

## Limits

- The table's own column names are the interface. `Var["segmented_data"]`
  selects the struct; `Var["segmented_data.RHAM"]` is not a column. See
  "Selecting a struct column" below.
- A row saved without a struct loads back as a struct of empty fields: NULL in
  every field column is all that is stored.
- A save whose struct column is missing in EVERY row is typed as an empty text
  column and does not match the stored field columns (untested).
- Variables that already hold a JSON struct column are not migrated. Their
  next save is refused with `ColumnSetChangedError` (1 new
  `segmented_data.RHAM`, 1 missing `segmented_data`; checked 2026-12-11),
  which names the two ways out: a new variable, or delete the variable's
  existing records and run again (`variable-column-set.md`).
- `_flatten_dict` drops a field whose value is an empty struct in
  `multi_column` mode; the table path refuses such a column instead.

## The February 2026 format

`_unflatten_struct_columns` (`scidb/store/db_helpers.py`) reads an older
format: `custom` records whose `struct_columns` is
`{column: {"paths", "array_leaves", "col_position"}}`, array leaves stored as
JSON text. Its writer lost its caller in the DataFrame storage redesign
(`4f85f5b8`) and was removed 2026-12-11. The reader stays for databases
written before that. The two formats never meet: the old one is on `custom`
records only.

## Tests

- `sciduckdb/tests/test_struct_table_columns.py`: the rule, round trip, what
  stays JSON
- `sciduckdb/tests/test_mixed_scalar_vector_cells.py`: numbers beside vectors
- `sciduckdb/tests/test_table_storage_rows.py`: single and batch saves convert
  a table the same way
- `scidb/tests/test_struct_table_columns.py`: save, load, bulk load
- `scidb/tests/test_struct_table_columns_foreach.py`: produced by a
  `distribute` step, consumed by the next
- `scidb/tests/test_bulk_load_fallback.py`: which variables load record by
  record
- `scistackplotdb/tests/test_struct_table_columns.py`: the fields are 1-D
  fields of the plot catalog
- `scimatlab/tests/matlab/scidb/TestTableRoundTrip.m`:
  `test_save_struct_column_one_duckdb_column_per_field`,
  `test_foreach_distribute_struct_column_with_one_sample_row`
- `sciduckdb/tests/test_mixed_vector_matrix_cells.py`: vectors beside matrices
- `scidb/tests/test_struct_field_shapes.py`: neighbouring fields, both orders in
  one save and in two, blanks, undo
