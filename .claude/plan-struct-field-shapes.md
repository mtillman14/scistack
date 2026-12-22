# Plan: a struct's fields get matching column types

You asked for vectors and matrices in one struct to be stored alike, with a stored column converted `DOUBLE` -> `DOUBLE[]` or `DOUBLE[]` -> `DOUBLE[][]` when later data shows it was really a vector or matrix.

## Are those the only conversions allowed?

For shape, yes: one level deeper, never back, never two levels at once. Three existing rules are not about shape and stay:
- Whole numbers -> `DOUBLE` when fractions arrive (3, then 2.7).
- A column with no values yet takes the type of the first real values.
- Numbers saved into a text column are stored as text; the column stays text.

Everything else is still refused, such as text into a number column.

## What you will see

- **SPM_EMG_6MWT:** `TA` (1x2) beside Nx2 fields is stored as `DOUBLE[][]`. MATLAB gets back 1x2; today it gets 2x1.
- **Two subjects, `TA` 1x2 and 3x2:** both are saved, in one run or in two. Today one is skipped, or the second save fails.
- **`{peak: 3.2, trace: [...]}`:** `peak` stays `DOUBLE`, unless some record's `peak` is a vector. Then the column becomes `DOUBLE[]` and stored values become length-1 vectors.

## The rules

- **Same field, whole save and stored column:** the deepest shape wins. A number becomes a length-1 vector.
- **Vector to matrix row:** only if every vector's length equals the one column count shared by all the matrices. Otherwise nothing is converted: a new record that doesn't fit is skipped with a warning, as now, and a clash with stored data is refused by name.
- **Neighbouring fields:** a vector field also becomes a matrix field when the matrix fields beside it, in the same struct, share that column count. Square matrices count too (D1).

## Stages

1. **sciduckdb, typing one save** (`codec.py`). Struct fields and single values are typed over all records by the functions tables already use (`_numbers_among_vectors`, `_vectors_among_matrices`). Add the neighbouring-fields rule for plain structs and for structs inside tables. The per-record check accepts whatever those rules can convert.
2. **sciduckdb + scidb, stored columns.** `column_type_change` gains the answer `deepen`. `_reconcile_column_types` applies it with one `ALTER TABLE` inside the save's transaction, and now runs for structs and single values too, not only tables. I tried the SQL on a scratch table with a primary key: values and blanks survive.
3. **scidb, undo.** Restoring deleted rows into a column converted since then wraps them the same way, instead of failing with a DuckDB cast error.
4. **Docs.** Update `struct-columns.md`, `multi-column-save-schema.md`, `duckdb-column-types.md`, `variable-column-set.md`.

**Also fixed by stages 1-2:** saving 2.7 into a whole-number struct field stores 3 today, silently. `variable-column-set.md` says this was fixed on 2026-12-16, but only the doc was committed, not the code. Array elements get the same fix.

## Logging

- INFO for each converted field: variable, field, old and new type, the reason (same field, neighbouring fields or stored column), and how many stored records changed.
- DEBUG when a vector beside matrices is left alone, with the lengths and column counts compared.

## Tests (targeted)

- New `scidb/tests/test_struct_field_shapes.py`: the SPM case; both record orders, in one save and in two; number then vector; `{peak, trace}` unchanged; mismatched lengths; blanks; nested structs; a length-3 vector beside a 3x3 matrix; 3 then 2.7; undo after a conversion; a failed save leaves the column unconverted.
- Changed on purpose: `test_skips_shape_mismatch_record` and `test_a_matrix_after_single_stances_is_still_refused` assert today's behaviour, as does the `DOUBLE` -> `DOUBLE[]` "refuse" row in `test_column_type_change_rule`.
- Existing: the two `sciduckdb/tests/test_mixed_*` files, `test_struct_table_columns.py`, `test_dict_record_roundtrip.py`, `test_variant_delete.py`, `test_batch_save_regression.py`.
- One MATLAB round-trip test in `TestTableRoundTrip.m`, for you or CI to run; I have no MATLAB here.
- CI tripwires: `tools/guard_tests.py`, and any test that counts SQL statements per save, since struct saves now also read the stored column types. No GUI bundle changes.

## Risks

- **One owner:** `column_type_change` answers "does this fit" for records within a save and for stored columns. The separate shape comparison in `record_schema_mismatch` goes; its checks for missing fields, extra fields and text beside numbers stay, each with a test. Undo uses the same conversion SQL as saving.
- A plot of a scalar field changes if that field later becomes a vector. The INFO line says when and why.
- A real list of 2 numbers beside Nx2 matrices is stored as a 1x2 row. Nothing in the data can tell them apart.
- A 3x1 field beside a 3x3 one, e.g. `{R: 3x3, t: 3x1}`, comes back to MATLAB as 1x3 (accepted in D1). The INFO line names the field.
- Record ids do not change, so nothing is re-run because of a conversion.

## Decisions (settled)

- **D1.** Always convert a vector whose length matches the column count of the matrices beside it, square matrices included.
- **D2.** The next SPM_EMG_6MWT save converts the stored `TA` column. No one-off script.

## Not in this plan

Converting back to a shallower type, 3-D arrays, `to_db` variables, and changing how `to_python.m` sends vectors.
