# Plan: batch-only save and load

Status: built 2026-12-11, uncommitted. Requested as "simplify both the save
and load paths to batch-only". Design and reasons:
`docs/claude/single-vs-batch-save-load.md`.

## Stage 1: save (done)

- `DatabaseManager.save` is `save_batch` with one item, in one transaction;
  it raises `ValueError` where the batch would skip the record.
- `save_batch` took over the two single-only behaviours: anchoring a direct
  save's non-schema kwargs in the graph, and converting `array.array` values.
- Removed `_save_native` and `_save_columnar`.
- `index=` on `Var.save` is accepted and ignored with a WARN (it never
  reached storage).
- Tests: `scidb/tests/test_one_save_path.py`.

## Stage 2: load (done)

- `load` and `load_all_as_df` share `_records_to_load`, `_stored_row_chunks`
  and `get_dtype_meta`. The per-record decoder is one function,
  `_decode_records`.
- The column-by-column fast path of `load_all_as_df` stays, with
  `_bulk_load_fallback_reason` as its bail-out owner.

## Stage 3: struct columns in the bulk load (done)

- `_assemble_df_from_records_and_data` rebuilds struct columns over the whole
  frame; the struct bail-out is gone from `_bulk_load_fallback_reason`.
- Measured: 400 records, 8000 rows, 0.53 s record by record, 0.10 s in bulk.
- Nested dicts still go record by record (left for later).

## Not done, and why

- One decoder. The per-record decoder and the fast path return different
  value types on purpose. Deleting the fast path needs a profile of a large
  `for_each` load first.

## Verification

- Snapshot of 17 storage cases: identical before and after (record ids,
  stored rows, column types, dtype, loaded values, both frame layouts).
- Targeted scidb tests (save, load, round-trip, where=, custom
  serialization). The full scidb suite was not run (slow); run it before
  committing.
- MATLAB suites not run.
