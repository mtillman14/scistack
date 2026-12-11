# One save path, one load engine

*Written 2026-12-11; the collapse described here was built the same day. Read
this before adding behaviour to `save`, `save_batch`, `load` or
`load_all_as_df`.*

## Save: every save is `save_batch`

`DatabaseManager.save_batch` (`scidb/store/db_save_batch.py`) is the save.
`DatabaseManager.save` (`scidb/store/db_save.py`, reached from `Var.save`
through `save_variable`) is `save_batch` with one item, inside one
transaction. It adds two things only:

- the warning when no metadata key matches the schema keys;
- **it raises where a batch skips.** A batch drops a record that has nothing
  to store (an empty dict, a table with no rows) and reports it in `skipped`.
  A direct save of one record raises `ValueError("<Type> was not saved:
  <reason>")` from that reason.

Callers of `save_batch`: `save` (above), `for_each` (`_save_one_batch`),
`Var.save_from_dataframe`, `Var.save(df)` when the frame has schema-key
columns, and the MATLAB bridge (`save_batch_bridge`).

### What the batch owns that the single save used to own alone

| Behaviour | Where it lives now |
|---|---|
| Non-schema kwargs of a direct save anchored in the graph (`record_direct_save`) | `RecordStore.write_batch_rows`, from `BatchRows.direct_kwargs` |
| `array.array` values of a dict turned into numpy arrays | `_array_values_as_numpy`, first step of `_plan_batch_rows` |

**Which records are direct saves:** `_direct_save_kwargs` decides. A record
whose version keys hold `__invocation_id` was produced by an invocation
(`for_each` stamps it, `record_run` writes its graph) and is not anchored.
Any other record's non-`__` version keys are anchored. If a new caller saves
`for_each`-like records through `save_batch`, it must stamp
`__invocation_id` or its constants become `__save__` kwargs.

### History (why this doc exists)

Until 2026-12-11 `save` was a second full implementation (`_save_native`,
`_save_columnar`: its own table creation, inserts, `_record` rows). The two
had drifted:

- `Var.save(df_with_schema_columns, note="v1")` went through the batch, which
  did not anchor `note`, so `Var.load(note="v1")` found nothing.
- A dict of `array.array` values failed in a batch ("Object of type array is
  not JSON serializable"). The MATLAB bridge can produce those.

A snapshot of 17 storage cases (scalars, arrays, dicts, nested dicts, tables
with vector / struct / datetime columns, a `to_db` class) gave identical
record ids, stored rows, column types, `_variables.dtype` and loaded values
before and after the collapse. `tests/test_one_save_path.py` holds the two
entry points together.

### Removed

- `_save_native`, `_save_columnar` (its `dict_of_arrays` / `struct_columns`
  parameters had no caller).
- The effect of `index=` on `Var.save`. It never reached storage: it was set
  on the `to_db` frame and dropped by the insert. The argument is still
  accepted and logs a WARN.

`dataframe_to_storage_rows` (sciduckdb) has no scidb caller any more; it is
`bulk_df_to_storage_rows` over one frame and is kept as sciduckdb API.

## Load: one engine, two decoders

There never was a single-record load in the store. `load` fetches every
matching record in bulk and `Var.load(...)` picks from that, so "load one" is
already a special case of the batch. What was duplicated was the engine
under `load` and `load_all_as_df`. It now has one owner per step
(`scidb/store/db_load.py`):

| Step | Owner | Used by |
|---|---|---|
| Which records (metadata, `where=`, branch-params filter) | `_records_to_load` | `load`, `load_all_as_df` |
| Fetch stored rows, chunked | `_stored_row_chunks` | `load`, `load_all_as_df` |
| Stored dtype | `get_dtype_meta` | `load`, `load_all_as_df`, `data_column_names` |
| Per-record value | `_decode_records` | `load` (and so the bulk fallback) |
| Column-by-column frame | `_assemble_df_from_records_and_data` | `load_all_as_df` fast path |

### Why two decoders stay

They return different things on purpose:

- `_decode_records` returns each record's Python value as it was saved: a
  saved `True` / `42` loads as `bool` / `int` (not `np.True_` / `np.int64`,
  which hash differently on a re-save), a nested dict is rebuilt, a struct
  column is re-nested, `from_db` is called per record.
- The fast path keeps typed pandas columns and never builds a per-record
  value. `for_each` input loading depends on its speed
  (`matlab-load-performance.md`, `table-concat-optimization.md`).

`_bulk_load_fallback_reason` is the one owner of "this variable cannot be
assembled column by column"; those variables go through `load` and
`_load_as_df_via_iterator`. The reasons left are a `to_db` / `from_db` class,
an overridden `__init__`, custom-stored data, and a nested dict.

Struct-valued table columns load in bulk since 2026-12-11
(`struct-columns.md`). Nested dicts could follow: the fast path would rebuild
each record's dict (`unflatten_dict`) and keep it whole in one column, as the
fallback does now.

### If someone wants one decoder

Deleting the fast path (every frame built from `_decode_records`) is the
simple version. Do it only from a profile: measure a `for_each` load of a
large table variable both ways first (grugbrain: optimize from a profile).
Making `load` consume the fast path instead is not safe: scalar and datetime
values would change type.

## Related

- `variable-column-set.md`: the column-set rule the save calls.
- `multi-column-save-schema.md`, `duckdb-column-types.md`: how columns are
  inferred and stored.
- `duplicate-location-vs-stale.md`: the duplicate-location check.
- `matlab-bridge-transfer-paths.md`: how MATLAB saves reach `save_batch`.
- `struct-columns.md`: struct-valued table columns.
- `grugbrain-principles.md`: `DatabaseManager` is a listed hot spot.
