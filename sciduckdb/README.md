# SciDuck

The DuckDB layer under `scidb`. It owns two things: the **codec** that turns
Python values into queryable DuckDB columns and back, and a **locked
connection** that is safe to share across threads. It creates no tables:
`scidb` owns every table of a project database (`scidb.store.tables`) and the
schema-location ids (`scidb.store.sciduck.SciDuck`, moved out of sciduckdb in P3).
Application code reaches the database only through `scidb`.

All data, arrays included, is stored in queryable DuckDB types (LIST, nested
LIST, JSON), so the database can be inspected with DBeaver or any
DuckDB-compatible viewer.

## Codec

```python
from sciduckdb import infer_data_columns, value_to_storage_row, restore_types, storage_to_python

col_types, dtype_meta = infer_data_columns(value)   # {column: DuckDB type}, restore metadata
row = value_to_storage_row(value, dtype_meta)        # one row of storage values
# ... after reading the rows back into a DataFrame df:
df = restore_types(df, dtype_meta)                   # Python types restored per column
```

- Scalars, numpy arrays (any dtype and shape), lists, and dicts (flat or
  nested; nested keys become dot-separated columns) store one row per value.
- A DataFrame value stores one DuckDB row per DataFrame row
  (`dataframe_to_storage_rows`), one column per DataFrame column.
- `dtype_meta` records what each column was, so a load is lossless: dtypes,
  shapes and NULL list elements (restored as NaN) survive the round trip.
- `describe_data_kind(dtype_meta, column_types)` says what a variable's data
  is, in words, for people: `string`, `scalar numeric`, `vector`, `2D matrix`,
  `3D array`, `dict of vectors`, `dict of 2 vectors, 1 string`, `table with N
  columns`. The one owner of those words (the GUI's data view shows them).

## Connection

`DuckConnection(path)` opens the file. Every statement runs
under one lock, so a concurrent `close()` cannot land mid-statement. Group
paired work with `with duck.transaction("label"):`; it is re-entrant on the
owning thread and rolls back on any exception.

The supported interface of a connection (`DuckConnection`, which scidb's
`SciDuck` extends). Other packages call these and nothing with a leading underscore:

| Method | Does |
|---|---|
| `transaction(label)` | context manager: one transaction around the block |
| `execute(sql, params)` | a statement that returns no rows; returns `None` |
| `fetchall` / `fetchone` | rows as tuples (few rows) / the first row or `None` |
| `fetchdf` | rows as a DataFrame (many rows; NULL floats become NaN) |
| `fetch_table` | `(columns, rows)` with NULL kept as `None` (diagnostics) |
| `fetchdf_if_open` | `fetchdf`, or `None` when the connection is closed |
| `table_exists(name)` | whether a table or view exists |
| `bulk_insert` / `bulk_update` | vectorized multi-row writes (one statement) |
| `add_rollback_listener(fn)` | call `fn()` after every outermost ROLLBACK |
| `query(sql)` | `fetchdf` under its user-facing name |
| `is_open`, `close()`, `reopen()` | connection lifetime; also a context manager |

Every fetch holds the lock across execute *and* fetch. `execute` returns
nothing so a result can never be fetched after the lock is released.

Modules: `codec.py` (conversion functions), `connection.py`
(`DuckConnection`), `datetimes.py`, `append_only.py` (the guard below).
Import from `sciduckdb`, not from the modules.

## The append-only guard

The database is append-only (`docs/claude/duckdb-owned-state.md`). The guard
in `append_only.py` refuses, with `AppendOnlyViolation` and an ERROR log line:
`UPDATE`, `DELETE`, `TRUNCATE`, `ON CONFLICT DO UPDATE`, `INSERT OR REPLACE`,
data-modifying CTEs, and `DROP TABLE` / `CREATE OR REPLACE TABLE` /
`ALTER TABLE ... DROP COLUMN` on a table (column) that holds data.
`ON CONFLICT DO NOTHING`, SELECT and other DDL pass. It checks every
statement that reaches DuckDB (it wraps the raw connection, so the SQL that
`insert_frame` / `bulk_insert` build is checked too).

The one allowance: `with duck.allow_data_delete("variant delete", ["MyVar"]):`
permits `DELETE FROM` on those variable-data tables, on this thread, until the
block exits, and logs INFO.

**Not yet on by default** (plan WP A11 switches it on). Tests turn it on with
the `append_only_guard` fixture from `sciduckdb.testing`; the sciduckdb,
scidb and scistack-gui conftests already import it. Per file:
`pytestmark = pytest.mark.usefixtures("append_only_guard")`. Any existing
file, unedited: `SCISTACK_APPEND_ONLY_GUARD=1 python -m pytest <files>`.

## Schema ids

Moved to scidb (`scidb.store.sciduck.SciDuck`): `_schema`, `_variables` and
`_variable_groups` are project tables like any other.

## Datetimes

A datetime value (`datetime.datetime`, `pd.Timestamp`, `np.datetime64`, NaT) is
stored as two columns: `<col>` `TIMESTAMP_NS` holding the UTC instant (or a
naive value's wall clock), and `<col>__tz` `VARCHAR` holding that value's zone
(`"Europe/Berlin"`, `"UTC"`, `"+02:00"`; NULL = naive). Zones are per value, so
one column may hold several zones and naive values. Loads give back each value
in its own zone. The `__tz` column exists from the column's first save and is
never listed in the variable's data columns. In raw SQL, filter on
`<col>__tz IS NULL` to tell naive rows apart. Owner: `sciduckdb.datetimes`;
design: `docs/claude/datetime-roundtrip.md`.
