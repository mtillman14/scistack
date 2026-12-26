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
  (`dataframe_to_storage_rows`), one column per DataFrame column. A column
  holding a struct (dict) per row is stored as one column per field, named
  `<column>.<field>`; `nest_struct_columns` rebuilds it on load.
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

A connection has one transaction context, so while one thread's transaction
is open, **other threads' transactions and writes wait their turn** (a GUI
edit made while a run saves waits for the save). Reads don't wait: they run
between statements and can see the open transaction's uncommitted rows. A
waiter logs a WARN every 10 s naming the owner's transaction label, and after
600 s raises `TransactionWaitTimeout` (`TX_WAIT_LOG_EVERY_S`,
`TX_WAIT_LIMIT_S`). Never wait on another thread from inside a transaction:
if that thread writes, the two wait on each other until the timeout.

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
| `bulk_insert` | vectorized multi-row insert (one statement); there is no bulk update (the database is append-only) |
| `in_transaction` | whether an explicit transaction is open (caches use it to tell committed from may-roll-back) |
| `change(change_id)` / `current_change()` | per-thread context: append-only log rows written inside are stamped with `change_id` |
| `query(sql)` | `fetchdf` under its user-facing name |
| `is_open`, `close()`, `reopen()` | connection lifetime; also a context manager |

Every fetch holds the lock across execute *and* fetch. `execute` returns
nothing so a result can never be fetched after the lock is released.

**Another process holding the file.** Every layer opens files through
`connect_file(path, read_only=False, lock_wait_s=0)`. `lock_conflict(exc)`
is the one owner of "is this error a lock conflict, and who holds it"
(POSIX and Windows wordings; returns a `LockConflict` with `holder`, `pid`,
`raw`, or `None`). With `lock_wait_s > 0`, `connect_file` retries a conflict
every 0.25 s for that long, logging each attempt, then re-raises the
original error. `DuckConnection(path)` waits `OPEN_LOCK_WAIT_S` (10 s) on its
first open, so a MATLAB `configure_database` survives a GUI request that
holds the file for a moment; `reopen()` makes one attempt, because the GUI's
acquire loop does its own backoff. `DuckDB lock ACQUIRED` is logged only
after a successful open; a refused one logs `DuckDB open FAILED`.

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

**Always on** (plan WP A11): `DuckConnection.__init__` and `reopen` wrap the
raw connection in `GuardedConnection`, cursors included. There is no switch,
test fixture or environment variable, and no warn-only mode. Code that only
reads a file through `connect_file(..., read_only=True)` is unguarded;
DuckDB itself refuses writes there.

`tests/test_no_forbidden_sql_in_source.py` is the CI grep: it reads every
string literal in the non-test source of every package and fails on
forbidden SQL outside the two `allow_data_delete` sites
(`scidb/store/variant_delete.py`, `scidb/store/clear_data.py`). A new data
delete site must be added to its `ALLOWED` list on purpose.

## Append-only log tables

The database is append-only (`.claude/plan-duckdb-owned-state.md` D1): no row
is ever updated or deleted. A mutable concept ("node 7's position") is a
**log table** `<name>__log` that only gains rows, read through a **view
`<name>`** showing the latest row per key. Readers keep selecting from
`<name>`; a write to the view fails loudly. Owner: `sciduckdb.append_log`.

```python
from sciduckdb import LogTable, append_log

POS = LogTable("_node_positions",
               columns={"pipeline_id": "VARCHAR", "node_id": "VARCHAR",
                        "x": "DOUBLE", "y": "DOUBLE"},
               keys=("pipeline_id", "node_id"))
append_log.ensure_log(duck, POS)    # old-shape check + DDL (idempotent)
append_log.append(duck, POS, rows)  # list of dicts or DataFrame, every column
append_log.remove(duck, POS, keys)  # list of dicts or DataFrame, key columns
append_log.removed_keys(duck, LOG, ids)  # which ids were written, then removed (one-key logs)
with duck.transaction("rename"):    # rekey / move / rename: remove + append
    append_log.remove(duck, POS, [old_key])
    append_log.append(duck, POS, [new_row])
with duck.change("c42"):            # stamps change_id on rows this thread writes
    append_log.append(duck, POS, rows)
```

- **Shape.** `<name>__log` holds the declared columns, then `seq` (primary
  key, from the one shared sequence `_append_seq`: a global order),
  `change_id`, `removed` (tombstone) and `written_at`; an index on the keys.
  The view: `QUALIFY row_number() OVER (PARTITION BY keys ORDER BY seq DESC)
  = 1 AND NOT removed`. Key columns may hold NULL (they are not in the
  primary key); NULL keys group together.
- **`append`** is append-if-changed: a row equal to its key's current row
  (`IS NOT DISTINCT FROM` on every column) is skipped, so repeated saves
  don't grow the log. A removed key is re-added. The last row of a key in
  one call wins. One `INSERT ... SELECT` for any number of rows; only the
  written keys' log rows are windowed. Returns rows appended.
- **`remove`** appends a tombstone per live key (absent or already removed
  keys are skipped). A NOT NULL value column needs a DEFAULT (tombstones
  write only keys). A keyless table (`keys=()`, one current row) has no remove.
- **Old files.** `check_shape` (run by `ensure_log` and by scidb's table
  registry on open) raises `OldTableShapeError` if `<name>` is a plain table:
  "This project file was created by an older SciStack (table X has the old
  shape). Create a new project." Not repaired (no migration in beta).
- **Logging.** Each write logs at DEBUG on `sciduck`: table, rows,
  appended, skipped as unchanged, `change_id`, a sample of keys.
- **Not here:** loading/renumbering a bundle's log rows (A7,
  `table_copy`). A pandas float NaN is stored as NULL.
- **Timing** (200k log rows, 20k keys, a loaded 8-core container): full view
  read ~170 ms, point read ~20 ms, append 1 row ~60 ms, append 1000
  unchanged rows ~155 ms (`tests/test_append_log.py` prints them).

## Commit log

Every committed write appends one row to the project's `_commit_log`
(declared by scidb in `scidb.store.tables`): a `revision` from a sequence,
the `writer` kind (`gui` / `script` / `matlab`), the `pid`, and
`committed_at`. Owner: `sciduckdb.commit_log`; the rows are appended by the
connection's commit path.

- A "write" is a statement that changed rows: `INSERT` / `UPDATE` /
  `DELETE` / `MERGE` / `TRUNCATE` through `execute`, `insert_frame`,
  `bulk_insert`, with a row count above 0. DDL is not counted
  (a writable open runs dozens of `CREATE ... IF NOT EXISTS`).
- An explicit transaction that wrote gets one row, just before its `COMMIT`;
  an autocommitted write gets one right after it. Rollbacks, reads and
  read-only connections log nothing. A file without the table logs nothing.
- `set_writer_kind(kind)` labels the process (the GUI server sets `gui`,
  MATLAB's `scidb.configure_database` sets `matlab`; default `script`).
- `current_revision(duck)` is the cheap reader of the newest revision (one
  `max()` query; `None` without a log). scidb's schema-key kind cache and its
  unconfirmed registered types compare it to the revision they were filled at,
  so a rolled-back write (which never moves it) is never remembered.
- `commit_revisions(duck)` is the reader of writers too: the latest revision, and the
  latest one written by another process. The GUI's `get_db_revision` serves
  it to the VS Code extension, which refreshes the canvas only when the
  foreign revision moved (G2, `docs/claude/duckdb-owned-state.md`).

## Statement timing

Every statement `DuckConnection` runs (execute, the fetch helpers,
`insert_frame`, BEGIN/COMMIT) is timed with `_lock` held, so the figure is
its own execute + fetch; the wait for the lock is recorded apart. Owner:
`sciduckdb.statement_timing`.

- `with remember_reads(duck):` (`sciduckdb.read_memo`) answers an exact repeat of
  a query from memory until something is written. scidb switches it on inside
  `current_record_snapshot`.
- `with statement_tally(label) as t:` totals the statements run in that
  context: count, SQL time, lock wait, by op, by kind (`CREATE`, `SELECT`, …)
  and by SQL shape (literals and `IN (?, ?, …)` lists blanked).
  `t.headline()` is one clause; `t.summary()` adds the costliest shapes.
  Tallies nest. They live in a `ContextVar`, so another thread's statements
  never count.
- Statements of at least `SLOW_STATEMENT_S` (25 ms) and the first statement
  after each (re)open (cold buffer cache) are DEBUG-logged as `[sql] …`.
- The GUI opens one tally per RPC: each `RPC <<` line ends with
  `sql: N stmt in X ms`, and an RPC slower than `SLOW_RPC_MS` also logs the
  `[sql-tally]` summary.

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
