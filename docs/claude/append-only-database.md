# The append-only database: how it works

*Written 2026-12-08, after the plan `.claude/plan-duckdb-owned-state.md`
(work packages A1–A11, B1–B6, C1–C4, C6) landed in v0.4.28. The background,
the audit that led here and the DuckDB 2.0.1 measurements are in
[duckdb-owned-state.md](duckdb-owned-state.md); the decisions (D1–D16) are in
the plan's decision table. This page is the short "how it works now".*

## The one rule

**No stored row is ever updated or deleted** (D1). A change is a new row.
"Removing" something is a new row that says so (a *tombstone*). The one
exception: **variables' data** (`<Type>_data` tables and the `_record_save`
save events) may be deleted, by variant delete and by clear data only, and
even then the lineage stays (D2).

Why: history is never lost, so undo, "what was this before?", "when was this
deleted?" and audit questions are reads, not reconstructions; and a writer
cannot silently clobber another's row.

## Three kinds of table

| Kind | Examples | How it is written |
|---|---|---|
| **Write-once** | `_record`, `_invocation*`, `_run`, `_function_source`, `_run_event`, `_data_clear` | `INSERT ... ON CONFLICT DO NOTHING` (content-addressed: the same fact twice is one row, D6). |
| **Log + view** (mutable concepts) | node config, positions, pipelines, intent statements, schema-key orders and parents, saved plots/presets/stats, `_variables`, `_variable_groups`, `_record_exclusion` | Rows go to `<name>__log`; a view called `<name>` shows the current row per key. Readers never changed: they still select from `<name>`. |
| **Variable data** | `<Type>_data`, `_record_save` | Appended on save; deletable only inside `allow_data_delete`. |

### Log tables (`sciduckdb.append_log`)

A `LogTable` declares key columns and value columns (in scidb through
`TableDecl.log` in `scidb/store/tables.py`, the one table registry). Its
log (`TableDecl.log_table`) has, besides those columns:

- `seq`: from the one shared sequence `_append_seq`, so every log in the
  database has one global order. It is the only primary key (key columns may
  be NULL).
- `change_id`: which change wrote the row (undo groups by it; may be NULL).
- `removed`: the tombstone flag.
- `written_at`.

The view keeps, per key, the newest row by `seq`, and hides it if it is a
tombstone. Writing to the view fails loudly, so an unconverted writer is found
at once.

Writers use only two helpers:

- `append_log.append(duck, log, rows)`: append-if-changed. A row identical
  to the current one is skipped, so repeated saves don't grow the log.
- `append_log.remove(duck, log, keys)`: append tombstones.

A rename or move is `remove` of the old key plus `append` of the new one,
in one transaction. "Highest + 1" counters are gone; numbers people see
(a saved plot's "version 3") are derived on read with `row_number()`.

## The guard (`sciduckdb.append_only`)

Every `DuckConnection` wraps its raw DuckDB connection in `GuardedConnection`
(also on `reopen`, and for cursors). Every statement that reaches DuckDB,
bulk inserts included (D10), goes through `check_append_only`, which refuses
with `AppendOnlyViolation` (logged at ERROR):

- `UPDATE`, `DELETE`, `TRUNCATE`, `ON CONFLICT DO UPDATE`,
  `INSERT OR REPLACE`, data-modifying CTEs;
- `DROP TABLE`, `CREATE OR REPLACE TABLE` and `ALTER TABLE ... DROP COLUMN`
  on a table or column that holds data (empty ones are fine, D11).

There is no switch, no warn-only mode and no environment variable (D3, A11).
The **one allowance** is `with duck.allow_data_delete(reason, tables):`:
per thread, `DELETE FROM` the named variable-data tables only, logged at
INFO. Its only callers are `scidb.store.variant_delete` and
`scidb.store.clear_data`. `sciduckdb/tests/test_no_forbidden_sql_in_source.py`
greps every string literal in non-test source and fails on any forbidden SQL
outside those two.

Tests that must fabricate an old or broken database write through
`duck.con._raw` (the unguarded connection) and say so in a comment.

## Deleting data keeps lineage (D2, D8, D9, D16)

- **Variant delete** moves the variant's data rows (and save events) to the
  trash (Parquet beside the database) and deletes them; `_record`, runs,
  invocations and edges stay. Restore re-appends them.
- **Clear data** deletes every variable's data and save events and appends
  one `_data_clear` marker. Everything else stays.
- **The one owner of "does this record still have data"** is
  `scidb.store.deleted_records`: `has_data_sql(alias)` (a save event
  exists), `with_data`, `last_clear`, `deleted_on_batch` ("deleted on
  <date>" in lineage and history views).
- A kept record without data is **absent** for load, `for_each` inputs,
  `expectation`, node colours and "current result" (D9). An input with no
  records with data at all loads as an empty *keyed* table, so every location
  skips it as "no data" — never an empty-array call (2026-12-08 fix).
- **Which locations exist** (D16): after a clear, a location counts only if a
  record with data sits there, i.e. something was saved there since the
  clear. The rule is `deleted_records.live_locations_sql`, applied by
  `DatabaseManager.distinct_schema_values` / `distinct_schema_combinations`,
  which `for_each(key=[])`, `expectation`, status grids and the GUI's level
  lists all read. `_schema` keeps every row; key-type checks read the raw
  values (`SciDuck.distinct_schema_values` without a filter). A database
  never cleared is unaffected.
- `is_empty()` stays False after a clear: kept records still name their keys,
  so the schema keys stay fixed.

## Undo reads the logs (`scistack_gui/stores/history.py`, A10)

An undoable GUI handler runs inside `history.recording(change_id)`, which
opens `duck.change(change_id)`: every log row the call appends is stamped
with that id. Nothing is copied. **Undo** appends, per key the change touched,
the row that was current before it (or a tombstone); **redo** appends the
change's rows again. Both write under `undo:<id>` / `redo:<id>` and refuse
with `conflict` (writing nothing) if a later change wrote the same key. Every
undoable table must be a keyed log (`test_every_tracked_table_is_a_keyed_log`).

## Other things the database now owns

- **Location ids** come from the `_schema_id_seq` sequence, with a location
  index built from the declared keys (B1; `docs/claude/schema-id-allocation.md`).
- **Commit revision** (`sciduckdb.commit_log.current_revision`, C1): caches
  of schema-key kinds are checked against it, so another process's commit is
  seen (D14). Readers call `DatabaseManager._check_schema_key_kinds()` once
  per call before restoring values.
- **Run lifecycle** (`scidb.provenance.run_lifecycle`, C2): one "started"
  and one "ended" row per run in `_run_event`; a run with no ended row is
  *running* while its process lives, *crashed* after. Python `for_each` and
  MATLAB `for_each.m` (through the bridge, with an `onCleanup` for Ctrl-C)
  both write them.
- **Current result** as database macros (B3), lineage walks as recursive
  queries (B2).

## Old project files

No migration in beta (D5): a file whose tables have the old shape is refused
on open with `OldTableShapeError` ("created by an older SciStack ... create a
new project"), never repaired.

## Adding a table

1. Declare it in `scidb/store/tables.py` (or the GUI's stores) with a
   `TableDecl`. Mutable concept → `TableDecl.log_table(name, columns=...,
   keys=...)` (e.g. `_variables`); never-changing fact → a write-once
   `CREATE TABLE` declaration.
2. Write through `append_log.append` / `remove` (or `ON CONFLICT DO NOTHING`).
3. Classify it for clear data (`clear_data.KEPT_TABLES`; only variable data
   is cleared) — `test_clear_data.TestClassification` fails otherwise.
4. If the GUI edits it and it should be undoable, it must be a keyed log.
