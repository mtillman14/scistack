# Schema ID Allocation

## Overview

Each unique combination of schema key values (a *location*) gets one row in
the `_schema` table with an integer `schema_id`. Variable data and `_record`
refer to it. Since plan WP B1 (`.claude/plan-duckdb-owned-state.md`,
2026-12-07) the database hands out the ids, and a unique index keeps one row
per location.

## The `_schema` Table

```sql
CREATE SEQUENCE IF NOT EXISTS _schema_id_seq START 1;
CREATE TABLE _schema (
    schema_id INTEGER PRIMARY KEY DEFAULT nextval('_schema_id_seq'),
    -- one VARCHAR column per schema key (e.g. subject, session, trial)
);
CREATE UNIQUE INDEX _schema_location
    ON _schema ((COALESCE("subject", chr(0))), (COALESCE("session", chr(0))), ...);
```

Declared in `scidb/src/scidb/store/tables.py` (`SCHEMA`,
`SCHEMA_LOCATION_INDEX`, `NULL_KEY`). The index is in the declaration's
`derived` (rendered from the keys), so a schema-key change drops it before
`RENAME/DROP COLUMN` and re-creates it under the new keys (D15,
`.claude/plan-schema-keys-one-path.md`).

Why `COALESCE` to `chr(0)`: a location leaves keys NULL, and a plain `UNIQUE`
treats NULLs as distinct (`NULLS NOT DISTINCT` is a parse error in DuckDB
2.0.1). `chr(0)` is no `schema_str` spelling, so `''` stays a real value.

Why no generated location column (the plan's first design): DuckDB 2.0.1
refuses `RENAME/DROP COLUMN` of a generated column's source, so keyed tables
have no generated columns (D15; a registry test enforces it).

## Get-or-create (one path)

`SciDuck.batch_get_or_create_schema_ids(combos)` is the only writer;
`get_or_create_schema_id(kv)` calls it with one location. Values are spelled
by `schema_str`; keys outside the dataset schema are ignored. At most three
statements, whatever the batch size or how many key sets it mixes:

1. Look the locations up: the requested locations are a relation built by
   `unnest` of one list parameter per key, joined to `_schema` with
   `IS NOT DISTINCT FROM` on every key. Requests naming one location (e.g.
   `trial=1.0` and `trial="1"`) collapse to one first.
2. Insert the missing ones:
   `INSERT INTO _schema (keys) SELECT DISTINCT ... WHERE NOT EXISTS (same
   location in _schema)`. `schema_id` comes from the column default.
3. Look the missing ones up again.

The insert runs through `execute` (not `fetchall ... RETURNING`), so the
commit log (C1) sees it. A save runs all of this inside its write
transaction; alone, each statement autocommits, and `WHERE NOT EXISTS` plus
the index still keep one row. The function does not open a transaction of its
own: `DuckConnection` allows one transaction per connection, and threads that
share a connection would overlap.

`ON CONFLICT DO NOTHING` (no target) on the insert only skips a `schema_id`
primary-key clash (see the catch-up below); it does not use the expression
index, so a duplicate location that got past `WHERE NOT EXISTS` raises.

Gaps in the numbering are harmless; nothing reads meaning into the ids.

### The counter catch-up

`scidb.project.table_copy.load` copies a bundle's `_schema` verbatim (ids
included, `_record` points at them), which leaves `_schema_id_seq` behind.
An insert whose drawn id is taken is skipped. When step 3 still misses a
location, `_catch_up_schema_id_seq` draws the counter past `MAX(schema_id)`
(DuckDB has no `setval`), logs a WARNING and retries once. If a location
still has no row, the call raises.

## Concurrency

Two connections in one process creating the same location: the second write
fails with a constraint error instead of leaving two rows
(`test_interleaved_writers_never_duplicate_a_location`). Threads sharing one
connection agree on every id (`test_threads_sharing_a_connection_agree`).

## Historical bugs (fixed by B1)

- A sequence desync between the single path (`nextval`) and the batch path
  (`MAX + 1`) once produced duplicate primary keys. After that, both used
  `MAX + 1`, which agreed only by convention.
- The old batch path matched `trial=1.0` and `trial="1"` as two missing
  locations and inserted the same location twice.

## Old project files

A `_schema` whose `schema_id` has no `nextval('_schema_id_seq')` default
(including any still carrying `schema_level`) is refused on open with
`sciduckdb.OldTableShapeError` (`SciDuck._check_schema_shape`). It is not
migrated (plan D5).

## Logging

`[sciduck] schema ids: N request(s), L location(s), F found, I new, counter
caught up: ... (ms)` at DEBUG per call; the catch-up at WARNING; a refused
old file at ERROR.

## Timings (2026-12-08, weak dev container, file database)

for_each over 2000 new locations (40 subjects x 50 trials): 0.63-0.65 s
before B1, 0.70-0.72 s after. `batch_get_or_create_schema_ids` for 2000 new
locations: ~19 ms before, ~45-50 ms after (the index is ~15 ms of that). A
lone `get_or_create_schema_id` of a new location in autocommit: ~8 ms before,
~15-20 ms after; the time is the autocommitted file write, not the index.

## Test coverage

`scidb/tests/test_sciduck.py`: `TestSchemaIdAllocation`,
`TestOldProjectFilesRefused`, `TestGroupsAppendOnly` (`_variable_groups` is an
append-only log since B1). The append-only guard is always on (WP A11), so
every test in the file runs under it.
`scidb/tests/test_commit_log.py::test_append_log_writes_and_new_locations_are_logged`:
a new location and an append-log write each log one commit (B1 found
`_fetchall_with_frame` writes were not logged).
