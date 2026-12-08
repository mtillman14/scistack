# Plan: schema-key changes take one path (replaces A8's rebuild)

*2026-12-07. Follows WP A8 of `.claude/plan-duckdb-owned-state.md` (merged as
8c82722a). Doc: `docs/claude/changing-schema-keys.md`.*

## The problem

A8 kept two paths:

- **in place** (ALTER ADD / RENAME / DROP COLUMN), used when history exists;
- **rebuild** (drop and re-create every keyed table), used while
  `_schema` and `_run_outcome` are empty.

To rebuild without dropping a non-empty rule table, A8 renames it aside to
`<table>__before_keys_<n>`, creates a new one and copies the rows. That leaves
a dead table behind on every rebuild. The rebuild is a leftover from before
the append-only work: the drop-and-re-create approach predates it.

## Why the rebuild is no longer needed (Chesterton's fence)

- The rebuild existed to allow *any* key change on an empty dataset, by
  re-creating tables from scratch.
- Under D12 every allowed change is one of three column operations:
  - **add** → `ADD COLUMN`;
  - **rename** → `RENAME COLUMN`, which keeps every value;
  - **delete an all-NULL key** → `DROP COLUMN`.
- Key order and parents are data (`key_orders`, `_schema_key_parent`), not
  column order.
- So `_change_in_place` already does everything the rebuild does. An empty
  dataset is just the case where no row names anything.

## Verified on DuckDB 2.0.1 (probes in the session scratchpad)

| Table has | ADD COLUMN | RENAME COLUMN | DROP COLUMN |
|---|---|---|---|
| nothing / PK only | OK | OK | OK |
| an index | OK | **fails** (Dependency Error) | **fails** |
| a generated column built from keys | OK | **fails** | **fails** ("dependency of generated column") |
| a view over it | OK | OK, but the view then breaks until it is re-created | OK |

Also:
- `DROP INDEX`, then the ALTER, then `CREATE INDEX` again: works.
- `ON CONFLICT DO NOTHING` does not use a unique index on expressions: a
  duplicate raises.

Today no schema-keyed table (`_schema`, `_run_outcome`,
`__scidb_schema_overrides`, `_expectation_mark`) has an index or a generated
column. B1's planned generated column would have broken key changes for good.

## Design

1. **One path.** Delete:
   - `_rebuild`, and the `_history_rows` path choice;
   - the result fields `kept_as`, `rows_carried` and `rebuilt`;
   - the `__before_keys_` naming.

   `change_schema_keys` always runs the in-place change, inside one
   transaction.
2. **Rules** (one owner: `_plan_in_place`):
   - **add:** always;
   - **delete:** only if the key's column is NULL in every keyed table (the
     check already exists);
   - **rename:** refused only when `key_usage` reports that a record or run
     stores the key's *name* in write-once content. Values stored in key
     columns follow `RENAME COLUMN` and lose nothing, so a row in `_schema`
     or `_run_outcome` no longer blocks a rename. (**Decision for the
     owner: this loosens D12's "renaming a key that no row names".** It
     restores the issue-#10 case: renaming a key after a failed first load.)
3. **Derived objects have one owner, the declaration.** `TableDecl` gets
   `derived_sql(keys)`, which returns the table's indexes. The key change:
   - drops each derived object (an index or view holds no rows, so D11
     allows it);
   - runs the ALTERs;
   - re-creates the objects from the declarations under the new keys.

   The variable views already work this way (`variable_view_sql`); they move
   behind the same helper.
4. **A rule for keyed tables:** no generated columns. A registry test enforces
   it: every keyed table's `CREATE` contains no `GENERATED`, and every index
   it has comes from `derived_sql`.
5. **B1** gets locations with `INSERT ... SELECT ... WHERE NOT EXISTS (IS NOT
   DISTINCT FROM on every key)` inside the write transaction. It may add a
   declared UNIQUE expression index as a safety net. (B1 was told on
   2026-12-07, while running.)

## Rejected: stable key ids as column names

Name columns `k1`, `k2`, … and keep each key's display name in a log. A rename
would then touch no table at all. It was rejected because every reader that
names a key column would have to change:
- `db_load`;
- the provenance queries;
- the variable views;
- MATLAB `raw_sql.m`;
- B3's view.

That is too much for what it buys.

## Work

- **A8 follow-up** (the A8 agent, which has the context), owning
  `schema_keys_change.py`, the `derived_sql` addition in `tables.py`, its
  tests and the doc.
- **Tests:**
  - every key change on an empty dataset and on one with history goes
    through the same function (no `__before_keys_` table is ever created);
  - rename after a failed first load (with `_run_outcome` rows) keeps the
    rows' values under the new name;
  - a rename on a table with a declared index works (the index is
    re-created);
  - the registry test from step 4;
  - the existing `test_schema_keys_*` suites.
- **Logging:** each dropped and re-created derived object, at INFO, with
  timings.
