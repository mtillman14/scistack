# Plan: undeclared text levels keep the order they were first saved in

Drafted 2026-12-17. Status: IMPLEMENTED (approved 2026-12-17).

Changed while implementing: "first saved" reads the save events
(`_record_save`), not `schema_id`, so clearing the data resets the order and
stage 1 became "insert save events in row order". Dates also sort. Clause 3
was kept. Loaded rows order text values within the keys before them, not per
key; only lists and axes use one order per key. The current reference is docs/claude/config-file-formats.md.

## Why
Undeclared text levels sort alphabetically (`bfd348b0`, 2026-05-21). For a key
like `movement` that discards the spreadsheet's meaningful order.

## Rule (one owner)
For each schema key, over ALL its stored values (not just the loaded rows, so
two variables never disagree):
1. Declared in `[schema_keys]`: declared order first (unchanged).
2. Every value is a number: numeric sort (unchanged).
3. Every value is the same text prefix + a number (`PLT003`, `S01`): sort by
   the number. OPEN DECISION: drop this clause for a strict numeric-only rule.
4. Otherwise: order first saved = `MIN(schema_id)` per value in `_schema`.

Key precedence is unchanged (subject, session, ...); only the order of values
within a key changes. The order is per KEY, not per group or variable.

## Stages
1. `SciDuck._insert_locations`: `INSERT ... SELECT DISTINCT` does not promise
   request order. Number the requested rows and insert `ORDER BY` that number
   (locations are already de-duplicated by the caller). Test: one batch in
   non-alphabetical order gets increasing ids. Check that `save_batch` passes
   locations in row order.
2. The rule in `DatabaseManager.distinct_schema_values` (raw query supplies
   first-saved order). `_sort_by_schema_keys` ranks by that list instead of
   its own numeric/string test. DEBUG log per key: which clause applied.
3. Consumers with their own fallback take the owner's order:
   `ScidbSource._ordered` (natural sort), `provenance.locations._build_tree`,
   `provenance.inventory._level_sort_key`; `ScidbSource._cache_generation`
   must include the order. Audit `natural_sort_key` uses in scistackplot and
   the seaborn export for schema keys. CSV sources have no save
   history: first appearance in the file, or leave as is.
4. Tests to change on purpose: `test_load_all_mixed_alphanumeric_sorted_alphabetically`,
   `test_undeclared_sessions_are_alphabetical`. Add: spreadsheet-order round
   trip through save, load, for_each([]) and a plot table.
5. Docs: config-file-formats.md `[schema_keys]`; schema-id-allocation.md
   ("nothing reads meaning into the ids" stops being true).

## Limits
- Existing databases keep their ids: values already stored there appear in
  the order those ids were assigned, which may not be the file order. Re-running does not
  change it. Declare the order, or rebuild the database.
- Order depends on save history: two databases with the same data can differ.
- A value first saved by another sheet (MMT `Extension`) keeps that position.
