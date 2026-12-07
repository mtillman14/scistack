# `distribute` vs the spread rule — two ways rows become records

*Written 2026-09-15 after a `loadFunctionalOutcomes` MATLAB run saved a
73x27 `(subject, session)`-labelled table as ONE dataset-level record.
Concerns `scifor` (owner), `scimatlab` (bridge), and how the GUI's
"Distribute" checkbox relates to either.*

## The question that prompted this

> Deselect every schema key (run once), tick Distribute, return a table with
> `subject` and `session` columns under schema
> `[subject, session, speed, trial, cycle]`. Where do the rows land?

With Distribute set to `speed`: at `(subject, session, speed)`, with `speed`
numbered within each `(subject, session)`. Leave Distribute off to file them at
`(subject, session)`.

> **Since 2026-12-06 `distribute` always names its key** (`distribute="speed"`;
> the GUI's Distribute select: off or a key). `distribute=True` ("the first key
> below the iterated keys", by the schema tree and key order) is refused with
> the choices listed. A stored `true` is still READ (old rows label and
> recompute). Plan: `.claude/plan-order-free-keys.md` stage C.

## Mechanism 1: `distribute="<key>"` — numbering rows at a key

The owner is `scifor/distribute.py`; both languages call it. The shared cases
are in `docs/claude/distribute-cases.json`.

- The target is **the key the caller names**. It must not be iterated, and the
  returned table must not carry it as a column.
- Every other schema-key column the table carries, and the run does not
  iterate, is part of each row's address, wherever it sits in the key order.
- Rows are numbered from 1 in table order, **restarting within each group of
  carried key values**. A CSV with 34 rows for 33 subjects under
  `[subject, bout, date]` gives 34 records at `(subject, bout)`: every subject has
  `bout=1`, and the repeated subject also has `bout=2`.
- Arrays and lists have no columns: numbered per combination at the named key.
  A 2-D array splits by row.
- Carried key columns move out of the data into the address.
- `distribute` is identity-bearing (in `invocation_id` / `call_id`).

**The level never depends on the data.** A table with no repeats is still
numbered at the named key. If only a repeat moved it, one new duplicate row in a CSV would move
every record to another level on the next run.

**Row order is the identity.** The numbers come from table order, so a re-export
sorted differently gives `bout=1` to a different stay, saved as a new version at
the same address. Sort first when order matters. Each group with more than one
row is logged at INFO.

**It can fill a key with the wrong kind of value.** With `[subject, date]` and no
`date` column, `date` becomes 1, 2. SciStack cannot detect that; the log names the
target.

**Refusals**, all stopping the run before anything is saved:

| Situation | Error |
|---|---|
| `distribute=True` | `ValueError` naming the choices |
| The named key is not a schema key, or is iterated | `ValueError` |
| The table carries the named key as a column | `DistributeError`: turn distribute off |
| A carried key is blank | `MissingSchemaKeyError`, naming the rows |

Each result row holds one slot per output, so a multi-output run keeps each output
under its own name. An output with no row at an address saves nothing there.

## Mechanism 2: the spread rule — address-by-returned-columns, no flag

`scifor/foreach.py`, `_spread_decision` (added 2026-08-25, b493ff67):

A returned DataFrame's rows become separate records **iff the DataFrame
carries a schema key the combination did not already pin** (or has ≤1 row,
which cannot multiply anything). Every unpinned schema-key column becomes
part of the row's address; every pinned one is replicated from the combo.

For the prompting table, Distribute **off** is what files it. With
nothing iterated, `subject` and `session` are both unpinned, the rule spreads
the 73 rows, and each record lands at its own `(subject, session)`. Logged as
`output X: … discriminated by unpinned schema key(s) ['session', 'subject']
— spreading rows into separate records`. A table with *no* schema-key column
is instead one record per combination (`saving each whole table as ONE
record per combination`).

With Distribute **on** in that shape, `subject` and `session` are carried, so
the rows are numbered at `speed` within each `(subject, session)`. That is a
different level from the flag off, on purpose: the flag means "one level below
what is iterated or carried".

| | `distribute="<key>"` | spread rule |
|---|---|---|
| trigger | explicit flag | returned table carries an unpinned schema key |
| level | one below the deepest key iterated or carried | exactly the keys the table carries |
| unlabelled output | ordinals | one record per combo (no spread) |
| identity | in `invocation_id` | none (it's just how rows are filed) |

## The 2026-09-15 parity gap (fixed)

The spread rule ran only inside Python scifor's result collector
(`_results_to_output_dataframe`). MATLAB's `+scidb/for_each.m` forces
`_nest_table_outputs=true`, so its scifor loop nests each returned table as
one cell per combo, and `bridge.for_each_save` passed that nested `(1, 1)`
frame straight to `_for_each_save_resolved` → one blob record. The post-save
`flatten_nested_table_outputs` shapes only the *return value* (and is skipped
at `nargout=0`).

**Fix, one owner:** `scifor.spread_nested_results(result_tbl, output_names,
schema_keys)` converts a nested-mode table back into `collected_rows` and
runs `_results_to_output_dataframe`, so the bridge produces the same shape
and the same log lines as the Python loop. `for_each_save` now logs
`nested shape=(1, 1), result_tbl shape=(73, N)`; the `nested shape` →
`result_tbl shape` change is the diagnostic that was missing.

**Scope:** single-output runs only. scifor's flatten lays every output's
columns side by side, so a run with several outputs is never flattened: each
output keeps its own frame in its own cell, in both languages. The save then
files each output's rows by that output's own key columns
(`scifor.spread_output_frame`, added 2026-11-04), so one call can save
`[subject, bout]` and `[subject, bout, date]`. A blank key raises
`MissingSchemaKeyError` naming the rows, and nothing from the call is saved.

## Reading a run in `scistack.log`

1. `resolve_distribute_target: '<key>'` — only if `distribute` is on.
2. `distribute: X carries [...]` and `distribute: X {...} has N rows` — the
   table carried key columns; rows are numbered within each group.
3. `output X: … discriminated by unpinned schema key(s) [...]` **or**
   `… saving each whole table as ONE record per combination` — the spread
   decision, in either language.
4. MATLAB only: `[bridge] for_each_save: … nested shape=(a, b), result_tbl
   shape=(c, d)` — `(1, 1) → (73, 29)` means the spread happened;
   `(1, 1) → (1, 1)` with a multi-row table means the rows carried no
   unpinned key.
5. `for_each_save: … columns=[...]` / `[save] … (DataFrame RxC)` — ground
   truth: per-record row counts.

## Tests

- `scifor/tests/test_foreach_standalone.py` —
  `test_distribute_uses_ordinals_when_target_key_column_absent`,
  `test_spread_nested_results_*`.
- `scimatlab/tests/test_bridge_spread_parity.py` — simulated MATLAB loop
  through `for_each_prepare`/`for_each_save`.
- `scimatlab/tests/matlab/scidb/TestSpreadParity.m` — end to end in MATLAB.
- `scifor/tests/test_distribute_cases.py` and `scimatlab/tests/matlab/scifor/TestDistributeCases.m`
  run the shared cases end to end; `scidb/tests/test_record_granularity.py::TestDistributeBelowCarriedKeys`
  saves the repeated-subject CSV shape.

## Related

- `docs/claude/gui-run-options-flow.md` — how `distribute` reaches a run.
- `docs/claude/archive/for-each-kwargs.md` — option semantics.
- `scidb/tests/test_record_granularity.py` — the vo2max explosion that
  motivated the spread rule.

## Schema-key columns are never stored as data (2026-09-16)

A schema key is an address, never payload. Both result paths now strip
returned schema-key columns before the save:

- **spread path** — always did: scidb's flatten save reads every non-`__`,
  non-schema-key column as data (`scidb/run/foreach.py`, `data_cols = ...`), so
  the 73x27 `FunctionalOutcomes` sheet filed as 73 `1x25` records.
- **one-record-per-combo path** — did NOT until 2026-09-16. A multi-row table
  whose only schema-key columns were already *pinned* by the combination
  (`collisions` in `_spread_decision`) went into the record whole, keys
  included. `_results_to_output_dataframe` now drops those columns
  (`_strip_pinned_key_columns`) and the WARN says so: `… the combination's
  address wins and the data column(s) are dropped before saving`.

### The lasting damage, and where it is absorbed

The original 2026-09-15 19:16 save (pre-parity MATLAB nested path, since
removed) wrote one dataset-level 73x27 record carrying `subject`/`session`.
That put `subject` and `session` **data columns** into the variable's DuckDB
table permanently: records are excluded, never deleted, and a table's columns
outlive every record. Re-saving does not remove them.

`scistackplotdb.load.data_column_types_for` — the one owner of "which data
columns does this variable have" — therefore ignores any data column named
after a schema key (WARN `… named after schema key(s) — ignoring them`).
Without that, `load_variable` selected both the data copy and the real key,
`frame["subject"]` was a two-column DataFrame, and `plot_describe` failed with
`The truth value of a Series is ambiguous`.

Tests: `scifor/tests/test_foreach_standalone.py::test_pinned_schema_column_*`,
`scistackplotdb/tests/test_schema_key_data_columns.py`.
