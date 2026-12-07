# Plan: schema structure comes from the data; the tree is only a fallback

*Drafted 2026-12-06. Background: `docs/claude/branched-schema-keys.md`
("Direction, 2026-12-06"), `docs/claude/planning-keys.md`.*

## Motivation

A project whose tasks each have their own keys:

| task | key set |
|---|---|
| 10MWT | subject, session, task, speed, trial, cycle |
| 6MWT | subject, session, task, trial, cycle |
| single-leg balance | subject, session, task, eyes, shoes, trial |

Declared as one flat list `subject, session, task, speed, eyes, shoes, trial, cycle`,
with planning `subject, session, task`, `trial` ragged, and the rest crossed.
Planned locations already handle this, because they compare key sets per planning
group. What still reads the **declared tree** gets it wrong:

- `distribute` from `task` in 6MWT targets `speed` (`scifor/distribute.py:62`, the
  single child in a linear tree).
- `schema_id_key_closure` adds every ancestor to a variable's key set, so a variable
  saved at `{subject, trial}` is treated as living at `{subject, speed, trial}`.

## Decision: no declared per-group or multi-parent structure

The user suggested parentage informed by the planning keys, e.g. `eyes` and `shoes`
as siblings under `task`, with `trial` under both. Rejected as a declaration:
"siblings with a shared child" is exactly what **crossed keys + a ragged/nested key**
already say. A declared graph per group would be a second owner of structure that
must agree with roles, the flat order and the saved records (NOTE 4). It would also
need an editor, storage, bundle and rename support. Instead:

> **Within the data, a record's key set is the truth. The tree only answers
> questions where no data exists yet.**

## Finding (verified 2026-12-06, scratch repro)

Schema `subject, speed, trial`. `Good` saved at `{subject, trial}`; `Cycles` at
`{subject, speed, trial}`.
`Cycles.load(as_df=True, where=Good == 1)` returns an **empty DataFrame**:

1. The closure pads `Good` to `{subject, speed, trial}`, so it looks like the same
   level as the target, not coarser. The coverage check then fails: "Filter variable
   'Good' is missing data at 4 schema locations".
2. `db_load.py:1123` catches that ValueError, logs it at **DEBUG** and returns an
   empty frame. The user sees no rows and no reason.

By the broadcast rule (`S(A) ⊆ S(B)`), the filter should broadcast across speeds and
return 2 rows.

## Stages

### 1. A variable's key set is its populated keys (no ancestor padding)

- `filters.schema_id_key_closure` returns `populated`, nothing added. Rename it to
  `schema_id_key_set`; callers: `filters.py` (filter validation, coarse expansion),
  `foreach_load.py` (merge levels, merge filter coverage).
- Chesterton: the padding was kept from the old "level index" during the branched
  refactor (stage `swap_order_sites`) so linear behaviour stayed identical. No test
  asserts it (grep: no test references the closure). Check the gap case in
  `schema-hierarchy-contiguity.md` ("subject and trial, no session") and the merge
  "finest = most keys" rule.
- Keep `chain(registered level)` for an **empty** variable's expected keys. That's the
  no-data case the tree is for.
- Tests: the repro above as an integration test in `scidb/tests/test_where.py`
  (filter skipping a key broadcasts); a merge variant; the full `test_where.py` and
  `test_merge*.py`.
- Logging: DEBUG `[key_set] <var>: {keys}` in filter validation, and in the existing
  `[merge]` line.

### 2. A load with `where=` that fails says so

- `db_load.py:1123`: a filter **validation** error (ValueError from
  `_validate_filter_*`) is re-raised. **Decision for the user:** re-raise (recommended)
  or WARN and return empty.
- Test: a finer-level filter raises from `load(as_df=True, where=...)`.

### 3. `distribute` can name its target

- `distribute="trial"` (a key name) alongside `True`. `True` keeps today's rule (the
  tree child, raising on ambiguity). This is the existing backlog item "choosing a
  distribute target by name".
- Rejected: inferring the target from each planning group's records. That's magic,
  and it differs per group inside one step.
- Owner: `scifor.distribute.resolve_target` (both languages call it). It also goes
  into `distribute-cases.json`, the MATLAB `for_each` argument, and the GUI run option
  (a key dropdown in place of the checkbox, offered keys = keys below the iterated
  level).
- Identity: `distribute` is identity-bearing. A name and `True` must hash differently.
- Tests: cases JSON rows (Python + MATLAB), and an integration test with the
  10MWT/6MWT layout.

### 4. Re-parenting a used key is allowed

- The original reason for refusing it (`plan-branched-schema-keys.md`: "existing
  records would silently become records that skip a level") stops applying after
  stage 1: records are judged by key set and parents only pick defaults.
- `schema_keys_change._refuse_used_changes`: drop the "moved under a new parent"
  refusal. Rename and delete of a used key stay refused (references and identity).
- Invariant test (pattern from `test_extend_schema_keys.py`): snapshot record_ids,
  schema_ids, invocation_ids and loaded frames; re-parent; all identical.

### 5. (Optional, ask first) Reorder or insert keys in a dataset that holds data

Lets `eyes, shoes` added later sit before `trial` in display and default nesting.
Needs `_schema` and every `schema_keyed_tables()` table rebuilt in a new column
order. Chesterton check first: confirm no identity hash depends on key ORDER. Same
invariant test as stage 4.

## Not doing (say no)

- Per-planning-group trees, multi-parent keys, a schema graph editor.
- Changing `offered` / `coherent`: on a flat list every key set is a chain, so
  nothing is wrongly hidden.
- Renaming a used key.

## Decisions (2026-12-06)

1. Stage 2: re-raise.
2. Stage 5: in scope now. Reordering also recomputes `_schema.schema_level` and
   `_variables.schema_level` (both are "the deepest named key in list order", and
   `get_or_create_schema_id` looks rows up by it, so a stale value would make a second
   row for the same location).
3. Every capability has a pure-code API first; the GUI calls it:
   - distribute target: `for_each(..., distribute="trial")` (Python and MATLAB) ->
     GUI run option `distribute` as a key name, set from a dropdown in the function
     settings panel.
   - re-parent / reorder / insert: `change_schema_keys(db, keys_or_paths)` -> the
     existing Schema Keys dialog, with the refusals it shows coming from the backend.
4. The named target is identity-bearing the same way the iteration level is: a new
   `distribute_to` term in `compute_invocation_id`, folded in only when a name is
   given (ids for `distribute=True` unchanged), stored in `_invocation.distribute_to`.

## Status (2026-12-06): built

| Stage | Code API | GUI | Tests |
|---|---|---|---|
| 1 key set = named keys | `filters.schema_id_key_set` | — | `test_where.py::TestFilterSkippingAKey` |
| 2 failed `where=` raises | `db_load.load_all_as_df` | — | `test_where.py::TestFailedWhereRaises`, `test_hist_schema_filter_params.py` (updated) |
| 3 named distribute target | `for_each(distribute="trial")`, Python + MATLAB (`scifor.distribute_arg`) | "Save pieces at" dropdown; `set_distribute` takes a key; MATLAB and Python export | `test_distribute_named_target.py`, `distribute-cases.json` (+4), `distributeTarget.test.ts` |
| 4 re-parent a used key | `change_schema_keys` | Schema Keys dialog edits the whole tree | `test_extend_schema_keys.py::test_a_used_key_can_be_reparented` |
| 5 reorder / insert | `change_schema_keys` (rebuild in column order, recompute `schema_level`) | same dialog | `test_used_keys_can_be_reordered`, `test_a_new_key_can_be_inserted_between_used_ones` |

Identity: unchanged for `distribute=True`/off and for every stored record and
invocation. A named target is a new invocation. After a reorder, a step that
iterates two keys whose relative order changed spells its level in the new order,
so it re-runs once.

Not done: `scidb.project.verify` still digests `distribute` as a bool (a bundle
round-trip check would not tell two named targets apart; their invocation ids do).
The MATLAB cases test (`TestDistributeCases.m`) was updated but not run here (no
MATLAB in this environment).
