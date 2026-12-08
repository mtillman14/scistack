# Plan: the full Data view lists every location, like a focused view (2026-12-08)

## Problem

Focused on one variable, the Data popup's rows are that column's cells (every
planned location at its keys: present, missing, not run, excluded, `(all)`,
`—`), so "Expand all" shows every key's status. The full view ("all
variables") built its rows from `distinct_schema_combinations(schema_keys)`,
which keeps only `_schema` rows NON-NULL at every key. Result:

- data saved coarser than the deepest key (a planning group whose variables
  are session-level, a subject-level raw) has **no row at all**;
- a planned-but-unsaved coarse location (a session nothing was saved at) has
  no row, so its ○ / ↓ / ∅ is invisible except folded into a parent.

Repro (scratch probe): schema `[group, subject, session, trial]`, `group`
planning; group A saves trials, group B saves sessions. Full view: 8 rows, all
group A. Focused on RawB / BOut: 8 rows each, none of them in the full view.

Chesterton's fence: the full-depth restriction dates from the first version
(the loop even drops `None`, so coarser rows were meant to be listed; the SQL
`IS NOT NULL` defeated it). 35052bb3 then added "a not-run `(all)` location is
never a row of the full view", a cosmetic choice, now reversed by the request
that the full view work like a focused one.

## Decision

One rule for every view, owned by `data_view._row_locations`: **the rows are
the locations the shown columns have cells at.** The full view shows every
column, so its rows are the union of every column's planned locations.

Different variables in different planning groups: no new semantic. Each
column's cells stay `status.planned_locations` (one owner; the step verdict and
the footer read the same). Hence in the full view:

- a group's rows appear even if only its own variables exist there;
- a variable whose keys have no values in a group (trial-level RawA in a
  session-only group B) plans nothing there: `·` (not at this level);
- a variable that is planned in a group where it has no data reads ○ / ↓
  there, as it already does in its focused view and footer. The group's row
  rolls it up into one cell; clicking it and **Exclude <var> only…** (reason
  "not part of this arm's design") makes the whole group ⊘ and drops it from
  `expected`, the same remedy planning-keys.md gives for a condition not done.

Rejected: hiding a variable in groups where it (or its inputs) has no data.
With `subject` as a planning key that would hide a subject whose raw data was
never loaded, a real gap.

## Steps

1. `scidb/provenance/data_view.py`: `_row_locations(columns)`, one rule; log
   the row count per view and how many rows are coarser than the full depth.
2. Tests (`scidb/tests/test_pipeline_status.py`): planning-group scenario,
   full-view rows ⊇ every focused view's rows; group B present; RawA `·`
   in group B; update the `(all)` assertion.
3. GUI test `test_step_status_service.py` wording if needed.
4. Docs: `pipeline-status.md`, module docstring, `dataView.ts` comment.
