# Plan: variant groups inside a Merge -- refuse ambiguity, pool on request

*Drafted 2026-12-03. Status: built 2026-12-03, Python and MATLAB (MATLAB
suite not run by Claude). Option 1 of the variant-split bug.*

**Deviations:** (1) the check is NOT in the Selection builders: those run
before the loop, so raising there would fail the whole run. Instead
`scifor.Merge.check_combo(metadata)` (no-op hook, called by
`_prepare_merge` per combination) is overridden by scidb's `LoadedMerge`.
(2) `Fixed` stripping `__branch_params` is avoided with a
`keep_branch_params` flag the Merge loader passes down `_load_input`; the
branch params come from the loaded column (the same source as the plain
split), not a graph query. (3) Stage 0 case 6 (two pooled constituents
sharing a key) was dropped: two copies of one variable clash on their data
column first, and the clash rule is covered elsewhere. (4) **MATLAB:** its
loop joins per combination in MATLAB, so the check crosses as data: the
bridge ships `merge_refusals` (aligned with `full_combos`, from
`merge_refusals_at`) and `+scifor/for_each.m` raises `scidb:MergeVariants`
per combination (`refuse_merge_combo`). Bridge side tested in Python
(`test_bridge_merge_variants.py`); MATLAB side written, not run.

## The bug

A Merge constituent with several variant groups at a location (e.g.
`Filtered` at `low_hz=20` and `low_hz=30`) is POOLED silently: one call
gets both variants' rows, each key repeated, with nothing saying which row is
which. A plain input in the same place splits into one call per group, and
`AcrossVariants` on a plain input adds a branch_param column. Neither
happens through a Merge, because the split/pool bookkeeping in
`run/foreach_prepare.py` (Step 12, `_across_params`, `RecordPool`) only acts
on plain-DataFrame inputs. Pinned by two `xfail(strict)` tests in
`scidb/tests/test_merge_constituent_wrappers.py`.

## Goal (decided 2026-12-03: option 1)

| Constituent at a location | Result |
|---|---|
| one variant group (the common case, or pinned by `Variant(...)` or by **Make current**) | unchanged |
| several groups, wrapped in `AcrossVariants` | pooled, with each namespaced branch_param (`bandpass.low_hz`) attached as a column, exactly as for a plain `AcrossVariants` input |
| several groups, NOT wrapped | that combination fails with an `ActionableError` naming the constituent, the location and the groups: "Merge 'gf' constituent Filtered has 2 variants at subject=S01 (bandpass.low_hz=20, bandpass.low_hz=30). Pin one with Variant(Filtered, low_hz=20) or Make current in the Variants popup, or pool them with AcrossVariants(Filtered)." |

No per-variant split of a Merge: anyone who wants every combination writes
`EachOf(Merge(Variant(A, ...), B, ...), Merge(Variant(A, ...), B, ...))`.

Out of scope: splitting a Merge per variant combination (option 2), and
branch-param inheritance by the Merge's output (a separate known limit).

## Stage 0 - tests first (they fail today)

`scidb/tests/test_merge_constituent_wrappers.py`, the `variant_db` fixture
(two `bandpass` variants of a trial-level `AvFiltered`, a subject-level
`AvCovar`):

1. Unwrapped, per subject -> every call fails with the message above (both
   variants named); the run report shows it per combination, nothing saved.
   Replaces the `xfail` split test.
2. `AcrossVariants(AvFiltered)` -> one call per subject, 4 rows,
   `bandpass.low_hz` in {20, 30}. Removes the `xfail` from the pooled test.
3. `Variant(AvFiltered, low_hz=20)` -> runs, 2 rows per call, all 20.
4. A Make-current pin on `AvFiltered` (`scidb.store.variant_pins`) -> runs
   with the pinned variant only (no error): the pin is applied at the leaf
   load already (`_load_input(use_default=True)`).
5. `Fixed(AvFiltered, trial="1")` with both variants -> the same error
   (`Fixed` strips `__branch_params` on load; the check must not depend on
   that column -- see stage 1).
6. Two `AcrossVariants` constituents with the same branch_param key -> the
   clash error (`column_clashes`) names `bandpass.low_hz`; documented, not
   special-cased.
7. Full iteration (subject x trial) with two variants -> the same error per
   combination (a Merge never picks a variant for you at any level).
8. Single-variant Merges: the existing Merge tests stay green unchanged.

Run them; confirm 1, 2, 5, 7 fail before the fix (NOTE 2).

## Stage 1 - where the check lives (one owner)

The facts it needs already exist, keyed by record id (which every wrapper
keeps, unlike `__branch_params`):

- `MergeLineage` (`run/merge_lineage.py`) records each constituent's rows
  per location BEFORE the loader strips metadata, and `rids_at(combo)` picks
  them the way scifor's per-combo filter does (Fixed pins, coarse keys).
- The rid -> branch_params lookup `foreach_prepare` builds as `rid_to_bp`,
  and `bindings.variant_signature` (THE "same variant?" recipe).

New owner in `run/merge_lineage.py`:
`MergeLineage.variant_groups_at(combo, rid_to_bp) -> {constituent: {sig:
[rids]}}`, and `check_merge_variants(lineage, combo, rid_to_bp, pooled)`
that raises the `ActionableError` above for any constituent with more than
one signature that is not in `pooled` (the constituents wrapped in
`AcrossVariants`, read from the Merge spec once). DEBUG log per combo:
`[merge] <name> at <combo>: <constituent> -> N group(s)`.

**Where it is called:** the per-combo hook that already reads the lineage
(the Selection builders in `foreach_prepare.py`, ~l.1637 full iteration and
~l.1785 aggregation, which call `merge_rids_at`), so a failing location
fails ALONE and the rest of the run goes on. Verify first that an exception
raised there is recorded as that combination's failure (not the whole run);
if it is not, raise from scifor's per-combo input preparation through a
`LoopHooks` entry instead, and note it here. Not at load time: a location the
run does not iterate must not fail it.

## Stage 2 - AcrossVariants attaches its columns inside a Merge

Extract the column attachment in `foreach_prepare` (Step 12: map
`__record_id` through `rid_to_bp`, attach each namespaced key, warn on a
collision with a data column) into one function,
`attach_branch_param_columns(df, rid_to_bp, label) -> (df, attached,
collided)`. Callers:

- the plain `AcrossVariants` path (unchanged behaviour);
- the Merge loader (`foreach_load.py` Merge branch) for each constituent
  wrapped in `AcrossVariants`, BEFORE `__record_id` is stripped, so the
  columns ride into the join as ordinary data columns.

If `rid_to_bp` is not available at load time, compute it there with the same
lookup (find its owner in stage 1; do not add a second query).

## Stage 3 - parity, GUI, docs

- **MATLAB:** `scidb.for_each` in MATLAB loads a Merge through the Python
  loader (`describe_input_for_python` -> `for_each_describe_loaded_input`);
  confirm the check and the columns apply there with one MATLAB test
  (unwrapped -> error; `scidb.AcrossVariants` -> column). MATLAB scifor-only
  Merges have no variants (plain tables).
- **GUI:** no new UI. The error reaches the run report like any per-combo
  failure; its text names both fixes the GUI user has (**Make current** in
  the Variants popup) and the code fixes. Port chips already show
  `Variant`/`AcrossVariants` pins carried from code.
- **Docs:** `merge-node.md` (rule table above; close the "Open" note; owners
  table gains `check_merge_variants` and `attach_branch_param_columns`),
  `variant-selection.md` (Merge section), the `AcrossVariants` docstring
  (remove the known-gap note), `variant-space.md` if it lists the split's
  consumers.

## Tests

| Where | What |
|---|---|
| `scidb/tests/test_merge_constituent_wrappers.py` | stage 0 cases 1-7; both `xfail`s removed |
| `scidb/tests/test_aggregation_with_variants.py` | plain `AcrossVariants` unchanged after the extraction (existing tests) |
| `scidb/tests` Merge files | single-variant Merges unchanged (existing tests) |
| MATLAB suite | unwrapped error; `scidb.AcrossVariants` column |

## Decided

- Option 1 (refuse unless pinned or pooled) over option 2 (split per
  combination) -- user 2026-12-03.
- No migration handling (beta).
