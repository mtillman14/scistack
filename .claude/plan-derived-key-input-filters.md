# Plan: derived key filters on function node inputs

**Drafted:** 2026-12-23. **Status:** approved 2026-12-23, all stages, D1 = `NaN`
at the same size. Stage 0 found that the canvas's "outdated" is judged in
`provenance/status.py` as well as predicted in `provenance/query.py`: both compare
the recorded definition with the current one.
**Read first:** `docs/claude/derived-keys-project-store.md`,
`docs/claude/input-binding-round-trip.md`, `docs/claude/struct-columns.md`,
`docs/claude/for-each-input-unwrapping.md`.

## The request

You want to run `aggTableData()` on only the data where the derived key
`joint_laterality` is `Ipsi`, that is, where a joint's side (read from its
column name) equals the gait cycle's side (`SegmentedXSENS.side`). Today only
plots and statistics can use derived keys; a function node cannot.

Out of this plan: filters on `Merge` inputs, OR / `!=` / several values for one
key, and derived keys in the node-wide Filters section.

Settled with you on 2026-12-23:

- The column names the function sees do not change, and the data must pool.
- All four kinds of derived key can filter (column names, typed by hand,
  `where=`, categorical variable).
- A filter belongs to one input of a node, not to the whole node.
- It works in Python and MATLAB code too; the GUI is one way to set it.
- Editing a key's definition marks the results that used it as out of date.

## What you will see

On the `aggTableData` node, under **Inputs > structVector**, next to the column
picker: **Keep only** `[joint_laterality v] = [Ipsi v]`, with **+ Add**. Several
rows mean AND. The node shows a chip: `structVector: joint_laterality = Ipsi`.

The function still gets one struct per gait cycle, with every field:

| cycle | side | before: LHIP | before: RHIP | after: LHIP | after: RHIP |
|---|---|---|---|---|---|
| 1 | L | data | data | data | **all NaN** |
| 2 | R | data | data | **all NaN** | data |

So `AggXSENS.LHIP` is still cycles x time points, with numbers in the rows of left
cycles and `NaN` in the rows of right cycles; `AggXSENS.RHIP` is the reverse. Both
now mean ipsilateral. Whatever reads `AggXSENS` must ignore `NaN` rows
(`mean(x, 1, 'omitnan')`), and `size(x, 1)` is no longer the number of cycles used.

One rule covers all four kinds:

1. A field that does not match is blanked: its numbers become `NaN`, at the same
   size. Its name stays. Whole numbers and logicals become decimals so they can
   hold `NaN`; text and anything else that cannot becomes empty.
2. A record with no matching field at all is not passed. That is what
   `side = L` or a typed `Cohort = young` does.
3. A call left with no records does not run, and is reported as "no data".

A cycle with no recorded `side` has no `joint_laterality`, so all its fields are
blanked and it is left out, as plots do today. The log counts these.

Keys are still made and edited only in the Derived keys window.

The same thing in code (a wrapper around one input, like `Fixed` and `Variant`):

```python
for_each(agg, inputs={"structVector": Keep(SegmentedXSENS_TimeNormalized, joint_laterality="Ipsi")}, ...)
```
```matlab
scidb.for_each(@aggTableData, struct('structVector', ...
    scidb.Keep(SegmentedXSENS_TimeNormalized(), joint_laterality="Ipsi")), {AggXSENS()}, ...)
```

## How it works

| Concept | Owner after | Today |
|---|---|---|
| A key's stored definition | `scidb.store.derived_keys` | same |
| Which level each row / column has for a key | **`scifor.derived`** (new): `DerivedKey`, `where_key`, "two keys agree", the level lookup | `scistackplot` (`model.derived`, `reduce.derived_keys`, `MatchKeys.same`) |
| What a plot does with those levels (depth, order, notes) | `scistackplot.reduce.derived_keys` | same |
| What an input keeps | `scidb.model.keep.Keep` (new wrapper, one entry in `input_spec._wrapper_table`) | none |
| How a kept input is stored, compared and worded | `scidb.provenance.intent` (`normalize_columns`, `selector_json`, `same_columns`, `describe_columns`) | same, for columns only |

- **Why `scifor`:** `scidb` must not import `scistackplot`, and neither may the
  reverse. `scifor` is the lowest layer, has no database, and `scidb` already
  depends on it. `scistackplot` gains it as a dependency (D4).
- **One evaluation per run.** The key is evaluated on a small table of record x
  column names (44 x 10 here), never on the vectors. No SQL: it is too small to
  gain from it, and the formula would then exist twice.
- **When it is applied:** in `scidb`, before the first call of your function and *after*
  the run has noted which records each call reads. Python does this for
  MATLAB runs too, so there is no filter logic in MATLAB.
- **Why after:** every loaded record stays listed as an input of the result.
  Status predicts results from those records, so it needs no filter logic. If
  records were removed first, every filtered node would look out of date forever.
- **Identity** (what makes two results different results). For each input of a
  result, the database already stores the columns that were selected, in a field
  called `selector`. It is part of the result's identity, the skip check ("already
  computed?") compares it, and the canvas shows it. The filter goes in the same place:
  the key, the value, and the key's definition (including the keys a `where=`
  formula reads). A node's `where=` is *not* part of the call's identity, which
  is why this is not built as one: an Ipsi run could be skipped because a Contra
  run had read the same 44 records.
- **Editing a key:** status looks the key up again when it predicts a result, so
  a changed definition gives a different identity and the result shows as out of
  date. Before: you change `joint_laterality` to `joint_side != side` and
  `AggXSENS` still looks complete. After: `aggTableData` shows as out of date and
  re-runs. If you rename `Ipsi`, or delete the key, the result is out of date and
  the next run stops with a message naming the missing key or value.

## Stages (one commit each)

**0. Confirm (read only).** Not yet read in full:
- `provenance/query.py` ~5165-5244: the one place status turns stored selectors
  into a predicted identity, and whether the out-of-date reason can name the key.
- That a call with no data is remembered as "no data" for a variable input, as
  it is for a missing file.
- That `matlab_loop`'s plan is built from the frames after the new step.
- Where a categorical key's value per location is worked out today
  (`scistackplotdb.source._keyed_values`) and whether that can move to `scidb`
  for both to use. If it cannot, a test holds the two to the same answers.

**1. `scifor` + `scistackplot`: one evaluator.** Move the pure part down;
`scistackplot` imports it. Plots must not change.

**2. `scidb`: `Keep` in Python.** Wrapper, evaluation, blanking, selector,
status. Works with `Fixed`, `Variant`, column selection and `for_columns`.
Refused with a clear message: a `Merge`, a `PathInput`, an unknown key, an
unknown value (listing the real ones), a key that says nothing about this input,
and a categorical key with two values at one location.
`_resolve_mapping_inputs` looks through `Fixed` only; it must look through `Keep`
too, or structs would arrive as a table.

**3. `scimatlab`: `scidb.Keep`.** A builder class plus one branch each in
`describe_input_for_python` and `wire._reconstruct_input_for_keys`.

**4. `scistack-gui`: the "Keep only" rows and the chip.** Stored in the node's
existing `columnSelections` entry for that input, so the per-node run, pipeline
run, generated MATLAB and both code exports all read one list. The key and value
lists come from the existing derived-keys endpoint. Rebuild the bundles.

**5. Docs.** New `docs/claude/derived-key-input-filters.md`; correct
`derived_keys.py`'s "`for_each` does not know them" and "display and analysis
only"; user guide `docs/guide/for_each.md`.

## Logging

All tagged `[derived_keys]`, once per input per run:

- `aggTableData.structVector: keep joint_laterality = Ipsi (joint_side == side): 44 record(s) x 10 field(s): 220 kept, 220 blanked, 0 record(s) left out`
- `... per field: LHIP 21, RHIP 23, ...` (records that kept data)
- WARN: fields the key does not name; locations with no `side`; a field left with no data anywhere.
- On a refusal, the key, the value asked for and the values that exist.
- When status finds a changed definition: old and new formula.

## Tests (targeted)

- New `scifor/tests/test_derived.py`: the four kinds, `==` / `!=`, text on the
  right side, missing keys.
- Existing, unchanged, to prove stage 1: `scistackplot/tests/test_derived_keys_owner.py`,
  `test_derived_keys_figures.py`, `test_comparison_keys.py`, `test_key_matches.py`;
  `scistackplotdb/tests/test_derived_keys_db.py`; `scistackstats/tests/test_derived_keys_stats.py`.
- New `scidb/tests/test_keep_input.py`: your case (struct records, L and R
  cycles, aggregated above `cycle`); each kind; field names unchanged; only the
  wrapped input filtered; Ipsi then Contra both compute and both are kept;
  second run skips; an edited definition is out of date in both status and the
  skip check; every refusal; blanked fields keep their size (vector, matrix, single
  number, whole numbers, text).
- Existing: `scidb/tests/test_selector_round_trip.py`, `test_identity_parity.py`
  (selectors without a filter stay byte-identical), `test_column_selection_lineage.py`.
- New `scimatlab/tests/test_bridge_keep.py` and `matlab/scidb/TestKeep.m`. The
  `.m` test needs you or CI: I can't run MATLAB here.
- GUI: extend `test_column_selection_binding.py`, `test_column_selection_run_inputs.py`;
  one check that all run and export routes give the same filter.

**CI tripwires:** `tools/guard_tests.py`; `test_scidb_boundary.py` (GUI and
scimatlab); `scistackplot/tests/test_import_cost.py` and `pyproject.toml`
(new dependency, stage 1); `test_matlab_for_each_parity.py`; `test_bundle_freshness.py`;
the browser journeys that open a function node's Inputs (stage 4).

## Risks

1. **Two owners?** Stage 1 removes the risk for the formula. The categorical
   key's value per location is the open one (stage 0).
2. **History leaking in?** A key deleted or renamed after a run is an error on
   the next run, never the old definition. The recorded definition is only
   compared, never used.
3. **Simplest version?** Simpler would be whole records only, but every cycle
   has an ipsi and a contra joint, so it cannot express your case. Left out: OR,
   `!=`, and several values for one key.
4. **Database or Python?** Python (see above).
5. **New kinds of bug.** Functions after `aggTableData` (`meanStdStruct`,
   `SPM_Analysis`) will meet whole rows of `NaN`. I haven't seen their source.
   SPM in particular may give `NaN` everywhere or stop.
6. **What gets deleted?** The evaluator code in `scistackplot`, once it has
   moved. It is moved, not rewritten, so its tests run unchanged. No GUI or
   behaviour is lost.
7. **Hot spot.** `foreach_prepare.py` gets one call; the logic lives in a new
   module.

## Decisions

- **D1. What is in a blanked field?** (a) **Recommended:** `NaN` at the same size.
  You called it more typical, and `aggTableData` needs it: it stops with
  `aggTableData:lengthMismatch` when one cycle's field has length 0 and another's
  101, and it refuses an empty field outright. (b) `[]`: `aggTableData` would have
  to be changed to skip empty fields; its output would then hold only the cycles
  used, with no `NaN` rows.
- **D2 (decided: a). If the recorded `side` values change but the key does not, is the result
  out of date?** (a) **Recommended:** only through the data itself. In your
  pipeline that works: `side` and the angles both come from `SegmentedXSENS`, so
  re-running it makes both out of date. A categorical key from an unrelated
  variable (say, `Demographics.Sex`) would not be noticed; the guide will say so.
  (b) Track every value: always right, but status must evaluate every filter on
  each canvas refresh.
- **D3 (decided: a). Fields the key does not name** (say, a `time` field that `joint_side`
  has no entry for): (a) **Recommended:** blanked, as plots leave them out, with
  a warning naming them. (b) Kept as they are, so the same key would mean
  different things in a plot and in a run.
- **D4 (decided: a). Where the shared evaluator lives:** (a) **Recommended:** `scifor`, with
  `scistackplot` depending on it. (b) A second evaluator in `scidb`, which is
  the kind of duplicate NOTE 4 forbids.

## Not in this plan

- The items named under "The request", and renaming columns to a shared name
  (`LHIP` and `RHIP` to `HIP`).
- `aggTableData`'s first line, `table2struct(structVector)`: since v0.4.78 it gets
  a struct array, not a table, so the line has to go. In the user's library.
- Found on the way, separate fix: `scidb/model/filters.py:510`, `:540` and `:604`
  put a column name into SQL without escaping a `"` in it.

## Ideas considered

One round, 7 Haiku agents, 21 ideas. No second round: every angle returned
something, and the conflicts were settled by reading the code.

| # | Angle | Idea | Result | Why |
|---|---|---|---|---|
| 1 | Architecture | New `where=` filter class in `scidb` | Dropped | Those return locations; cannot say "LHIP but not RHIP in this cycle" |
| 2 | Architecture | Drop whole records after load | Dropped as the main rule | Every cycle has a matching field; kept only for records with none (rule 2) |
| 3 | Architecture | Key definition in the result's identity | Kept | Goes in the edge selector |
| 4 | Logging | Log what the filter did | Kept, changed | Once per run, counting fields too; existing tag |
| 5 | Logging | One end-to-end test file | Kept, changed | Checks fields, not only records |
| 6 | Logging | MATLAB parity test | Kept | New files; `test_bridge_where.py` is about `where=` |
| 7 | UX | "22 of 44 records" on the node | Dropped | Evaluates on each refresh, and stays 44 of 44 in your case; the chip is kept |
| 8 | UX | Keep field names, empty the values | Kept, changed | Rule 1; `NaN` at the same size, not empty (D1) |
| 9 | UX | Pick derived keys in the Filters section | Kept, moved | That section is node-wide; you chose one input |
| 10 | Security | Names and values as data, existing quoters | Kept | `_escape_matlab_dq`, `repr`; no SQL is built |
| 11 | Security | One SQL identifier quoter first | Dropped here | Real, but this feature adds no SQL; listed as a separate fix |
| 12 | Security | Filter in the call's identity | Kept | Confirmed: `where=` is left out (`foreach_config.py`) |
| 13 | Simplicity | One evaluator for plots and runs | Kept | Stage 1 |
| 14 | Simplicity | A wrapper, not a `for_each` option | Kept | Fits "one input"; needs more than the one table entry it claimed |
| 15 | Simplicity | Whole records only in v1 | Dropped | Leaves out your case |
| 16 | Reuse | Move the plot's evaluator down a layer | Kept | Stage 1, to `scifor` |
| 17 | Reuse | Mask inside `scifor`'s per-call `where=` | Dropped | That keeps rows, not fields, and would need a MATLAB twin |
| 18 | Reuse | Formula text in the recorded `where=` | Dropped | That text is display only; the definition goes in the selector |
| 19 | Performance | Evaluate once, in prepare | Kept, changed | After the inputs are noted, not before (see "Why after") |
| 20 | Performance | pandas, not SQL | Kept | Too small to gain |
| 21 | Performance | Send less data to MATLAB | Dropped | `NaN` at the same size crosses like any data (D1) |
