# Plan: several struct records arrive as a struct array, not a table

**Request.** A variable saved as structs should reach the function as structs when `as_table=false`, including when one call covers several records. Only `as_table=true` should give a table. Skip rules, storage and column selection are not changed.

## What changes for you
- **Before:** `aggTableData` runs per subject/session/task. `structVector` is a table with one row per trial/cycle and variables `RHAM`, `RRF`, ...
- **After:** `structVector` is an M×1 struct array. `structVector(3).RHAM` is 101×1, the shape it was saved in.
- One record is still a scalar struct, so `for i = 1:numel(structVector)` works for any count.
- In Python, several records arrive as a list of dicts. One record is still a dict.
- `as_table=true` still gives the table, with trial and cycle. The struct array has no trial/cycle labels (neither does today's table).
- Variables saved as tables are unchanged. I checked that they are never marked as structs, even with one row.

## When a step is skipped (your question: 10 trials, 5 already done)
I ran this in Python against a throwaway database:
- 5 trials aggregated, then 5 added: the step runs once **with all 10**.
- Nothing new: skipped.
- 1 of the 10 recomputed: runs again with all 10.
- **Exception:** trials whose upstream settings differ are not mixed. Two trials made with another `gain` ran as their own call of 2, and the original 10 were skipped. `AcrossVariants` pools them.

This plan keeps all of that. One consequence: an aggregation that already finished with the table stays skipped after the upgrade until its inputs or code change (D1).

## Stages
1. **scifor, Python** (`_extract_data` in `foreach.py`): build one dict per row for a marked input; return the dict for one row, the list for several. Remove the "several rows stay a table" path. Update the `mapping_inputs` text in `hooks.py`.
2. **scifor, MATLAB** (`extract_data` in `+scifor/for_each.m`): same rule. One helper turns a row into field values, used for one row and for many, so shapes cannot differ.
3. **scidb, structs inside structs** (`mapping_data_columns`, `_resolve_mapping_inputs`): these are stored whole in one column and not marked today, so several arrive as an object array in Python. Mark them too, and have stages 1–2 return the stored struct as is.
4. **Docs:** correct `matlab-type-roundtrip.md` and `for-each-input-unwrapping.md` (it wrongly promises a cell array); add the rule to `docs/guide/for_each.md` and the breaking change to the release notes.

## Logging
- Once per input: `input 'structVector': struct records, 22 per call -> struct array (as_table=true gives a table)`.
- Reword `struct-valued input(s) rebuilt per combo`, which was misleading in your log.
- Failure messages say `list of 22 dict (RHAM, RRF, ...)` instead of `list of length 22`.

## Tests (targeted)
- Replace the two tests that require a table: `test_mapping_input_multi_row_slice_stays_a_frame` (`scifor/tests/test_foreach_standalone.py`) and `test_marked_multi_row_slice_stays_a_table` (`TestSciforForEachMappingInputs.m`).
- Add: field shapes for equal and unequal vector lengths; text fields; a one-field struct; `Fixed`; `as_table=true` and column selection still win; nested structs.
- Add to `scidb/tests/test_dict_record_roundtrip.py`: your 5-then-10 case with struct inputs, checking the function gets all 10 and the next run is skipped.
- Also run `test_bridge_mapping_inputs.py`, `test_bridge_glue.py`, `test_run_option_variants.py`.
- CI tripwires: `tools/guard_tests.py`, plus any golden snapshot containing the reworded log lines. No GUI bundle changes.
- **There is no MATLAB here and I found no MATLAB job in CI**, so you would need to run `TestSciforForEachMappingInputs.m` before release.

## Risks
- **Breaks functions that use the table.** `mean(structVector.RHAM, 1)` becomes `mean([structVector.RHAM], 2)`, or set `as_table=true`. No extra setting is added to keep the old behaviour.
- **Two languages, one rule:** Python and MATLAB each build the value, as now. scidb stays the only place that decides which inputs are structs. Matching tests cover both.
- **Speed:** building many structs is slower than slicing a table. I'll time it on 1,000 records.

- **What the removed path covered:** only calls with several struct records. Calls with no records are still reported as no data, and if none of the expected fields are present the function still gets the table, now with a warning in the log.
- **Old values:** none can leak in. Which records are loaded does not change, only their form.
- **Database:** no SQL change. The fields must stay in separate columns for column selection and `as_table`.

## Decisions
- **D1. Aggregations already finished with the table.** (a) Leave them skipped; rerun by hand if wanted. (b) Force all of them to rerun. **Recommend (a):** their inputs and code have not changed, so the saved results are still valid.
- **D2. `AcrossVariants` inputs.** (a) Keep the table. (b) Struct array. **Recommend (a):** the table carries the columns saying which setting each row came from, and a struct array would lose them.
- **D3. Stage 3 (nested structs).** (a) Include. (b) Leave for later. **Recommend (a):** otherwise the same surprise remains for those variables.

## Not in this plan
Trial/cycle labels inside the struct array, column selection results, `Merge`, and variables saved as plain vectors.
