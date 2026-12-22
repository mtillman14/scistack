# Plan: warn when one trial holds cycles from different splits

*2026-12-21. Status: approved with D1 (a), D2 (a), D3 (a); all stages built.*

## The request
When a split leaves a trial with cycles from more than one split, say so. Today the next step reads all of them. Nothing is blocked: replacing one method with another is legitimate.

## What happens today (tested on made-up data)
- **Two functions, same trial:** the old split saved 3 cycles, then the new one saved 2. The next step read all 5. The new step shows "1 missing" but not why; the old step stays green.
- **One function, edited:** it saved 3 cycles, and after the edit 2. The next step read the 2 new cycles plus old cycle 3. The step stays green.

## What you would see
- **On the step:** an amber chip, `⚠ 1 trial mixed`. The colour doesn't change because of it. Before: the edited split step is green with no chip. After: green with this chip.
- **On hover, in the run report and in the log:** "SegmentedEMG at PLT005, trial 1 holds cycles from split_new (1-2) and split_old (1-3). The next step reads all of them."
- **For an edited function:** "...cycle 3 is left over from an earlier version of split_old."
- The warning goes away once the extra cycles are deleted.

## The rule
Look at the current data under each location a step ran at (for a split, one trial). It is mixed if either is true:
1. It comes from more than one function.
2. It comes from one function with the same inputs and Parameter values, but some of it was not saved by that function's newest run there.

Not mixed: several Parameter values side by side, different functions on different subjects, or a hand-saved value.

## Stages
1. **scidb, the rule.** One new function in `scidb.provenance` owns the rule and its wording. The step status, run report and log all call it, so Python and MATLAB runs get the same answer.
2. **GUI, the chip.** Show the chip on every step that saved part of the mix. Clicking it opens the Data view on that variable. Rebuild both bundles.
3. **GUI, the cleanup.** Add "Delete leftovers…" to the Data view, using the existing delete: it lists what goes, including results computed from it, asks for a reason, and can be undone.

## Logging
One `[mixed]` line per variable: the locations, the functions or versions, the cycle numbers and the time taken.

## Tests
- **New `scidb/tests/test_mixed_saves.py`:** both cases above, each "not mixed" case, trials with different cycle counts, and the warning clearing after a delete and returning after an undo.
- **Existing scidb tests:** `test_pipeline_status.py`, `test_run_report.py`, `test_data_saved_elsewhere.py`.
- **GUI:** `test_steps_to_check.py`, `stepVerdict.test.ts`, one browser test for chip, delete, chip gone.
- **Before release:** guard tests, scidb boundary, statement budget, bundle freshness, and a timing on a copy of your database.

## Risks
- **False alarms:** if you keep two methods in one variable on purpose, the chip stays. Separate variables avoid it.
- **Slower canvas:** the check should be one database query per variable, reusing data the status already loads.
- **Two owners:** the Data view already notes "written by 2 functions". It stays, because it describes the whole variable and not one trial.
- **Old data raising the warning:** only data the next step would read counts. Deleted, cleared or replaced results never do.
- **Simpler version:** warn about two functions only. It skips the harder rule 2, but misses the edited split, which stays green today and is easier to do by accident.
- **What gets removed:** nothing. No existing screen or check covers this.
- **Settled:** "same inputs" is scidb's variant key, which names where the inputs are and the Parameter values, not which record or code. An upstream re-run doesn't change it.
- **Settled:** the chip is its own, beside the reason chip, because "1 missing" would otherwise hide it.

## Not in this plan
Blocking a run, deleting anything automatically, or changing which cycles the next step reads.

## Decisions
- **D1. When to warn?** (a) After the run saves. **Recommended:** leftovers are only known then, and the older cycles are still stored, so nothing is lost. (b) Also before the run, for the two-function case. I first suggested before; this is simpler and covers both cases.
- **D2. How strong?** (a) Amber chip, colour unchanged. **Recommended:** the step did run correctly. (b) Turn the step red. Running it again would not fix it, so red would mislead.
- **D3. Include the cleanup button (stage 3)?** (a) Yes. **Recommended:** deleting cycle by cycle is slow and easy to get wrong. (b) No, warning only.
