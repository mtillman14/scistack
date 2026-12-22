# Plan: the location picker and the Data view agree on where data should exist

*Approved 2026-12-21 with D1a and D2a; All stages built 2026-12-21. Replaces stage 3 of `plan-gui-state-one-owner.md`.*

## The request
You want one answer to "should data exist here?", as the smallest change that makes the views agree. You settled that
the Data view's rule wins: planned locations (from each key's crossed / planning / ragged role) minus exclusions. Old
Expected / Not expected marks and their per-key settings stop affecting the picker. They stay stored, and
`scidb expected` still reads them.

Out of this plan: new screens, retiring the Coverage popup, and how a picker selection is stored.

**The original outline was out of date.** It fed Expected marks into the Data view, but the marks, their popup and the
node badges have been hidden in the GUI since 2026-11-21. The disagreement you can still meet is in the location picker
(Plot Studio, and the Try popup).

## What is wrong today
Each case was reproduced on a throwaway database.

| Case | Picker today | Data view today | After this plan, both |
|---|---|---|---|
| S03 has `pre`; nobody collected `post` | `post` not listed, 5/5 | counted as expected, 5/6 | listed as missing, 5/6 |
| S02/t2 marked "missing as expected" for one variable, and a record is there | green | ⊘ excluded | excluded |
| `f` saved `O` at S1, then `g` saved `O` at S2 | S1 green | S1 "not run" (**wrong: the data is there**) | S1 holds data |
| `f` saved `H` at S1, S2/1 was saved by hand | S2/1 green | S2/1 "not run" (**wrong**) | S2/1 holds data |

The last two are Data view bugs. Pointing the picker at the Data view without fixing them would spread them.

## The design
`scidb.provenance.status.location_status(variable)` already builds the Data view's column: planned locations, per-variable
exclusions, files on disk not loaded yet, and trials saved below the level a step runs at. It becomes the only source.
The picker stops working the answer out for itself and only turns each location into a colour:

| Location | Picker colour |
|---|---|
| excluded | grey |
| holds data, and is present or has a warning | green |
| holds data, but the step should run again there (outdated, failed on a re-run, or only some Parameter values run) | amber |
| holds no data | red |

## Stages

### Stage 1: data saved another way is not "not run" (scidb, `provenance/status.py`)
- In `location_status` only: a location the newest function has no record at, but where the variable has a current record
  from another function or a hand save, becomes "present", with the detail "saved by f, not checked against g" or "saved by hand".
- Before: Data view shows S1 ○ not run. After: S1 ✓ present, "saved by f".
- `variable_status` and `step_status` do not change, so node colours do not change: `g` really has not run at S1.
- An excluded location stays excluded.
- Added while building: where the newest function *failed* but other data exists, the location stays "failed" and gains that data, as it
  already does with the function's own older result. In the picker it will be amber.

### Stage 2: the picker reads `location_status` (scidb, `provenance/locations.py`)
- `location_states` takes its locations and colours from `location_status`, passing the variant on. It still finds which
  record and code version each location shows.
- `intersect_location_states`, the Try popup and `scidb locations` go through it, so they follow with no change of their own.
- "Not recorded" and "all trials" locations keep today's form, a shorter path (`subject=S2`). If both exist at one place, the one
  holding data is shown. Saved plot selections keep their meaning.
- Too many planned locations (over 1,000,000), or a step whose level is unknown: the picker lists the locations that hold data and says why
  the rest were not checked. It must not fail or come up empty.
- Delete what nothing calls afterwards: `_expected_locations`, `_expectation_locations`, `_excluded_locations`,
  `_superseded_locations`, `_discovery_expected`, `_producing_functions`, and the tree's `basis` field. Also drop the `**grid` argument.
  **Lost:** `scidb locations EMG subject=01` uses it to narrow the search for files on disk (it never narrowed the list itself). The command
  will refuse those extra words with a clear message instead of ignoring them.

### Stage 3: wording and docs (GUI, docs)
- `SchemaLocationPicker.tsx`: "stale" becomes "needs a re-run"; the grey tooltip drops "or marked Not expected".
- Remove `basis` from `locationSelection.ts`, `plot_service.py`, `node_location_service.py` and the CLI renderer. Rebuild both bundles.
- `schema-location-status.md`: rewrite the denominator section. `expected-locations.md`: say the picker no longer reads it.
  Point `plan-gui-state-one-owner.md` stage 3 here.

## What the old rule catches, and the new answer

| The picker today | After |
|---|---|
| A step's inputs exist but it has not run there: red | same |
| A file on disk that was never loaded: red | same (tested: 3 locations both ways) |
| The data folder cannot be reached: not everything turns red | same guard (`state._discovery_gate`) |
| An input was saved again since: amber | same |
| The function's code changed: stays green | amber, as the Data view says "outdated" (D2) |
| An input gained a new version its step has not used: green | amber |
| Several Parameter values pooled, one not run at S02: green | amber |
| Location excluded for every variable: grey | same |
| Location excluded for this variable only: ignored | grey |
| Two file loaders write one variable, and only the older one has an unloaded file: red | **lost**: only the newest function's files are checked, as in the Data view. Its data already loaded still shows (stage 1) |
| Expected / Not expected marks, declared values: used | ignored (settled) |
| A subject with nothing below it anywhere: one red row | its combinations under the key roles; one row if the missing key is ragged; not listed if the subject is its own planning group |

## Logging
- Stage 1, INFO: `[status] O: 2 location(s) hold data g did not save (f: 2, by hand: 0)`.
- Stage 2, INFO: `location_states(O): 5/6 green (amber=0, red=1, grey=0) from location_status`, plus
  `N location(s) hold data but are not in the status` when N > 0. That should never appear outside the "not checked" cases.
- The existing `[timing]` line gains a `status` phase.

## Tests (targeted)
- Stage 1, `scidb/tests/test_pipeline_status.py`: two functions writing one variable; a hand save beside a step; an excluded one stays
  excluded; `step_status` of `g` is unchanged.
- Stage 2, `scidb/tests/test_locations.py`: one agreement test. For every case in `planning-keys-cases.json`, plus the existing states, loader
  and two-variant fixtures and the four cases above, the picker and `data_view` list the same locations, hold data at the same ones
  and exclude the same ones.
- Written and passing before the old helpers are deleted; the old-versus-new comparison is run once and its differences checked against the table above.
- Existing tests: with a prototype, 19 of 64 in `test_locations.py` and 3 in `test_expectation.py::TestPickerParity` changed. They assert the
  old counts, marks, `basis` or the old cache log line. Each is updated with its reason, or deleted with the rule it tested.
  128 others in the expectation, order and key-type files passed, as did the 8 location tests in `test_plot_service.py`.
- Slow files are split and run in parallel (`test_locations.py` alone takes about 90 s).

## CI tripwires
`tools/guard_tests.py`; both bundles fresh; the generated wire schema if `basis` appears in it; the e2e plot picker journeys.

## Risks
1. **Two owners?** One is removed. `scidb expected` stays a second rule, in the CLI and hidden screens only, as you settled.
2. **Old values leaking in?** Only current records count, the same ones a load returns, and marks are no longer read. If you stopped using `f` but never
   cleared its data, that data shows as present, because loads and plots still use it.
3. **More red.** With every key "crossed" (the default), uneven trials show as missing: S01 has t3, S02 does not, so S02/t3 is red. The Data view
   already says this. The remedy exists: make `trial` ragged, or exclude the location.
4. **Speed.** At 400 locations: 0.13–0.48 s today, 0.15–0.45 s with the prototype. Not measured on your real project, where an earlier version once took
   9.5 s. Compare the `[timing]` line before and after on AbilityForLife.
5. **Try with inputs saved at different levels** still lists only exact shared locations, as today.
6. **Layer:** the rule and its fix are in scidb; the GUI only changes words.
7. **Simpler version?** Only passing the variable to the picker's exclusion check would fix one row of the first table and leave two rules.
8. **Database or Python?** The reads are already batched SQL; stage 1 reuses records already read, plus one batched lookup of who saved them.
9. **New kind of bug?** A mistake in `location_status` now shows in both views at once. The agreement test cannot see that, so stage 1's tests
   check the answer itself.

## Decisions
- **D1. Data saved by another function or by hand.** (a) Fix it in the Data view, so both views say the data is there. (b) Let the picker copy the Data
  view's "not run". **Recommended: a.** The data exists, and (b) would mark plottable data as missing.
- **D2. Picker colours.** (a) Take them from the Data view's states as well, so edited code turns a location amber. (b) Share only the list of
  locations and keep today's colour rules. **Recommended: a.** With (b) one location could be "outdated" in one view and green in the other.

## Not in this plan
- Retiring the Coverage popup, `scidb expected`, or the marks.
- The Data view labels some "not recorded" cells `(all)` instead of `—` (seen in the probe with cases 1 and 2). Separate small bug, to confirm.
- The automated GUI-versus-database check on your real project. The agreement test here is its first piece.

## Ideas considered (7 agents, 1 round)
No second round: the remaining questions were settled by running a prototype.

| Angle | Idea | Kept/dropped | Reason |
|---|---|---|---|
| Architecture | One scidb function for planned minus excluded, read by both | Kept, changed | `location_status` already is that function; a new one would be a third |
| Architecture | `locations.py` reads `status.py`, never the reverse | Kept | Matches today's imports |
| Architecture, Reuse, Security, Tests, Simplicity | Pass the variable to the exclusion check | Kept, by other means | Bug reproduced; `location_status` already does it |
| Reuse, Simplicity | Call `planned_locations` directly from the picker | Dropped | Loses unloaded files and trials saved below the run level |
| Reuse | Fix inside `location_states`; readers unchanged | Kept | All readers go through it |
| Simplicity | Keep the unused helpers in place | Dropped | Dead code that states a second rule; git keeps it |
| Simplicity | Leave signatures, popup and marks alone | Kept | Except `**grid`, which only narrowed the file search |
| Performance | Run the exclusion pass once per call | Dropped | Already so in `location_status` |
| Performance, Security | Over the cap: a note, not a failure | Kept | Stage 2 |
| Performance | A lower cap for the picker | Dropped | No evidence of need; would make the views differ |
| Performance | Share reads across a Try's inputs | Dropped | No measurement says it is needed |
| Performance | Drop the file search | Dropped | Would hide files never loaded |
| Security | Check key names before quoting them in SQL | Dropped | Names come from the project; unrelated |
| Tests | Log the disagreement; pin the agreement with a test | Kept | Stage 2 |
| Tests | Reuse `planning-keys-cases.json` | Kept | Works with hand-saved records: the prototype ran all 6 |
| Tests | List of tests that change | Kept | Replaced by the measured list |
| User experience | New spelling for "not recorded" / "all trials" rows | Dropped | Short paths already work and match today; a new form would change saved selections |
| User experience | Change the wording in the same change | Kept | Stage 3 |
| User experience | Never drop a location that holds data | Kept | Led to stage 1 |
| User experience | New matching rule for Try inputs at different levels | Dropped | Existing behaviour, separate question |
