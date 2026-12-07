# Plan: a distributed output shows trials that other data has but it lacks

*2026-12-06. Database seen: `afl_from_PC.duckdb`, `LoadedGAITRite` (step
`loadGaitRiteOneFile`, PathInput, runs at subject/session, distribute=true).*

## The user's scenario (the spec)

1. GaitRite loads 10 trials at session level, saved per trial. Only trials
   1-10 exist anywhere: the data view shows LoadedGAITRite 10/10, all ✓.
2. EMG / XSENS load 11 trials. Trial 11 now exists in `_schema`: the data
   view shows LoadedGAITRite **missing** at trial 11, footer 10/11.
3. The user may click that cell, **Exclude LoadedGAITRite only…** (already
   in `DataViewPopup.tsx`, reason "missing on purpose"): the cell reads ⊘,
   footer 10/10.

## Why it fails today

`status.variable_status` plans the step's locations at its RUN keys
(subject, session): one location, present. `data_view._column` then splits
that cell into one per saved record (`_saved_keys`), so trials no record has
get no cell, and the footer counts only the cells it made.

## Change (scidb layer, owner `scidb.provenance.status`)

1. **Move `_saved_keys` into status** (`saved_keys(vs)`): where a variable's
   records are saved is a status concept; `data_view` only consumes it
   (NOTE 4: today data_view owns it, status should).
2. **`VariableStatus.saved_locations`** (new; empty unless records are
   saved deeper than the run keys). Built in `variable_status`:
   `planned_locations(db, saved_keys, variables=[variable, *inputs])`
   (THE planned-locations rule, so key roles apply: crossed by default,
   `trial = ragged` to expect only the trials found per session). For each
   planned saved location under a run location the step **saved at**
   (present / warning / outdated):
   - a record there -> the run location's state, its record ids;
   - `governing_exclusions` says excluded -> ⊘ (step 3);
   - otherwise -> new state **missing**.
   Run locations that are not run / failed / missing input stay one cell
   (as today). Not-recorded (`—`) saved locations are added only when a
   record of the shown variant has them (so the old distribute=false
   session record does not make a `—` gap).
3. **New state `missing`** in `STATES/GLYPHS/LABELS/MEANINGS`: glyph `∅`,
   meaning "Other data has this location, but this step saved nothing here.
   Exclude it if that is expected." Severity just below failed. A verdict
   reason (`∅ N missing`), but `needs_running` stays false (re-running the
   same file will not add a trial).
4. **Verdict and data view read the same cells**: `VariableStatus.cells`
   = `saved_locations or locations`; `verdict_of` / `_merge_locations` and
   `data_view._column` both use it, so the node chip says "✕ 1 missing"
   exactly when the column reads 10/11.
5. Frontend: add `missing` to the `State` union / severity in
   `dataView.ts` and a colour in `DataViewPopup.tsx` (glyph, label and
   meaning come from the backend reply). Rebuild the bundle.

## Logging (NOTE 2)

- `Log.info("[status] <fn> -> <var>: saved per <keys>; N planned saved
  location(s), N present, N missing (e.g. trial=11), N excluded")`.
- `Log.debug` of the first few missing saved locations.

## Tests (integration, `scidb/tests/test_pipeline_status.py`)

`TestDistributedMissingTrials`, a for_each step at session level with
distribute=True saving 10 trials (input: a session-level variable standing
in for the PathInput), then a direct save of another variable at 11 trials:
- after step 1: data view footer 10/10, no `missing` cell, verdict ✅;
- after step 2: cell `trial=11` is `missing`, footer 10/11, verdict ✕ with
  a `missing` reason, `needs_running` False;
- after `exclude_schema(variable=LoadedX, trial=11, ...)`: ⊘, 10/10, ✅;
- with `trial` ragged and a second subject with 8 trials: no false gaps.
- the existing distributed test (10/10) still passes.

## Docs

`docs/claude/pipeline-status.md` (state table, data view row) and
`docs/claude/planning-keys.md` (planned locations at saved keys).
