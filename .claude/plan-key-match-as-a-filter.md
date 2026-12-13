# Plan: "keys that must agree" becomes a filter row (not a Derived keys row)

Drafted 2026-12-13. Status: approved and built 2026-12-13 (with `≠` and several
comparisons, as the approved mock-up showed). What was built is recorded in
`docs/claude/plot-layers-and-levels.md`, "Key comparisons".

## The case

`SegmentedEMG_TimeNormalized` has one column per sided muscle (LHAM, RHAM, …)
per gait cycle. `Muscle` / `MuscleSide` are derived from the column names. The
gait cycle's side is `SegmentedEMG.side` (a text column of another variable at
the same level). Wanted: the L line is L muscles on L cycles, the R line R
muscles on R cycles, i.e. `where SegmentedEMG.side == MuscleSide`.

## What already exists (checked on a copy of afl.duckdb, 2026-12-13)

- `PlotSpec.key_matches = [("MuscleSide", "side")]`, owner
  `reduction.MatchKeys`. This IS the wanted filter.
- `PlotSpec.factor_variables = [FactorVariable("SegmentedEMG", "side")]` joins
  the column as factor `side`. `groupable_report` offers `SegmentedEMG.side`.
- Together: `keys that must agree (MuscleSide = side): 440 -> 220 row(s)`,
  same marks (per MuscleSide, averaged over trial, cycle), `side` collapsed.

So no new filter concept and no new owner. The gap is the GUI only:

1. The control sits under Derived keys ("only where ="), where nobody looks
   for a filter.
2. Its dropdown lists only keys already in the plot, so `SegmentedEMG.side`
   is absent until the user first joins it through Colour by.

## Proposed change (GUI layer only)

1. Remove the "only where =" header row from `DerivedKeysEditor.tsx`
   (`DerivedKeysGrid` `headerRow` prop goes if nothing else uses it).
2. Add a "Keys that must agree" row under Data → Filters:
   `[key A] = [key B or Variable.column]  ✕`, plus "+ Add".
   - A: any key of the plot (derived or schema).
   - B: any other key of the plot, plus the groupable variables / columns
     (the list Colour by already loads; no new endpoint).
   - Picking a `Variable.column` for B adds it to `factor_variables` (if not
     there) and writes the pair with its factor name. Removing the pair
     removes a factor variable that nothing else uses (role, colour, order).
   - Edits stay in `derivedKeys.ts` (`setKeyMatch`, `matchChoices`) or move
     with the row to a `keyMatches.ts`; one owner either way.
3. Backend: nothing new expected. Check that a factor variable joined only
   for a pair never changes marks (it resolved as `collapse` in the check).
4. Fix found on the way: joining a text column as a factor logs
   `WARN: SegmentedEMG.side holds a number in only 0 of 44 record(s)` and
   writes a journal note. Wrong for a column used as a factor.

## Logging and tests

- Log: `[Plot Studio] key_match A = B (joined Variable.column)` on the edit;
  the existing INFO `keys that must agree (A = B): n -> m row(s)` stays.
- `derivedKeys.test.ts` (or `keyMatches.test.ts`): choices include groupable
  columns; picking one adds the factor variable; removing cleans it up.
- `scistackplotdb/tests`: one test with a column of ANOTHER variable as B
  (today's tests join a whole variable `Side`).
- `tests/e2e/test_plot_keys_agree_journey.py`: drive the new row.

## Not in scope

- A general expression language (`where=` with arbitrary operators between
  variables). Equality between two keys is the 80% case.
- Saved plots: `key_matches` and `factor_variables` keep their shape, so
  nothing to convert.
- Docs to update: `plot-layers-and-levels.md` ("Keys that must agree"),
  `plot-studio-controls.md` (row 23).
