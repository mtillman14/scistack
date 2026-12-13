# Plan: each sided muscle on its own leg's gait cycles

Status: built 2026-12-12. Supersedes the first version of this plan (a
per-level condition inside a combine), which was built and removed the same
day.

## Problem

`SegmentedEMG_TimeNormalized` has one row per gait cycle and one field per
sided muscle (`LHAM`, `RHAM`, ...). `SegmentedEMG.side` says which leg the
cycle is. Wanted: one figure per muscle with an L line (LHAM on L cycles) and
an R line (RHAM on R cycles).

## What was built

1. **`PlotSpec.key_matches`** (`reduction.MatchKeys`): pairs of keys that
   must agree. With "Keys from column names" defining `Muscle` and
   `MuscleSide`, the pair `("MuscleSide", "side")` drops the contralateral
   rows. GUI: the "only where =" row of the keys editor. Details:
   `docs/claude/plot-layers-and-levels.md` > "Keys that must agree".
2. **Combine editor**: one row per combined level, its levels inline, "+
   level" opens a grid (shift-click a range), and one choice for the other
   levels (leave as they are / drop / put in a named level). No radios, no
   "buckets". Stored model unchanged (`combine.ts` row model).
3. **Group by on gait cycles**: characterised with tests
   (`test_group_by_gait_cycles.py`); see the open question below.

## Removed

`LevelGroup.when` ("LHAM only where side = L"): ten conditions by hand for
what one pair says, and a second mechanism for the same thing.

## Open (user decisions)

* Remove the Combine section from the rail? Column keys replace it for
  struct fields, not for the levels of a schema key (stim1..3 -> STIM).
* Should every ticked Group by key share the axes by default (today only
  the innermost does; keys above it are panels)?
* Colour by a stored variable errors when the figure level is at or below
  the key the variable is recorded at ("color='Side' is not a grouping
  layer"), seen in the browser with one figure per cycle.
