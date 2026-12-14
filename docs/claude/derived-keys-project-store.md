# Derived keys: the project store, the merge rule and the GUI API

Written 2026-12-13. What a derived key does to a plot's table (depth, the
averaged source, notes) is in
[plot-layers-and-levels.md](plot-layers-and-levels.md), section "Derived
keys". This note covers where a project's keys are stored, how they meet a
plot's own, and how the GUI reads and writes them.
Plan: `.claude/plan-derived-keys-and-group-by-structure.md` (stages A1, A2).

## What one is

A key the data does not store, stated once. Its levels are read off another
key's levels, or off the column names of a table-valued variable:

```
Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
MuscleSide  from column names: {LHAM: L,   RHAM: R,   LRF: L,  RRF: R}
Cohort      from subject:      {s01: young, s02: young, s03: old}
```

One shape everywhere: `{name, source, levels}`; `source` is a key name, or
`None`/`null` for column names. Plots and statistics only. No record, no
`for_each` and no pipeline step knows a derived key.

## Owners (one each)

| Concept | Owner |
|---|---|
| Storing a project's keys, and every rule about a valid definition | `scidb.store.derived_keys` |
| The table definition | `scidb.store.tables.DERIVED_KEY` |
| The definition as a plot/stat spec holds it, and the merge | `scistackplot.model.derived` (`DerivedKey`, `merged`) |
| Which keys apply to a spec | `BaseSource.derived_keys_for(spec)` (`scistackplot/sources/base.py`) |
| What a definition does to a table | `scistackplot.reduce.derived_keys.apply_derived_keys` |
| What a plot stores after an edit in the GUI | `derivedKeys.ts ownAfter` |

## The store: `_derived_key`

Append-only, like the rest of the database's own state
([duckdb-owned-state.md](duckdb-owned-state.md)): `_derived_key__log` holds
the history, the view `_derived_key` the current rows. One logical row per
`(key_name, level)`:

| Column | Meaning |
|---|---|
| `key_name` | the derived key |
| `source` | the key whose levels are mapped; NULL = column names |
| `level` | a level of the source, or a column name |
| `derived` | the derived level it maps to |
| `position` | order the mapping was written in |

API, exported from `scidb` (`db=None` means the configured database):

- `derived_keys(db)` -> `[{name, source, levels}]`, by name.
- `derived_key(name, db)` -> one, or `None`.
- `set_derived_key(name, levels, *, source=None, db=None)` replaces the whole
  definition (levels no longer named are removed).
- `delete_derived_key(name, db)` -> how many levels it had.
- `DerivedKeyRefused` (a `ValueError`) when a rule is broken.

Rules (only in that module):

- the name is not empty, is not a schema key, and is not its own source;
- at least one level; no level and no derived level is empty (leave a level
  out to give it no derived level);
- the source is NOT checked against the schema, because a plot may group by a
  recorded variable the store cannot see.

A column-name key belongs to no one variable: it applies to every variable
that has one of the columns it names (`SegmentedEMG` and
`SegmentedEMG_TimeNormalized` share one definition).

## The merge: project keys meet a plot's own

`BaseSource.derived_keys_for(spec)` =
`merged(self.project_derived_keys(), spec.derived_keys)`. It is the only place
the two meet; both `BaseSource.layer_table` (plots) and
`scistackstats.tables.load_tables` (statistics) call it.

- `BaseSource.project_derived_keys()` returns `{}`; `ScidbSource` overrides it
  to read the store. It is read on every `layer_table`, and the merged keys
  are part of the table cache key, so an edit in the dialog shows on the next
  resolve.
- A spec's own entry with the same name wins (an override).
- A spec's own entry with no levels switches the project's key off for that
  spec (logged at INFO: `[derived_keys] … switched off`).
- A name only the spec has is a plot-only key.

`PlotSpec.derived_keys` holds ONLY what differs from the project. The GUI
computes that with `ownAfter(project, next, reset?)` in `derivedKeys.ts`: an
entry equal to the project's is not stored. Renaming a project key inside a
plot therefore stores two things: a plot-only key under the new name and a
switch-off for the project's name.

## The GUI

Handlers in `scistack_gui/api/schema.py`; each must also be listed in the
browser route table in `frontend/src/api.ts` (hand-kept; a missing entry
means the request is never sent).

| Handler | Route | Does |
|---|---|---|
| `get_derived_keys` | GET `/api/schema/derived-keys` | `derived_keys_service.describe(db)` |
| `set_derived_key` | POST `/api/schema/derived-keys` | `scidb.set_derived_key` |
| `delete_derived_key` | POST `/api/schema/derived-keys/delete` | `scidb.delete_derived_key` |

`describe(db)` returns `{keys, schema_keys, levels, column_sets}`: the stored
keys, the schema keys with each one's values, and the table-valued variables
grouped by the columns they share (one entry per distinct set of column
names, since a column-name key belongs to the names).

Frontend:

- `DerivedKeysDialog.tsx`: the project's keys; DAG canvas ⋯ menu, "Derived
  keys…" (`data-testid="derived-keys-button"`).
- `DerivedKeysEditor.tsx`: a plot's view, in a layer's settings. Each key is
  tagged project / override / off / plot. It only defines keys; comparing two
  keys to filter rows is the Filters section's (`KeyComparisons.tsx`,
  plot-layers-and-levels.md "Key comparisons").
- `DerivedKeysGrid.tsx`: the grid both share.
- `useProjectDerivedKeys.ts`: loads the project's keys and reloads on the
  window event `scistack:derived-keys-changed`, which the dialog fires after
  a save. `useStudioCore` re-resolves an open plot when its `version` changes.

## Not built

- Statistics use the project's keys and a design's own (`derived_keys` in the
  spec), but Stat Studio has no editor for the design's own.
- Exported plot code does not print the mapping.
- The pipeline (`for_each`) does not know derived keys (plan stage A3).
- Saved plots that stored `column_keys` or `level_groups` are not converted:
  the fields are dropped on load with one WARN.

## Logs and tests

- Logs: `[derived_keys] …` in scidb (set / delete / refused), scistackplot
  (applied, switched off, levels left out) and the GUI service.
- Store: `scidb/tests/test_derived_keys.py`.
- Applying: `scistackplot/tests/test_derived_keys_owner.py`,
  `test_derived_keys_figures.py`; `scistackplotdb/tests/test_derived_keys_db.py`.
- Statistics: `scistackstats/tests/test_derived_keys_stats.py`.
- API: `scistack-gui/tests/test_derived_keys_api.py`.
- Browser: `scistack-gui/tests/e2e/test_plot_keys_agree_journey.py`.

## Comparison keys (2026-12-13)

A second kind of derived key: two levels, read off whether TWO keys agree on
each row. The labelled form of `where=` (`PlotSpec.key_matches`): the filter
keeps the rows where they agree, the key names both halves so a layer can be
coloured or split by them.

```python
DerivedKey("MuscleSide", {"equal": "Ipsi", "differ": "Contra"}, compare_with="side")
```

- **Shape.** `source` is the left key, `compare_with` the right, `levels` maps
  the two outcomes `"equal"` / `"differ"` (`model.derived.COMPARISON_LEVELS`)
  to what they are called. `compare_with` is written only when set, so a
  mapping key's stored form is unchanged. `DerivedKey.problem(name)` states
  what makes a definition unusable.
- **Owner.** `reduce.derived_keys.apply_derived_keys` (the same owner as
  mapping keys; comparison keys are a second pass, after every mapping key
  exists). Equality is `reduction.MatchKeys.same`, the one `where=` uses, so
  the two cannot disagree about what "equal" means.
- **Rows.** A row missing either key gets no level and is dropped, with a
  note. An outcome with no name drops its rows (one name: "keep and name the
  rows where they agree"). Level order is always `[equal label, differ label]`,
  so the equal label takes the first colour.
- **Where it nests.** Innermost, like a column-name key
  (`FactorInfo.compared_with` tells the rail). Its depth is just above the
  deeper of its two sides.
- **A side that is another variable's column** must be joined
  (`PlotSpec.factor_variables`). The GUI joins it in the same edit; a spec
  written by hand that forgets gets a layer note
  (`X compares A with B, and V has no B: X is not used.`).
- **Beside a `where=` on the same keys** the key has one level; that is said
  as a figure warning (`resolve.comparison_key_warnings`).
- **Storage: the plot only.** The project store (`_derived_key`) holds no
  comparison key, and the project dialog does not offer one. How derived keys
  and the rest of a plot's settings are saved (together or in parts) is to be
  designed later; nothing here should be read as that design.
- **GUI.** `ComparisonKeysEditor.tsx`, mounted in the Derived keys editor
  ("+ Key from a comparison…"). The two key pickers are `useKeyPairs.tsx`,
  shared with the Filters section's `where=` row. Pure edits:
  `derivedKeys.ts` (`withComparisonKey`, `withoutComparisonKey`,
  `withComparisonKeyRenamed`, `setOutcomeLabel`, `setComparisonSides`). A
  column joined only for a key is un-joined when nothing reads it any more
  (`keyMatches.groupingInUse` is the one "is it read" rule; a layer's Group by
  naming the column counts, which a figure level above it causes).
- **Log.** `[derived_keys] <variable>: <key> = (<left> compared with <right>):
  n <equal>, m <differ>, k left out (a key missing)` at INFO; the browser
  console logs `[Plot Studio] comparison_key ...` for every edit.
- **Tests.** `scistackplot/tests/test_comparison_keys.py` (owner),
  `scistackplotdb/tests/test_key_match_other_variable_column.py` (real
  database, another variable's column), `derivedKeys.test.ts` (edits),
  `scistack-gui/tests/e2e/test_plot_ipsi_contra_panels_journey.py` (browser).
- **Not built.** Exported plot code does not print derived-key definitions
  (mapping or comparison); more than two outcomes; comparing more than two
  keys.
