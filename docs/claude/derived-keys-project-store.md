# Derived keys: the project store, the merge rule and the GUI API

Written 2026-12-13. What a derived key does to a plot's table (depth, the
averaged source, notes) is in
[plot-layers-and-levels.md](plot-layers-and-levels.md), section "Derived
keys". This note covers where a project's keys are stored, how they meet a
plot's own, and how the GUI reads and writes them.
Plan: `.claude/plan-derived-keys-and-group-by-structure.md` (stages A1, A2).

> **Read this first (2026-12-14).** The project is now the ONLY owner of a
> derived key, and one window edits all of them. The sections below this
> box that describe a plot's own keys, the merge rule, comparison keys
> defined in Plot Studio and the "project library" are HISTORY: that code is
> gone. What is true today:
>
> - **Four kinds**, one owner (`scidb.store.derived_keys`, `kind_of`):
>   `columns` (read off a table's column names), `typed` (a key's levels
>   mapped by hand), `where` (a formula, two named outcomes), `variable` (a
>   recorded categorical variable used as a key). `columns`/`typed` live in
>   `_derived_key`; `where`/`variable` in `_derived_key_definition`
>   (key_name, kind, definition JSON).
> - **where=**: `set_where_key(name, formula, true=, false=)`. The formula
>   is ONE comparison, `==` or `!=`, between a key and a key or a quoted
>   text (`parse_where`). It may use schema keys and keys of the other
>   three kinds (`formula_keys`), never another where=. Deleting or renaming
>   a key a formula uses is refused (`used_by`).
> - **A plot stores names**: `PlotSpec.uses`. A key not named is in the key
>   board's "Not used" row and does nothing. `BaseSource.spec_in_use`
>   lowers the names into the engine's fields (`derived_keys`,
>   `factor_variables`) from `ScidbSource.project_keys()`; the GUI calls it
>   inside `_load`, statistics in `load_tables`. A name the project lacks is
>   logged (`[derived_keys] … uses […], which the project does not have`).
> - **Which outcome of a where key a plot keeps** is an ordinary filter on
>   the key (`spec.filters`, or `Layer.where` for one layer), set on the key
>   board ("Only where") and edited by `projectKeys.ts`.
> - **The window**: `DerivedKeysDialog.tsx`, four tabs, list left / detail
>   right, every edit saved at once through `set_derived_key` (body
>   `DerivedKeyUpdate` with `kind`, optional `rename_from`). Opened from the
>   header's ⋯ menu and from the key board ("Derived keys…"). It fires
>   `scistack:derived-keys-changed`; an open Plot Studio re-reads the keys,
>   drops filters on a renamed outcome (`followingProjectKeys`) and resolves
>   its figure again.
> - **Variables are picked on the pipeline graph**: `GroupingDagPopup`
>   (asked with an empty measure = project-wide) for a variable key,
>   `VariablePickPopup` for "the column names of which variable".
>   A picker has one tab per hypothesis tab (2026-12-15:
>   `DagPicker.usePipelineCanvas` reads `list_hypotheses`; `PickerDialog`
>   requires `roots` / `onRoot`). Before, it drew the first tab's canvas
>   only, so a variable drawn on another tab (ROM_df) could not be picked.
>   Guard: `pickerCanvas.test.ts`.
> - **A variable key has a name of its own (2026-12-15).** It is named
>   after its column unless given one: `set_variable_key(variable, column,
>   variant=, name=)`, and the window's Name box renames it
>   (`SegmentedXSENS.side` as `cycle_side`). The name is the column in a
>   plot's table: `FactorVariable.name`, read only through
>   `FactorVariable.factor_name`; the source's join
>   (`ScidbSource._keyed_values`, `_attach_groupings`) and the generated
>   code (`codegen._key_name_lines`) rename the column from
>   `source_name`. `ScidbSource.project_keys` passes the key's name.
> - **A variable key can stop being readable (2026-12-24).** Keys stored
>   before 2026-12-17 may pin a code version by number (`v2`), which names
>   nothing now and is never guessed at. `derived_keys.problem_of` is THE
>   test: a run filtering by the key is refused before it loads anything
>   (`current_definitions`), naming the key and the repair, and the window
>   shows it (`problem`) with **Use the current variant**. That button is the
>   only repair in the GUI: re-picking a variable with one variant gives an
>   empty selection, which the picker's `onApply` reads as "not picked again".
> - **A rename carries the formulas (2026-12-15).** `rename_derived_key`
>   stores every where key that names the key again with the new name, in
>   one transaction; only DELETING a key a formula uses is refused. A plot
>   holds the old name in `uses`: its board shows it with ✕.
> - **A formula names keys, not variables.** To compare with a recorded
>   variable, make it a key first: the where= tab's "+ A variable's
>   values…" opens the same graph picker as the Categorical variables tab.
> - **Every open panel is told (2026-12-15).** The window may be in the
>   pipeline's webview and Plot Studio in a tab of its own, where the
>   window event never arrives (a new where key was missing from "Not
>   used"). `set_derived_key` / `delete_derived_key` push
>   `derived_keys_changed` (`api/schema.py`); `useProjectDerivedKeys`
>   reads again on it. A read that finds the same keys changes nothing
>   (`projectKeys.keysRead`).
> - **Which levels a plot keeps (2026-12-15).** For a column-name, typed or
>   variable key in use, the board lists its levels under the figure's rows
>   ("Only <key>"): click one to leave it out. The same stored filter as a
>   where key's outcome (`spec.filters`; `projectKeys.withKeptLevels`,
>   action `keepKeyLevels`); every level kept stores no filter. Levels come
>   from `capabilities.factors[].levels` (before filters).
> - **Tests**: `scidb/tests/test_derived_keys.py`,
>   `scistackplot/tests/test_comparison_keys.py`, `test_derived_keys_figures.py`,
>   `test_board.py` (unuse), `scistack-gui/tests/test_derived_keys_api.py`,
>   frontend `projectKeys.test.ts`. Plan: `.claude/plan-derived-keys-window.md`.

## What one is

A key the data does not store, stated once. Its levels are read off another
key's levels, or off the column names of a table-valued variable:

```
Muscle      from column names: {LHAM: HAM, RHAM: HAM, LRF: RF, RRF: RF}
MuscleSide  from column names: {LHAM: L,   RHAM: R,   LRF: L,  RRF: R}
Cohort      from subject:      {s01: young, s02: young, s03: old}
```

One shape everywhere: `{name, source, levels}`; `source` is a key name, or
`None`/`null` for column names. Plots and statistics use them, and a step's
input can be filtered by one ([derived-key-input-filters.md](derived-key-input-filters.md)).
No record is stored with a derived key as metadata, and no step iterates one.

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
- A step cannot iterate or aggregate by a derived key; it can only filter one
  input by it (`scidb.Keep`).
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
- **Storage.** A plot draws only with its OWN copy (`PlotSpec.derived_keys`).
  The project keeps a library of them since 2026-12-13 (below, "The
  project's library").
- **GUI.** `ComparisonKeysEditor.tsx`, in Figure > Filters under `where=`
  ("Named comparisons", "+ Named comparison…"). Its ONE home since
  2026-12-13: inside a layer's collapsed Derived keys it was not found, and
  the rail's tabs all stay mounted, so two homes would be two copies of every
  control. The layer's Derived keys keeps a line saying where it is. NOT in
  the header's ⋯ > Derived keys dialog, which only lists the project's and
  says where one is made (its pickers need a plot's keys). The two key
  pickers are `useKeyPairs.tsx`,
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

## A named `where=` (2026-12-13)

Plan: `.claude/plan-named-where-filters.md` (stage 1 built). Asked for: "the
where= filter doesn't get named anywhere. I would like to name it and
reference it by name", and to plot only one outcome's rows (only Ipsi: an R
muscle's panel shows R cycles only).

A named `where=` is NOT a new thing. It is a comparison key plus an ordinary
filter on its level:

```python
derived_keys = {"IpsiContra": DerivedKey("MuscleSide", {"equal": "Ipsi", "differ": "Contra"}, compare_with="side")}
filters = [Filter("IpsiContra", include=["Ipsi"])]
```

One owner of the pair (the key), one owner of which rows are kept
(`PlotSpec.filters`, `reduction.ValueFilter`). `key_matches` stays as the
unnamed form. The named form keeps exactly the rows the unnamed one did
(`test_a_named_where_keeps_exactly_the_rows_the_unnamed_one_did`).

- **Naming a row.** Figure > Filters, `where=` row, "Name…"
  (`derivedKeys.withComparisonNamed`): makes the key, writes the filter (`=`
  keeps the equal outcome, `≠` the other), removes the `key_matches` entry.
  A column joined for the condition stays joined (the key reads it).
- **Default outcome names are `True` / `False`** (`DEFAULT_OUTCOME_LABELS`;
  the user's choice: it says whether the condition holds). "Same" /
  "Different" before.
- **Which rows are plotted.** Each named comparison has a "Plot" select: all
  rows / only <equal name> / only <differ name> (`keptOutcome`,
  `withKeptOutcome`). It is the same stored filter the level picker above
  writes.
- **The filter follows the key.** Renaming the key, renaming an outcome or
  removing the key carries the filter (`specFollowingKey`,
  `filtersFollowingOutcomes`). Before, `specFollowingKey` did not look at
  `filters` at all, so a renamed derived key left a filter on a column that
  no longer existed, filtering nothing, in silence.
- **Caption.** `reduction.only_where(spec, display)` is THE list after "Only
  where": the unnamed pairs, then every filter on a comparison key
  (`IpsiContra = Ipsi`). Log `[where] only where: [...]` (DEBUG).
- **Tests.** `test_comparison_keys.py`, `derivedKeys.test.ts` ("a named
  where="), journey `test_each_muscle_on_its_own_legs_cycles_is_one_filter_row`.
- Pipeline `where=` is out (user, 2026-12-13).

### One layer's rows: `Layer.where` (stage 2)

`Layer.where: list[Filter]` filters THAT layer's rows only (Layer settings,
"Rows": `<key>: all / only <equal> / only <differ>`, one select per
comparison key; `LayerRowsRow.tsx`, `derivedKeys.withLayerKeptOutcome`).

- One reader: `compiled._stacked_filters` turns each into a `LayerFilter`
  with `layers=(name,)`, the same step a figure filter is
  (`reduction.ValueFilter`, which already kept other layers' rows for a
  filter on a plotted variable). The exported code prints it the same way.
- Caption: `Only where: <layer>: IpsiContra = Ipsi`.
- Log: `[compile] layer <name>: its own filter on 'IpsiContra' -> ...`.
- It follows a renamed key, a renamed outcome and a removed key like the
  figure's filter (`layersFollowingKey`, `filtersFollowingOutcomes`).
- Tests: `test_a_layers_own_filter_leaves_the_other_layers_rows_alone`,
  `test_a_lone_layers_own_filter_is_the_figures_filter`.

### The project's library (stage 3)

The stored shape was left to be "settled together"; the user then asked for
the rest to be built, so this is what was chosen (say if it should change):

- **Table** `_derived_key_comparison` (append-only, one row per key):
  `key_name, compare_with, join_variable, join_column`. The outcome names
  are ordinary rows of `_derived_key` (`source` = the first key, levels
  `equal` / `differ`). A table of its own, not new columns on
  `_derived_key`, so a project file made earlier keeps opening.
- **API** (same three functions): `set_derived_key(name, levels, source=,
  compare_with=, join={"variable", "column"})`; `derived_keys()` entries of
  a comparison carry `compare_with` and `join`, a mapping key's entry is
  unchanged; `delete_derived_key` removes both halves. Structure rules are
  scidb's; what the two outcomes may be called is `DerivedKey.problem`,
  checked by the GUI handler before storing (400).
- **A library, not in effect everywhere.** `model.derived.merged` leaves the
  project's comparison keys out: a comparison drops the rows that lack a side
  and may need a join, so no plot or design gets one unasked. A plot uses one
  by holding a copy (`PlotSpec.derived_keys[name]`, plus the join in
  `factor_variables`).
- **GUI.** `derived_keys_service.describe` returns them under `comparisons`,
  never under `keys`. In Figure > Filters: a row's "Save to project" /
  "Update in project" (or "In the project" when equal, `sameComparison`),
  and "From the project" lists the ones this plot does not hold with "Use in
  this plot" (`comparisonsToUse`; joins the stored column through the same
  `resolveRight` a pick uses). The header's dialog lists them with ✕;
  removing one from the project leaves every plot's copy alone.
- Tests: `scidb/tests/test_derived_keys.py`, `test_derived_keys_api.py`,
  `test_the_projects_comparison_keys_are_a_library_not_in_effect_everywhere`,
  the journey above and `test_the_projects_dialog_lists_a_named_comparison_and_removes_it`.

### Statistics (stage 4)

A design is a `PlotSpec`, and Stat Studio's rail is Plot Studio's in
design-only mode, so the same Filters section (and "Named comparisons") is
its own: a comparison key is a factor of a statistic, and a filter on its
level filters the rows. Nothing new was built for it but tests:
`scistackstats/tests/test_derived_keys_stats.py` (a factor, a filter, and
that a project's comparison is used only by a design that holds it). Stat
Studio opens only inside VS Code, so no browser journey covers its rail.
