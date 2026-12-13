# Plan: derived keys replace Combine; Group by is structure, Colour by is paint

Status: approved 2026-12-12 (decisions below). B1 + B2 and A1 + A2 DONE 2026-12-12 (see the two "Built" sections at the end). Beta: no migration of saved
plots, presets or stored combines (user, 2026-12-12).

Follows `.claude/plan-layer-group-by-and-colour-by.md` (whose "Derived keys
from column names" section already said Combine becomes a derived key) and
`.claude/plan-combine-level-conditions.md` (`key_matches`, built).

## Decisions (user, 2026-12-12)

- **Group by alone splits.** It must split BETWEEN panels and WITHIN a
  panel, by any number of nested keys for each, in any order. Figures are
  the top "One figure per" dropdown's job, not Group by's.
- **A2**: derived keys are project-wide, for plots and stats only. A plot or
  a stats design may OVERRIDE the project's definition.
- The editor's access point is a button in the "..." menu at the top of the
  DAG canvas.
- A column-name definition applies to every variable with the same column
  names.
- Renaming `ColName`: a display label is enough.
- No migration (beta).

So each Group by key carries a PLACEMENT, within the panel (on the axes) or
between panels, and the Grouping order nests the keys of each placement.
Stored as today: `roles[key]` = `group` / `facet` and the key order; what
changes is the default (within the panel) and that nothing else splits.

## Part A. One mechanism: derived keys

### Today (two owners of one idea)

| | Combine (`level_groups`) | Keys from column names (`column_keys`) |
|---|---|---|
| Source | any factor | a table variable's column names only |
| Keys per source | one active | several (`Muscle`, `MuscleSide`) |
| Source afterwards | replaced, forced averaged | stays a key; averaged unless grouped |
| Stored | per plot | per plot, per variable |
| Code | `groups.py`, `reduction.CombineLevels`, `roles` (slot switch, depth -0.5), `capability` alternatives, `combine.ts`, `useCombines`, `CombineEditor` | `reduce/column_keys.py`, `columnKeys.ts`, `ColumnKeysEditor` |

About 30 source files and 7 test files name a combine.

### Proposed

A **derived key** is `{name, source, {source level: derived level}}`, where
`source` is a schema key, a joined variable, or a variable's column names.
One owner applies it (`reduce/derived_keys.py`, grown from
`column_keys.apply_column_keys`): one factor column per derived key, an
empty level leaves the row out.

- Depth: a key derived from column names nests innermost (as now); a key
  derived from a schema key nests just above its source (a cohort holds
  subjects), which is the one rule Combine had that is worth keeping.
- The source is never "replaced". Leave it out of Group by and it is
  averaged within each derived level (nested mean, as Combine drew it).
- Combine's catch-all ("put the rest in X") is typing X in those cells.
- `key_matches` is unchanged and works for any derived key.

Deleted: `LevelGroup`, `PlotSpec.level_groups`, `CombineLevels`,
`reduce/groups.py`, the combine branches of `roles` / `capability` /
`codegen` / `presets` / `design`, `combine.ts`, the combine half of
`useCombines`, `CombineEditor`, `BucketAdder`, `SlotName`'s dropdown, and
the Combine editor rewritten on 2026-12-12. A stored `level_groups` is
ignored with one note (no conversion).

### Where the definitions live: three options

| | A1. Per plot (today) | A2. Project-wide, plots and stats read it | A3. Project-wide, the pipeline reads it too |
|---|---|---|---|
| Stored | `PlotSpec` | a DuckDB table owned by scidb, like `key_orders.py` (`_derived_key` + `__log`) | same |
| Defined | once per plot | once per project | once per project |
| Plot Studio, Stat Studio | yes (stats reads the plot's design) | yes: the source attaches the columns | yes |
| Data view / canvas display (group, filter, colour nodes' locations) | no | possible later, read-only | yes |
| `for_each` iterates or filters by a derived key (run once per `Muscle`, per cohort) | no | no | yes |
| Rough size | small (generalise + delete Combine) | medium | large |

**A2 work** (on top of A1): `scidb/store/derived_keys.py` (get / set /
delete, change log, tests), mirroring `key_orders.py` (~300 lines); three
GUI API handlers and wire models; `scistackplotdb` source attaches the
mapping when it builds a table and puts it in the table cache key;
`scistackplot` keeps the pure `apply_derived_keys(table, mapping)` so the
library still works with no database, but `PlotSpec.column_keys` goes (one
owner); exported code prints the mapping it used; the editor moves from the
Layer pane to a project-level panel opened from Plot Studio, Stat Studio and
the Data view.

**A3 work** (on top of A2) is a different kind of change: `scifor`'s combo
generation and `scidb.for_each` would have to accept a key that is not in
the schema, decide what one iteration receives (every source level of a
derived level, stacked? averaged?), how the output is saved (at which
location?), and how lineage and staleness treat a changed mapping. Each of
those is a design question, and `foreach.py` is a hot spot.

**Recommendation:** A2 now, and A3 only when a concrete pipeline use is
named (grugbrain: build the 80/20). A2 already gives "define `Muscle` once,
use it in every plot and every test". For the pipeline, the same result
exists today as a pipeline step that writes the label as a variable.

Open question for A2: a key derived from column names belongs to one
variable (`SegmentedEMG_TimeNormalized`). Should variables with the same
column names share the definition automatically (`SegmentedEMG` and
`SegmentedEMG_TimeNormalized` both have LHAM ... RGLUT)? Proposed: yes, a
definition is keyed by the SET of names it maps, not by the variable, so it
applies to every variable whose columns it covers.

### Renaming `ColName`

With A2 the per-variable name for "the column names" is one more stored
field: `{variable or name set: label}`, shown wherever `ColName` is today.
Display label first (titles, captions, the rail); the factor's internal
name stays `ColName` so nothing downstream changes. Renaming the factor
itself everywhere (roles, exported code) is not proposed.

## Part B. Group by is structure, Colour by is paint

### Today

    marks split by = Group by  ∪  Colour by        (decision 5, 2026-12-12)
    arrangement    = innermost ticked key on the axes, ticked keys above it panels

Problems found on 2026-12-12 (`test_group_by_gait_cycles.py`):

1. Trial + side ticked and trial ticked with side as colour are the SAME
   marks but one is a panel per trial and the other is one panel.
2. Colouring by a key at or above the figure's level is refused with
   "color='side' is not a grouping layer": 10 of the 16 (figure level,
   colour key) pairs on a four-key table fail, and the rail offers them all.
3. Three places special-case "the colour key still splits"
   (`partition.without_colour`, `levels.tick_keys`, `roles.figure_level_roles`).

### Proposed rule, stated once

    marks split by = Group by, and nothing else
    arrangement    = every Group by key on the same axes (lines) or as nested
                     ticks (bars, boxes); a key is a panel only when the user
                     says so ("Arranged as: panels")
    colour         = paint: a mark takes the colour of its level of the
                     Colour by key when all its records share one level, and
                     the neutral colour when they do not

- Colouring by a figure key or a panel key now simply works (every mark in
  it shares the level): problem 2 disappears, with no validation to pass.
- Colouring by a key the marks average over paints nothing, with a note in
  the layer ("each line mixes L and R: tick side in Group by to colour by
  it"). The rail makes this one click: choosing a Colour by key that is not
  ticked offers to tick it. That is a GUI convenience writing two fields,
  not an engine rule.
- A new line layer still defaults to every record, now all on one axes per
  figure instead of a panel per upper key.
- `without_colour` and its two siblings are deleted.
- "One or more" colour keys: `colour_by` becomes a list and the palette
  runs over the level combinations (`L x trial 1`, ...). Proposed as a
  last, separate stage: one key covers the EMG plot.

For the EMG plot this reads: Group by `side` (and `trial`, for a line per
trial), Colour by `side`, one figure per `Muscle`, `MuscleSide` only where =
`side`.

This reverses decision 5 of `plan-layer-group-by-and-colour-by.md` and the
"keys above L are panels" row of the levels-first table. Saved plots will
draw differently; accepted (beta).

## Stages

1. **B1**: Group by alone splits; colour is paint with the mixed-level
   note; fixes the colour-by error. Tests: every (figure level, group by,
   colour by) combination on the gait-cycle table, by hand.
2. **B2**: every ticked key on the same axes by default; "Arranged as"
   keeps panels as the explicit choice. Rail: Colour by offers to tick.
3. **A1**: `apply_derived_keys` for any source; delete Combine end to end.
4. **A2**: the project-level store, API, source wiring, editor moved out of
   the Layer pane, `ColName` label.
5. (optional) multi-key Colour by.
6. (not planned) A3, pipeline iteration over derived keys.

Each stage: logging at the owner, hand-worked tests in `scistackplot`, a
real-DuckDB test in `scistackplotdb`, a browser journey probing the DOM,
docs in `docs/claude/plot-layers-and-levels.md`.

Hot spots touched (grugbrain note): `roles.py` and `levels.py` get SMALLER
in B1/B2 and A1; `PlotStudio.tsx` loses the combine wiring; nothing is added
to `foreach.py`, `DatabaseManager` or `run_service.py` unless A3 is chosen.

## Questions

1. A2 (project-wide, plots and stats) or A3 (pipeline too)? Which pipeline
   use do you have in mind for the canvas?
2. Share a column-name definition across variables with the same column
   names?
3. Is a display label enough for renaming `ColName`?
4. Multi-key Colour by now, or later?

## Built (B1 + B2, 2026-12-12)

As planned, with these differences:

- **Colour paints by panel and figure keys too**, not only keys on the
  axes: every mark of a panel or a figure shares one level. A figure key's
  palette runs over all its levels so a level keeps its colour across
  figures.
- **A key arranged as a panel but not ticked is averaged**: placement never
  splits. (An explicit role used to win unconditionally.)
- **Panel keys nest in the key order** (they nested in the order the roles
  were stored).
- **"Arranged as" has two choices**, same axes / separate panels;
  "Automatic" and "by colour" are gone.
- **Reordering keys keeps placements** (`setKeyOrder` cleared every role).
- Not built: multi-key Colour by (stage 5).

Details and the owners: `docs/claude/plot-layers-and-levels.md` > "Group by
is structure, Colour by is paint".

## A2 additions decided after the first draft (user, 2026-12-12)

- Access point: a button in the "..." menu at the top of the DAG canvas.
- A plot or a stats design may override the project's definition: the spec
  keeps an optional per-plot mapping that wins over the project's for the
  keys it names (so `PlotSpec.column_keys` survives as the OVERRIDE, and the
  project store is the default: one owner applies both,
  `apply_derived_keys(table, project, override)`).

## Built (A1 + A2, 2026-12-12)

- **One definition, one owner.** `scistackplot.model.derived.DerivedKey`
  (`source` None = column names) and `reduce.derived_keys.apply_derived_keys`.
  `PlotSpec.derived_keys` replaces `column_keys` and `level_groups`.
- **Project store.** `scidb.store.derived_keys` (`_derived_key`, append-only),
  exported from `scidb`. Plots and statistics only.
- **One merge.** `BaseSource.derived_keys_for(spec)`: the project's, the
  plot's own winning by name, an empty one switching the project's off.
  Used by `layer_table` (part of the table cache key) and by
  `scistackstats.tables.load_tables`.
- **Combine removed end to end**: `LevelGroup`, `CombineLevels`,
  `reduce/groups.py`, `reduce/column_keys.py`, the wire model, the rail
  section, the slot dropdown, `combine.ts`, `columnKeys.ts`. No migration:
  a stored `level_groups` / `column_keys` is not read, with one WARN.
- **GUI.** ⋯ menu → "Derived keys…" (`DerivedKeysDialog`); a layer's
  "Derived keys" (`DerivedKeysEditor`) for the plot's own, with origin tags;
  both use `DerivedKeysGrid`. Handlers `get_derived_keys`,
  `set_derived_key`, `delete_derived_key`.
- **`ColName` label**: not a separate feature. A column-name key starts as
  the identity mapping, so naming it is the rename.
- Docs: `docs/claude/plot-layers-and-levels.md` ("Derived keys").

Not built: a derived-keys editor inside Stat Studio (a statistics design
uses the project's keys and any it inherited from the plot it was seeded
from); the mapping is not printed in exported plot code (the exported
table already has the derived columns); pipeline use (A3).
