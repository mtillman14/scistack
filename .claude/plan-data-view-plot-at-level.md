# Plan: open Plot Studio from the Data popup, at the selected level

**Asked 2026-12-09.** Select one variable at one location in the Data popup
(▦ Data) and open Plot Studio with:

- **plot level = the level the variable is selected at** (the row's location
  projected onto the variable's own keys; its last key, or "whole dataset"
  for an empty location);
- **no filter**: the fan-out is the ordinary "one figure per <level>", and the
  studio **opens on the selected location's figure** (◀ ▶ still step through
  every other one) — user's answer 3;
- keys inside the figure take the roles the plot level already derives
  (`roles.figure_level_roles`); the user changes them in the studio as usual
  (answer 1);
- a dict variable: **one panel per key/value pair** at every level;
- a scalar at its own level: one point. Allowed, not hidden (answer 2);
- reached from a **"Plot…" button in the cell pane** and a **right-click on a
  cell** (answer 4).

## Reused (not rebuilt)

| Need | Existing owner |
|---|---|
| Set a level on a spec (clears roles/groups) | `layers.ts setFigureLevel` |
| Roles under a level | `scistackplot.model.roles.figure_level_roles` |
| One way to open a plot tab | `open_plot_panel` → `scistack.openPlotPanel` (VS Code); `PipelineDAG` `setPlotTarget` (browser) |
| Clamp/adopt the figure cursor | `resolve_one` clamp + `figureCursor.adoptedFigureIndex` |
| Integral spellings ("1" vs 1.0) | `scistackplot.model.spec.value_spellings` |
| Seed the opening spec once, before the first resolve | the `initialLocation` path in `useStudioCore` (same spot) |

`initialLocation` / `applyPickedLocation` is **not** reused: it FILTERS to the
location, and the user chose iterate over filter.

## Stages

### 1. scistackplot: struct fields are panels under a plot level (bug fix)

`default_assignment` puts a dict's field factor (`ColName`, `is_field`) on
FACET, but setting a level clears roles (`setFigureLevel`), and
`complete_assignment` then defaults the field to ITERATE: **one figure per
dict key**. That already happens today from the Figure group. Fix in
`figure_level_roles`: under any level, every field factor is FACET (one panel
per key, numeric and categorical). An explicit role still wins (`setdefault`).
Logged in the existing `[figure_level]` debug line.

Tests (`test_figure_level.py`): dict of vectors at subject level → ColName
FACET, trial GROUP, subject ITERATE; at trial level → ColName FACET, one
figure per trial; dict of scalars categorical → ColName FACET; explicit
ColName role wins.

### 2. scistackplot: open a fan-out at a location

`figure_position(keys, at) -> int | None` in `reduce/resolve.py`: the first
figure whose key agrees with every step of `at` that it names (compared by
`value_spellings`); None when no figure key shares a step or none matches.
`resolve_one(..., at=None)`: when `at` is given and matches, that position
wins over `index`; otherwise `index` (clamped) as today, with a WARN naming
`at` and the first few figure keys. INFO log on a match.

Tests: position by exact and integral spelling, partial `at` (deeper steps
than the fan-out), no match → None, `{}` key (whole dataset) → None,
`resolve_one(at=…)` builds that figure.

### 3. GUI backend: `plot_resolve` takes `figure_at`

`ResolveRequest.figure_at: dict[str, str] | None` → `resolve_figures(...,
figure_at=)` → `resolve_one(at=)`. The re-render cache key is stored under the
RESOLVED index, so a later resize (`reuse_resolved`, sent with the adopted
index) still hits. Test in `test_plot_service.py`.

### 4. Plumbing `figureAt` (opaque, like `location`)

`PlotTarget.figureAt` + `getHtml` (extension) → `PlotViewConfig.figureAt`
→ `PlotRoot` / `Studio.tsx` → `PlotStudio` prop `initialFigure`. Browser:
`PipelineDAG` plotTarget gains `figureAt`, and listens for a new
`OPEN_PLOT_EVENT` (same window-event pattern as where-checks) so the Data
popup (mounted in App) uses the one funnel.

### 5. Plot Studio: seed the level and the first figure

`layers.ts openedAtFigure(spec, at)`: `setFigureLevel(spec, levelOf(at))`
where `levelOf` = last step's key, or `WHOLE_DATASET` for `[]`. Applied in
`useStudioCore` where `initialLocation` is applied. The first `plot_resolve`
sends `figure_at`; the ref is cleared once sent, so the user's ◀ ▶ are never
overridden. The answer's `figure_index` is adopted by the existing rule.
Tests in `layers.test.ts`.

### 6. Data popup: "Plot…" and right-click

`dataView.ts plotTarget(column, rowPath) -> { variable, figureAt }`: the
row's path projected onto the column's keys (the same projection the cell pane
uses, `loc`), so an inherited (coarser) cell plots at the variable's own
level. Button in `CellPane`, and `onContextMenu` on a cell opening a one-item
menu ("Plot <var> — one figure per <level>"). Both call one `openPlotAt`.
Tests in `dataView.test.ts`.

### 7. Docs

`docs/claude/plot-layers-and-levels.md`: "Opening at a location" section and
the field-factor rule; `pipeline-status.md` one line; README index.

## Not built (deliberately)

- Carrying the Data popup's variant picker into the plot (opens on the plot's
  own default variant, as every other entry does).
- A filter to the one location (answer 3 chose iterate).
- Expanding the plot to more than one variable.
