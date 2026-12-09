# Plan: Plot Studio — empty studio, variables as layers, plot level, mark rule, shelves, Appearance by scale (2026-12-08)

## Goal

Rebuild Plot Studio's model and rail around the decisions in
`docs/claude/plot-studio-vs-ggplot2.md` (12 decisions, 2026-12-08). Mockups (sketches,
not a pixel spec): https://claude.ai/artifact/7Zd9yaAdetdyD25k3Gefiy.

1. The studio can be **empty**. Data is a removable layer like any other setting.
2. **Variables are layers.** A layer is a variable plus a variant. Each layer
   can be added, removed, and put in a panel.
3. **One figure per…** (the plot level) writes `ITERATE` for every key at or
   above it.
4. A backend-owned **mark rule** derives each layer's mark from its shape, its
   level and the plot level. Individual mode draws marks with colour + shade;
   Summary mode draws mean ± SD/CI and has **Show data**.
5. **A scalar can be drawn as lines on another layer's axis** (x or y), at its
   own level: a per-trial peak time as one vertical line per trial trace, or a
   subject-level value as one line per figure. A wider location selection
   gives more lines, or a mean + band.
6. **One rail.** "What's on x?" chooses numeric (time/index, x–y) or
   categorical (a key, using the shelves).
7. A **role caption** above the preview. **Structure as shelves.**
   **Appearance organised by scale.**

## User decisions (2026-12-08)

All 12 are in `docs/claude/plot-studio-vs-ggplot2.md`. Short form:

1. Plot level L = one figure per location at L. Whole dataset = root.
2. Summary averages the deepest key; colour survives; a "Show data" toggle is always offered.
3. One rail.
4. The user picks "Colour by". It is never automatic.
5. Numeric plots: keys that are neither colour nor shade go to panels.
6. Coarser variables become reference lines on x or y. They follow the same
   rules as finer marks, so several lines or a mean + band are possible.
7. A reference line with no panel in its units gets its own panel.
8. Reuse existing machinery wherever useful. The wider selection is a `LocationFilter`.
9. The user chooses each layer's panel. An addition that doesn't match the
   target panel's x and/or y is rejected with a reason.
10. Scalars below the figure level use the existing categorical model.
    `available_plots` decides the kinds: a distribution needs a sample.
11. Categorical plots: leftover keys default to **Average over**.
12. There is no numeric "order" x.

## My calls (say if any is wrong)

- **Layers are `VariantSet` rows. No new concept.** `VariantSet.variable`
  already makes "plot Raw against Filtered" the same feature as "v1 against
  v2". Rows stack into the `Variant` factor. A layer list is the Variants
  section with the variable shown on each row. New per-row fields go on
  `VariantSet`:
  - `panel`: which panel the row goes to
  - `reference`: reference-line options
  - `where`: the row's own `LocationFilter`
- **Panel assignment reuses Combine.** "Which panel each layer goes to" is a
  `LevelGroup` over the `Variant` factor: buckets are panels, and that factor
  holds `FACET`. `combine.ts` and `reduce/reduction.py` already own this
  mapping. No new panel model.
- **Plot level is one new spec field, `figure_level: str | None`.**
  - `None` means today's behaviour: per-key roles, nothing derived.
  - A value derives roles in exactly one place, `reduce.groups.complete_assignment`.
  - Manual per-key roles still exist. They become "Advanced" overrides that win
    over the derived ones.
  - This keeps every saved plot and preset opening unchanged.
- **Units (DECISION NEEDED; my recommendation follows).** Nothing in
  scidb/scistackplot knows units today. Proposal:
  - Rejection always checks the **axis kind**. The axis kinds are: time/index
    (and which index column), schema key (categorical), x-measure, and
    datetime. This check needs no new data.
  - It also checks the **unit when declared**. Units are declared in a new
    optional `[units]` project table, owned by `scifor.project.units`. It
    mirrors `[aliases]`/`[colors]` (grammar, `normalize`, `render`, one-edit
    writer), and `ScidbSource` reads it into `MeasureInfo.unit`.
  - An undeclared unit is shown as "unit unknown" and is not rejected. The
    alternative, refusing every overlay without declared units, punishes the
    common case.
- **Scalars on a vector's panel are axis lines (Stage 6).** A scalar layer can
  join a vector panel when its unit matches the panel's x (for example, peak
  time on % stance) or its y (for example, peak angle in deg). It is drawn as
  vertical or horizontal lines, one per location at the scalar's own level,
  paired with that location's trace. A scalar is **never** stacked into the
  vector's value column. Only *same-axis marks* of different shapes are
  deferred: scalar points or bars plotted against a vector's time axis have
  no meaning and are rejected with a reason.
- **The empty studio reverses `plot-variant-rows.md` §1.** That section says a
  table opens on one seeded row. Opening from a variable becomes
  `empty_spec()` + `add_layer(variable)`. The seeding rule
  (`variants.default_selection`) is unchanged: it now runs on add instead of
  on open.

## One owner per concept (NOTE 4)

| Concept | Owner | Consumers |
|---|---|---|
| Empty spec, dormant settings | `scistackplot.model.spec` (`PlotSpec.empty()`, `is_empty`) | restore, resolve, capabilities, GUI |
| A variable's level (deepest schema key its records name) | `MeasureInfo.keys` filled by each source; `table.measure_level(name)` | mark rule, figure level, reference lines |
| Plot level → roles | `reduce.groups.complete_assignment` (via `roles.apply_figure_level`) | resolve, capabilities, codegen (reads roles only) |
| Mark rule | `capability.mark_plan(spec, table)` → `MarkPlan` per row | capabilities (GUI shows `MarkPlan.text`), resolve |
| Panel compatibility | `capability.panel_conflicts(spec, table)` | capabilities reasons, GUI |
| Units grammar | `scifor.project.units` | `ScidbSource`, GUI config writer |
| Reference lines | `reduce/reference.py` → `ResolvedPlot.references` | mpl, plotly, codegen |
| Role caption words | `model.role_labels` (`role_caption`) | `layout.meta.caption`, GUI strip |
| Rail order and groups | `sidebarGroups.ts` | `PlotStudioRail.tsx` |

## Logging (NOTE 2)

Each stage adds INFO/DEBUG lines through `scistacklog` (`layer="scistackplot"`
etc.), named so a future report can be grepped:

- `[figure_level] level=… iterate=[…] inside=[…] colour=… shade=… panels=[…] average=[…]`
- `[mark_plan] row=… shape=… var_level=… mode=… → mark=…`
- `[panel_conflict] row=… target=… reason=…` (WARN)
- `[reference] row=… axis=… n_lines=… summary=… own_panel=…`
- `[empty_spec]` on resolve and capabilities of an empty spec
- GUI: `[Plot Studio] layer_added / layer_removed / layer_panel` with the row and the spec's layer count

## Tests: run only what a stage touches

Python runs through the devcontainer venv (`/workspace/.venv-linux/bin/python`).
On another machine, use your own `python -m pytest` with the same paths. **Run
only the files listed for each stage, never whole suites.** If a listed file
fails for an unrelated reason, report it rather than widening the run.

Frontend: compile, then run single files:
`cd scistack-gui/frontend && npx tsc -p tsconfig.test.json && node --test dist/test/<path>/<name>.test.js`.
Check the emitted path under `dist/test` the first time. A new `.test.ts` must
be added to `tsconfig.test.json`'s `include`.

Each stage = one commit. The user runs the listed tests between commits.

---

## Stage 1: an empty spec is valid (scistackplot)

- `PlotSpec.measures` may be `[]`. Add `PlotSpec.empty()` and `is_empty`.
  - `validate` passes for an empty spec.
  - `resolve` returns zero figures plus a reason (`"no data"`).
  - `capabilities` returns the full control surface with no kinds, and
    `meta.empty = True`.
- `model/restore.py`: `_usable_measures` treats `[]` as **valid and
  intentional**. Only a missing or unreadable `measures` falls back to a
  measure (Chesterton: that fallback exists for corrupted stored specs; keep
  it for that case).
- Dormant settings: `colors`, `aliases`, `panel_overrides`, `y_axis`,
  `style`, `facet` and roles naming absent factors survive a round trip.
  `strip_answered_roles` must not strip roles just because the table is empty.
- New `scistackplot/tests/test_empty_spec.py` covers:
  - an empty spec round-trips through `to_dict`/`from_dict`/`restore`
  - resolve and capabilities succeed on it
  - settings stay dormant: remove the last measure, add it back, and the
    colours, aliases and y-limits are unchanged
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_empty_spec.py scistackplot/tests/test_restore.py scistackplot/tests/test_design.py scistackplot/tests/test_presets.py scistackplot/tests/test_resolve.py scistackplot/tests/test_role_availability.py
  ```

## Stage 2: each measure knows its level (scistackplot, scistackplotdb)

- `MeasureInfo.keys: list[str]` holds the schema keys the variable's records
  name. (Not `levels`, which already holds category levels.)
  `LongTable.measure_level(name)` returns the deepest of them, by `factor_depths`.
- Sources:
  - The CSV/DataFrame sources treat every factor column as a key.
  - `ScidbSource` fills `keys` from `VariableFrame`'s level set, the same set
    `hierarchy.join_kind` compares.
- `MeasureInfo.unit: str | None`, filled only once Stage 5's `[units]` exists.
  Defined here so the dataclass changes once.
- Tests:
  - new `scistackplot/tests/test_measure_level.py`
  - add cases to `scistackplotdb/tests/test_source.py` (trial-level vs subject-level variable)
  - add cases to `scistackplotdb/tests/test_branched_schema_joins.py` (a branched key set)
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_measure_level.py scistackplotdb/tests/test_source.py scistackplotdb/tests/test_branched_schema_joins.py scistackplotdb/tests/test_scidb_boundary.py
  ```

## Stage 3: plot level writes roles (scistackplot)

- `PlotSpec.figure_level: str | None = None`, plus
  `roles.apply_figure_level(spec, table) -> RoleAssignment`, called from
  `complete_assignment` only.
- What it writes:
  - Keys at or above the plot level → `ITERATE`.
  - Keys below it, in **numeric** mode (1-D or x-measure):
    - the colour key → the coloured `GROUP` layer
    - the deepest key → the sample, drawn individually (shade) or averaged (Summary)
    - other keys → `FACET` (decision 5)
  - Keys below it, in **categorical** mode:
    - the x key(s) → `GROUP`
    - every leftover key → `COLLAPSE` (decision 11)
- Manual roles in `spec.roles` override the derived ones (Advanced).
  `figure_level=None` leaves today's behaviour byte-identical.
- The ITERATE → `for_each` export is unchanged, because codegen reads roles.
  This is the fan-out parity guarantee.
- Tests:
  - new `scistackplot/tests/test_figure_level.py`, which includes the
    recursion cases `[subject, condition, trial]` at each level, in both modes
  - existing role, collapse and fan-out tests stay green
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_figure_level.py scistackplot/tests/test_role_availability.py scistackplot/tests/test_collapse_order.py scistackplot/tests/test_nested_collapse.py scistackplot/tests/test_grouping_layers.py scistackplot/tests/test_fanout_order.py scistackplot/tests/test_codegen.py scistackplotdb/tests/test_fanout_parity.py
  ```

## Stage 4: the mark rule, shade and Summary (scistackplot)

- `capability.mark_plan(spec, table) -> list[MarkPlan]`, one per layer. Each
  `MarkPlan` holds kind, colour key, shade key, panel keys, summary flag,
  reference flag, and a one-line `text` the GUI shows verbatim.
- It builds on `available_plots` / `default_plot`; it never replaces them.
  - Individual 1-D → `LINE`; Summary 1-D → `BAND`.
  - Scalars: categorical per `available_plots` (decision 10).
- **Shade:** `PlotSpec.shade: "gradient" | "mono" = "mono"`. The shade key is
  the deepest key inside the figure, unless it is the colour key or Summary is on.
  - It reuses the `show_sample` / `sample_color` overlay path. Gradient = a
    lightness ramp of the series colour, ordered by the shade key's declared
    level order (`schema_key_types`, never a lexicographic sort).
  - Both renderers and codegen must agree; `tests/plot_geometry.py` reads the
    drawn marks back.
- **Show data** in Summary is the existing `show_sample`. Make it always
  offered in Summary (decision 2).
  - **As built (2026-12-08):** scalar Summary uses `show_sample` as-is. The
    overlay refuses BAND, so on a 1-D Summary "Show data" is a second, faint
    Individual layer of the same variable. It lands in Stage 5, with layers.
  - **As built:** shade is a per-series colour (`ResolvedPlot.shade_styles`,
    `render.base.shaded_color`), not the overlay path. Codegen draws it as
    seaborn `hue` on colour | id with a restated palette.
  - Tests are in `test_shade_gradient.py` (the preview, both renderers and the export) and `test_mark_plan.py`.
- **Dash styles:** when `figure_level` is set, there are no uncoloured series
  layers left (they went to panels), so the dash cycle doesn't fire. With
  `figure_level=None` the dash rule is untouched.
- Tests:
  - new `test_mark_plan.py`
  - new `test_shade_gradient.py`: both backends via `plot_geometry`, plus codegen
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_mark_plan.py scistackplot/tests/test_shade_gradient.py scistackplot/tests/test_sample_color.py scistackplot/tests/test_show_sample.py scistackplot/tests/test_show_sample_render.py scistackplot/tests/test_show_sample_codegen.py scistackplot/tests/test_series_stats.py scistackplot/tests/test_dash_styles.py scistackplot/tests/test_colour_is_paint.py scistackplot/tests/test_legend_parity.py scistackplot/tests/test_plot_types.py
  ```

## Stage 5: layers, panel assignment, rejection, units (scifor, scistackplot, scistackplotdb)

- `VariantSet.panel: str | None`. `None` means the row's own panel. A row name
  means share that row's panel. It compiles to a `LevelGroup` over `Variant`
  plus `FACET` (reusing Combine). The user never sees the `Variant` factor's
  role for this.
- `capability.panel_conflicts(spec, table)` checks rows that share a panel:
  - x axis kind must match
  - declared units must match
  - shape: two marks layers of different shapes can't share a panel; a
    scalar can join a vector panel only as axis lines (Stage 6)

  A conflicting row is kept in its own panel. The reason goes in
  `capabilities.reasons[row]`, and a `[panel_conflict]` WARN is logged.
- `[units]`, if the decision above is accepted: `scifor/project/units.py`
  mirrors `scifor/project/colors.py` (normalize, `units_in`, render, one-edit
  writer, validate). `ScidbSource` reads it into `MeasureInfo.unit`. It is
  listed in `docs/claude/config-file-formats.md` and in `config_file.render`'s
  TABLE_ORDER.
- Tests:
  - new `scistackplot/tests/test_panel_assignment.py` (accept, reject by axis
    kind, reject by unit, scalar-as-marks on a vector panel rejected, unit unknown → allowed)
  - new `scifor/tests/test_project_units.py`
  - add cases to `test_variant_rows_multivariable.py`
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_panel_assignment.py scistackplot/tests/test_reduction_combine.py scistackplot/tests/test_multi_variable_pooling.py scistackplot/tests/test_variant_row_selection.py scistackplotdb/tests/test_variant_rows_multivariable.py scifor/tests/test_project_units.py
  ```

- **As built (2026-12-08):** `Panel` is a derived factor beside `Variant`
  (`reduce/panel_assignment.py`), NOT a LevelGroup: a combine averages the
  levels it buckets, and two variables in one panel are two traces. A shared
  panel coloured by a schema key logs a WARN (rows drawn alike).
- **Deferred:** "Show data" on a 1-D Summary as a faint Individual layer. A
  layer with its own roles in the same figure needs two resolves composed
  into one figure, which no stage builds. Scalar Summary has Show data.

## Stage 6: axis lines from scalar layers (scistackplot, scistackplotdb)

- `VariantSet.reference: ReferenceOptions | None`, with:
  - `axis: "x" | "y"`
  - `summary: bool`
  - the row's `where: LocationFilter | None`: the wider selection (decision 8),
    reusing `LocationFilter` and its picker
- A row is drawn as axis lines when it is a scalar and its panel is a vector
  panel, or a coarser scalar (level at or above the plot level) on any panel.
  The level only decides how many lines there are and what each pairs with:
  - **finer than the figure** (a trial-level peak time in a per-subject figure):
    one line per trial, coloured and shaded exactly like that trial's trace.
    It uses the same colour/shade keys, and Summary gives mean ± SD/CI of the
    peak times per colour level, with Show data.
  - **at or above the figure** (a subject-level value): one line, or several
    once `where` is widened. `summary` gives a mean + band.

  `mark_plan` says which applies.
- Where it is drawn:
  - It goes on the panel whose chosen axis has its axis kind/unit.
  - Otherwise it gets its own panel (decision 7).
  - Several locations give several lines, or a mean line + SD/CI band when
    `summary` is on (decision 6).
- New `reduce/reference.py`. The values come through the existing broadcast
  join (`hierarchy.join_frames`).
- Output and drawing:
  - `ResolvedPlot.references` per panel
  - mpl `axhline`/`axvline`/`axhspan`
  - plotly shapes
  - codegen emits the same calls
- Tests:
  - new `scistackplot/tests/test_reference_lines.py` (resolve, both
    renderers via `plot_geometry`, codegen). Its first case is the user's
    example: knee angle traces per trial with a vertical line at each trial's
    peak-angle time, each line the same colour as its trace; then Summary
    (mean peak time ± SD band).
  - new `scistackplotdb/tests/test_reference_broadcast.py` (subject-level
    variable in a trial-level figure, `where` widened to all subjects)
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_reference_lines.py scistackplotdb/tests/test_reference_broadcast.py scistackplot/tests/test_location_filter.py scistackplot/tests/test_mpl_plotly.py scistackplot/tests/test_codegen.py
  ```

- **As built (2026-12-08):** a separate `PlotSpec.references: list[ReferenceLine]`
  (variable, axis), not `VariantSet.reference`: variant rows stack, and
  stacking needs one shape and level. Loaded through `covariate_values`
  (`reduce.reference.attach_references`, called by the GUI's `_table_for`)
  and joined as a scalar measure on its own keys. Whether lines are
  individual, mean ± band, or one neutral line follows from the data per
  series, so no `summary` flag is needed.
- **Deferred:** `where` widening (decision 8); a reference with no matching
  panel getting its own panel (decision 7: it is refused with a reason
  instead); reference lines in the exported code (the docstring and a WARN
  say it is preview-only).

## Stage 7: role caption (scistackplot)

- `role_labels.role_caption(spec, table) -> list[{key, value}]`, using the
  role words already owned there. It is returned as `layout.meta.caption`.
  Preview only; never exported.
- Legend titles name the factor. A gradient shade gets a ramp entry
  ("trial 1 → 5"), not one entry per level.
- Run:
  ```
  .venv-linux/bin/python -m pytest scistackplot/tests/test_role_labels.py scistackplot/tests/test_legend_parity.py scistackplot/tests/test_preview_decisions.py
  ```

## Stage 8: GUI backend (scistack-gui Python)

- No new endpoints; add fields to existing handlers (grugbrain: front end):
  - `describe` / `opening_spec` accept no variable and return `PlotSpec.empty()`
  - opening from a variable = empty + one row (the old seed rule, run on add)
  - `capabilities_for` passes through `mark_plan`, `panel_conflicts`,
    `caption` and `meta.empty`
- `save_variant_sets` stores rows with the new fields. A saved plot with an
  empty spec saves and reopens.
- Tests: add cases to the existing files.
- Run:
  ```
  cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/test_plot_service.py tests/test_server_plot_only.py tests/test_plot_saved.py tests/test_plot_presets.py tests/test_variable_plot_data.py
  ```
  Use `-k` with the new test names while iterating.

## Stage 9: the rail, part 1: layers, plot level, inside-the-figure (frontend)

Read `docs/claude/plot-studio-controls.md` and `grugbrain-principles.md`
first: `PlotStudio.tsx` is a hot spot.

- New rail order, owned by `sidebarGroups.ts`:
  1. **Variables** (layer rows: variable, variant picker with coverage, derived
     mark text, panel choice, reference options, ✕; + Add variable)
  2. **One figure per…**
  3. **Inside each figure** (Colour by, Individual/Summary, Shade, Show data)
  4. **What's on x?**
  5. Structure (Stage 10)
  6. Statistics
  7. Appearance (Stage 11)
- Pure logic goes in a new `layers.ts` (+ `layers.test.ts`), dispatched
  through `plotSpecReducer.ts`; components hold no state slice. The GUI shows
  `mark_plan.text`, reasons and the caption verbatim and decides nothing
  (NOTE 3).
- Empty state in the preview pane: "No data in this figure", plus Add variable.
- Role caption strip above the figure, outside `canvasRef`, so it never
  changes the canvas measurement.
- Colours only via `var(--ps-*)` (`plotTheme.test.ts`). Measure widths
  (`railWidthClass`).
- Run (single files):
  ```
  cd scistack-gui/frontend && npx tsc -p tsconfig.test.json
  node --test dist/test/components/PlotStudio/layers.test.js dist/test/components/PlotStudio/sidebarGroups.test.js dist/test/components/PlotStudio/plotSpecReducer.test.js dist/test/components/PlotStudio/plotTheme.test.js
  ```
  Then rebuild both targets: `npm run build` and
  `VITE_BUILD_TARGET=webview npm run build`. Then run only the bundle-stamp test:
  `cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/test_bundle_freshness.py`.

## Stage 10: the rail, part 2: Structure as shelves (frontend)

- Categorical mode only. Shelves: **x** (ordered outer → inner, ● marks the
  colour layer), **Panels**, **Average over** (backend order, deepest first,
  labelled with the sample). "Separate figures" is gone; the plot level replaces it.
- Shelves write `roles`/`groups`/`color` through `groups.ts`. Combine stays
  as a chip action (`combine.ts`). Compare stays under x (`compare.ts`).
- Run:
  ```
  node --test dist/test/components/PlotStudio/groups.test.js dist/test/components/PlotStudio/groups.cases.test.js dist/test/components/PlotStudio/combine.test.js dist/test/components/PlotStudio/compare.test.js dist/test/components/PlotStudio/sidebarGroups.test.js
  ```
  (after `npx tsc -p tsconfig.test.json`), then rebuild both targets.

## Stage 11: the rail, part 3: Appearance by scale (frontend)

- Sections: **X axis**, **Y axis** (scope, min/max, title, per-panel overrides
  folded in), **Colour**, **Text & marks**, **Size**. The sections are named by
  role for horizontal bar (category / value axis).
- Moves only: the spec fields don't change. "Colour by" lives in Inside each
  figure. Appearance › Colour shows it read-only and owns only palette/swatches.
- Run:
  ```
  node --test dist/test/components/PlotStudio/sidebarGroups.test.js dist/test/components/PlotStudio/panelOverrides.test.js dist/test/components/PlotStudio/textSizes.test.js dist/test/components/PlotStudio/colorEdit.test.js dist/test/components/PlotStudio/aliasEdit.test.js
  ```
  Then rebuild both targets.

## Stage 12: one e2e journey, plus docs

- One opt-in Playwright journey in `scistack-gui/tests/e2e/test_gui_smoke.py`
  (or a new `test_plot_layers_journey.py`): open Plot Studio empty → add a
  trial-level vector → set "one figure per subject" → Summary + Show data →
  add a subject-level reference → remove every variable → the empty state shows
  and the settings are kept.
- Run only that test:
  ```
  cd scistack-gui && ../.venv-linux/bin/python -m pytest tests/e2e/test_plot_layers_journey.py -o log_cli=true --log-cli-level=INFO
  ```
- Docs:
  - rewrite `docs/claude/plot-studio-controls.md` (map + principles)
  - update `plot-variant-rows.md` §1 (the reversal)
  - update `grouping-and-collapse.md` (plot level, shade)
  - add a "Status" line to `plot-studio-vs-ggplot2.md`
  - add the `[units]` entry to `config-file-formats.md`
  - regenerate the `docs/claude/README.md` entries

## Risks and diagnostics

- **Saved plots and presets.** `figure_level=None` and the new optional fields
  default to today's behaviour. `test_restore.py`, `test_plot_saved.py` and
  `test_presets.py` are in the run lists to prove it.
- **Fan-out parity.** Stage 3 runs `test_fanout_parity.py`. If it fails, log
  both panel sets: `[figure_level]` plus the existing resolve narration.
- **Preview/export drift** for shade and reference lines. Every drawing stage
  runs both renderers via `plot_geometry` and runs codegen.
- **Performance.** `mark_plan` and `panel_conflicts` run on every
  capabilities call. Time them inside the existing `[timing]` spans; if they
  are slow, cache them on the spec hash with resolve's cache.
