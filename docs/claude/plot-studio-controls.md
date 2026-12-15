# Plot Studio controls: where each one lives and what it writes

The left rail of Plot Studio (`scistack-gui/frontend/src/components/PlotStudio/PlotStudio.tsx`)
and the toolbar over the figure. This file answers "where does control X go,
and which field does it write?" when a control is added or moved.
The design history is in `.claude/plot-studio-sidebar-redesign.md`.

## The key board (2026-12-14)

Where each key goes (figures, panels, lines, averaged) is ONE control, pinned
above the tabs: [plot-key-board.md](plot-key-board.md). It replaced "One
figure per" (`OneFigurePer`), each layer's "One line per" (`GroupByRow.tsx`)
and Figure > Panels "One panel per" (`PanelKeys`), which are gone, with the
reducer actions `setFigureLevel`, `setLayerGroupBy` and `setArrangement`.
Rows below that name those three describe the rail as it was. The named
comparison's "Plot: all / only" select and the layer's "Rows" select moved
onto the board ("Only where"). Figure > Key order stays: it orders the
keys, and cannot change which row of the board a key is in.

## Layers and Figure tabs (2026-12-13, later the same day)

The rail's two LEVELS of settings are two tabs (`railTab` / `showRailTab` in
`useStudioCore.tsx`, view state only, drawn by `viewSwitch` in
`PlotStudio.tsx`). They replace the "Advanced" button; "Step by step" is
still there, set apart on the right of the same row.

| Tab | Holds | Testids |
|---|---|---|
| **Layers** (opens here) | the Layers list (pinned), then the selected layer's settings | `rail-tab-layers`, `rail-pane-layers` |
| **Figure** | Schema keys, Filters (with `where=`), Panels, Key order, the appearance sections, then "Not yet redesigned" | `rail-tab-figure`, `rail-pane-figure` |

- "One figure per" stays pinned above both tabs: it is the first choice and
  decides what each layer's Group by offers.
- A tab is hidden with `display: none`, never unmounted. The Layer and
  Figure groups have no header of their own (`Group bare`); the testids
  `rail-group-Layer` and `rail-group-Figure` are kept.
- **One line per / One bar per** (layer; `Layer.group_by`; labelled "Group
  by" until later on 2026-12-13) chooses WHICH keys split a layer's marks.
  The label is the backend's (`partition.mark_label` →
  `group_by.label`, testid `group-by-label`) and reads as a sentence with
  the ticked chips. "Group by" was dropped because it also reads as
  "cluster by session and still draw every trial". The tables below still
  say "Group by" for this row. A ticked
  chip is filled and reads "✓ side"; a key left out is faint and dashed.
  Until this change a key left out was a bare `<button>`, drawn brighter
  than a ticked chip, so the row read as "tick a key to average over it":
  the meaning was right and the look was inverted. The sentence under it
  leads with the grouping: "One line per side: the mean over trial, cycle."
  (`partition.mark_sentence`, the owner).
- **Key order · every layer** (figure; was "Grouping order") chooses the
  ORDER the keys nest in. "+ Use a variable as a key…" was "+ Group by a
  variable…". The layer's Group by row links to it ("Nested as … : change in
  Figure…", `group-by-key-order`), which switches the tab.
- **where=** (Figure › Filters; was "Rows where two keys compare" and
  "+ Compare two keys…"): named as `for_each`'s `where=`. It stays in
  Filters because it decides which rows are drawn, for every layer.

- **Y axis** note: when some panel key is unticked the rule line says so
  ("…, one scale across every Muscle (tick it above…)"). The limits always
  come from what is drawn (a layer's means and spread). The trap reported
  2026-12-13: the ticked list is written when the plot opens, so a key that
  becomes the figure later starts unticked and all its figures share one
  range. Making "everything ticked" follow the figure (`YAxis.scope = None`)
  was tried and backed out: it changes the library default and 16 backend
  tests; revisit only if the note is not enough.

In the tables below, "Grouping order" is Key order, "Rows where two keys
compare" is `where=`, and the Figure section's order is the one above.

## The levels-first rail (2026-12-12)

Plan: `.claude/plan-plot-studio-levels-first-rail.md`. What the levels mean:
`plot-layers-and-levels.md` › "Levels first". The three sections below are
unchanged in shape; this is what moved.

| Where | Control | Writes | Backend owner of the choices |
|---|---|---|---|
| Pinned, above Layers | **One figure per** (`OneFigurePer`, FigureGroup.tsx) | `figure_level` (clears roles/groups; drops a `mark_level` left above it) | `capabilities.figure_levels`: every level, greyed with a reason. No "Not set" (shown only for a plot saved without a level) |
| Layers list | **+ Add layer** (a button) | a blank layer `{name: "Layer", slots: {}}` | `slots.is_filled`: no type, not drawn |
| Layer › Data | Variable Variant button per input, always shown (axis lines too) | `fillSlot`; on a blank layer also its `kind` | `plot_layer_label` → `roles.default_layer_kind` |
| Layer › Data | **Columns** fold under the button | `slots[..].columns` | `slots[..].all_columns` (`plot_service.with_slot_columns`); `reduce.layers.select_columns` |
| Layer | **Plot type** | `kind` (+ slots re-keyed) | `capabilities.layers[].kinds`, incl. "Axis line (event marker)"; no "Mean ± spread" under a figure level |
| Layer | **Group by** (`GroupByRow.tsx`): a chip per key, "Every record", "One per figure", the sentence | `layers[].group_by` (`setLayerGroupBy`; drops `level` and `summary`) | `layers[].group_by` (`levels.group_by_report`): `offers`, `keys`, `figure_keys`, `marks_text` |
| Layer, Data | **Derived keys** (`DerivedKeysEditor.tsx`, grid `DerivedKeysGrid.tsx`): the keys in effect (project's + this plot's), a level per column or per source level; origin tag project / changed here / off here; × resets a changed key or switches a project key off | `derived_keys` (`setOwnDerivedKeys`; `derivedKeys.ownAfter` works out what the plot stores) | `reduce.derived_keys.apply_derived_keys`; merge at `BaseSource.derived_keys_for` |
| Layer, Data | **From a comparison of two keys** (`ComparisonKeysEditor.tsx`, inside Derived keys; pickers `useKeyPairs.tsx`, shared with Filters › `where=`): name, `[key] = [key, or a column of another variable]`, what the rows are called when equal and when different (empty: left out). Picking another variable's column joins it in the same edit | `derived_keys[name]` with `compare_with` (`setComparisonKey` / `renameComparisonKey` / `removeComparisonKey`; edits in `derivedKeys.ts`); the plot's own only | `reduce.derived_keys.apply_derived_keys` (second pass); see `derived-keys-project-store.md` › Comparison keys |
| Figure › Filters (design-only rail: Data › Filters) | **Rows where two keys compare** (`KeyComparisons.tsx`): `[key] [= / ≠] [key or Variable.column] ✕`, "+ Compare two keys…"; a picked column of another variable is joined in the same edit | `key_matches` (+ `factor_variables` for a joined column) via `setKeyComparison` / `removeKeyComparison` (`keyMatches.ts`) | `reduction.MatchKeys`; offers from `plot_grouping_graph` / `plot_grouping_columns` (`useGroupingOffers.ts`) |
| Layer (axis line) | **Draw as**: Lines / Shaded regions (true-false per sample) / Shaded regions (start, end) | `layers[].span` (`setLayerSpan`) | `reduce.reference.spans_of`; Colour and Opacity rows from `layers[].style` |
| Layer | **Colour by** (`ColourByRow.tsx`), on every drawn layer and on axis lines | `layers[].colour_by` (`setLayerColourBy`) | offers from `plot_grouping_graph` / `plot_grouping_columns`; `layers[].group_by.coloured` |
| Layer | Spread (only when averaging) | `layers[].aggregate.error` | |
| Figure › Panels | **One panel per** (a checkbox per key; was "Arranged as" dropdowns under "Inside each figure" until 2026-12-13), per key some layer is grouped by: On the same axes / In separate panels (2026-12-12; nothing stored for the default) | `roles[key]` (`facet`, or `group` for a table's columns), `groups` | `layers.groupedKeys` picks the rows from each layer's reported Group by; placement never splits (`roles.complete_assignment`) |
| Figure › Grouping order | **Grouping order** (drag or ↑ ↓, reset): schema keys, grouping variables, and a Layers row | `key_order` (keeps each inside key's placement, clears other roles); may name variables and `Layer` | `capabilities.nesting` (rows with `kind`: key / variable / layers); `reduce.layers.reorder_keys`, `PlotSpec.ordered_groups` |
| Figure › Grouping order | **+ Group by a variable…** / ✕ on a variable row | `factor_variables` (no role written under a figure level); ✕ = `removeGroupingVariable` | `describe.groupable_variables` / `groupable_refused`; the picker is `GroupingDagPopup` |
| Not yet redesigned › Structure | "Roles key by key" fold: Shelves / Factors | as before | hidden under a figure level, not removed |

The Layer pane's order is the workflow: Data → Plot type → Group by. A
blank layer shows only its Data button; Plot type reads "choose the data
first" until then.

Pure edits: `layers.ts` (`blankLayer`, `setSlotColumns`, `toggleColumn`,
`setMarkLevel`, `setKeyOrder`, `moveKey`, `setArrangement`, `arrangedKeys`),
tested in `levelsFirst.test.ts`. In the browser:
`tests/e2e/test_plot_levels_first_journey.py`.

## The three-section rail (2026-12-10)

Plan and decisions: `.claude/plan-plot-studio-three-section-rail.md`. The
rail of the full studio is three sections, top to bottom. Design-only mode
(StatStudio's rail) is unchanged: Data, the caller's group, Structure.

| Section | Component | What it holds |
|---|---|---|
| **Layers** (pinned; the rest scrolls) | `LayersList.tsx` | Every layer of the spec in list order = draw order (the last is on top). Per row: grip, checkbox (`Layer.visible`), name, `first` tag on the first shown layer, `no data`, the function's label, ✕. Under it: `+ Add layer…` (`AddLayerControl`, the type first, then the variable; axis lines too) and `Duplicate`. |
| **Layer** (group `layer`) | `LayerSettings.tsx` | The selected layer: Name, Function, Call once per, Inputs, Placement, Style, then the type's own options (`ChartGroup bare`) for the first shown layer. An axis-line layer shows its data (Columns too), its direction and **Colour by** (`ColourByRow.tsx` → `setLayerColourBy` → `Layer.colour_by`; offers from `plot_grouping_graph` / `plot_grouping_columns` asked for the LINE's variable, schema keys from `capabilities.figure_levels`). In the Layers list an axis line is never tagged "no data" (it has no rows of its own); it is tagged "note" when it has one. |
| **Figure** (group `figure`) | `FigureSettings.tsx` | `One figure per…` (`FigureLevelSection`), **Schema keys** (`SchemaKeysSection`: the location picker, `location_filter`) and **Filters** (`FiltersSection`: level pickers, range, key comparisons), both moved here from "Not yet redesigned" 2026-12-13, then the Appearance sections without their header (`AppearanceGroup bare`): X axis, Y axis, Panels, Colours, Text, Marks (sample weight), Labels, Size, Figure hooks. |
| **Figure › Panels** and **Figure › Grouping order** (2026-12-13) | `FigurePanelsSection` in `PlotStudioRail.tsx`; `PanelKeys`, `GroupingOrderSection` in `FigureGroup.tsx` | "Inside each figure" is gone. Panels holds, in order: **One panel per** (a checkbox per key a layer is grouped by, and per table column; ticked = `roles[key] = facet`, unticked = same axes; writes `setArrangement`), the grid (`PanelGridControls`), then one panel's limits and title (`PanelsSection`). **Grouping order** (`key_order`, "+ Group by a variable…") is its own figure-level section and applies to every layer. Testids: `panel-keys`, `panel-key`, `panel-grid`, `key-order`. |
| **Not yet redesigned** (group `parked`, closed) | `ParkedGroup` in `FigureSettings.tsx` | Since 2026-12-13: Structure with **Compare** only (its reference is a level of anything a layer is grouped by: schema key, derived key or joined column; `compare.comparison_summary`, test `scistackplotdb/tests/test_key_match_other_variable_column.py`), **Statistics**, **Time zone** and the link to a wide variable's other half (`DataGroup bare`, nothing else of Data). For a plot with a figure level, Grouping, "Roles key by key" and "Colours by key" are NOT shown (`StructureGroup legacy={false}`): One figure per, each layer's Group by / Colour by and Figure › Panels and Figure › Grouping order ("+ Group by a variable…") replace them. The panel grid (N rows, N columns, row and column slots: `PanelGridControls`, `PlotSpec.facet`) moved from Structure › Layout into **Figure › Panels**, above each panel's own limits and title (`StructureGroup layout={false}`); the design-only rail keeps Structure › Layout. Still shown where nothing replaces them: Grouping and the roles for a plot with no figure level (saved before levels) and in the design-only rail (StatStudio mounts `StructureGroup` itself); "Colours by key" for a CSV plot (`ColourByRow` is not mounted for a CSV). |

| Control | Writes (reducer action) | Who decides what is offered |
|---|---|---|
| Row click / ↑ ↓ | `selectedLayer` (view state, `useStudioCore`; `layers.selectedLayerName` falls back to the first shown layer) | — |
| Checkbox / Space | `Layer.visible` (`setLayerVisible`) | `slots.shown_layers` |
| Drag / Alt+↑↓ | the order of `layers` (`moveLayer`) | `render.base.draw_units` |
| ✕ / Delete | `removeLayer`; selection moves to `neighbourAfterRemoval` | — |
| Duplicate | `duplicateLayer` (copy after its source, new unique name, selected) | — |
| Name | `renameLayer` (a taken name is refused and logged) | — |
| Function | `setLayerFunction` → `layers.chooseLayerFunction`: kind, slots, `summary` and, for a summary, `level`, all from the chosen entry | `capabilities.layers[].kinds[]` (`available`, `reason`, `on_top`, `summary`, `level`) |
| Group by | `Layer.group_by` (`setLayerGroupBy`) | `capabilities.layers[].group_by` (`model/levels.py`, `model/partition.py`) |
| Inputs | `setSlotVariable` / `setXMeasure`, then `setSlotVariant`, from `VariantDagPopup` (`pick` + `startChosen` + `oneChoice`: opens on the variant, "← Variable" changes the variable). A CSV plot has no canvas: a plain select. | `plot_slot_candidates` |
| Placement | `Layer.panel` (`setLayerPanel`) | `capabilities.panels` |
| Colour / Opacity / Line thickness / Point size / Shade | `Layer.colour`, `alpha`, `line_weight`, `marker_size`, `shade` (`setLayerColour`, `setLayerStyle`, `setShade`) | `capabilities.layers[].style` (`slots.STYLE_SETTINGS`); empty for a `plot_` function |

A layer called at a level above the figure's is allowed; `CoarserNotice`
shows the backend's sentence (`coarser_than_figure`) in a popup once, when a
choice makes it so, and the sentence stays in the Layer settings.

Logs: `[Plot Studio] layer_select | layer_move | layer_visible | layer_remove |
layer_duplicate | layer_rename | layer_function | layer_level | layer_input |
coarser_than_figure`.

Tests: `layers.test.ts`, `plotSpecReducer.test.ts`, `sidebarGroups.test.ts`
(pure logic); `scistack-gui/tests/e2e/test_plot_layers_journey.py` drives the
real GUI and asserts on the DOM itself (`rail_dom`, `FIGURE_DOM`: rows,
selection, checkboxes, option lists, the popup, the drawn traces) with a
screenshot per step.

Known gaps (80/20, say no until needed):
- The type's own options (bins, fit line, per-record value) and the mark
  sentence under Group by are reported for the first shown layer only.
- Levels are offered for the numeric types (line, mean ± spread, x–y) only.
- Layers that draw alike in one reduction group are one draw unit; plotly bars
  stay under scatters; exported code does not set z-order and draws only the
  lead reduction group (hidden layers are left out, with a comment).
- An axis line's variable is fixed once added (remove and add to change it).

The sections below describe each old group's controls; they are still right
for what each control writes, wherever the group is now mounted.

## Principles

1. **Workflow order.** The rail has six collapsible groups, in the order a figure
   is built: Data, Figure, Chart, Structure, Statistics, Appearance. A new control goes
   in the group that matches the question it answers, not wherever there is room.
2. **What is drawn vs. how it looks.** Data, Chart, Structure and Statistics
   change *what* the figure shows (`PlotSpec` meaning fields). Appearance only
   changes *how it looks* (`PlotSpec.style` = `StyleOptions`, plus aliases).
   View-only settings (not part of the saved figure) and actions that take the
   figure out of the panel go in the **figure toolbar**, never in the rail.
3. **The panel displays, the backend decides.** Availability, reasons, roles,
   resolved sizes and limits come from Python (`capabilities`, `layout.meta`).
   Group summaries (`sidebarGroups.ts`) only restate the spec; they never
   decide anything.
4. **Explanations behind ⓘ, facts always visible.** A fixed explanation goes
   in `Section`'s `hint` prop (hidden until ⓘ is clicked). A note about the
   *current* figure (a refusal, a layout note, the applied y-limits, the
   label-fit verdict, the sample note) is a child and is always shown.
5. **Width comes from measurement, never from an assumed number.** The rail is
   280 px today and may become user-resizable. `controlsRef` measures it, and
   `railWidthClass` turns the width into `narrow` (<300 px), `normal` (<420 px)
   or `wide`. A row that cannot fit at 256 px has to lay itself out from that
   class (as the text sizes do through `textSizeColumns`).

## Map

| Group | Section | Control | Writes |
|---|---|---|---|
| **Data** | Layers (`LayerRows`, rows from `capabilities.layers`) | per layer: name, variable (`plot_slot_candidates`: every plottable variable), plot type (`layer-kind-select`; a type that cannot be drawn where the layer is, greyed with `kinds[].on_top`), x (x–y types), ⋔ variant (one choice), ✕; then its own settings (Stage 8, 2026-12-10): Individual / Summary (`layer-draw-select`), Shade (a line drawn Individual), Panel (`layer-panel-select`, only with a level and 2+ layers: On top of <first> / Own panel / With <layer>, the refusal from `capabilities.panels.conflicts` under it), colour swatch (`layer-colour`, showing the drawn colour, `colorEdit.drawnLayerColour`; "auto" clears). **+ Add layer…** (`add-layer`): the plot TYPE first (`capabilities.add_layer`, a type that cannot go on top of the first layer greyed with `slots.scale_problem`'s reason), then the variable on the canvas picker; or **Event / axis lines** → a variable (`slot_candidates(slot="axis_line")`: scalar or 1-D) | `layers[]` (`layers.ts`: `renameLayer`, `setSlotVariable`, `setLayerKind`, `setSlotVariant`, `removeLayer`, `newLayer` + `addLayer`, `addAxisLine`, `setSummary`/`setShade`(layer), `setLayerPanel`); `layers[].colour` |
| | Schema keys | location picker button | `location_filter` |
| | Filters | level pickers, range | `filters` |
| | Time zone (only when a datetime is in play; `capabilities.time_zone`) | Place at: Local time / Convert to <zone> / Other zone… (docs/claude/plot-datetimes.md) | `time_zone` |
| **Figure** (layers plan; `FigureGroup.tsx`, edits in `layers.ts`) | One figure per… | Not set / Whole dataset / a schema key | `figure_level` (setting it clears `roles`/`groups`: the backend's `figure_level_roles` decides, explicit roles win) |
| | Inside each figure (only with a level) | Colour by (keys inside the figure); the backend's `marks[].text` verbatim, one per layer of every reduction group (Draw, Shade and Panels moved onto the layer rows, Stage 8) | `color` |
| | Axis lines | per line: Vertical / Horizontal, ✕, the problem (`capabilities.references`); added from Data → Layers → + Add layer → Event / axis lines | `axis_line` layers (`layers[].axis`) |
| **Chart** | Plot type | no tile grid since Stage 8 (the type is on each layer row); + New plot type, a plot type's options, the per-record value of a 1-D measure | `layers[lead].custom`, `layers[lead].cell_statistic` |
| | | (opened on a `plot_` node) the function as the only kind; its call level, one "as table" checkbox per input, reason, notes (`capabilities.custom`, docs/claude/custom-plot-kinds.md) | `layers[lead].custom.as_table` |
| | | Per-record value (1-D only) | `layers[lead].cell_statistic` |
| **Structure** | Grouping | Group by… picker | `factor_variables` |
| | | grouping list: include, order, colour | `roles[f]='group'`, `groups`, `color` |
| | Compare (when `capabilities.comparison`; after Grouping) | Mode (Off / Difference / % change), Layer, Reference level; paired/per-summary note; dropped units from `layout.meta.comparison` | `comparison` via `compare.ts` (docs/claude/compare-to-reference.md) |
| | Factors | role per non-grouped factor; name = slot dropdown | `roles` (facet / iterate / collapse) |
| | Shelves (replaces Factors with a plot level on a categorical plot) | each key inside the figure on x / Panels / Average over, as `marks[0]` placed it; the sample marked | `roles` via `setRole` (group / facet / collapse) |
| | Layout (only when a factor has the subplot role) | N rows/cols, row/col slots (one panel: locked 1 × 1, slots hidden) | `facet` |
| **Statistics** (only when summarising or a sample overlay exists) | Summary | Centre, Spread, Weight by N | `aggregate.{statistic,error,pooled}` |
| | Show sample | key ticks, Join, Colour points by, Show in legend | `show_sample`, `join_sample`, `sample_color`, `sample_in_legend` |
| | Difference bars (group also shown when only this is available; `capabilities.difference_bars`) | Panel dropdown, per bar: label box + ✕; + Add difference bar → click two marks in the preview (hover band, Esc cancels); "In other figures" | `difference_bars` via `differenceBars.ts`; picking state and plot `onClick`/`onHover` in PlotStudio (docs/claude/difference-bars.md) |
| **Appearance** (starts closed; by scale: X axis, Y axis, Panels, Colours, Text, Marks, Labels, Size, Figure hooks) | Size | Aspect | `style.{width,height}` via `commitSize` (aspect is DERIVED from the size; Custom is a disabled readout; the toolbar's Lock aspect checkbox → `figureSize.resizeFigure`) |
| | Y axis | scope ticks, Min/Max | `y_axis.{scope,minimum,maximum}` |
| | Panels (only with 2+ faceted panels, from `layout.meta.panel_overrides`) | Y titles (every panel / first column only); Panel dropdown (+ "Not in this figure"); Min/Max, Y title, Show (follow/show/hide), Clear | `style.y_titles`; `panel_overrides` via `panelOverrides.ts` (docs/claude/per-panel-overrides.md) |
| | X axis | Rotation, Show, Hide labels the legend repeats | `show_missing_levels`, `style.{tick_rotation,tick_every,hide_legend_ticks}` |
| | Marks | Line weight, Sample weight | `style.{line_weight,sample_weight}` |
| | Text | Font (empty = the target's default), Print / Slide, per-element sizes, Reset. "Auto-size" and the "Proportions" grid are HIDDEN since 2026-12-15 (user; flags `textSizes.AUTOSIZE_SHOWN`, `PROPORTIONS_SHOWN`; the code and the engine's reading of stored ratios stand) | `style.text` (`base` = Font, `target` = Print/Slide; auto: `autosize`) |
| | Legend | Place (automatic, a side, above / below, a corner inside a panel), Panel (inside, several panels) | `style.legend`, `style.legend_panel` ([plot-legend-placement.md](plot-legend-placement.md)) |
| | Labels | titles ("Figure title" unticked = no title: `style.title = ""`; empty box = automatic), aliases, ↑/✕ project | `style.{title,x_label,y_label}`, `aliases`, project `[aliases]` |
| | Colours | Coloured by <key> (read-only; chosen in Figure or Grouping), swatch picker + hex/rgb box per painted level, Marks row, ↑/✕ project | `colors`, `style.mark_color`, project `[colors]` |
| **Figure toolbar** | — | Preview at (default Fit pane), W, H, unit (in/mm/px) | view state `previewMode`; W/H write `style.{width,height}` via `commitSize`; unit is per-viewer localStorage `scistack.plotStudio.sizeUnit` |
| | — | Format, Save image / Save all, Save data (CSV) + depth chooser, Export code, Add to pipeline | actions, nothing in the spec |

Right rail: Saved plots (`SavedPlotsRail.tsx`), then Presets (`PresetsSection.tsx`, its `children`; docs/claude/plot-presets.md).

## Why each control sits where it does

- **Plot type comes first.** The kind decides what Grouping, Statistics and the
  mark weights offer, so it is the first decision about the figure. Since 2026-12-10
  (Stage 8 of `.claude/plan-plot-per-layer-reduction.md`) it is the first
  decision about each LAYER: "+ Add layer" asks for the type, then the
  variable, and the type lives on the layer's row only (NOTE 4).
- **Roles belong to Structure; how collapsed data is summarised belongs to
  Statistics.** The collapse *role* stays with the other roles. Centre, spread
  and the sample overlay describe what happens to collapsed data, so they sit
  together.
- **Layout goes directly under Factors**, because the subplot role is what
  creates the grid.
- **Both mark weights sit in Appearance > Marks.** They are styling and were
  previously split between two sections.
- **Font moved from Size to Text.** It is the base of the text sizes, and
  "Reset" returns every size to it.
- **Preview at and the output actions moved to the toolbar.** They are not
  part of the figure, and they used to be a long scroll away.

## Mechanics

- `Group` (PlotStudio.tsx) hides its body with `display: none` instead of
  unmounting it, so an input the user is part-way through editing keeps its
  text. Open state is kept per viewer in localStorage
  (`scistack.plotStudio.openGroups`). Every read and write is wrapped in
  try/catch; if storage is missing or unreadable, `parseOpenGroups` returns
  the defaults.
- The figure toolbar sits outside `canvasRef`, so its height is never part of
  the canvas measurement that sizes the figure and the pane preview. The CSV
  data chooser floats (absolute position) for the same reason: pushing the
  canvas down would re-request a pane preview.
- Colours only through `var(--ps-*)` tokens. `plotTheme.test.ts` fails on a
  literal colour.
- Pure logic lives in `sidebarGroups.ts` and is tested in
  `sidebarGroups.test.ts` (registered in `tsconfig.test.json`).
- After any `.tsx` change, rebuild **both** vite targets
  (`npm run build`, then `VITE_BUILD_TARGET=webview npm run build`).

## Figure size and steppers (2026-09-26)

- **One owner for the written size:** `preview.figureOutputSize(mode, meta,
  specSize)`. Export size → the spec's `style.width/height`; Fit pane → the
  size the pane view was decided at (`layout.meta.preview`). The toolbar's W/H
  show it, and `outputSpec` (the spec with that size) is what Save image,
  Export code and Add to pipeline send. Saved plots store `spec` + the view,
  so a Fit-pane saved plot refits on reopen. Save CSV ignores size.
- **Editing the size in Fit pane** (W, H, or Aspect) goes through
  `commitSize`: the pane size becomes the spec's, the edit applies, and
  `previewMode` switches to `export` (logged `[Plot Studio] size_fixed_from_pane`).
- **Units** (`figureUnits.ts`) are display only; the spec is always inches,
  stored to 4 dp so a typed px/mm reads back as itself. px = saved raster at
  `SAVE_DPI`.
- **▲▼ steppers** (`StepperInput`, rule in `stepper.stepValue`): one click goes
  to the next multiple of the step; an empty box steps from its drawn value
  (`fallback`), never from 0. Steps: Font and text sizes 1 pt, weights 0.1,
  W/H 0.1 in / 1 mm / 10 px. Not `type="number"`, because the native spinner
  starts an empty box from 0. N rows/cols keep the native spinner.
- **One panel is a 1 × 1 grid**, owned by `scistackplot.reduce.resolve.plan_layout`
  (pins and slots ignored, kept in the spec). The panel reads
  `layout.meta.panels` and locks N rows/cols to 1.

## Shared with StatStudio (2026-11-01, docs/claude/studio-unification.md)

- **Role words** come from `scistackplot.model.role_labels` (figure surface):
  Compare · Separate panels · Separate figures · Average over. No `.tsx`
  file may hold one (`Studio/studioOpen.test.ts`).
- **HIDDEN since 2026-12-15** (user; flag `Studio/plotGuide.STEP_BY_STEP_SHOWN`, every figure now opens on its settings; the code stands). What follows describes it as built. **Step by step | Advanced** switch at the top of the rail. Step by step
  replaces the rail with StatStudio's `GuidedStudio` on the screens a figure
  shares with a table (`stats_plot_guide`), with the live figure beside it.
  View state only (per viewer `scistack.plotStudio.view`); a saved plot and
  a `plot_` node open in Advanced.
- **Design-only mode** (`<PlotStudio design={…}>`): only Data, the caller's
  `between` group, and Structure, plus their pickers, on a spec the caller
  owns. StatStudio's rail is this. No `plot_resolve`, only `plot_capabilities`.
- `Group` / `Section` live in `Studio/RailGroup.tsx`; `SavedPlotsRail` and
  `PresetsSection` take `words` so StatStudio uses them for tables.
- **Shared design**: a saved plot linked to a stats table writes its design
  to `scistackplotdb.designs` on every design edit (`StatsLink`, via
  `design_update`) and takes the table's edits (`design_changed` →
  `design_apply`). Opening the newest version of a linked plot applies the
  stored design (`plot_saved_open` reply: `design_linked`, `design_version`).

## Show missing levels: not offered for now (2026-12-15)

The X axis section's "Show missing levels" box is gone and
`PlotSpec.show_missing_levels` is off by default: a figure's axis holds its
own levels. With keys nested inside a figure key (ROM_df: each movement
belongs to one `group`, one figure per group) every figure "missed" the
other figures' levels: 108 ticks for 4 bars (`spec/images/wrong_bar_graph_26.12.15.png`).
The engine still honours `True` from a script and still lists
`meta.missing_x`. To come back as a user choice later (user decision).
