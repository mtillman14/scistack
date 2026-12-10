# Plan: Plot Studio layers driven by plot type (rev 4)

Status: AGREED rev 4 (all decisions settled 2026-12-09), not started. Branch `plot-studio-layers-and-levels`.
**Built all at once** (user): one branch; the old fields are deleted outright
(no dual-owner window); the suites go green at the end. Thoroughness comes
from Stage 0's inventory, which is the checklist every later stage ticks off.
Beta: **no migration code**. Old saved plots/presets are refused by
`from_dict` with "saved by an older Plot Studio; re-create it", logged
`[spec] refused old shape fields=…`.

Read first: `docs/claude/plot-layers-and-levels.md`,
`docs/claude/plot-studio-vs-ggplot2.md`, `docs/claude/custom-plot-kinds.md`,
`docs/claude/saved-plots.md`, `docs/claude/plot-presets.md`,
`docs/claude/grugbrain-principles.md`.

## The model (user decisions, 2026-12-09)

**A plot has a name and a list of layers. A layer = a plot type + exactly
one Variable Variant per slot.** No slot, layer or variable is primary.

```
PlotSpec
  name      str, the PLOT's name, unique project-wide       (see Names)
  layers    [Layer]
  <whole-plot settings>                                     (see Settings)
Layer
  name      str, stored at creation, unique in the plot, editable
  kind      built-in kind or a plot_ function
  slots     {slot: {variable, variant}}   exactly ONE variant each,
            fully independent of the other slots
  panel     None | another layer's name
  <layer settings>                                          (see Settings)
```

- **Slots** have one owner, `scistackplot.model.slots.slots_of(kind)`.
  One-value kinds `y`; x–y kinds `x`, `y`; axis line `value` (+ setting
  `axis`); a `plot_` function: all its data parameters, equal
  (`custom.inspect_function`). The rule "first parameter = the plotted
  measure" is removed.
- **Exactly one variant per slot** is enforced in the spec, not just the
  picker. `Slot.variant` maps every variant axis of that variable to ONE
  value (`"latest"` allowed on a code axis, see Issue 1). The backend refuses
  a slot that does not name one value per axis, logged
  `[layers] slot not one variant`. The picker's checkboxes become one choice
  per axis. Comparing two parameter values = two layers.
- **Slots of one layer match on schema keys only**; a coarser slot
  (x per subject, y per trial) is broadcast onto the finer rows, as axis
  lines are today, with a note on the slot.
- **Families**: numeric (line, band, scatter, regression, histogram, axis
  line) and categorical (bar, point, box, violin). One family per figure; a
  layer of the other family is refused with a reason.
- **The layer factor** is called `Layer` everywhere.
- **Figure level default** (set when the first layer goes into an empty
  plot): 1-D/2-D → the variable's deepest key; scalar → the key above it (one
  key → Whole dataset). Opening from ▦ Data overrides.

## Names

| | Layer name | Plot name |
|---|---|---|
| Unique in | its plot | the project |
| Default | the slot variables in the kind's slot order: "FilteredEMG", "Force vs Time" | proposed: the layer names joined with " + " ("FilteredEMG + RawEMG") |
| Duplicate | " (2)", " (3)" | " (2)", " (3)" on save |
| Naming owner | `layers.ts uniqueLayerName` (the backend only refuses a duplicate) | `scistackplotdb.saved.unique_plot_name` (it alone sees the project) |
| Shown in | Layer dropdown and Name box; legend entries (2+ layers); Appearance › Colours rows; Panel "With …" options; the caption strip; the `Layer` column of Save data (CSV); exported code (one `for_each` input group per layer, commented with the name) | tab title; Saved plots rail; Save dialog; the exported function's / pipeline node's name; image file name default |

Every layer-name change goes through `renameLayer`, which carries panel
anchors pointing at it. Layer colours live in the layer itself (below), so a
rename can no longer orphan them.

## Settings: whole-plot vs layer (D5)

Proposed classification. The user's rule: axis labels, axis limits, font
sizes, title… are whole-plot; colours, line thickness, variables… are
per layer. **Bold** = needs the user's call.

| Whole plot (`PlotSpec`) | Layer (`Layer`) |
|---|---|
| `name`, `figure_level`, `summary`, `shade` | `name`, `kind`, `slots`, `panel` |
| `roles`, `groups`, `facet`, `location_filter`, `filters`, `factor_variables`, `level_groups`, `time_zone`, `show_missing_levels` | `colour` (was `colors.Variant[name]` / `style.mark_color`) |
| `color` (Colour by a key) and `colors[key][level]` (that palette) | `line_weight`, `sample_weight`, `marker_size`, `alpha` (were `style.*`) |
| `y_axis` (scope, min, max), `panel_overrides`, `style.{log_x, log_y}` | the kind's options: `histogram`, `regression`, `kde`, `categorical`, `bar`, `cell_statistic`, `index_column`, `custom.{function, options, as_table}` |
| `style.{title, x_label, y_label, y_titles, text, width, height, palette, tick_rotation, tick_every, hide_legend_ticks, not_plotted_note}`, `aliases`, `hooks` | **`aggregate`** (centre/spread): proposed layer |
| **`difference_bars`**, **`stat_marks`**: proposed whole plot (they point at marks, which name their layer) | **`show_sample`, `join_sample`, `sample_color`, `sample_in_legend`**: proposed layer |
| | **`comparison`** (difference to a reference level): proposed layer |

Rail consequence: Appearance keeps the whole-plot rows; Marks (weights)
and the layer colour move under the selected layer in Data; Statistics
splits by the table above.

**Colour precedence** (one owner, `resolve`): Colour by a key → the key's
palette paints every layer (layer colours dormant, `layerColourNote` says
so); otherwise each layer's own `colour`, else the palette's next colour.

**Presets** follow the same split: a preset stores whole-plot TEMPLATE
fields + ONE layer template (kind, options, weights; never slots, never a
colour bound to a name). Applying sets the whole-plot fields and gives the
layer template to every layer that can take it (same family, slots fit);
the rest are named in the preset notes. VARIABLE_TEXT fields stay
never-stored.

## Rail

```
Data
  Layer  [ FilteredEMG  ▾ ]  [+]  [−]
         Name  [ FilteredEMG ]     Plot type [ Line ▾ ]
         y     [ FilteredEMG · latest ▸ ]      x [ … ▸ ]  (x–y kinds)
         Panel [ Own panel ▾ ]     Colour [ #1f77b4 ]
         Line weight / marker size / opacity
         <this kind's options; this layer's Summary & Show sample>
  Schema keys   [ All locations… ]
  Other filters (hidden when empty)
  Time zone     (datetimes only)
Figure      One figure per [ ▾ ] ⓘ · Inside each figure …
Structure   (whole plot: Grouping, Combine, Shelves, Layout)
Statistics  (whole plot: Difference bars, Test results)
Appearance  (whole plot: Size, Axes, Panels, Text, Labels, palette)
```
Chart group, X variable, Axis lines, Variants sections: gone.

## Entry points without a main variable

| Today | Becomes |
|---|---|
| Open on a variable (canvas node, ▦ Data "Plot…") → `plot_describe(variable)` → default spec | Empty plot + `addLayer(default kind for that variable, slot = variable@default variant)` |
| `plot_describe(variable)` | `plot_describe()` project catalog; `slot_candidates(kind, slot)`; capabilities per layer |
| Saved plots stored/listed per variable (`saved.py`, `scope_column="variable"`) | Per project, unique by plot name; rail lists all, filterable by a variable any slot uses |
| Variant pins persisted per variable (intent store `variant_selection`) | Removed: a new slot starts at the default/latest variant |
| Tab title = the variable | The plot name |
| Export code: one measure + `Variant(...)` | Each slot is a `for_each` input with its own `Variant(...)`; one generated function per plot, named from the plot name |
| Add to pipeline: one endpoint per measure | One endpoint node per plot, its inputs = every slot of every layer; iteration keys from `endpoint_iterate_keys` over all slots |

## Stages (one branch, in order)

0. **Inventory** (DONE 2026-12-09: `.claude/plan-plot-layers-inventory.md`; adds two entry points to S6: where= check and canvas plot instances): every reader of
   `measures`, `y_measure`, `variant_sets`, `x_measure`, `custom.inputs`,
   `references`, `colors["Variant"]`, `style.{line_weight, sample_weight,
   marker_size, alpha, mark_color}`, every moved option block, saved-plot
   `variable` scope, intent-store pins, across scistackplot, scistackplotdb,
   scistack-gui (Python + TS), MATLAB generators, tests and docs. ~183
   `y_measure` reads in 33 backend files alone. Each gets a target line.
1. **Spec** — DONE 2026-12-09 (uncommitted). `model/spec.py`: `Slot`,
   `Layer`, `PlotSpec.name/layers`, `display_name`, `plotted_variables`,
   `joined_factor_variables(variable)`; `VariantSet`, `ReferenceLine`,
   `where_check`, `custom.inputs` and every per-layer field removed from
   `PlotSpec`/`StyleOptions`; `OLD_SHAPE_KEYS`/`OLD_STYLE_KEYS` refusal
   (`LegacySpecError`, log `[spec] refused old shape`). New kinds `POINT`,
   `CONNECTED`, `AXIS_LINE`. New `model/slots.py` (`slots_of`, `family_of`,
   `family_problem`, `is_axis_line`, `drawn_layers`). `design.py`
   (`LAYER_FIELDS`, per-layer copy by name), `presets.py` `FIELD_CLASSES`
   (layer template; `style.x_label` now VARIABLE_TEXT since x can name a
   variable), `__init__` exports, `spec_wire.py` (`SlotWire`, `LayerWire`),
   `spec_params.py`. Tests: `scistackplot/tests/test_layers_spec.py` (45
   cases, run through a stub loader until the package imports again).
   **Deferred to S6:** regenerating `api-schema.json` / `api-types.ts`
   (`wire_schema` imports every handler); `api/plot.py` still imports the
   removed `VariantSetParam`.
2. **Loading** — DONE 2026-12-09 (uncommitted). One owner for every
   source: `reduce/layers.py` `build_layer_table(spec, table_for)` (each slot
   narrowed by `variants.narrow_slot`, x–y paired on schema keys with
   broadcast either way via `join_kind` (moved here from
   `scistackplotdb.hierarchy`, which re-exports it), layers stacked into
   `compiled.Y_MEASURE`/`X_MEASURE` + `Layer`; a layer that cannot stack is
   left out with its reason in `LongTable.layer_notes`; `absent` carries
   `Layer` + `__reason` (`no_record` / new `omissions.NOT_RUN`)).
   `BaseSource.layer_table(spec)` memoizes it beside `get_table`, which now
   loads exactly ONE variable (stacking, x join and where check removed from
   both sources; `_stacked_table`, `join_frames`, `joined_levels` deleted).
   `reduce/variants.py` rewritten: `slot_selection` (freeze > slot > default;
   latest = highest ordinal project-wide), `narrow_slot`, `short_label`,
   `selection_mask`; log `[layers] latest <fn> = vN, M location(s) not run
   at it`, `[layers] load …`. `model/compiled.py`: `CompiledSpec` +
   `compile_spec` (what the pipeline reads; lead layer's reduction settings,
   `lead_notes` when another layer differs; layer colours as
   `colors["Layer"]`). Stack groups replace families (user, 2026-12-09:
   `slots.STACK_GROUPS`, `group_problem`). where= check deleted
   (`model/where_check.py`, `where_check_service.py`, `check_targets`, the
   `/plot/where-check-nodes` route, their tests). Tests:
   `tests/test_layer_table.py` (11). **Left for S3:** the per-location latest
   flag (`load.LATEST_COLUMN`, `default_pin`, `default_selection`) still
   exists for its remaining callers.
3. **Readers** — IN PROGRESS (scistackplot library done; scistackplotdb,
   GUI services and scistackstats left). The pipeline reads a
   `CompiledSpec` (`model/compiled.py`): `@takes_compiled`
   (`model/boundary.py`) on every public spec-first function compiles the
   spec AND stacks a variable's own table passed beside it
   (`reduce.layers.ensure_layer_table`, memoised per table so resolve's plan
   cache still hits). The stacked columns are `y` / `x` / `Layer`; axis
   titles name the variables (`variable_text`), exports name them
   (`compiled.export_names`: `plot_data`, `sample_curves`). Per-layer marks:
   `render.base.layer_subsets` + `CompiledSpec.for_layer`; both renderers
   draw POINT/SCATTER/STRIP/REGRESSION as points, LINE/CONNECTED as lines
   (connected = markers; widths from `weights.line_weight`). Kind policy:
   x–y → scatter / connected / regression; one value → point (was
   "scatter"), box with a sample; `XY_NEEDS_X`. Axis lines load in
   `reduce.layers._attach_axis_lines` (every source); `reference.
   attach_references` deleted. Found and fixed on the way (each with a
   test): a filter on a plotted variable was silently ignored — now
   `compile_spec` turns it into a `LayerFilter` on the stack's `y` / `x`
   restricted to the layers plotting it (`ValueFilter.layers`), run with the
   other filters AFTER a cell collapse (a first try applied it as the slot
   loaded, which bounded the raw vectors, not the collapsed value); the
   layer-table memo ignored axis lines; Line→Band re-planned (memo keyed on
   kind, plan key on layer styles: now stack group / data only); a layer's
   `axis` did not round-trip; weights validated on the lead only.
   `PlotSpec.of(variable, kind, x=…, **settings)` and
   `PlotSpec.with_settings(**settings)` for code callers (and the tests).
   Tests: `test_layers_render.py`, `test_slot_variants.py` (replaces the five
   variant-row files), `tests/spec_helpers.py` (`one_layer`,
   `style_settings`) for the 370 migrated test specs.
   **scistackplot suite green (2408 passed, 2026-12-09).** Later fixes, each
   tested: aliases name the stacked axis (`aliases._name_stacked_columns`;
   Labels lists the variables, `_aliasable_measures`); messages and logs say
   the variables (`CompiledSpec.value_text`), never `y`; `with_derived` was
   wrongly behind the boundary (returned a CompiledSpec); an axis line's
   unit is checked against the axis's variables; capabilities'
   `x_measure.current` is the x variable; design diff per layer field
   (`layers[<name>].<field>`, `LAYER_LABELS`); `Layer.axis` written only when
   set or on an axis line; `PlotKind.label` ("density curve"). Removed as
   unreachable: the variant-factor collapse rule (slots narrow to one
   variant), the x–y branches of `overlay_unavailable` / diffbars
   `unavailable` (no x–y kind is an overlay / difference-bar kind).
   **GUI check later:** the sync banner's design-diff paths changed.
   **scistackplotdb green (541 passed, 2026-12-09).** Saved plots are per
   project (`PROJECT_SCOPE`, `unique_plot_name`, `SavedPlotInfo.variables`,
   `list_saved_plots(variable=)` filters); freeze/thaw per SLOT
   (`frozen_code = {layer: {slot: {fn: [hash]}}}` → `Slot.frozen`;
   `newer` entries carry `layer`/`slot`); `load_saved_plot(source=)`
   replaces `table=`/`table_for=`; a damaged row opens EMPTY with a
   `spec` note (no variable to fall back on), a pre-layers row is refused.
   Endpoints: one input per slot named for its variable (`steplength`, not
   `df`); `variant_slot` replaces `variant_set`; `variant_expression(var,
   selection)`. Found and fixed on the way (each tested): thawing imported a
   name that no longer existed so EVERY saved plot reopened on current code
   (now `variants.ordinal_rank`, the one order of versions); an unpinned
   code axis exported the bare variable (every version) — now
   `code_version='latest'` from the stack's `layer_selections`
   (`slot_expression(resolved=)`); a grouping's list pin matched nothing
   (`selection_mask` now does membership); three spellings of a layer
   setting's path → one owner `spec.layer_path` (`layers[<name>].<field>`);
   `joined_factor_variables` had two owners (a PlotSpec method read without
   a call was always truthy, so every export said "grouped by another
   variable") — only `CompiledSpec`'s now; `PlotSpec.of(var, CUSTOM)` made a
   `value` slot that can never render → refused (a plot type's slots are
   its parameters); `apply_preset_to(table=)` fed one table to two
   consumers → `table` is the variable's own (opening on a name), checks go
   through `table_for`. Tests: `test_layers_multivariable.py` replaces
   `test_variant_rows_multivariable.py`.
   **Behaviour to confirm with the user:** a run-options axis (`Run:fn`)
   now opens on its first level in declared order like a parameter, not on
   the per-location latest flag (only code axes default to latest).
4. **Capabilities per layer**: family check, kind availability with reasons
   (needs-sample types), `slot_candidates`.
5. **Figure level default** + one-line control. — DONE 2026-12-09
   (uncommitted). `roles.default_figure_level` (one owner): 1-D/2-D → the
   deepest key, scalar → the key above, one key → whole dataset, text →
   None (count bar). `default_spec` stores the level and NO roles. A kind
   changing the drawn shape moves an untouched level
   (`roles._level_for_kind`, `Assignment.figure_level`, applied by
   `kindTiles.applyTile`); a sample-needing kind goes one key further up.
   Found and fixed: `is_numeric_plot` read the data's shape, so a violin
   over 1-D was sorted as numeric (sessions → panels) — now the drawn shape
   (`effective_shape`); the capability report judged a level-moving kind on
   the suggestion's empty roles (Violin refused from the opening). The
   control is the Figure group's existing "One figure per…" select. Tests:
   `scistackplot/tests/test_default_figure_level.py` (8).
6. **Entry points & saved plots** (table above), `unique_plot_name`.
7. **Exports**: Export code, Add to pipeline, Save data (`Layer` column),
   codegen round trip (`extract_spec`), MATLAB generator if it emits plots.
   Parity tests: `test_plot_type_endpoint.py`, `test_custom_parity`, a
   two-layer x–y endpoint. — DONE 2026-12-09 except one decision:
   `scistackplotdb/tests/test_layers_export_parity.py` RUNS a two-layer x–y
   endpoint and compares its drawn points with the preview's (equal, 24),
   round-trips a multi-layer pinned spec through `extract_spec`, and pins
   Save data's columns (`Layer`, `y` when the layers plot different
   variables, the shared x named `Mass`). MATLAB emits no plots. **Open:**
   scidb `code_version='latest'` is per location; the preview's latest is
   one version project-wide, so after a partial re-run the export draws
   locations the preview left out (user to decide: export the resolved
   ordinal, or a project-wide newest mode in scidb). — DECIDED 2026-12-09:
   export the resolved ordinal (`endpoint.slot_expression`); pinned by
   `test_endpoint.py::test_after_a_partial_rerun_the_export_loads_what_the_preview_drew`.
   Decision 4's duplicate-layer name done the same day
   (`variants.distinguishing_label`, `plot_layer_label`, `uniqueLayerName`
   label argument).
8. **Presets** with the layer template — DONE in the library (2026-12-09):
   template = whole-plot settings + the lead layer's; applied to every layer
   whose slots fit (re-keyed in order onto a plot type's parameters, which
   the template stores as `slot_names`), axis lines untouched; kinds fitted
   per layer by `layer_summary`. `restore_spec` reads layers, refuses the
   pre-layers shape (`spec.refuse_old_shape`), still salvages old role
   names; an empty plot restores empty. Open: `style.x_label` kept TEMPLATE
   (D2), though an x–y layer's x label is variable text.
9. **GUI**: `layers.ts` (`addLayer`, `removeLayer`, `renameLayer`,
   `setSlot`, `setLayerKind`, `setLayerSetting`, `uniqueLayerName`) +
   `layers.test.ts`; the rail; `VariantDagPopup` in one-choice mode per slot;
   design-only mode (StatStudio) and Step by step hide the layer controls and
   keep working on one layer (deferred redesign).
   **DONE 2026-12-09 (uncommitted): tsc clean, 697 frontend tests pass, both
   vite targets and the extension build.** The rail's Data group has a
   Layers section (`PlotStudioControls.LayerRows`: name, variable from
   `plot_slot_candidates`, plot type from the layer's own `kinds`, x when
   the type has one, ⋔ variant in one-choice mode, remove, "+ Add layer");
   the X variable section is gone (x is on each row). Chart / Statistics /
   Appearance read the lead layer (`leadLayer(spec)?.…`); tiles, plot-type
   options and slots, mark colour and mark weights write it
   (`kindTiles.applyTile(…, layer?)`, `plotTypes.withOption/withSlot`,
   `setMarkColor`, `setWeight`). Figure group: panels by layer name, axis
   lines are `axis_line` layers. Saved plots: per project
   (`plot_saved_list({})`, no `variable` on save; `SavedPlotInfo.variables`,
   `NewerVersion.layer/slot`). Variant-pin persistence removed
   (`plot_variant_sets_save`, `variantSetsKey`). Empty figure: per-layer
   "No records" panel (`usePinReport.emptyLayers`); the "adopt a
   combination" buttons and the span banner are gone. Stat marks key on
   `layers` as one design path (Python's `design_paths()`), so a kind change
   re-runs brackets: more re-runs, never stale.
10. **Tests & docs**: e2e `test_plot_layers_journey.py` rewritten (two
    layers, x–y, axis line, remove to empty, save name collision → "(2)",
    Export code); `plot-studio-controls.md`, `plot-layers-and-levels.md`,
    `custom-plot-kinds.md`, `saved-plots.md`, `plot-presets.md`, new
    `plot-layers-and-levels.md` (rewritten in place instead of a new file); `plot-variant-rows.md` archived. Rebuild
    both vite targets.

## Decided (user, 2026-12-09, Stage 1)

- Kinds split so each has fixed slots: **Point** (one value per tick,
  categorical, slot `value`) and **Scatter** (x–y, slots `x`, `y`);
  **Connected scatter** (`connected`, x–y joined in x order) added; Line is
  1-D only. Regression keeps `x`, `y`.
- Every one-variable type's slot is called **`value`**; only x–y types say
  `x` and `y`; a `plot_` function's slots are its data parameters.
- Families (`model/slots.py`): numeric (line, band, scatter, connected,
  regression, histogram, KDE, axis line), categorical (point, strip,
  spaghetti, box, violin, bar, hbar), heatmap alone, custom alone.

## Decided (user, 2026-12-09, rev 4 review)

- Bold rows as proposed: `aggregate`, `show_sample` (+ join/colour/legend),
  `comparison` → layer; `difference_bars`, `stat_marks` → whole plot.
- Default plot name: the layer names joined with " + ".
- **"latest" = ONE code version project-wide**: the newest version of that
  function that produced the variable anywhere. Locations not run at it are
  not drawn and are listed in Not plotted ("not run at <fn> v3"). Owner:
  `reduce/variants.resolve_selection` (one rule; the per-location
  `CodeIsLatest` flag is no longer a slot default). Log
  `[layers] latest <fn> = vN, M locations not run at it`.
- No "any of these" selections; "each of" expansion creates one layer per
  value.
- Default layer name for a duplicate variable: when its variant differs,
  "<variable> · <variant short label>" (the backend's short label, e.g.
  "20 Hz", "v2 code"); " (2)" only when the variant is the same too. The
  short label is computed by the backend (`variants.short_label`) and only
  composed into a name by `uniqueLayerName` at creation; it is stored, so a
  later variant change does not rename the layer.
- Issue 4 below (stable plot id) and Issue 5 (staged commits) accepted.
- **The where= check feature is removed** (user, 2026-12-09: "I don't need that"). A node's `where=` only decides which rows a function runs on and never touches plotting. Kept: the filter chips drawn on function nodes (display only, `WhereChips.tsx`, `graph_builder.where_chips`) and every run route (`where_service`). Removed: clicking a chip / the right-click "Histogram" and "Plot <input> against <variable>" items, `OPEN_WHERE_CHECK_EVENT`, `PlotSpec.where_check`, `model/where_check.py` (`Matching`, `Filter N` factors), `ScidbSource._attach_where_check`, `where_check_service.py`, `WhereCheckSection.tsx` / `whereCheck.ts`, the `where_check` request fields (`plot_describe`, `plotPanel.ts`, `PlotRoot`, `Studio`), and their tests (`test_where_check_open.py`, `scistackplotdb/tests/test_where_check.py`, `whereCheck.test.ts`; the click half of `test_where_chips.py`). `where-in-gui.md` keeps the filters/chips part; the check part moves to `docs/claude/archive/`. Left alone: `scidb.model.filters.filter_report` (core library; now unused by the GUI). Done in S1 (spec field) and S6 (entry point), so the rewrite never ports it.

## Issues found (adversarial review)

1. **What "latest" means under "exactly one variant".** Today the default
   pin is a per-LOCATION flag (`CodeIsLatest`): subject 1 may be at code v3
   and subject 2 still at v2, and both are "latest". That is one choice but
   two code versions in the figure. Either "latest" means one global version
   (locations not rerun at it drop out of the figure, shown in Not plotted),
   or it keeps meaning "each location's newest" and the slot is
   one-variant-per-location. Needs a decision.
2. **Removed features.** A slot cannot select "20 or 50 Hz" any more
   (`VariantSet` lists, "any of these"). Saved figures built that way are
   gone anyway (no migration); "each of" expansion
   (`each-of-variant-expansion.md`) must create one layer per value instead.
3. **All at once = a long red period.** Nothing between Stage 1 and Stage 3
   passes. Mitigation: the Stage 0 inventory is the checklist; each stage
   commits with its own tests green even if others are red, and the end
   state is verified by the full suites plus the e2e journey.
4. **The same variable in two layers** with different variants is now the
   normal way to compare versions; its colour per layer (not per variant
   factor) means the legend reads by layer name, so default names must
   differ visibly: "FilteredEMG" and "FilteredEMG (2)" say nothing about the
   variant. Proposal: when a duplicate's variant differs, default to
   "FilteredEMG · 20 Hz" (the variant's short label) before falling back to
   " (2)".
5. **Plot names project-wide**: Export code and Add to pipeline take their
   function/node name from it, so a rename after Add to pipeline must not
   leave the node pointing at an old name. Check what the generated node
   stores today; if it is the name, give saved plots a stable id.

## Design goal: layer groups (user, 2026-12-09) — NOT in this pass

Several layers can be grouped into ONE presented layer, like grouping objects
in PowerPoint: the rail shows the group (its name, one row), and its component
layers are edited inside it. Built-in compound types become groups: **spaghetti**
= a line with error bars at each tick (mean ± error over the sample) + a Point
layer (y values only, x = the schema-key ticks), presented as one layer named
"spaghetti".

Consequences to keep the current work compatible with:
- A group's components are reduced DIFFERENTLY (summary line vs every record),
  so groups need the deferred **composite figure** step (each layer reduced on
  its own, drawn together). The stack-group rule of this pass is the special
  case "all layers reduce the same way"; it must stay a rule that a composite
  figure can relax, not an assumption baked into the renderers. Today's
  per-layer split (`render.base.layer_subsets`, `CompiledSpec.for_layer`) is
  the piece a composite figure reuses.
- Names: a group has a name in the same namespace as layers (unique per plot).
- Spec shape: likely `Layer.group: str | None` (the group a layer belongs to)
  or a `LayerGroup{name, kind, layers}`; to decide with the composite plan.
- Until then `PlotKind.SPAGHETTI` stays a single built-in kind.

### 2026-12-09 follow-ups (done, uncommitted)

- ⋔ picker greys levels with no records under the slot's other choices
  (`variants.recorded_combinations` → `variant_graph.combinations` →
  `variantCombinations.ts`); replaces the "adopt a combination" buttons.
- Run-options axes default to the options last run, project-wide
  (`variants.current_run_level`, reading scidb's latest flag; scidb's
  `current_run_options` owns "current"). `'latest'` on a run axis resolves
  instead of raising (the ⋔ dropdown's "latest run options" bug). Exports
  name the run options drawn (`endpoint.slot_expression`, function axes).
- Stats questions parked (user: lower priority).
