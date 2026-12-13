# Plot layers and slots: what a plot is, and who owns each part

**Written:** 2026-12-09, after the layers redesign
(`.claude/plan-plot-studio-data-pane-cleanup.md`). This doc covers the **data
model**: layers, slots, variants, the lead layer, names, and how one spec
becomes one table and then an export. How the plot *level*, panels and axis
lines arrange that table into figures is in
[plot-layers-and-levels.md](plot-layers-and-levels.md). The rail's controls are
mapped in [plot-studio-controls.md](plot-studio-controls.md).

Superseded by this doc: [plot-variant-rows.md](plot-variant-rows.md) and
[variant-row-selection.md](variant-row-selection.md) (kept for history).

## The model in one paragraph

A plot (`PlotSpec`) is a **name** plus a list of named **layers** (`Layer`).
There is no "main variable". A layer's plot type (`kind`) fixes its **slots**:
`value` for a one-variable type, `x` and `y` for an x–y type, and one slot per
data parameter for a user's `plot_` function. Each slot (`Slot`) names **one
variable** and draws **exactly one variant** of it. To compare two filter
settings or two code versions, you add two layers. Layers that stack (same
stack group) and reduce alike (same Summary, statistics, options) form a
**reduction group** and share one stacked table; layers in different groups
are reduced apart and **overlaid** (`reduce.compose`, 2026-12-10). The first
drawn layer is the **lead**: its group's fan-out is the plot's. Axis lines are
layers too (`kind = axis_line`), drawn across another layer's axis and never as
marks.

```
PlotSpec(name="Gait", layers=[
    Layer("Raw",      LINE, slots={"value": Slot("RawEMG")}),
    Layer("Filtered", LINE, slots={"value": Slot("FilteredEMG", variant={"bandpass.low_hz": "20"})}),
    Layer("Peak",     AXIS_LINE, slots={"value": Slot("PeakTime")}, axis="x"),
])
```

## Owners

| Concept | Owner | Consumers |
|---|---|---|
| The spec shape (`Slot`, `Layer`, `PlotSpec.name/layers`), refusing the pre-layers shape | `scistackplot/model/spec.py` (`refuse_old_shape`, `LegacySpecError`) | everything; the wire model `scistack_gui/api/spec_wire.py` mirrors it field for field (`test_spec_wire.py`) |
| Which layers are part of the figure (`Layer.visible`, the Layers list's checkbox) | `scistackplot/model/slots.py` `shown_layers` (the ONE reader; `drawn_layers` and `group_problem` go through it); `compiled.compile_spec` drops hidden layers first (`shown_spec`) | everything compiled; `CompiledSpec.hidden` + `.source` (the rail's rows, the export's comment) |
| Draw order = the layer list's order | `scistackplot/render/base.py` `draw_units` | both renderers (`mpl._stack_above` sets z; plotly's trace order) |
| A kind's slots, its stack group, "is this an axis line" | `scistackplot/model/slots.py` (`slots_of`, `STACK_GROUPS`, `group_problem`, `drawn_layers`) | loading, capabilities, codegen, GUI (via `capabilities.layers[].kinds[].slots`) |
| Which ONE variant a slot draws | `scistackplot/reduce/variants.py` `slot_selection` (frozen > slot > default) | `narrow_slot`, the canvas popup's default (`plot_service.default_variant`), the location picker |
| Rows of a slot, and what was not run at it | `variants.narrow_slot` / `narrowed_table` | `reduce/layers.py`, scistackstats `tables.dv_table` |
| One table per reduction group (x join, stacking, `Layer` factor, axis-line values); the lead group's returned, the others in `LongTable.overlays` | `scistackplot/reduce/layers.py` `build_layer_table` (memoised by `BaseSource.layer_table`, keyed by each layer's group) | resolve, capabilities, Save data, export |
| What the pipeline reads (the lead group's settings, layer colours, filters on plotted variables) | `scistackplot/model/compiled.py` `compile_spec` → `CompiledSpec` (the lead group's; the others in `CompiledSpec.overlays`); `@takes_compiled` at every public spec-first function | reduce, render, codegen, stats |
| Which layers are reduced together | `compiled.reduction_groups` (same stack group AND equal `REDUCTION_FIELDS`; a layer joins the first group it fits) | compile, `build_layer_table`, the source's table cache key, `layer_summary` (`group`) |
| Overlaying the groups' figures (figures by key, panels by facet values; shared grid, y range, x order, colour order, axis titles) | `scistackplot/reduce/compose.py` | `resolve` / `resolve_one` (only when `overlays` is non-empty); renderers via `render.base.panel_parts` |
| The lead layer and its variable | `compiled.lead_layer` / `lead_variable` (TS mirror for display: `layers.ts leadLayer`) | stats seed, saved-plot fallback, the rail |
| A layer's notes (left out, locations not run at its variant) | `LongTable.layer_notes` (every group's, merged onto the lead table) | `capability.layer_summary` → the Layers rows |
| The per-layer capability report | `scistackplot/model/capability.py` `layer_summary` (`capabilities.layers`) | `useCombines.layerRows` |
| What a slot may be filled with | `scistack_gui/services/plot_service.py` `slot_candidates` (`/plot/slot-candidates`) | the Layers row's variable and x selects |
| Editing layers (add, remove, rename, kind, slot, setting) | `frontend/.../PlotStudio/layers.ts` (pure), dispatched through `plotSpecReducer` | the rail, `kindTiles.applyTile`, `plotTypes.withSlot` |
| A layer's name being unique in its plot | `layers.ts uniqueLayerName` (the backend only refuses a duplicate) | `addLayer`, `renameLayer` |
| A plot's name being unique in the project | `scistackplotdb/saved.py unique_plot_name` | saved plots, export / Add to pipeline names |
| The level a fresh plot opens on | `scistackplot/model/roles.py default_figure_level` (Stage 5) | `default_spec`, `roles_for_kind` |

## Slots and kinds

| Kind | Slots | Stack group |
|---|---|---|
| line, band | `value` | 1-D over time |
| scatter, connected, regression | `x`, `y` | x–y |
| point, strip, spaghetti | `value` | categorical, every record |
| bar, hbar | `value` | categorical, a mean per tick |
| box, violin, histogram, kde, heatmap | `value` | each its own |
| custom (`plot_` function) | its data parameters | its own |
| axis_line | `value` | drawn across the 1-D or x–y groups only |

Within a stack group each layer picks its own mark: a scatter beside a
regression, or a line beside a band. A layer of another stack group, or one
that reduces differently (another Summary, statistic or option), starts its own
**reduction group** and is overlaid (next section). Only an axis line with no
numeric axis to cross is still refused (`group_problem`). Changing a kind
re-keys the slots: the value/y variable moves onto the new type's value/y slot
(`layers.setLayerKind`).

## Reduction groups and compose (2026-12-10)

Plan: `.claude/plan-plot-per-layer-reduction.md`. Stacking is kept wherever it
can be, because it is a feature: two box layers dodge on one categorical axis,
and "Filtered relative to Raw" is a comparison, only in one table. So the unit
of reduction is the group, not the layer:

1. `reduction_groups(spec)` partitions the drawn layers. One group: everything
   below is skipped and the plot is exactly what it was before
   (`scistackplotdb/tests/test_one_layer_golden.py` pins one-layer plots).
2. `compile_spec` compiles group 0 as THE spec (every `@takes_compiled`
   consumer keeps one consistent spec + table) and the others into
   `overlays`. Each group's `source` is the whole plot; `composed=True` makes
   its one-level `Layer` factor colour its marks; `all_layers` lets panel
   assignment name panels over the whole plot.
3. `build_layer_table` builds one stacked table per group
   (`LongTable.overlays`; an overlay group that cannot load is `None`, its
   reasons in `layer_notes`). Axis lines ride on group 0's table.
4. `resolve` resolves each group on its own and `compose` overlays them:
   - **figures** follow the lead group's fan-out; another group's figure joins
     every lead figure whose key agrees on the keys both carry (a coarser group
     is drawn in every figure it covers);
   - **panels** match on facet values (including `Panel`); a panel matching
     none is added and the grid re-laid (`_assign_grid`);
   - each composed `Panel.parts` holds the groups' own `(Panel, figure)`, lead
     first (drawn lowest); `Panel.layers` reads them per layer;
   - shared: each panel's y range (the union), the categorical x order, the
     colour order (copied onto every part, so a level's palette colour is its
     position in the WHOLE figure), the axis titles (joined).
5. `resolve_one` builds the lead figure, then only the agreeing figures of
   each other group (`_figures_agreeing`).
6. The renderers draw each part with their ordinary per-panel code
   (`render.base.panel_parts`).

**Panels (decision D1, 2026-12-10):** a layer with no `panel` is drawn ON TOP
of the first drawn layer; its own name is a panel of its own; another name
shares that layer's (`panel_assignment.anchor_of`). With every layer in one
panel there is no `Panel` factor at all. Before 2026-12-10 no `panel` meant a
panel of its own.

**Exports (Stage 6):** Save data writes every group's rows, told apart by
`Layer` (`plot_data`; a group that cannot be saved, e.g. 1-D, is left out
with `[plot-data] group <i> [...] not written: <why>`). Export code draws the
LEAD group only and names the other layers in a `# NOT DRAWN by this code`
comment and a `[codegen]` WARN (`codegen._not_exported_note`); one helper
per layer is deferred.

**What can go on top of what (Stage 7):** `slots.axis_scales(kind)` says what
a type's x and y measure (numeric, categorical, count, density; None for a
heatmap or plot_ function, which fills its panel alone);
`slots.scale_problem(kind, under)` is the ONE answer to "can this be drawn on
top of that", read by `panel_assignment.panel_conflicts` (a refused share is
kept in its own panel, logged `[panel_conflict]`), by
`capabilities.add_layer` (the "+ Add layer" types, D1) and by
`capabilities.layers[].kinds[].on_top` (a row's type select).
`panel_report` judges the WHOLE plot's layers (`CompiledSpec.all_layers`):
found 2026-12-10, it had judged only the lead group's.

## A layer with no variable yet (2026-12-10)

"+ Add layer…" adds the layer **at once** (user, 2026-12-10): it is in the
Layers list, selected, and the Layer pane shows every setting at its default.
Its inputs are empty, each a **+ Variable Variant** button that opens the
canvas picker (`VariantDagPopup`, variable first). Cancel leaves the layer
there, still empty. Before, choosing a type opened the picker and nothing
existed until Apply.

An empty slot is an **absent** slot (`slots: {}`); `Slot.from_dict` still
refuses a slot naming no variable.

| Concept | Owner | Consumers |
|---|---|---|
| Is a layer part of the figure (shown AND has a variable) | `slots.shown_layers`, with `slots.is_filled` (the value / y slot is filled; a `plot_` function's layer always counts) | `compile_spec` (drops it, names it in `CompiledSpec.hidden`), `PlotSpec.is_empty`, everything compiled. TS mirror for display: `layers.ts isFilled`, `leadLayer` |
| What the rail shows for it | `capability.layer_summary` (`filled: False`, note `NO_VARIABLE_YET`); on a plot that draws nothing, `capability._undrawn_layer_entries` | the Layers row's "no variable" tag, the Layer pane |
| A type's inputs and style settings before the layer's own report arrives | `capabilities.add_layer[].slots` / `.style` (`slots.slots_of`, `slots.style_settings`) | `LayerSettings` (`ofType`) |
| Adding it, filling an input | `layers.ts emptyLayer`, `fillSlot`; `useCombines.startAddLayer`, `fillLayerInput` | the "+ Add layer…" select, the input buttons |

Rules:

- **Name.** A new layer is named after its type ("Line", "Line (2)"). Its
  first variable renames it (`fillSlot`: "KneeAngle", or "KneeAngle ·
  low_hz=50" from `plot_layer_label` for a second layer of one variable), unless
  the user renamed it first. The selection follows the rename
  (`fillLayerInput`'s `follow`).
- **The plot's first variable** brings its default figure (`plot_describe` →
  `roles.default_spec`: roles, grouping, colour), with the default layer's
  settings under the layer's own. Later layers change nothing figure-wide.
- **x–y types** have two empty buttons. A y alone keeps the existing message
  (`roles.XY_NEEDS_X`); an x alone does not fill the layer.
- **A plot of only empty (or hidden) layers** is an empty plot: no figures, "No
  data in this figure". `PlotSpec.is_empty` reads `shown_layers` as written,
  not only compiled, because the GUI asks it before loading
  (`plot_service._load`); until 2026-12-10 an all-hidden plot failed with "This
  plot has no layer to draw yet".
- **Saved** with the plot and reopened still empty. Export code names it as
  not drawn, as it does a hidden layer.
- **Axis lines** are unchanged: picked from the list, never empty.
- The type-less "+ Add layer" button (no type list yet) still opens the picker
  directly (`addLayerFromPicker`).

Tests: `scistackplot/tests/test_layer_visibility.py` (the last section),
`layers.test.ts`, `scistack-gui/tests/test_plot_saved.py`, and in a browser
`tests/e2e/test_plot_layers_journey.py::test_add_layer_adds_an_empty_layer_at_once`
(reads the DOM at each step).

## Blank layers, column selection, key order (2026-12-12)

Levels-first plan (`.claude/plan-plot-studio-levels-first-rail.md`).

**A blank layer** has no `kind` (`Layer.kind is None`). It is in the list,
is never filled (`slots.is_filled`), and draws nothing. Its first variable
brings a type: `roles.default_layer_kind(table, measure, lead_kind)` gives
the first shown layer's type when the variable's shape can be drawn by it
(`capability.kinds_for_shape`), else the variable's own default; never a
band, an axis line or a `plot_` function. The GUI asks through
`plot_layer_label`, which returns `{label, kind, slots}`.

**An axis line is a plot type.** `capability.axis_line_entry` adds one
"Axis line (event marker)" entry to every layer's `kinds`, available when
the layer is not the first shown one, the first has a numeric axis, and the
variable is one number or a short list per record.

**`Slot.columns`** (a tuple of names, None = all) is which columns of a
table-valued variable the slot draws: the plot's twin of `Var[[...]]`.
`reduce.layers.select_columns` is its one reader. It keeps the rows of the
selected field-factor levels, narrows that factor's levels (no empty panel)
and re-reads the value's shape from the rows kept. A missing name is left
out with a note; none left raises, listing the columns; a single-column
variable ignores it with a note. Struct fields are named `column.field`,
as the catalog lists them. Log: `[columns] Var: 2 of 3 column(s) [...]`.
Tests: `scistackplotdb/tests/test_slot_columns.py`.

**`PlotSpec.key_order`** is the plot's own order of the schema keys.
`levels.ordered_keys` is the rule (named keys first, the rest as they
were); `reduce.layers.reorder_keys` applies it once to the stacked table
(schema levels, each key's depth, the factor order), so levels, roles, the
fan-out and the exported `for_each` keys all follow. It is in the layer
table's cache key. Log: `[key_order] plot uses [...] (default [...])`.
Tests: `scistackplot/tests/test_key_order.py`,
`scistackplotdb/tests/test_levels_first.py` (export parity).

**Grouping variables and layers in the same order (2026-12-12,
`.claude/plan-plot-grouping-variables-as-keys.md`).** `key_order` may name
a recorded variable joined in to group by (`PlotSpec.factor_variables`, by
its factor name) and `Layer`.

- `reduce.layers.nesting(table)` is the default order: schema keys as the
  dataset has them, each joined variable just above the deepest key it is
  recorded at. `reorder_keys` gives every nesting factor a depth equal to
  its position, so a variable is a level, a figure level and something to
  average under, exactly like a key. `schema_levels` stays schema keys only.
- `capability.level_lists` lists variables in `figure_levels`,
  `mark_levels`, `key_order` (each entry has `kind`) and returns `nesting`,
  the rail's rows: key / variable / layers.
- The `Layer` factor (2+ layers in one reduction group) is innermost unless
  `key_order` names it: then `spec._with_layers_placed` (called by
  `PlotSpec.ordered_groups`, the one owner of grouping order) puts the
  groupings listed after it inside each layer's cluster. `LAYER_FACTOR` is
  owned by `model.spec`.
- `endpoint_iterate_keys` refuses a fan-out over a joined variable with the
  reason (`for_each` iterates schema keys only). Before 2026-12-12 it wrote
  `Variable=[]` into the call.
- Tests: `scistackplotdb/tests/test_grouping_variables_as_keys.py`,
  `scistackplot/tests/test_layers_in_the_order.py`, and the last two
  journeys of `scistack-gui/tests/e2e/test_plot_levels_first_journey.py`.

## Hidden layers and draw order (2026-12-10)

Plan: `.claude/plan-plot-studio-three-section-rail.md`, Stage 1.

**Hidden = not there.** `Layer.visible = False` (written to `to_dict` only
when False) keeps every setting, and `compile_spec` drops the layer before
anything is compiled: it is not loaded (a hidden layer naming a missing
variable is harmless), not in the `Layer` factor, legend, axis titles, Save
data or exported code (the export says `# hidden in the preview, so not drawn
here: layer(s) …`; the spec in its docstring still holds the layer, hidden).
`CompiledSpec.source` is the ORIGINAL spec, hidden layers included (the
rail's rows: `capabilities.layers[].visible`); `CompiledSpec.layers` never
holds one. Consequences:

- The **lead** is the first SHOWN drawn layer. Hiding the first layer makes
  the next one the lead (its fan-out, kind and axes are the plot's). Logged:
  `[layers] N shown, M hidden: [...]; lead=<name> (the first layer '<x>' is hidden)`.
- A shown layer whose panel anchor is hidden takes the anchor's own placement
  (`compiled.shown_spec`), never "There is no layer called …".
- Presets never copy `visible` (the target's own arrangement); for the
  design/stats sync it is display.
- A raw-spec reader that means "what is plotted" must go through
  `slots.shown_layers` / `drawn_layers`, never `spec.layers` (which also
  serves saving, renaming and the rail).

**Draw order is list order**: the top of the list is drawn first (lowest),
the last layer is on top. `render.base.draw_units(panel, figure)` returns a
panel's draw units in that order: one per layer when a group's layers draw
differently (`layer_subsets`), else the whole reduction group at its first
layer. Before it, groups were drawn one after another ([Line A, Scatter B,
Line C] drew C under B). matplotlib draws by artist type first (a scatter
under every line), so with 2+ units `mpl._stack_above` lifts each unit's
artists to `LAYER_Z_BASE + rank * LAYER_Z_STEP` (2.0 + 0.001 per place: above
the grid, under the sample overlay at 3). A panel of one unit is untouched,
so one-layer plots draw exactly as before. Known gaps: layers that draw alike
in one group are one unit (interleaved by colour); plotly still puts bars
under scatters; exported code does not set z. Log (DEBUG): `[marks] draw
order (first is lowest): [...]`. Tests: `scistackplot/tests/
test_layer_visibility.py`, `test_layer_order.py`, and the hidden-layer tests
in `scistackplotdb/tests/test_layers_multivariable.py`.

## Event lines: an axis line from a 1-D vector (2026-12-10, Stage 5)

An axis line's variable may be one number per record (one line) or a 1-D
list per record, its elements EVENT positions (heel strikes at 1.2, 2.3, 3.5
s): one line per element, in its record's trace colour, never averaged. The
accepted shapes are `slots.AXIS_LINE_SHAPES` (the one owner; the loader
`reduce.layers._attach_axis_lines` and the GUI's
`plot_service.slot_candidates` read it). `reference.join_reference(vector=True)`
puts each record's float array in its rows' cell (a `1d` measure);
`reference.reference_marks` emits one `ReferenceMark` per element. **At most
`slots.MAX_EVENT_LINES` = 1000 values per record** (100 from 2026-12-10 to
2026-12-12; raised because a 6-minute walk holds several hundred heel strikes
per trial): a TRACE picked as an axis line (RawEMG, ~13k samples) drew
130,120 lines and took 535 s. Over the cap `_attach_axis_lines` draws
nothing, with the layer note "… holds up to N values per record; event lines
draw at most 1000 per record. To draw it as a trace, add it as a Line
layer." and the WARN `[layers] axis line <name> not drawn: …`. Separately,
every render logs `[marks] <layer>: N line(s) in P panel(s)` (DEBUG) and
WARNs a layer over `render.base.MANY_LINES_WARN` = 100 lines in one figure.
Under a Summary there is no record trace to draw on, so `reference_problem`
refuses with `reference.EVENTS_AVERAGED` (logged `[reference] <var> not
drawn: …`, and in `capabilities.references[].problem`). Tests:
`scistackplot/tests/test_event_lines.py`, workflow 2 of
`scistackplotdb/tests/test_layers_compose.py`.

## Axis lines: columns, finer variables, a colour of their own (2026-12-12)

Plan `.claude/plan-axis-line-columns-events-colour.md`, stages 0-3. The
user's figure: `FilteredEMG` per trial as a line, `SegmentedEMG.startHSidx`
(one heel strike per CYCLE record, in a table that also holds traces and a
text column `Side`) as vertical lines, L one colour and R another. All of it
is `_attach_axis_lines`; tests `scistackplot/tests/
test_axis_line_columns_events_colour.py`.

- **Columns.** An axis line reads its slot's column selection
  (`select_columns`, still the one reader of `Slot.columns`). Before, it
  loaded every column and took the first. More than one column left is
  refused by name: "… has N columns (…). Pick the one holding the line
  positions under Columns."
- **A finer variable.** When the variable has schema keys the rows it is
  drawn on do not (`cycle` under `trial`), `_gather_events` collects every
  record's value(s) into ONE float array per row, so each record draws a
  line. It is then the 1-D event case: capped after the gather, refused
  under a Summary. Before, `join_reference` kept the first record per row
  without a word; it now WARNs `[reference] <var>: N of M record(s)
  dropped, …` if a caller ever hands it more than one row per location.
- **Colour by** (`Layer.colour_by`; `slots.colour_by_of` is the one
  reader): a schema key's name, or a `FactorVariable` (a column of the
  line's own variable, or another variable at one variant). The loader asks
  the source for the variable WITH that grouping (`table_for(variable,
  [grouping])`, the Group by join), and writes each event's label into
  `reference.colour_column(variable)` (`<variable>__colour`, a tuple
  parallel to the positions; not a factor, not a measure). A coloured line
  is always gathered, so it is an event line even at one value per record.
  `reference_marks` then gives each `ReferenceMark` its own `color_level`
  and `color_factor`, once per location however many traces share the panel.
- **Which colour.** `reference.reference_colours` decides once per resolve,
  over the whole table: a pin under `Variable.Column` or the factor's name
  (`PlotSpec.colors` over the project's `[colors]`) wins, else the palette
  at the level's position, levels sorted as text.
  `ResolvedPlot.reference_colors` carries it; `render.base.reference_color`
  and `reference_legend` (entries "Side: L", "Side: R", which also turn the
  legend on) are its readers, in both renderers.
- **Not done:** drawn layers are still painted by `PlotSpec.color`
  (`.claude/plan-layer-group-by-and-colour-by.md`); exported code still
  omits axis lines.

Log lines: `[layers] axis line <name>: columns=… -> N row(s) of <measure>,
colour by …` (DEBUG), `[layers] axis line <name>: gathered N record(s) per
[...] into up to K event(s) per [...]`, `[layers] axis line <name> not
coloured by <label>: …` (WARN), `[reference] <var> coloured by <factor>:
{level: colour}` (DEBUG).

Log lines: `[compose] group <i> [...]: N figure(s), M panel(s), R row(s)`,
`[compose] figure <label>: P panel(s) (A added), layers [...]`,
`[compose] group <i> has no figure at <label>` (WARN), `[layers] N reduction
group(s): [...]`.

## Variants: one per slot

`Slot.variant` maps a variable's variant axes (`bandpass.low_hz`,
`Code:bandpass`, `Run:loader`) to one level each. The rule, per axis, lives in
`slot_selection`:

1. a reopened saved plot's `frozen` version, unless the slot is
   `follow_latest`;
2. the slot's own value (`"latest"` is allowed on a code or run-options axis);
3. otherwise the default: a **code or run-options axis takes "latest"**, and
   a parameter axis takes its **first level in declared order**.

**Latest run options** (`Run:<fn>`, decided 2026-12-09) are the options the
function was most recently run under, project-wide (`variants.current_run_level`).
The plot does not judge this itself. scidb owns "current"
(`provenance.query.current_run_options`): a record built under options its
function has since been re-run away from is never flagged latest, at any
location. So the latest run options are simply the level the table's
latest-flagged records carry. Run options have no order of their own
(`distribute=true` is not "newer" than `distribute=false`), so "first level"
would open on whichever set sorts first, often the stale run. With no flag to
read, it falls back to the first level with a warning (`[layers] Run:<fn>: no
current record says …`). Before 2026-12-09 the ⋔ dropdown's "latest run
options" sent `'latest'`, which `slot_selection` refused ("is not a code
version"); it now resolves as above.

**"latest" is one code version project-wide**: the newest version of that
function that produced the variable anywhere. A location never re-run at it is
**not drawn** from an older version. It is listed under Not plotted, with the
log line `[layers] latest <fn> = vN, M location(s) not run at it`. This replaced
the per-location "is latest" flag, which silently mixed code versions in one
figure.

> **Not the same as scidb's `code_version="latest"`**, which keeps each
> location's own newest record (`scidb/model/variant.py LATEST_VERSION`). The
> two agree whenever every location has been re-run, and differ after a partial
> re-run. So exports never write `"latest"`: they write the version the
> preview drew (decided 2026-12-09; see Exports).

A value naming a level the table doesn't have is kept as given. The layer then
draws nothing and says why, instead of quietly drawing another variant.

## From spec to table, in order

1. **Compile** (`compile_spec`, idempotent). This takes the lead layer's
   reduction settings (`REDUCTION_FIELDS`: aggregate, cell statistic,
   comparison…), collects the layer colours into `colors["Layer"]`, and turns a
   filter on a plotted variable into a `LayerFilter` on the stacked `y`/`x` for
   just the layers plotting it.
2. **Load each slot** through the source (`table_for(variable, groups)`), and
   **narrow** it to its variant (`narrow_slot`). The variant columns are dropped,
   since one variant is not a factor any more.
3. **Pair x and y** for an x–y layer on the shared schema keys (`join_kind`). A
   coarser side broadcasts onto the finer one: a subject-level `Mass` lands on
   every trial.
4. **Stack** the layers into `y` / `x` plus the `Layer` factor. A layer that
   can't stack (another group, another shape, other schema levels) is left out
   with its reason in `layer_notes`.
5. **Attach axis-line values** (`_attach_axis_lines`). With a level set, add
   `Panel` (`panel_assignment`).
6. From here on it's one table: roles, reduction, resolve and render, as in
   [plot-layers-and-levels.md](plot-layers-and-levels.md).

## Opening a plot (Stage 5)

Opening on a variable means an empty plot plus one layer. `default_spec(table,
variable)` gives one layer named after the variable, its default variant, the
default kind for its shape, and a **plot level** rather than explicit roles:

| The variable holds | `figure_level` | So the figure is |
|---|---|---|
| 1-D / 2-D | its deepest key | one record per figure (the cheap opening, 2026-09-13) |
| one value per record | the key above its deepest | its records side by side on x, one figure per parent |
| one value, one key (or none) | whole dataset | everything in one figure |
| text | none (`categorical_assignment`) | its count bar |

`spec.roles` stays empty, because the level derives every key's role
(`figure_level_roles`). The Figure group therefore shows "One figure per …" from
the first render, and a fresh plot is the same kind of spec as one where the
user set a level.

Picking a kind that changes the drawn shape (Violin on a 1-D plot) moves an
**untouched** level to that kind's default (`roles._level_for_kind`). The
suggestion travels on the kind tile (`assignment.figure_level`), and
`kindTiles.applyTile` applies it in the same click. A sample-needing kind goes
one key further up, so one key is x and the next is averaged into each mark.
The level counts as untouched when no role has been set by hand and the level is
still the default for the current shape. A level or role the user chose is never
moved.

`is_numeric_plot` reads the **drawn** shape (`cell.effective_shape`). A violin
over a 1-D measure is collapsed to one value per record first, so it is sorted
as a categorical figure. Fixed 2026-12-09: before, its sessions became panels.

Opening from ▦ Data overrides the level (`layers.ts openedAtFigure`). Adding
the first layer to an empty plot asks `plot_describe(variable)`, so the default
has one owner.

## Names

| | Layer name | Plot name |
|---|---|---|
| Unique in | its plot | the project |
| Default | the variable | the layer names joined with " + " |
| Duplicate | " (2)", " (3)" (`uniqueLayerName`) | " (2)" on save (`unique_plot_name`) |
| Shown in | legend (2+ layers), Colours rows, Panel "With …", the `Layer` column of Save data, comments in exported code | tab title, Saved plots rail, exported function / node name |

Every rename goes through `renameLayer`, which carries the panel anchors and
the `colors.Layer` entry with it.

**Another layer of a variable already drawn** is named by what differs in its
variant: "FilteredEMG · low_hz=50", or "FilteredEMG · bandpass v1". The words
come from the backend: `plot_layer_label` → `variants.distinguishing_label`,
which is `short_label` over only the axes where the new slot resolves
differently from the variable's existing slots. `uniqueLayerName(spec, base,
label)` composes them into the name. When nothing differs, or that name is
taken, the name falls back to " (2)". The name is composed once, at creation,
so changing the variant later never renames the layer. A name the user typed
in the picker is kept as typed. Log: `[layers] label for another <var> at
<variant>: '<label>'`.

## The GUI's Layers section

- Rows come from `capabilities.layers` (`layer_summary`) through
  `useCombines.layerRows`. Each row has its name, its value/y variable, its kind
  (only `kinds` this layer may use, each with a reason), its x when the type has
  one, ⋔ to choose the variant (`VariantDagPopup oneChoice`: one level per
  axis), ✕, and its notes.
- The candidates for each select come from `plot_slot_candidates` (log
  `[layers] slot candidates for <layer>.<slot> (<rule>): N offered, M rejected`):
  - `x` → what joins with the layer's y (`joinable_with`);
  - the lead layer, or an empty plot → every plottable variable;
  - another layer → what stacks with the lead's variable (`stackable_report`);
  - an axis line → scalar or 1-D variables (`slots.AXIS_LINE_SHAPES`).
- "+ Add layer" opens the picker on what the plot may take next (`addable`).
- **The ⋔ picker greys a level that has no records** with the slot's other
  choices (a parameter checkbox, an unmapped level, or a version in a
  function's dropdown, marked "(no records with your other choices)"). It
  stays clickable, so you can pick it and then change another axis. The
  combinations come with the graph: `variant_graph.combinations` ←
  `variants.recorded_combinations` (the one owner, over the payload-free
  `variant_table`). The question is asked in `variantCombinations.ts`
  (`effectiveChoice`, `levelHasRecords`). This replaced the old empty-figure
  "adopt a combination" buttons (decided 2026-12-09), so there is one place
  to choose a variant. Only in one-choice mode (a slot); unknown combinations
  (CSV) grey nothing.
- Settings with no layer selector (Chart, Statistics, Appearance) read and
  write the **lead** layer (`leadLayer(spec)?.…`, `setLeadSetting`). A layer
  whose settings then differ from the lead's is reduced in its own group, so
  nothing is silently overridden (the old "follows the lead" note is gone).
- An empty figure lists each layer with no records, with its notes
  (`usePinReport.emptyLayers`).

## Saved plots, presets, stats

- **Saved plots** are per project (`PROJECT_SCOPE`), listed with every variable
  a slot draws (`SavedPlotInfo.variables`). Code is frozen per slot (`frozen_code
  = {layer: {slot: {fn: [hash]}}}` → `Slot.frozen`). See
  [saved-plots.md](saved-plots.md).
- **Presets**: the template is the whole-plot settings plus the lead layer's.
  Applied, it lands on every layer whose slots fit; axis lines are left alone.
- **Stats** analyse each DV on its own table (`scistackstats/tables.py
  dv_table`). In pinned mode that is the figure's slot variant for that variable
  (`slot_for`), or the default; a sweep keeps every variant.

## Exports (Stage 7)

- **Export code / Add to pipeline**: one `for_each` input per distinct
  (variable, variant) slot (`codegen.slot_inputs`). A slot that pins a variant
  is wrapped in `Variant(...)`. A code or run-options axis left unpinned, or
  pinned to "latest", is written as **the level the preview drew**. scidb
  has no "latest" run options, so `run_options='distribute=true'` is written
  by name. For code that is the version
  (`Variant(X, fn='bandpass', code_version='v2')`, from
  `LongTable.layer_selections` or `endpoint.resolved_from_tables`; the one
  rule is `endpoint.slot_expression`). The export then loads exactly the
  preview's locations even after a partial re-run. The cost is that it stays
  on v2 after later re-runs; re-export to move it. Only a code axis with no
  known version falls back to `code_version='latest'`, with a warning
  (`[endpoint] … no drawn version known`). The function rebuilds the stack (`_layer_preamble`):
  each input renamed to `y` / `x`, x merged on the shared keys, `Layer`
  assigned. The spec rides in the docstring, and `extract_spec` gives it back.
- **Save data**: one row per drawn record with the `Layer` column. The stacked
  value column is named after its variable when every layer plots the same one,
  and stays `y` when they differ (`compiled.export_names`).
- Parity is checked by **running** the generated function and comparing the
  points it draws with the preview's (`scistackplotdb/tests/
  test_layers_export_parity.py`), never by reading the text alone.

## Diagnosing

| Symptom | Look at |
|---|---|
| A level is greyed in ⋔ though you ran it | `[plot] variant_graph(…): … N recorded combination(s)`; greyed means "not with your OTHER choices", so change those first |
| A layer draws nothing | its row's notes; `grep "\[layers\]" scistack.log` (`latest … not run at it`, `load …`); the variant chosen on ⋔ |
| A layer was left out | `layer_notes` text on the row: another shape or schema level than its group's first layer (an axis line: `group_problem`) |
| A variable is missing from a row's select | `[layers] slot candidates …` line: which rule ran, and how many were rejected |
| Two layers are not dodged / not compared | they are in different reduction groups (`capabilities.layers[].group`); a differing setting (Summary, statistic, option) splits them |
| A group draws nothing in a figure | `[compose] group <i> has no figure at …`: its fan-out keys disagree with the lead's |
| A fresh plot opens on the wrong number of figures | `[layers] default plot for <var>: … figure level=…`; `default_figure_level` |
| Clicking Violin did not move the level | `[figure_level] … untouched default level … moves to …` (debug). A role set by hand or a chosen level blocks it, by design |
| A saved plot will not open | "before plots were made of layers" = a pre-layers row (refused, re-create it) |
| Export draws more or fewer locations than the preview | the exported `code_version='vN'` vs the preview's current latest: re-run since export? Re-export. A `code_version='latest'` in the export means no version was known (`[endpoint] … no drawn version known` warning) |
| A new layer is named " (2)" not "· low_hz=50" | `[layers] label for another …` — an empty label means its variant resolves the same as an existing layer's |

## Tests that pin this

- `scistackplot/tests/`: `test_layers_spec.py`, `test_layer_table.py`,
  `test_layers_render.py`, `test_slot_variants.py`,
  `test_default_figure_level.py`, `test_layer_colors.py`.
- `scistackplotdb/tests/`: `test_layers_multivariable.py`,
  `test_layers_export_parity.py`, `test_endpoint.py`
  (`test_after_a_partial_rerun_the_export_loads_what_the_preview_drew`),
  `test_saved_plots.py`,
  `test_saved_plot_versions.py`.
- `scistackstats/tests/test_sweep.py` (a pinned DV is analysed at its slot's
  variant).
- `scistack-gui/tests/`: `test_plot_service.py` (`slot_candidates`),
  `test_plot_saved.py`, `test_spec_wire.py`; frontend `layers.test.ts`,
  `plotSpecReducer.test.ts`, `kindTiles.test.ts`; e2e
  `test_plot_layers_journey.py`.

## Shaded regions: an axis line with `Layer.span` (2026-12-12)

Plan `.claude/plan-layer-group-by-and-colour-by.md`, stage 4g. An axis-line
layer draws SHADED REGIONS across the axis instead of lines when its
`span` is set ("Draw as" in the rail):

| `span` | A record's value is | Drawn |
|---|---|---|
| `"mask"` | one true / false (non-zero / zero) value per sample | each run of true, from half a sample before to half a sample after |
| `"pairs"` | `start, end, start, end, …` (or N x 2) | each pair |

`reduce.reference.spans_of` is the one reader; `reduce.layers
._attach_axis_lines` converts each record's value with it before anything
else, so everything downstream (finer-record gathering, the join, the
1000-value cap) sees flat `start, end` pairs. `reference._span_marks` makes
one `ReferenceMark(span=True, low, high)` per distinct pair; both renderers
draw the rectangle below the marks and no line.

Also true of every axis line since this stage:

- its own colour (`Layer.colour`) paints it; unset, a line takes its trace's
  colour and a region is grey. A region's opacity is 0.3 x the layer's.
- a variable with ONE record for the whole dataset (no schema key) is drawn
  on every figure.
- regions are drawn over averaged records; event lines are not.

Tests: `scistackplot/tests/test_shaded_regions.py`; browser:
`test_plot_axis_line_heel_strikes_journey.py`.
