# Plan: each layer is reduced on its own; layers share only axes

**Drafted:** 2026-12-10. **Status:** decisions taken (below); Stage 0 next.
**Branch:** `plot-studio-layers-and-levels` (or a new branch off it).
**Follows:** `.claude/plan-plot-studio-data-pane-cleanup.md` (the layers
redesign, commit 612c95ff). **Prompted by:** `spec/images/plotstudio_26.12.10.png`
and two workflows the current model cannot draw.

## The idea in one paragraph

Each layer is reduced **by today's pipeline, on its own**, as if it were a
one-layer plot: its own table, its own roles inside the figure
(Individual/Summary, Colour by, shade), its own statistics. The result is its
own `list[ResolvedPlot]`. A new **compose** step then overlays the layers'
figures into one set. It matches figures by figure key and panels by panel
key, and it owns only what the layers share: the grid, the axis ranges, the
x order, the legend and the axis titles. Two layers may share a panel when
their axes are compatible (numeric with numeric, categorical with categorical,
units agree). Any two layers may sit in separate panels of one figure.

## The workflows this must support (acceptance tests)

1. **Mean ± shaded spread, with a scatter on top.** Layer A = band over a 1-D
   variable, Summary over trials. Layer B = scatter, scalar x and scalar y,
   Individual, drawn in A's panel. Each layer has its own colour.
2. **A line with event lines.** Layer A = line over a 1-D variable. Layer B =
   event lines from a 1-D vector of times: one vertical line per element, in
   A's panel.

Today both fail:
- (1) `slots.STACK_GROUPS` puts band (SERIES) and scatter (XY) in different
  groups, so `group_problem` leaves B out.
- (2) An axis line must be one scalar per record (`reduce/layers._attach_axis_lines`).

## Chesterton's fences (why it is one table today)

- `compiled.py` docstring: "one table is reduced one way". The pipeline below
  `compile_spec` reads one `CompiledSpec` with one `kind`. **We keep that.**
  Each layer gets its own `CompiledSpec`, so nothing below the compile step
  learns about layers.
- `plot-studio-vs-ggplot2.md` (2026-12-08) said "the user never picks a geom
  or stat: the mark comes from the variable". The 2026-12-10 workflows reverse
  this: the user picks the plot type first. The derived mark becomes the
  **default** type for the variable's shape (`roles.default kind`), and the
  user can change it.
- Decision 9 (2026-12-08) still holds: the user picks each layer's panel, and
  a layer that doesn't fit the panel is refused with a backend reason.
  `panel_conflicts` stays the one owner of that refusal.
- `LAYER_ID` / `layers_draw_differently` / `render.base.layer_subsets` exist
  to draw mixed marks out of one stacked panel frame. Per-layer panels replace
  them; `layer_subsets` stays the ONE split the renderers read and reads the
  new structure instead (no second owner).

## Refinement (2026-12-10, while building Stage 1): reduce by GROUP, not by layer

Reading the pipeline showed that stacking is a FEATURE, not only a limit:
two box layers of Raw and Filtered on one categorical axis dodge side by side
because they share one table (the `Layer` factor is a hue), a comparison can be
"Filtered relative to Raw" (`Comparison(layer="Layer")`), and difference bars
can join them. Per-layer reduction would lose all three.

So the unit of reduction is a **reduction group**: the drawn layers that stack
(same stack group, `slots.STACK_GROUPS`) AND reduce the same way (equal
`REDUCTION_FIELDS`, which now include `summary` and `shade`). Each group is
one stacked table, reduced by today's pipeline exactly as today; compose
overlays the groups.

- One group (every plot that works today) → byte-identical to today. The
  goldens and every existing multi-layer test keep holding.
- Workflow 1 (band in Summary + scatter Individual) → two groups → composed.
- Two lines of different variables with different Summary settings → two
  groups; nothing is silently overridden any more (`lead_notes` goes away).

Owners:

| Concept | Owner |
|---|---|
| Which layers reduce together | `model/slots.py` `reduction_groups(layers) -> list[list[Layer]]` (pure, from the spec; the one rule) |
| The lead GROUP's compiled view, plus the others | `compile_spec(spec)` compiles the FIRST group as today (every `@takes_compiled` consumer keeps seeing one consistent table + spec) and carries `CompiledSpec.overlays: list[CompiledSpec]`, one per other group |
| The lead group's table, plus the others | `build_layer_table` builds group 0's stacked table as today; `LongTable.overlays: list[LongTable]`, one per other group, same order |
| Overlaying | `reduce/compose.py`, called by `resolve` only when `overlays` is non-empty |
| One colour per layer across groups | `compile_spec` fills `colors["Layer"]` for every drawn layer with no colour of its own, by its index over ALL drawn layers, so two groups never paint their first layer the same |

Axis lines attach to group 0's table (the first drawn layer's), as today.
A consumer not yet taught about `overlays` sees the lead group only: it is
never wrong-merged, it just ignores the other groups until its stage.

Rendering: `Panel.layers` is a list of `(Panel, ResolvedPlot)` parts, one per
group, and both renderers draw each part with their existing per-panel calls
(`_draw_panel`, fits, references, sample, rug). The composed figure's own
fields (grid, limits, x order, legend levels) are compose's.

## Ownership after the change (NOTE 4)

| Concept | Owner | Consumers |
|---|---|---|
| Which settings belong to the figure and which to a layer | `model/spec.py` (`PlotSpec` vs `Layer` fields) | everything |
| One layer's compiled view (figure settings + that layer's settings) | `model/compiled.py` `compile_layer(spec, name) -> CompiledSpec` (today's `compile_spec` with "lead" = the named layer) | resolve, codegen, capabilities, stats |
| One layer's table | `reduce/layers.build_layer_table(spec, name)`, memoised per layer by `BaseSource.layer_table` | resolve, Save data, codegen |
| Each axis's scale kind (numeric / categorical / none) for a kind and shape | `model/slots.py` `axis_scales(kind, shape)` | `panel_conflicts`, capabilities, slot candidates |
| May layer B share layer A's panel | `reduce/panel_assignment.panel_conflicts` (adds the scale check beside units and shape) | compose, capabilities, the rail |
| Overlaying the layers' figures | **new** `reduce/compose.py` `compose(per_layer) -> list[ResolvedPlot]` | `resolve` |
| Shared per-panel decisions (y/x limits, x order, grid, legend, titles) | `compose.py`, calling the existing owners (`ylimits`, `plan_layout`, `_x_axis_levels`, `mark_colors`) over all layers' frames | renderers |
| How a panel is split into layers for drawing | `render/base.layer_subsets` (reads `Panel.layers`) | mpl, plotly |
| Event lines from a 1-D vector | `reduce/reference.py` (`reference_marks`) | compose, renderers, codegen |

`STACK_GROUPS`, `group_problem`, `_stack_problem`, `lead_notes`, `LAYER_ID`
and `layers_draw_differently` are removed once nothing reads them (Stage 4).
`lead_layer` stays only for the things that need *a* first layer: default
names, the stats seed, presets.

## What becomes per-layer, what stays figure-wide

| Per layer (`Layer`) | Figure-wide (`PlotSpec`) |
|---|---|
| kind, slots, variant, colour, weights (already) | `figure_level` (one figure per …) |
| cell statistic, aggregate (centre/spread), show sample, comparison, kind options (already on `Layer`; today only the lead's are read) | location filter, filters on schema keys |
| **moved:** `summary` (Individual/Summary), `color` (Colour by), `shade` | combines (`level_groups`), groupings (`factor_variables`): they define keys every layer uses |
| `panel` (already) | facet layout, y axis, panel overrides, style, text, aliases |
| difference bars (a bar layer's own) | |
| filters on a plotted variable (already per-layer as `LayerFilter`) | |

## Stages (one commit each; the user runs the suites between commits)

### Stage 0: acceptance tests first (red) — DONE 2026-12-10

- `scistackplotdb/tests/test_layers_compose.py` (real DuckDB, no mocks), both
  `xfail(strict=True)`, written against the target API (`Layer.summary`,
  `Panel.layers` of `PanelLayer(name, kind, frame)`):
  - Workflow 1: a band over `Signal` at `figure_level=subject`, Summary, plus
    a scatter of `Scaled` vs `StepLength` (Individual). Session is the panel
    key for both, so every panel holds both layers: band = 8 rows (one per
    index sample), scatter = one per trial. The matplotlib render shows the
    fill and the points in each layer's colour in the same axes. Fails today
    on `Layer(summary=)`; with the plot-level `summary` it fails on
    `group_problem` ("x–y vs 1-D over time"), checked by hand.
  - Workflow 2: a line plus `Events` (new in conftest: a 1-D vector of event
    times per trial, `EVENT_TIMES`, fixture `with_events`). One `ReferenceMark`
    and one drawn `gid="reference"` line per element. Fails today on "Events
    is not one number per record".
- `scistackplotdb/tests/test_one_layer_golden.py` + `golden/one_layer/*.json`:
  seven one-layer plots (line per trial, band per subject, coloured + shaded
  line, scatter, box, bar with sample, line + axis line) resolved by today's
  code; `ResolvedPlot.to_dict()` compared with floats rounded to 9 significant
  digits. Regenerate deliberately with `SCISTACK_UPDATE_GOLDEN=1`.
- The `[compose]` log lines (NOTE 2) land with the code they describe, in
  Stage 3 (nothing to log before compose exists):
  - `[compose] layer <name>: <n> figure(s), <m> panel(s), <rows> row(s) in <ms>`
  - `[compose] figure <key>: panels <labels> ← layers <names>`
  - `[compose] <layer> not in figure <key>: <reason>` (WARN)
  - `[compose] shared y range for panel <label>: <lo>..<hi> over <layers>`

### Stage 1: spec — move Individual/Summary and shade onto `Layer` — DONE 2026-12-10 (c3e12815)

- `Layer.summary`, `Layer.shade`; removed from `PlotSpec`.
- **Colour by (`PlotSpec.color`) stays figure-wide** (changed while building,
  2026-12-10): it is woven through roles, `groups`, `Assignment` and the
  design editors, and a figure-wide key already acts per layer (a layer
  without that key inside the figure is simply not coloured by it). Per-layer
  Colour by is a later feature if a real plot needs it.
- `roles.figure_level_roles` reads the layer's own (it already runs on a
  compiled spec, so this is the compile step's job).
- Saved plots and presets that carry the plot-level fields are refused
  (D2: no migration), through `refuse_old_shape`, with a test.
- The wire model (`spec_wire.py`) and the TS types follow, with
  `test_spec_wire.py` as the parity guard.
- Still one stacked table here. The lead's values drive it, exactly as now.

### Stage 2: one table and one compiled spec per layer — DONE 2026-12-10, per reduction GROUP (db8b6ebe)

- `compile_layer(spec, name)`: the figure-wide settings plus layer `name`'s
  settings under the names the pipeline reads. `compile_spec` becomes
  `compile_layer(spec, first drawn)` until Stage 3 removes the remaining
  callers that mean "the whole plot".
- `build_layer_table(spec, name)`: today's `_build_layer` (load, narrow, x–y
  join) without stacking. The `Layer` factor stays as a one-level column so
  the legend, colours and Save data still key on it. Axis-line layers attach
  to the table of the layer whose panel they are in (`Layer.panel`, default
  the first drawn layer).
- `BaseSource.layer_table` memoises per (layer, its slots), so editing layer 2
  doesn't reload layer 1.

### Stage 3: compose — DONE (db8b6ebe)

- `resolve(spec, source)` → for each drawn layer:
  `resolve(compile_layer(spec, name), layer_table(name))` (today's function,
  unchanged inside). Then `compose(...)`.
- `Panel.layers: list[PanelLayer]`. Each `PanelLayer` holds `name`, `kind`,
  `frame`, `sample`, `rug`, `fits`, `references`, `encoding` and its
  `CompiledSpec`. `Panel.frame` etc. stay as the FIRST layer's fields, so
  consumers that read them keep working until they move.
- Matching:
  - **Figures** are matched by figure key. A layer recorded coarser than the
    level (a subject-level scalar at a trial level) has fewer iterate keys and
    lands in every figure whose key contains its own (same broadcast rule as
    `join_kind`).
  - **Panels** are matched by panel label (`panel_labels`) plus facet values.
    Field panels (`ColName`) match on the field.
- Shared decisions are recomputed over the composed panel through their
  existing owners:
  - y limits: `ylimits` over every layer's extent in the panel;
  - categorical x order: the union, in level order;
  - grid: `plan_layout` over the composed panel labels;
  - legend: one entry per layer, plus each layer's colour-by levels;
  - axis titles: the variables sharing the axis, joined.
- Fast path: with one drawn layer, compose returns that layer's figures
  unchanged. Stage 0's golden test pins this.
- `difference_siblings`, `fanout_notes` and `data_warnings`: one list per
  figure, gathered from all its layers, each tagged with the layer's name.

### Stage 4: renderers, and removing the stacking — DONE (db8b6ebe)

- `layer_subsets` reads `Panel.layers`: one entry per layer, in layer order,
  each with its own kind and spec. mpl and plotly draw from it unchanged
  beyond that.
- Remove `LAYER_ID`, `layers_draw_differently`, `CompiledSpec.for_layer`,
  `STACK_GROUPS`, `group_problem`, `_stack_problem` and `lead_notes`,
  together with their tests (rewritten as compose tests, not deleted
  silently).
- Add `slots.axis_scales(kind, shape)`. `panel_conflicts` refuses sharing
  when the scales differ, beside its existing unit and shape checks.
- **Workflow 1 test goes green here.**

### Stage 5: event lines from a 1-D vector — DONE 2026-12-10

- `reference.reference_marks` draws one line per element when the
  axis-line variable is 1-D. Under a Summary host, where the records are
  averaged away, it is refused with a reason ("event lines are drawn per
  record; this panel averages records") — the 80/20 version; a mean ± band of
  event times is a later feature if asked for.
- The candidates for an axis line widen from scalars to scalars and 1-D
  vectors.
- **Workflow 2 test goes green here.**

### Stage 6: exports — DONE 2026-12-10 (80/20)

**As built:** Save data writes every group's rows (`plot_data` loops the groups via
`resolve._overlay_pairs`; a group that cannot be saved, e.g. 1-D, is left out
with its reason logged). Export code draws the LEAD group and names the
other layers in a `# NOT DRAWN by this code` comment + `[codegen]` WARN
(`codegen._not_exported_note`); the per-layer helpers below are DEFERRED
(user, 2026-12-10: "less important to me at this moment"). Stats unchanged.

Original plan:

- **Save data** (`export/plot_data.py`): the layers' drawn rows,
  concatenated with the `Layer` column. Each layer keeps its own value column
  name (`y` is no longer shared).
- **Export code** (`export/codegen.py`, the riskiest stage, 3.6k lines). The
  generated function:
  1. builds the grid once, from the composed panel labels;
  2. calls one `_draw_<layer>(data, axes)` per layer, each holding today's
     reduction + draw code for that layer's `CompiledSpec`, aimed at given
     axes instead of creating its own seaborn `FacetGrid`;
  3. applies the shared limits and legend.

  `_layer_preamble` (re-stacking) goes away. Parity is checked by running the
  generated function on both workflows and comparing points with the preview
  (`test_layers_export_parity.py`).
- **Stats** (`scistackstats/tables.dv_table`) already analyses each DV on its
  own; check it still reads the slot variant from `compile_layer`.

### Stage 7: backend capabilities for the rail — DONE 2026-12-10

**As built:** `slots.axis_scales` / `scale_problem` (one owner) → `panel_conflicts`,
`capabilities.add_layer` (with each type's `slots`), `layers[].kinds[].on_top`.
Slot candidates: every plottable variable for any layer; `slot="axis_line"` for a
new axis line. Per-layer kinds are still judged against the lead's shape, and
per-layer statistics availability is not reported yet.

Original plan:

- `capabilities.layers[]` gains, per layer: its kinds (judged by its own shape
  alone, no longer by the lead's group), its "inside the figure" options
  (`marks[].text` per layer), its statistics availability, and the panels it
  may share (`panel_conflicts`, with reasons).
- `plot_slot_candidates`: a non-lead layer is offered every plottable
  variable for its kind's slots (the stack-with-lead rule is gone).
  Incompatibility with a panel is a reason on the panel choice, not a filter
  on the variable.
- The add-layer picker greys a plot type or variable that could not go on
  top of the current layers, with `panel_conflicts`' reason (D1: refused,
  never moved to its own panel).
- No new endpoints: fields only (grugbrain, front end).

### Stage 8: GUI — layer cards, type first — DONE 2026-12-10 (80/20)

**As built:** the existing rows (`LayerRows`), not a new `LayerCard.tsx`: each row
gains Individual / Summary, Shade, Panel (+ refusal) and a colour swatch; "+ Add
layer…" is one select (types from `add_layer`, greyed with the reason; an "Event /
axis lines" group), the type held until the canvas picker returns a variable
(`useCombines.startAddLayer`, `layers.newLayer`). Removed: Figure → Draw, Shade,
Panels, + Add axis line; the Chart tile grid. NOT moved yet: Statistics and the
kind options (still the lead layer's, in Statistics / Chart). e2e:
`test_event_lines_and_the_type_first_add_layer` (workflow 2 clicked through;
workflow 1 up to the picker, which has no e2e driver).

Original plan:

New `LayerCard.tsx` (keeps `PlotStudio.tsx` from growing; the card is a
natural cut point):

- **"+ Add layer" asks for the plot type first** (the tile grid, moved here
  from Chart). The card then shows that type's slots, each with a variable
  select and ⋔ variant.
- Card body, in order:
  1. type,
  2. slots,
  3. panel ("In <layer>'s panel" / "Own panel", with the refusal reason),
  4. colour swatch,
  5. Individual / Summary + Colour by + Shade (moved from Figure → Inside
     each figure),
  6. Summary statistics and Show sample (moved from Statistics),
  7. the kind's own options (moved from Chart).

  Collapsed, a card is one line: swatch · name · type · variable(s).
- **Removed:** Chart → Plot type grid, Figure → Draw (NOTE 4: the type has
  one control, on the card). Axis lines become a type in the add-layer grid
  ("Event / axis lines"), not a separate Figure section.
- The Figure group keeps only "One figure per …" and the layout.
- e2e: extend `test_plot_layers_journey.py` with both workflows, clicked
  through.

### Stage 9: docs — DONE 2026-12-10 (plans not archived: Stage 6 codegen and the
Stage 8 leftovers remain)

- Rewrite `docs/claude/plot-layers-and-slots.md` and
  `plot-layers-and-levels.md` for compose.
- Update `plot-studio-controls.md` for the cards.
- Add a 2026-12-10 decision note to `plot-studio-vs-ggplot2.md` (type first;
  per-layer stat).
- Move this plan and `plan-plot-studio-data-pane-cleanup.md` to
  `.claude/archive/` once shipped.

## Decisions (user, 2026-12-10)

- **D1. A new layer goes on top of the previous layers** (it shares their
  panel). If it is incompatible (axis scale, units or shape), **adding it is
  refused with the reason**; it does NOT fall back to its own panel. "Own
  panel" stays an explicit choice on the layer card for a layer the user
  wants beside the others. Owner of the refusal: `panel_conflicts`, reported
  through `capabilities` so the add-layer picker can say why before the click.
- **D2. No migration.** A saved plot or preset that still carries plot-level
  `summary` / `color` / `shade` is refused like the pre-layers shape
  (`refuse_old_shape`, `LegacySpecError`), with a message saying to re-create
  it.
- **D3. Combines and groupings stay figure-wide** (tentative; the user was
  unsure). Reason: they define keys (a combine turns trials 1–5 into "pre"),
  and the compose step matches figures and panels BY key. If layer A combined
  trials and layer B didn't, their panels would not line up. Revisit if a
  real plot needs a per-layer combine.
- **D4. Export code: one `_draw_<layer>` helper per layer** inside the
  exported function. Lower priority than the preview: Stage 6 may land after
  Stage 8.
## Risks and how we'll see them

- **Performance:** N layers = N plans. Plans are memoised per layer, so an
  edit to one layer replans only that layer. The `[compose] layer …` timing
  line names a slow layer.
- **Golden drift for one-layer plots:** pinned by Stage 0's golden test, and
  checked at every stage.
- **Codegen parity:** checked only by running the export (never by reading
  the text).
- **Hot spots touched:** `PlotStudio.tsx` (Stage 8 adds a component instead),
  `resolve.py` (only its entry gains a loop; the per-figure code is
  untouched).
