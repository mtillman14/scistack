# Plot levels, layers, panels and axis lines: how they fit together

**Written:** 2026-12-09, after the layers plan shipped in v0.4.31
(`.claude/plan-plot-studio-layers-and-levels.md`). **Rewritten the same day
for the layers redesign** (`.claude/plan-plot-studio-data-pane-cleanup.md`):
a plot is now a list of named `Layer`s; `VariantSet`, `PlotSpec.measures`,
`x_measure` and `references` are gone (an old-shape spec is refused,
`spec.refuse_old_shape`). The decisions behind it are
in [plot-studio-vs-ggplot2.md](plot-studio-vs-ggplot2.md). The GUI controls are
mapped in [plot-studio-controls.md](plot-studio-controls.md). This doc covers
the part the others leave out: **what happens to one spec, in order, and which
module owns each step.**

## The model in one paragraph

A plot (`PlotSpec`) is a list of named **layers** (`Layer`). A layer's plot
type (`kind`) fixes its **slots** (`model/slots.slots_of`): `value` for a
one-variable type, `x` and `y` for an x–y type, a `plot_` function's data
parameters for a plot type. Each slot (`Slot`) names one variable and
narrows it to exactly **one variant** (`Slot.variant`; unset = the default,
where a code axis means the ONE newest version project-wide,
`reduce/variants.slot_selection`). The first drawn layer is the **lead**
(`compiled.lead_layer`): its reduction group's fan-out is the plot's. Layers
that stack and reduce alike share one table (a **reduction group**,
`compiled.reduction_groups`); other groups are reduced apart and overlaid
(`reduce.compose`, 2026-12-10; see plot-layers-and-slots.md). A
plot level (`PlotSpec.figure_level`) answers "one figure per what?". From that
one answer, scistackplot derives every key's role. Each layer is drawn in the
same figure, ON TOP of the first layer unless it is given its own panel or
another layer's (`Layer.panel`; decision D1, 2026-12-10 — before, the default
was its own panel).
An **axis line** is a layer of kind `axis_line`: a scalar variable (or a 1-D vector of event positions, one line each) drawn
across a panel's axis (`Layer.axis`), never as marks. Everything
the user sees about these choices is reported by the backend (`mark_plan`, the
caption, the conflicts and problems) and displayed verbatim by the GUI.

A fresh plot opens ON a level (Stage 5, 2026-12-09; `roles.default_figure_level`):
the deepest key for a 1-D variable, the key above it for a scalar one. With
`figure_level = None` (the user chose "Not set", or a text variable's count
bar), none of this applies and roles are set by hand. The data model behind
the layers (slots, variants, the lead layer) is in
[plot-layers-and-slots.md](plot-layers-and-slots.md).

## Levels first: "One figure per" and "One mark per" (2026-12-12)

> Since 2026-12-14 the rail asks this on the key board
> ([plot-key-board.md](plot-key-board.md)): the figures are a SET of keys
> (`PlotSpec.figure_by`, lowered to `figure_level` + `key_order`), and each
> layer's marks are its `group_by`. The level rules below still decide a
> plot that stores no set.

Plan: `.claude/plan-plot-studio-levels-first-rail.md` (user decisions L1–L4).
It replaces the "function decides" half of D1 (2026-12-10). Owner:
`scistackplot/model/levels.py` (read by `roles.figure_level_roles`, which
stays the owner of "one figure per …").

Every schema key does one of three things, and two questions settle them:

| Question | Field | Keys it settles |
|---|---|---|
| One figure per … | `PlotSpec.figure_level` | at or above → separate figures (ITERATE) |
| One mark per … | `Layer.level`, else `PlotSpec.mark_level` (`levels.inherit`), else the type's default | below → averaged (COLLAPSE) |
| the keys in between | derived (table below); an explicit `spec.roles` entry wins | GROUP / FACET |

**The level alone decides averaging (L2).** Line and "Mean ± spread" are one
plot type. `levels.settle(compiled, table)`, called at the one spec/table
boundary (`boundary.takes_compiled`), derives `summary` and the line/band
kind: a numeric layer whose level leaves a key below it inside the figure is
the band, any other draws its records. `Layer.summary` is no longer written
by the rail; a stored `summary` with NO level keeps its old meaning (the
deepest key averaged, other keys panels), so saved plots draw the same.

| The layer | Its level L | Inside the figure |
|---|---|---|
| numeric (1-D line, x–y) | none, or the deepest key | every record drawn; the deepest key one mark each (GROUP), other keys panels (FACET) |
| | a key above the deepest | keys below L averaged (COLLAPSE); L one mean ± spread each on the same axes (GROUP); keys above L panels |
| | the figure's level, or above | every key inside the figure averaged: one mean ± spread |
| on schema keys (bar, box, violin, point, strip…) | none | the outermost key inside the figure on x, the rest averaged (the old default) |
| | a key | every key from below the figure level down to L is a nested x tick (GROUP), at most `MAX_X_LAYERS` (the outermost extra ones are panels); keys below L averaged (`levels.tick_keys`) |
| | the figure's level | one mark per figure |
| a text variable (count figure), heatmap, `plot_` function | — | not levelled: their own rules |

A box, violin, histogram or density needs several records per mark, so the
deepest key is greyed for them with the reason.

**One figure has one set of panels.** A layer drawn over the first shown one
keeps its mark key on the same axes only when the first layer does: session
means over per-trial lines (whose sessions are panels) are one mean in each
session's panel (`CompiledSpec.lead_level`, `levels.inside_roles`).

**Coarser than the figure (D6, unchanged).** One figure per trial, a mean
per session: allowed for a layer drawn over another. `levels.figure_cut`
fans its reduction group out at ITS level and `reduce.compose` draws it in
every figure it covers. The first shown layer cannot be (its fan-out IS the
figures): levels above the figure's are greyed for it, and a stored one
draws the figure's own records.

**What the rail is told** (the GUI builds none of this):

- `capabilities.layers[]`: `level` (in effect), `own_level` (None while it
  follows the figure), `inherits_level` (what "Same as figure (…)" names),
  `averages`, `levels: [{level, available, reason, averages}]`,
  `coarser_than_figure`, `summary` (whether its marks are averages). `kind`
  reads `line` for a stored band, and `kinds` has no band under a plot level.
- `capabilities.figure_levels: [{level, available, reason}]`
  (`levels.figure_level_report`): the whole dataset and every schema key of
  the DATASET; a key the first shown layer's data is not recorded at is
  greyed ("Mass is recorded per subject: it has no trial to make one figure
  of."); a blank plot is offered every key. The dataset's keys reach the
  report through `capabilities(schema_keys=)`, which the GUI fills from the
  catalog (`plot_service.dataset_keys`).
- `capabilities.mark_levels`: the keys at or below the figure level, for the
  figure's default "One mark per".

Layers at different levels are reduced apart (`level` is in
`compiled.REDUCTION_FIELDS`, read after `levels.inherit`). Log lines:
`[level] [...]: one mark per <L>, averages [...] -> band|line` (DEBUG),
`[figure_level] offered [...], refused [...]` (DEBUG), `[figure_level] …
call_once_per=<L>` (DEBUG), `[level] [...] (per <L>) is coarser than the
figure (per <F>): drawn in every figure it covers` (INFO). Tests:
`scistackplot/tests/test_layer_level.py` (hand-worked numbers),
`scistackplotdb/tests/test_levels_first.py` (real DuckDB; the exported code
is run and its bars compared with the preview's).

Known gap: a text variable still opens with no plot level (its count bar);
it is not levelled.

The GUI side of this section is `plot-studio-controls.md` › "The
levels-first rail". A plot's own key order (`key_order`) changes which key
is above which before any of the rules above run:
`plot-layers-and-slots.md` › "Blank layers, column selection, key order".

## The spec fields

| Field | Values | Owner of its meaning |
|---|---|---|
| `figure_level` | `None`, a schema key, or `WHOLE_DATASET` (`"*"`, in `model/spec.py`, mirrored in `layers.ts`) | `roles.figure_level_roles` |
| `mark_level` | `None` (each type's default), a schema key, or `WHOLE_DATASET` | `levels.inherit` (the one reader) |
| `layers[].level` | `None` (the figure's `mark_level`), a schema key, or `WHOLE_DATASET` | `model/levels.py` |
| `layers[].summary` | bool: Individual (one mark per sample) or Summary (averaged into a band). **The layer's own** since 2026-12-10 (`.claude/plan-plot-per-layer-reduction.md`); a plot-level `summary` is refused (`OLD_SHAPE_KEYS`), not migrated | `figure_level_roles` (COLLAPSE vs GROUP for the deepest key), reading the compiled spec |
| `layers[].shade` | `"mono"` (default, dropped from `to_dict`) or `"gradient"`; the layer's own, like `summary` | `resolve._shade_styles`, `render/base.shaded_color` |
| `layers[]` | `Layer(name, kind, slots={slot: Slot(variable, variant)}, …)`; names unique | `model/spec.py`, `model/compiled.compile_spec` |
| `layers[].panel` | `None` (own panel) or another layer's name | `reduce/panel_assignment.py` |
| `layers[].axis` | on an `axis_line` layer: `"x"` or `"y"` | `reduce/reference.py` |

The vocabularies (`SHADES`, `REFERENCE_AXES`) live in `model/spec.py`. The
wire model (`scistack_gui/api/spec_wire.py`) and the generated TS types both
read them from there.

## What happens to one spec, in order

1. **Layers become one table** (`reduce/layers.build_layer_table`, memoised
   by `BaseSource.layer_table`). Each slot loads its ONE variable and is
   narrowed to its variant (`variants.narrow_slot`); an x–y layer pairs `x`
   and `y` on the schema keys (`join_kind`, broadcast either way); the layers
   stack into the columns `y` / `x` plus the **`Layer`** factor
   (`compiled.LAYER_FACTOR`), ONE table per reduction group (the others in
   `LongTable.overlays`). A layer that cannot stack with its group (another
   shape or schema level) is left out, with its reason in
   `LongTable.layer_notes` (shown on its row). With a level set and the layers
   in 2+ panels, the derived **`Panel`** factor (`PANEL_FACTOR`) is added,
   named over the WHOLE plot (`CompiledSpec.all_layers`) so groups' panels
   match; its labels come from `panel_labels`, which follows `panel`
   chains (C → B → A all land in A's panel; no `panel` = the first layer's). The spec the pipeline reads is
   the compiled one (`compile_spec`, applied by `@takes_compiled`).
2. **Sharing is checked** (`panel_conflicts`). A layer may not share a panel
   when:
   - its declared `[units]` differ from the anchor's (undeclared never blocks;
     see `scifor.project.units`);
   - its shape differs (a vector beside a scalar);
   - or its anchor names no layer.

   Each refusal logs `[panel_conflict]` at WARN and is reported in
   `capabilities.panels.conflicts`. The layer keeps its own panel.
3. **The level decides roles** (`roles.figure_level_roles`). Its result is
   merged with `setdefault`, so an explicit `spec.roles` entry always wins.
   - Keys at or above the level → ITERATE (separate figures).
   - **Numeric plots (1-D, x–y)**, inside the figure:
     - `spec.color` → a coloured GROUP layer (only when the user chose it;
       never automatic).
     - The deepest key → the sample: one line each (GROUP), or averaged into
       a band when `summary` (COLLAPSE).
     - Every other key → FACET.
   - **Categorical plots**, inside the figure:
     - Explicit GROUP keys stay on x. If there are none, the outermost key
       inside the figure goes on x.
     - Every leftover key → COLLAPSE. The outermost one averaged is the sample
       the error bars are drawn over.
   - `Panel` → FACET.
   - A dict/struct variable's fields (`ColName`, `FactorInfo.is_field`) →
     FACET, one panel per key, numeric or categorical. Setting a level
     clears the spec's roles, and without this rule the completion default
     (ITERATE) made "one figure per subject" one figure per subject AND key
     (fixed 2026-12-09; `mark_plan` names the field panels too).
   - A level the table doesn't have (one figure per trial, for a
     subject-level variable) puts every key at or above it.
4. **Axis-line values join the table** (`reduce/layers._attach_axis_lines`,
   part of building the layer table, for every source). Each `axis_line`
   layer's variable is loaded like any slot. `join_reference`
   broadcasts it onto rows by the keys it is recorded at: a subject-level
   value lands on every trace of that subject. It joins as a scalar
   **measure**, so it never takes a role. `reference_problem` refuses, with a
   reason, a variable that isn't loaded, isn't scalar, or has a unit that
   differs from the axis.
5. **Resolve** (`reduce/resolve.py`). With a level set, overlaid lines are
   **never dashed**:
   - `_shade_styles` gives the shade ramp over the deepest key's declared
     order when `shade="gradient"`.
   - `_attach_references` puts `ReferenceMark`s on each panel
     (`reference_marks`), deduplicated by the reference's own keys:
     - one value per series → one line in the series' colour;
     - several values per series (Summary averaged them) → a mean line plus
       an error band (`series_stats`);
     - one value shared by every series → one neutral line.
6. **Render.**
   - matplotlib: `_draw_references` (`gid="reference"`).
   - plotly: `_add_reference_shapes` (layout shapes named
     `reference:<var>:<i>` and `reference-band:<var>:<i>`).
   - Both draw line colour through `shaded_color`.
   - The legend shows one shade entry, "trial 1 → 7" (`shade_label`).
7. **Explain.**
   - `capability.mark_plan` gives one `MarkPlan` per layer: what one mark is,
     the panel keys, the averaged keys, the shade key, and the `text` shown in
     the Figure group.
   - `role_labels.role_caption` produces `layout.meta.caption`, which the GUI
     shows as the strip above the preview (outside `canvasRef`, so it never
     changes the preview's size).

## The GUI side (display only)

- **Layers section** (Data group, `PlotStudioControls.LayerRows`): one row
  per drawn layer from `capabilities.layers` (`layer_summary`): name,
  variable (offered by `plot_slot_candidates`: x → `joinable_with` the y; a
  layer after the lead → what stacks with the lead's variable), plot type
  (the kinds THIS layer may use, with reasons), x when the type has one, and
  ⋔ to choose its one variant (`VariantDagPopup oneChoice`). Rows are built
  in `useLayers.layerRows`; the empty-figure panel lists layers with no
  records (`usePinReport.emptyLayers`).
- **Figure group** (`FigureGroup.tsx`): every edit is a `plotSpecReducer`
  action over the pure helpers in `layers.ts`. Panels are set per layer name;
  axis lines are added / removed as `axis_line` layers. Setting a level clears `roles`
  and `groups`, so the level decides first. Switching Summary also flips
  line ↔ band.
- **Shelves** (`ShelvesSection`): they replace Factors only when a level is
  set on a categorical plot. The shelf each key sits on is read from
  `capabilities.marks[0]` (`shelvesOf`). Moving a key writes an explicit role
  through `setRole`, which wins over the level.
- **Never derived in the GUI:** roles, mark text, panel refusals, reference
  problems, the caption. If one looks wrong, the bug is in scistackplot.

## Colouring each layer (2026-12-09)

Each layer can be given its own hex code:

- With Colour by on the automatic option (`spec.color` None) and 2+ layers,
  the backend paints by `Layer`: one colour per layer, in its own panel or a
  shared one.
- A layer's own `colour` is compiled into `colors["Layer"][<name>]`
  (`compile_spec`); a one-layer plot's `colour` is its single mark colour.
  `layout.meta.colorable` lists `Layer` with one level per layer name;
  Appearance › Colours shows a hex box for each. "↑ project" writes
  `[colors.Layer]`.
- That is the same three-layer lookup as every factor
  ([plot-colors.md](plot-colors.md)). Plotly, matplotlib and the exported code
  all honour it.
- The Figure group labels the empty Colour by option from `colorable`
  (`layers.automaticColourLabel`: "Automatic: Layer"), never by guessing.
- **One colour channel.** Choosing a schema key in Colour by paints by that key
  instead. The Figure group says so (`layerColourNote`).
- Pinned by `scistackplot/tests/test_layer_colors.py`.

## Opening at a location (▦ Data → "Plot…")

Added 2026-12-09 (`.claude/plan-data-view-plot-at-level.md`). A Data view
cell's pane button, or a right-click on the cell, opens Plot Studio with **one
figure per the level the variable is selected at**, unfiltered, **on that
location's figure**:

| Step | Owner |
|---|---|
| Where the variable is selected: the row's path projected onto the column's keys (an inherited, coarser cell → the variable's own level) | `dataView.ts ownLocation` / `plotAtCell` |
| Crossing from the data view (App) to the plot funnel (PipelineDAG `open_plot_panel` / modal) | `openDataView.ts openPlotAt`, `OPEN_PLOT_AT_EVENT`; entry point `data-view` |
| Carried to the tab, opaque | `PlotTarget.figureAt` → `PlotViewConfig.figureAt` → prop `initialFigure` |
| The level = the location's deepest key, `*` for none; roles cleared | `layers.ts levelOf` / `openedAtFigure` (over `setFigureLevel`) |
| Which figure: sent once, as `figure_at`, with the FIRST resolve | `useStudioCore` `figureAtRef` → `plot_resolve` |
| The figure a location names (integral spellings match) | `scistackplot.reduce.resolve.figure_position`, `resolve_one(at=)` |
| The cursor follows the answer | the existing `figureCursor.adoptedFigureIndex` |

Unlike the canvas location picker (`initialLocation`, `applyPickedLocation`),
nothing is filtered: ◀ ▶ step through every other figure. A location no figure
matches logs `[figure_at] no figure matches …` (WARN) and keeps the index; a
match logs `[figure_at] … is figure N of M` (INFO). The re-render cache is
filed under the index drawn, so the next resize does not resolve again.
The plot opens on its own default variant, not the Data view's picker.

## The empty studio

A spec with no layers is valid (`PlotSpec.empty()`, `is_empty`):

- `plot_service` returns an empty response, and `capabilities.empty` is true.
- The canvas says "No data in this figure".
- The other settings are kept, so adding a variable back restores the figure.
- `saved_plot_service.save` refuses to save an empty spec.

## Not built (deliberately)

- "Show data" under a 1-D Summary (the individual traces drawn faintly behind
  the band).
- Widening `where` to filter a layer (decision 8).
- An own panel for an axis line that matches no series: it is refused instead.
- Axis lines in exported code: they appear in the preview only, and codegen
  WARNs.

## Diagnosing

| Symptom | Look at |
|---|---|
| A key has the wrong role under a level | `[figure_level]` (debug) in `scistack.log`; an explicit `spec.roles` entry overriding it |
| A layer shows "no data" / isn't drawn | its row's notes (`layer_notes`); `grep "\[layers\]" scistack.log` (`latest <fn> = vN, M location(s) not run at it`, `load …`, `slot candidates …`) |
| Two layers won't share a panel | `grep "\[panel_conflict\]" scistack.log`; `[units]` in `scistack.toml` |
| An axis line is missing | `capabilities.references[i].problem`; the reference's recorded keys versus the figure's |
| Lines are dashed under a level | should never happen: `_uses_dashes` / `_dash_ids` |
| "Plot…" from ▦ Data opened on the wrong figure | `grep "\[figure_at\]" scistack.log`; the webview console's `[Plot Studio] open_at_figure` |
| A dict draws one figure per key under a level | `[figure_level] fields=` (debug); an explicit `ColName` role |
| Preview and export differ | axis lines are expected to differ (preview only); for shade, compare `plot_geometry` across both renderers and codegen |

## Tests that pin this

- `scistackplot/tests/`: `test_layers_spec.py`, `test_layer_table.py`,
  `test_layers_render.py`, `test_slot_variants.py`, `test_figure_level.py`,
  `test_shade_gradient.py`, `test_mark_plan.py`, `test_panel_assignment.py`,
  `test_reference_lines.py` (the peak-angle example), `test_role_labels.py`,
  `test_layer_colors.py`.
- `scistackplotdb/tests/`: `test_reference_broadcast.py`, plus the units case
  in `test_layers_multivariable.py`.
- `scifor/tests/test_project_units.py`.
- `scistack-gui/tests/`: `test_spec_wire.py`, `test_plot_service.py`
  (`slot_candidates`), `test_plot_saved.py`; frontend `layers.test.ts`,
  `plotSpecReducer.test.ts`, `kindTiles.test.ts`.
- `scistack-gui/tests/e2e/test_plot_layers_journey.py`: the whole path in a
  browser (opt-in).
- Opening at a location: `scistackplot/tests/test_figure_at.py`, the field
  cases in `test_figure_level.py`, `test_plot_service.py` (`figure_at`),
  frontend `dataView.test.ts` / `layers.test.ts`, and
  `scistack-gui/tests/e2e/test_data_view_plot_journey.py`.

## A level is a set of keys: `model.partition` (2026-12-12)

Plan `.claude/plan-layer-group-by-and-colour-by.md`, stage 4d-1. "One line
per session" (a level) and "Group by subject, session" (a set) are the same
statement: the keys down to the level split a layer's marks, the keys below
are averaged. `scistackplot/model/partition.py` is the one place that knows
this, in both directions:

| Function | Answers |
|---|---|
| `group_keys(level, keys, depths, cut)` | the keys inside a figure that split the marks |
| `averaged_keys(level, keys, depths, cut)` | the keys averaged (the rest of the keys inside the figure) |
| `lowered(group, inside)` | a set as `(nesting, level)`: its keys nested first, cut after the last |
| `mark_sentence(mark, group, averaged)` | "Each line is the mean over trial." |

`levels.settle` and `levels.level_report` ask it; `level_report` returns
`group_by` beside `averages`. Nothing is stored differently yet: the level
is still `Layer.level` / `PlotSpec.mark_level`. Log (DEBUG): `[partition]
<layers>: marks per [...], averaged over [...] (stored as level L)`. Tests:
`scistackplot/tests/test_partition.py`.

### `Layer.group_by` (2026-12-12, stages 4d-2 / 4d-3)

A layer may now STORE the set: `Layer.group_by = ["session"]`. `[]` is one
mark per figure; None means "not said", and the level decides as before.
Set, it wins over `level`, `mark_level` and `summary`. Nothing in the rail
writes it yet (4d-5).

How a set is drawn: its group's table is re-nested so the set is a cut
(`partition.nesting_for`, applied in `reduce.layers._group_key_order`), and
`levels.settle` turns it into the level everything below reads
(`levels._with_group_level`). So `group_by=["session"]` on keys
[subject, session, trial] nests the table [session, subject, trial] and
draws at level session: one bar per session, averaged over subjects and
trials, without touching the figure's Grouping order. The figure's own keys
always stay outermost. Layers with different sets are reduced apart
(`REDUCTION_FIELDS`). Tests: `scistackplot/tests/test_group_by.py`.

### What the rail is told: `layers[].group_by` (2026-12-12, stage 4d-4)

`levels.group_by_report`, in each layer's capabilities entry (None without
a plot level):

| Field | Meaning |
|---|---|
| `keys` | the keys that split its marks (stored set, else the level's) |
| `stored` | whether it is `Layer.group_by` or still read from a level |
| `figure_keys` | the figure's keys: always split the first shown layer, so not offered to it |
| `offers` | `[{key, chosen, available, reason}]`; a layer drawn over another is offered the figure's keys too |
| `averages` / `every_record` | the offered keys not chosen / none of them |
| `marks_text` | "Each line is the mean over trial." |

The older `level`, `own_level`, `inherits_level`, `levels`, `averages`
fields are still sent until the rail reads this one (4d-5).

### The rail writes the set (2026-12-12, stages 4d-5 / 4d-6)

- The Layer pane's "One … per" select and the figure's "One mark per" are
  gone. `GroupByRow.tsx` shows `layers[].group_by` and writes
  `Layer.group_by` (`setLayerGroupBy`, which drops the layer's `level` and
  `summary`: one field says it). The first shown layer's stored set carries
  the figure's keys in front.
- `capabilities` no longer sends `mark_levels`, `layers[].levels`,
  `own_level`, `inherits_level`. `layers[].level` stays: the cut the
  "Arranged as" rows are picked from.
- **Older plots are not converted.** `level`, `mark_level` and `summary`
  are still read for a layer with no `group_by` (the sections above
  describe them); the first click in Group by stores the set. A layer with
  nothing stored uses its plot type's default (a line: every record; a
  bar: the outermost key inside the figure).
- Moving a row of the Grouping order no longer changes what a layer with a
  stored set averages: it only re-nests the axis.
- Exported code and presets follow: the code is the same as for the
  equivalent level in a re-ordered figure; `layers[].group_by` is left
  behind by a preset, like `level`.
- Browser journeys: `tests/e2e/gui_e2e.group_down_to` clicks chips;
  `test_plot_levels_first_journey.py`, `test_plot_layers_journey.py`.

### Group by is structure, Colour by is paint (2026-12-12)

Plan: `.claude/plan-derived-keys-and-group-by-structure.md` (stages B1, B2).
This REVERSES "a colour key outside the Group by still splits the marks"
(decision 5 below) and "keys above the innermost ticked key are panels".

    marks split by = the layer's Group by, PLUS every panel key
                     (see "The panels own their keys", 2026-12-13, which
                     reverses "and nothing else")
    a ticked key   = splits WITHIN the panel (same axes / nested ticks) unless
                     it is placed BETWEEN panels (`roles[key] = facet`)
    order          = each placement nests in the plot's key order
    colour         = paint: by any key the marks are split by, on the axes,
                     between panels or between figures; nothing otherwise
    figures        = "One figure per", never Group by

| Where | What |
|---|---|
| `levels.inside_roles` | every key the group does not average is GROUP; a panel only by an explicit FACET |
| `roles.complete_assignment` | under a stored partition, a key the Group by averages stays COLLAPSE whatever placement is stored for it (`[partition] X is arranged as facet but the Group by averages it`) |
| `resolve` (`facet_names`) | panel keys nest by the table's depths, i.e. `PlotSpec.key_order` (`[panels] nested [...]`) |
| `roles.paints` / `roles.colour_unpainted` | the one test of "can this key paint", and the sentence when it cannot |
| `roles.validate` | a colour that paints nothing is logged (`[colour] X paints nothing: ...`), never refused. The refusal ("color=... is not a grouping layer") failed 10 of 16 figure-level x colour pairs on a four-key table |
| `resolve` (`color_order`) | a colour key that makes the FIGURES takes its palette over all its levels, so a level keeps its colour from one figure to the next |
| `levels.group_by_report` | `unpainted`: the colour key when the Group by leaves it out; the sentence ends "Colour by X paints nothing ... Tick X in Group by" |

Rail: Figure > Panels, "One panel per" (a checkbox per key; "Inside each figure" until 2026-12-13) lists every key some layer is grouped by
(`layers.groupedKeys`) with two choices, "On the same axes" / "In separate
panels" (`setArrangement`; nothing is stored for the default, and a table's
columns default to panels). The Grouping order below it nests both sets.
`setKeyOrder` KEEPS a placement for a key still inside the figure (it wiped
every role before, so reordering two panel keys put them back on the axes).
Under Group by, an unpainted colour key gets a "Group by X too" button
(`group-by-tick-colour`): the GUI writing two fields, not an engine rule.

The spread of a mean is across the next key down's means (nested), not all
records pooled.

Also fixed on the way: `Panel.title` joined several panel keys with a
double-encoded middle dot ("1 Â· L", since a5a1d359); it is `\u00b7` now.

Tests: `test_group_by_gait_cycles.py` (the reported shape: every
arrangement of trial / side / cycle by hand), `test_colour_by_layers.py`,
`levelsFirst.test.ts`, and the journeys
`test_group_by_splits_within_a_panel_or_between_panels_in_any_order` and
`test_a_layer_is_coloured_by_a_key_its_group_by_leaves_out`.

## Colour by is the layer's own (2026-12-12, stages 4a-4c)

`Layer.colour_by` (a key's name, or a `FactorVariable` for a recorded
variable / a column) paints that layer's marks, on every plot type, whatever
the other layers are painted by. `PlotSpec.color` remains the figure's
colour: what a layer with no Colour by of its own uses.

| Question | Owner |
|---|---|
| what paints a layer | `partition.colour_of(spec, layer)`, written once to `CompiledSpec.color` by `compiled._compile_one` |
| loading a variable / column to colour by | `reduce.layers._with_colour_grouping` (per reduction group) |
| a colour key the Group by leaves out | still splits the marks: `partition.without_colour` (lines), `levels.tick_keys` and `roles.figure_level_roles` (an extra tick level) |
| two layers, two colour keys | `reduce.compose`: palette positions continue from one key to the next (`color_offset`, `color_total`), legend title "a / b" |
| the rail | `ColourByRow.tsx` on every drawn layer; `layers[].group_by.coloured` and the sentence |

Logs: `[partition] <layer>: coloured by <factor> (its own | the figure's |
nothing)` (DEBUG), `[partition] ... coloured by K, which its Group by leaves
out: split by it too` (INFO), `[partition] ... colour by V loaded with the
layer's variable` (INFO), `[compose] figure F: coloured by [...], palette
positions start at {...} of N` (INFO).

Layers with different Colour by are separate reduction groups
(`REDUCTION_FIELDS`), like layers with different Group by.

## Derived keys (2026-12-12; replaces Combine and `column_keys`)

A derived key is a key the data does not store. Its levels are read off

- a table-valued variable's COLUMN NAMES (LHIP, RHIP, LKNEE …: a joint and
  a side), `source` None; or
- another key's LEVELS (`Cohort` from `subject`, `Phase` from `session`).

One definition shape for both (`model.derived.DerivedKey`):

    {"Joint":  {"source": null,      "levels": {"LHIP": "HIP", "RHIP": "HIP", …}},
     "Cohort": {"source": "subject", "levels": {"s01": "young", "s03": "old"}}}

**Where they are stored.** A project's own: `scidb.store.derived_keys`
(table `_derived_key`, append-only; the header's ⋯ menu → "Derived keys…").
A plot's or a statistics design's own: `PlotSpec.derived_keys`. Plots and
statistics only: no record and no `for_each` knows a derived key.

**Which apply.** `BaseSource.derived_keys_for(spec)` is the ONE place the
project's meet the plot's own (`model.derived.merged`): the plot's wins by
NAME, and one with no levels switches the project's off for that plot.
`ScidbSource.project_derived_keys` reads the store on every `layer_table`,
and the keys in effect are part of the table cache key, so a dialog edit
shows on the next resolve. Statistics read the same method
(`scistackstats.tables.load_tables`).

**What a definition does.** `reduce.derived_keys.apply_derived_keys` is the
one owner. It runs where a variable's table is loaded for a layer and adds
one factor column per key that applies (`FactorInfo.derived_from` = its
source). After that the key is an ordinary hierarchy key: figure level,
Group by, Colour by, Grouping order all work through the existing code.

- A column-name key belongs to no one variable: it applies to every table
  with a column it names (one `Joint` serves `JointAngles` with LHIP … and
  `SPM` with HIP, KNEE, ANKLE when it names both sets).
- A key from another key applies to a table that has the source and at
  least one level the mapping names.
- A level (or column) given no derived level is left out, with a layer note.
- A name that is already a key of the table is refused with a note.
- The SOURCE stays a key. Leave it out of a layer's Group by and it is
  averaged within each derived level (a mean of the source levels' means):
  what a Combine drew. Nothing is averaged by defining a key.
- Depth: a column-name key nests innermost; a key from another key sits
  just above its source (`source depth - 0.5`, then `- 0.25` …). The rail
  moves a column-name key to the front of `key_order` when it is picked as
  the figure level.
- Once a table has column-name keys, its column factor is averaged within
  each mark (not one panel per column).
- Renaming the default `ColName`: add a column-name key (it starts as "every
  column is its own level") and name it. No separate label store.
- Not a schema key: "Add to pipeline" refuses one figure per derived key.

**Removed (beta, no migration).** `PlotSpec.level_groups` (Combine),
`PlotSpec.column_keys`, `LevelGroup`, `reduction.CombineLevels`,
`reduce/groups.py`, `reduce/column_keys.py`, the Structure → Combine
section and the slot dropdown. A stored plot that has either old field
opens without it, with one WARN (`[derived_keys] this plot stores …: not
read`).

**GUI.** `DerivedKeysGrid.tsx` is the one grid (a column per key, a row per
source level). The project's dialog (`DerivedKeysDialog.tsx`) saves each
edit through `get_derived_keys` / `set_derived_key` / `delete_derived_key`
and fires `DERIVED_KEYS_CHANGED_EVENT`; an open Plot Studio re-reads
(`useProjectDerivedKeys`) and resolves again. A layer's "Derived keys"
(`DerivedKeysEditor.tsx`) shows the keys in effect with where each comes
from (project / changed here / off here); what the plot stores after an
edit is `derivedKeys.ownAfter`, the one rule. × on a changed key goes back
to the project's; × on a project key switches it off for the plot.

Logs: `[derived_keys] <variable>: {key: (levels, 'from <source>')}; k of m row(s) kept`;
`[derived_keys] <variable>: <key> has no levels (switched off)`;
`[figure_level] fields=[...] -> averaged (keys read from their names)`.
Tests: `scidb/tests/test_derived_keys.py` (the store),
`scistackplot/tests/test_derived_keys_owner.py` (the owner),
`test_derived_keys_figures.py` (figures, project + plot merge, hand-worked),
`scistackplotdb/tests/test_derived_keys_db.py`,
`scistackstats/tests/test_derived_keys_stats.py`,
`scistack-gui/tests/test_derived_keys_api.py`, `derivedKeys.test.ts`,
`tests/e2e/test_plot_keys_agree_journey.py` (both editors, in a browser).

### Key comparisons: `key_matches` (2026-12-12; a filter row since 2026-12-13)

`PlotSpec.key_matches = [("MuscleSide", "side")]` keeps a row only where the
two keys are equal; `("MuscleSide", "side", "ne")` only where they differ.
Several entries mean AND. It is the filter a set of `Filter`s cannot state
(one include-list per column is a cross product). The case it was built for:
`SegmentedEMG_TimeNormalized` holds LHAM, RHAM, … for every gait cycle,
`Muscle` and `MuscleSide` are read from the column names, and the cycle's
side is `SegmentedEMG.side`, a text column of ANOTHER variable. One figure
per `Muscle`, coloured by `MuscleSide`, with the pair: the L line is LHAM on
L cycles, the R line RHAM on R cycles. Without it each line averages its
muscle over both legs' cycles (LHAM never mixes with RHAM either way: the
muscle's side splits the marks, the cycle's side is what the pair filters).

- Owner: `reduction.MatchKeys` (`of`, `mask`, `text`, `sign`), one step per
  entry, after the value filters (`reduction.filter_steps`); applied in
  `resolve.apply_filters` (so the rail's "n of m selected" and Statistics
  see the same rows) and printed by `reduction_code.emit_match_keys`.
  The stored shape is `model.spec.key_match` (agree is two elements;
  `KEY_MATCH_DIFFER = "ne"` is the third of a differ entry).
- Compared as text. A row missing EITHER key is kept (another layer's rows
  have no `MuscleSide` to disagree with); a column the table lacks
  constrains nothing, with a WARN.
- A column of another variable is not a key until it is joined
  (`PlotSpec.factor_variables`, `FactorVariable("SegmentedEMG", "side")`,
  factor name `side`). Joined and in no Group by, it splits no mark and is
  averaged over like any key left out.
- GUI: Figure › Filters, "Rows where two keys compare" (`KeyComparisons.tsx`;
  edits in `keyMatches.ts`: `setComparison`, `removeComparison`,
  `groupingInUse`). Rows of `[key] [= / ≠] [key or Variable.column] ✕`.
  Picking a `Variable.column` joins it in the same edit; removing the last
  comparison that names a joined column un-joins it unless a Group by,
  Colour by, level or role uses it. The offers are Colour by's
  (`useGroupingOffers.ts`, the one loader). "+ Compare two keys…" opens a
  draft that is stored once its right side is chosen. The Derived keys
  editor only defines keys and points here. Filters is in the Figure
  section of the full studio (`PlotStudioRail.FiltersSection`, mounted by
  `FigureSettings`), and in the Data group of the design-only rail.
- A comparison that keeps no row on its own is a `Figure.data_warnings`
  entry (`resolve.key_match_warnings`), so the GUI's popup names it.
- The figure caption gains `Only where: MuscleSide = side`
  (`role_labels.role_caption(only_where=…)`).
- Logs: `keys compared (A = B): n -> m row(s)` (INFO);
  `A never equals B: A has [...], B has [...]` / `A always equals B: …`
  (WARN, the "L" vs "Left" case); browser `[Plot Studio] key_comparison …`.
- Tests: `scistackplot/tests/test_key_matches.py`,
  `scistackplotdb/tests/test_key_match_other_variable_column.py` (a column
  of another variable, on a real database), `keyMatches.test.ts`,
  `tests/e2e/test_plot_key_comparison_journey.py` (the row, in a browser).
- Related fix: a column that holds text in every record (`side`) is a label,
  so `load._log_field_coverage` no longer WARNs "holds a number in only 0 of
  N record(s)" or writes a journal note for it (`_is_label_column`).

A per-level condition inside a combine ("LHAM only where side = L") was
built first and removed the same day: ten conditions by hand for what one
pair says.

## The columns beside column-name keys (2026-12-13)

Reading keys from column names (`Muscle`, `MuscleSide` from LHAM, RHAM, ...)
used to retire `ColName`: it was averaged over and could not be chosen. Now:

- "One line per" offers `ColName` innermost (`levels.group_by_report`,
  `fields=levels.keyed_fields(table)`), unticked by default, so every plot
  that existed draws as it did.
- Ticked (the layer's STORED `group_by` names it): `levels.split_fields` puts
  it in `CompiledSpec.split_fields`, and `roles.figure_level_roles` gives it
  GROUP: a line per column on the same axes. A panel per column is asked for
  in Figure > "One panel per" alone (`roles[ColName] = facet`), see the next
  section. Unticked and not a panel: COLLAPSE (averaged), as before.
  (Until later the same day a ticked `ColName` was a panel each by default:
  that made "One line per" a second way to ask for panels.)
- It is deliberately NOT a hierarchy key: making it one changed existing
  drawings (a line became a band, columns split by default). So it is not
  offered as a figure level.
- Log: `[partition] group by [...]: one mark per [ColName] too`.
- Tests: `scistackplot/tests/test_column_factor_beside_derived_keys.py`.

Comparison keys (Ipsi / Contra) are in `derived-keys-project-store.md`.

## The panels own their keys (2026-12-13)

Plan: `.claude/plan-panels-own-the-split.md`. Reported: `ColName` was ticked
under Figure > "One panel per" and one panel was drawn, because the layer's
"One line per" did not name it. Two controls answered one question ("is this
key split?") and could disagree. This REVERSES "marks split by = the layer's
Group by, and nothing else" (2026-12-12).

    panel key      = a key with roles[key] = facet. It ALWAYS splits the marks.
    marks split by = partition.split_set(layer.group_by, roles)
                   = the layer's stored set + every panel key
    "One line per" = offers the keys that are NOT panel keys; ticking one
                     never makes panels
    "One panel per"= the only way to ask for panels (and the default for a
                     plain table's columns, which have no derived keys)

| Where | What |
|---|---|
| `partition.panel_keys` / `partition.split_set` | THE owner: which keys the panels split, and the set a layer is really split by. Logs `[partition] group by [...]: a panel per [...] splits the marks too` |
| `reduce.layers._group_key_order`, `compiled._compile_one`, `sources/base.py` (cache key), `levels.level_report` | read `split_set`, never `layer.group_by` alone |
| `levels.split_fields(group_by, table, roles)` | a column factor that is a panel key is split even with nothing stored |
| `levels.group_by_report(..., panels=)` | panel keys leave `offers` and are reported as `panel_keys`; `keys` is what "One line per" has ticked |
| `capability.panel_key_report` -> `capabilities["panel_keys"]` | `[{key, panel}]`: every key inside the figure plus the columns. The rail's checklist reads this and nothing else |
| `roles.figure_level_roles` | a split column factor beside derived keys is GROUP by default (was FACET) |

Rail (`FigureGroup.PanelKeys`, `layers.setArrangement`): ticking writes
`roles[key] = facet`; unticking deletes the role (`group` for a table's
columns, which default to panels). Either way each layer that has the key
gets it written into its stored `group_by`, so an unticked key comes back to
"One line per" TICKED, on the same axes: nothing is averaged by surprise.
`groupBy.toggledGroupBy` / `everyGroupByKey` / `noGroupByKey` keep the panel
keys in the set they write. Under "One line per" the row says "In each X
panel: ..." (`layer-panel-keys`). The frontend's own `groupedKeys`,
`arrangedKeys`, `panelFields` and `arrangementOf` are gone (they were a
second owner of the list).

No migration (beta): a saved plot with `roles[key] = facet` for a key its
Group by averaged now draws the panels.

Tests: `test_column_factor_beside_derived_keys.py`
(`test_a_panel_per_column_is_enough_whatever_one_line_per_says`,
`test_the_panels_list_is_the_backends_...`), `test_group_by_gait_cycles.py`
(`test_a_key_arranged_as_a_panel_splits_whatever_the_group_by_says`),
`levelsFirst.test.ts` ("the panels own their keys"), and the journeys
`test_a_panel_per_column_painted_ipsi_or_contra` (the reported sequence) and
`test_group_by_splits_within_a_panel_or_between_panels_in_any_order`.
