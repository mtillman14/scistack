# Plan: Group by and Colour by own what one mark is, per layer (stage 4)

Status: APPROVED 2026-12-12 with a changed order (user): **4d first, then
4a-4c, then 4e**. Exporting axis lines to code stays a separate piece of
work. Follows `.claude/plan-axis-line-columns-events-colour.md` (stages 0-3,
done: `Layer.colour_by` exists and axis lines read it). Nothing of stage 4
is implemented yet.

## The request (user, 2026-12-12)

"The cleanest, most flexible, and most intuitive option would be that all
plot types should be able to fully independently set group by and color by."
Each choice narrows which records share a mark; once both are made, the
number and kind of marks are fully defined. Colour comes from a column of
the layer's own table, any other Variable Variant, or a schema key.

## The decision (user, 2026-12-12)

The first draft of this plan kept "One … per" (the layer's level) as a
third, independent setting beside Group by and Colour by. The user pointed
out that this contradicts "Group by and Colour by fully define the marks".
It does: a level and a Group by set are two ways to state the same thing,
which keys split the records into marks. Two owners of one concept
(CLAUDE.md NOTE 4).

Decided:

1. **Group by and Colour by own the partition, per layer.**
2. **Averaging is not a setting.** Records sharing a mark are averaged; a
   mark holding one record is drawn as is.
3. **"One … per" becomes a sentence**, derived by the backend from the
   partition. It is no longer a control.
4. **A new layer defaults to every record**: nothing is averaged until a
   key is removed from its Group by.
5. A Colour by key that is not in Group by still splits the marks
   (ggplot2's rule). This amends "colour is paint" (2026-09-21): colouring
   by a key already in the partition moves nothing, as before; colouring by
   a key outside it adds that key to the partition.

## The rule, stated once

For one layer in a figure made per F ("One figure per"):

    partition keys = the layer's Group by  ∪  its Colour by
    one mark       = the records sharing a value of every partition key
    drawn as       = the record itself (one), or mean ± spread (several)
    a figure shows = every mark consistent with it

(Restated 2026-12-12, user-confirmed: the figure's keys are NOT forced into
every layer's partition, so a layer may be coarser than the figure, e.g. a
session mean shown in each trial's figure. The first shown layer sets the
figures, so its Group by always contains the figure's keys.)

Order never changes the marks. Order (the Grouping order list) only decides
how Group by keys nest on the axis and in panels.

## One flat list of keys (user, 2026-12-12)

"By making the experience feel flat to the user, they'll best be able to
impose whatever arbitrary order they want." Every thing that can split,
order, colour or fan out a plot is a KEY: a name with levels. The rail shows
one list of them and treats them alike: any key can be "One figure per", in
any layer's Group by or Colour by, and anywhere in the Grouping order.

Where a key's levels come from, per variable:

| Kind | Example | A variable carries it when |
|---|---|---|
| schema key | `task` | it is recorded at it |
| recorded variable | `Gender`, `WeightClass` | that variable joins onto it (recorded at or above it) |
| own column | `SegmentedEMG.Side` | the column is in its table |
| column names | `ColName` of `JointAngles` | it has several columns |
| derived from column names | `Joint`, `Side` from `LHIP` … `RANKLE` | a mapping column → level is defined for it |

The one rule that makes it flat: **a key is shared by NAME, and a layer
either carries it or does not.** A layer that carries the figure's key is
cut to that figure's level; one that does not is drawn in every figure
(the rule a subject-level `Mass` on per-trial figures already follows).
Layers never have to agree on where a key comes from, only on its name and
its level text.

### Derived keys from column names (replaces "at most one combine per source")

`PlotSpec.column_keys: {variable: {key name: {column: level}}}`:

    JointAngles:           Joint = {LHIP: HIP, RHIP: HIP, LKNEE: KNEE, …}
                           Side  = {LHIP: L, RHIP: R, LKNEE: L, …}
    JointAngles_SPMResults: Joint = {HIP: HIP, KNEE: KNEE, ANKLE: ANKLE}

- Several keys may be derived from one variable's columns at once. Columns
  sharing every derived level are one mark only if the layer's partition
  says so; nothing is averaged by defining a key.
- The source (`ColName`) stays a key of its own; a derived key does not
  replace it. Today's Combine (`LevelGroup`, which replaces its source and
  averages) is migrated to a derived key plus a Group by that omits the
  source: the same marks.
- The rail offers the identity mapping when a variable's column names are
  already the levels of an existing key (the SPM case), so matching two
  variables on `Joint` is one click.
- Default place in the Grouping order: innermost (columns are inside a
  record). Movable like any row.

### The user's check case (2026-12-12)

Schema `[subject, task, trial, cycle]`. `JointAngles`: fields `LHIP, RHIP,
LKNEE, RKNEE, LANKLE, RANKLE`. `JointAngles_SPMResults`: fields `HIP, KNEE,
ANKLE`, where L and R differ. Wanted: THREE figures, one per joint; in each
a mean ± spread line per side (L blue, R red) and red shading where they
differ.

- Keys: `Joint`, `Side` derived for `JointAngles`; `Joint` (identity) for
  the SPM variable.
- One figure per: `Joint`.
- Layer 1: `JointAngles`, Line, Group by `Side`, Colour by `Side` (pinned
  L blue, R red). Averaged over subject, task, trial, cycle.
- Layer 2: `JointAngles_SPMResults`, Shaded region. It carries `Joint`, so
  each figure gets its own column; no "pick one column" question arises.
- No schema change, no reshaping of the data.

What this needs beyond 4a-4e: derived keys (4f), a column-name key as a
figure level (4f), the Shaded region layer type (4g), and an axis line or
region cut to the figure's level of a key it carries (4g; stage 1's "pick
one column" then applies only when the figure does not already single one
out).

## What exists today, and what each becomes

| Today | Owner today | Becomes |
|---|---|---|
| `Layer.level`, `PlotSpec.mark_level` ("One … per"): a cut-off in the ordered key list | `model/levels.py` | Removed as stored settings. Migrated to `group_by`. The sentence is derived. |
| `PlotSpec.key_order`, `groups` (Grouping order) | `model/spec.py`, `roles.py` | Kept: nesting ORDER only. No longer decides what is averaged. |
| `PlotSpec.factor_variables` (Group by a variable, figure-wide) | `model/spec.py` | Kept as the figure's list of joined variables (so each is loaded once); a layer's `group_by` names which of them it uses. |
| "Arranged as": same axes / by colour / panels | `roles.py` | Kept for Group by keys. "by colour" writes the layer's `colour_by`. |
| `PlotSpec.color` (figure-wide, must be a grouping) | `model/spec.py` | Removed as a stored setting. Migrated to each drawn layer's `colour_by`. |
| `Layer.colour_by` (axis lines only) | `slots.colour_by_of` | Read by every layer. |
| Layers reduced apart and overlaid | `compiled.reduction_groups`, `reduce.compose` | Reused: `group_by` and `colour_by` join `REDUCTION_FIELDS`. |

## Design

### Spec

- `Layer.group_by: list[str]`: names of schema keys and of joined grouping
  variables (their factor names, as `key_order` already names them).
- `Layer.colour_by`: unchanged (a key's name or a `FactorVariable`).
- One owner of the rule: `model/partition.py`, `partition_keys(spec, layer,
  table) -> list[str]` (the union above, in nesting order) and
  `mark_sentence(...)` ("Each line is one task: the mean over subject,
  trial." / "Each line is one trial, because it is coloured by trial.").
  Everything that today asks `levels.settle` / `layer.level` /
  `spec.color` asks these instead.

### Migration (exact, at load)

A level is a particular set, so old specs convert without loss:

- `level = L` (or the figure's `mark_level`) → `group_by` = every key from
  the figure level down to and including L, in the spec's key order, plus
  the joined variables nested above L.
- `PlotSpec.color = C` → `colour_by = C` on every drawn layer.
- `summary = True` (the older flag) → the level it meant, then as above.

`PlotSpec.from_dict` does it (the reader of old shapes already:
`OLD_SHAPE_KEYS`); `to_dict` writes only the new fields. A golden test
holds a set of saved specs to the same resolved marks before and after.

### Reduction

Unchanged in kind: a layer is reduced by its partition keys. Today
`levels.settle` turns a level into roles; `partition_keys` replaces that
step. Layers whose partition or colour differ are separate reduction groups
and are overlaid (`reduce.compose`), which exists.

A categorical x axis shared by layers with different Group by sets is
refused with the reason (their ticks would not line up). On a numeric x
(lines, scatter, axis lines) any combination is drawn.

### The rail (Layer pane)

Replacing "One … per" and its hint:

- **Group by**: the keys and variables this layer's marks are split by, as
  removable chips, with "+ …" opening the existing picker (keys, columns of
  this variable, other variables). A new layer starts with every key of its
  variable below the figure level ("every record").
- **Colour by**: None / a key / a column of this variable / a variable
  (`ColourByRow.tsx`, on every layer).
- The backend's sentence under them (`capabilities.layers[].marks_text`),
  and **Spread** when it says "the mean over …".
- Shortcuts, since a chip list is more clicks than one select: "Every
  record" and "One per figure" buttons.

Figure pane: **Grouping order** stays, titled for what it now does (the
nesting order). "One mark per" (the figure's default level) goes; a new
layer's default is "every record".

## Stages

Order decided by the user 2026-12-12: 4d, then 4a, 4b, 4c, then 4e; 4f and
4g (added the same day for the joint-angle check case) follow, order open. One
stage = one commit, the suites run between them (grugbrain-principles.md).
Each: logging first, tests, then code. All in scistackplot / scistackplotdb
except the rail bullets.

### 4d. `Layer.group_by` replaces the level (first)

How it is built without rewriting the reduction: today a level is a CUT in
the nested key order (keys down to the level split the marks, keys below
are averaged), and a plot may re-nest its keys (`key_order`,
`reduce.layers.reorder_keys`, applied per reduction group). So any SET of
keys can be lowered exactly onto that machinery:

    nesting for this layer = [its Group by keys, in the figure's order]
                           + [every other key]
    its level              = the last of its Group by keys

`model/partition.py` owns that lowering and nothing else knows a level
exists. `levels.settle`, `roles.figure_level_roles`, `resolve` and the
renderers keep reading a nested table and a cut, unchanged.

Sub-stages, each a commit that leaves every suite green:

- **4d-1 (DONE 2026-12-12). The owner, reading today's fields.** `model/partition.py`:
  `group_keys(spec, layer, table)` (the set, from `layer.level` /
  `mark_level` / `summary` as they are today), `lowered(spec, layer,
  table)` (nesting + cut) and `mark_sentence`. `levels.inherit`, `settle`
  and `level_report` ask it. No behaviour change. Log: `[partition]
  <layer>: marks per [...], averaged over [...]`. Tests: the set equals
  today's level for every kind, at every level, with and without a
  `key_order`.
- **4d-2 (field DONE 2026-12-12; migration moved to 4d-5, see below). The field and the migration.** `Layer.group_by: list[str] |
  None` (None = every record), wire model, design / presets
  classification. `PlotSpec.from_dict` converts `level`, `mark_level` and
  `summary` to it; `to_dict` writes `group_by` only. `group_keys` reads
  the field. Golden test: a set of saved specs resolves to the same marks
  before and after; `test_restore`, `test_spec_wire`.
- **4d-3 (DONE 2026-12-12 with 4d-2, except the categorical-x refusal). Sets that are not a cut.** `lowered` re-nests per reduction
  group, so "group by task, averaged over subject" works without touching
  the figure's Grouping order; `group_by` joins `REDUCTION_FIELDS`. A
  categorical x shared by layers with different sets is refused with the
  reason. Tests: bars per task over subjects; two line layers with
  different sets in one figure.
- **4d-4 (DONE 2026-12-12; old fields go in 4d-5). Capabilities.** `layers[].group_by` (chosen, and the offers with
  refusal reasons: the variable's keys below the figure level, joined
  variables), `marks_text`. `levels`, `own_level`, `inherits_level`,
  `averages` and the figure's `mark_levels` go.
- **4d-5 (DONE 2026-12-12). The rail.** `GroupByRow.tsx` in the Layer pane (chips, "+ …",
  "Every record", "One per figure"), the sentence, Spread when it says
  "the mean over". "One … per" and the figure's "One mark per" removed.
  Both bundles rebuilt; the levels-first journey rewritten against the new
  rows, read from the DOM.
- **4d-6 (DONE 2026-12-12 with 4d-5). Followers.** Presets, saved plots, exported code (`for_each`
  keys, `groupby`), the Step by step view, docs
  (`plot-layers-and-levels.md`, `grouping-and-collapse.md`,
  `plot-studio-controls.md`, the walkthrough).

### 4a (DONE 2026-12-12). Colour through the same owner

`partition.colour_of(spec, layer)`: its `colour_by`, else `PlotSpec.color`.
Every reader of `spec.color` (15 in `roles.py`) goes through it. No
behaviour change. Log: `[partition] <layer>: coloured by <factor> (its own |
the figure's | nothing)`.

### 4b (DONE 2026-12-12). Colour by on line and scatter layers

`colour_by` in `REDUCTION_FIELDS`; the loader loads the colour factor with
the layer's variable (as the axis line does); a colour key outside the
partition is added to it; one legend block per factor; both renderers;
codegen (`hue=` per layer). Rail: the Colour by row on those layers.
Delivers: one layer by muscle, another by Gender, in one figure.

### 4c (DONE 2026-12-12). Colour by on categorical layers

Point, strip, bar, box, violin. The tick geometry of
`test_colour_is_paint.py` is extended first: a colour key outside the
partition adds a tick level.

### 4e (NOT DONE: recommended against, see "4e" below). Fold-in and removal

`PlotSpec.color` migrated to each layer's `colour_by` and no longer
written; axis lines use the common legend block and colour lookup
(`reference_colours` goes). Docs.

### 4f (DONE 2026-12-12, an 80/20 version: see "4f" below). Keys from column names

`PlotSpec.column_keys`, applied where a variable's table is loaded
(`reduce.layers`, beside `select_columns`): each derived key is a factor
column of that variable's rows. `ColName` and derived keys are rows of the
Grouping order, entries of `figure_levels`, and offers for Group by and
Colour by. `LevelGroup` migrated. Rail: "Keys from columns…" editor (a
table: column, then one cell per key), the identity offer. Fan-out over a
key that is not a schema key cannot be `for_each` keys: "Add to pipeline"
refuses with the reason, as it already does for a recorded variable.

### 4g (DONE 2026-12-12, as a mode of the axis-line layer). Shaded region layer

`PlotKind.AXIS_SPAN`, on the axis-line code path (`reduce.reference`):
per record a true/false vector along the axis (runs of true become spans)
or a list of `[start, end]` pairs. Direction, colour, opacity. An axis line
or region whose variable carries a key the figure fans out or panels by is
cut to that level first. Both renderers; tests on the check case above.

## Hot spots (grugbrain note)

`PlotStudio.tsx` is not touched (rows live in `LayerSettings.tsx`,
`ColourByRow.tsx`, a new `GroupByRow.tsx`). `reduce/resolve.py` and
`model/roles.py` are: 4a is a consolidation stage for them, so no other
feature should land in those files until 4a is in.

## Answered (user, 2026-12-12)

- Order: 4d first, then 4a-4c, then 4e. "One … per" is therefore replaced
  before any new colour control is added to drawn layers.
- Exporting axis lines to code: separate from this plan.

## Changes made while implementing

### 4d-1 (2026-12-12)

- `scistackplot/model/partition.py`: `inside_keys`, `group_keys`,
  `averaged_keys` (moved from `levels`), `lowered`, `mark_sentence`,
  `describe` (the `[partition] <layers>: marks per [...], averaged over
  [...] (stored as level L)` DEBUG line). `levels.settle` and
  `levels.level_report` ask it; the report gained `group_by` beside
  `averages`, for the effective level and for each offered one. No
  behaviour change. Tests: `scistackplot/tests/test_partition.py`.
- **Found: the figure does not always split a layer.** The rule above says
  partition keys = the figure's keys ∪ Group by ∪ Colour by. Today a layer
  drawn over another may be COARSER than the figure (decision D6: session
  means in every trial's figure of that session), so its marks are not
  split by the figure's key. To keep that, the rule for 4d-2 is: **a
  layer's marks are split by its own Group by and Colour by only; a figure
  shows every mark consistent with it.** The first shown layer still sets
  the figures, so its Group by always contains the figure's keys. This is
  the same "a layer either carries a key or does not" rule as the flat
  list of keys. CONFIRMED by the user 2026-12-12: this is the rule.
- **Found: what the other keys do differs by plot type.** For a line or
  scatter, a grouped key that is not the mark itself is drawn as PANELS;
  for a bar or box, grouped keys are nested x ticks (at most
  `MAX_X_LAYERS`, the rest panels). `levels.inside_roles` / `tick_keys`
  own that and are untouched: Group by says which keys split, "Arranged
  as" says how each is shown.
- **Not moved yet:** the DEFAULT level per plot type (`level_report`:
  deepest key for numeric, outermost inside key for bars, the old
  `summary` switch). 4d-2 turns each into a default Group by at migration.

### 4d-2 and 4d-3 (2026-12-12)

- `Layer.group_by: list[str] | None`. `[]` = one mark per figure; **None =
  not said**, and then `level` / `mark_level` / `summary` decide exactly as
  before. Set, it wins over all three. Wire model, design and presets
  classification, restore and wire fixtures, layer-table cache key.
- Lowering: `partition.nesting_for` (figure keys stay outermost, grouped
  keys next, averaged keys last) is applied per reduction group in
  `reduce.layers._group_key_order`; `levels._with_group_level` (called by
  `settle`, the one reader of `CompiledSpec.group_by`) turns the set into
  the level everything below already reads. `group_by` is in
  `REDUCTION_FIELDS`. Logs: `[partition] ... re-nests A -> B` (INFO),
  `[partition] ... group by S on keys K -> level L` (DEBUG).
- Tests `scistackplot/tests/test_group_by.py` (33): every level as its set
  resolves to the identical figures for line, bar, point and box at six
  figure/level pairs; bars per session over subjects with no key_order;
  lines per trial over sessions; two line layers with different sets; a
  layer coarser than the figure.
- **Changed: no migration in `from_dict`.** A level becomes a set only
  with the table's keys ("session" means [subject, session]), and a saved
  spec is parsed without a table. Also the rail still writes `level` until
  4d-5. So the old fields stay readable (None = "the level says it"), and
  the conversion happens in 4d-5, when the rail writes `group_by` from the
  set capabilities report (`level_report.group_by`) and clears the level.
  Saved plots keep working unconverted. `to_dict` writes `group_by` only
  when set.
- **Not done:** the refusal for a categorical x shared by layers with
  different sets (4d-3). Layers with different sets are separate reduction
  groups, as layers with different levels already are; whether a refusal
  is still needed is to be checked in 4d-4 with a bar + bar case.

### 4d-4 (2026-12-12)

- `levels.group_by_report` -> capabilities `layers[].group_by`:
  `{keys, stored, figure_keys, offers[{key, chosen, available, reason}],
  averages, every_record, marks_text}`, or None without a plot level. Read
  on the layer's OWN reduction group's table (a stored set nests it), so
  `level_report` now gets that group's keys too.
- The first shown layer is offered only the keys inside the figure
  (`figure_keys` always split it); a layer drawn over another is offered
  every key, so leaving a figure key out makes it coarser than the figure.
- Refused: a choice that would group a box / violin / histogram / density
  by every offered key (one record per mark).
- **Changed: the old fields stay until 4d-5** (`levels`, `own_level`,
  `inherits_level`, `averages`, the figure's `mark_levels`): the rail
  still reads them, and removing them now would break it for one commit.
- **Settled: no refusal for a categorical x shared by different sets.**
  Two bar layers grouped by [session] and [subject] are each averaged by
  their own set and drawn on one axis (tested). Nothing to refuse.
- **Not offered yet:** joined grouping variables that are not in the
  table. The keys offered are the table's (schema keys and the variables
  already joined by the figure's Group by). Adding one from the layer's
  row is 4a's "+ ..." (the same RPCs as Colour by).
- Tests: 8 more in `scistackplot/tests/test_group_by.py` (41).

### 4d-5 and 4d-6 (2026-12-12)

- `GroupByRow.tsx` + pure `groupBy.ts`; `setLayerGroupBy` (drops `level`,
  `summary`); "One … per" and the figure's "One mark per" removed with
  `setLayerLevel` / `setMarkLevel`; capabilities fields removed (see the
  doc). Both bundles rebuilt. Journeys rewritten against the chips.
- **Changed: chips, not chips + picker.** Every offered key is a toggle
  chip; there is no "+ …" picker in the row yet. A variable that is not
  joined is still added from the figure's "+ Group by a variable…".
- **Changed: a layer with nothing stored keeps its plot type's default**,
  not "every record" (decision 4). For a line or scatter the default IS
  every record. A bar defaults to one per outermost key inside the figure,
  and a box cannot be drawn from one record per mark at all, so "every
  record" for them would open on an unreadable or refused figure. To
  revisit with the user.
- **Behaviour change (intended by the rule):** with a stored set, moving a
  Grouping order row re-nests without changing what is averaged. The
  levels-first journey asserts it.
- Step by step view: reads none of the removed fields; unchanged.

### 4a, 4b, 4c (2026-12-12, one commit)

- **One owner, at the compile boundary.** `partition.colour_of(spec,
  layer)`: the layer's own Colour by, else `PlotSpec.color`.
  `compiled._compile_one` writes it to `CompiledSpec.color` once per
  reduction group, so the 15 readers in `roles.py` (and `capability`,
  `categorical`, `codegen`) were not touched: they already read the
  compiled colour. `colour_by` is in `REDUCTION_FIELDS`.
- **A colour key always splits the marks** (decision 5), in three places
  that each ask the same question of their own data: `levels.settle`
  (`partition.without_colour`: not averaged, so a line stays a line),
  `levels.tick_keys` and the no-level default in
  `roles.figure_level_roles` (an extra innermost tick level),
  `levels.group_by_report` (`coloured`, and the sentence "It is split by
  session too, because it is coloured by it.").
- **A variable or column as the colour** is loaded with the layer's
  variable: `reduce.layers._with_colour_grouping` adds it to that
  reduction group's joined variables.
- **Layers coloured by different keys** (`reduce.compose`): each keeps its
  own levels, placed after the previous key's in the palette
  (`ResolvedPlot.color_offset` / `color_total`, read by
  `render.base.palette_for`), and the legend's title names every key
  ("session / Condition"), the convention its other blocks already use.
  **Changed from "one legend block per factor":** one list, one joint
  title; no renderer-specific legend code was added.
- Exported code: a layer's key gives the same code as the figure's colour
  (`hue=`), tested for one coloured layer. Layers of several reduction
  groups export as they did before this stage.
- Rail: `ColourByRow` on every drawn layer under a figure level ("The
  figure's colour" when nothing is chosen).
- **Found in the browser:** a bar layer with nothing stored, coloured by a
  key, was refused ("not a grouping layer"). Fixed in the no-level default
  and pinned by a unit test.
- Tests: `scistackplot/tests/test_colour_by_layers.py` (14),
  `scistackplotdb/tests/test_layer_colour_by.py` (5, a recorded variable
  as the colour), the journey
  `test_a_layer_is_coloured_by_a_key_its_group_by_leaves_out`.

### 4g (2026-12-12)

- **Changed: no new `PlotKind`.** A shaded region is an axis-line layer
  with `Layer.span` set (`"mask"` or `"pairs"`, `spec.SPAN_MODES`), not
  `PlotKind.AXIS_SPAN`. `PlotKind.AXIS_LINE` is checked by name in about
  fifteen places (loader, capabilities, presets, the rail); a second kind
  would have had to be added to each. As a mode, the loader, Columns,
  finer-record gathering, Colour by and placement are shared unchanged.
  The rail: the layer's "Draw as" select (Lines / Shaded regions: true /
  false per sample / Shaded regions: start, end, …).
- `reduce.reference.spans_of(value, mode)` is the one reader of the two
  forms. A mask run is padded by half a sample either side (positions are
  sample numbers from 0, as a 1-D variable's own x axis is). The loader
  converts record by record BEFORE gathering finer records, so two
  records' masks never run together; identical regions are drawn once.
- Regions are drawn over averaged records (event LINES still are not: they
  belong to a trace, a region to none).
- **New: a record for the whole dataset** (a variable with no schema key
  and one record) joins onto every row (`join_reference`). Before, such an
  axis line was left out with "shares no key".
- **New: an axis line's own colour** (`Layer.colour`) paints its lines or
  regions; unset, a line takes its trace's colour and a region is grey.
  `STYLE_SETTINGS[AXIS_LINE] = (colour, alpha)`. A region's opacity is
  `SPAN_OPACITY` (0.3) x the layer's Opacity.
- Not done: "cut to the level of a key the figure fans out by" for a key
  that is not a schema key (it needs 4f's column keys). For schema keys it
  already holds: the join is on the keys both carry.
- Tests: `scistackplot/tests/test_shaded_regions.py` (15); the journey
  `test_where_the_muscle_is_on_is_shaded_across_the_trace` (DOM: one rect
  4.5 to 9.5, below the trace, red after the colour is picked).

### 4e (2026-12-12): not done, and why

The plan had `PlotSpec.color` migrated to every layer's `colour_by` and
removed. After 4a it is no longer a second owner: `partition.colour_of` is
the one place that weighs a layer's Colour by against it, and it reads as
"the figure's colour, for layers that name none". Removing it would touch
the "Arranged as: by colour" control, the exported code, and several
hundred tests that build specs with `color=`, for no change a user can
see. Likewise `reference_colours` (an axis line's own palette) works and is
tested; folding it into the marks' legend code is a refactor with no
behaviour change. Recommended: leave both. To confirm with the user.

### 4f (2026-12-12)

Built: `PlotSpec.column_keys = {variable: {key: {column: level}}}`;
`reduce.column_keys.apply_column_keys` (the one owner) gives the variable's
table one plain factor column per key (`FactorInfo.derived_from`), with a
depth, where the loader reads the variable (`reduce.layers._build_layer`
and `_attach_axis_lines`). Nothing downstream is special-cased: the keys
are in `roles.hierarchy_keys`, so they are figure levels, Group by chips
and Grouping-order rows through the code that already serves a joined
recorded variable. The one rule added: a table whose names were read as
keys has its column factor AVERAGED within each mark instead of one panel
per column (`roles.figure_level_roles`).

- An axis line that carries a derived key the drawn rows also carry is
  placed by it, and is not asked to "pick one column" when the key singles
  one out (SPM's HIP / KNEE / ANKLE columns on a figure per Joint).
- Rail: `ColumnKeysEditor.tsx` under a slot's Columns fold (a grid: one
  row per column, one text cell per key; + add a key, rename, remove).
  `columnKeys.ts` holds the pure edits. Colour by lists the keys under
  "Keys from column names".
- **Changed: where a key nests.** A derived key starts INNERMOST (a column
  is inside a record), so existing figure levels keep their meaning.
  Choosing it under One figure per moves it to the front of `key_order`
  (`layers.ts setFigureLevel`), because "one figure per Joint" nested under
  subject and trial gave a figure per subject x trial x Joint in the
  browser. A library caller sets `key_order` itself, as for a joined
  variable.
- "Add to pipeline" with one figure per derived key is refused by the
  existing non-schema-key refusal (tested, no new code).
- **Not built:** migrating `LevelGroup` (Combines) onto this; an "identity"
  shortcut beyond the default (a new key already starts with every column
  as its own level, which IS the identity); keys offered to Colour by for
  axis-line layers; a derived key on a variable that is not a table
  (noted on the layer, left as is). A key name that collides with a schema
  key is refused with a note.
- Tests: `scistackplot/tests/test_column_keys.py` (11, the user's joint
  case end to end incl. the shaded SPM region), `scistackplotdb/tests/
  test_column_keys_db.py` (4), `columnKeys.test.ts` (4), journey
  `test_keys_read_from_column_names_make_a_figure_per_joint_coloured_by_side`.

### 4e, decided 2026-12-12: the figure's colour stays

The user needs a colour factor settable per figure AND per layer, so
`PlotSpec.color` is not a duplicate: it is the figure's default, and
`Layer.colour_by` the layer's override. `partition.colour_of` is the one
rule between them. 4e (removing the field) is dropped.

Checked that every consumer follows the rule (override and fallback, bar
and line): the drawn figure, `capabilities` (`grouping.color`,
`marks[].color`) and the exported code's `hue` agree. Pinned in
`scistackplot/tests/test_colour_by_layers.py`. Two layers painted
differently are two reduction groups: the exported code draws the first
and names the other as not drawn (existing, stated limitation).

Found and fixed in the rail: switching a combine's slot, renaming a
combine and removing a grouping variable moved the FIGURE's colour to the
new name and left each layer's Group by / Colour by naming the old one (the
backend then refused the plot with a RoleError). `columnKeys.ts
layersFollowingKey` is the one place a layer follows a key.

Fixed after: the rail's read-only texts ("Coloured by X" in Colours, the
Structure summary, "(● X)" on the x shelf) read `sidebarGroups.paintedBy`
(the backend's `capabilities.marks[].color`), not `spec.color`. Left: no
guard against a future direct read of `spec.color`
on an uncompiled spec (options 1 and 2 of the discussion).
