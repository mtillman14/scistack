# Plan: axis lines honour Columns, gather finer records, and colour by a factor

Status: APPROVED 2026-12-12 with the three recommendations (Q1 override,
Q2 cap 1000, Q3 one line per record). Stages 0-3 IMPLEMENTED 2026-12-12;
see "Changes made while implementing" at the end. Stage 4 has its own plan:
`.claude/plan-layer-group-by-and-colour-by.md`.

## The request (user, 2026-12-12)

Check gait event timing: draw `FilteredEMG` per trial as a Line, and
`SegmentedEMG.startHSidx` (one heel-strike sample index per cycle record) as
vertical lines on it, the `Side == "L"` rows one colour and the `"R"` rows
another.

On colour (user, same day): any coloured mark must be colourable by

- a column of its own variable's table (`SegmentedEMG.Side`),
- any other Variable Variant (`Gender` M/F, a categorical `WeightClass`),
- a schema key.

## What the log shows (scistack-debug.log 2026-12-12 15:11)

| Attempt | Result | Cause |
|---|---|---|
| `SegmentedEMG` as a Line layer | left out | recorded per `cycle`, `FilteredEMG` per `trial`: cannot stack (correct) |
| same, Columns = `startHSidx` | left out | scalar vs 1-D (correct) |
| `SegmentedEMG` as an Axis line | "holds up to 1635 values per record" | gap 1 below |

## The three gaps

1. **Columns ignored.** `reduce.layers._attach_axis_lines` calls
   `table_for` + `narrow_slot` but never `select_columns` (the one reader of
   `Slot.columns`). The GUI keeps the slot on a kind change
   (`layers.ts setLayerKind`), so the selection is stored and then not read.
   All 11 fields load; `own.measure_names[0]` is a `segmented_data.*` trace.
2. **Finer records dropped without a word.** `reference.join_reference` does
   `values.drop_duplicates(subset=on)` where `on` is the keys the lead table
   has (`subject, session, task, trial`). A per-`cycle` variable keeps its
   first cycle per trial; the rest vanish with no log line.
3. **No colour of its own.** `ReferenceMark.color_level` is the colour level
   of the trace the line sits on (`reference_marks`, `render.base.
   reference_color`). The text column `Side` is split off as
   `SegmentedEMG (text)` and never reaches the axis line.

## What already exists and is reused

- `select_columns(table, slot)`: the column cut, with its notes and log.
- `FactorVariable(variable, column, variant)`: "a variable, or one column of
  it, at one variant, as labels". The source already attaches it to any
  variable's table: an own column is carried on each row
  (`ScidbSource._own_column_groups`), another variable is joined on shared
  keys with a coarser one broadcast (`_attach_factor_variables`). Schema keys
  are already columns of every table.
- `groupable_variables` / `groupable_columns`: what may label a measure, with
  refusal reasons. The picker for "Colour by" asks these.
- `slots.MAX_EVENT_LINES`, the event-line path of `reference_marks`
  (one line per element of an array cell), `palette_for`.

So "colour by" needs no new join: it is `table_for(slot.variable,
[colour factor])` and the name of one column of the result.

## Design

### One concept, one owner: `Layer.colour_by`

`Layer.colour_by: FactorVariable | str | None` in `model/spec.py`.

- `str`: a schema key of the layer's variable.
- `FactorVariable`: an own column or another variable's variant.
- `None`: as today (the layer's paint, or the figure's `PlotSpec.color`).

One reader, `slots.colour_factor(spec, layer)`, returns what paints a layer:
its `colour_by` if set, else `spec.color`, else nothing. Loader, resolve,
capabilities and the GUI ask it; none reads the field directly.

Stages 1 to 3 give this to axis-line layers. Stage 4 gives the same field to
drawn layers (Q1).

### An axis line's values: one list of events per lead record

Keep the existing join (filters, figure fan-out and facets then apply to
axis lines for free, as today). What changes is what is joined:

- Variable at the lead's keys or coarser: unchanged (one value, or its own
  1-D list).
- Variable FINER than the lead rows (extra keys, here `cycle`): gather its
  values per shared-key location into one array, in key order. It is then
  exactly the 1-D event case that exists. `MAX_EVENT_LINES` is checked on the
  gathered list (Q2).
- With a colour factor: a second cell column `<variable>__colour`, an array
  of labels parallel to the values. `reference_marks` writes each
  `ReferenceMark` with `color_level` = its label and a new `color_factor`
  naming the factor. `reference_color` picks the colour from that factor's
  palette instead of the trace's. No label: today's behaviour.

A finer scalar under Summary is refused with the existing
`reference.EVENTS_AVERAGED` reason.

## Stages

Each stage: logging first (NOTE 2), tests, then code. All in `scistackplot`
/ `scistackplotdb` except the last bullet of stages 3 and 4 (NOTE 3).

### Stage 0: say what is lost today

- `join_reference`: WARN `[reference] <var>: N of M record(s) dropped, it is
  recorded per [...] and this figure's rows per [...]` when
  `drop_duplicates` removes rows.
- `_attach_axis_lines`: DEBUG the slot's `columns` and the measure chosen.
- Test (red until stage 2): a per-cycle scalar on a per-trial line.

### Stage 1: Columns on an axis line

- `_attach_axis_lines`: `select_columns(table_for(...), slot)` before
  `narrow_slot`; notes go to the layer's row.
- More than one column left: note "Pick one column of <var> for the line
  positions (Columns)." and draw nothing, rather than taking the first.
- `plot_service.slot_candidates(slot="axis_line")` and
  `capabilities.references[].problem` judge the shape AFTER the column cut
  (one owner: a small `slots.axis_line_shape(table, slot)`).
- GUI: confirm the Columns fold shows for an axis-line layer
  (`LayerSettings.tsx`); it is drawn per slot, so likely already there.
- Tests: `test_event_lines.py` (column cut, several columns refused),
  `test_layers_compose.py` workflow with a table-valued variable.

### Stage 2: a finer variable draws one line per record

- `_attach_axis_lines`: when the variable's keys are a strict superset of
  the lead's, group by the shared keys and gather (`vector=True`). The
  cap check moves after the gather. `MeasureInfo.keys` = the shared keys.
- `join_reference`: no change beyond stage 0 (it receives one row per
  location again, so the warning goes quiet).
- Log: INFO `[layers] axis line <name>: gathered N record(s) per [...] into
  up to K event(s) per <lead level>`.
- Docs: `plot-layers-and-slots.md` "Event lines" section; walkthrough text
  ("one number per record, a short list, or one number per finer record").
- Tests: per-cycle scalar on a per-trial trace gives one line per cycle;
  location filter and facets still apply; Summary refuses with the reason;
  over the cap refuses with the count.

### Stage 3: colour an axis line by a factor

- Spec: `Layer.colour_by` (+ `to_dict` / `from_dict`, `validate`: a name the
  variable does not carry is refused with what it does carry).
  `slots.colour_factor`.
- Loader: `_attach_axis_lines` loads with `[colour factor]` when it is a
  `FactorVariable`, and writes `<variable>__colour`. A factor that cannot be
  attached is a layer note, lines drawn uncoloured.
- `reference_marks` / `ReferenceMark.color_factor` / `reference_color`:
  as in Design. Levels and palette come from the existing colour owner
  (`docs/claude/plot-colors.md`); read that doc before coding.
- Legend: one entry per level, titled with the factor, dashed like the
  lines. Both renderers (`render/mpl.py _draw_references`, `plotly_.py`).
- Capabilities: `layers[].colour_by` = the offers (schema keys of the
  variable, own label columns, `groupable_variables`), each with a refusal
  reason; `[layers] colour_by offers for <layer>: N offered, M rejected`.
- GUI (`LayerSettings.tsx`, `layers.ts setColourBy`; not `PlotStudio.tsx`):
  a "Colour by" row under the colour swatch: None / keys / "a column of
  <var>…" / "a variable…" (the existing Group by picker, which already asks
  for column and variant). The swatch greys while set.
- Tests: `test_event_lines.py` (own column, joined variable, schema key;
  two levels give two colours and a legend), `scistackplotdb/tests/
  test_layers_compose.py` (Side on the user's shape of data), a Playwright
  check of the row and the legend in the live DOM.

After stage 3 the user's figure works: Line `FilteredEMG`; Axis line
`SegmentedEMG`, Columns = `startHSidx`, Colour by = column `Side`.

### Stage 4: the same "Colour by" on drawn layers (needs Q1)

Today a drawn layer is coloured by `PlotSpec.color`, figure-wide, and only
by something in the Grouping order. That already covers schema keys, own
columns and other variables, but not "this layer by ColName, that one by
Side". Stage 4 makes `Layer.colour_by` win over `spec.color` for line,
point, strip, bar, box and violin layers, through the same
`colour_factor` reader. It touches `resolve`, both renderers, the legend
(one block per factor) and codegen, so it gets its own plan once Q1 is
answered.

## Not in this plan

- Exported code still omits axis lines (`codegen.py:538`, an existing
  limit with its own warning). Unchanged.
- No unit conversion: `startHSidx` is drawn at its number on the x axis the
  lead layer has. If that axis is seconds, the lines are misplaced; the
  existing unit check refuses only when both units are declared.

## Open questions

- **Q1.** Per-layer "Colour by" on drawn layers (stage 4): should it replace
  the figure-wide colour, or sit beside it as an override? Recommended:
  override, so existing saved plots draw unchanged.
- **Q2.** The cap of 100 events per record (decided 2026-12-10 after 130,120
  lines took 535 s). A 6-minute walk has several hundred heel strikes per
  trial. Recommended: raise to 1000 and count it per lead record after the
  gather; the 130k case stays refused.
- **Q3.** A finer scalar becomes one line per record (stage 2). The module
  docstring of `reduce/reference.py` says a finer variable gives a mean line
  and band, though the join made that unreachable. Recommended: one line
  each under Individual, refused under Summary; the docstring is corrected.

## Changes made while implementing (2026-12-12)

- **The join keys.** A scidb table carries a column for every schema key of
  the dataset, empty below the variable's own level, so "the keys the trace
  rows have" must be its `schema_levels`, not its columns. Found by the
  real-database test (0 lines drawn); the unit tests could not see it.
- **A coloured line is always gathered**, so it is an event line even at
  one value per record (refused under a Summary like any event line).
- **`slots.colour_by_of`** is the reader (the plan called it
  `colour_factor`); it does not fall back to `PlotSpec.color`, because a
  drawn layer does not read it yet (stage 4).
- **Offers** come from the existing Group by RPCs asked for the line's
  variable; no new RPC and nothing added to `capabilities.layers[]`.
  Another variable's wide table lists its columns when chosen in the
  select ("… list its N column(s)…"), not on the canvas picker.
- **Colours**: `reference.reference_colours` → `ResolvedPlot
  .reference_colors`; legend entries read "Side: L".
- **A key the variable is not recorded at** (all-null column) is noted and
  the lines drawn uncoloured.
- **Layers list**: an axis line is no longer tagged "no data" when it
  draws (it never has rows of its own); "note" when it has a note.
- **Not done**: the variant of another variable is the latest, with no
  control to change it in the row; exported code still omits axis lines.
- Tests: `scistackplot/tests/test_axis_line_columns_events_colour.py`,
  `scistackplotdb/tests/test_axis_line_heel_strikes.py`,
  `scistack-gui/tests/e2e/test_plot_axis_line_heel_strikes_journey.py`
  (DOM: the select's options, the painted lines' colours, the legend),
  `layers.test.ts`.
