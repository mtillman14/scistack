# Plan: key names in tooltips and the rail, ColName beside derived keys, comparison keys

Drafted 2026-12-13 from the user's four notes on Plot Studio. Not started.

## The plot this must make possible

One figure per `cycle`. One panel per `ColName` (RHAM, LHAM, ...). Each panel
holds one line, coloured by a two-level key `Ipsi` / `Contra`:
`SegmentedEMG.side == muscle_side` is Ipsi, otherwise Contra. Half the panels
are one colour and half the other, and the colours mean the same thing on an
L cycle and an R cycle.

Today this fails twice: ColName cannot be a panel once a column-name key
exists, and no key says "the two keys agree".

## What was found (read from the code and `scistack-debug.log`)

| Note | Cause | Where |
|---|---|---|
| 1. Tooltip is `RHAM \| 1 \| R` | A line's `hovertext` is the series id, the levels joined with `SERIES_SEPARATOR`. No key names. | `render/plotly_.py` `_line_traces`, `_band_traces`; `_level_hover` does the same for x ticks |
| 2. ColName cannot be a panel | Two rules. `roles.figure_level_roles` sets the column factor to COLLAPSE whenever the table has a column-name key (log: `fields=['ColName'] -> averaged (keys read from their names)`). And `roles.hierarchy_keys` leaves field factors out, so "One line per" never offers ColName. A stored panel placement is then overruled (log: `ColName is arranged as facet but the Group by averages it: averaged`). | `model/roles.py` |
| 3. `side`, not `SegmentedEMG.side` | The factor's NAME is the bare column (`FactorVariable.factor_name`, on purpose: exported code receives the column under that name). The qualified text exists (`FactorVariable.label`) but only where= rows show it, through a GUI-side helper. `GroupByRow`, the panel list and the key order show the raw name. | `model/spec.py`, `KeyComparisons.tsx`, `GroupByRow.tsx` |
| 4. No boolean key | A derived key maps ONE source's levels. Comparing two keys exists only as a filter (`PlotSpec.key_matches`, `reduction.MatchKeys`). | `model/derived.py`, `reduce/derived_keys.py`, `reduce/reduction.py` |

## Stages (one commit each; the user runs the suites between)

### Stage 1. One owner for what a key is called

- Owner: `FactorInfo.label` / `FactorInfo.display` (both exist). Set the
  label to `FactorVariable.label` where a grouping column is joined into the
  table. The factor's name does not change, so roles, `key_order`,
  `key_matches`, saved plots and exported code are untouched.
- Backend text reads `display`: `partition.mark_sentence` and `mark_label`
  callers, the "paints nothing" sentence in `levels.group_by_report`,
  `role_labels.role_caption` ("Only where: muscle_side = SegmentedEMG.side"),
  legend and axis titles (these already fall back to `display` through
  `DisplayText.name`).
- Capabilities: every place that sends a key name also sends its `label`
  (`group_by.offers[]`, `figure_levels[]`, `nesting[]`, `factors[]`).
- GUI: one helper `keyLabel(capabilities, name)`. `GroupByRow`,
  `ColourByRow`, `PanelKeys`, the key order rows and `KeyComparisons` use it;
  the private `label` in `KeyComparisons.tsx` is deleted.
- An alias for the key (Labels section, `[aliases]`) still wins on the figure.
- Log: `[key_names] {side: SegmentedEMG.side}` (DEBUG) once per table.
- Tests: `scistackplot/tests/test_key_display_names.py` (sentence, caption,
  legend title, offers); a DOM assertion added to
  `test_plot_key_comparison_journey.py` that the chip reads `SegmentedEMG.side`.

### Stage 2. Tooltips name their keys

- Owner: `render/base.mark_hover(resolved, rows)`, returning
  `ColName=RHAM; trial=1; SegmentedEMG.side=R`. Key text from Stage 1, level
  text from `DisplayText.level`.
- It lists the keys that identify the mark: the panel's keys, then the
  series layers (the colour key included). Keys averaged into the mark are
  not listed. Figure keys stay in the figure title.
- Readers: `_line_traces`, `_band_traces`, `_level_hover` and the two other
  `LEAF_SEPARATOR` sites in `plotly_.py`; `sample_hover` moves onto it, so
  there is one separator. The series id itself is not changed (it is identity).
- Tests: `scistackplot/tests/test_mark_hover.py` (line, band, bar with nested
  ticks, sample overlay); one journey reads the trace's hover text.

### Stage 3. ColName stays a key when column-name keys exist

- Rule: once a table has a column-name key, its column factor is an ordinary
  key: a chip in "One line per", a row in "One panel per" and in the key
  order. Not ticked, it is averaged, which is what is drawn today, so plots
  that exist draw the same.
- `roles.hierarchy_keys` admits a field factor that keys were derived from
  (`derived_keys.derived_fields`, the existing owner). `apply_derived_keys`
  gives that factor a depth inside its column keys (a column is finer than
  the Muscle it belongs to).
- The forced COLLAPSE in `roles.figure_level_roles` is removed: the layer's
  Group by decides, as for every other key.
- Guard: a layer with no stored `group_by` must not start with ColName
  ticked. Pinned by the existing `test_derived_keys_figures.py` passing
  unchanged.
- Log: `[figure_level] fields=['ColName'] -> a key (ticked | averaged)`.
- Tests: new cases in `test_derived_keys_figures.py`: ColName ticked and
  placed in panels gives one panel per column with a column-name key still
  colouring; ColName unticked equals today's numbers.
- Not built: colouring by `muscle_side` when only ColName is ticked. The
  existing "Tick X too" button covers it.

### Stage 4. Comparison keys (Ipsi / Contra)

- Definition, same shape plus one field:
  `{"IpsiContra": {"source": "muscle_side", "compare_with": "side",
  "levels": {"equal": "Ipsi", "differ": "Contra"}}}`.
  `model.derived.DerivedKey` gains `compare_with`; `equal` / `differ` are the
  only two level names such a key has.
- Owner of what it does: `reduce.derived_keys.apply_derived_keys`, in a
  second pass after the mapping keys, so a comparison may name a derived key.
- Owner of "two keys agree": `reduction.MatchKeys`. Its text comparison is
  lifted into one method that both `mask` (the filter) and the new key read.
- A row missing either side gets no level and is left out with a layer note,
  as an unmapped level is today. A side the table lacks: the key does not
  apply (DEBUG line).
- Level order is `[equal, differ]`, so Ipsi always takes the first colour.
- A joined column on the right (`SegmentedEMG.side`) is joined through
  `PlotSpec.factor_variables`, exactly as where= does it.
- GUI: `DerivedKeysEditor` gets "+ Key from a comparison...": name,
  `[key] = [key or Variable.column]`, "when equal" and "when different" text
  boxes. Offers from `useGroupingOffers` (the loader where= uses).
- A where= filter on the same pair leaves the key one level: reported as a
  `data_warnings` entry.
- Log: `[derived_keys] <variable>: IpsiContra = (muscle_side == side):
  n Ipsi, m Contra, k left out`.
- Tests: `test_derived_keys_owner.py` (hand-worked rows, missing side, key on
  a derived key), `scistackplotdb/tests/test_comparison_key_db.py` (a column
  of another variable on a real database), `derivedKeys.test.ts`.
- Not built: more than two levels, `<` / `>`, exported code (it already does
  not print derived keys), a Stat Studio editor.

### Stage 5. The example plot, end to end

- e2e journey `test_plot_ipsi_contra_panels_journey.py`: one figure per
  cycle, ColName ticked and in panels, coloured by the comparison key. Reads
  from the DOM: one panel per column, one line per panel, two colours, and a
  tooltip with key names.
- Docs: `plot-layers-and-levels.md` (Derived keys), `derived-keys-project-store.md`,
  `plot-studio-controls.md`, `plot-text-and-labels.md`.
- Both vite bundles rebuilt.

## Open decision

Where a comparison key is stored.

- (Recommended) Stage 4 stores it in the plot only (`PlotSpec.derived_keys`).
  The right side is usually a column of another variable, and only a plot
  can join one.
- Later, if wanted: the project store. `_derived_key` needs a `compare_with`
  column, and a plot that uses the key must join the column itself, so the
  key has to carry `Variable.column` and trigger the join.


## As built (2026-12-13)

All five stages are implemented. Where the build differs from the text above:

- **Stage 3.** `ColName` was NOT made a hierarchy key (that changed existing
  drawings: lines became bands, columns split by default). Instead "One line
  per" offers it innermost, unticked; ticked, it gives a panel per column
  (`CompiledSpec.split_fields` -> FACET). It is not offered as a figure level.
- **Stage 4.** Comparison keys are stored on the plot only (user's decision).
  The editor shares its two key pickers with the `where=` row
  (`useKeyPairs.tsx`).
- **Found by the browser journey.** The figure title named the joined column
  by its bare name; it now reads `Segmented.side=L` (`DisplayText.figure_title`).
- **Known gaps.** Exported plot code does not print derived-key definitions.
  A column joined for a comparison key stays joined after the key is removed
  when a layer's Group by names it (a figure level above it does that).

## Future work (user, 2026-12-13; not designed here)

How derived keys and the rest of a plot's settings are SAVED (all bundled
together, or as separate portions) will be designed later. Nothing in this
plan decides it; comparison keys living only in the plot is a placeholder.
