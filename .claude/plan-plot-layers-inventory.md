# Stage 0 inventory: plot layers rewrite

Companion to `.claude/plan-plot-studio-data-pane-cleanup.md` (rev 4).
Taken 2026-12-09 on branch `plot-studio-layers-and-levels` (uncommitted
working tree included). This is the checklist: every later stage ticks off
the rows it finishes. Counts are grep hits, a size signal only.

## Method

Script (re-run it before each stage): `bash .claude/plan-plot-layers-inventory.sh`
(lists land in `$TMPDIR/plot-layers-inventory/`; `matrix.txt` is the per-file table).
A copy of the patterns:

| Tag | Concept that moves | Pattern (abridged) |
|---|---|---|
| A | the main variable | `y_measure`, `measures[0]`, `.measures`, `"measures"` |
| B | variant rows | `variant_sets`, `VariantSet`, `defined_sets`, `set_name(` |
| C | x variable | `x_measure`, `xMeasure` |
| D | custom extra slots | `custom.inputs`, `data_params` |
| E | axis lines | `references`, `ReferenceLine`, `attach_references`, `reference_marks` |
| F | layer factor | `VARIANT_FACTOR`, `"Variant"`, `PANEL_FACTOR` |
| G | style → layer | `line_weight`, `sample_weight`, `marker_size`, `mark_color`, `alpha` |
| H | kind options → layer | `histogram`, `regression`, `kde`, `categorical`, `bar`, `cell_statistic`, `index_column` |
| I | statistics → layer | `aggregate`, `show_sample`, `join_sample`, `sample_color`, `sample_in_legend`, `comparison` |
| J | kind → layer | `spec.kind`, `PlotKind`, `setKind` |
| K | saved plots per variable | `list_saved_plots`, `save_plot(`, `scope_column`, `SavedPlot` |
| L | pins / "latest" | `variant_selection`, `default_pin`, `CodeIsLatest`, `latest_column`, `follow_latest`, `frozen` |
| M | describe per variable | `plot_describe`, `stackable_*`, `joinable_with`, `openedVariable` |
| N | custom plot type | `custom.function`, `CustomPlot`, `custom.options`, `as_table` |

Totals (source / tests): A 311/828 · B 223/367 · C 149/42 · D 33/21 ·
E 74/46 · F 25/71 · G 105/86 · H 433/122 · I 282/150 · J 524/872 ·
K 102/70 · L 211/164 · M 64/22 · N 244/317.
**167 source files and 222 test files** match; after removing false hits
(below), **~115 source files** are real.

## False hits (checked, not part of this work)

`as_table` and `.kind` and `alpha` are also scidb / canvas / stats words:

- `scimatlab/**` (for_each `as_table`), incl. its 25 test files. **No MATLAB
  plot generator exists**; nothing to change there.
- GUI canvas/sidebar: `components/DAG/*`, `Sidebar/*` (incl. the sidebar
  mini plot `VariablePlot.tsx`, its own data, not a PlotSpec), `dialogs.tsx`,
  `FailuresPanel`, `RunReport`, `Tunables`, `history.ts`, `undo.ts`,
  `sidePanel`, `keyOrderSuggestion`, `SchemaKeysDialog`, `schemaKeysResult`,
  `apiParams.typecheck.ts`, `StatStudio/GridTable.tsx`, extension
  `session/versionCheck/webviewBuild.ts`.
- GUI Python: `run_service`, `execution_service`, `matlab_command_*`,
  `adoption`, `domain/{ports,run_options,variant_resolver,graph_builder}`,
  `scope_service`, `schema_keys_service`, `project/library_functions`,
  `runtime/stdin_reader`, `code_export_service` (pipeline export, not plots).
- `scistackstats/{run,engine,explain}.py` (`alpha` = significance level),
  `scistackstatsdb/endpoint.py`.

## Real readers, by module → target

Legend for the target column: **S1** spec, **S2** loading, **S3** readers,
**S4** capabilities, **S5** level default, **S6** entry points/saved,
**S7** exports, **S8** presets, **S9** GUI.

### scistackplot — model

| File | Tags | Target |
|---|---|---|
| `model/spec.py` | A11 B11 C2 D1 E9 G8 H42 I18 J30 L10 N11 | S1: `Layer`, `Slot`, `PlotSpec.name/layers`; delete `measures`, `variant_sets`, `x_measure`, `references`, `custom.inputs`, moved style/option/stat fields; `y_measure` deleted LAST; old-shape refusal in `from_dict`; `is_empty` = no layers; `CustomPlot` docstring (no first slot) |
| new `model/slots.py` | — | S1: `slots_of(kind)`, `family_of(kind)`, `is_axis_line(layer)` (one owner each) |
| `model/capability.py` | A18 B14 C30 E4 H14 I8 J72 L12 M1 | S4: per-layer kinds/availability, family refusal, `slot_candidates`, `mark_plan` per layer, panels; x–y offers become an `x` slot |
| `model/roles.py` | A21 B9 C12 F5 G1 H14 I31 J42 N3 | S3/S5: `default_spec` → default layer + level default (1-D deepest, scalar one above); `figure_level_roles` by family; `role_for_new_grouping`, collapse defaults per layer stats |
| `model/design.py` | A2 B2 C2 E2 H4 I12 | S1: `DESIGN_FIELDS` for `layers` and the moved fields |
| `model/presets.py` | A17 B1 C1 E1 G5 H6 I4 J16 N3 | S8: `FIELD_CLASSES` → whole-plot + one layer template; `_fit_plot_type`/`_settle_custom` per layer |
| `model/restore.py` | A8 B2 I13 | S6: saved-plot restore notes per layer |
| `model/table.py` | A5 H5 L10 N1 | S2: `latest_column` (per-location latest) → removed from slot defaults; one project-wide latest |
| `__init__.py` | A2 B6 E2 F2 G2 H11 J7 N6 | S1: public exports (`VariantSet`, `ReferenceLine`, `variant_set` out; `Layer`, `Slot` in) |

### scistackplot — reduce

| File | Tags | Target |
|---|---|---|
| `reduce/variants.py` | A2 B27 F6 H1 L75 | S2: per-slot narrowing to ONE variant; `resolve_selection` "latest" = one version project-wide (+ `[layers] latest` log, Not plotted reason); `short_label`; `Layer` factor; `_apply_default_pin` removed |
| `reduce/resolve.py` | A31 B3 C8 E10 F3 G4 H63 I35 J47 | S3: dispatch per layer kind; colour precedence (key palette vs layer colour); weights per layer; axis-line layers; `figure_position` |
| `reduce/reducer.py` | A5 H30 I1 J5 | S3: per-layer reduction (aggregate/options per layer) |
| `reduce/categorical.py` | A22 C2 H11 I1 J10 | S3: per-layer y; refusal "x measure on categorical" becomes slot-shape check |
| `reduce/reference.py` | A3 C1 E13 I2 | S2/S3: reads axis-line layers; `reference_problem` against the target panel's slot units |
| `reduce/panel_assignment.py` | A1 B6 F1 | S3: anchors by layer name; conflicts on x AND y units |
| `reduce/compare.py` | A1 C1 H18 I11 J1 | S3: `comparison` per layer |
| `reduce/ylimits.py` | A2 H11 I12 J2 | S3: whole-plot limits over all layers' marks |
| `reduce/cell.py` | A8 B1 C2 H5 J1 | S3: `cell_statistic` per layer |
| `reduce/diffbars.py` | C2 G3 J9 | S3: marks carry their layer |
| `reduce/resolved.py` | E2 H1 I9 J3 | S3: resolved per layer |
| `reduce/weights.py` | G10 J3 | S3: weights per layer |
| `reduce/temporal.py` | A4 C5 | S3: datetime per slot (x or y) |
| `reduce/bins.py`, `fits.py`, `kde.py`, `reduction.py`, `stacking.py`, `chain.py`, `groups.py` | H/J/A/C | S3: options read from the layer |
| `reduce/chain.py` | A2 C1 H3 | S2: measures to load = every slot of every layer |

### scistackplot — render, text, sources, export

| File | Tags | Target |
|---|---|---|
| `render/base.py` | G3 H1 I13 J11 | S3: per-layer weights/colour; `shaded_color` |
| `render/mpl.py`, `render/plotly_.py` | A1 E2–3 G5–6 H4–6 I1–5 J19–26 | S3: per-layer kind/weights; axis titles per slot role; references from layers |
| `text/colors.py`, `text/aliases.py` | G3 I5 / G1 I4 | S3: `[colors.Layer]`; layer colour wins only without Colour by |
| `sources/base.py` | A3 B1 C9 H1 M4 | S2: `DataSource.load(layers)`; `joinable_with` → slot candidates |
| `sources/csv.py`, `frame.py`, `dedup.py` | A/H/M | S2: CSV slots = columns, no variants (one implicit variant) |
| `export/codegen.py` | A42 B8 C26 E2 F3 G21 H33 I34 J63 L3 N1 | S7: emit `layers=[Layer(...)]`; `extract_spec` round trip; axis lines no longer WARN-dropped |
| `export/custom.py` | A2 B7 C1 D6 G2 I3 J11 N28 | S7: `plot_type_call` / `prepare` bind every slot equally; `plot_type_data` one table per slot |
| `export/plot_data.py` | A18 C5 H5 I2 J6 | S7: Save data with a `Layer` column |
| `export/reduction_code.py` | A1 H7 | S7 |

### scistackplotdb

| File | Tags | Target |
|---|---|---|
| `source.py` | A21 C16 H2 L19 M8 | S2: per-slot load + one-variant narrowing + schema-key join with broadcast; lift "x pairs with ONE y" refusal; `stackable_report`/`joinable_with` → `slot_candidates` |
| `variants.py` | A1 B10 F2 L3 | S2: `variant_set(...)` → `Slot`/`Layer` helpers for scripts |
| `saved.py` | B18 K33 L12 N5 | S6: scope per project, unique name, `unique_plot_name`, stable plot id; `follow_latest`/`frozen` per slot |
| `endpoint.py`, `figure_endpoint.py` | A B D L N | S7: one generated function per plot; every slot an input with its own `Variant(...)`; iterate keys over all slots |
| `load.py`, `hierarchy.py` | L | S2: latest = project-wide |
| `presets.py` | A3 B1 K1 | S8 |
| `__init__.py` | A1 J2 K10 L2 | S1/S6: exports |
| `text_fields.py` | H1 | S2 |

### scistackstats (StatStudio backend; must keep working, one layer)

| File | Tags | Target |
|---|---|---|
| `tables.py` | A4 B3 C2 I5 J3 | S3: builds a one-layer spec (`measures=[dv]`, `variant_sets=[]` today) |
| `seed.py`, `codegen.py`, `format.py`, `marks.py`, `restore.py`, `spec.py`, `__init__.py` | A/B/C/I/J | S3: read the one layer |
| `scistackstatsdb/saved.py` | K2 | S6: check whether stats saved tables key on the plot's variable |

### scistack-gui — Python

| File | Tags | Target |
|---|---|---|
| `services/plot_service.py` | A8 B9 C4 E3 H2 J4 L6 M11 N1 | S6: describe without a variable (the `empty=True` path already exists: `PlotSpec.empty()`), open-on-variable = empty + add layer; `_table_for` per layer; `save_variant_sets` removed |
| `api/plot.py` | B7 K1 L6 M4 (+38 `variable` fields) | S6: request models lose `variable` where it meant "the plot's"; `plot_variant_sets_save` removed; saved list by project |
| `api/spec_wire.py` | B3 C1 E4 G4 H22 I4 J2 L2 N4 | S1: wire model for `Layer`/`Slot` |
| `api/spec_params.py` | B1 | S1 |
| `services/custom_plot_service.py` | A2 D11 J5 M6 N19 | S6/S7: `_seed_plot_type` (slots from the node's edges, all equal), `_plot_type_call`, `_seed_instance` |
| `services/plot_instance_service.py` | A1 | S6: **missed entry point** — a saved plot placed on the canvas as instances, each fed by input edges: now one edge per slot of every layer |
| `services/saved_plot_service.py` | A2 K5 L6 | S6 |
| `services/plot_preset_service.py` | A2 B1 | S8 |
| `services/where_check_service.py` | B1 C5 H1 I3 J5 | **Removed** with the where= check feature (see plan decisions); not ported |
| `services/figure_finish.py` | A2 J1 N1 | S3: figure hooks get every layer's variables |
| `services/endpoint_node_service.py` | N8 (partly false) | S7: Add to pipeline node, inputs per slot |
| `services/stats_service.py` | A1 | S3 |
| `stores/intent_store.py` | B5 L6 N1 | S6: `variant_selection` aspect removed |

### scistack-gui — frontend / extension

| File | Tags | Target |
|---|---|---|
| `PlotStudio/useCombines.tsx` | B16 L6 | S9: variant-row callbacks → `layers.ts` layer helpers |
| `PlotStudio/useStudioCore.tsx` | B9 K4 L1 M7 | S6/S9: no `variable` state as anchor; describe once; pins persistence removed; open-on-variable = add layer |
| `PlotStudio/PlotStudioRail.tsx` | A5 B5 C3 D2 G6 H14 I16 J6 M2 N1 | S9: Data group = layer editor; Chart group removed; Statistics split; Appearance Marks → layer |
| `PlotStudio/PlotStudio.tsx` | B8 H4 J2 K3 M5 N1 | S9: popups per slot |
| `PlotStudio/PlotStudioControls.tsx` | I1 L3 N1 | S9: `VariantRows` removed; readout per slot |
| `PlotStudio/FigureGroup.tsx` | A2 B1 E3 | S5/S9: one-line level; Panels and Axis lines sections removed |
| `PlotStudio/layers.ts` (+test) | A1 B4 E6 J1 | S9: `addLayer`, `removeLayer`, `renameLayer`, `setSlot`, `setLayerKind`, `setLayerSetting`, `uniqueLayerName` |
| `PlotStudio/plotSpecReducer.ts` | C1 E4 H12 I6 J1 | S9: per-layer actions |
| `PlotStudio/VariantDagPopup.tsx` | J3 L3 M2 | S9: one choice per axis; slot mode; "Change variable…" |
| `PlotStudio/ContinuousSections.tsx`, `continuousKinds.ts`, `kindTiles.ts`, `plotTypes.ts` | C H J D N | S9: options of the selected layer; `XMeasureSection` removed |
| `PlotStudio/colorEdit.ts`, `ColorsSection.tsx`, `markWeights.ts` | G | S9: layer colour/weights in the layer editor |
| `PlotStudio/compare.ts`, `CompareSection.tsx`, `showSample.ts` | I | S9: per layer |
| `PlotStudio/useSavedPlots.tsx`, `savedPlots.ts`, `SavedPlotsRail.tsx`, `usePlotStudio.tsx` | K L | S6/S9: project-wide list, filter by variable, plot name + " (2)" |
| `PlotStudio/usePresets.tsx`, `PresetsSection.tsx`, `presets.ts` | K J | S8/S9 |
| `PlotStudio/useStepByStep.tsx` | C1 G4 H10 I1 J2 N4 | S9: stays one-layer (deferred) |
| `PlotStudio/usePinReport.tsx`, `plotStudioTypes.ts`, `useExport.tsx`, `CustomFigure.tsx`, `GroupingDagPopup.tsx`, `statMarks.ts`, `whereCheck.ts` | mixed | S9 |
| `StatStudio/StatStudio.tsx`, `statsSpec.ts`, `Studio/Studio.tsx`, `Studio/sharedDesign.ts` | A J K M | S9: design-only mode on one layer |
| `DataView/DataViewPopup.tsx` | F1 | S6: "Plot…" = add one layer |
| `context/VariantSelectionContext.tsx` | N2 | S9: one choice per axis |
| `api.ts` | B1 L1 M2 | S6: RPC params |
| `extension/src/plotPanel.ts` | M1 | S6: open payload (variable → "add this layer") |
| `generated/api-types.ts`, `api-schema.json` | — | S1: regenerated |

## Tests (222 files) by package → stage

| Package | Files | Notes |
|---|---|---|
| `scistackplot/tests` | 111 | most build `PlotSpec(measures=…)`: one fixture helper `one_layer(variable, kind, **)` in `conftest.py` first, then mechanical rewrites; layer/slot/latest/family/old-shape tests new |
| `scistackplotdb/tests` | 26 | loading, saved, endpoints (`test_plot_type_endpoint.py`, `test_endpoint_field_factors.py`, `test_reference_broadcast.py`, `test_variant_rows_multivariable.py`) |
| `scistack-gui/tests` | 31 | `test_plot_service.py`, `test_spec_wire.py`, `test_plot_saved.py`, e2e `test_plot_layers_journey.py`, `test_data_view_plot_journey.py` |
| `scistack-gui/frontend` | 12 | `layers.test.ts`, `savedPlots.test.ts`, `plotSpecReducer.test.ts`, `kindTiles.test.ts`, `continuousKinds.test.ts`, `compare.test.ts`, `showSample.test.ts`, `markWeights.test.ts`, `colorEdit.test.ts`, … |
| `scistackstats/tests` + `scistackstatsdb/tests` | 15 | must stay green (one layer) |
| `scimatlab/tests`, `extension` | 27 | false hits |

## Docs (21 live files mention the fields)

`plot-presets`, `config-file-formats`, `plot-variant-rows` (archive),
`gui-multi-session`, `plot-data-export`, `plot-layers-and-levels`,
`measure-shape-and-collapse`, `custom-plot-kinds`, `histogram-and-regression`,
`grouping-and-collapse`, `plot-datetimes`, `plot-studio-controls`,
`plot-studio-vs-ggplot2`, `stat-studio-controls`, `synthetic-factors`,
`saved-plots`, `where-in-gui`, `intent-and-fact`, `variant-row-selection`,
`decisions` (append), `architecture-review-2026-09-20` (historical, leave).
Plus `scistackplot/README.md`, `scistackplotdb/README.md`.

## Stored things that break under D4 (no migration)

- Saved plots in each project's DuckDB (`scistackplotdb.saved`).
- Presets (project and user).
- **Generated pipeline code** from earlier Export code / Add to pipeline:
  the spec is embedded in the function's docstring (`codegen.extract_spec`),
  so those endpoint nodes stop resolving until re-exported.
- `examples/best-popcorn/src/best_popcorn/scistack_plots.py` (untracked,
  old-shape embedded spec): regenerate at S7.
- Project `[colors.Variant]` tables in `scistack.toml` (renamed `Layer`).

## Found during the inventory (plan changes)

1. **Two entry points were missing from the plan** and are added to S6:
   the where= check (now REMOVED entirely, see plan decisions) and canvas
   plot instances (`plot_instance_service`, a saved plot's generated function
   placed as nodes fed by edges).
2. **The empty studio already exists** (`plot_describe(empty=True)` →
   `PlotSpec.empty()`), so "open on a variable = empty + add layer" builds on
   it rather than adding a path.
3. **scistackstats builds PlotSpecs itself** (`tables.py`), so it is in S3,
   not only the deferred StatStudio UI.
4. **CSV source**: a CSV has columns, not variables or variants. Its slots
   pick columns with one implicit variant.
5. **No MATLAB plot code exists**, so nothing in `scimatlab` changes.
6. **Rough size**: ~115 real source files, ~190 real test files. The biggest
   single files: `codegen.py` (236 hits), `resolve.py` (204),
   `capability.py` (173), `spec.py` (153), `roles.py` (138),
   `variants.py` (111).
