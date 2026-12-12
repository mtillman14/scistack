# Plan: Plot Studio, levels first (figure level, blank layers, no Factors)

**Drafted:** 2026-12-12. **Status:** questions answered (L1–L4); awaiting the
go-ahead to start Stage 1; nothing implemented.
Follows `.claude/plan-plot-studio-three-section-rail.md` (shipped 2026-12-10).
Read with `docs/claude/plot-layers-and-levels.md`, `plot-layers-and-slots.md`,
`plot-studio-controls.md`, `grouping-and-collapse.md`.

## The one idea

Every schema key does exactly one of three things in a plot, and two
questions decide all of them:

| Question | Asked where | Keys it settles |
|---|---|---|
| **One figure per …** | Figure (first control of the rail) | at or above → separate figures (ITERATE) |
| **One mark per …** | each layer (default from the figure) | below → averaged (COLLAPSE) |
| *Arranged as* (x ticks / same axes / colour / panels) | Figure, only for the keys in between | GROUP / FACET |

That replaces Factors, the Grouping list, Shelves and the Individual/Summary
idea. The role model in scistackplot (`Role`, `figure_level_roles`,
`levels.inside_roles`, the collapse chain) is unchanged: this plan changes
who writes the roles, not what they mean.

## What the user asked for, and the verdict on each

| # | Request | Verdict |
|---|---|---|
| 1 | Figure level is the first choice; options narrow to what the data allows | Do. Pinned strip above Layers. Never blocks adding a layer: an untouched level takes `default_figure_level` when the first variable arrives. Impossible levels are greyed with the reason (house style), not hidden. "Not set" goes away with Factors. |
| 1b | Column selection beside the Variable Variant | Do, as `Slot.columns` (new), picked in the same popup as the variable and variant. Today there is none: a table melts every column into `ColName`, and narrowing is a filter in the parked group. |
| 2 | The Variable Variant control stays after choosing | Already true for built-in layers (the button becomes `⋔ Var · variant`), but it reads as data, sits under Function, and an axis line has no button at all. Make it the first, labelled row of every layer. |
| 3 | "Add layer" makes a blank layer, no type list | Do. `Layer.kind` may be unset while the layer has no variable; choosing the variable sets the default type for its shape; the type stays changeable ("Plot type", today "Function"). Axis / event line becomes a plot type. |
| 4 | Per layer: variable → plot type → level; the level decides individual vs mean ± spread | Do, and go one step further: the level is the ONLY owner of "is it averaged". Line and "Mean ± spread" merge. Reverses half of D1 (2026-12-10). |
| 4b | Schema-key x axis: Grouping is the same setting | Agreed. The keys from below the figure level down to the mark level are the nested x ticks. |
| 5 | Figure holds the default, each layer may override | Do: `PlotSpec.mark_level` (new), `Layer.level = None` means "same as figure". (Interpretation to confirm, Q1.) |
| 6 | Numeric-vector column beside a struct column | Answered below; no change needed for correctness. |
| 7 | Remove Factors | Yes, with two small replacements: "Arranged as" for in-between keys, and a per-plot key order for crossed keys. |

## Model changes (scistackplot owns all of them, NOTE 3)

| Change | Owner | Notes |
|---|---|---|
| `figure_level` always set (no None) | `model/roles.py` | A text variable opens on the whole dataset; `categorical_assignment` must work under a level. Riskiest item: check before staging. |
| Offered figure levels with reasons: `capabilities.figure_levels[{level, available, reason}]` | `model/levels.py` (new `figure_level_report`, beside `level_report`) | Empty plot: every key + whole dataset. With layers: a key the FIRST shown layer's variable is not recorded at is greyed ("Mass is recorded per subject"). The GUI's `figureLevelOptions` stops building the list itself. |
| `PlotSpec.mark_level`; `Layer.level = None` inherits it | `model/levels.py` | Clamped per layer to the variable's own deepest key. Offered layer levels = keys at or below the figure level (the first shown layer), any key for an overlay (D6 stays). |
| "Averaged" is derived: a layer's mark level is above its variable's deepest key | `model/levels.py` (`summarises` reads the level, not the kind) | `Layer.summary` stops being written; `PlotKind.BAND` stays as the renderer's mark. "Nothing to average" states disappear: a mean at the record level IS the line. |
| Spread (SD / SEM / CI / none) and "show the records behind" per layer | existing `aggregate`, `show_sample` | Moves out of the parked Statistics group. "Show data under a 1-D summary" is the deferred item in plot-layers-and-levels.md. |
| `Layer.kind` unset while unfilled | `model/spec.py`, `slots.is_filled` | Unfilled layers are already dropped before compile. |
| `Slot.columns: list[str] \| None` | `model/spec.py`; applied in `ScidbSource._melt_fields(fields=)` | None = all. Per layer, so two layers can draw different columns of one table. Export writes `Var[[...]]` (scidb `ColumnSelection`). Struct fields: the picker shows column → fields; the offered list comes from the plot catalog (`describe()["measures"][].columns`), the one existing owner of "which fields can be plotted". |
| Arrangement of in-between keys | existing `roles` / `groups` / `color` | Written by the new control; defaults from `figure_level_roles` as today. |
| Per-plot key order | `scidb.store.key_orders` (existing owner), read by `hierarchy_keys` | `PlotSpec.key_order: str \| list \| None`. Makes "one figure per task, across subjects" sayable without Factors. |

## The rail after this plan

```
One figure per  [ subject ▾ ]                      ← pinned, first
Layers          ☑ KneeAngle   Line        ✕
                ☑ Peak        Axis line   ✕
                [+ Add layer] [Duplicate]
Layer           Data       [⋔ KneeAngle · bandpass v2] [▦ 2 of 10 columns]
                Plot type  [ Line ▾ ]              ← only types this data allows
                One … per  [ Same as figure (trial) ▾ ]
                           "One line per trial; task → panels."   (backend's words)
                Spread / show records   (only when averaged)
                Placement, Style
Figure          Inside each figure:  default "one mark per" [ trial ▾ ]
                                     task   [ Panels ▾ ]   (x ticks / same axes / colour / panels)
                Key order [ default ▾ ]
                X axis, Y axis, Panels, Colours, Text, Labels, Size, Hooks
Not yet redesigned   Filters, Combine, Group by…, Compare, Difference bars
```

## Stages (one commit each; suites between)

1. **Backend: levels own averaging.** `mark_level`, inheritance, derived
   summary, `figure_level_report`, figure level always set. Role table
   (figure level × mark level × numeric / schema-key x / text) written into
   `plot-layers-and-levels.md` BEFORE coding. Logs: `[level] <layer>: one
   mark per <key> (inherited|own), averages [...]`, `[figure_level] offered
   [...], refused [...]: <reason>`. Tests (real DuckDB, subject × task ×
   trial): line counts and band values at each level for a 1-D variable; bar
   counts and error bars for a scalar; count bar for a text variable; saved
   plots with `summary` still open and draw the same.
2. **Backend: blank layers and axis line as a type.** `kind` unset; default
   type on first variable; `capabilities.layers[].kinds` lists axis line.
3. **Backend: `Slot.columns`.** Load pushdown, mixed-shape refusal with a
   reason, export parity test (run the generated code, compare marks).
4. **Frontend: rail.** Pinned figure level; plain "+ Add layer"; Layer pane
   reordered (Data → Plot type → One … per); columns step in
   `VariantDagPopup`; "Inside each figure" in Figure settings.
5. **Key order, then remove Factors / Grouping list / Shelves from the
   rail** (hidden, not deleted, per the never-delete rule). Key order first
   (L4), so nothing Factors could say is lost: `PlotSpec.key_order` (a stored
   order's name, or a list for this plot only), read by `hierarchy_keys`;
   the level dropdowns list keys in that order. Log: `[key_order] plot uses
   [...] (default [...])`. Test: keys [subject, task, trial], order
   [task, subject, trial], one figure per task, one bar per subject → one
   figure per task holding every subject, each bar the mean of its trials;
   export parity.
6. **Docs + e2e.** Update the three plot docs; extend
   `tests/e2e/test_plot_layers_journey.py` to walk a → d and read the DOM.

## Decisions (user, 2026-12-12)

- L1. Item 5 means the default "one mark per" level. A per-layer location
  filter would be nice one day but is not urgent: not in this plan.
- L2. Line and Mean ± spread merge; the level alone decides averaging
  (replaces the "function decides" half of D1, 2026-12-10).
- L3. Impossible levels are greyed with the reason, not hidden.

- L4. Crossed keys: a per-plot key order is enough. With keys
  [subject, task, trial], "one figure per task with every subject in it" is
  said by putting task above subject for that plot (Figure settings → Key
  order), then using the same two level dropdowns. No per-key override:
  that would be Factors again. Stage 5.

No open questions.

## Changes made while implementing (2026-12-12)

All six stages are built. What differs from the plan above:

- **Columns are picked in the Layer pane, not in the canvas popup.** A
  "Columns" fold sits directly under the Variable Variant button (ticks per
  column, "all columns"). `VariantDagPopup` is unchanged. The list of
  columns comes with the capability report (`plot_service.with_slot_columns`,
  from the catalog).
- **No load pushdown for `Slot.columns`.** The whole variable is still read
  once and cached; `reduce.layers.select_columns` filters the rows. Pushdown
  can be added behind the same function if a wide table is slow.
- **Mixed shapes are not refused.** The value's shape is re-read from the
  columns kept, so a table with a number column and a trace column is
  whichever was chosen. Choosing both at once keeps today's behaviour.
- **`key_order` is a list on the plot only** (not a stored order's name),
  applied by `reduce.layers.reorder_keys` to the stacked table rather than
  inside `hierarchy_keys`, so every reader of the table agrees.
- **Hidden, not removed:** Shelves and Factors are folded into "Roles key by
  key" inside Not yet redesigned › Structure when the plot has a figure
  level. The **Grouping** section stays visible: "Group by…" (grouping by a
  recorded variable) lives there and has no replacement yet.
- **"Arranged as"** (Figure › Inside each figure) offers Automatic / On the
  same axes / by colour / In separate panels for the keys between the figure
  and the first layer's marks, and for a table's columns. It writes the
  explicit role, `groups` and `color`.
- **Overlay rule added:** `CompiledSpec.lead_level`. An overlay's mark key
  is a panel unless the first layer also puts it on the same axes
  (otherwise the overlay was drawn twice, once per panel).
- **Dataset keys and columns** reach the report through two small caches in
  `plot_service` filled when the catalog is read, because a blank plot has
  no table.
- **Known gap:** a text (categorical) variable is not levelled; it keeps its
  count bars and may have no figure level.
- **e2e:** the new flow is a new file,
  `scistack-gui/tests/e2e/test_plot_levels_first_journey.py` (5 journeys).
  Three tests of the old type-first flow in `test_plot_layers_journey.py`
  are skipped with a pointer, not deleted.
- **Spread** for an averaged layer is in the Layer pane; "show the records
  under the mean" is still in Not yet redesigned › Statistics.
