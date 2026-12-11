# Plan: Plot Studio's three-section rail (Layers / Layer settings / Figure settings)

**Drafted:** 2026-12-10. **Status:** open questions answered (D5–D7); awaiting the go-ahead to start Stage 1; nothing implemented.
Mockup: https://claude.ai/artifact/TZ593wemL7K1ZCdCJ6epXw (v2 matches this plan).

## Goal

Replace the six workflow groups of the left rail (Data, Figure, Chart,
Structure, Statistics, Appearance) with three sections a scientist reads top
to bottom, ggplot-style:

1. **Layers**: a listbox. One row per layer; checkbox = shown; click = select;
   drag = draw order (top of the list is drawn first, the last is on top).
2. **Layer settings**: everything about the SELECTED layer and nothing else.
3. **Figure settings**: everything that is not a layer's.

Out of scope (user, 2026-12-10): redesigning Statistics, Grouping, Combine,
Filters and Difference bars. Their existing controls keep working, unchanged,
in one closed group "Not yet redesigned" at the bottom of the rail.

## Decisions taken (user, 2026-12-10)

- D1. **"Call once per <schema key>" is the layer's own level**: the data one
  call of the plotting function receives. For a built-in type:
  - at the lowest key, one call gets one record: a time series is one line;
  - at a higher key, one call gets every record below it. **Line** draws them
    all (several lines). **Mean ± spread** draws one mean and one shaded
    spread per call.
  - So Individual / Summary stops being a switch. It becomes the choice of
    function (Line vs Mean ± spread), and the level says what is averaged.
  - A layer ADDED at a higher-than-lowest level defaults to Mean ± spread.
    Changing the level of an existing layer never changes its function.
- D2. Parked controls go in one closed group, still working.
- D3. An input is chosen on the **whole DAG canvas** (the existing variant
  picker), not from dropdowns. One button per input shows the variable and
  its variant in words; clicking it opens the canvas.
- D4. Every layer row has its own delete (✕). The mockup v1 only had Remove
  in the section header, which was easy to miss.

## Good ideas kept from today's rail

| Kept | Where it goes |
|---|---|
| The backend decides what is available and why (`capabilities`); a type that cannot be drawn is greyed with its reason | Function dropdown, Call once per |
| Layer notes (left out, locations not run at this variant) | under the selected layer's inputs, and a warning mark on its row |
| The DAG picker greys a level with no records "with your other choices" | unchanged, it IS the input picker |
| A second layer of one variable is named by what differs in its variant | unchanged (`plot_layer_label`) |
| Colour swatch showing the DRAWN colour, "auto" clears it | Layer settings → Style |
| Panel: on top of the first layer / own panel / with another layer | Layer settings → Placement |
| A plot type's own options (histogram bins, regression fit, KDE, bar stack) | Layer settings → Style, for the SELECTED layer (today: the lead only) |
| Explanations behind ⓘ, facts about the current figure always visible | every section |
| Text sizes: auto, Print / Slide target, per-element override, Reset | Figure settings → Font sizes |
| Axis limits by schema-key scope or manual | Figure settings → Axis limits |
| One figure per … (`figure_level`) | Figure settings, first row |
| Per-panel overrides, aliases, colours by key, figure hooks, size/aspect | Figure settings, each closed by default |

## What changes in the model

Layer style fields already exist on `Layer` (`colour`, `alpha`, `line_weight`,
`marker_size`); only `line_weight` has a control today, and it writes the lead
layer. So most of section 2 is wiring, not modelling. Three things are new:

| New | Owner (NOTE 4) | Consumers |
|---|---|---|
| `Layer.visible: bool = True` | `scistackplot/model/spec.py`; "which layers are drawn" is ONE function, `slots.shown_layers` (hidden layers dropped before compile; `drawn_layers` reads it) | compile, layer table, capabilities, codegen, Save data, wire model, TS |
| `Layer.level: str \| None` (None = the variable's deepest key) | meaning in `roles.figure_level_roles` (the keys below a layer's level are its sample); offered levels and reasons in `capabilities.layers[].levels` | the Call once per select, codegen |
| "Does this function summarise?" (Line no, Mean ± spread yes) | `scistackplot/model/slots.py`, beside `slots_of` | replaces the `Layer.summary` switch; `reduction_groups` (level joins `REDUCTION_FIELDS`) |
| Which style settings a type has (line weight, marker size, …) | `slots.py` → `capabilities.layers[].kinds[].style` | Layer settings → Style (the GUI never decides) |
| Draw order = list order | `PlotSpec.layers` order (already the spec's); `layers.ts moveLayer` | renderers (verify z-order follows list order across reduction groups) |
| The selected layer | rail UI state in the one reducer (`plotSpecReducer` view state), by layer NAME; follows rename; falls to the nearest row on delete | sections 1 and 2 |

Beta rule: no shims. `Layer.summary` is removed, not kept beside the new
function choice; an old spec with `summary` is refused like other old shapes.

**Known consequence to design for:** the first SHOWN layer is the lead (its
fan-out is the plot's). Unchecking or dragging the first layer therefore
changes the lead. The plan keeps that rule (one rule, easy to say: "the top
checked layer sets the axes") and logs every lead change
(`[layers] lead <old> -> <new> (hidden|moved)`).

## Stages (one stage = one commit; suites run between)

**Stage 1. Backend: visibility and order.** `Layer.visible`,
`slots.shown_layers`, wire model, generated TS. Hidden layers: not loaded,
not in the legend, not in Save data; export code names them in a
`# hidden in the preview` comment. Verify draw order = list order for layers
in different reduction groups (lead "drawn lowest" today); fix in
`compose` if not. Logs: `[layers] N shown, M hidden: [...]`. Tests
(`scistackplot/tests/test_layer_visibility.py`, `test_layer_order.py`):
hidden layer draws no marks and keeps every setting through `to_dict`
round-trip; hiding the lead; all hidden = empty figure with a reason;
reordered layers render in list order (compare artist z-order).

**Stage 2. Backend: the layer's level (D1).** Read `figure_level_roles`,
`reduction_groups` and `resolve` first and write the role table for
"figure level × layer level × summarising or not" into
`docs/claude/plot-layers-and-levels.md` BEFORE coding (grug: if it takes more
than a paragraph, simplify first). Then `Layer.level`, the summarising flag
per kind, `capabilities.layers[].levels` (each with a reason when refused,
e.g. a level the variable is not recorded at). A layer coarser than the
figure is drawn in every figure it covers (compose already does this for
groups). Logs: `[level] <layer>: one call per <key>, K call(s) in figure
<label>, R record(s) each`. Tests: integration, real DuckDB, 2 subjects ×
2 sessions × 4 trials: Line at trial/session/subject (line counts), Mean ±
spread at session/subject (band count and the mean's values), a level
change splits reduction groups, export parity (`test_layers_export_parity`).
This is the riskiest stage; it can ship after Stages 3–6 if the select
first offers only what `summary` did (deepest key, its parent).

**Stage 3. Frontend, pure logic.** `layers.ts`: `moveLayer`,
`setLayerVisible`, `duplicateLayer`; reducer actions; selected-layer state.
Tests in `layers.test.ts` / `plotSpecReducer.test.ts`.

**Stage 4. Rail shell.** New files at the natural cut (three sections), not
more lines in the hot spots: `LayersList.tsx`, `LayerSettings.tsx`,
`FigureSettings.tsx`. `PlotStudio.tsx` mounts the three plus the closed
"Not yet redesigned" group (the existing Structure / Statistics / Filters /
Compare / Difference bars components, moved as they are). Layers stays
pinned; sections 2 and 3 scroll under it. Drag is native HTML5 drag (no new
dependency), with Alt+↑/↓ for the keyboard. Log every edit
(`[Plot Studio] layer_move`, `layer_visible`, `layer_select`).

**Stage 5. Layer settings.** Name; Function (built-in types and `plot_`
functions in one select, from `capabilities`); Call once per; Inputs (one
button per slot → `VariantDagPopup` in one-choice mode, extended so clicking
a variable node also chooses the variable, replacing the row's variable
select); Placement (panel); Style from `kinds[].style` (colour, opacity,
line weight, marker size, the type's own options). A `plot_` function shows
no Style, only its inputs, "as table" ticks and "Open source". Everything
writes the selected layer (`setLayerSetting`); `setLeadSetting` loses its
rail callers.

**Stage 6. Figure settings.** One figure per; Titles; Font sizes; Tick
labels; Axis limits (x and y); Legend; Size; then closed: Panels,
Aliases, Figure hooks (Colours by key stays parked, D7). Existing sections moved, not rewritten. Marks →
line weight leaves (it is the layer's now).

**Stage 7. Docs and e2e.** Rewrite `docs/claude/plot-studio-controls.md`
(the map), update `plot-layers-and-slots.md` / `plot-layers-and-levels.md`,
archive the superseded sidebar plan. One Playwright journey
(`scistack-gui/tests/e2e/`): add two layers, hide one, reorder, change the
selected layer's colour and level, check the figure. Rebuild both vite
targets.

## Decisions on the open questions (user, 2026-12-10)

- D5. **A hidden layer is left out of exported code** (Export code and Add to
  pipeline), named only in a `# hidden in the preview` comment. Stage 1.
- D6. **A layer whose level is coarser than the figure is allowed, with a
  popup** saying the same data will repeat in every figure (e.g. "Session
  mean is called once per session, but there is one figure per trial: every
  trial's figure of a session shows the same mean."). The popup is shown
  when the choice is made (changing the layer's level or "One figure per"),
  not on every render. Whether a layer is coarser than the figure is decided
  by the backend (`capabilities.layers[].coarser_than_figure`, with the
  sentence); the GUI only shows it. Logged
  `[level] <layer> (per <key>) is coarser than the figure (per <key>)`.
  Stages 2 and 5.
- D7. **"Colours by key" is parked with Grouping**: it stays in the "Not yet
  redesigned" group and is not part of Figure settings. A layer's own colour
  (Layer settings → Style) is unaffected. Stage 6 drops it from its list.

## Changes made while implementing

- **Stage 1 (done, 2026-12-10).** As planned. Draw order needed one more
  thing than the plan said: matplotlib draws by artist type, so
  `mpl._stack_above` sets z per layer. Exported code does not set z yet.
- **Stage 2 (done, 2026-12-10).** `Layer.summary` is KEPT, not removed: the
  rail no longer shows it as a switch (the Function choice sets it, from
  `capabilities.layers[].kinds[].summary`), but x–y layers saved with Summary
  still average and no saved plot is refused. The level rules live in the new
  `scistackplot/model/levels.py`. The first shown layer cannot be coarser
  than the figure (its fan-out is the figures): the rail explains instead.
  Levels are offered for the numeric types only (line, mean ± spread, x–y);
  categorical types keep summarising through their kind (parked).
- **Stages 3–7 (done, 2026-12-10), committed together** (they were built
  and checked in the running GUI as one rail). Differences from the plan:
  - Figure settings mounts the old Appearance sections as they were
    (`AppearanceGroup bare`) under "One figure per…", rather than regrouping
    them into Titles / Font sizes / Tick labels / Axis limits / Legend. The
    controls are all there; the regrouping is a later, purely visual move.
  - The type's own options (bins, fit line…) show for the first shown layer
    only: the backend reports them for that layer only.
  - Axis lines are rows of the Layers list (their old Figure section is gone).
  - Verification drives the real GUI and reads the DOM (user request,
    2026-12-10): `tests/e2e/test_plot_layers_journey.py` (`rail_dom`,
    `FIGURE_DOM`), a screenshot per step. Two things only the screen showed:
    a mean on top of a line was refused as "the first shown layer" when it
    was called once per record (now its own sentence), and the mean's hint
    read "one line per trial" (the line's words; now shown for the first
    shown layer only).
