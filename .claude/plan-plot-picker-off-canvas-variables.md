# Plan: Plot Studio's "Which variable?" step offers every variable, not only canvas nodes

## Problem

"+ Add variant" opens `VariantDagPopup` on step one ("Which variable?"). The
only clickable things are the `variableNode`s on the root pipeline canvas
(`pickingNodes`, VariantDagPopup.tsx ~L428). The candidates come from the backend:
`describe.stackable_with` and `describe.stackable_refused`
(`ScidbSource.stackable_report`). These are computed over **every registered
variable** (`registered_variables(db)`), so the backend already offers the right
set. A variable with no node on the root canvas still can't be picked:
it was saved from a script, it is inside a nested pipeline (the popup is root-scope
only), or it was never placed on the canvas.

`GroupingDagPopup` ("Group by which variable?") has the same gap with
`groupable_variables` / `groupable_refused`.

## Existing precedent

Step two already handles this for axes. An axis with no node goes in a
"No node on this canvas" strip below the graph (`below` slot of `PickerDialog`).
The doc says: "an axis is never unreachable just because of where the popup
opened" (plot-variant-rows.md §5). This plan applies the same rule to variables.

## Design (80/20)

1. **One owner for "which candidates have no node here"**: a new pure helper
   `PlotStudio/offCanvas.ts`:
   `offCanvasVariables(nodes, offered: string[], refused: Record<string,string>)
     -> { offered: string[]; refused: [name, reason][] }`
   - drawn = labels of `variableNode`s (the same `label` the popup already matches on)
   - returns offered/refused names NOT drawn, sorted, offered first.
   - Both popups use it. No `.tsx` repeats the set difference.
2. **Shared strip component** `OffCanvasVariables` in `DagPicker.tsx` (the shared
   shell). It is passed through `PickerDialog`'s existing `below` prop:
   - heading "Not on this canvas (N)"
   - offered names as clickable chips → `onPick(name)` (sets `chosen` in the
     variant popup, the same as clicking a node)
   - refused names greyed out, with the backend's reason shown inline (the same
     rule as refused nodes: drawn with the reason, not hidden)
   - `maxHeight` + scroll like the unmapped-axes strip, plus a filter box only
     when there are more than ~12 entries
3. **VariantDagPopup**: in step one (`choosing`), pass the strip as `below`.
   Step two needs no change. `plot_variant_graph` takes any variable name, and
   axes with no bound node already fall into the "No node on this canvas" list.
4. **GroupingDagPopup**: same strip in its step one, for `candidates` /
   `groupable_refused` (optional, see question below).
5. Nothing changes in the backend or scistackplot. The backend is already the
   owner of what may be stacked, and why not (NOTE 3/4 hold).

## Logging (NOTE 2)

- Console on step-one open:
  `[VariantDagPopup] which-variable: X on canvas, Y offered off canvas [..], Z refused off canvas`
- Console on a pick from the strip: `[VariantDagPopup] picked <name> (off canvas)`
- The backend's `[plot] describe(...)` line already lists `stackable`.

## Tests

- `offCanvas.test.ts` (register in `tsconfig.test.json`):
  - a canvas-drawn offered variable is not repeated in the strip
  - an offered variable with no node is listed as offered
  - a refused variable with no node is listed with its reason
  - the current `variable` itself is excluded / handled
  - a non-variable node with the same label does not count as drawn
- Python regression test (`scistack-gui/tests/test_plot_service.py`): a
  variable with records but no pipeline node shows up in `describe`'s
  `stackable_with`. This pins the backend half of "any variable".
- Extend the `pickerCanvas.test.ts` source guard if the strip adds any canvas
  rendering. It should not, because the strip is plain DOM.

## Docs

- plot-variant-rows.md §5 "Adding a row": add a "Variables with no node on this canvas" paragraph.
- plot-studio-controls.md map: Data › Variants row mentions the strip.

## Build

`npm run build` and `VITE_BUILD_TARGET=webview npm run build`, `npm test`.

## Open questions

- Apply the same strip to the grouping picker now? (Recommended: yes. It shares the
  shell, so it is ~10 lines once the component exists.)

---

# Adversarial review (2026-12-09)

## Ownership problems in the plan as written

R1. **A second "is this variable on the canvas?" rule.** Two places already
match a canvas node to a variable by `data.label`: `VariantDagPopup.pickingNodes`
(`offered.has(label)`) and `GroupingDagPopup.decorated` (`byVariable.get(label)`).
`offCanvasVariables` would be a third. If one changes (for example to node id
`var__<name>` from `ids.py`) and the others don't, a variable can appear twice,
or not at all.

R2. **The strip re-deciding what can be picked.** In the grouping picker, whether a variable can be picked
comes from the `GroupingCandidate` (`kind`, `offer`, `own`, `purpose`), not from a name list.
A generic strip that takes names plus a refusal map would rebuild that decision in a
second place.

R3. **Step two puts every axis of an off-canvas variable in the "No node on this canvas" list.**
Deciding whether an axis has a node is already split: param axes use the backend's
`axis_node_bindings`, while Code/Run axes use a TSX match on function labels
(`unmapped`). This is a pre-existing split with two owners. The plan makes it the
main path for every off-canvas variable, so Code axes there become level
checkboxes rather than the version dropdown. Verify that `axis.levels` is filled
for Code axes when the function isn't in `functions`, and that
`withoutLatestFlag` still clears `CodeIsLatest`. `toggleLevel` calls it, so it should.

## Classes of bug the plan introduces

B1. **Hidden variables come back.** The canvas is `scidb_agg["variables"]`
minus hidden ones (`graph_builder.py:1115`). `registered_variables` is every row in
`_variables`. A variable the user HID on the canvas would appear in the strip.
Decide on purpose: hidden in the pipeline view vs. never plottable.
Recommendation: offer it, since a plot is a read and hiding doesn't delete. Write
that down as a decision.

B2. **Variables with no records.** `_variables` rows can exist with zero
records (registered, never saved, or entries deleted). Before this, a canvas node
with 0 records was at least visible as such. Off canvas, a chip gives no hint, and
picking it makes a row with `row_count == 0`. Check what `_shape_of` /
`sample_value` do on an empty variable (possible exception inside `describe`,
which would blank every candidate).

B3. **Flooding.** For a text/categorical measure, `stackable_report` refuses
EVERY registered variable. On a big project the refused strip becomes a wall.
Collapse refusals behind a count.

B4. **StatStudio is affected too.** `GroupingDagPopup` also serves StatStudio's
covariate picker (`purpose='covariate'`). Changing it changes StatStudio.
Test both purposes.

B5. **The plan's premise isn't measured.** I guessed which variables are
missing ("saved from a script"). The canvas is built from the scidb aggregate,
so the gap may really be: hidden variables, nested-pipeline scopes, and
zero-record registrations. That mix decides whether B1/B2 are edge cases or the
whole feature. Measure first.

## Revised design (simpler, and has no set difference at all)

- Step one shows the canvas plus a **plain list of every candidate** from
  `describe` (`stackable_with` + `variable`, then refused names behind
  "N can't be plotted alongside ▸"). A variable already on the canvas appears in
  both places. That duplication is harmless, and it removes R1 entirely: no code
  decides "on canvas or not", so nothing can disagree about it.
- The list's click handler is the SAME `setChosen` the node uses. In the grouping
  picker the list renders `candidates` (the backend's objects), so what can be
  picked is decided only by the backend (R2).
- One small shared component in `DagPicker.tsx`: `CandidateList({ items:
  {key, label, pickable, reason?}[], onPick })`. Each popup maps its own
  backend data into `items`. That is a mapping, not a rule.
- R3 is left alone in this change, but note it as debt: moving Code/Run axis
  binding into `axis_node_bindings` would make it one owner.

## Diagnostics before building

1. Log in `plot_service.describe`: `registered N; on canvas M; not on canvas
   [names] (hidden: [...], no records: [...])`. This needs the canvas set, so log
   it in `variant_graph`/`axis_node_bindings`, which already builds the graph, or
   do a one-off run against the user's project.
2. Check the result on the user's project before choosing B1/B2 behaviour.

## Tests (revised)

- `test_plot_service.py`: `describe` with a zero-record registered variable
  does not raise, and the variable is refused with a reason (pins B2).
- `test_plot_service.py`: a variable hidden on the canvas is still in
  `stackable_with` (pins the B1 decision).
- The existing `test_plot_service.py:283/297` already pin that offered/refused don't overlap.
  The plan's original "variable with no node is offered" test is redundant:
  scistackplotdb tests have no canvas, so the backend is already canvas-free.

---

## Decisions (user, 2026-12-09)

- **B1: offer hidden variables.** Hiding is a view decision on the canvas;
  plotting is a read. A variable hidden on the canvas is still offered in Plot
  Studio's pickers.
- **Diagnostic first:** done. `canvas_shape.variables_not_drawn` (pure, tested
  in `tests/test_canvas_shape.py::TestVariablesNotDrawn`), logged at the end of
  `graph_service.build_graph` as
  `[pipeline] variables_not_drawn scope=<id>: registered N, drawn M, not drawn K;
  hidden [...]; no_run_history [...]; no_records [...]; other [...]`.
  Next: read that line from the user's project log, then decide B2 (no_records /
  no_run_history) and build the CandidateList.
