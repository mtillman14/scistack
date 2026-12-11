# Plan: a plot must not take minutes to render

**Written:** 2026-12-10, from `scistack-debug.log` 19:46–19:55 (plot_resolve 535.8 s
and 397.8 s, past the GUI's 300 s `rpcTimeoutMs`).

## What happened

1. "+ Add layer…" lists variable names directly only under its **"Event / axis
   lines"** optgroup (`PlotStudioControls.tsx LayerRows`, `AXIS_CHOICE`). The user
   picked RawEMG there, so it became `kind=axis_line` instead of a second Line
   layer.
2. `slots.AXIS_LINE_SHAPES = ("scalar", "1d")` accepts a 1-D variable as *event
   positions*, which gives one line per element. RawEMG has ~13k samples per
   record, so the figure got **130,120 lines** (`{'line': 130120}`).
3. Auto text size (`autosize.settle`, which runs whenever `TextSizes.base is None`,
   the default) did 5 trial layouts plus the final one, ~85 s each
   (`marks` 60–75 s, `grid_reach` 9–12 s). No trial passed, so the search went to the bottom.
4. A second plot_resolve from another Plot Studio tab waited ~6.5 min on
   `render.mpl._MPL_LOCK`. SQL cost was 0.2 s in all.

## What should have happened

Picking RawEMG adds a **Line** layer of RawEMG. It stacks with FilteredEMG (same
1-D stack group) and is drawn on top. With 2+ layers the `Layer` factor colours by
default, so the two traces get different colours. This already works when the user
picks *Line* and then RawEMG. The bug is the picker.

## Stages (one commit each; suites run between them)

### Stage 1: cap event lines at 100 values per record (scistackplot)
- Owner: `scistackplot/model/slots.py` gets `MAX_EVENT_LINES = 100`, next to
  `AXIS_LINE_SHAPES`. It is the only place the number lives.
- `reduce/layers._attach_axis_lines` (the loader, the one check) refuses a 1-D
  axis-line variable that has any record over the cap. It adds a layer note and logs a WARN:
  `[layers] axis line RawEMG not drawn: up to 13012 values per record (event
  lines draw at most 100). To draw it as a trace, add it as a Line layer.`
  The layer draws nothing, and the row shows the note.
- Tests (`scistackplot/tests/test_event_lines.py`): 100 values draw 100 lines;
  101 values draw none and carry the note; a scalar axis line is unaffected.

### Stage 2: log the line count per layer, warn over 100 (scistackplot)
- Where marks are built for render (one place, before `render_mpl marks`): log
  DEBUG `[marks] <layer>: N line(s) in P panel(s)`, and WARN if one layer draws
  more than 100 lines in a figure. Owner of the threshold: one constant
  (`render.base.MANY_LINES_WARN = 100`).
- This stays separate from Stage 1. A Line layer at a coarse level can
  legitimately draw >100 traces (spaghetti over many trials), so it is a warning, not a refusal.
- Test: a figure with 101 traces logs the WARN (caplog), and one with 100 does not.

### Stage 3: no automatic text search; a fixed default plus an "Auto-size text" button
- `TextSizes.base = None` now means **the default reference for the target**
  (owner: `textsize.DEFAULT_REFERENCE = {"print": 10, "slide": 20}`, approved by the user 2026-12-10). It is drawn with
  no search, so one layout per render.
- `autosize.settle` runs only on request. `plot_resolve` takes `autosize_text:
  bool = False` (a field on the existing handler, not a new endpoint). It returns
  the chosen `auto_text` (reference + why). The frontend writes that reference
  into `base` as a fixed number, so the choice is saved with the plot and shows in
  the text-size field, where it can be edited.
- GUI: an "Auto-size text" button by the reference field (Appearance → Text).
  `autoSummary` shows the result once ("8pt: still failing: panel (2,1) …").
- The memo, cramped-grid short cut and rules stay. Only the trigger moves.
- Chesterton check before coding: read `plot-text-and-labels.md` "Automatic
  size" and ADR D-2026-10-14-1 for any consumer that relies on auto being the
  default (export/codegen parity tests in `test_autosize.py` Part 2).
- Tests: a default plot renders with exactly one layout (count `layout_report`
  calls); `autosize_text=True` returns a reference and does not change `base`
  server-side; preview/save/codegen agree on the default reference.
- Docs: update `auto-text-layout-rules.md` and `plot-text-and-labels.md`.

### Stage 4: renders don't queue silently behind an abandoned one
- Log how long each render waited for `_MPL_LOCK` (`[mpl-lock] waited 382.1 s
  behind <figure>`, INFO over 1 s). This would have explained call #2 directly.
- Supersede: `plot_resolve` carries the Plot Studio tab's `view_id` and a
  per-tab `seq`. The backend keeps the latest seq per view (one owner, in
  `plot_service`). A render checks it while waiting for the lock and between
  phases (resolve → each layout → plotly). If superseded, it stops and returns
  `superseded` instead of finishing a figure nobody will see.
  Limit: it cannot interrupt matplotlib mid-draw, and it does not help a request
  from a *different* tab (call #2 here). Stages 1–3 are what remove the 8 minutes.
- Tests: two resolves on one view, so the older returns `superseded` and the newer
  draws; the lock-wait line is logged.

### Stage 5: moved out (2026-12-10)
The add-layer picker trap goes to its own plan, together with the user's other
Plot Studio UI ideas. Stage 1's layer note covers it meanwhile.

## Order and why
Do Stage 1 first because it removes the 130k lines.
Stage 3 removes the 6× multiplier for every plot. Stages 2 and 4 are diagnostics
and polish.
