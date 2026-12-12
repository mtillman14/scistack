# Plan: layers inside or outside the key grouping

Status: SUPERSEDED 2026-12-12 by `plan-plot-grouping-variables-as-keys.md`
(its Stage 3 carries this idea). Not approved, not built. Follows
`plan-plot-studio-levels-first-rail.md`.

## The request

Keys `[subject, task, trial]`, `StepLength` with a variant axis `Side`
(Left, Right), one bar layer per side, each bar the mean over subjects and
trials.

- Works today (believed, not yet tested): one cluster per task, a Left and
  a Right bar inside each.
- Wanted as well: one cluster per layer (Left, Right), one bar per task
  inside each.

## Why it is not possible today

One line decides it. `roles.complete_assignment` (scistackplot
`model/roles.py`, about line 386) gives the `Layer` factor the GROUP role
when two or more layers share a table, then forces it to the front of
`groups`, which is the innermost position:

    groups = [defaulted_variant, *[g for g in groups if g != defaulted_variant]]

The comment says why: "Innermost, whatever the depth rule said: the
comparison sits inside every tick." The key order (`PlotSpec.key_order`)
re-nests schema keys only; `Layer` is not a schema key. So there is no
setting that reaches this line.

## The change

One new plot field, read in that one place.

- `PlotSpec.layers_outside: bool = False`. False is today's behaviour.
- In `complete_assignment`: when True, the `Layer` factor goes to the END
  of `groups` (outermost) instead of the front.
- Colour: `groups[0]` is the grouping drawn side by side in colour. With
  layers outside, the default colour becomes the innermost key (task in the
  example), so the figure reads as two clusters labelled Left and Right
  with task-coloured bars and a task legend. An explicit "by colour" choice
  still wins. Each layer's own colour does not apply in this arrangement
  (the bars of one layer differ by task); the Layer pane says so.
- Capability report: `layer_nesting: {available, reason, outside}`.
  Unavailable, with the reason, when fewer than two layers share an axis,
  when the layers are reduced apart (different levels or types, drawn as
  overlays), or when nothing else is grouped on x (a line plot).
- GUI: one row in Figure > Inside each figure, shown only when available:
  "Layers" = "Inside each group" / "Outside: one group per layer". Writes
  the field through a reducer action. Nothing decided in the GUI.
- Registries: `design.py`, `presets.py`, `spec_wire.py`, regenerated TS
  types.
- Log: `[layers] layer grouping: outside -> x groups [...], colour ...`.

Exported code needs no change of its own: it reads the same assignment.
A parity test proves it.

## Stages

0. **Pin today's behaviour first.** A test for the believed-working case:
   two bar layers of one variable at two variants, same level, one cluster
   per key with the layers side by side. scistackplot unit test with
   hand-worked means, and a real-database test with a `Side` variant axis
   made by `for_each` with a constant. If it does not work, fix that first.
1. **Backend.** The field, the one-line placement, the colour default, the
   capability entry, registries, log. Tests: x nesting read from
   `x_layers` / `x_order`, bar values by tick, colour factor, round trip,
   unavailable cases with their reasons, export parity (generated code run,
   bars compared).
2. **Frontend.** The row, the reducer action, a `levelsFirst.test.ts` case.
3. **Browser journey.** Seed `Side` as a real variant axis; build the
   user's two figures (layers inside, then outside) by clicking; read the
   tick labels, bar heights and legend from the Plotly figure in the DOM.
   Rebuild both bundles. Add the example to
   `docs/claude/plot-studio-walkthrough.md` and the field to the three plot
   docs.

One commit per stage, on main.

## Risks to check while building

- Renderers may assume the colour factor is `groups[0]`. That is why the
  colour default moves with the nesting rather than staying on `Layer`.
- `MAX_X_LAYERS = 3`: layers outside plus two keys on x is the cap. Beyond
  it the existing rule moves outer keys to panels; the test covers it.
- A grouped x built from explicit roles (the old Grouping list) goes
  through the same line; confirm it honours the field too.

## Not in this plan

- Choosing an arbitrary position for the layer among three or more
  groupings. Inside or outside covers the request.
- Drawing several variants from one layer.

## Open question

- Default colour when layers are outside: by the innermost key
  (recommended, described above), or keep one colour per layer so each
  cluster is a single colour and the tasks are told apart by tick label
  only?
