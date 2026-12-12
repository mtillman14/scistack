# Plan: recorded categorical variables group a plot exactly like schema keys

Status: APPROVED 2026-12-12 (Q1: include the Layers row; Q2: the export
limit is acceptable for now). Implemented 2026-12-12; see "Changes made while
implementing" at the end. Follows
`plan-plot-studio-levels-first-rail.md`. Replaces
`plan-plot-layers-outside.md`, which answered a misread question (it took
"Side" for a pipeline variant axis; it is a categorical variable stored in
the database).

## The request (user, 2026-12-12)

A categorical variable stored in the database ("Side": Left / Right) must
work in a plot exactly like a schema key ("task"): the same list, the same
levels, the same arrangement choices, for every plot type (categorical x
and numeric x alike). The user changes the grouping order by reordering
one list that holds schema keys and variables in any mix.

Example: keys [subject, task, trial], variable Side. Bars of StepLength
averaged over subjects and trials, grouped task > Side, then Side > task by
moving one row.

## What exists today

- The backend already joins a recorded variable onto a plot as a factor:
  `PlotSpec.factor_variables` ("Group by…"), `ScidbSource
  ._attach_factor_variables`, offered by `groupable_variables` with
  reasons for refusals. Wide tables name a column; a variant is pinned.
- A joined variable has a depth (that of the key it is recorded at) and is
  already one of `roles.hierarchy_keys`, so the level rules can see it.
- `PlotSpec.groups` already orders grouped factors of any kind, and an
  explicit order wins (`ordered_groups`).

## What is missing

1. The levels-first rail lists schema keys only. `capabilities.key_order`,
   `figure_levels`, `mark_levels` and each layer's `levels` come from the
   dataset's schema keys; a joined variable is not in them.
2. `reduce.layers.reorder_keys` re-nests schema keys only. A joined
   variable "keeps hanging off its key", so it cannot be moved on its own.
3. Adding a variable to group by is in Not yet redesigned > Structure >
   Grouping, apart from the list that orders the keys.
4. Untested: a level AT a joined variable ("one bar per Side"), and a
   joined variable above or below a key it is crossed with.

## The design: one list

**Grouping order** (Figure > Inside each figure; today's "Key order"):
every schema key and every variable added to group by, outermost first.

- "+ Group by a variable…" adds a row (the existing picker and
  `groupable_variables`; a wide table asks for the column). ✕ on a
  variable's row removes it. Schema keys cannot be removed.
- ↑ ↓ (and drag) reorder any row past any other.
- Everything else reads the list and needs no new control:
  - **One figure per**, the default **One mark per** and each layer's
    **One … per** list the rows in order, variables included. "One bar per
    Side" averages every row below Side.
  - **Arranged as** has a row for each entry between the figure and the
    marks: same axes / by colour / panels.
- Numeric-x plots (lines, scatter) use the same list: rows between figure
  and mark are series on the same axes, colours, or panels; rows below the
  mark level are averaged.

The example: add Side; order task, Side, subject, trial; one figure per
the whole dataset; one bar per Side. For the other figure, move Side above
task and choose one bar per task.

A new row lands just above the key its variable is recorded at (Gender,
recorded per subject, goes above subject; Side, per trial, above trial).
That is where it is meaningful without moving anything.

## Backend changes

- `PlotSpec.key_order` may name joined variables' factor names as well as
  schema keys. One field, one meaning: the nesting order of everything
  that can group. (Name kept; the docs say "keys and grouping variables".)
- `levels.ordered_keys` and `reduce.layers.reorder_keys`: place every
  listed factor by its position; an unlisted joined variable keeps today's
  default (its key's depth). The stacked table's depths are the one source
  every reader already uses.
- `capability.level_lists`: build the lists from the table's hierarchy in
  that order, so variables appear in `key_order`, `figure_levels`,
  `mark_levels`; each entry says whether it is a schema key or a variable
  (`kind`), for the row's ✕ and label.
- `levels.figure_level_report`: a variable the plotted data lacks (not
  joinable) is refused with the source's own reason.
- A level at a variable recorded COARSER than a key above it in the list
  (Gender placed below subject) is constant inside that key: allowed, and
  the report says so in one sentence, rather than refusing.
- Exported code: `for_each` iterates schema keys only. A figure level at
  or below a variable (one figure per Side) cannot be one pipeline step
  per figure; `endpoint_iterate_keys` refuses with the reason, as it
  already does for a table's columns. The preview and image export work.
- Logs: `[key_order]` names variables; `[level]` lists what is averaged.

## Stages (one commit each, on main)

0. **Pin today.** Tests with a real database: Side recorded per trial,
   joined by "Group by…", grouped with task both ways through the existing
   `groups` order; bar values hand-worked. Shows exactly what already
   works before anything changes.
1. **Backend: variables in the order and in the levels.** The changes
   above. Tests: the user's two bar figures; a level at a variable; a
   per-subject variable above subject; lines (numeric x) with Side as
   colour, as panels, and averaged; export parity where exportable and the
   refusal where not.
2. **Frontend.** "Grouping order" with add / remove rows; the level
   dropdowns and Arranged as show variables. The Grouping section's
   "Group by…" moves here (the old one is folded away, not deleted).
   Reducer tests.
3. **Layers in the same list.** When two or more layers share an axis, a
   "Layers" row appears in the list and can be moved like any other
   (today it is fixed innermost, `roles.complete_assignment`). This is the
   earlier inside/outside request, said the same way as everything else.
4. **Browser journeys and docs.** Build the user's figures by clicking,
   bars and a time series; read tick labels, values, legend and panels from
   the figure in the DOM. Walkthrough and the three plot docs updated.

## Not in this plan

- Numeric grouping variables keep today's binning ("Group by…" offers
  them as it does now); no new binning controls.
- A variable as an iteration key of an exported pipeline step.

## Open questions

1. Stage 3 (a "Layers" row in the same list): include it, or leave layers
   fixed innermost for now?
2. A figure per value of a variable cannot be exported as a pipeline step
   (preview and image export only). Acceptable, with the reason shown?

## Changes made while implementing (2026-12-12)

- **Stage 0 finding.** The explicit grouping list (roles + `groups`)
  already ordered a key and a variable both ways. Under levels the variable
  was stuck below the key it was recorded at and `key_order` ignored it.
- **Two same-level bar layers side by side** (the case I had described to
  the user without testing) works and is now pinned
  (`test_layers_in_the_order.py`, and in the browser).
- **Layer placement lives in `PlotSpec.ordered_groups`**, not in
  `roles.complete_assignment` as first written: three readers call
  `ordered_groups` directly, so placing it anywhere else was ignored.
- **Colour with layers outside** stays one colour per layer (colour is
  paint, it does not need to be innermost). No new default.
- **No "constant inside that key" sentence** for a coarse variable placed
  below its key. It is allowed and harmless; not reported.
- **`figure_level_report` was not changed**: a variable that cannot be
  joined is refused earlier, by `groupable_variables`, with its reason
  (shown in the list's "cannot group this plot" fold).
- **Export of a fan-out over a variable** used to emit `Variable=[]` in
  `for_each`. Four tests in `test_factor_variables.py` exported such a spec
  by accident; they now draw the variable inside the figure.
- **The old Grouping section is unchanged and still visible**; its
  "Group by…" button opens the same picker.
- **`levelsFirst.test.ts` was not in `tsconfig.test.json`** until this
  work, so the frontend tests added with the levels-first rail had never
  run. They are registered now and pass.
- Drag to reorder added afterwards at the user's request (`moveKeyTo`,
  HTML5 drag like the Layers list; ↑ ↓ kept).
- Not done: numeric-variable grouping was not exercised by the new tests.
