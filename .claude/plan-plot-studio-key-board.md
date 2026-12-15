# Plan: the key board (one place that says where each key goes)

**Drafted:** 2026-12-14. **Status:** approved as written and built the same
day (stages 0 to 6); not committed. What was built, and where it differs from
this text, is under "As built" at the end. Reference doc:
`docs/claude/plot-key-board.md`.
**Mock:** https://claude.ai/artifact/NfNBhufFzGPVBVwZDMVvgq
**Read first:** `docs/claude/plot-layers-and-levels.md` ("Levels first",
"`Layer.group_by`", "Group by is structure"), `plot-studio-controls.md`,
`derived-keys-project-store.md` ("A named `where=`"), `grugbrain-principles.md`.

## Why

`scistack-debug.log`, 2026-12-14 14:55:44 to 14:59:28, plotting
`SegmentedXSENS_TimeNormalized`: the wanted figure was three key moves away
(joint to figures; trial and cycle to averaged). It took 18 resolved
configurations, three of them 176-line figures, one 264-figure fan-out.

Causes, each visible in the log:

1. **Figures are a cut in an order, not a set.** "One figure per joint" for a
   column-name key moved `joint` to the front of `key_order`
   (`layers.setFigureLevel`), so subject, session, task, trial and cycle all
   fell inside the figure (14:55:51, 88 lines, pooled across subjects).
2. **Reordering changes meaning invisibly.** Moving `joint_side` above `joint`
   in Grouping order made 6 figures out of 3 (14:59:08).
3. **Nothing says what a choice yields before it is rendered.**
4. **Four controls in two tabs hold one decision:** One figure per, One line
   per (per layer), One panel per, Grouping order.

The engine already resolves every key to one of four roles (`roles={...}` on
each `resolve:` line). The board shows and edits exactly that.

## What the user gets

One board pinned above the Layers / Figure tabs, in two halves.

| Half | Row | Stored as | Scope |
|---|---|---|---|
| Whole figure | Separate figures | `PlotSpec.figure_by` (**new**, a set) | every layer |
| Whole figure | Separate panels | `PlotSpec.roles[key] = "facet"` (as today) | every layer |
| Whole figure | Only where | `PlotSpec.filters` on a comparison key (as today) | every layer |
| This layer | Separate lines (the backend's mark word: lines / bars / points) | `Layer.group_by` (as today) | the selected layer |
| This layer | Averaged together | the keys `Layer.group_by` leaves out (as today) | the selected layer |
| This layer | This layer only where | `Layer.where` (as today) | the selected layer |

- Every key is one chip in exactly one row: schema keys, derived keys
  (mapping and column-name), joined grouping variables, named `where=`
  comparison keys. A glyph and tooltip give the origin.
- Chips move by drag and drop, by click-then-row, and by keyboard.
- While a chip is held, every other row says what dropping there would give:
  "3 figures x 1 panel x 2 lines, 21 to 23 records each", in the warning
  colour above 100 lines or figures. Top-half rows add "(every layer)".
- A chip's number is its count of values in the rows actually plotted. A key
  that cannot vary inside a mark reads "1 per line".
- "Show which records are in each line" lists, per mark: its identity, its
  record count, the keys that are the same in every record, the averaged
  combinations, and "23 of 25 trial x cycle combinations have a record".

## Decisions to confirm (my recommendation first)

- **D1. Figures become a stored set, `PlotSpec.figure_by`.** It is lowered to
  the `(nesting, figure_level)` the engine already reads, in one place, the
  way `Layer.group_by` was in stage 4d (`partition.lowered` /
  `nesting_for`). The ~100 existing reads of `figure_level` do not change.
  Alternative rejected: the GUI keeps writing `key_order` + `figure_level`
  to fake a set; that is cause 1.
- **D2. The backend owns a move.** `board.moved(spec, layer, key, row)`
  returns the new spec. Capabilities send, per offered move, the counts AND
  the spec patch; the GUI applies the patch verbatim. The predicted counts
  are computed from the same moved spec, so prediction and result cannot
  diverge (NOTE 4). Alternative rejected: a TypeScript edit plus a separate
  Python prediction, two owners of "what a move does".
- **D3. A layer coarser than the figure (D6 of 2026-12-10) is not creatable
  from the board in v1.** A saved plot that has one draws as before and the
  layer half shows the backend's `coarser_than_figure` sentence.
- **D4. Grouping order stays its own Figure section in v1** (nesting, and
  "+ Group by a variable"). With `figure_by` stored it can no longer change
  which keys make figures. Reordering chips inside a row is backlog.
- **D5. Definitions keep their one home.** Derived keys editor and
  Figure > Filters (pairs, outcome names, project library) are untouched.
  Only the "Plot: all / only ..." select and the layer's "Rows" select MOVE
  to the board (not copied). An unnamed `where=` pair shows on the board as
  text with a link to Filters.
- **D6. Not in v1:** Stat Studio's design-only rail; plots with no figure
  level (text count bar); heatmap and `plot_` function layers (their half
  shows the backend's reason); colouring by a key that is constant within
  each mark (backlog; it would have made "Colour by side" work at 15:00:27).
- **D7. Old controls are hidden, not deleted,** when the board is shown:
  One figure per, `GroupByRow`, Figure > Panels "One panel per".
- **D8. Older plots are not converted.** The board reports the placement
  the engine resolves from `figure_level` / `level`; the first move stores
  `figure_by` (and `group_by`), as the first Group by click does today.

## Stages (one commit each; suites run between)

### Stage 0: check the assumptions (read only, no commit)

I planned from the docs and the log, not from every source file. Confirm:

- where `key_order` and `Layer.group_by` are lowered
  (`reduce.layers.reorder_keys`, `_group_key_order`, `levels._with_group_level`,
  `compiled.compile_spec`) and that a figure set can be lowered at the same seam;
- that `roles[key] = "facet"` already splits every layer ("The panels own
  their keys") for every levelled plot type;
- what `capabilities` has in hand (the layer table after filters?) and the
  cost of one `complete_assignment`;
- whether `plot_data` / `reduce._plan` exposes rows before the pre-collapse
  (needed by stage 5);
- which lists a new spec field must join (`spec_wire`, `design.py`,
  `presets.py`, `restore.py`, `codegen.py`, the maximal wire spec, the
  generated TS types, the bundles).

If one fails, the plan is revised before code.

### Stage 1: `PlotSpec.figure_by` (scistackplot)

- `model/spec.py`: `figure_by: list[str] | None`. None = not said
  (`figure_level` decides, as today). `[]` = one figure for the dataset.
- `model/partition.py`: `figure_cut(figure_by, nesting) -> (nesting, level)`:
  the set's keys outermost in the plot's own relative order, the level the
  last of them (or `WHOLE_DATASET`). THE one reader, applied where
  `key_order` is applied. `Layer.group_by` lowering then runs inside it.
- A key in `figure_by` that a layer's table lacks: today's rule for "a level
  the table doesn't have" applies; logged.
- Wire, design/preset classification, restore, codegen, exported code.
- Log: `[figure_by] figures per [...] -> nesting [...], level L` (INFO);
  WARN when `figure_by` and a stored `figure_level` disagree (set wins).
- Tests (`scistackplot/tests/test_figure_by.py`, hand-worked, real tables):
  - the log's case: `figure_by=[subject, session, task, joint]` gives 3
    figures and leaves trial, cycle, joint_side inside;
  - adding a key to the set never changes another key's role (every key);
  - `figure_by` equal to a prefix draws the same as that `figure_level`;
  - a spec with only `figure_level` draws as before.

### Stage 2: `model/board.py` (scistackplot) and `capabilities.board`

One module, three questions:

| Function | Answers |
|---|---|
| `placement(spec, table, layer)` | each key's row, read from the resolved assignment (never re-derived), plus origin (`derived_from`, `compared_with`, joined), value count, constant-within-mark |
| `moved(spec, layer, key, row)` | the spec after a move: writes `figure_by`, `roles`/`groups`, `layers[].group_by`; a key leaving the top half lands in each layer's lines (nothing averaged by surprise, the 2026-12-13 rule) |
| `counts(frame, placement)` | figures, panels per figure (max), marks per panel (max), records per mark (min, max), on the post-filter key frame |

`capabilities.board = {figure_rows, layers: {name: {rows, available,
reason, mark_word}}, moves: [{key, row, layer, counts, too_many, patch}],
where: {...}}`. No new endpoint.

- Log: `[board] <layer>: figures [...], panels [...], marks [...], averaged
  [...] -> F x P x L, n records` (INFO, each resolve: the log line this
  investigation had to infer); `[board] N what-if moves in T ms` (timing).
- Tests (`test_board.py` + `scistackplotdb/tests/test_board_gait.py`, real
  DuckDB, the log's shape: 5 trials, 44 trial x cycle, 6 columns, column-name
  keys, a joined `side`, a named `where=`):
  - the session replayed: 3 moves from the 14:55:44 placement reach 3 x 1 x 2;
  - **parity:** for every offered move, `counts` of the prediction equals
    what `resolve` then draws (figure count, `[marks]` lines and panels);
  - `placement(moved(spec, ...))` puts the key in the asked row and no other
    key anywhere else;
  - an older spec (`figure_level`, `level`, `summary`) reports the placement
    it draws;
  - `side` under `joint_side = side` is reported constant within each mark.

### Stage 3: the board in the rail (GUI layer only)

- `KeyBoard.tsx` (+ `keyBoard.ts` for the pure bits: which target a drop
  names; nothing that decides meaning). Mounted in `PlotStudioRail.tsx`
  above the tabs; the layer half follows `selectedLayer`.
- Reducer: one action `applyBoardMove { patch }` (D2). `PlotStudio.tsx`
  gets no new state: drag state is local to the component.
- Drag and drop (HTML5), click-then-row, and keyboard (focus a chip, arrow
  to a row, Enter). Row hints come straight from `board.moves`.
- Hidden when the board is shown: One figure per, `GroupByRow`,
  "One panel per" (D7). "+ Add key" on the board opens the existing
  derived-key / named-comparison / group-by-a-variable editors.
- Console log: `[Plot Studio] board_move key from -> to (layer) predicted F x P x L`.
- Tests: `keyBoard.test.ts`, `plotSpecReducer.test.ts`; one browser journey
  `tests/e2e/test_plot_key_board_journey.py`: drag three chips, assert the
  hint text before each drop equals the caption after it, and the drawn
  traces.

### Stage 4: where= on the board

- Top half "Only where": the named comparisons' "Plot" select moves here
  (`keptOutcome` / `withKeptOutcome`, unchanged edits); unnamed pairs as
  text + "Edit in Filters".
- Layer half: `LayerRowsRow` moves here.
- A layer left with no rows says so in the board and the caption (backend
  sentence), instead of an empty figure.
- Tests: extend `derivedKeys.test.ts` and the ipsi/contra journey.

### Stage 5: what is in each mark

- `scistackplot.mark_members(spec, table, layer, figure)` on the same
  `reduce._plan` rows the figure uses: per mark `{identity, n, constant:
  {key: value}, averaged: [...combinations], present, possible}`.
- One on-demand handler `plot_mark_members` (too large for capabilities;
  listed in `api.ts`'s route table). The board's button and a click on a
  mark open the same view.
- Log: `[members] <layer> figure i: M marks, n min..max records` (INFO);
  WARN when marks of one layer average unequal counts.
- Tests: hand-worked members for the gait table (R: 23 records, L: 21;
  "23 of 25"); a browser assertion that the count shown equals the count in
  the caption.

### Stage 6: docs

Update `plot-studio-controls.md` and `plot-layers-and-levels.md` (one live
doc per concept), add the board to `docs/claude/README.md`, move the plans
this supersedes in part (`plan-plot-studio-levels-first-rail.md`) to
`.claude/archive/` with a pointer.

## Risks

- **`figure_by` beside `key_order`:** two fields touch nesting. Mitigated by
  one lowering function and the "never changes another key's role" test.
- **What-if cost:** keys x 3 moves x one assignment each, on every resolve.
  Measured in stage 2; if slow, computed for the held chip only (still
  inside `capabilities`, keyed by the request).
- **Layers with different keys** (an EMG layer has `muscle`, not `joint`): a
  top-half chip one layer lacks needs a note. Shape of the note is decided
  in stage 2 from what the engine does today.
- **Hot spots:** `PlotStudioRail.tsx` gains one mount and loses three; no
  feature is added to `PlotStudio.tsx`.

## Running the tests (no Python in this environment)

```
python -m pytest scistackplot/tests/test_figure_by.py scistackplot/tests/test_board.py -q
python -m pytest scistackplotdb/tests/test_board_gait.py -q
python -m pytest scistackplot/tests scistackplotdb/tests scistack-gui/tests -q
cd scistack-gui/frontend && npx vitest run src/components/PlotStudio
python -m pytest scistack-gui/tests/e2e/test_plot_key_board_journey.py -q
```

## As built (2026-12-14)

Differences from the plan above, and decisions taken while building:

- **Where the set is lowered.** `figure_by` is lowered in
  `PlotSpec.__post_init__` (`partition.figure_nesting`), not at the table
  seam: no table is needed, and every reader of `figure_level` / `key_order`
  stays untouched. A key the table lacks keeps today's rule.
- **D7 (hide the old controls) became "remove"** at the user's request: "One
  figure per", "One line per" and "One panel per" are gone from the frontend,
  with the reducer actions `setFigureLevel`, `setLayerGroupBy`,
  `setArrangement`, their pure edits in `layers.ts` and their tests.
  `layers.setFigureLevel` stays for "Plot…" from the Data view
  (`openedAtFigure`). The backend still reports `figure_levels`,
  `panel_keys` and each layer's `group_by` (the last feeds the board's
  "Colour by paints nothing" line); `panel_keys` has no reader in the GUI now.
- **Predictions while a key is held.** Not a line added to each row: a row
  that grew under the pointer moved the drop (found by the e2e drag). Each
  row's own count becomes what it would be, in place, and one fixed status
  line under the board says the whole result for the row under the pointer.
- **A second move waits** for the backend's report after a drop
  (`data-pending`): a patch is whole, so one built on the old placement
  would undo the first.
- **Stage 5.** The list opens from the board ("What is in each line?"). A
  click on a mark in the figure does not open it (not built). No "N of M
  possible" count: with a constant averaged key it misled; unequal counts
  are said and logged instead.
- **Stage 2's DuckDB test** is in `scistack-gui/tests/test_plot_service.py`
  (through the service), not `scistackplotdb/tests/test_board_gait.py`.
- **e2e.** `gui_e2e.py`'s `group_down_to` / `GROUP_BY_JS` now drive the
  board; `board`, `board_move`, `figures_by` are new. The six older journeys
  were moved to them.
- `.claude/plan-plot-studio-levels-first-rail.md` moved to `.claude/archive/`.

