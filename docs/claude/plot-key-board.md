# The key board: where each key of a plot goes

Plan: `.claude/plan-plot-studio-key-board.md` (2026-12-14). It replaced three
controls that answered one question between them: "One figure per" (a
select, pinned), each layer's "One line per" (chips, Layers tab) and
Figure > Panels "One panel per" (checkboxes). In `scistack-debug.log`
(2026-12-14, `SegmentedXSENS_TimeNormalized`) it took 18 configurations in
four minutes to make three key moves across them, because the figure was a
CUT in one key order: moving one key dragged others with it.

## What it is

Every key of the plot is a chip in exactly one of four rows.

| Half | Row | Stored as | Applies to |
|---|---|---|---|
| Whole figure | **Separate figures** | `PlotSpec.figure_by` (a set of keys) | every layer |
| Whole figure | **Separate panels** | `roles[key] = "facet"` | every layer |
| This layer | **Separate lines** (bars, …) | the key is in `Layer.group_by` | the selected layer |
| This layer | **Averaged together** | the key is left out of `Layer.group_by` | the selected layer |

- A chip moves by drag and drop, or by a click on it and then on a row.
- While a chip is held, every other row shows what ITS count would become
  ("→ 6 figures"), in place of the count it shows now, and the status line
  under the board says the whole result for the row under the pointer
  ("trial → Averaged together: 2 figures × 1 panel × 2 lines, 3 records
  each", plus "in every layer" for the two figure rows, or why not). Idle,
  that line says what the plot draws now. Nothing changes size while a key
  is held: a row that grew under the pointer moved the drop (found by the
  e2e drag, 2026-12-14).
- The number on a chip is how many values the key has in the rows plotted.
  An averaged key that cannot vary inside a mark says "1 per line" (the
  log's `side` under `joint_side = side`).
- It is pinned above the Layers and Figure tabs (`KeyBoard` in
  `PlotStudio.tsx`); the lower half follows the selected layer.
- "Only where" lines sit where they apply: a named comparison's "all rows /
  only X" for the whole figure under the top half, the layer's own
  (`Layer.where`, `LayerRowsRow`) under the lower half. Unnamed `where=`
  pairs are said as text with a link to Figure > Filters. Definitions of
  keys stay in their one editor; "Add a key" links open them.
- "What is in each line?" lists, for the figure shown, each mark and the
  records it averages (see below).

## Owners

| Concept | Owner | Readers |
|---|---|---|
| Which keys are a figure each | `PlotSpec.figure_by`, lowered by `partition.figure_nesting` in `PlotSpec.__post_init__` to `key_order` + `figure_level` | everything that already read `figure_level` / `key_order` (untouched) |
| A key's row, what a move draws, what a move writes | `scistackplot/model/board.py` (`placement`, `counts`, `refusal`, `moved`, `board_report`) | `capabilities()["board"]` |
| Which records a mark averages | `board.mark_members` (`scistackplot.mark_members`) | `plot_service.mark_members_for`, handler `plot_mark_members` |
| Drawing the board | `KeyBoard.tsx`; pure half `keyBoardCore.ts` | — |

The GUI decides nothing. A drop dispatches `applyBoardMove { patch }` with
the patch the report carries for that move (`moves[].patch`), applied
verbatim by `keyBoardCore.applyBoardPatch` (null removes a field). A patch is
WHOLE (it names `figure_by`, `figure_level`, `key_order`, `roles`, `groups`,
`mark_level` and each layer's `group_by`), so after a drop the board waits
for the next report before it takes another move (`data-pending`).

## `figure_by`: a set, not a cut

`figure_by=["subject", "joint"]` means exactly those keys are a figure each.
At construction the set is lowered: the chosen keys go to the front of
`key_order` and `figure_level` becomes the last of them, so the ~100 readers
of those two fields did not change. Consequences:

- Adding a key to the figures changes no other key's role.
- Reordering keys (Figure > Key order) cannot change what a figure is: the
  figure keys always nest first, so moving one only orders the figures, and
  an inside key moved above one comes back under it.
- `figure_by=[]` is one figure for the whole dataset; `None` is "not said"
  (an older plot: `figure_level` alone decides, and its board still reads
  the placement it draws). The first move on such a plot writes the set.
- A stored `figure_level` that disagrees with the set loses, with a WARN
  (`[figure_by]`).
- Switching plot type no longer moves the level once `figure_by` is set
  (`roles._level_for_kind`).

## What a move writes (`board.moved`)

- `group_by` of the layer = figure keys + its line keys + panel keys.
- A key that leaves the top half (figures or panels) stays a line in the
  OTHER layers, so nothing is averaged by surprise.
- A key that leaves the figures returns to its dataset position in the key
  order (the lowered order had put it in front).
- `Layer.level` and `Layer.summary`, and `mark_level`, are cleared: the set
  says it.

**A plot from before levels** (`figure_level` is None: each key has a role
of its own) has no board. The report says so and carries `start`, the patch
for one figure with every key inside it; the rail's "Place its keys on the
board" applies it, and the keys are moved from there. (The removed "One
figure per" select was the only other way to give such a plot a level.)

Refused (v1): unkeyed table columns as a figure; a move that leaves a plot
type that needs a sample without one. Not offered at all: a plot with no
plot level (roles set by hand), heatmap and `plot_` layers, Stat Studio's
rail. A line coarser than its figure cannot be made on the board.

## Counts

`board.counts(frame, placed)` works on the rows the figure is drawn from
(`reduce.resolve._plan(...).frame`, after filters and `where=`), key columns
only. Counts do not depend on nesting order, so a what-if is a few
group-bys: about 50 ms for 21 moves on the test fixture. Every offered
move's counts are tested against the figure `resolve` draws after it
(`scistackplot/tests/test_board.py`, `scistack-gui/tests/test_plot_service.py`).

Means are nested (a mean of trial means), not pooled; "records each" counts
the records a mark holds, not the steps of the nesting.

## "What is in each line?"

`mark_members(spec, table, layer, figure=None)` returns, for one figure
(named by its key values; the first when none matches), one entry per mark:
its panel and mark values, how many records it averages, and those records
by the averaged keys (the first 200). `unequal` says the marks do not all
hold the same number; the service also logs a WARN (`[members]`). The GUI
asks on demand, never with every edit.

## Logs

- `[figure_by]` DEBUG: the set and what it lowered to; WARN on a disagreeing level.
- `[board]` INFO: each layer's four rows and counts; how many what-if moves in how many ms.
- `[members]` INFO / WARN: the figure listed, marks, records each.
- Browser console: `[Plot Studio] board_move <key> -> <row> (<layer>) predicted …`, `[Plot Studio] mark_members …`.

## Tests

| What | Where |
|---|---|
| The set: lowering, round trip, reorder cannot change figures | `scistackplot/tests/test_figure_by.py` |
| Placement, moves, parity with `resolve`, members | `scistackplot/tests/test_board.py` (fixture `gait_helpers.py`, shaped like the log) |
| Through the service, real DuckDB | `scistack-gui/tests/test_plot_service.py` (the last two tests) |
| Patch applied verbatim, count wording | `keyBoardCore.test.ts`, `plotSpecReducer.test.ts` |
| A real browser: click, drag, inspect | `scistack-gui/tests/e2e/test_plot_key_board_journey.py` |
| Shared e2e helpers | `gui_e2e.py`: `board`, `board_move`, `figures_by`, `group_down_to` |

## "Not used" and the Derived keys window (2026-12-14)

A fifth row under the layer's half: the project's derived keys this plot
does not use (`projectKeys.notUsed`: the project's keys minus `spec.uses`
minus the keys on the board). Click one to use it (`uses` gains the name;
the board then shows it in the row its default gives, to be moved). Drop or
click a held used key there to stop using it: the backend's patch
`board.unuse[key]`. A name in `uses` the board does not show (deleted, or
not this data's) is listed with ✕. A variable key the plotted variable
cannot join is disabled with the backend's reason. The "Add a key" links
and the unnamed-pairs line are gone: keys are made in the Derived keys
window ("Derived keys…" on this row). "Only where" lists the where keys in use.

## Order within a row; Filters and Key order sections removed (2026-12-14)

Figure > "Key order · every layer" and Figure > "Filters" are gone (user
decision). The order of the keys is now the order of the chips in a row of
the board, outermost first:

- Hold a chip: its row's head shows "◀ outer" / "inner ▶"; or drop the chip
  on another chip of its own row (it goes before it).
- Figures row: writes `figure_by` in the new order (`setFigureOrder`; the
  set is the same, so what a figure is does not change).
- Panels, marks and Averaged rows: write the plot's ONE `key_order`
  (`setKeyOrder`, the action the old section used), for every layer. The
  edit only moves a name in the list (`keyBoardCore.placedBeside`); what the
  order means is `partition.lowered` / `figure_nesting`.
- "Not used" has no order.

Removed with Filters: the per-key level pickers (tick which values of a
non-schema key to plot) and the min/max range on a scalar measure. The
engine still reads `spec.filters`; the GUI only writes a where key's
outcome there now. Schema keys are still chosen in Figure > locations.

## "Not used" for the table's columns (2026-12-15)

Asked for: "I need to be able to move non-derived keys, e.g. ColName, into
the Not used section", then narrowed the same day: ONLY `ColName`. A schema
key of the records' address is always in a row and is never offered "Not
used" (`board.aside` holds column factors only). `ColName` cannot leave the
table, so for it "Not used" means: it splits nothing, in any layer.

- **What is written** (`board.set_aside`, the one owner): the key leaves
  the figure set, the panels, every layer's `group_by` and a Colour by (so
  it is averaged in every layer), and its name joins `PlotSpec.set_aside`.
  Its place in the key order and its filters stay.
- **`PlotSpec.set_aside` decides only where the chip is shown.** The engine
  does not read it: the averaging is in the sets. A name in it that some
  layer splits by after all (a layer added later, a spec edited by hand) is
  shown in the row it is drawn in, with a WARN (`[board] set aside but still
  split by a layer`).
- **The report**: `board.aside[key] = {available, reason, patch}` for the
  table's column factor(s) only (a used project key has `unuse`);
  `board.set_aside[key]` is the patch that brings a set-aside key back to
  "Averaged together" (`board.brought_back`). Set-aside keys are left out of
  every layer's `rows`. Moving one straight to a row also takes it out of
  the list.
- **Unkeyed `ColName` is allowed (2026-12-15, user decision).** It was
  refused ("there is nothing to average them into") the day the row was
  made, which left "Not used" unusable for a table like ROM_df (`ROM - Left`,
  `ROM - Right`, no key read from the names). No Group by can name unkeyed
  columns (`levels.keyed_fields`), so the move stores a ROLE instead:
  `board.moved` writes `roles[ColName] = collapse` for "Averaged together"
  and "Not used", as it already wrote `group` for the marks' row. The role
  is the plot's, so the columns are averaged in every layer.
- **The list says it.** `mark_members(...)["columns_note"]`
  (`board.columns_note`, the one wording) is set when a mark is a mean
  across two or more columns: it names them and says to move `ColName` to a
  row if they are different quantities. Shown above "What is in each …?"
  (`board-members-columns`), and logged (`[members]`).
- **GUI**: `keyBoardCore.notUsedOffer` picks the backend's offer for the
  held key (`unuse` or `aside`); a set-aside chip is
  `data-testid="board-aside-chip"`, a click brings it back.
- **Tests**: `scistackplot/tests/test_board.py` (the last five),
  `keyBoardCore.test.ts`.

## Drag from "Not used" to a row; only the keys that apply (2026-12-15)

- **Drag.** A chip in "Not used" is draggable to any of the four rows (a
  click still uses it where its default puts it). A project key is not in
  the table until it is used, so the backend has no move for it: the drop
  dispatches `useDerivedKey`, remembers `{key, row}` (`placing`), and when a
  report shows the key on the board applies the backend's own move
  (`keyBoardCore.placingStep`: wait / done / move / refused). A refused row
  leaves the key where its default put it, logged. A set-aside `ColName`
  chip is dragged with the ordinary move (its patch clears `set_aside`).
- **Only the keys that apply.** `capabilities.project_keys = {key: reason |
  null}` (`plot_service.project_key_relevance`; the rule is
  `scistackplot.model.derived.relevance`): a column-name key applies when
  the plot draws one of the columns it names, a typed or where key when
  every key it reads applies or is a key of the rows. Computed with every
  report from the columns of ALL plotted variables, so it follows the
  layers as they are added and removed. A variable key the data cannot
  join (`describe.groupable_refused`) is treated the same. Keys that do not
  apply are not listed; one line under the row says how many
  (`board-not-applying`, the tooltip names each with its reason). Unknown
  columns or keys (no catalog read yet) rule nothing out.
- **Log**: `[derived_keys] plot of [...]: n of m project key(s) do not
  apply: {...}` (GUI service, INFO).
- **Tests**: `scistackplot/tests/test_derived_keys_owner.py` (the last),
  `keyBoardCore.test.ts` (placingStep).

## The two halves fold (2026-12-15)

The rail was out of room, and a figure's or a layer's keys are rarely
touched once set. "Whole figure · every layer" and "This layer · <name>"
each fold on their own: the heading is the toggle
(`data-testid="board-half-toggle"`, `data-half`), and folded it says the
half's rows in one line (`keyBoardCore.halfSummary`). The open state is two
more ids of the rail's one owner (`sidebarGroups`: `boardFigure`,
`boardLayer`; kept per viewer in localStorage, both open by default). The
body is hidden, not unmounted. While a key is held both halves are open (a
folded half has no row to drop on) and fold again when it is let go. "Not used"
is part of the layer half and folds with it (user, same day); the folded
heading then says how many keys wait there ("· Not used: 2"). The status
line and "What is in each line?" stay visible.
