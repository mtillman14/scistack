# Plan: Best Player journeys, end to end through the DOM (first target: submodules)

*Drafted 2026-12-08, rewritten the same day around user journeys. Status: awaiting approval.*

## Goal

The e2e tests should catch **logic errors** anywhere in the stack (DOM → React →
HTTP/WS → scistack_gui → scidb → scifor → DuckDB → back to the screen) on the
paths a user actually takes. A user builds the canvas by hand, piles edits onto
one project, and ends at a figure. So the tests are **a few long journeys**,
built entirely in the UI, with **checkpoints** that compare the screen and the
database against an **oracle**: answers computed by plain pandas, never by
SciStack.

The existing browser tests (`scistack-gui/tests/e2e/`) stay as they are. They
check that something happened. These check that it was right.

## Decisions (user, 2026-12-08)

| Question | Decision |
|---|---|
| Scenario | **Best Player** (players × games, unbalanced: Jordan 2 games, Harper 3, Morgan 4, Casey 18, Emerson 16, others 20) |
| First coverage | Extract + ports; navigate + run; badges + wiring errors; bindings + Duplicate |
| Shape | **Journeys built in the UI** that keep their state, with checkpoints. A few short tests for edge cases a user hits by mistake. (Replaces "seed in code, act in UI", which skipped the hand-built canvas and reset state between tests.) |

Not in scope: VS Code webview glue, MATLAB (the user's machine only), migration (beta).

## Why journeys (and what they cost)

- **Real starting state.** A hand-built canvas stores placed nodes, drawn edges
  and edit statements, not recorded runs adopted onto the canvas. Seeding in
  code tested the second.
- **Accumulated state.** Bugs in `submodule-ports.md` (hides not moving with an
  extract, glue ids clashing) appeared only after a sequence of edits. A journey
  builds that sequence up; a fresh copy per test never does.
- **They end where the user ends:** the data view, the figure, the export.
- **Grugbrain fit:** a handful of e2e paths, each one a real story.
- **Costs:** minutes per journey, and a failure stops the rest of that journey.
  Checkpoints keep it easy to find: each one logs a named step, saves a
  screenshot, and fails with the oracle diff + server.log path + the backend's
  canvas (`GET /api/pipeline`) next to the DOM.

## 1. The scenario project

### Story and pipeline

The coach's Best Scorer question, extended with two small functions the user
writes in their editor (`src/best_player/analysis.py`). The journey writes this
file to disk, which is what saving in an editor does; then the GUI discovers it.

```
game_stats_csv ─▶ pandas.read_csv ─▶ GameStats ─▶ shooting_pct ─▶ ShootingPct ─▶ season_average ─▶ SeasonAvg
 (PathInput)                         (player×game)                (player×game)    (per player,        (player)
                                                                                    min_games=3)
```

- `shooting_pct(game_stats)`: `shots_made / shots_attempted` for one row. There
  are no zero-attempt rows (checked).
- `season_average(shooting_pct, min_games=3)` runs once per player. It returns
  the mean, or NaN below `min_games`. At the default, Jordan is NaN. With
  `min_games=2` he has a value. **That difference is the oracle for bindings.**

### Files (one owner each)

| Thing | Owner | Consumers |
|---|---|---|
| Season 1 CSV | `docs/examples/data/game_stats.csv` (exists; read, never copied into the repo) | walkthrough docs, journeys, oracle |
| Season 2 CSV | `scistack-gui/tests/e2e/projects/best_player/season2_stats.csv` (new, small, deterministic: 6 players × 8 games, Jordan healthy) | J2, oracle |
| `analysis.py` text | `scistack-gui/tests/e2e/projects/best_player/analysis.py` | J1 writes it into the project like an editor save; the differential check imports it |
| Expected values | `scistack-gui/tests/e2e/best_player_oracle.py` (pandas/numpy only; never imports scidb) | every checkpoint |
| Gestures + checkpoint helper | `scistack-gui/tests/e2e/gui_e2e.py` (extended) | every journey |

The walkthrough docs stay unchanged.

### Journey state

J1 ends by stopping its server and snapshotting the project folder
(session-scoped). J2 starts from J1's snapshot, and J3 from J2's. If an earlier
journey failed, the later ones **skip with "needs J1/J2"**, never start from a
seeded stand-in. Each journey can also be run on its own (it re-runs its
predecessors first).

## 2. Gestures (read from the frontend, 2026-12-08)

| Action | Gesture | Where |
|---|---|---|
| Select several nodes | Ctrl+click (React Flow default; `PipelineDAG` sets no `multiSelectionKeyCode`) | `PipelineDAG.tsx` `onSelectionChange` |
| Extract | button "⧉ Extract N nodes to submodule" (top-left, shown when >1 selected) → name box → Enter | `PipelineDAG.tsx:1107-1132`, `handleExtract` |
| Open a submodule | double-click the placement | `PipelineDAG.tsx` `onNodeDoubleClick` → `descend` |
| Place a submodule again | drag it from the sidebar's Edit tab onto the canvas (HTML5 drag-and-drop) | `EditTab.tsx:622`, `PipelineDAG.tsx` `onDrop` |
| Duplicate | "⎘ Duplicate" on the placement → name form → Enter | `PipelineNode.tsx:195-232` |
| Tunables | ⚙ on the placement → `TunablesPanel` | `PipelineNode.tsx:212`, `Tunables/TunablesPanel.tsx` |
| Undo | Ctrl+Z on the page | `useUndoShortcuts(pageUndo)` |
| Data view | node context menu → "▦ Data view" (`data-testid="menu-data-view"`) | `PipelineDAG.tsx:1295` |
| Export | "⇧ export project" | `ProjectExportButton.tsx:92` |
| Import | **not in the browser GUI.** The extension runs `python -m scistack_gui.bundle_cli import`; the journey runs that same command with the args `bundleImportCore` builds. The VS Code dialogs themselves are not covered | `extension/src/bundleImport.ts` |

**Still to find in Phase 0:** the project-creation screen's fields
(`scistack-gui` with no database), how a step is set to run once per player
(the run-options / schema-level control), Plot Studio's save and saved-plots
rail, and ✓ verify.

Missing test ids (GUI layer, NOTE 3) are added as each gesture needs them: the
extract button, the placement node and its ports (in DOM order), its badges,
the breadcrumb crumbs, ⎘ Duplicate, ⚙ and the tunables fields.

## 3. The journeys

Each **C** is a checkpoint: screen + database vs the oracle, plus a screenshot.

### J1 — "Who's the best shooter?" (build from nothing)

1. Open `scistack-gui` with no database → create `best_player`, schema `player, game`.
2. Path input `game_stats_csv` → `pandas.read_csv` → variable `GameStats`; ▶ Run.
   **C1:** 123 GameStats records; ✓ on read_csv; run report counts.
3. ▦ Data view on GameStats. **C2:** footer "123 of 180", 57 missing; the
   missing games per player match the oracle (Casey 2, Emerson 4, Harper 17,
   Jordan 18, Morgan 16).
4. Save `analysis.py`; add `shooting_pct` and `season_average` from the
   Functions tab; create ShootingPct, SeasonAvg; wire them; set season_average
   to run per player; ▶ Run. **C3:** 123 ShootingPct, values equal the oracle
   per row; 9 SeasonAvg, Jordan NaN, the rest equal the oracle; every node
   up to date.
5. Plot Studio on SeasonAvg: a bar per player, save as `Shooting by player`.
   **C4:** the Plotly bar heights (`gd.data`) equal the oracle; Jordan has no
   bar.

### J2 — "Package the analysis, then reuse it" (submodules)

Starts from J1's snapshot.

1. Ctrl+click shooting_pct, ShootingPct, season_average → Extract, but the user
   mistypes the name. Ctrl+Z. **C5:** canvas flat again, exactly as at the end
   of J1 (same nodes and edges via the API and the DOM).
2. Extract again as `ShootingAnalysis`. **C6:** parent shows
   `GameStats → [ShootingAnalysis] → SeasonAvg`; ports `in: GameStats`,
   `out: SeasonAvg` (the `submodule-ports.md` table row for C–E); ▶ Run →
   every step skipped, record counts unchanged; reopen `Shooting by player` →
   same Plotly data as C4.
3. Double-click the placement; breadcrumb back. **C7:** inner canvas has the
   input/output nodes + the three steps; back on main, the same nodes as C6.
4. The coach wants a looser rule to compare against. Drag `ShootingAnalysis`
   from the sidebar again. **C8:** the new placement shows 🔌 "2 ports not
   connected". Connect GameStats → its input and its output → SeasonAvg; ⚙ set
   `min_games=2`; ▶ Run. **C9:** both versions of SeasonAvg exist; the strict
   one still has Jordan NaN, the loose one has Jordan's value from the oracle;
   the other players are identical in both.
5. Season 2 arrives. Path input `season2_csv` → read_csv → `Season2Stats`; run.
   Try connecting Season2Stats to a `ShootingAnalysis` placement's input.
   **C10:** refused, and the message names ⎘ Duplicate; nothing stored (the API
   edges are unchanged). Click ⎘ Duplicate, name it `ShootingAnalysisS2`, wire
   Season2Stats in, run. **C11:** season 2 averages equal the oracle on
   `season2_stats.csv`; season 1's results are untouched; changing ⚙ on the
   copy leaves the originals' values alone.

**Open question for Phase 0:** where do two placements' SeasonAvg outputs go?
C9 and C11 assume they are kept apart as variants (Variants view, Plot Studio
variant picker). If they overwrite each other, that's either a bug or a design
point, and I'll bring it to you before writing C9/C11.

### J3 — "The data changed, and a colleague wants it" (state + sharing)

Starts from J2's snapshot.

1. Correct one season-1 row (Avery G05 `shots_made`) in the CSV file.
   **C12:** read_csv, both season-1 placements and everything after them show
   stale; the season-2 chain stays up to date. ▶ Run → values equal the oracle
   recomputed on the edited CSV; only Avery's averages changed; the saved
   figure's bar for Avery moves to the new value.
2. ⇧ export project (history on, data off) → `bundle_cli import` into a new
   folder → a second `gui_server` on it → set the path inputs → ▶ Run →
   ✓ verify. **C13:** every step reported as reproduced; SeasonAvg (both
   versions) equals the oracle; `Shooting by player` renders the same Plotly
   data.

### Short tests (mistakes a user makes)

Each starts from J2's snapshot, on its own copy.

| Test | Gesture | Check |
|---|---|---|
| disconnected inside | open the submodule, delete the ShootingPct → season_average edge | ⚠/🔌 "disconnected inside" badge on every placement, severity from `runnable_routes`; run skips with the reason |
| illegal port connection | connect a function straight to a port | refusal message from `ports.illegal_remedy`; nothing stored |
| remove a port | hide the input node inside | its outer edges disappear on every placement; Ctrl+Z brings both back |

### Cross-check (not a journey)

On J1's snapshot: run the same pipeline in code (`for_each` with
`analysis.py`) on a fresh database, and assert SeasonAvg equals the GUI's.
This checks the oracle and the GUI against each other.

## 4. Harness additions (`gui_e2e.py`)

- `checkpoint(page, server, name, check)`: logs `[journey] C6 …`, runs `check`,
  saves `C6.png`, and on failure raises with the diff, screenshot, server.log
  path and the API's canvas JSON.
- Gestures as functions named after the user's words: `ctrl_select`,
  `extract(name)`, `open_submodule`, `breadcrumb_to`, `place_from_sidebar`,
  `duplicate(name)`, `set_tunable`, `undo`, `connect(src_handle, dst_handle)`,
  `run(node) -> run_done`.
- `db_values(project, var)`: loads a variable in a subprocess and returns JSON.
- `plotly_data(page)`.
- Timing per step logged, so slow steps show up in the CI log.

## 5. Phases

0. **Probe (small, no test commits):** find the gestures still unknown (§2),
   answer the two-placements question, check that ctrl+click and HTML5
   drag-and-drop work in headless Chromium, and time a server start-up and one
   run. Report back before Phase 1.
1. Oracle + J1 (C1–C4) + the cross-check.
2. J2 (C5–C11), with the test ids it needs.
3. J3 (C12–C13) + the short tests.

Each phase: green locally
(`/workspace/.venv-linux/bin/python -m pytest scistack-gui/tests/e2e/test_best_player_journeys.py`),
then a commit to main. The CI `gui-e2e` job picks the file up unchanged.

## Phase 0 findings (2026-12-08)

- **Chromium:** launches headless from /ms-playwright (build 1255); the
  existing 13 browser tests: 10 pass, 3 skip on purpose, 70 s.
- **Gestures in headless Chromium:** ctrl+click → "⧉ Extract 2 nodes" works;
  sidebar drag (Submodules tab → pane) places a second placement, which shows
  "🔌 2 port(s) not connected" (C8). Gotchas the helpers must own:
  a plain click on a node's centre can hit its ▶ (click at the corner);
  selecting a variable swaps the palette for the node panel
  (`panel-back-to-palette` first); a placement's ▶ opens the "Run <name>" plan
  dialog that needs its own ▶ Run.
- **Timings (smoke project):** server up 1.3 s, canvas 1.7–2 s, extract 1.8 s,
  drag-place 1.0 s, placement run 3.7 s.
- **Two placements (C9/C11):** outputs coexist as variants, no overwrite.
  ▶ on either placement runs every distinct binding (`_as_placed`). The
  default-valued one has *no* branch params; the bound one carries
  `season_average.min_games=2`; a plain load raises AmbiguousVersionError
  listing both. A canvas's own "run all" never runs steps inside a used
  submodule (`Pipeline.run_all`, by design): runs in J2/J3 go through the
  placement's ▶.
- **Bug found:** an edit (extract) while a run saves fails the run:
  `SciDuck._begin` on a second thread logs OVERLAPPING and issues BEGIN on the
  shared connection anyway → DuckDB "cannot start a transaction within a
  transaction". The extract rolled back cleanly; the run reported an internal
  error. Fix belongs in sciduckdb (awaiting decision).

## Phase 1 notes (2026-12-08, in progress)

- **Files:** `tests/e2e/best_player_oracle.py` (pandas only; reproduces the
  walkthrough's 123/180, 57 missing, per-player misses),
  `projects/best_player/analysis.py` (`shooting_pct`, `season_average`
  accept a one-row table, a table, a Series or an array),
  `projects/best_player/season2_stats.csv` (6 players × 8 games, generated
  once from a fixed seed, committed as data).
- **J1 gestures that work headless:** wizard (placeholders + "Create
  Database"; the project folder must be named `best_player` so the package is
  `src/best_player`), "+" on Path Inputs / Functions (Python library) /
  Variables, drag from the palette, template field on the path input's panel,
  wiring by mouse down/move/up between `.react-flow__handle`s (Playwright's
  `drag_to` on a handle times out), ▶ Run on the function node.
- **Gesture rules for the helpers:** zoom out before each drop and drag nodes
  apart by their top-left corner, then fit view (a fresh canvas zooms in on
  its first node, so drops land on top of each other).
- **DB checks while the server runs go through the API** (`/api/pipeline`,
  `/api/variables/<V>/records`): DuckDB's file lock keeps a second process
  out. The direct-from-file read (`db_values`) runs after the server stops.
- **Found, GUI:** a drawn line is stored 3–5 s later (put_edge rebuilds the
  graph first); a ▶ Run in that window fails "no output line is drawn from
  it" although the line is on screen. The frontend knows the write is
  unconfirmed (`[client] … its write was still unconfirmed`). The journey
  waits for the stored line. Fix not started (frontend; another session has
  uncommitted frontend edits and the bundle is tracked).
- **Found, scidb (fixed):** a step that runs once over the whole dataset read
  "not run" in the data view and on the canvas right after it ran
  (`status._project`: `all()` over no keys). C2 depends on it.
  `scidb/tests/test_data_view_dataset_level.py`.
- **Noted:** the wizard-created project logs that its own
  `src/<pkg>/scistack_entities.py` is not on the discovery path.

## 6. Risks

- **Run time:** maybe 5–10 minutes for all journeys. If CI can't absorb that,
  the journeys get their own CI job.
- **Fragile gestures:** ctrl+click and drag-and-drop on React Flow in headless
  Chromium. If one is flaky, fix the wait (wait for the state the user would
  see), never bypass it with an API call, or the test stops covering the UI.
- **Bugs these find** (NOTE 2): logging at the source plus a targeted
  lower-level regression test; the journey isn't the only guard.
- **Not covered:** the VS Code import dialogs, MATLAB, and any gesture only
  available in the webview.
