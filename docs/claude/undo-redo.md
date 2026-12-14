# Undo / redo in the GUI

*Written 2026-10-03. Plan: `.claude/plan-undo-redo.md`. Manual checks:
`docs/gui-manual-testing-todo.md` §0zzy.*

## The one idea

Undo records **what state changed**, not **how to reverse an action**.
There is no per-feature inverse code anywhere. Every GUI mutation already
passes through one choke point, `Handler.invoke` (`scistack_gui/api/handlers.py`).
For a handler declared `undoable=True`, that call is wrapped in
`history.recording(...)`, which:

1. opens `duck.change(change_id)` around the call, so every row the call
   appends to an append-only log is stamped with the change id (since WP A10
   of `.claude/plan-duckdb-owned-state.md`, 2026-12-08; it used to photograph
   every tracked table before and after and diff them); and
2. keeps the before/after bytes of every project file the call wrote
   (each writer calls `history.note_write(path)` before writing).

The result is a **change record**. It holds no rows: it notes which logs
gained stamped rows (`ChangeRecord.tables`) and where its rows start
(`since_seq`). The logs are the record (`history.row_changes`):

- **after** of a key: its latest row stamped with the change;
- **before** of a key: its latest row before the change's first row for it
  (absent or tombstoned: the key did not exist);
- **now** of a key: its latest row.

Undo **appends** each touched key's *before* row (or a tombstone where there
was none); redo appends its *after* row. Nothing is updated or deleted (plan
D1). Those rows are stamped `undo:<id>` / `redo:<id>`, never the change's own
id, so the change's own rows stay exactly the ones it made. A rekey (old key
tombstoned, new key appended) undoes as two keys: the old one comes back, the
new one is tombstoned.

Every tracked table must be a keyed append-only log
(`test_every_tracked_table_is_a_keyed_log`). The two write-once PathInput
fact tables (`_pipeline_path_input_history`, `_pipeline_path_input_renames`)
are not undone: taking a row back would mean deleting it, and the facts are
inert after an undone edit (`history.UNTRACKED_TABLES` says why for each).

Timings (400-node canvas with 5 moves per node, an edit touching two
tables, median of 20, noisy shared machine; the `[history]` log lines carry
the breakdown: `count_ms` on record, `read` / `write` / `total` on undo):
recording 75.5 ms with the photographs, 55–90 ms from the logs; undo and redo
23 ms with the photographs, 27–45 ms from the logs. Undo is a little slower:
each restored table goes through `append_log` (a frame plus a current-row
check), and the `_canvas_change` event is an append too. Recording no longer
reads every table twice.

## Where the GUI's editable state lives

| State | Storage | Owner module | Tracked as |
|---|---|---|---|
| Manual nodes, pipelines (tabs), uses, hypotheses, hidden ports, node config, builtin fns, parameter value groups | DuckDB `_pipeline*`, `_node_config`, `_hypotheses` | `pipeline_store` | rows (`pipeline_store.UNDOABLE_TABLES`) |
| PathInput history / renames | DuckDB `_pipeline_path_input_history`, `_pipeline_path_input_renames` (write-once facts) | `pipeline_store` | **not undoable** (A10: taking a fact back would delete a row; inert after an undone edit) |
| Execution intent: wiring/edges, hides, pins, pending constants, run options, column selections, schema location, variant selection | DuckDB `_intent` | `intent_store` | rows (`intent_store.UNDOABLE_TABLES`) |
| Canvas node ↔ wiring association (allocated function node ids) | DuckDB `_node_wiring` | `node_wiring` | rows (`node_wiring.UNDOABLE_TABLES`). Runs write it too: they are not undoable, and the conflict check below protects their writes |
| Node positions, Parameter palette, notes | DuckDB `_pipeline_node_positions`, `_pipeline_palette_parameters`, `_pipeline_notes` (the `.layout.json` sidecar until 2026-10-21) | `layout` | rows (`layout.UNDOABLE_TABLES`) |
| `scistack.toml` (paths, entities file, glue dir, aliases, colours) | file | `config` | file |
| Entities file (Parameters, PathInputs) | TOML / `.py` / `.m` | `services.target_file_service` | file |
| Glue sources | files in glue dir | `services.glue_service` | file |
| New variable classes | `.py` / `.m` | `services.variable_service` | file |
| Saved plots | DuckDB `_saved_plot` | `scistackplotdb.saved` | **not undoable** (decision 2026-10-03: saving is an explicit act, like saving a file) |
| Plot Studio panel spec | React state in `PlotStudio.tsx` | the panel | local history entries (frontend only) |
| Selection, viewport, open tab, clipboard, preview mode, figure index | frontend | — | not undoable (view state, not document) |
| Data, runs, variant deletion | DuckDB data tables | scidb | **undoable only through scidb's trash** (2026-11-19, GitHub #26): a delete inside an undoable handler calls `history.note_trash(tombstone_id)`; undo calls `variant_delete.restore_deleted`, redo `delete_again`, with scidb's own preconditions checked beside the row/file ones. A run is still never undoable. See `deleting-entries-with-data.md` |

Three guard tests keep this table honest:
`test_every_gui_table_is_tracked` (any table `scistack_gui` declares
must appear in an `UNDOABLE_TABLES` list or `history.UNTRACKED_TABLES`),
`test_every_tracked_table_is_a_keyed_log` (undo reads the logs) and
`test_every_file_write_notes_history` (any function in `scistack_gui` that
writes a file must call `history.note_write`, or appear in the export
allowlist with a reason).

## Idempotency and safety

- A record is either `applied` or `undone`. Undoing an `undone` record
  returns `noop` and writes nothing. Redo works the same way.
- **The precondition comes before any write.** Every touched row and file
  must still equal the side being replaced: the after side for undo, the
  before side for redo. Rows are compared by value, so a later change that
  put the same value back does not block. If anything differs, nothing is
  written and `{status: "conflict", conflicts: [...]}` names what changed.
  The frontend drops that entry and shows the reason (decision 2026-10-03:
  no "undo anyway").
- **The same `change_id` merges.** Both recordings stamp the same id, so the
  logs already give the earliest before and the latest after. A gesture made
  of several requests (node drop = create + recentre) is one undo step, and a
  retried request is harmless. An undone change recorded again under its id
  replaces the record, which then starts at a fresh `since_seq`.
- Undoable handlers run under one process-wide `RLock`. The change id is per
  thread (`DuckConnection.change`), so a run writing `_node_wiring` on another
  thread is never stamped; the conflict check protects its writes.
- Rows are appended in one DuckDB transaction, then files are written via
  atomic replace. If a file write fails, the rows are put back (by appending
  the other side).
- Undo of a "create" tombstones the created row, or removes the created
  file. Redo brings back the identical row (same id).
- Records live in memory, at most 500, AND every non-empty one is written to
  `_canvas_change` in the .duckdb (since 2026-10-21, plan-canvas-as-document
  Q5): an audit trail of GUI edits (`history.list_changes`), never pruned, not
  itself undoable. Since WP A10 it is an append-only log keyed on
  `change_ref`: each event (created, merged, undone, redone; adoption events)
  appends a row, and the view shows each change's latest state. After a
  backend restart the first read reloads the newest 500, so the backend can
  still undo/redo a change made before the restart; the conflict check makes
  replaying an old record exactly as safe as a fresh one.

## The frontend half

- `frontend/src/history.ts` holds pure stack logic (`node --test`):
  `past`/`future`, server entries (`changeId`) and local entries
  (`before`/`after` + `apply`). Local entries merge when they share a
  merge key within 600 ms.
- `frontend/src/undo.ts` holds runtime stacks. `createUndoStack()` gives
  one per surface: the DAG page has one, and each Plot Studio instance has
  its own. `useUndoShortcuts(stack)` binds Cmd/Ctrl+Z,
  Cmd/Ctrl+Shift+Z and Ctrl+Y. Only the most recently mounted surface
  answers, so a Plot Studio modal shadows the canvas underneath it. Keys
  are ignored inside text fields, which keep native text undo.
- `callBackend(method, params, { stack, change })` attaches
  `_change: {id, label}` for methods the backend lists as undoable
  (`history_status`), and pushes the entry when the call succeeds. Over
  HTTP the same object travels in the `X-SciStack-Change` header.
- **Grouping.** Every undoable request started in the same event-loop
  task shares one change id (`taskChange`), so a gesture that sends
  several requests at once is one step. Deleting a node with its edges is
  an example. A gesture that spans tasks passes
  `{ change: newChange(label) }` to each call: the canvas drop does this
  for the create and the re-centre sent once the node has been measured.
  A request that should not be a step at all (a view preference stored as
  a note) passes `{ stack: null }`.
- An undo or redo of a server entry calls `history_undo` /
  `history_redo`. The backend re-broadcasts `dag_updated` (and
  `history_applied`), so every view refetches exactly as it does after the
  original edit. If files changed, the registries are reloaded from disk
  first.

- **The result can show before the step exists.** A handler that notifies
  `dag_updated` does so before its HTTP response, and the step is pushed only
  when that response arrives. So the screen can show the edit (a refetch
  removed the row) while the stack is still empty, and an Undo in that gap
  does nothing (logged since 2026-12-14 as `[undo:page] undo: nothing to
  undo`). A browser test must wait for the ↶ button's title to name the
  step (`Undo: <label>`) before pressing Ctrl+Z, not for the result on
  screen. `test_gui_backlog.py::test_palette_delete_then_undo_restores_the_file`
  holds the response back so it always takes that order (CI flake, 2026-12-14).

## Adding undo to a new feature

1. Declare the handler `undoable=True` (optionally with `undo_label="…"`).
2. If it writes a new GUI table, declare it as an append-only log
   (`TableDecl.log_table`), write it only through `append_log.append` /
   `remove` (they stamp the change id), and add it to its module's
   `UNDOABLE_TABLES`. If it writes a project file, call
   `history.note_write(path)` before writing.
3. On the frontend, call it through `callBackend` with no extra
   arguments: it already lands on the page's stack. Inside Plot Studio,
   pass `{ stack }`.

Nothing else is needed. A local-only edit (React state) uses
`useHistoryState(stack, initial, label)` instead of `useState`.

## Undo survives a restart (2026-10-22)

Every change now records its SURFACE (the client stack's name, `page` or
`plot`, sent in `_change.surface`; `ChangeRecord.surface`, kept in
`record_json`). On mount the canvas calls `seedUndo(pageUndo)` (api.ts), which
asks `history_recent` (`history.recent_changes`) for the page's persisted
steps and seeds the empty stack: applied records become the undo side in the
order they were made; undone records become the redo side only if they were
undone after the newest applied record was made (a later edit had already
dropped them from the redo side). Records from before surfaces were recorded,
and Plot Studio's, are left out. Replaying a seeded step is as safe as a live
one: `undo` refuses on conflict. Audit-only rows (adoption events) are never
seeded. Tests: `tests/test_history.py::TestRecentChanges`,
`frontend/src/history.test.ts` (`seededStack`).

## Extract to submodule (2026-11-03)

`extract_to_submodule` moves rows across pipeline, position and edge tables, and
a selection may hold already-run nodes or other submodules. Three things make it
undo as one step, covered by `TestExtractUndo` in `tests/test_history.py`:

- **One transaction.** `recording()` stores nothing for a call that raises, so
  writes made before the failure could never be undone. The transaction is what
  puts them back. A failure logs `extract_to_submodule: rolled back`. Other
  multi-write handlers can have the same gap: an undoable handler is only as
  all-or-nothing as its own writes.
- **Leaving a removed pipeline.** Undo can remove the pipeline on screen.
  `ScopeProvider` re-checks after every page undo or redo and cuts the breadcrumb
  at the first pipeline that is gone (`context/survivingBreadcrumb.ts`).
- **What stays.** Data from running the submodule stays after undo, and the nodes
  come back unselected. A later write to a row extract touched, from outside the
  undo stack, makes undo refuse with a conflict.

**Known refusal.** The canvas refresh folds a hand-placed variable into its
canonical node once that variable has data (`graduate_manual_node`), and the fold
rewrites every edge naming the old id. If that happens after an extract, the
boundary edge extract added has changed, so undo refuses. This needs the variable
to get its first data between the extract and the undo, since a variable that
already has data folds on the refresh after it is placed. Refusing is deliberate:
restoring the edge's old endpoint would point it at a node the fold removed.
