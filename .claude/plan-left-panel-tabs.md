# Plan: SciStack left panel with three tabs (Steps · Runs · Data)

*Drafted 2026-11-30. Decisions from the user: the existing step tree becomes a
third tab; table versions and pinning are deferred.*

## Goal

When a pipeline is open, the VS Code activity-bar "SciStack" panel shows three tabs:

1. **Steps**: today's step tree (GitHub #28), unchanged in behaviour.
2. **Runs**: one card per stored run, newest first. Each card shows the function
   name, a green background (ok) or red background (failed/partial), and only the
   settings that differ from the defaults.
3. **Data**: one card per Variable type in the database. Each card shows the name,
   green if up to date or red if out of date (grey if the variable is not on the
   canvas), the record count and the last-modified time. Sort options:
   Alphabetical A–Z (default), Z–A, Recently modified (newest first), and
   Recently modified (oldest first).

Not in scope: version numbers and pinning (deferred, because no table-level
version concept exists yet; see docs/claude/database-model.md §5). The browser-only
GUI also gets no left panel, since this panel exists only in VS Code.

## Owners (NOTE 4)

| Concept | One owner | Consumers |
|---|---|---|
| Stored run history | `scidb.provenance.run_summary` (`_run_summary`, `run_summaries`) | Runs tab, run report |
| "Which settings were not default" | NEW `run_summary.non_default_settings(...)`, computed by `RunRecorder` at run time and stored in `settings["non_default"]` | Runs tab |
| for_each option defaults | `inspect.signature(for_each)`, never copied literals | `non_default_settings` |
| Function kwarg defaults | the function's own signature (Python). MATLAB has no signature defaults, so every bound constant is shown | `non_default_settings` |
| Per-variable record count + last save | NEW `scidb` reader `variable_summaries(duck)` (`_record` ⋈ `_record_save`, max timestamp, excluding `__constant__` / `__pathinput__`) | Data tab |
| Per-variable out-of-date | the canvas graph's `variableNode.data.outdated_variants` (already relayed to the extension) | Data tab |
| Step rows | `pipelineTreeCore.ts` (moved into the frontend, so the extension no longer renders it) | Steps tab |

## Steps

### 1. scidb: record non-default settings (scidb layer, NOTE 3)
- `RunRecorder.__init__` gains `distribute`, `as_table`, `level` (the explicit
  `schema_keys=` the caller passed, or None), and `constants` (the bound
  kwargs plus the function object, used for its signature defaults).
- New `non_default_settings(fn, *, distribute, as_table, level, constants,
  on_error, skip_computed, save, locations, where) -> list[str]` returns strings
  like `distribute=true`, `level=subject`, `threshold=0.5`, `on_error=raise`.
  A for_each option appears when it differs from `for_each`'s signature default.
  A function kwarg appears when it differs from its default or has no default.
- Stored as `settings["non_default"]`. Old rows don't have it, so their card
  shows nothing (beta, no migration).
- `_run_concrete` (scidb/run/foreach.py:742) passes the new fields. That is the
  only change in this hot spot. The MATLAB bridge recorder passes what it knows.
- **Logging:** a DEBUG line `run_summary non_default fn=… -> [...]`.
- **Tests:** `scidb/tests/test_run_summary_non_default.py` covers:
  default run → `[]`; `distribute=True` → `["distribute=true"]`; a kwarg equal to its
  default is omitted; a differing kwarg is shown; an explicit `schema_keys`
  appears as `level=…`.

### 2. scidb: `variable_summaries(duck)`
- Returns `[{name, records, last_saved}]` in one SQL query.
- **Tests:** two variable types saved at different times → correct counts and
  ordering of `last_saved`; constants and path inputs are excluded.

### 3. GUI server: two read-only RPCs (thin, no logic)
- `list_runs(limit=100)` → `run_summaries(...)` mapped to `{run_id, function_name,
  started_at, verdict, status_line, non_default}`.
- `list_variables()` → `variable_summaries(...)`.
- **Logging:** `[sidebar] list_runs n=… ms=…`, `[sidebar] list_variables n=… ms=…`.
- **Tests:** API tests in scistack-gui/tests against a small database.

### 4. Extension: turn the tree view into a webview view
- `package.json`: `scistackPipeline` gets `"type": "webview"`. The view's
  `viewsWelcome` no longer applies to webview views, so the "No pipeline open /
  Open Pipeline" state is rendered by the React view instead.
- New `extension/src/sidePanel.ts`: a `WebviewViewProvider` that loads the SAME
  bundle with `window.__SCISTACK_VIEW__ = {view: 'side'}` (the PlotPanel pattern,
  no second vite target). It forwards webview RPCs to the chosen session's
  `python.request`, relays every `get_pipeline` payload (replacing
  `pipelineTree.update`), and runs `scistack.revealStep` when the webview asks.
- With more than one session open, a session dropdown appears at the top of the
  panel. With one session, there is no dropdown.
- Delete `pipelineTree.ts` and move `pipelineTreeCore.ts` and its test into
  `frontend/src/sidePanel/`.
- **Logging:** the output channel keeps the existing `[tree] …` line, renamed
  `[side] …`, plus one line per forwarded RPC.

### 5. Frontend: `SidePanel` (new `frontend/src/sidePanel/`)
- `SidePanel.tsx`: a tab strip (Steps | Runs | Data). The chosen tab is
  remembered in webview state.
- `StepsTab.tsx`: renders `stepRows`/`exclusionRows` as an expandable list with
  the same click → reveal behaviour as today.
- `RunsTab` cards: function name, time, `status_line`, and `non_default` chips.
  Green background for `ok`, red for `failed`/`partial`, neutral for
  cancelled/stopped/nothing_ran.
- `DataTab` cards plus a sort dropdown. Sorting is a pure `sortVariables(rows, mode)`
  function with a unit test.
- Refresh: re-fetch runs and data whenever a new graph payload arrives (the
  canvas already re-fetches the graph after every run), so no new notification
  path is needed.

### 6. Docs
- Update the `pipelineTree` docblock (moved) and the App.tsx layout comment.
- Add `docs/claude/left-panel.md`: owners table, data flow, refresh rule.

## Open question (not blocking)
- **RunsDock** (bottom-left of the canvas, in-memory `RunLogContext`) overlaps
  with the Runs tab for finished runs. Proposal: in a follow-up, limit RunsDock
  to in-flight runs (progress and cancel) and leave history to the Runs tab.

## Test commands (targeted)
- `pytest scidb/tests/test_run_summary_non_default.py scidb/tests/test_variable_summaries.py`
- `pytest scistack-gui/tests -k "list_runs or list_variables"`
- `cd scistack-gui/extension && npm test` and the frontend node tests for
  `sortVariables` and the moved `stepRows`.

## As built (2026-11-30)

- Step 2 needed no new scidb code: `Inspector.variables()` already owns record
  count, variant count and `last_saved`. `list_data_tables` reads it.
- No session dropdown: the panel follows the ACTIVE session (the canvas focused
  last), whose name is shown in its header.
- Tab order: Runs (default), Data, Steps.
- RPCs: `list_runs` (GET /api/runs) in api/run.py and `list_data_tables` (GET
  /api/data-tables) in api/variables.py, both via services/side_panel_service.py.
- "Clean Up Outdated Variants…" moved from the tree row's right-click to the
  view's "⋯" title menu.
- Doc: docs/claude/left-panel.md.

## Follow-up: RunsDock limited to runs in flight (2026-12-02)

- In VS Code the dock lists in-flight runs plus the newest finished run (its
  error and raw log exist only in memory). A hint points to the Runs tab.
- The browser-only GUI keeps the full history in the dock (no left panel).
- Rule: `dockRuns()` in frontend/src/components/runsDockCore.ts, tested.
