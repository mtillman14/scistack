# Left panel: Pipelines / Runs / Data / Steps (both GUIs)

*Written 2026-11-30 with `.claude/plan-left-panel-tabs.md`. Tests:
`scidb/tests/test_run_summary_non_default.py`,
`scistack-gui/tests/test_side_panel_service.py`,
`frontend/src/sidePanel/sidePanelCore.test.ts`,
`frontend/src/sidePanel/pipelineTreeCore.test.ts`,
`frontend/src/components/runsDockCore.test.ts`,
`frontend/src/sidePanel/rootGraphStore.test.ts`,
`scistack-gui/tests/e2e/test_gui_smoke.py::test_left_panel_lists_runs_and_data`.
Browser GUI added 2026-12-02 with `.claude/plan-left-panel-browser.md`; Pipelines tab
2026-12-31 with `.claude/plan-pipelines-list.md`.*

One React component, `frontend/src/sidePanel/SidePanel.tsx`, shown in both GUIs:

- **VS Code**: the "SciStack" icon in the Activity Bar opens it as a webview
  over the **active session** (the database whose canvas was focused last),
  named in its header. With no session open it shows "No pipeline open" and
  an Open Pipeline button.
- **Browser**: a left column beside the canvas (App.tsx), over the page's one
  database. « hides it to a thin » strip; its right edge drags to resize, and
  well past the minimum hides it. Open/closed (`scistack.panelOpen.leftPanel`) and width
  (`scistack.panelWidth.leftPanel`) are remembered per browser.

Only the host differs (`sidePanel/sideHost.ts`):

| Host job | VS Code (`extension/src/sidePanel.ts`) | Browser |
|---|---|---|
| session + root graph | `side_get_state` / `side_state`, graph relayed by dagPanel.ts | the page's db name; graph from `rootGraphStore.ts`, published by PipelineDAG on every `whole_pipeline` `get_pipeline` reply |
| show a step (Step view) | `side_show_step` → canvas `show_step` | `showStep()` directly |
| open the data view (a variable) | `side_open_data` → canvas `open_data_view` | `openDataView()` directly |
| show a pipeline on the canvas | `side_show_pipeline` → `show_pipeline` message to the canvas | `showPipeline()` event |
| Open Pipeline | `side_open_pipeline` | none (the page is the pipeline) |
| `list_runs`, `list_data_tables` | forwarded to the active session's server | HTTP, `/api/runs`, `/api/data-tables` |

In the browser the panel's `--vscode-*` colours come from `BROWSER_THEME`
in `panelTheme.ts` (the canvas's dark palette), the one place they are set. The
start screen uses it in both GUIs.

| Tab | Shows | Source (the one owner) |
|---|---|---|
| Pipelines | every top-level pipeline: + New, Import, search, open ones, then Closed (N) | `list_hypotheses` (`components/Pipelines/`) |
| Runs (default) | one card per stored run, newest first: function name, time, status line, non-default settings as chips. Green = `ok`, red = `failed`/`partial`, neutral = cancelled / stopped / nothing ran | `list_runs` → `scidb.provenance.run_summary.run_summaries` (`_run_summary`) |
| Data | one card per Variable: name, last save, current record count (what a `latest` load returns, `provenance.query.current_record_counts`; the total follows as "(88 in all)" only when re-runs left superseded records) and variant count. Green = up to date, red = some variant outdated, neutral = not in this pipeline or any submodule in it ("not in pipeline"). Sort: A–Z (default), Z–A, modified newest first, modified oldest first. Click → data view filtered to it | `list_data_tables` → `Inspector.variables()` (counts, `last_saved_by_variable`); colour from the graph's `pipeline_members.variables` |
| Steps | the former native tree (GitHub #28): steps in pipeline order with verdict, reasons, outputs, Exclusions (N). A step or reason → its Step view, only the rows it is about; an output variable → data view | the canvas graph (`pipelineTreeCore.ts`) |

The "Clean Up Outdated Variants…" command, formerly a right-click on the
tree's session row, is in the VS Code panel's "⋯" title menu. Both GUIs
also have "Clean up outdated…" in the data view.

## Pipelines, tabs and the start screen (2026-12-31)

`PipelinesList.tsx` is shown twice: in this panel and on the start screen, which
takes the canvas's place when nothing is open or the project is brand new.

| Question | Owner |
|---|---|
| Is it open? | `pipeline_store.set_open` / `list_hypotheses` (`open`), saved in the database |
| Is the project brand new? | `scope_service.is_new_project` (only `main`, no step placed, no run or data) |
| Which tab is on screen when the list changes? | `pipelinesCore.ts` `tabAfter`, applied by `ScopeContext`; an empty breadcrumb is the start screen |
| New, copy, rename, export, import, open, close | `pipelineActions.ts` |
| When to read the list again | `pipelines_changed` (`Handler.notify_pipelines_changed`), or `dag_updated`; no canvas is rebuilt for the former |

No list is edited in place: an action asks the server, and every list and the
tab strip read again. In VS Code `session.route` passes the two notices to this
panel (`relayNotice`), and the canvas sends `forget_canvas_graph` when nothing
is open, so Runs and Data show every pipeline's. An action taken in VS Code's
left panel is on that panel's own undo stack, so the canvas's Ctrl+Z does not
undo it.

## "This pipeline only" and submodules (2026-12-08)

The root graph carries `pipeline_members`: `{"variables": {name: outdated
variants}, "functions": [names]}` for the root canvas **and every submodule
placed in it, at any depth**. Before this, the Data tab joined against the
root canvas's variable nodes only, so a variable drawn inside a submodule
showed "not in pipeline".

| Piece | Owner |
|---|---|
| Which pipelines a pipeline contains | `pipeline_store.pipelines_inside` (also the placement cycle check) |
| Which nodes each of those canvases shows | `scope_service.pipeline_members`: `resolve_scope_view` per canvas less nodes hidden there, on the build's full graph before it narrows |
| Outdated count | `step_status_service.outdated_counts` (scidb `variant_outdated`), used by the canvas nodes and by `members_wire` for variables inside submodules |
| Filter and colour rules | `sidePanelCore.ts`: `dataCards`, `pipelineCards`, `pipelineRuns` |

Runs and Data each have a **This pipeline only** checkbox (on by default,
remembered per tab: `scistack.sidePanel.runs.thisPipelineOnly`,
`scistack.sidePanel.data.thisPipelineOnly`). Off lists every variable /
run in the database; variables outside the pipeline stay neutral. A run
belongs to the pipeline when its `function_name` is the label of a
function or glue node in it. With no graph yet (canvas not open) the box
cannot filter: everything shows, with a note saying so.

Only computed when the build has run states (the canvas's normal build).
A nested scope's graph carries its own members (that scope plus what is
inside it); the panel only reads the open tab's.

## Which graph the panel shows (2026-12-15)

The graph reply says so itself: `whole_pipeline` is true for a tab's canvas
built with run states. Every tab is top-level, `main` is only the
default one, so switching tabs switches the panel. A submodule's graph and
Plot Studio's stateless picker build are false and never replace it.

| Piece | Owner |
|---|---|
| Top-level canvas or submodule | `scope_service.is_hypothesis` |
| The flag on the reply | `graph_service.build_graph` (`whole_pipeline`; logged as `[pipeline] scope=… hypothesis=… accepts_ports=… whole_pipeline=…`) |
| Readers | `dagPanel.ts` before `relayGraph`, `rootGraphStore.publishRootGraph` |

Before this, both readers compared the scope id with `'main'`, so a second
tab left the panel on `main`'s graph. No reader compares a scope
id with `'main'` now.

## Non-default settings (scidb owns the rule)

`run_summary.non_default_settings` decides what a run card lists. `RunRecorder`
works it out **when the run starts** and stores it as
`_run_summary.settings["non_default"]`. Rows written before 2026-11-30 have no
such key and show no chips. There is no migration.

- **for_each options**: only `SHOWN_OPTIONS` (`distribute`, `as_table`,
  `where`, `locations`, `on_error`, `skip_computed`, `save`, `share_limits`),
  each compared against its default in `scifor.FOR_EACH_OPTIONS`. Plumbing
  options (`db`, `hooks`, `step`, `glue`, ...) never show.
- **Iteration**: `level=a/b` when the iterated keys are not the whole dataset
  schema (order ignored); `level=(one call)` when nothing is iterated;
  `key=[...]` for a key restricted to explicit values. The GUI passes
  `schema_keys=`, which expands to `{key: []}`, so GUI runs show only `level=`.
- **Function kwargs** (constant inputs): shown when they differ from the
  function's signature default, or when there is no default to compare with.
  MATLAB functions have no Python signature, so every constant shows.
- The MATLAB bridge's recorder knows only `locations`, `where`,
  `skip_computed` and `save`. It applies the same rule to those four.
- A pipeline run passes `skip_computed=True`, so its cards show
  `skip_computed=true`. That is accurate: it differs from `for_each`'s default.

## RunsDock vs the Runs tab

The canvas's RunsDock (bottom-left, in-memory `RunLogContext`) is for runs
**in flight**: progress, current combination, cancel. In both GUIs it lists
only those, plus the ONE run that finished last, because that run's error
text and raw log exist only in memory. Older runs live in the Runs tab, and
the dock says so in a hint line. The rule is `dockRuns()` in
`frontend/src/components/runsDockCore.ts` (tests: `runsDockCore.test.ts`).
The console logs `[runsDock] showing N of M runs` when it hides any.

## Data flow

```
canvas webview ──get_pipeline──▶ dagPanel.ts ──▶ Python
                                    │ (whole_pipeline only)
                                    ▼
                              relayGraph(sessionId, graph)   sidePanel.ts (module map)
                                    │ active session?
                                    ▼
side webview ◀── side_state {session, graph} ── SidePanelProvider
side webview ── list_runs / list_data_tables ──▶ SidePanelProvider ──▶ active session's Python
side webview ── side_show_step ──▶ sidePanel.ts CANVAS_JOBS ──▶ canvas StepPanel
```

Host-only methods: `side_get_state`, `side_show_step`, `side_open_data`, `side_show_pipeline`,
`side_open_run_report`, `side_open_pipeline`.
Every other method is forwarded to the active session's server.

**Refresh rule**: Runs and Data refetch whenever a new graph arrives or the
active session changes. The canvas refetches its graph after every run and
every database change, so the panel needs no notification of its own. The ⟳
button refetches by hand. A pipeline with no canvas open has no graph, so its
Data cards stay neutral and the Steps tab says to open the canvas.

## Diagnostics

| Where | Line |
|---|---|
| SciStack output channel | `[side] state → <label> (<why>; graph yes/no)`, `[side] list_runs → <label> in N ms`, `[side] <method> failed …`, `[side] side_show_step <function> → canvas` (also for `side_open_data`, `side_show_pipeline`, `side_open_run_report`) |
| scistack.log (Python) | `[pipelines] 'ROM' (pipe_…) closed (source=strip); 3 open, 6 closed`, `[side_panel] list_runs n=… in … ms`, `[side_panel] list_data_tables n=… in … ms`, `[scope_service] pipeline_members <id>: N canvas(es) […], N variable(s), N function(s)`, `[step_status] pipeline_members: N variable(s) (N inside submodules, N outdated)` |
| scidb debug log | `[run_summary] non_default fn=… -> [...]` (and `… not computed: <err>` if it raised; the run still goes on) |
| webview / browser console | `[scope] first canvas: <name> (N open)`, `[scope] nothing open: start screen`, `[side] host=vscode|browser`, `[side] graph published (N nodes, …)` (browser), `[side] list_runs in N ms`, `[side] runs|data: showing N of M (this pipeline only|all pipelines)`, `[side] scistack.sidePanel.*.thisPipelineOnly = …`, `[side] getState failed …`, `[side] left panel opened|collapsed` (browser), `[runsDock] showing N of M runs` |

## Not done (deliberately)

- **Versions / pinning** ("pinned v3 / v5"): deferred. There is no
  table-level version number. Versioning is per (variable, location,
  variant), newest wins (`database-model.md` §5).
