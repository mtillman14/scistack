# Left panel: Runs / Data / Steps (VS Code Activity Bar)

*Written 2026-11-30 with `.claude/plan-left-panel-tabs.md`. Tests:
`scidb/tests/test_run_summary_non_default.py`,
`scistack-gui/tests/test_side_panel_service.py`,
`frontend/src/sidePanel/sidePanelCore.test.ts`,
`frontend/src/sidePanel/pipelineTreeCore.test.ts`.*

The "SciStack" icon in VS Code's Activity Bar opens a webview with three
tabs over the **active session**: the database whose canvas was focused last.
The panel header shows that session's name. With no session open, the panel
shows "No pipeline open" and an Open Pipeline button.

| Tab | Shows | Source (the one owner) |
|---|---|---|
| Runs (default) | one card per stored run, newest first: function name, time, status line, non-default settings as chips. Green = `ok`, red = `failed`/`partial`, neutral = cancelled / stopped / nothing ran | `list_runs` → `scidb.provenance.run_summary.run_summaries` (`_run_summary`) |
| Data | one card per Variable: name, last save, record and variant counts. Green = up to date, red = some variant outdated, neutral = not on the canvas ("not in pipeline"). Sort: A–Z (default), Z–A, modified newest first, modified oldest first. Click → data view filtered to it | `list_data_tables` → `Inspector.variables()` (counts, `last_saved_by_variable`); colour from the canvas graph's `variableNode.data.outdated_variants` |
| Steps | the former native tree (GitHub #28): steps in pipeline order with verdict, reasons, outputs, Exclusions (N). Click → data view | the canvas graph (`pipelineTreeCore.ts`) |

The "Clean Up Outdated Variants…" command, formerly a right-click on the
tree's session row, is in the panel's "⋯" title menu.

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

## Data flow

```
canvas webview ──get_pipeline──▶ dagPanel.ts ──▶ Python
                                    │ (root scope only)
                                    ▼
                              relayGraph(sessionId, graph)   sidePanel.ts (module map)
                                    │ active session?
                                    ▼
side webview ◀── side_state {session, graph} ── SidePanelProvider
side webview ── list_runs / list_data_tables ──▶ SidePanelProvider ──▶ active session's Python
side webview ── side_reveal_step ──▶ scistack.revealStep ──▶ canvas data view
```

Host-only methods: `side_get_state`, `side_reveal_step`, `side_open_pipeline`.
Every other method is forwarded to the active session's server.

**Refresh rule**: Runs and Data refetch whenever a new graph arrives or the
active session changes. The canvas refetches its graph after every run and
every database change, so the panel needs no notification of its own. The ⟳
button refetches by hand. A pipeline with no canvas open has no graph, so its
Data cards stay neutral and the Steps tab says to open the canvas.

## Diagnostics

| Where | Line |
|---|---|
| SciStack output channel | `[side] state → <label> (<why>; graph yes/no)`, `[side] list_runs → <label> in N ms`, `[side] <method> failed …`, `[side] revealStep …` |
| scistack.log (Python) | `[side_panel] list_runs n=… in … ms`, `[side_panel] list_data_tables n=… in … ms` |
| scidb debug log | `[run_summary] non_default fn=… -> [...]` (and `… not computed: <err>` if it raised; the run still goes on) |
| webview console | `[side] list_runs in N ms`, `[side] side_get_state failed …` |

## Not done (deliberately)

- **Versions / pinning** ("pinned v3 / v5"): deferred. There is no
  table-level version number. Versioning is per (variable, location,
  variant), newest wins (`database-model.md` §5).
- **RunsDock overlap**: RunsDock (in-memory `RunLogContext`, bottom-left of the
  canvas) still lists finished runs too. Agreed follow-up: limit it to runs in
  flight and leave history to the Runs tab.
- The browser-only GUI has no left panel.
