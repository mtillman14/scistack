# Plan: the same left panel in the browser-only GUI

*Drafted 2026-12-02. Goal from the user: as much parity as possible between
the browser GUI and the VS Code extension.*

## Why it is VS Code-only today

A scoping choice in `.claude/plan-left-panel-tabs.md`, not a constraint. The
React panel (`frontend/src/sidePanel/SidePanel.tsx`) is already in the shared
bundle, and `list_runs` / `list_data_tables` already have HTTP routes. What is
VS Code-only is its **host**, `extension/src/sidePanel.ts`, which answers three
methods and supplies the graph:

| Host job | VS Code | Browser equivalent |
|---|---|---|
| `side_get_state` / `side_state` (session + graph) | relayed from dagPanel.ts | one page = one server = one session; graph published by the canvas in the same page |
| `side_reveal_step` | `scistack.revealStep` → `reveal_step` message → App calls `openDataView` | call `openDataView` directly |
| `side_open_pipeline` | `scistack.openPipeline` | not needed (the page is the pipeline) |
| everything else | forwarded to Python | `callBackend` over HTTP (already works) |

## Steps

1. **One source for the panel's state (frontend).** `SidePanel` takes its
   host as a small interface: `{ state, subscribe, reveal, openPipeline? }`.
   - VS Code host: today's `side_*` RPCs, unchanged.
   - Browser host: a module-level `latestRootGraph` store that PipelineDAG
     publishes to on every root `get_pipeline` reply (the browser twin of
     `relayGraph`), session = the server's db name, `reveal` = `openDataView`.
2. **Mount it in App.tsx** (browser only) as a left column beside the canvas:
   collapsible (« / »), resizable with the existing `ResizeHandle`, open by
   default, width and open state remembered in try/catch localStorage. The
   tab and sort memory already work the same way.
3. **Theme.** The panel styles with `--vscode-*` CSS vars. Give the browser
   page fallbacks for the handful it uses (sideBar background, foreground,
   testing pass/fail colours), in one place, so both look alike.
4. **RunsDock.** With a Runs tab in both GUIs, drop `hasHistoryPanel`:
   `dockRuns(runs)` always shows in-flight runs plus the last finished one.
5. **Tests + logging.** Unit test the browser host's graph store (publish →
   subscriber gets it; non-root scopes ignored). An e2e check in
   `scistack-gui/tests/e2e` that the left panel renders Runs cards after a run
   (runs in CI's gui-e2e job; Playwright is not installed locally).
   Console: `[side] host=browser|vscode`, `[side] graph published (n nodes)`.
6. **Docs.** `docs/claude/left-panel.md`: both hosts, the table above;
   App.tsx layout comment.

## Not in scope
- "Clean Up Outdated Variants…" already exists in the browser's data view, so
  the panel's ⋯ menu entry stays VS Code-only (it is a VS Code title menu).

## As built (2026-12-02)

- Steps 1–6 as planned. Host interface: `sidePanel/sideHost.ts`
  (`vscodeSideHost`, `browserSideHost(label)`); graph store:
  `sidePanel/rootGraphStore.ts`, published from PipelineDAG's root fetch.
- Browser left column: 260 px default, « collapses to an 18 px » strip.
- `dockRuns(runs)` lost its `hasHistoryPanel` parameter.
- e2e: `test_gui_smoke.py::test_left_panel_lists_runs_and_data` (CI gui-e2e).
