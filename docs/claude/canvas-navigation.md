# Moving between canvases: Back, Forward and Show origin

*Written 2026-12-31. Tests: `frontend/src/context/navHistory.test.ts`,
`scistack-gui/tests/test_variable_origins.py`,
`scistack-gui/tests/e2e/test_show_origin_journey.py`.*

| Question | Owner |
|---|---|
| Which canvas shows (the breadcrumb) | `ScopeContext` (`pathRef`, `go`) |
| What Back and Forward hold, and which places are still there | `context/navHistory.ts` (pure) |
| Where the view ends up after a move | `arrival` in `ScopeContext`, applied by `PipelineDAG` once the canvas is drawn |
| Selecting a node without a click | `components/DAG/useSelectOnCanvas.ts` |
| Which step makes a variable, and the path to it | `services/origin_service.py` (`variable_origins`) |

## Two ways to change the path

- **`visit`**: the user moved (a tab, a crumb, a submodule, a link, Show origin).
  The place left goes on the Back list: its path, view and selected node.
- **`go`**: the path changed under the user (their tab was closed, a rename, an
  undo). Not remembered. A new way to move must use `visit`, or Back skips it.

Back and Forward change nothing in the project and are not undo steps. They last
as long as the page. Before moving, the open tabs and placements are read again: a
closed tab or a removed submodule is skipped, never reopened. The start screen is
never a place to go back to. Alt+Left and Alt+Right do the same, except in a text box.

## Show origin

Read from what the canvases connect now (`EdgeView.wiring_list`), not from run
history, so a removed step is never offered. On a real project with 10 canvases the
stored edges named the same 27 steps as the drawn canvases, in 0.1 s instead of 39 s.

- A step in a submodule is one answer per tab holding it, unless the asking tab is
  one of them: then only that one.
- One answer: go there and select the step. Several: the menu lists them. None: a
  sentence says it was saved by hand, or made in a submodule placed nowhere.
- A closed pipeline is searched too, and its tab opens.

## Lines to grep

`[origin] <variable> asked from tab ...` (scistack-debug.log); `[scope] show origin: to ...`,
`[scope] back: ... (N no longer there)`, `[canvas] arrived, but ... is not on ...` (browser console).
