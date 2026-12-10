# Debugging a run from the GUI

Added 2026-11-04. A prototype: `.claude/plan-distribute-replaces-combine.md` Stage 8.
Check it by hand (`docs/gui-manual-testing-todo.md`), since nothing here can run outside VS Code.

## Why a raised error did not stop VS Code

scifor catches the exception so one failing combination does not end the run. VS Code therefore
treats it as handled. "Raised Exceptions" stops, but also inside every library. The session
attached with `justMyCode: false`.

## What happens now

| Piece | Where | What it does |
|---|---|---|
| Library code | `debuggerStatus.attachConfiguration` | `justMyCode: true`, plus `rules` marking SciStack's packages as library, including on an editable install |
| The stop | `dagPanel.applyStopOnError` | Sends `setExceptionBreakpoints` with `userUnhandled`: stop when an error leaves user code into library code, which is where scifor catches it |
| Schema key in the Call Stack | `scifor.foreach._combo_named_thread` | Names the thread after the combination, only while `debugpy` is loaded |
| Schema key in a notification | `dagPanel.watchForStops`, `noteRunProgress` | Reads `stopped` events; the combination comes from `run_progress` `combo_start` |

Turn the stop off with `scistack.debugStopOnError`. Continue moves on to the next combination, so
a run with many failures stops at each one. `on_error` is unaffected.

## Open questions for the manual check

- **VS Code re-sending its checkboxes.** It sends its own `setExceptionBreakpoints` at session start
  and when breakpoints change. We re-send after both and before each Run. A change in the Breakpoints
  panel's checkboxes could still override it until the next Run.
- **Library functions.** `pandas.read_csv` wired directly has no user frame, so `userUnhandled` has
  nothing to fire on. The failure reports as usual.
- **justMyCode.** Breakpoints set inside library code no longer stop, by design of `justMyCode`.

## Diagnostics

The SciStack output channel logs `[debugger] stop on error: ...` or `could not set stop on error`.
If nothing stops, check that line first, then VS Code's Breakpoints panel.

## Breakpoints in glue that feeds a MATLAB function

A MATLAB run applies Python glue inside MATLAB's embedded Python, where no
Python debugger is attached, so those breakpoints never stop. Use the glue
node's right-click *Test glue* instead: it runs the glue in the GUI server with
the consumer replaced, so the usual attach applies. See
`free-code-glue-nodes.md` §5a.

## A node stays red after a successful run (stale shared read, 2026-12-08)

**Symptom:** a step runs fine (the run report says so), but its node stays
red until something else rebuilds the canvas, for example opening main or the
Data view. Found by `tests/e2e/test_xsens_submodule_journey.py` (X1).

**Cause:** `api.ts` lets concurrent identical reads share one request
(`COALESCABLE_METHODS`, including `get_pipeline`). A canvas refresh sent while
the step was still running was in flight when the run's `dag_updated` arrived.
The refresh that `dag_updated` started joined it and got the graph from
*before* the run saved.

**Rule now:** a change notice (`dag_updated`, `run_done`) ends sharing.
`requestCoalescer.ts` owns it, and `api.noteServerMessage` is called for every
server push, from both `useWebSocket` (browser) and the VS Code `message`
listener. Reads sent before the notice finish for their own callers. Every later
caller sends a fresh request. Browser console line:
`[api] dag_updated: N in-flight read(s) sent before it are no longer shared`.
Unit test: `frontend/src/requestCoalescer.test.ts`.

**How it showed in scistack.log:** two `canvas refresh #N` reports for one
`dag_updated`, the newer one fast (178 ms) with no
`Starting graph build orchestration` line of its own, because it never reached
the server.
