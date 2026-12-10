# Plan: breakpoints in Python glue that feeds a MATLAB node

Date: 2026-12-10. **Status: IMPLEMENTED 2026-12-10** (see docs/claude/free-code-glue-nodes.md §5a).
Revised the same day: test the glue on its own, in the GUI
server, instead of debugging it inside MATLAB.

## Problem

In a MATLAB run, Python glue runs in **MATLAB's embedded Python**:
- `for_each_prepare` for a variable or a constant;
- `scimatlab.bridge.apply_path_glue` for a PathInput.

The GUI's debugpy session attaches only to the GUI server process, and it is
skipped for MATLAB runs (`dagPanel.ts`: `if (language !== 'matlab')`). So
breakpoints in the glue never stop.

## Decision: "Test glue" runs the glue in the GUI server

The GUI server already has debugpy attached for Python runs. Running the glue
there, on the same input the MATLAB run would give it, makes breakpoints work
with no MATLAB, no second debug session and no ports.

Most of the backend exists already:
- `build_run_inputs` loads the consuming node's inputs;
- `build_run_glue` builds the glue chain;
- `scidb.for_each` applies the glue exactly as a real run does.

### Two traps (each gets a test)

1. **Same shape as the MATLAB run.** A MATLAB run forces Python glue to
   `whole_table=True` (`+scidb/for_each.m:build_glue_chains`). A Python run's
   default is per iteration (`GlueSpec.whole_table=False`, since 2026-12-10).

   A test that copies a Python run would hand the glue one combination's slice
   while MATLAB hands it the whole table, and then the test would test the wrong
   thing. So the test takes the consumer's language. For a MATLAB consumer, every
   Python GlueSpec gets `whole_table=True`.

   NOTE 4: whether glue feeding a MATLAB run is applied to the whole table should
   have one owner in scidb. MATLAB and the test both read it there; nothing is
   hard-coded twice.
2. **skip_computed.** If the consumer's outputs are all computed, `skip_computed`
   removes every combination, and the glue may never run. The test sets
   `skip_computed=False` and `save=False`.

## Stage 1: backend (scistack-gui service plus a scidb helper)

`test_glue(node_id)` in a glue or execution service:
- Resolves the consuming function node and its bindings the same way `start_run`
  does, reusing `build_run_inputs` and `build_run_glue`.
- Calls `scidb.for_each` with:
  - a **probe** function that receives the glued inputs and returns a summary
    (type, shape, columns, dtypes, head);
  - `save=False`, `skip_computed=False`, and the consumer's own selection;
  - `whole_table` set from the consumer's language (trap 1).
- Runs on the existing run thread, so `run_output` and progress, cancel, and
  `ensureDebugAttached` all behave as in a Python run. Breakpoints and
  stop-on-error work with no extension changes.
- Logs:
  - `[glue-test] node=<id> consumer=<fn> (<lang>) chain=<names> whole_table=<bool>`
  - per combination: the summary, and elapsed time.

Tests (real DuckDB, no mocks):
- A glue feeding a MATLAB-language node receives the whole table.
- The same glue feeding a Python node receives a single combination's slice.
- Already-computed outputs still run the glue.
- Nothing is saved: no new records and no run row.

## Stage 2: UI

- A **Test glue** item in the glue node's context menu. Prefer a field on an
  existing run request (a `mode: 'glue_test'` field on `start_run`) to a new
  endpoint.
- The extension already calls `ensureDebugAttached` for non-MATLAB `start_run`;
  a glue test is non-MATLAB, so the attach happens with no new code there.
- The result appears in the existing run output panel.
- If the glue node feeds more than one consumer, a quick-pick asks which one.

## Deferred: debugging inside MATLAB's Python

Use this if a bug shows up only in the real MATLAB run, for example in the bridge
conversion. Earlier version of this plan:
- `scimatlab.debug.listen()` and `wait_for_client()`;
- the generated script writes the port to a run marker;
- the run watcher reports the port, and the extension attaches a second session.

It needs a manual MATLAB check first (InProcess vs OutOfProcess). Not built now.

## Docs

- A "Testing glue on its own" section in `docs/claude/free-code-glue-nodes.md`.
- A pointer to it from `docs/claude/gui-debugging.md`.
