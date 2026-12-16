# Plan: one run path; running a node is a run of one step

Status: stage 0 done 2026-12-16; the rest proposed, awaiting approval.
Hot spot: `run_service.py` (`docs/claude/grugbrain-principles.md`).

## Problem

`start_run` (one node) and `start_pipeline_run` (a canvas, until, Show) both
end in `scidb.for_each`, with separate setup, error handling and reporting.
They drift: the connection hold was in one only (stage 0), and an ordinary
cancel does nothing in a pipeline run.

| | `start_run` | `start_pipeline_run` |
|---|---|---|
| Builds calls | `_prepare_run`, `_build_target_call` | `compile_node` → `Pipeline` steps |
| Progress events, cooperative cancel | yes | no |
| Location picks, Try, Test glue | yes | no |
| Ordering, ancestors, drafts | no | yes |
| `run_done` | `_report_run_done` | its own copy |

## Target

A run is a list of steps, and running one node is a list of one.

- `execution_service.compile_node` is the one builder of a node's calls (Plot
  Studio's node view already uses it).
- `scidb.Pipeline` is the one runner. `_execute_step` already chains a caller's
  `LoopHooks`, so progress and cancel need no new mechanism there.
- One thread body in `run_service` does relay, failures and `run_done`.
- Both RPC names stay as thin request shapes until stage 4; buttons unchanged.

## Stages (one commit each, suites between)

0. **Done.** `_start_run_thread` owns the connection hold.
   Tests: `test_run_holds_connection.py`.
1. **Parity test first.** Run the same node through both paths and compare
   for_each arguments, record ids, call ids and `run_done`. Cover constants with
   several values, a multi-output function, glue, `where`, a stated level,
   `distribute`, hidden combos. Every difference is either fixed or listed here
   as intended.
2. **One reporter.** Both bodies use one `run_done` builder and one failure path.
3. **Hooks in pipeline runs.** Pass progress and cancel through `LoopHooks`,
   and check cancel between steps, so Cancel works for a canvas run.
4. **Single node through `compile_node`.** Location picks, Try and Test glue
   become options of the step. Then archive `_prepare_run` and
   `_build_target_call`, and decide whether one RPC name is enough.
5. **Pick the target by node.** `Pipeline.show` / `run_until` match a step by
   function name, so Show on one node can select others of the same function.
   Steps already carry the canvas node id (`StepSpec.tag`); pass that instead.

MATLAB keeps its own execution, behind the same entry.

## Risks

- `skip_computed`: a pipeline run forces it on (`opts.get(...) or ...`), while a
  node run follows the node's option. Stage 1 must pin it.
- Stage 4 touches what every Run click does, so it follows only once stage 1's
  comparison is green.
