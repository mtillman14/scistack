# Plan: extra input port on extract (stale graduated node id)

## Diagnosis (scistack-debug.log, 2026-12-08)
- 11:41:10.9 the user drops parameter `delsys_sampling_frequency` on main. The client
  makes up the id `param__delsys_sampling_frequency__xd3lim` (PipelineDAG.tsx:789).
- 11:41:13.7 the next graph build graduates it into the declared node
  `param__delsys_sampling_frequency::main` and tombstones the old row.
- 11:41:15.5 the canvas, not yet refreshed, sends put_edge `manual__9dzld3` from the
  OLD id to filterDelsys `in__Fs`. It is stored with nothing to stop it.
- The edge is dangling, so React Flow does not draw it (server WARN "point at a node
  not on this canvas"). The user redraws it as `manual__zsl10u` from the new id.
  Fs now has two edges ("rebound ... two edges on one handle").
- 12:31 extract_to_submodule reads both edges as crossing edges and creates a port
  for each. The dangling one becomes port `param__delsys_sampling_frequency__xd3lim`.

## Root cause
Two owners of a node's identity: the client invents an id, and the server decides the
real one later, on its own schedule. Any edge drawn in between names a dead node.

## Why there is a race when refresh is already event-driven
put_layout emits dag_updated, and the canvas refetches (no timer). But graduation is a
WRITE done inside the READ get_pipeline, so:
- it emits no event of its own; the client learns of it only when the read returns;
- that read took 4.4 s (11:41:11.3 -> 15.7). The user drew the edge at 15.5, from the
  canvas's local copy, which was still showing the old id.
Events narrow the gap between a change and the client seeing it. They cannot close
it, and an id that changes after creation turns that gap into a dead reference.

Option A (proposed first, then rejected below): reads never write. Graduation moves out of the graph build and
into the write that makes it true: put_layout for a declared node, and the run's
completion when history appears. Ids then change only in a write that emits its own
dag_updated.

### Option A, re-examined before implementing (Chesterton's fence)
A box can come to need folding in two ways:
- a placeholder is written. Writers: the palette drop (layout_service), paste,
  duplicate and extract (scope_service), undo (canvas_snapshot), and pipeline_discovery
  seeding. "An undeclared manual node is a designed placeholder that graduates later"
  (tests/test_drop_undeclared_variable.py).
- its twin appears: a GUI run, a MATLAB run, a CLI run seen through the .duckdb
  watcher, or a new declaration.
The build sits where it is because it is the one place that sees both. Moving it means
hooking roughly ten write paths, and a missed one leaves a box that never folds: a
duplicate node. That is more complex than the bug.

Option B (CHOSEN by the user, 2026-12-08): one owner of "id X became Y". graduate_manual_node records
a redirect when it rewrites edge endpoints. put_edge, the
seam that takes ids from the canvas, follows it. The user's first draw then lands on
the right node, whichever write or read moved the id. Graduation stays where it is.
put_edge refuses an id that was removed with no redirect; that check is why
`append_log.removed_keys` stays.


## Implemented (option B)
1. `_pipeline_node_redirects`: a write-once fact table (old_id, new_id), the same
   pattern as `_pipeline_path_input_renames`. Untracked by undo, portability "history".
   - `pipeline_store.record_node_redirect`: called only from `graduate_manual_node`.
     Renames (`rebase_node`) are not covered: they rewrite every placement, so their
     redirect would not be one exact id.
   - `pipeline_store.resolve_node_redirect`: follows a chain. It never moves an id
     that is a stored node now.
2. `layout_service.put_edge` -> `_current_endpoints`: follows redirects (INFO log),
   then refuses a removed node with no redirect (`StaleNodeError`, 400, WARN log).
   - `pipeline_store.removed_node_ids` reads tombstones through
     `sciduckdb.append_log.removed_keys`.
3. `scope_service.extract_to_submodule`: leaves out stored edges on a removed node,
   with a WARN, so it makes no port for them.
4. Tests:
   - `scistack-gui/tests/test_stale_node_edge.py` (5 tests; 3 fail on the old code).
   - `sciduckdb/tests/test_append_log.py` (removed_keys).
   - Browser: `scistack-gui/tests/e2e/test_gui_stale_node_edge.py`. It drags a
     function and a Parameter from the palette and holds graph responses from the
     page while the server folds the box. It draws the edge with the mouse, then
     checks the stored edge, that no edge dangles, and the extracted interface.
     Fails on the old code; 3/3 passes with the fix.

Not done: edge_view does not filter edges on removed nodes (a query on every view, for
a state put_edge no longer produces). Beta: no migration of existing rows.
