# Submodule ports

*Written 2026-11-03. Plan: `.claude/plan-submodule-ports.md`. Read this before
touching extract-to-submodule, a placement's ports, or how a node inside a
submodule gets its wiring.*

## Terms

| Term | Meaning |
|---|---|
| Submodule | A pipeline's definition: the inner canvas |
| Placement | One use of a submodule on a parent canvas (`_pipeline_uses` row) |
| Input / output node | Generic node on the inner canvas (`inputPortNode`, `outputPortNode`). Owns a port's name; its height on the canvas is the port's order, top to bottom |
| Port | The handle on a placement: `in__<name>`, `out__<name>`. One per input/output node |
| Inner / outer edge | An ordinary edge on the inner / parent canvas |
| Resolved connection | The end-to-end wire after tracing through ports. What runs and identity see |
| Open port | A port with no outer edge on any placement |

## The rule

An input or output node exists for each connection crossing the boundary, and
for nothing else.

**Sources and sinks stay outside** (GitHub #22, 2026-11-18). A selected *data*
node (variable, Parameter, PathInput) that nothing feeds on the canvas is a
source; one that feeds nothing is a sink. Extract leaves both on the parent, so
their edges cross the boundary and get ports, wired automatically. Steps
(functions, merges, placements) always move. Owner:
`ports.split_selection`, run before `plan_boundary`, so there is still one port
rule. A selection of only sources and sinks is refused. To put a PathInput
inside on purpose (a library that loads its own data), move it in afterwards.

**Glue stays outside unless it sits inside** (user decision 2026-11-19). A glue
node is a situation-specific adapter that makes code from different origins fit,
which a reusable submodule should not carry. A selected glue stays out only when
it is on the selection's **edge**: nothing feeding it moves, or nothing it feeds
moves. It moves when at least one feeder and at least one consumer move. This is
repeated until nothing changes, so a glue chain off an outside source stays out whole.
`PathInput -> glue -> fn` keeps the glue beside the PathInput, feeding the new
input port. `fn -> var -> glue -> fn` moves it, because the first step always
needs it to feed the second. `var -> glue(df, fs) <- Parameter`, `glue -> fn`
moves it too, and `fs` becomes an input port wired to the Parameter on the parent.

Why "any", not "all" (2026-12-08): until then a glue moved only when *every*
feeder moved. A Parameter feeding it is a source and always stays out, so such a
glue stayed out while the nodes on both sides of it moved. That is exactly a path
leaving and re-entering the selection, so `find_reentry` refused every extract
containing it (scistack-debug.log 2026-12-08 19:09:12, `LoadedGAITRite ->
glue_convert_gait_events_seconds_to_samples -> splitTrials...`). **Whenever a glue
has a moved feeder and a moved consumer, keeping it out guarantees a refusal**, so
the two rules cannot both hold; the glue rule yields. Tests:
`test_a_glue_moves_only_between_two_moved_nodes` (the Parameter rows),
`test_a_glue_fed_by_a_moved_var_and_an_outside_parameter_moves`.

Order of decisions in `scope_service.extract_to_submodule`, for reading a
refusal in the log: (1) `split_selection` sets sources, sinks and glue aside
(INFO `kept outside as sources … / sinks … / glue …`, glue as `label (id)`,
since two glue nodes can share a function; DEBUG `[ports] split_selection: glue
… stays out` gives each kept glue's feeders and consumers); (2) `find_reentry`
checks what is left (WARN `a path leaves and re-enters the selection`);
(3) `plan_boundary` makes the ports. A refusal naming a glue in its path almost
always means step (1) kept that glue out. An explicitly selected glue the rule keeps out stays
out. It is listed as `glue` in the extract's `kept outside` INFO line
(`SelectionSplit.glue`). Existing submodules keep their glue: move it out by
hand.

Worked example `pathinputA -> fcnB -> varC -> fcnD -> varE`: A is a source and
E a sink, so selecting them changes nothing.

| Submodule contains | Input nodes | Output nodes | Parent canvas |
|---|---|---|---|
| A, E or A+E only | refused | | |
| B (or A-B) | A | C | `A -> [sub] -> C -> D -> E` |
| B-C (or A-C) | A | C | `A -> [sub] -> D -> E` |
| B-D (or A-D) | A | E | `A -> [sub] -> E` |
| B-E (or A-E) | A | E | `A -> [sub] -> E` |
| C | C (from B) | C | `A -> B -> [sub] -> D -> E` |
| C-D (or C-E) | C (from B) | E | `A -> B -> [sub] -> E` |
| D (or D-E) | C | E | `A -> B -> C -> [sub] -> E` |

`tests/test_submodule_ports.py` runs every row (`SPLITS`, `TestSourcesAndSinks`).
Selecting B and D without C is refused: a path leaves the selection and
returns (user decision 2026-11-03).

A port is named after the variable crossing, else the outside node (a
PathInput or Parameter). An input port fed by a glue node is named after the
**argument** it feeds (`config`, not `glue_delsysEMG_config`): the argument is
what any reuser supplies. A glue node's id starts `var__`, but it is never
read as a variable.

## Storage: segments, read as one

`B -> C` crossing the boundary is stored as:

```
B -> [output node "VarC"]      inner edge, on the submodule's canvas
[placement].out__VarC -> C     outer edge, on the parent's canvas
```

Ordinary rows, no new tables or columns. Both ends of every edge are on one
canvas. Extract rewrites a crossing edge into this form (user decision
2026-11-03), and a manually built submodule stores the same rows.

A single flat edge can't work because a library has no outside to point at, a
manually inserted port may have nothing connected yet, and extracted and manual
submodules would be stored differently.

## One wiring per tab

(A step's level, locations and filters are each tab's own too: `tab-scope.md`.)

What a submodule's ports are connected to belongs to the TAB it is placed on
(user decision 2026-12-23, replacing "one wiring per submodule" of 2026-11-03).
Its steps are shared. So 5x STS feeds `preprocess_emg` from `emgPath_STS` while
6MWT feeds it from `emgPath_6MWT`, with no copy.

- **Which tab:** every request carries the first breadcrumb crumb (`_tab`, or the
  `X-SciStack-Tab` header). `domain/tabs.py` owns it: `current_tab()` for the request,
  `tab_for(db, canvas)` for the tab a canvas is resolved for. A canvas on one tab only
  needs no naming. A run's thread re-enters the tab it was started from.
- **Resolution:** `effective_edges(db, scope)` follows only the placements reachable
  from that tab, at any depth. `scope=None` and `EdgeView.project_wide` are every
  tab's connections.
- **No tab named, and the tabs differ** (submodule opened from the sidebar): no step
  colours, and Run refuses, naming each tab's connection (`EdgeView.tabs_differ`,
  `execution_service._tabs_differ_blocker`). It never guesses or combines them.
- **Status:** a step is judged on the wiring its tab states
  (`graph_service.identity_for_view`), not on its newest run. Node ids are allocated
  from the project-wide wiring, so they are the same from every tab.
- **Two placements on ONE tab must match.** `put_edge` refuses a difference
  (`ports.placement_conflict`), since a tab's run reads one wiring per step.
  Ends are compared by what they are (`source_ref`), and a placement with nothing
  connected conflicts with nothing.
- Removing a line on one placement doesn't disconnect the steps while another
  placement on the same tab still holds that connection.
- Placements still differ by `binding` (`params`, `key_map`, `iterate`).
- **⎘ Duplicate** (`duplicate_placement`) is for changing the copy's steps
  independently. It replaces the submodule on that placement in place, keeping its use
  id, position, binding and outer edges, with fresh node ids.
- Set "Within" (`task = STS`) on the tab too: it says which data the tab's steps cover.
  It has no part in which connections are allowed.

Tests: `test_submodule_tabs.py`; same-tab refusals in `test_submodule_ports.py`.

## Identity

| Identity | With vs without submodule |
|---|---|
| `graph_builder.connection_id` of a resolved connection | Identical |
| `wiring_id`, computation identity, skip check | Identical; nothing re-runs |
| `canvas_snapshot.signature`, library `definition_hash` | Differs: they describe the canvas |

**What a connection id is made of.** `connection_id` is
`e__{source ref}__{target ref}__{port}`, where `graph_builder.endpoint_ref` gives each
end's ref. The ref says **what** the node is, not which copy of it on the canvas: a
function is `fn:{name}:{token}`, and a variable is `var:{type}`, the same whether the
node came from history, was placed by hand, or has a placement suffix. Parameters,
PathInputs and Merges are keyed by their declared name. Hides, duplicate checks, adoption
and severed port connections all match on this id, so two edges with the same id are one
wire. **A glue node is keyed by its own id** (`node:{bare id}`), never by its function.
Two glue nodes running one function are two different sources. A glue id
(`var__glue_x__abc`) parses like a variable's, so until 2026-11-19 every `glue_x` shared
one id. Removing the line into a submodule's `glue_x` severed `runConfig -> [port] ->
glue_x`, and that id also hid a fresh `runConfig -> glue_x` line drawn on `main`
(scistack-debug.log 2026-11-19, `TestGlueOnTheParent`).

**What a removed port segment cuts** (`edge_view._severed_connections`, the one rule;
2026-12-11). Shared entities (variables, Parameters, PathInputs, Merges) are keyed by
name, so `fn -> [output X] -> X on the parent` and `fn -> X` drawn inside the submodule
are one id on two wires. Removing the port segment used to sever the id, which hid the
line drawn inside: it was stored, answered "already stored and drawn" by `put_edge`, and
left out of every build (scistack-debug.log 2026-12-11 09:45, six redraws). Now:

- **A cut route keeps its end nodes** (`EdgeView.severed_routes`, `SeveredRoute`). An
  end has lost the connection unless a live line with the same id reaches that same
  node (`_occurrence`: bare id + canvas). A node's own wiring is judged by the routes
  cut at that node (`EdgeView.hidden_edge_ids_of_node`), which both the canvas colour
  (`hidden_wirings`) and the run path (`_wiring_blocker`, `disconnected_reason`) read.
- **A connection id is severed only when no live line anywhere carries it**
  (`EdgeView.severed`, part of `hidden_edge_ids`). That set is matched by id alone, so
  it must never hold a drawn line's id; then nothing after the view can drop a line it
  draws.
- INFO lines say when a direct line keeps a cut connection (`was cut at a removed port
  segment, but line(s) … drawn directly at the same node carry it`) and when a route is
  cut while another occurrence shares its id (`disconnects only the nodes at its own
  ends`).

Tests: `TestALineBesideARemovedPortSegment`.
The check across one tab's placements (`ports.placement_conflict`) asks a different
question: is this the same **source**? There, a glue node counts as its function
(`glue:{label}`, `ports.source_ref`), because a duplicated hypothesis tab holds its
own copy of the glue, and that copy feeds its placement just as well.

## Owners

| Concept | Owner |
|---|---|
| Port names and order | Input/output nodes and their positions, read by `ports.ports_of_scope` |
| Outside -> port -> inside | `ports.resolve_wiring`, called once from `edge_view.effective_edges` |
| What a canvas draws | `EdgeView.drawn_list` |
| What a node is wired to | `EdgeView.wiring_list` |
| Which canvas takes ports (a submodule; never a hypothesis tab, `main` or any other) | `scope_service.accepts_ports` (from `is_hypothesis`): `check_new_port` refuses with it, and the graph reply's `accepts_ports` is what shows the canvas's "Add input/output port" buttons |
| The tab a request is asked from, and the tab a canvas is resolved for | `domain/tabs.py` |
| One wiring per submodule per tab | `ports.placement_conflict`, called by `put_edge` |
| What a step has run as from this tab | `graph_service.identity_for_view` |
| A value has one owner | `execution_service._refuse_params_on_ports`, at compile |
| What an extract moves (sources, sinks and outside glue stay) | `ports.split_selection`, before `plan_boundary` |
| Which ports a selection needs | `ports.plan_boundary`, written by `scope_service.extract_to_submodule` |
| Moving a node to another canvas | `layout.move_node_to_canvas`: row, position, edges, statements |
| A removed line between two moved nodes | `intent_store.move_edge_hides`, called once by `extract_to_submodule` after the moves |
| A step into a submodule | `context/descendInto.ts`, called by `ScopeProvider.descend` |
| Whether a canvas response is drawn | `CanvasRefreshLog.whyDiscard`, called by `PipelineDAG.fetchPipeline` |
| A connection's legality through ports | `ports.illegal_reason`; `put_edge` refuses, a stored one binds nothing |
| Which segments a trace sees (a removed segment is out, whichever canvas asks) | `edge_view.trace_through_ports`, used by the canvas (`_trace_ports`) and `put_edge` |
| What to do instead of an illegal connection | `ports.illegal_remedy`, shown in `put_edge`'s message |
| A placement's open ports (badge) | `ports.open_ports_of_placement`, called by `scope_service.build_pipeline_nodes` |
| Whether anything inside runs end to end | `ports.runnable_routes`, over `scope_service.submodule_canvases` |
| An argument fed by an open input port | `ports.Wiring.open_inputs`, read through `EdgeView.open_arguments` by `hidden_wirings` (connected) and `_wiring_blocker` (can't run) |
| An input port's default, and whether it feeds an argument | `ports.Wiring.defaulted_inputs` (connected > default > open, outermost default wins). See [defaults-and-port-defaults.md](defaults-and-port-defaults.md) |
| What an input port feeds | `ports.port_targets` (`_Topology.port_targets`, the walk `open_inputs` uses too) |

With no input/output node on any canvas, `port_wiring` is `None` and
`wiring_list` is exactly `drawn_list`.

**Choosing a reader:** drawing or cycle checking uses `drawn_list`. Anything
asking what a node takes or produces uses `wiring_list`.

## Moving a node: three ids can disagree

A node that was folded into its entity has its parts under different spellings:

| Part | Where | Example |
|---|---|---|
| Row (`_pipeline_nodes`) | Bare id, one per node across all canvases | `var__X`, `pipeline_id = main` |
| Position | Placed id, one per canvas | `var__X::main` |
| Statements (`_intent`) | Bare id, plus a `scope` column | `var__X`, `scope = main` |

So the canvas's id doesn't find the row. An update under `var__X::main` matches
nothing, without any error, and `_resolve_in_scope` falls back to the row and keeps
drawing the node on the old canvas.

Statements apply on the canvas they were stated on (`intent_store.scope_of_node`),
so a node's settings must move with it or they stop reaching it. Other canvases' own
statements and legacy `global` ones stay where they are.

A duplicated hypothesis draws `var__X::hyp` from the original's row, so the bare row
moves only if it is on the source canvas. Extracting from the copy leaves the original
alone. Don't fix this in `_resolve_in_scope`: its row fallback is what keeps that
original visible.

Use `layout.move_node_to_canvas`, not the separate row and position calls.

**Removed lines move too.** A hide of an edge is a statement on the canvas it was
made on. When both ends of a removed line are extracted, the hide moves to the
submodule (`intent_store.move_edge_hides`); otherwise a recorded edge the user
removed comes back inside, beside the drawn one, and the EachOf reads as a cycle
(2026-11-18: filterDelsys and renameFields went red). A hide with one end left
behind is copied, so it applies on both canvases: the removed line keeps its
stored row, which now spans the two, and without the copy the submodule's
wiring read it again (2026-11-19, surfaced by a sink left outside, #22).
This is a whole-selection step, not part of `move_node_to_canvas`, because "both
ends moved" is only known once every node has moved.

## Moving between canvases on screen

The canvas replaces its nodes with each response, and those can come back out of order.

- **Which responses are drawn:** not one for a canvas the user has left, and not one
  older than what's on screen. A response that is merely superseded is still drawn: the
  newer one may fail, and steady `db_watcher` traffic could otherwise starve the canvas.
- **While the new canvas loads:** nodes are cleared on a scope switch, so nothing from
  the old canvas can be dragged or clicked. Every write already names the new scope, and
  a position written there moves the node.
- **Breadcrumb:** a pipeline already on the path goes back to its crumb, because nesting
  can't repeat (`add_pipeline_use` refuses a cycle).

## Behaviour

- **Removing a line:** a segment lives on one canvas, so its hide applies
  whichever canvas is asking. Its traced connection joins `hidden_edge_ids`, so a
  node with recorded history really disconnects. Redrawing the line restores it.
- **Open input with a default:** not open. The default feeds the argument as
  a constant (`Wiring.defaulted_inputs`), so no 🔌 badge and no blocker. See
  [defaults-and-port-defaults.md](defaults-and-port-defaults.md).
- **Open input:** steps fed by it have no targets (log: "fed by a submodule port
  with nothing connected"), but they are **not** disconnected: a step that
  traces back to an input port is connected on its own canvas (GitHub #27, user
  decision 2026-11-19). `hidden_wirings(open_arguments=EdgeView.open_arguments)`
  counts such an argument as covered. The open port is badged on the placement
  instead (below). The pipeline run's skip report still lists the step, naming
  the port (`disconnected_report_entries` doesn't pass `open_arguments`: it asks
  "can it run?", not "is it disconnected?").
- **`binding.params` on a port-fed argument:** compiling refuses it, so every run,
  plan preview and Python export reports it, however the binding was written.
- **Open output from a bare function:** no output variable, so no targets.
- **Adoption:** a recorded `B -> C` with ends on two canvases is drawn on none, so
  adoption never stores it. `retire_rewired_edges` compares resolved connections,
  so a named script run can't hide a segment.
- **Removal of a port:** hide its node. `_pipeline_hidden_ports` is gone. Its
  outer edges on every placement are hidden with it
  (`layout_service._hide_port_outer_edges`, the edge-removal hide, so Undo
  restores both; 2026-11-19, stage F).

- **Tunables (⚙):** every placement, library or local (user decision 2026-11-18:
  parity; a library is only the shareable kind). `library_service.tunables` has
  `library: None` and no library defaults for a local one. Still library-only,
  because they compare against a library's own files or schema:
  `placement_check`, `declare_requirements`, `suggest_key_map`. Step values are
  the ones on the placement's own canvas (`_own_step_values`): a submodule
  nested inside it is its own placement and owns its own. A MATLAB run
  still refuses any placement `binding` (below).

A submodule's bar, the line under it and its own Step view: `docs/claude/submodule-step-view.md`.

## A placement's badges

GitHub #27 (user decisions 2026-11-19). The submodule node on a parent canvas
carries two badges. A step inside can't carry either one:

| Badge | Data on the pipelineNode | Severity | Owner |
|---|---|---|---|
| 🔌 N port(s) not connected | `open_ports: {inputs, outputs}`: this placement's ports with no line on this canvas | error | `ports.open_ports_of_placement` |
| ⚠ / 🔌 N step(s) disconnected inside | `disconnected_members` (labels, nested placements included), `disconnected_severity` | `warning` while something inside runs end to end, else `error` | `ports.runnable_routes` |

**Open ports are per placement**, by what the parent canvas draws. Under one
wiring a second placement's lines still feed the steps, but they don't fill
this placement's ports on screen.

**"Something runs end to end"** is a real trace (`ports.runnable_routes`), from
a start (an input node, or a PathInput on the submodule's canvas, for a library
that loads its own data) to an output node, through steps that are not
disconnected. Variables, Parameters, glue and Merge nodes pass a route on. A
nested placement is traced through: a line into its `in__a` continues out of
each `out__b` that its own submodule routes `a` (or an inner PathInput) to.
Each submodule canvas is `scope_filter.resolve_scope_view` of the build's full
graph, less the nodes hidden there (`scope_service.submodule_canvases`), which
is what a user sees by opening it. A submodule with no output node has no route,
so any disconnected step in it makes the badge an error.

Logs: `[ports] runnable_routes(<sub>): N route(s) … stopped at disconnected
step(s) […]` and `[scope_service] placement <use> (<name>) badges: …`.
Frontend: `placementBadges.ts` turns the data into badge text;
`PipelineNode.tsx` draws it.

## Known gaps

### MATLAB pipeline runs refuse a placement's `binding`

A `binding` is one placement's settings for its submodule: `params` overrides
constants, `key_map` renames schema keys, `iterate` overrides looped values. Python
applies them by making adapted copies of the steps (`PipelineBinding.rewrite`).

The generated MATLAB script includes submodule steps but flattens them into one
`scidb.Pipeline`, so it has no use edge to carry a binding. Rather than ignore one
and run with the wrong values:

- a run refuses, naming the placement (`matlab_command_service.unapplied_bindings`);
- a MATLAB `</>` code export warns, since a script can be read and edited.

**`scidb.Pipeline.m` is not the blocker.** It already has `bind` and `uses`, tested
for `params` in `TestPipelineRegistry.m`. Read from the code, not run:

| Key | To support it | Why |
|---|---|---|
| `params` | Generate one `scidb.Pipeline` per submodule, joined by `.use(child.bind(...))`. Resolve `{"parameter": name}` values first (`library_service.resolved_binding_params`) | `replay_matlab_step` already applies the descriptor's `constant_inputs` |
| `iterate` | The same generator change | Replay already applies the descriptor's `metadata_iterables` |
| `key_map` | Also rewrite the step's stored settings on replay | Python renames keys throughout its copy of a step. MATLAB receives only renamed iterables and path templates, then replays its stored `where`, `schema_filter`, `schema_keys`, `share_limits` and `locations` under the OLD names. Fixing this means sending those across the bridge and rebuilding MATLAB objects, or duplicating the rewrite in MATLAB (a second owner) |

`Pipeline.m`'s header documents the `where` case as a known limit.

**Order:** `params` and `iterate` first, keeping the refusal for `key_map`. Needs the
MATLAB test suite, which only the user can run.

### Existing databases (no migration)

A submodule made before ports keeps running through its old crossing edges, which
`resolve_wiring` reads as direct, but shows no ports. Extract it again, or add ports
by hand. A repair action was considered and not built, under the no-migrations rule.

### One wiring per tab: costs accepted

- Different inputs for two placements on the SAME tab need ⎘ Duplicate, so later edits
  to one don't reach the other. A library placed twice on one tab with different inputs
  needs forking.
- Removing a line on one placement doesn't disconnect the steps while another
  placement holds that connection.

### A variable through a port to a variable

`VarA` inside -> output node -> placement -> a `VarA` node on the parent is refused
("two variables need a function between them"), with a message naming the fix:
connect the step that makes VarA to the output node, or connect the port to the
step that uses VarA (user decision 2026-11-18; a pass-through was considered and
not built). Until 2026-11-18 put_edge traced the parent's view, which still held a
segment removed inside the submodule, so it refused even after the user rewired
the inside correctly (GitHub #24). Both readers now trace through
`edge_view.trace_through_ports`.

### A connection between two functions through ports

`put_edge` refuses it (`ports.illegal_reason`), which is stricter than a direct edge
between two functions, which isn't refused and binds nothing. Kept for now because a
silent no-op through a port is harder to notice.
