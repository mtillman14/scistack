# How a function node's colour is decided

> **Added 2026-11-20 (GitHub #28):** green/red still means "does this need
> running?"; a reason chip on the node says why (scidb's step verdict). See
> [pipeline-status.md](pipeline-status.md).

Written 2026-10-17 after a scistack.log triage: `pandas.read_csv`, rewired from
a hidden `RatingsData` to a new, empty `Rating`, stayed green. Read with
`manual-edges-on-history-nodes.md` (the rule "visible edges are the ground
truth") and `node-identity.md` (tokens, `token_for`).

## The rule (user decisions 2026-12-21)

A colour answers "is this data up to date?". It never depends on which tab is
asking.

| Node | Colour | Owner |
|---|---|---|
| Function | its own runs: the step verdict's `needs_running`. Red too if a variable it reads is red | scidb `status.step_status`, read by `step_status_service.own_state` |
| Variable | the worst state of the steps that MADE its live records, on whichever tab they sit. Made by none (raw, hand-saved): green once it has data, else red | `run_state.propagate_run_states` |
| Wiring | none. A removed input is the "✂ input not connected" chip | `step_status_service` |

"pending" is a step that is up to date but has a Parameter value staged in the
GUI that has not run; it travels downstream like red, and red wins.

So the colour and the chip cannot contradict each other: a red step either
needs running itself or reads a variable that is not up to date.

## How a build gets there

`graph_service.build_graph`, right after the settings of each node are applied:

1. `_steps_to_check` picks the steps to judge: those drawn here, those inside a
   placement drawn here, and everything upstream of a drawn variable or step.
   `makers` maps each variable to the steps with live records in it.
2. `_own_call_ids` gives each node its OWN call sites (same function, inputs,
   outputs, Parameter values), so two instances of one function are judged
   apart. Values come from the node's own canvas.
3. `_on_their_own_canvas` copies the steps not drawn here with their own
   canvas's settings (a stated level is part of what a step has to do).
4. `attach_step_verdicts` judges them, each in its own tab's key scope.
5. `_colour_nodes` applies the rule. A placement shows the worst step inside it.

A step the user removed, judged on its own canvas, and a wiring the node has
moved on from (`graph_builder.superseded_fkeys`) take no part.

## Colour flows downstream only

A function never colours its inputs. A never-run step is red itself, and
drawing it into a variable another step made changes nothing: that data is
still what it was.

What a step reads is its recorded inputs with the drawn lines of its own canvas
folded in (`graph_builder.input_params_with_manual_edges`). That overlay is a
COPY: `wiring_id` hashes the recorded inputs, and folding a drawn line into
them would rename the node (the placement-id lookup trap).

## What changed on 2026-12-21

Until then the colour had its own check (scidb `check_multiple_nodes_state`,
deleted) plus GUI overrides that turned a node red for a removed line, for a
drawn output never recorded, or for a never-run step drawn beside it. A line
removed on one tab reddened the step on every tab, under a chip saying
"succeeded". Consequences to expect:

- a failed re-run now colours the step red (older records kept it green);
- a hand save over one of its outputs does too;
- an edited or re-saved grandparent input does too;
- a step whose code is not in the registry keeps its colour: code nobody can
  read has not changed the data.

`check_node_state` still answers `Pipeline.plan` and scripts. Where it differs
from the verdict is pinned in `scidb/tests/test_pipeline_status.py`.

## Known gap (by decision)

Input-file content changes do not colour anything: lineage records the file
path, not its bytes.

## Diagnosing "why is this node this colour" in scistack.log

- `[run_state] <node> (<fn>) is red: its own runs red (<chip>); reads [...],
  not up to date`: one line per function node that is not green.
- `[run_state] N variable(s) drawn without a colour, made by step(s) that were
  not judged`: a bug in `_steps_to_check`, never a guess.
- `[run_state] coloured N drawn node(s) from M step(s)`: the count and time.
- `[step_status] N verdict(s)`: the judging, with the slowest step.

Tests: `scistack-gui/tests/test_node_colour_rule.py`,
`test_steps_to_check.py`, `test_two_instances.py`.

## A tab within key values (2026-12-24)

A variable's count on such a tab is of the records inside the tab's Within
(`data.within`, `variant_cards_service.attach_scope_counts`; scidb
`current_records_within`). With none it says "none here" and has **no** colour:
another tab's data being up to date says nothing about this one, and red would
break "the same from every canvas".
