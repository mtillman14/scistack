"""
Pure DAG propagation for pipeline run states.

Computes effective run states for function and variable nodes by propagating
staleness through the dependency graph. No I/O — takes pre-computed own-states
and returns a flat dict of node_id → state.
"""

from __future__ import annotations

import logging

from scistack_gui.ids import fn_node_id, var_node_id

logger = logging.getLogger(__name__)

_STATE_ORDER = {"red": 0, "pending": 1, "green": 2}


FnKey = tuple[str, str]
"""(fn_name, call_id) — see graph_builder.AggregatedData."""


def input_types(params: dict) -> set[str]:
    """The variable types one call site's (or node's) input params read.

    A binding may be a LIST — EachOf, which a manual edge drawn beside a
    still-visible history edge produces (graph_builder.manual_input_overrides).
    Every source counts: if any producer of any of them is red, the consumer
    cannot be current. Empty strings are unwired params and are dropped rather
    than treated as a root variable.
    """
    types: set[str] = set()
    for value in params.values():
        if isinstance(value, (list, set, tuple)):
            types.update(vt for vt in value if vt)
        elif value:
            types.add(value)
    return types


def with_upstream(
    steps: set[FnKey],
    variables: set[str],
    inputs: dict[FnKey, set[str]],
    outputs: dict[FnKey, set[str]],
) -> set[FnKey]:
    """*steps*, every producer of *variables*, and every step upstream of
    either: what must have an own state for :func:`propagate_run_states` to
    colour *steps* and *variables* correctly (a red producer turns everything
    downstream red). *inputs* / *outputs* are ``{step: variable types}``, over
    the same edges the cascade follows.
    """
    producers: dict[str, set[FnKey]] = {}
    for step, types in outputs.items():
        for vtype in types:
            producers.setdefault(vtype, set()).add(step)
    needed: set[FnKey] = set()
    frontier = set(steps).union(*(producers.get(v, set()) for v in variables))
    while frontier:
        step = frontier.pop()
        if step in needed:
            continue
        needed.add(step)
        for vtype in inputs.get(step, ()):
            frontier |= producers.get(vtype, set()) - needed
    return needed


def propagate_run_states(
    fn_own_states: dict[FnKey, str],
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    disconnected_fkeys: set[FnKey] | None = None,
    hidden_fkeys: set[FnKey] | None = None,
) -> dict[str, str]:
    """Propagate run states through the DAG, per for_each call site.

    Each (fn_name, call_id) is a separate node in the propagation graph.
    Variable types with multiple producers (the same output written by
    multiple call sites) take the most pessimistic producer state so a
    broken upstream variant correctly degrades downstream nodes.

    Args:
        fn_own_states: {(fn_name, call_id): "green"|"pending"|"red"}.
        fn_input_params: {(fn_name, call_id): {param_name: variable_type_name}}.
        fn_outputs: {(fn_name, call_id): {output_type_name, ...}}.
        disconnected_fkeys: {(fn_name, call_id), ...} — call sites whose
            wiring has a user-hidden required inbound edge (see
            graph_builder.hidden_wirings/wiring_disconnected_fkeys). Forced
            to "red" regardless of their own DB state (a disconnected input
            always wins over pending/green) — the DAG loop below then
            cascades that redness downstream through var_state exactly like
            any other red own-state, no separate cascade needed.
        hidden_fkeys: {(fn_name, call_id), ...} — call sites whose canvas
            node the user hid (``graph_builder.hidden_fn_fkeys``). Left out of
            the cascade ENTIRELY: a hidden node is not a producer of anything
            on screen, so it neither colours its output variables nor takes a
            state of its own. Without this, a hidden disconnected phantom kept
            its output variable red by the worst-producer rule (2026-10-01).
            Also carries ``graph_builder.superseded_fkeys``: call sites of a
            wiring the node has moved on from.

    Returns:
        {node_id: "green"|"pending"|"red"} for fn__ and var__ nodes, where
        function nodes use ``fn__{fn_name}__{call_id}`` IDs.

    State vocabulary: scidb node state is BINARY (green/red). "pending" is
    a GUI-ONLY third state meaning "a change staged in the GUI (an unrun
    pending constant value) — nothing in the database yet"; it never comes
    from scidb. A *real* call site's own state is never downgraded to
    "pending" here — a recorded, executed combo is either green or red on
    its own merits, full stop. "pending" for an unrun constant-value combo
    is represented purely by the SYNTHESIZED staged row that
    graph_builder.group_call_sites_by_wiring adds for that (not yet
    existing) combo; the real combo sitting next to it keeps its own true
    state, so "the old variant is green, the new unrun one is yellow"
    displays correctly instead of blurring into one color for the whole
    node (see graph_builder._values_not_run).
    """
    logger.info(
        "[run_state] propagate_run_states: processing %d function call site(s)",
        len(fn_own_states),
    )

    # Make a mutable copy so we don't modify the caller's dict.
    fn_own_state = dict(fn_own_states)

    # Hidden nodes take no part: not producers, not consumers, no state.
    if hidden_fkeys:
        dropped = sorted(k for k in hidden_fkeys if k in fn_own_state)
        for fkey in hidden_fkeys:
            fn_own_state.pop(fkey, None)
        fn_input_params = {k: v for k, v in fn_input_params.items() if k not in hidden_fkeys}
        fn_outputs = {k: v for k, v in fn_outputs.items() if k not in hidden_fkeys}
        if disconnected_fkeys:
            disconnected_fkeys = set(disconnected_fkeys) - set(hidden_fkeys)
        if dropped:
            logger.info(
                "[run_state] left %d hidden or superseded call site(s) out of the cascade: %s",
                len(dropped),
                dropped,
            )

    # Disconnected wins over everything else — a call site missing a
    # required inbound edge is forced red even if it was green or staged
    # pending, before propagation so the cascade below sees it as red.
    if disconnected_fkeys:
        forced = 0
        for fkey in disconnected_fkeys:
            if fkey not in fn_own_state:
                continue
            if fn_own_state[fkey] != "red":
                logger.debug(
                    "[run_state] forcing %s red: disconnected required input", fkey
                )
                forced += 1
            fn_own_state[fkey] = "red"
        if forced:
            logger.info(
                "[run_state] forced %d node(s) red due to disconnected input(s)",
                forced,
            )

    # --- DAG propagation ---
    # var_producers[var_type] = set of FnKeys producing this variable.
    # The variable's state is the worst (min) of all producer states.
    logger.info(
        "[run_state] Building variable producer map and propagating states through DAG"
    )
    var_producers: dict[str, set[FnKey]] = {}
    for fkey, out_types in fn_outputs.items():
        for ot in out_types:
            var_producers.setdefault(ot, set()).add(fkey)
    logger.debug(
        "[run_state] identified %d variable type(s) with producer(s)",
        len(var_producers),
    )

    fn_effective_state: dict[FnKey, str] = {}
    var_state: dict[str, str] = {}

    fn_input_types: dict[FnKey, set] = {
        fkey: input_types(params) for fkey, params in fn_input_params.items()
    }

    remaining = set(fn_own_state.keys())
    logger.debug(
        "[run_state] starting DAG propagation for %d call site(s)", len(remaining)
    )
    iteration = 0
    for _ in range(len(remaining) + 1):
        if not remaining:
            break
        progress = False
        iteration += 1
        logger.debug(
            "[run_state] propagation iteration %d: %d node(s) remaining",
            iteration,
            len(remaining),
        )
        for fkey in list(remaining):
            input_var_states: list[str] = []
            all_resolved = True
            for vtype in fn_input_types.get(fkey, set()):
                if vtype in var_state:
                    input_var_states.append(var_state[vtype])
                elif vtype not in var_producers:
                    # Root variable — no upstream producer, treat as green.
                    input_var_states.append("green")
                else:
                    all_resolved = False
                    break
            if not all_resolved:
                continue

            all_states = [fn_own_state[fkey]] + input_var_states
            fn_effective_state[fkey] = min(all_states, key=lambda s: _STATE_ORDER[s])
            for vtype in fn_outputs.get(fkey, set()):
                # Aggregate across producers — take most pessimistic.
                if vtype in var_state:
                    var_state[vtype] = min(
                        [var_state[vtype], fn_effective_state[fkey]],
                        key=lambda s: _STATE_ORDER[s],
                    )
                else:
                    var_state[vtype] = fn_effective_state[fkey]
            remaining.remove(fkey)
            progress = True

        if not progress:
            # Cycle or unresolvable — mark remaining as red. Name what each
            # stalled step waits on: a stale recorded edge beside a drawn one
            # (EachOf) reads as a cycle here, and only the inputs tell them
            # apart (scistack-debug.log 2026-11-18 11:34).
            waiting = {
                fkey[0]: {
                    vtype: sorted(f[0] for f in var_producers[vtype])
                    for vtype in sorted(fn_input_types.get(fkey, set()))
                    if vtype not in var_state and vtype in var_producers
                }
                for fkey in sorted(remaining)
            }
            logger.warning(
                "[run_state] DAG propagation stalled at iteration %d — possible cycle among %d node(s): %s; "
                "each waits on {input: [its producers]}: %s",
                iteration,
                len(remaining),
                sorted(remaining),
                waiting,
            )
            for fkey in remaining:
                fn_effective_state[fkey] = "red"
                for vtype in fn_outputs.get(fkey, set()):
                    var_state[vtype] = "red"
            break

    logger.info("[run_state] DAG propagation complete after %d iteration(s)", iteration)

    logger.info("[run_state] Building final result mapping")
    result: dict[str, str] = {}
    for fkey, state in fn_effective_state.items():
        fn_name, call_id = fkey
        result[fn_node_id(fn_name, call_id)] = state
    for vtype, state in var_state.items():
        result[var_node_id(vtype)] = state

    state_counts = {"green": 0, "pending": 0, "red": 0}
    for s in result.values():
        state_counts[s] = state_counts.get(s, 0) + 1
    logger.info(
        "[run_state] propagate_run_states complete: %d total nodes (%d green, %d pending, %d red)",
        len(result),
        state_counts["green"],
        state_counts["pending"],
        state_counts["red"],
    )

    return result


def cascade_unrun_producers(
    node_states: dict[str, str],
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    unrun: dict[str, tuple[str, str, dict, set]],
) -> dict[str, str]:
    """Carry the colour of never-run function nodes downstream.

    A never-run (manual) node's colour is decided after the grouped cascade
    (``graph_service.build_graph``: "which history has never run" -> red), so
    until 2026-10-26 its red reached no variable: a drawn edge from a red
    ``parse_loaded_data_per_subject`` into ``LoadedData`` (34 records) left
    the variable, and everything reading it, green.

    Re-runs :func:`propagate_run_states` on the grouped graph with the
    never-run nodes added as producers. Each grouped node's own state is its
    EFFECTIVE state from ``node_states``: the cascade takes the worst of its
    inputs, so this is idempotent and can only lower a state, never raise it.

    Args:
        node_states: grouped ``var__``/``fn__`` states (the grouped cascade's
            output).
        fn_input_params / fn_outputs: the grouped wiring with drawn edges
            folded in (``graph_builder.input_params_with_manual_edges`` /
            ``outputs_with_manual_edges``).
        unrun: ``{node_id: (fn_label, own_state, input_params, outputs)}``.

    Returns:
        ``{node_id: state}`` for every node whose state got WORSE, plus each
        unrun node whose inputs lowered its own state. Unchanged nodes are
        left out.
    """
    if not unrun:
        return {}
    own: dict[FnKey, str] = {
        fkey: node_states.get(fn_node_id(*fkey), "green") for fkey in fn_input_params
    }
    inputs = dict(fn_input_params)
    outputs = {k: set(v) for k, v in fn_outputs.items()}
    unrun_ids: dict[str, str] = {}
    for node_id, (label, state, params, outs) in unrun.items():
        fkey = (label, node_id)
        own[fkey] = state
        inputs[fkey] = params
        outputs[fkey] = set(outs)
        unrun_ids[fn_node_id(*fkey)] = node_id
    logger.info(
        "[run_state] cascading %d never-run producer(s): %s",
        len(unrun),
        {nid: (s, sorted(o)) for nid, (_, s, _, o) in unrun.items()},
    )

    result = propagate_run_states(own, inputs, outputs)

    changed: dict[str, str] = {}
    for rid, state in result.items():
        if rid in unrun_ids:
            node_id = unrun_ids[rid]
            before = unrun[node_id][1]
        else:
            node_id = rid
            before = node_states.get(rid, "green")
        if _STATE_ORDER[state] < _STATE_ORDER.get(before, 2):
            changed[node_id] = state
    if changed:
        logger.info(
            "[run_state] never-run producer(s) lowered %d node(s): %s",
            len(changed),
            changed,
        )
    return changed


def placement_state(member_states: "dict[str, str]") -> "tuple[str | None, list[str]]":
    """THE state of a submodule placement: ``(state, deciding members)``.

    *member_states* is ``{function node id: run_state}`` for every step inside
    the submodule, nested submodules included. Red if any step is red, else
    pending if any is pending, else green: the worst state wins
    (``_STATE_ORDER``), so the placement on the parent says at a glance whether
    anything inside needs attention. ``(None, [])`` with no step that has a
    state (an empty submodule, or a build without run states).

    The deciding members are the steps in the worst state when it is not
    green, sorted, for the tooltip and the log.
    """
    if not member_states:
        return None, []
    worst = min(member_states.values(), key=lambda s: _STATE_ORDER.get(s, 2))
    if worst == "green":
        return "green", []
    return worst, sorted(n for n, s in member_states.items() if s == worst)
