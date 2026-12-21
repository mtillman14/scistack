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
    root_states: "dict[str, str] | None" = None,
) -> dict[str, str]:
    """THE colour rule (user's rule 2026-12-21,
    .claude/plan-gui-state-one-owner.md). A colour says whether the data is up
    to date, so it is the same from every canvas:

    * a **function** has its own state, or a variable's it reads when worse;
    * a **variable** has the worst state of the steps that MADE its data. One
      nothing made (raw, hand-saved) has its *root_states* entry, else green.

    Wiring is no input: a removed line is a chip on the step, not a colour.

    Args:
        fn_own_states: ``{step: "green"|"pending"|"red"}``. A step is ``(fn_name, node token)``.
            Red and green are the step verdict's ``needs_running``; "pending"
            is a Parameter value staged in the GUI and not run yet.
        fn_input_params: ``{step: {argument: variable}}``.
        fn_outputs: ``{step: {variable, ...}}`` the step made the data of. One
            it is only drawn to write does not belong here.
        root_states: ``{variable: state}`` for variables no step made.

    Returns ``{node id: state}`` for every step and every variable made by one.
    """
    logger.info(
        "[run_state] propagate_run_states: processing %d function call site(s)",
        len(fn_own_states),
    )

    # Make a mutable copy so we don't modify the caller's dict.
    fn_own_state = dict(fn_own_states)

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
                    input_var_states.append((root_states or {}).get(vtype, "green"))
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
