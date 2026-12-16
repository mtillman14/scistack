"""
A ``plot_`` node opened in Plot Studio, and what Plot Studio no longer draws.

The user's decision (2026-12-15, .claude/plan-custom-plot-fidelity.md): a
built-in plot is opened from a variable and configured in Plot Studio; a custom
plot is a ``plot_`` function on the canvas, where its code and its node
configure everything and Plot Studio only shows it.

* :func:`describe_function` opens a node: the viewer
  (``node_figure_service``), or, for a node running a SAVED plot's generated
  function, that plot's shared look on the node's variable.
* A function taking ``ax`` (a "plot type", which Plot Studio used to call once per
  panel) is refused with the fix (:data:`RETIRED`). A saved plot that uses one
  still opens and says the same.
* :func:`node_wiring` reads a node's input edges through the same owners a
  run uses (``edge_view.effective_edges`` + ``edge_resolver``), for the
  saved-plot nodes.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from scistack_gui.ids import parse_fn_node_id, strip_placement

logger = logging.getLogger(__name__)

#: Why a function taking ``ax`` is not drawn, with the fix.
RETIRED = (
    "{function} takes 'ax', and Plot Studio no longer draws functions that do. Create the "
    "figure inside the function (fig, ax = plt.subplots()), return fig, and put the function "
    "on the canvas."
)


class CustomPlotError(ValueError):
    """A ``plot_`` node Plot Studio cannot open, with the fix in the message."""


@dataclass
class NodeWiring:
    """What a ``plot_`` node's edges bind."""

    node_id: str
    function: str
    #: ``{param: variable type name}``
    variables: dict[str, str] = field(default_factory=dict)
    #: ``{param: value}``: Parameter values, and ``None`` for what Plot Studio
    #: does not supply (an unwired parameter, a PathInput).
    constants: dict[str, Any] = field(default_factory=dict)
    #: Shown in the panel: every argument passed something the canvas did not
    #: say, and why.
    notes: list[str] = field(default_factory=list)


def node_wiring(db, node_id: str) -> NodeWiring:
    """The function and input bindings of the ``plot_`` node ``node_id``."""
    from scistack_gui.domain.edge_resolver import (
        BINDING_PATHINPUT,
        BINDING_PARAMETER,
        BINDING_VARIABLE,
        resolve_function_edges,
    )
    from scistack_gui.domain.edge_view import effective_edges, run_scope
    from scistack_gui.project import registry
    from scistack_gui.stores import pipeline_store

    function = node_function(db, node_id)
    view = effective_edges(db, run_scope(db, node_id), caller=f"plot_custom({node_id})")

    resolved = resolve_function_edges(
        fn_node_ids={node_id},
        manual_edges=view.wiring_list,
        manual_nodes=view.manual_nodes,
        existing_node_labels={},
    )
    bindings = dict(resolved.bindings)
    history_constants: dict[str, Any] = {}
    if not bindings:
        # A node that has run with record=True draws its inputs from history
        # rather than from drawn edges: take the one target THIS node runs.
        from scistack_gui.services.execution_service import derive_target_for_node

        targets = derive_target_for_node(db, node_id)
        if targets:
            target = targets[0]
            bindings = dict(target.get("bindings") or {})
            if not bindings:
                bindings = {
                    p: {"kind": BINDING_VARIABLE, "ref": t}
                    for p, t in (target.get("input_types") or {}).items()
                    if t
                }
            history_constants = dict(target.get("constants") or {})
            logger.info(
                "[plot] custom %s: no drawn input edges; wiring from history %s",
                node_id,
                {p: b.get("ref") for p, b in bindings.items()},
            )

    wiring = NodeWiring(node_id=node_id, function=function)
    parameters: dict[str, str] = {}
    for param, binding in bindings.items():
        kind, ref = binding.get("kind"), binding.get("ref")
        if kind == BINDING_VARIABLE:
            refs = list(ref) if isinstance(ref, (list, tuple)) else [ref]
            if len(refs) != 1:
                wiring.notes.append(
                    f"{param} is fed by {len(refs)} variables; the saved plot's look opens on "
                    f"the first, {refs[0]}."
                )
            if binding.get("columns"):
                wiring.notes.append(
                    f"{param}: the column selection on its edge is not applied in Plot "
                    f"Studio; the whole variable is passed."
                )
            wiring.variables[param] = str(refs[0])
        elif kind == BINDING_PARAMETER:
            parameters[param] = str(ref)
        elif kind == BINDING_PATHINPUT:
            wiring.constants[param] = None
            wiring.notes.append(
                f"{param}: fed by the PathInput {ref!r}, which Plot Studio does not "
                f"resolve; passed None."
            )

    if parameters:
        from scistack_gui.services.execution_service import _infer_wired_constants

        values = _infer_wired_constants(
            parameters,
            pipeline_store.get_pending_constants(db),
            registry.get_parameters_registry(),
            log_context=f"plot_custom '{function}'",
        )
        for param in parameters:
            options = values.get(param) or (
                [history_constants[param]] if param in history_constants else []
            )
            if not options:
                wiring.constants[param] = None
                wiring.notes.append(f"{param}: its Parameter has no value yet; passed None.")
                continue
            wiring.constants[param] = options[0]
            if len(options) > 1:
                wiring.notes.append(
                    f"{param}: its Parameter has {len(options)} values; Plot Studio draws "
                    f"the first ({options[0]!r})."
                )

    logger.info(
        "[plot] custom node %s (%s): variables %s, constants %s, %d note(s)",
        node_id,
        function,
        wiring.variables,
        sorted(wiring.constants),
        len(wiring.notes),
    )
    return wiring


def refuse_custom(spec_payload: dict) -> None:
    """Raise :class:`CustomPlotError` for a spec drawn by a function taking
    ``ax`` (a plot saved before they were retired)."""
    if not is_custom(spec_payload):
        return
    from scistackplot import PlotSpec, compile_spec

    custom = compile_spec(PlotSpec.from_dict(spec_payload)).custom
    raise CustomPlotError(RETIRED.format(function=custom.function or "This plot's function"))


def node_function(db, node_id: str) -> str:
    """The function the node ``node_id`` runs. Refuses anything that is not a
    ``plot_`` node."""
    from scidb import function_role

    from scistack_gui.domain.edge_view import effective_edges, run_scope

    view = effective_edges(db, run_scope(db, node_id), caller=f"plot_node({node_id})")
    meta = view.manual_nodes.get(node_id) or view.manual_nodes.get(strip_placement(node_id))
    parsed = parse_fn_node_id(node_id)
    if meta is not None:
        if meta.get("type") != "functionNode":
            raise CustomPlotError(f"Node {node_id} is a {meta.get('type')}, not a plot_ function.")
        function = meta["label"]
    elif parsed is not None:
        function = parsed[0]
    else:
        raise CustomPlotError(
            f"Node {node_id} is not a function node this GUI recognises. Refresh the canvas "
            f"and open Plot Studio from the plot_ node again."
        )
    if function_role(function) != "plot":
        raise CustomPlotError(
            f"{function} is not a plot_ function: Plot Studio draws a node with your own "
            f"function only when its name starts with 'plot_'."
        )
    return function


def drawable_function(db, node_id: str) -> "tuple[str, Any]":
    """``(name, function)`` of a ``plot_`` node Plot Studio can show, or the
    reason it cannot."""
    from scistack_gui.project import registry
    from scistack_gui.project.plot_types import needs_ax

    function = node_function(db, node_id)
    resolved = registry.resolve_function(function)
    if resolved.language == "matlab":
        raise CustomPlotError(
            f"{function} is a MATLAB function, which Plot Studio cannot draw. Run the node "
            f"and open the file it saves."
        )
    if resolved.fn is None:
        raise CustomPlotError(resolved.reason or f"{function} was not found in this project's code.")
    if needs_ax(resolved.fn):
        raise CustomPlotError(RETIRED.format(function=function))
    return function, resolved.fn


def describe_function(db, node_id: str, *, refresh: bool = False) -> dict:
    """What Plot Studio opens a ``plot_`` node as: ``{"node_figure": ...}``
    for the viewer, or a full ``plot_service.describe`` reply for a node that
    runs a saved plot's generated function."""
    from scistack_gui.runtime.db import db_connection
    from scistack_gui.services import node_figure_service
    from scistack_gui.services.endpoint_node_service import owner_of_function
    from scistack_gui.stores.pipeline_store import resolve_node_redirect

    with db_connection("plot_describe_function", needed=True):
        # The canvas may still name a node by the id it had before its first Run.
        node_id = resolve_node_redirect(db, node_id)
        function = node_function(db, node_id)
        if owner_of_function("plot", function) is not None:
            instance = _seed_instance(db, node_wiring(db, node_id), refresh=refresh)
            if instance is not None:
                return instance
        function, fn = drawable_function(db, node_id)
    return {"eligible": True, "node_figure": node_figure_service.describe(node_id, function, fn)}


def _seed_instance(db, wiring: NodeWiring, *, refresh: bool) -> "dict | None":
    """Opening an INSTANCE of a saved plot's generated function: Plot Studio
    opens on the node's variable with the saved plot's shared look and the
    node's wired text (``plot_instance_service.open_instance``). The reply's
    ``plot_instance`` names the node (re-saving targets it, plan F4) and the
    read-only fields (D9). None for any other plot_ function."""
    from scistack_gui.services import plot_instance_service, plot_service

    if not wiring.variables:
        return None
    variable = next(iter(wiring.variables.values()))
    opened = plot_instance_service.open_instance(
        db, wiring.node_id, wiring.function, variable, wiring.constants
    )
    if opened is None:
        return None
    described = plot_service._describe(db, variable, refresh=refresh, csv_path=None)
    if not described.get("eligible"):
        return described
    return {**described, "spec": opened["spec"], "plot_instance": {**opened, "notes": [*opened["notes"], *wiring.notes]}}


def is_custom(spec_payload: dict | None) -> bool:
    """Whether a request's spec is drawn by a ``plot_`` function: its lead
    layer's plot type (``CompiledSpec.custom``, the owner the renderers read).
    A payload that does not parse is not custom; the built-in path reports
    why."""
    if not spec_payload or not spec_payload.get("layers"):
        return False
    from scistackplot import PlotSpec, compile_spec

    try:
        return compile_spec(PlotSpec.from_dict(spec_payload)).custom is not None
    except Exception:
        logger.debug("[plot] is_custom: payload does not parse", exc_info=True)
        return False
