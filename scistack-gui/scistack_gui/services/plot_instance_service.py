"""
Plot instances on the canvas (plan ``.claude/plan-plot-canvas-display-text.md``,
stage 3).

One saved plot = ONE generated function (``endpoint_node_service``'s block).
It can be placed as many **instances** as needed: each is a function node with
its own input edges, its own Parameter edges for the text
(``scistackplot.CANVAS_TEXT_FIELDS``) and its own **name** — the
``PathOutput``'s name, stated beside the template (``pathOutputNames``) — which
is the figure's identity (``scidb.model.figure_identity``).

* :func:`name_instance` gives a node the next free name of its function
  (``my_thing``, ``my_thing_2``, ...; ``figure_identity.next_instance_name``).
  Placing a new node and copying one (``scope_service._clone_nodes``, used by
  canvas paste and :func:`duplicate_instance`) both call it.
* :func:`open_instance` is what Plot Studio shows for an instance: the saved
  plot's shared look, fitted onto the node's variable, with the node's wired
  text merged in and named read-only.

Everything is logged under ``[endpoint-node]``.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def function_of(node_id: str) -> str:
    """The function a function node runs, from its id (``fn__{fn}__{suffix}``)."""
    from scistack_gui.ids import FN_ID_PREFIX, strip_placement

    bare = str(strip_placement(node_id))
    body = bare[len(FN_ID_PREFIX):] if bare.startswith(FN_ID_PREFIX) else bare
    return body.rsplit("__", 1)[0] if "__" in body else body


def instance_names(db, function_name: str, *, exclude: "str | None" = None) -> set[str]:
    """Every output name the instances of *function_name* use, on every canvas
    (a node with no stated name uses the function's default)."""
    from scidb.model.figure_identity import default_output_name

    from scistack_gui.ids import fn_nodes_prefix, strip_placement
    from scistack_gui.stores import pipeline_store

    prefix = fn_nodes_prefix(function_name)
    skip = str(strip_placement(exclude)) if exclude else None
    taken: set[str] = set()
    for key, config in pipeline_store.get_node_configs(db).items():
        bare = str(key).split("::", 1)[0]
        if not bare.startswith(prefix) or bare == skip:
            continue
        names = config.get("pathOutputNames") or {}
        for param in config.get("pathOutputs") or {}:
            taken.add(names.get(param) or default_output_name(function_name))
    return taken


def name_instance(db, node_id: str, function_name: "str | None" = None) -> dict[str, str]:
    """Give *node_id* the next free output name(s) of its function and state
    them. Returns ``{param: name}`` (empty for a node with no output path)."""
    from scidb.model.figure_identity import default_output_name, next_instance_name
    from scidb.provenance.intent import normalize_pathoutput_inputs

    from scistack_gui.stores import intent_store, pipeline_store

    fn = function_name or function_of(node_id)
    config = pipeline_store.get_node_config(db, node_id) or {}
    templates = normalize_pathoutput_inputs(config.get("pathOutputs"))
    if not templates:
        return {}
    current = config.get("pathOutputNames") or {}
    taken = instance_names(db, fn, exclude=node_id)
    names: dict[str, str] = {}
    for param in templates:
        names[param] = next_instance_name(current.get(param) or default_output_name(fn), taken)
        taken.add(names[param])
    intent_store.set_pathoutput_inputs(db, node_id, templates, names=names)
    logger.info(
        "[endpoint-node] %s (%s): instance name(s) %s (taken by other instances: %s)",
        node_id, fn, names, sorted(taken - set(names.values())),
    )
    return names


def duplicate_instance(db, node_id: str, scope: str) -> dict:
    """Plot Studio's **Duplicate**: copy the instance (``_clone_nodes``, the one
    copy owner), keep its input edges, and give the copy the next free name.

    Returns ``{"node_id": new id, "names": {param: name}}``.
    """
    from scistack_gui import ids
    from scistack_gui.services import layout_service
    from scistack_gui.services.endpoint_node_service import _canvas_nodes
    from scistack_gui.services.scope_service import _clone_nodes
    from scistack_gui.stores import layout as layout_store

    positions = layout_store.read_layout(scope).get("positions") or {}
    here = positions.get(node_id) or positions.get(str(ids.strip_placement(node_id))) or {}
    anchor = (float(here.get("x", 0.0)) + 40.0, float(here.get("y", 0.0)) + 140.0)
    mapping, _n, _e = _clone_nodes(db, scope, [node_id], scope, anchor=anchor, name_instances=True)
    new_id = mapping.get(node_id) or mapping.get(str(ids.strip_placement(node_id)))
    if new_id is None:
        raise ValueError(f"Node {node_id} could not be copied.")
    # The copy keeps its inputs: the same edge into each handle.
    _found, edges, _every = _canvas_nodes(db, scope)
    bare = ids.strip_placement(node_id)
    kept = 0
    for edge in edges:
        if ids.strip_placement(edge.get("target", "")) != bare or not edge.get("targetHandle"):
            continue
        layout_service.put_edge(
            db, ids.new_manual_edge_id(), edge["source"], new_id,
            edge.get("sourceHandle"), edge["targetHandle"],
        )
        kept += 1
    layout_service._notify_dag_updated("plot_instance_service.duplicate_instance")
    names = (_node_names(db, new_id))
    logger.info(
        "[endpoint-node] duplicated %s as %s on %r: %d input edge(s) kept, names %s",
        node_id, new_id, scope, kept, names,
    )
    return {"node_id": new_id, "names": names}


def _node_names(db, node_id: str) -> dict:
    from scistack_gui.stores import pipeline_store

    return dict((pipeline_store.get_node_config(db, node_id) or {}).get("pathOutputNames") or {})


def wired_text(constants: "dict[str, Any]") -> dict[str, Any]:
    """The canvas text fields a node's Parameter edges set (D9)."""
    from scistackplot import CANVAS_TEXT_FIELDS

    return {f: constants[f] for f in CANVAS_TEXT_FIELDS if constants.get(f) is not None}


def open_instance(db, node_id: str, function_name: str, variable: str, constants: dict):
    """What Plot Studio opens on for an instance of a saved plot's generated
    function, or None when *function_name* is not one.

    The saved plot's shared look (``scistackplot.make_template``) fitted onto
    the node's *variable* (``apply_preset``, the fitting owner), with the
    node's wired text (``constants``) merged in, so the preview matches the
    node's file. ``read_only`` names the fields set on the canvas (D9).
    """
    from scistackplot import PlotSpec, apply_preset, make_template

    from scistack_gui.services import plot_service
    from scistack_gui.services.endpoint_node_service import owner_of_function
    from scistack_gui.services.saved_plot_service import open_plot

    plot_id = owner_of_function("plot", function_name)
    if plot_id is None:
        return None
    saved = open_plot(db, plot_id)
    saved_spec = PlotSpec.from_dict(saved["plot"]["spec"])
    source = plot_service.get_source(db)
    table = source.get_table([variable])
    fitted = apply_preset(
        make_template(saved_spec), PlotSpec(measures=[variable]), table=table,
        name=f"{function_name} on {variable}",
    )
    spec = fitted.spec
    text = wired_text(constants)
    if text:
        from dataclasses import replace

        spec = replace(spec, style=replace(spec.style, **text))
    logger.info(
        "[endpoint-node] open %s (%s) in Plot Studio: saved plot %s on %s; fields from "
        "the canvas %s; %d fitting note(s)",
        node_id, function_name, plot_id, variable, sorted(text), len(fitted.notes),
    )
    return {
        "plot_id": plot_id,
        "spec": spec.to_dict(),
        "node_id": node_id,
        "names": _node_names(db, node_id),
        "read_only": sorted(text),
        "notes": [str(n) for n in fitted.notes],
    }


def rebase_save(db, node_id: str, variable: str, name: str, spec: dict, plot_id: "str | None"):
    """A save from Plot Studio opened on an instance edits the SHARED look of
    the saved plot the instance runs, never a new plot for the node's variable.

    Returns ``(variable, name, spec, plot_id)`` for ``saved_plot_service.save``:
    the saved plot's own variable and name, and the panel's look rebased onto
    the saved plot's data (``apply_preset``). Text the canvas sets on this node
    (D9) is not baked into the look: the saved plot keeps its own. Unchanged
    when the node does not run a saved plot's generated function.
    """
    from dataclasses import replace

    from scistackplot import PlotSpec, apply_preset, make_template
    from scistackplotdb import load_saved_plot

    from scistack_gui.services.custom_plot_service import node_wiring
    from scistack_gui.services.endpoint_node_service import owner_of_function

    owner = owner_of_function("plot", function_of(node_id))
    if owner is None:
        return variable, name, spec, plot_id
    saved = load_saved_plot(db, owner)
    wired = wired_text(node_wiring(db, node_id).constants)
    look = make_template(PlotSpec.from_dict(spec))
    for field in wired:
        (look.get("style") or {}).pop(field, None)
    rebased = apply_preset(look, saved.spec, name=f"re-save from {node_id}").spec
    if wired:
        rebased = replace(
            rebased,
            style=replace(rebased.style, **{f: getattr(saved.spec.style, f) for f in wired}),
        )
    logger.info(
        "[endpoint-node] re-save from instance %s: look rebased onto saved plot %s (%s / %r); "
        "canvas-set fields kept out of the look: %s",
        node_id, owner, saved.info.variable, saved.info.name, sorted(wired),
    )
    return saved.info.variable, saved.info.name, rebased.to_dict(), owner
