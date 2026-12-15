"""
Plot Studio opened on a ``plot_`` node: the GUI half of custom plot kinds.

The figure is drawn by the user's own ``plot_`` function
(``scistackplot.export.custom`` owns every rule about calling it). This module only
adapts the canvas to it:

* :func:`node_wiring` reads the node's input edges through the same owners a
  run uses (``edge_view.effective_edges`` + ``edge_resolver``), so Plot Studio
  can never bind an input differently from the canvas;
* :func:`build_call` turns that wiring plus the loaded tables into a
  ``scistackplot.CustomCall``;
* :func:`describe_function`, :func:`resolve_figures`, :func:`capabilities_for`
  and :func:`resolve_for_save` are the Plot Studio entry points for a spec
  whose kind is ``custom``. ``plot_service`` routes to them.

The edges are read again on every request (``CustomPlot.node`` names the
node), so a node rewired while Plot Studio is open draws its new inputs.
See ``.claude/plan-custom-plot-kinds.md`` and docs/claude/custom-plot-kinds.md.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace
from typing import Any

from scistack_gui.ids import parse_fn_node_id, strip_placement

logger = logging.getLogger(__name__)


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
    from scidb import function_role

    from scistack_gui.stores import pipeline_store

    from scistack_gui.project import registry
    from scistack_gui.domain.edge_resolver import (
        BINDING_PATHINPUT,
        BINDING_PARAMETER,
        BINDING_VARIABLE,
        resolve_function_edges,
    )
    from scistack_gui.domain.edge_view import effective_edges, run_scope

    view = effective_edges(db, run_scope(db, node_id), caller=f"plot_custom({node_id})")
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
                raise CustomPlotError(
                    f"{function}: input {param!r} is fed by {len(refs)} variables "
                    f"({', '.join(map(str, refs))}). Plot Studio draws one variable per "
                    f"input; connect a single variable."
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


def custom_layer(spec):
    """The layer a plot type draws (the lead layer, ``CompiledSpec.custom``'s
    owner), or None. Its slots are the function's data parameters."""
    from scistackplot.model.compiled import lead_layer

    layer = lead_layer(spec)
    return layer if layer is not None and layer.custom is not None else None


def build_call(db, source, spec, *, wiring: NodeWiring | None = None):
    """``(CustomCall, notes)`` for a custom ``spec``.

    A **plot type** (a ``plot_`` function taking ``ax``) binds its data
    parameters from the custom layer's slots, like any figure
    (.claude/plan-plot-types-first-class.md). A **figure-level** ``plot_``
    function still reads its node's edges.

    Runs inside the caller's database hold: it reads edges and loads tables.
    """
    from scistack_gui.project import plot_types

    layer = custom_layer(spec)
    if layer is None or not layer.custom.function:
        raise CustomPlotError("This plot names no plot type.")
    found, fn, note = plot_types.find(layer.custom.function)
    if fn is not None:
        return _plot_type_call(source, spec, found, fn, [note] if note else [])
    return _node_call(db, source, spec, wiring=wiring)


def _plot_type_call(source, spec, name: str, fn, notes: list[str]):
    """The call for a plot type: its data parameters from the custom layer's
    slots, each variable's own table from the source (scistackplot narrows
    each to its slot's variant, ``export.custom.slot_for``)."""
    from scistackplot import CustomCall, inspect_function

    signature = inspect_function(fn, name=name)
    slots = signature.data_params
    if not slots:
        raise CustomPlotError(
            f"{name} has no data parameter (one without a default) to draw; add one, "
            f"e.g. def {name.rsplit('.', 1)[-1]}(y, ax): ..."
        )
    layer = custom_layer(spec)
    variables = {p: layer.slots[p].variable for p in slots if p in layer.slots and layer.slots[p].variable}
    unfilled = [p for p in slots if p not in variables]
    if unfilled:
        # Not refused here: the report must still reach the panel, because it
        # carries the slot pickers that fill them. `custom.prepare` refuses
        # the figure itself, naming the slots.
        logger.info("[plot] plot type %s: slot(s) %s not chosen yet", name, unfilled)
    tables = {}
    for param, variable in variables.items():
        if param == slots[0] and spec.factor_variables:
            # Grouping variables join onto the plotted measure: the factors a
            # role can name are its.
            tables[param] = source.get_table([variable], factor_variables=list(spec.factor_variables))
        else:
            tables[param] = source.get_table([variable])
    if name != layer.custom.function:
        layer.custom.function = name  # found under its new name; drawn with it
    logger.info(
        "[plot] plot type %s: slots %s, options %s%s",
        name, variables, layer.custom.options or "defaults",
        f" ({notes[0]})" if notes else "",
    )
    call = CustomCall(fn=fn, inputs=tables, variables=variables, signature=signature)
    return call, notes


def _node_call(db, source, spec, *, wiring: NodeWiring | None = None):
    """The call for a figure-level ``plot_`` function, from its node's edges."""
    from scistackplot import CustomCall, inspect_function

    from scistack_gui.project import registry

    custom = custom_layer(spec).custom
    if not custom.node:
        raise CustomPlotError(
            f"The plot type {custom.function!r} was not found in this project or "
            f"its libraries. Choose another plot type for this layer."
        )
    wiring = wiring or node_wiring(db, custom.node)
    if wiring.function != custom.function:
        raise CustomPlotError(
            f"The node {custom.node} now runs {wiring.function}, but this plot was "
            f"drawn by {custom.function}. Open Plot Studio from that node again."
        )
    try:
        fn = registry.get_function(wiring.function)
    except KeyError as exc:
        raise CustomPlotError(str(exc)) from exc

    signature = inspect_function(fn)
    notes = list(wiring.notes)
    constants = dict(wiring.constants)
    supplied = set(wiring.variables) | set(constants) | {"ax", "context"}
    for param in signature.parameters:
        if param not in supplied and param not in signature.optional:
            # The output path of a plot_ endpoint is never an edge in the GUI
            # (scidb takes it as a PathOutput input); Plot Studio writes the
            # file itself. Passed None, and said so.
            constants[param] = None
            notes.append(f"{param}: not wired on the canvas; passed None.")

    tables = {}
    for param, variable in wiring.variables.items():
        tables[param] = source.get_table([variable])
    call = CustomCall(
        fn=fn,
        inputs=tables,
        variables=dict(wiring.variables),
        constants=constants,
        signature=signature,
    )
    if spec.factor_variables and call.variable_params:
        primary = call.primary
        tables[primary] = source.get_table(
            [wiring.variables[primary]], factor_variables=list(spec.factor_variables)
        )
    return call, notes


def _load(db, spec_payload: dict, *, label: str):
    """``(source, spec, call, notes)``, holding the database only for the load
    (the same narrow hold as ``plot_service._load``)."""
    from scistack_gui.runtime.db import db_connection
    from scistack_gui.services import plot_service

    with db_connection(label, needed=True):
        source = plot_service.get_source(db)
        spec = source.spec_in_use(plot_service._spec_from_payload(spec_payload))
        call, notes = build_call(db, source, spec)
    return source, spec, call, notes


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def describe_function(db, node_id: str, *, refresh: bool = False) -> dict:
    """Everything the panel needs to open on a ``plot_`` node.

    The same shape as ``plot_service.describe`` for the LAYOUT input (so the
    variant rows, groupings and pickers work unchanged), with the spec, the
    capability report and ``plot_node`` describing the function.
    """
    from scistackplot import CustomPlot, custom_capabilities

    from scistack_gui.runtime.db import db_connection
    from scistack_gui.services import plot_service

    with db_connection("plot_describe_function", needed=True):
        source = plot_service.get_source(db, refresh=refresh)
        wiring = node_wiring(db, node_id)
        instance = _seed_instance(db, wiring, refresh=refresh)
    if instance is not None:
        return instance
    with db_connection("plot_describe_function", needed=True):
        seeded = _seed_plot_type(db, wiring, refresh=refresh)
    if seeded is not None:
        if seeded.get("eligible") and seeded.get("spec"):
            # Outside the hold: the report loads its own tables.
            seeded["capabilities"] = capabilities_for(db, seeded["spec"])
        return seeded
    with db_connection("plot_describe_function", needed=True):
        if not wiring.variables:
            raise CustomPlotError(
                f"{wiring.function} has no variable input wired. Connect a variable to "
                f"one of its inputs on the canvas, then open Plot Studio again."
            )
        probe = _custom_spec(
            None, wiring.function, wiring.variables, CustomPlot(function=wiring.function, node=node_id)
        )
        call, notes = build_call(db, source, probe, wiring=wiring)
        primary_variable = call.variables[call.primary]
        described = plot_service._describe(db, primary_variable, refresh=False, csv_path=None)

    if not described.get("eligible"):
        return {**described, "plot_node": _plot_node(wiring, call, notes)}
    spec = _custom_spec(
        described["spec"],
        wiring.function,
        call.variables,
        CustomPlot(function=wiring.function, as_table=True, node=node_id),
    )
    caps = custom_capabilities(spec, call)
    logger.info(
        "[plot] describe_function(%s): %s, layout input %s (%s), %s-level, reason=%s",
        node_id,
        wiring.function,
        call.primary,
        primary_variable,
        caps["custom"]["level"],
        caps["custom"]["reason"],
    )
    return {
        **described,
        "spec": spec.to_dict(),
        "capabilities": caps,
        "plot_node": _plot_node(wiring, call, notes),
    }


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
    return {**described, "spec": opened["spec"], "plot_instance": opened}


def _seed_plot_type(db, wiring: NodeWiring, *, refresh: bool) -> "dict | None":
    """Opening a plot TYPE's node: Plot Studio opens on the variable wired to
    its first data slot, with the type selected and the other slots filled
    from the edges. A starting point, not a binding: nothing names the node
    (.claude/plan-plot-types-first-class.md). None for a figure-level function."""
    from scistackplot import CustomPlot, inspect_function

    from scistack_gui.project import plot_types
    from scistack_gui.services import plot_service

    found, fn, _note = plot_types.find(wiring.function)
    if fn is None:
        return None
    signature = inspect_function(fn, name=found)
    slots = signature.data_params
    first = wiring.variables.get(slots[0]) if slots else None
    if first is None:
        raise CustomPlotError(
            f"{found} has no variable wired to its first input {slots[0]!r}" if slots
            else f"{found} has no data parameter."
        )
    described = plot_service._describe(db, first, refresh=refresh, csv_path=None)
    if not described.get("eligible"):
        return described
    filled = {p: v for p, v in wiring.variables.items() if p in slots}
    spec = _custom_spec(described["spec"], found, filled, CustomPlot(function=found))
    logger.info(
        "[plot] describe_function(%s): plot type %s opened on %s, slots %s",
        wiring.node_id, found, first, filled,
    )
    return {**described, "spec": spec.to_dict(), "capabilities": None}


def _custom_spec(opened: "dict | None", name: str, variables: dict, custom):
    """A plot of ONE custom layer named *name*, its slots the function's data
    parameters (*variables*: ``{param: variable}``), over the whole-plot
    settings *opened* (a ``default_spec`` dict for the layout variable), or
    none."""
    from scistackplot import Layer, PlotKind, PlotSpec, Slot

    layer = Layer(name.rsplit(".", 1)[-1], PlotKind.CUSTOM, {p: Slot(v) for p, v in variables.items()}, custom=custom)
    if opened is None:
        return PlotSpec(layers=[layer])
    return replace(PlotSpec.from_dict(opened), layers=[layer])


def _plot_node(wiring: NodeWiring, call, notes: list[str]) -> dict:
    return {
        "node_id": wiring.node_id,
        "function": wiring.function,
        "level": call.signature.level,
        "inputs": dict(call.variables),
        "layout_input": call.primary if call.variable_params else None,
        "notes": list(notes),
    }


def capabilities_for(db, spec_payload: dict) -> dict:
    from scistackplot import custom_capabilities

    from scistack_gui.project.plot_types import plot_type_signatures

    _, spec, call, notes = _load(db, spec_payload, label="plot_capabilities")
    caps = custom_capabilities(spec, call, plot_types=plot_type_signatures())
    caps["custom"]["slots"] = _slot_choices(db, call)
    caps["custom"]["notes"] = notes
    return caps


def _preview_size(spec, preview: dict | None) -> tuple[float | None, float | None, str]:
    """``(width_in, height_in, mode)`` to draw the preview at: the pane's size
    in pane mode (1 pt = 1 px, ``plot_service.PREVIEW_PX_PER_IN``), else the
    spec's own."""
    from scistack_gui.services.plot_service import PREVIEW_PX_PER_IN

    preview = preview or {}
    if preview.get("mode") == "pane" and preview.get("width_px") and preview.get("height_px"):
        return (
            float(preview["width_px"]) / PREVIEW_PX_PER_IN,
            float(preview["height_px"]) / PREVIEW_PX_PER_IN,
            "pane",
        )
    return None, None, "export"


def _figure_entry(figure, index: int, preview: dict | None) -> dict:
    from scistackplot import custom_preview

    width_in, height_in, mode = _preview_size(figure.spec, preview)
    payload = custom_preview(figure, width_in=width_in, height_in=height_in)
    style = figure.spec.style
    payload["meta"] = {
        "preview": {
            "mode": mode,
            "width_in": round(width_in if width_in else style.width, 2),
            "height_in": round(height_in if height_in else style.height, 2),
        },
    }
    return {
        "index": index,
        "key": figure.to_dict()["figure_key"],
        "label": figure.figure_label,
        # No plotly layout: the panel draws `custom_preview` instead.
        "figure": None,
        "custom_preview": payload,
        "row_count": figure.row_count,
        "downsampled_from": figure.downsampled_from,
    }


def resolve_figures(
    db,
    spec_payload: dict,
    *,
    max_points: int | None = None,
    figure_index: int | None = None,
    preview: dict | None = None,
) -> dict:
    """``plot_service.resolve_figures`` for a custom spec. The function is
    called while the preview is drawn, outside the database hold."""
    from scistackplot import (
        MAX_TRANSPORT_POINTS,
        CustomFunctionError,
        RoleError,
        resolve_custom,
        resolve_custom_one,
    )

    from scistack_gui.services.plot_service import _invalid_spec

    budget = MAX_TRANSPORT_POINTS if max_points is None else max_points
    try:
        _, spec, call, notes = _load(db, spec_payload, label="plot_resolve")
    except CustomPlotError as exc:
        return _invalid_spec(exc)
    try:
        if figure_index is not None:
            figure, labels, index = resolve_custom_one(spec, call, figure_index, max_points=budget)
            selected = [(index, figure)]
        else:
            figures = resolve_custom(spec, call, max_points=budget)
            labels = [f.figure_label for f in figures]
            selected = list(enumerate(figures))
            index = 0
        rendered = [_figure_entry(figure, position, preview) for position, figure in selected]
    except (RoleError, CustomFunctionError) as exc:
        result = _invalid_spec(exc)
        result["notes"] = notes
        return result
    logger.info(
        "[plot] resolved custom %s: figure %d of %d (%s-level, %d call(s), %.3fs in the function)",
        custom_layer(spec).custom.function,
        index,
        len(labels),
        call.signature.level,
        sum(f[1].custom.calls for f in selected),
        sum(f[1].custom.seconds for f in selected),
    )
    return {
        "ok": True,
        "error": None,
        "figures": rendered,
        "figure_labels": labels,
        "figure_count": len(labels),
        "figure_index": index,
        "notes": list(notes),
    }


def resolve_for_save(db, spec_payload: dict, *, figure_index: int | None, narrate: bool, on_figure):
    """``(spec, figures)`` for ``plot_service.save_figure``. ``write_figure``
    draws a custom figure with its function (``scistackplot.export.custom.draw``)."""
    from scistackplot import resolve_custom, resolve_custom_one

    _, spec, call, _notes = _load(db, spec_payload, label="plot_save_start")
    if figure_index is None:
        return spec, list(
            resolve_custom(spec, call, narrate=narrate, on_figure=on_figure)
        )
    if on_figure is not None:
        on_figure(1, 1, None)
    figure, _labels, _position = resolve_custom_one(spec, call, figure_index, narrate=narrate)
    return spec, [figure]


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


def _slot_choices(db, call) -> list[dict]:
    """The Data group's picker for each data slot after the first: the slot,
    the variable it holds, and the variables it may hold (the ones the
    plotted measure can be joined with, ``ScidbSource.joinable_with``)."""
    from scistack_gui.services import plot_service

    signature = call.signature
    if not signature.is_plot_type or len(signature.data_params) < 2:
        return []
    first = call.variables.get(signature.data_params[0])
    try:
        joinable = list(plot_service.get_source(db).joinable_with(first)) if first else []
    except Exception:  # the source cannot say: offer what is wired
        logger.info("[plot] slot choices: joinable_with(%s) failed", first, exc_info=True)
        joinable = []
    choices = []
    for param in signature.data_params[1:]:
        current = call.variables.get(param)
        options = sorted({*(_name(v) for v in joinable), *([current] if current else [])})
        choices.append({"param": param, "variable": current, "choices": options})
    return choices


def _name(entry) -> str:
    return entry.get("name") if isinstance(entry, dict) else str(entry)


def generate_code(db, spec_payload: dict, *, function_name=None, path_template=None):
    """The ``EndpointCode`` for a plot type's figure
    (``scistackplotdb.generate_plot_type_endpoint``): the endpoint embeds the
    spec and calls the type through ``scistackplot.render``. A figure-level
    ``plot_`` function is refused: it already is the pipeline step."""
    from scistackplotdb import PlotTypeExportError, generate_plot_type_endpoint

    _, spec, call, _notes = _load(db, spec_payload, label="plot_export")
    signature = call.signature
    if not signature.is_plot_type:
        raise ValueError(
            "This figure is drawn by your own plot_ function, which is already in the "
            "pipeline: there is no code to export."
        )
    module = getattr(call.fn, "__module__", None)
    import_from = module if module and not module.startswith(("<", "__main__")) else None
    try:
        code = generate_plot_type_endpoint(
            spec,
            {call.variables[p]: call.inputs[p] for p in call.variable_params},
            import_from=import_from,
            function_name=function_name,
            path_template=path_template,
        )
    except PlotTypeExportError as exc:
        raise ValueError(str(exc)) from exc
    logger.info(
        "[plot] export of plot type %s: %s (import from %s)",
        custom_layer(spec).custom.function, code.function_name, import_from or "not importable",
    )
    return code


def save_data(db, spec_payload: dict, path: str) -> dict:
    """Save data for a plot type's figure: one CSV per data slot, holding
    what the type received (``scistackplot.plot_type_data``). ``path`` is a
    file (its stem names the files) or a folder."""
    from pathlib import Path

    from scistackplot import RoleError, plot_type_data

    try:
        _, spec, call, _notes = _load(db, spec_payload, label="plot_save_data")
        data = plot_type_data(spec, call)
    except (RoleError, CustomPlotError) as exc:
        return {"ok": False, "error": str(exc), "files": []}
    target = Path(path)
    directory = target if target.is_dir() else target.parent
    function = custom_layer(spec).custom.function
    stem = function.rsplit(".", 1)[-1] if target.is_dir() else target.stem
    directory.mkdir(parents=True, exist_ok=True)
    files = []
    for param, frame in data.items():
        variable = call.variables.get(param, param)
        out = directory / f"{stem}_{param}.csv" if len(data) > 1 else (
            directory / f"{stem}.csv"
        )
        frame.to_csv(out, index=False)
        files.append(str(out))
        logger.info("[plot] saved %s's %s (%s) data: %d row(s) to %s",
                    function, param, variable, len(frame), out)
    return {
        "ok": True,
        "error": None,
        "files": files,
        "directory": str(directory),
        "rows": sum(len(f) for f in data.values()),
        "columns": sorted({c for f in data.values() for c in f.columns}),
    }


def generate_pipeline_code(db, spec_payload: dict, *, function_name=None, path_template=None):
    """A plot type's figure as ONE variable-agnostic pipeline function
    (``scistackplotdb.generate_figure_endpoint``, plan D7): each data slot is
    an input, and the type is imported at module level. Raises
    ``scistackplotdb.AgnosticExportError`` for what it cannot draw yet."""
    from scistackplotdb import generate_figure_endpoint

    _, spec, call, _notes = _load(db, spec_payload, label="plot_pipeline_code")
    signature = call.signature
    if not signature.is_plot_type:
        raise ValueError(
            "This figure is drawn by your own plot_ function, which is already in the "
            "pipeline: there is no code to export."
        )
    module = getattr(call.fn, "__module__", None)
    import_from = module if module and not module.startswith(("<", "__main__")) else None
    tables = {call.variables[p]: call.inputs[p] for p in call.variable_params}
    first = signature.data_params[0]
    return generate_figure_endpoint(
        spec,
        tables[call.variables[first]],
        input_variable=call.variables[first],
        function_name=function_name,
        path_template=path_template,
        tables=tables,
        import_from=import_from,
        first_slot=first,
    )
