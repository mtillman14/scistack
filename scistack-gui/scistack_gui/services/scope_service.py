"""
Scope service — nested-pipeline operations shared by both protocol adapters.

Wraps pipeline_store's scope/use CRUD with layout-side effects (positions
live in the JSON file per scope) and computes pipeline-node data (document
interface = ports) for the graph endpoint. Store-level ValueErrors (cycle,
root guards, unknown ids, duplicate names) pass through for the adapters to
map to protocol errors.
"""

from __future__ import annotations

import logging
import time

from scifor.failures import ActionableError

from scistack_gui.domain import ports
from scistack_gui.ids import in_handle, out_handle

logger = logging.getLogger(__name__)

#: Where extract places input/output nodes around the moved nodes.
PORT_NODE_MARGIN = 220.0
PORT_NODE_SPACING = 100.0


def list_pipelines() -> dict:
    """All scopes + all use edges — the sidebar / breadcrumb data."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    db = get_db()
    return {
        "pipelines": ps.list_pipelines(db),
        "uses": ps.get_pipeline_uses(db),
    }


def create_pipeline(name: str) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    pipeline_id = ps.create_pipeline(get_db(), name)
    return {"ok": True, "pipeline_id": pipeline_id, "name": name}


def rename_pipeline(pipeline_id: str, name: str) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.rename_pipeline(get_db(), pipeline_id, name)
    return {"ok": True}


def hide_pipeline(pipeline_id: str) -> dict:
    """Hide a scope (store guards apply). Positions are left intact —
    never delete data; unhide_pipeline fully restores it."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.hide_pipeline(get_db(), pipeline_id)
    return {"ok": True}


def unhide_pipeline(pipeline_id: str) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.unhide_pipeline(get_db(), pipeline_id)
    return {"ok": True}


def list_hidden_pipelines() -> dict:
    """Hidden pipelines — the restore panel's data."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    return {"pipelines": ps.list_hidden_pipelines(get_db())}


def list_hypotheses() -> dict:
    """Every top-level pipeline, open or closed: the tab strip's, the
    Pipelines list's and the start screen's data."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    db = get_db()
    from scistack_gui.services import key_scope_service

    hypotheses = ps.list_hypotheses(db)
    stated = key_scope_service.all_stated(db)
    for hyp in hypotheses:
        # The tab's key scope (`task = ROM`); {} when it has none.
        hyp["key_scope"] = stated.get(hyp["pipeline_id"], {})
    return {
        "hypotheses": hypotheses,
        "key_scope_choices": key_scope_service.choices(db),
        "new_project": is_new_project(db, hypotheses),
    }


def create_hypothesis(name: str) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    pipeline_id = ps.create_hypothesis(get_db(), name)
    return {"ok": True, "pipeline_id": pipeline_id, "name": name}


def update_hypothesis(
    pipeline_id: str,
    research_question: str | None = None,
    hypothesis_statement: str | None = None,
    evidence_for: list | None = None,
    evidence_against: list | None = None,
    key_scope: dict | None = None,
) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    if key_scope is not None:
        # scidb owns the rule and the store; its refusal (a ValueError) is
        # the handler's 400 with the reason.
        from scidb import set_key_scope

        stored = set_key_scope(pipeline_id, key_scope, db=get_db())
        logger.info("[key_scope] %s set to %s", pipeline_id, stored)
    ps.update_hypothesis(
        get_db(),
        pipeline_id,
        research_question=research_question,
        hypothesis_statement=hypothesis_statement,
        evidence_for=evidence_for,
        evidence_against=evidence_against,
    )
    return {"ok": True}


def set_pipeline_open(pipeline_id: str, is_open: bool, source: str = "api") -> dict:
    """Open or close a top-level pipeline's tab (``pipeline_store.set_open``)."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.set_open(get_db(), pipeline_id, is_open, source)
    return {"ok": True}


def is_new_project(db, hypotheses: "list[dict]") -> bool:
    """Whether nobody has done anything here yet: the one pipeline is ``main``
    under its first name, with no step placed and no run or variable recorded.
    The start screen shows then (user decision D2, plan-pipelines-list.md)."""
    from scistack_gui.ids import ROOT_SCOPE
    from scistack_gui.stores import pipeline_store as ps

    if [(h["pipeline_id"], h["name"]) for h in hypotheses] != [(ROOT_SCOPE, ROOT_SCOPE)]:
        return False
    if len(ps.list_all_pipelines(db)) > 1 or ps.get_manual_nodes(db):
        return False
    from scidb.provenance.run_summary import run_summaries

    from scidb.provenance.query import current_record_counts

    return not run_summaries(db._duck, limit=1) and not current_record_counts(db._duck)


def add_pipeline_use(
    parent_pipeline_id: str,
    child_pipeline_id: str,
    binding: dict | None = None,
    x: float = 0.0,
    y: float = 0.0,
) -> dict:
    """Place a pipeline node on a parent canvas (use row + node + position).

    Placing a LIBRARY pipeline also declares the Parameters / PathInputs the
    project lacks, by itself (E7, ``library_service.on_placed``, the one
    path: there is no second "declare" click to forget)."""
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db
    from scistack_gui.services.library_service import on_placed

    use_id = ps.add_pipeline_use(
        get_db(), parent_pipeline_id, child_pipeline_id, binding
    )
    layout_store.write_node_position(use_id, x, y, pipeline_id=parent_pipeline_id)
    declared = on_placed(get_db(), child_pipeline_id)
    return {"ok": True, "use_id": use_id, "declared": declared}


def remove_pipeline_use(use_id: str) -> dict:
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.remove_pipeline_use(get_db(), use_id)
    layout_store.drop_node_positions(use_id)
    return {"ok": True}


def update_use_binding(use_id: str, binding: dict) -> dict:
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    ps.update_use_binding(get_db(), use_id, binding)
    return {"ok": True}


class SubmoduleSelectionError(ActionableError, ValueError):
    """A selection can't become a submodule. A refusal whose message says what
    to select instead, so the journal files it as a setup problem."""


class PortError(ActionableError, ValueError):
    """A port can't be created, renamed or moved as asked."""


def _selection_owner(selected: set, pipeline_id: str):
    """``owner_of(edge end)``: the selected node an edge end names, else None.
    An edge may name a selected node by its bare or its placed spelling; a
    spelling placed on another canvas is a copy there, not this node."""
    from scistack_gui import ids

    by_bare = {ids.strip_placement(n): n for n in selected}

    def owner_of(end: str) -> "str | None":
        if end in selected:
            return end
        parsed = ids.parse_placement_id(end)
        if parsed is not None and parsed[1] != pipeline_id:
            return None
        return by_bare.get(ids.strip_placement(end))

    return owner_of


def extract_to_submodule(pipeline_id: str, node_ids: list[str], name: str) -> dict:
    """Turn nodes selected on ``pipeline_id``'s canvas into a new submodule.

    A MOVE: the nodes leave the parent canvas, replaced by one placement at the
    selection's centroid. Each connection crossing the boundary is rewritten
    into an inner edge and an outer edge through a port
    (``domain.ports``, ``docs/claude/submodule-ports.md``), so both canvases
    only ever store edges with both ends on them. Reading through the ports
    gives back the original connection, so nothing about what ran or what is
    current changes.

    The selection's sources and sinks (data nodes nothing feeds, or that feed
    nothing) stay on this canvas, wired to the new ports
    (:func:`domain.ports.split_selection`, GitHub #22), and so does a glue
    node unless it sits between two nodes that move (2026-11-19).

    A crossing edge hidden on this canvas is left as it is: it binds nothing,
    and redrawing it restores it. A selection a path leaves and re-enters is
    refused (:func:`domain.ports.find_reentry`).
    """
    from scistack_gui import ids
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.stores import intent_store
    from scistack_gui.runtime.db import get_db
    from scistack_gui.domain.edge_resolver import node_id_to_var_label
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.domain.scope_filter import node_scope

    db = get_db()
    node_id_set = set(node_ids)
    if not node_id_set:
        raise ValueError("select at least one node to extract")

    view = effective_edges(db, pipeline_id, caller="extract_to_submodule")
    manual_nodes = view.manual_nodes
    positions_by_scope = layout_store.read_positions_by_scope()
    for nid in node_id_set:
        scope = node_scope(nid, manual_nodes, positions_by_scope)
        if scope != pipeline_id:
            raise ValueError(f"node '{nid}' is not on pipeline '{pipeline_id}'")

    def is_here(end: str) -> bool:
        return node_scope(end, manual_nodes, positions_by_scope) == pipeline_id

    def label_of(end: str) -> str:
        meta = manual_nodes.get(end) or manual_nodes.get(ids.strip_placement(end)) or {}
        return meta.get("label") or ids.strip_placement(end)

    def var_label_of(end: str) -> "str | None":
        # A glue node's id starts var__, but its port is named after what feeds it.
        meta = manual_nodes.get(end) or manual_nodes.get(ids.strip_placement(end))
        if meta is not None and meta.get("type") != "variableNode":
            return None
        return node_id_to_var_label(end, {}, manual_nodes)

    # An edge naming a removed node is drawn on no canvas (React Flow drops
    # it), but node_scope places any id it does not know on the root canvas,
    # so it read as "here" and became a phantom port named after the dead id
    # (scistack-debug.log 2026-12-08 12:31:38, port
    # `param__delsys_sampling_frequency__xd3lim`). Leave it where it is.
    gone = ps.removed_node_ids(
        db, {end for e in view.drawn_list for end in (e.get("source"), e.get("target")) if end}
    )
    on_removed = [
        e for e in view.drawn_list if e.get("source") in gone or e.get("target") in gone
    ]
    if on_removed:
        logger.warning(
            "[scope_service] extract_to_submodule: %d stored edge(s) name a removed "
            "node and are left out (no port is made for them): %s",
            len(on_removed),
            [(e.get("id"), e.get("source"), e.get("target"), e.get("targetHandle")) for e in on_removed],
        )
    here = [
        e for e in view.drawn_list
        if e not in on_removed
        and is_here(e.get("source") or "")
        and is_here(e.get("target") or "")
    ]

    # Sources and sinks stay on this canvas, wired to new ports (GitHub #22).
    split = ports.split_selection(
        node_id_set, here, manual_nodes, _selection_owner(node_id_set, pipeline_id)
    )
    if not split.moved:
        logger.warning(
            "[scope_service] extract_to_submodule refused: every selected node on "
            "'%s' stays outside: sources %s, sinks %s, glue %s",
            pipeline_id, split.sources, split.sinks, split.glue,
        )
        raise SubmoduleSelectionError(
            "Can't make a submodule from this selection: it holds only inputs "
            "(nothing feeds them), end results (they feed nothing) and glue nodes "
            "next to them, and those stay on this canvas. Select the steps "
            "between them too."
        )
    if split.sources or split.sinks or split.glue:
        logger.info(
            "[scope_service] extract_to_submodule: kept outside as sources %s / "
            "sinks %s / glue %s (a glue moves only between two moved nodes); "
            "%d node(s) move",
            [label_of(n) for n in split.sources],
            [label_of(n) for n in split.sinks],
            # Two glues can share a label (one function, two nodes): show ids.
            [f"{label_of(n)} ({n})" for n in split.glue],
            len(split.moved),
        )
    node_id_set = split.moved
    owner_of = _selection_owner(node_id_set, pipeline_id)

    def is_moved(end: str) -> bool:
        return owner_of(end) is not None

    crossing = [e for e in here if is_moved(e["source"]) != is_moved(e["target"])]

    reentry = ports.find_reentry(crossing, here, is_moved)
    if reentry is not None:
        path = " -> ".join(label_of(n) for n in reentry)
        logger.warning(
            "[scope_service] extract_to_submodule refused: %d selected node(s) on "
            "'%s', a path leaves and re-enters the selection: %s",
            len(node_id_set), pipeline_id, path,
        )
        raise SubmoduleSelectionError(
            f"Can't make a submodule from this selection: {path} leaves the "
            "selection and comes back into it. Select the nodes in between too, "
            "or leave out the node it returns to."
        )

    planned = ports.plan_boundary(
        crossing,
        is_moved,
        var_label_of,
        label_of,
        lambda end: ports.is_glue(end, manual_nodes),
    )

    # Centroid of the selection's CURRENT positions, for the placed node.
    parent_positions = positions_by_scope.get(pipeline_id, {})
    selected_positions = [parent_positions[n] for n in node_id_set if n in parent_positions]
    cx = sum(p["x"] for p in selected_positions) / len(selected_positions) if selected_positions else 0.0
    cy = sum(p["y"] for p in selected_positions) / len(selected_positions) if selected_positions else 0.0
    min_x = min((p["x"] for p in selected_positions), default=0.0)
    max_x = max((p["x"] for p in selected_positions), default=0.0)
    min_y = min((p["y"] for p in selected_positions), default=0.0)

    # One transaction: a failure partway must not leave nodes half-moved. A call
    # that raises records no undo step (history.recording), so anything it had
    # already written could never be undone.
    n_rewritten = 0
    try:
        with ps.transaction(db, "extract_to_submodule"):
            new_pid = ps.create_pipeline(db, name)
            use_id = add_pipeline_use(pipeline_id, new_pid, None, cx, cy)["use_id"]

            rows = {ports.INPUT_PORT_NODE: 0, ports.OUTPUT_PORT_NODE: 0}
            for port in planned:
                is_input = port.direction == ports.INPUT_PORT_NODE
                order = rows[port.direction]
                rows[port.direction] += 1
                port_id = ids.new_manual_node_id(port.direction, port.name)
                layout_store.write_manual_node(
                    port_id,
                    min_x - PORT_NODE_MARGIN if is_input else max_x + PORT_NODE_MARGIN,
                    min_y + order * PORT_NODE_SPACING,
                    port.direction,
                    port.name,
                    pipeline_id=new_pid,
                )

                outer_written: set[tuple] = set()
                for e in port.edges:
                    inner = {"id": ids.new_manual_edge_id()}
                    if is_input:
                        inner.update(source=port_id, target=e["target"])
                        if e.get("targetHandle"):
                            inner["targetHandle"] = e["targetHandle"]
                        outer = {
                            "source": e["source"],
                            "target": use_id,
                            "sourceHandle": e.get("sourceHandle"),
                            "targetHandle": in_handle(port.name),
                        }
                    else:
                        inner.update(source=e["source"], target=port_id)
                        if e.get("sourceHandle"):
                            inner["sourceHandle"] = e["sourceHandle"]
                        outer = {
                            "source": use_id,
                            "target": e["target"],
                            "sourceHandle": out_handle(port.name),
                            "targetHandle": e.get("targetHandle"),
                        }
                    ps.delete_manual_edge(db, e["id"])
                    # Fan-out: a source feeding several inner nodes is one port
                    # and one outer edge; an output feeding several outer nodes
                    # is one port and one inner edge.
                    side = (outer["source"], outer["target"], outer["targetHandle"])
                    inner_side = (inner["source"], inner["target"], inner.get("targetHandle"))
                    if inner_side not in outer_written:
                        outer_written.add(inner_side)
                        ps.write_manual_edge(db, inner)
                    if side not in outer_written:
                        outer_written.add(side)
                        ps.write_manual_edge(db, {"id": ids.new_manual_edge_id(), **outer})
                    n_rewritten += 1

            for nid in node_id_set:
                layout_store.move_node_to_canvas(db, nid, pipeline_id, new_pid)
            # A line the user removed between two moved nodes stays removed
            # inside (GitHub #22 session log, 2026-11-18).
            moved_hides = intent_store.move_edge_hides(db, pipeline_id, new_pid, is_moved)
    except Exception as exc:
        logger.warning(
            "[scope_service] extract_to_submodule: rolled back, nothing moved "
            "(%d node(s) from '%s', name=%r): %s: %s",
            len(node_id_set), pipeline_id, name, type(exc).__name__, exc,
        )
        raise

    logger.info(
        "[scope_service] extract_to_submodule: %d node(s) from '%s' -> new "
        "pipeline '%s' (%s), %d port(s) %s, %d crossing edge(s) rewritten, "
        "%d removed line(s) kept removed inside",
        len(node_id_set), pipeline_id, name, new_pid, len(planned),
        [(p.direction, p.name) for p in planned], n_rewritten, len(moved_hides),
    )
    return {"ok": True, "pipeline_id": new_pid, "use_id": use_id}


def is_hypothesis(db, pipeline_id: str) -> bool:
    """Whether this canvas is a hypothesis tab: a top-level pipeline that nothing
    places. Every hypothesis is equal: ``main`` is only the default one.

    The one owner of "top-level or submodule?". The graph reply carries what
    follows from it (``accepts_ports``, ``whole_pipeline``), so no reader
    compares a scope id with ``main``.
    """
    from scistack_gui.stores import pipeline_store as ps

    return pipeline_id in {h["pipeline_id"] for h in ps.list_hypotheses(db)}


def accepts_ports(db, pipeline_id: str) -> bool:
    """Whether input/output nodes may be added to this canvas: only a submodule.

    A port on a hypothesis could never connect. ``check_new_port`` enforces
    this and the graph reply carries it, so the canvas shows its "Add
    input/output port" buttons from the same answer.
    """
    return not is_hypothesis(db, pipeline_id)


def check_new_port(db, node_type: str, label: str, pipeline_id: str) -> None:
    """Refuse a port on a canvas nothing can place, or a duplicate name.

    One rule for ``put_layout`` (the user inserting a node); extract names its
    own ports through ``ports.unique_port_name``.
    """
    from scistack_gui.stores import pipeline_store as ps

    if not accepts_ports(db, pipeline_id):
        logger.info(
            "[scope_service] check_new_port: refused %s %r on '%s': a hypothesis "
            "takes no ports",
            node_type, label, pipeline_id,
        )
        raise PortError(
            "Input and output nodes belong inside a submodule. This canvas is a "
            "top-level pipeline, which nothing places, so its ports could never connect."
        )
    from scistack_gui.domain.visibility import Visibility

    manual_nodes = ps.get_manual_nodes(db)
    existing = ports.ports_of_scope(
        pipeline_id, manual_nodes, Visibility.load(db, manual_nodes).hidden_node_ids(pipeline_id)
    )
    direction = "inputs" if node_type == ports.INPUT_PORT_NODE else "outputs"
    if label in existing[direction]:
        raise PortError(
            f"This submodule already has an {direction[:-1]} port named '{label}'. "
            "Choose another name."
        )


def rename_port(node_id: str, name: str) -> dict:
    """Rename an input/output node, and the outer edges on every placement
    that connect to its port. Wiring and identity don't change."""
    from scistack_gui.runtime.db import get_db
    from scistack_gui.stores import pipeline_store as ps

    db = get_db()
    name = name.strip()
    meta = ps.get_manual_nodes(db).get(node_id)
    if meta is None or meta.get("type") not in ports.PORT_NODE_TYPES:
        raise PortError(f"'{node_id}' is not an input or output node.")
    if not name:
        raise PortError("A port needs a name.")
    if name == meta["label"]:
        return {"ok": True}
    check_new_port(db, meta["type"], name, meta["pipeline_id"])

    is_input = meta["type"] == ports.INPUT_PORT_NODE
    old_handle = in_handle(meta["label"]) if is_input else out_handle(meta["label"])
    new_handle = in_handle(name) if is_input else out_handle(name)
    placements = {
        u["use_id"]
        for u in ps.get_pipeline_uses(db)
        if u["child_pipeline_id"] == meta["pipeline_id"]
    }
    field_end, field_handle = (
        ("target", "targetHandle") if is_input else ("source", "sourceHandle")
    )
    n_edges = 0
    with ps.transaction(db, "rename_port"):
        ps.write_manual_node(db, node_id, meta["type"], name, meta["pipeline_id"])
        for edge in ps.get_manual_edges(db):
            if edge.get(field_end) in placements and edge.get(field_handle) == old_handle:
                ps.write_manual_edge(db, {**edge, field_handle: new_handle})
                n_edges += 1
    logger.info(
        "[scope_service] rename_port: %s '%s' -> '%s' on '%s' (%d outer edge(s))",
        meta["type"], meta["label"], name, meta["pipeline_id"], n_edges,
    )
    _notify_scope_changed("rename_port")
    return {"ok": True}


def set_port_default(node_id: str, value=None, clear: bool = False) -> dict:
    """Set or clear the default of an input node: the value its port feeds
    while no placement connects anything to it. Part of the submodule's
    definition, so every placement shares it. Set by a person only, never by
    a run (docs/claude/defaults-and-port-defaults.md)."""
    import json

    from scistack_gui.domain.edge_view import port_targets
    from scistack_gui.runtime.db import get_db
    from scistack_gui.stores import pipeline_store as ps

    db = get_db()
    meta = ps.get_manual_nodes(db).get(node_id)
    if meta is None or meta.get("type") != ports.INPUT_PORT_NODE:
        raise PortError(f"'{node_id}' is not an input node. Only an input port has a default.")
    config = ps.get_node_config(db, node_id)
    had, old = ports.port_default(config)
    if clear:
        new_config = ports.with_port_default(config)
    else:
        try:
            json.dumps(value)
        except (TypeError, ValueError) as exc:
            raise PortError(f"A default must be a plain value (number, text, list, table): {exc}") from exc
        targets = port_targets(db, node_id, caller=f"set_port_default({node_id})")
        reason = ports.default_target_reason(targets, ps.get_manual_nodes(db))
        if reason is not None:
            logger.info(
                "[scope_service] set_port_default %s refused: %s (targets %s)",
                node_id, reason, targets,
            )
            raise PortError(f"Port '{meta['label']}' can't have a default: {reason}.")
        new_config = ports.with_port_default(config, value)
    ps.update_node_config(db, node_id, new_config)
    logger.info(
        "[scope_service] set_port_default %s.%s: %s -> %s",
        meta.get("pipeline_id"), meta.get("label"),
        repr(old) if had else "(none)",
        "(none)" if clear else repr(value),
    )
    _notify_scope_changed("set_port_default")
    return {"ok": True, "has_default": not clear, "default": None if clear else value}


def port_default_info(node_id: str) -> dict:
    """What an input node's sidebar panel shows (read only): its default,
    what its port feeds right now, and values a person may promote to the
    default. Suggestions never set anything: only :func:`set_port_default`
    writes (docs/claude/defaults-and-port-defaults.md, "How a default gets set").

    ``feeding.source``: ``connected`` (a placement connects the port; one
    wiring, so any placement counts), ``default``, ``open`` or ``nothing``
    (the port feeds no argument yet). ``suggestions``: ``[{value, source,
    arguments, invocations}]`` with source ``connected`` (the connected
    Parameter's values), ``history`` (values recorded for the arguments it
    feeds, from scidb's ``function_variant_configs``; ports never reached
    identity, so this includes runs from before an extract) or ``signature``
    (the function's own default)."""
    from scistack_gui.domain.edge_view import effective_edges, port_targets
    from scistack_gui.ids import IN_HANDLE_PREFIX, handle_name, strip_placement
    from scistack_gui.runtime.db import get_db
    from scistack_gui.stores import pipeline_store as ps

    db = get_db()
    manual_nodes = ps.get_manual_nodes(db)
    meta = manual_nodes.get(node_id)
    if meta is None or meta.get("type") != ports.INPUT_PORT_NODE:
        raise PortError(f"'{node_id}' is not an input node.")
    has_default, default = ports.port_default(ps.get_node_config(db, node_id))
    targets = port_targets(db, node_id, caller=f"port_default_info({node_id})")
    arguments = []  # (bare target id, function label, argument)
    for target, handle in targets:
        argument = handle_name(handle, IN_HANDLE_PREFIX) if handle else None
        bare = str(strip_placement(target))
        label = (manual_nodes.get(target) or manual_nodes.get(bare) or {}).get("label") or bare
        if argument:
            arguments.append((bare, label, argument))

    view = effective_edges(db, None, caller=f"port_default_info({node_id})")
    wiring = view.port_wiring
    sources = _connected_sources(view, {(b, a) for b, _l, a in arguments})
    if not arguments:
        feeding = {"source": "nothing"}
    elif sources:
        feeding = {"source": "connected", "from": sorted({manual_nodes.get(s, {}).get("label") or s
                                                          for s in sources})}
    elif wiring is not None and any(
        (b, a) in wiring.defaulted_inputs for b, _l, a in arguments
    ):
        used = next(wiring.defaulted_inputs[(b, a)] for b, _l, a in arguments
                    if (b, a) in wiring.defaulted_inputs)
        feeding = {"source": "default", "port": used.port, "own": used.port_id == node_id}
    else:
        feeding = {"source": "open"}

    suggestions = _port_default_suggestions(db, arguments, sources, manual_nodes)
    out = {
        "node_id": node_id,
        "name": meta.get("label"),
        "pipeline_id": meta.get("pipeline_id"),
        "has_default": has_default,
        "default": default,
        "feeding": feeding,
        "arguments": [{"node_id": b, "function": label, "argument": a} for b, label, a in arguments],
        "suggestions": suggestions,
        "illegal_reason": ports.default_target_reason(targets, manual_nodes),
    }
    logger.debug(
        "[ports] port_default_info %s.%s: feeding %s, %d suggestion(s) (%s)",
        meta.get("pipeline_id"), meta.get("label"), feeding["source"], len(suggestions),
        ", ".join(f"{k} {sum(1 for x in suggestions if x['source'] == k)}"
                  for k in ("connected", "history", "signature")),
    )
    return out


def _connected_sources(view, arguments: "set[tuple[str, str]]") -> set[str]:
    """Source node ids of the resolved connections that reach *arguments*
    (``{(bare target id, argument)}``) through a port."""
    from scistack_gui.ids import IN_HANDLE_PREFIX, handle_name, strip_placement

    if view.port_wiring is None:
        return set()
    return {
        w.edge.get("source") or ""
        for w in view.port_wiring.wires
        if w.traced
        and (str(strip_placement(w.edge.get("target") or "")),
             handle_name(w.edge.get("targetHandle"), IN_HANDLE_PREFIX)) in arguments
    }


def _port_default_suggestions(db, arguments, sources, manual_nodes) -> list[dict]:
    """See :func:`port_default_info`. Deduplicated per source by the value's
    recorded spelling (``constant_value_repr``), so a dict value is fine."""
    from scidb.provenance.graph import constant_value_repr
    from scidb.provenance.query import function_variant_configs

    from scistack_gui.ids import PARAM_ID_PREFIX, strip_placement
    from scistack_gui.project import registry

    found: dict[tuple[str, str], dict] = {}

    def add(source: str, value, argument: str, invocations: "int | None" = None) -> None:
        try:
            key = (source, constant_value_repr(value))
        except Exception:  # an unrepresentable value is no suggestion
            return
        row = found.setdefault(key, {"value": value, "source": source, "arguments": [],
                                     "invocations": None})
        if argument not in row["arguments"]:
            row["arguments"].append(argument)
        if invocations is not None:
            row["invocations"] = (row["invocations"] or 0) + invocations

    params = registry.get_parameters_registry()
    for source in sorted(sources):
        meta = manual_nodes.get(source) or manual_nodes.get(str(strip_placement(source))) or {}
        if meta.get("type") != "parameterNode" and not str(source).startswith(PARAM_ID_PREFIX):
            continue
        name = meta.get("label") or str(source)[len(PARAM_ID_PREFIX):]
        p = params.get(name)
        for value in list(p.values) if p is not None else []:
            for _b, _l, argument in arguments:
                add("connected", value, argument)

    for _bare, label, argument in arguments:
        try:
            configs = function_variant_configs(db._duck, label)
        except Exception:  # a suggestion must never break the panel
            logger.warning("[ports] history for %s.%s unreadable", label, argument, exc_info=True)
            configs = []
        for config in configs:
            constants = config.get("constants") or {}
            if argument in constants:
                add("history", constants[argument], argument, len(config.get("invocation_ids") or ()))

    for _bare, label, argument in arguments:
        for a in registry.function_arguments(label) or []:
            if a.name == argument and a.has_default:
                add("signature", a.default, argument)
    order = {"connected": 0, "history": 1, "signature": 2}
    return sorted(found.values(), key=lambda r: (order[r["source"]], -(r["invocations"] or 0),
                                                 constant_value_repr(r["value"])))


def _notify_scope_changed(source: str) -> None:
    from scistack_gui.services.layout_service import _notify_dag_updated

    _notify_dag_updated(source)


#: A drawn node's size, for "does the pasted one cover it".
_NODE_W, _NODE_H = 200.0, 90.0


def _canvas_nodes(db, pipeline_id: str) -> list[dict]:
    """``[{id, type, label, x, y}]`` of what *pipeline_id* draws now; x and y
    None for a node with no saved position (the frontend lays it out)."""
    from scistack_gui import ids
    from scistack_gui.services.pipeline_service import get_pipeline_graph
    from scistack_gui.stores import layout as layout_store

    nodes = get_pipeline_graph(db, pipeline_id, run_states=False)["nodes"]
    saved = layout_store.read_positions_by_scope().get(pipeline_id, {})
    out = []
    for n in nodes:
        bare = ids.strip_placement(n["id"])
        pos = saved.get(n["id"]) or saved.get(bare) or saved.get(ids.placement_id(bare, pipeline_id))
        out.append({
            "id": n["id"], "type": n["type"], "label": (n.get("data") or {}).get("label") or "",
            "x": pos["x"] if pos else None, "y": pos["y"] if pos else None,
        })
    return out


def _clear_of(present: list[dict], copied: list, translation: "tuple[float, float]"):
    """*translation*, or the one that puts the copy below everything on the
    canvas when it would cover a node there. The copy keeps its own layout."""
    dx, dy = translation
    there = [(n["x"], n["y"]) for n in present if n["x"] is not None]
    covers = any(
        abs(x + dx - a) < _NODE_W and abs(y + dy - b) < _NODE_H for x, y in copied for a, b in there
    )
    if not covers:
        return translation
    below = max(b for _, b in there) + 2 * _NODE_H
    logger.info("[scope_service] paste: moved below the canvas's nodes (y=%s), clear of them", below)
    return dx, below - min(y for _, y in copied)


def _reconnect(db, boundary: list, old_to_new: dict, present: list[dict]) -> dict:
    """Connect a pasted node to the node of the same kind and name already on
    the target tab, for each input whose source was left out of the copy.
    Eight wires from ``runConfig`` had to be redrawn by hand although the
    5x STS tab already had it (2026-12-24).

    ``{"reconnected": [...], "unconnected": [...]}``, each ``{source, target}``
    by name. Two such nodes, or none, is left to the user. *present* is empty
    for a paste on the same tab: reconnecting there would only make exact
    duplicates."""
    from scistack_gui import ids
    from scistack_gui.stores import pipeline_store as ps

    named: dict[tuple, list[str]] = {}
    for n in present:
        named.setdefault((n["type"], n["label"]), []).append(n["id"])
    out: dict[str, list] = {"reconnected": [], "unconnected": []}
    for b in boundary:
        found = named.get((b.source_type, b.source_label), [])
        kind = "reconnected" if len(found) == 1 and b.source_label else "unconnected"
        if kind == "reconnected":
            ps.write_manual_edge(db, {
                "id": ids.new_manual_edge_id(),
                "source": found[0],
                "target": old_to_new[b.target],
                "sourceHandle": b.source_handle,
                "targetHandle": b.target_handle,
            })
        out[kind].append({"source": b.source_label, "target": old_to_new[b.target]})
    return out


def _clone_nodes(
    db,
    source_pid: str,
    node_ids: "list[str] | None",
    target_pid: str,
    anchor: "tuple[float, float] | None" = None,
    name_instances: bool = False,
    paste: "dict | None" = None,
) -> "tuple[dict[str, str], int, int]":
    """Copy a set of ``source_pid``'s nodes (``node_ids=None`` means every
    node in the scope) into ``target_pid`` with fresh ids. Shared by
    ``duplicate_pipeline`` (whole scope, fixed +40/+40 offset from each
    node's own original position) and ``paste_nodes`` (an explicit
    selection, translated so its bounding box's top-left lands at
    ``anchor`` instead).

    Includes already-executed ("graduated") DB-derived nodes too, now that
    graduation is scope-aware (placement-qualified ids — see
    ids.placement_id and plan-placement-qualified-node-
    ids.md): a fresh manual copy of a graduated node safely graduates to
    its OWN independent placement in the new scope, rather than colliding
    with and stealing the original's.

    What's copied is the per-node GUI config (schemaSelection/schemaLevel/
    runOptions, and eventually whereFilters) and the wiring, since each
    copy gets its own node_id — copying those verbatim is what makes the
    copy compute IDENTICALLY to the original until the user changes
    something (at which point scidb naturally creates an independent
    variant, no special handling needed). Function/variable-type identity
    stays shared for free (a fresh node with the same label just resolves
    against the same real function/DB table); PathInput/Sweep nodes are
    shared by name by default too — copying the node (same name
    reference) is exactly the desired "shared ground truth" behavior.

    Submodule placements (pipelineNode) get a fresh use_id pointing at the
    SAME child_pipeline_id — the shared submodule itself is never
    duplicated, since factoring something out as a submodule is precisely
    what makes it reusable across hypotheses.

    An edge with either endpoint OUTSIDE the copied set is dropped (only
    possible for an explicit partial selection — a whole-scope copy has no
    such edges by construction, since every node is included). ``paste``, when
    given, is filled with what became of the ones into the copy
    (:func:`_reconnect`) and with where the copy landed.

    One owner for the copy itself: ``services.canvas_snapshot`` (capture,
    then apply), which export/import also use, so a duplicate and an
    exported-then-imported pipeline cannot copy different things. What is
    left here is what only a same-database copy needs: the anchor rule and
    the source-side placement step below.

    Returns ``(old_id -> new_id map, nodes copied, edges copied)``.
    """
    from scistack_gui import ids
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.services import canvas_snapshot

    snap = canvas_snapshot.capture(db, [source_pid], node_ids)
    # Read before the copy exists: a build graduates pasted nodes to new ids.
    present = _canvas_nodes(db, target_pid) if anchor is not None else []

    # anchor=None (duplicate_pipeline): keep each node's own position,
    # offset by a fixed amount. anchor=(x, y) (paste_nodes): translate the
    # WHOLE selection so its bounding-box top-left lands there, preserving
    # the copied nodes' relative layout to one another.
    if anchor is None:
        translation = (40.0, 40.0)
    else:
        real = [(n.x, n.y) for n in snap.nodes if n.has_position]
        min_x = min((x for x, _ in real), default=0.0)
        min_y = min((y for _, y in real), default=0.0)
        translation = (anchor[0] - min_x, anchor[1] - min_y)
        translation = _clear_of(present, real, translation)

    old_to_new = canvas_snapshot.apply(
        db, snap, {source_pid: target_pid}, translation=translation
    )

    # A node drawn from history may be a BARE canonical id relying on the
    # implicit root default (never explicitly placed anywhere) rather than an
    # explicit placement. Once the fresh copy independently graduates to its
    # OWN placement in target_pid on the next graph build, a bare id's "no
    # placement anywhere" fallback and a "moved away to another scope" state
    # become indistinguishable from position data alone
    # (domain.scope_filter._resolve_in_scope can't tell "copied" from
    # "relocated") — the source's implicit default would silently disappear
    # from its own canvas. Affirm the source's own explicit placement now,
    # before that ambiguity can arise.
    unpositioned_solidified = 0
    for n in snap.nodes:
        if n.manual or ids.parse_placement_id(n.node_id) is not None:
            continue
        solidified_id = ids.placement_id(n.node_id, source_pid)
        if n.has_position:
            solidify_pos = {"x": n.x, "y": n.y}
        else:
            # No saved position ever existed — the frontend
            # (frontend/src/layout.ts) auto-arranges such nodes via dagre on
            # every load. Writing a REAL saved position is still required
            # (the only way to record "this canonical node is explicitly
            # claimed by `source_pid`") but it must not be one shared
            # fallback for every node solidified here — the frontend treats
            # any saved position as authoritative, so identical coordinates
            # collapse every such node onto one point. Spread them out.
            solidify_pos = {
                "x": unpositioned_solidified * 60.0,
                "y": unpositioned_solidified * 60.0,
            }
            unpositioned_solidified += 1
        logger.info(
            "[_clone_nodes] solidifying %s -> %s at %r (had_real_pos=%s)",
            n.node_id, solidified_id, solidify_pos, n.has_position,
        )
        layout_store.write_node_position(
            solidified_id, solidify_pos["x"], solidify_pos["y"], pipeline_id=source_pid
        )

    if paste is not None:
        paste.update(
            _reconnect(db, snap.boundary, old_to_new, present if source_pid != target_pid else [])
        )
        if anchor is not None:
            paste["position"] = {"x": min_x + translation[0], "y": min_y + translation[1]}

    if name_instances:
        # A copied output-path node is a new INSTANCE: the next free name of
        # its function (plan D8/D10), so the copy is another figure.
        from scistack_gui.ids import FN_ID_PREFIX
        from scistack_gui.services import plot_instance_service

        for new_id in old_to_new.values():
            if str(new_id).startswith(FN_ID_PREFIX):
                plot_instance_service.name_instance(db, new_id)
    n_edges = sum(1 for e in snap.edges if e.source in old_to_new and e.target in old_to_new)
    return old_to_new, len(old_to_new), n_edges


def duplicate_pipeline(pipeline_id: str, new_name: str) -> dict:
    """Fork ``pipeline_id``'s own nodes into a brand-new, independent
    pipeline the user can freely edit (e.g. "gait symmetry" -> "gait
    speed") — see ``_clone_nodes`` for what "fork" means at the node
    level. Unlike a partial paste (``paste_nodes``), a whole-scope copy is
    expected to be immediately self-consistent, so this validates the
    result compiles and rolls back if not.
    """
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    db = get_db()
    new_pid = ps.create_pipeline(db, new_name)
    _old_to_new, n_nodes, n_edges = _clone_nodes(db, pipeline_id, None, new_pid)
    # The submodules on it are shared, not copied; its settings for them are.
    from scistack_gui.stores import intent_store

    intent_store.copy_tab_settings(db, pipeline_id, new_pid)

    # Sanity-check: the copy must compile like any other pipeline. A
    # failure here means something in the copy was inconsistent — clean up
    # rather than leave a broken pipeline in the document.
    from scistack_gui.services.execution_service import (
        _discard_compiled,
        build_backend_pipeline,
    )

    built: dict = {}
    try:
        build_backend_pipeline(db, new_pid, built)
    except Exception as exc:
        # Real delete, not hide: this pipeline never became valid, so there
        # is no user-visible content to preserve.
        ps._hard_delete_pipeline(db, new_pid)
        layout_store.drop_scope_positions(new_pid)
        raise ValueError(f"duplicated pipeline failed to compile: {exc}") from exc
    finally:
        _discard_compiled(built)

    logger.info(
        "[scope_service] duplicate_pipeline: '%s' -> '%s' (%s): %d node(s), "
        "%d edge(s)",
        pipeline_id, new_name, new_pid, n_nodes, n_edges,
    )
    return {"ok": True, "pipeline_id": new_pid}


def duplicate_placement(use_id: str, new_name: str) -> dict:
    """Give one placement its own independent copy of its submodule: the copy
    replaces the submodule on this placement, in place. Its connections stay (the
    copy has the same ports). For changing its steps without changing the
    original's; another tab may connect the shared one differently as it is
    (``domain.ports``: one wiring per tab)."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    db = get_db()
    use = next((u for u in ps.get_pipeline_uses(db) if u["use_id"] == use_id), None)
    if use is None:
        raise ValueError(f"no placement {use_id!r}")
    from scistack_gui.domain.tabs import within_tab_of

    with within_tab_of(db, use["parent_pipeline_id"]):  # this tab's settings are copied
        new_pid = duplicate_pipeline(use["child_pipeline_id"], new_name)["pipeline_id"]
    ps.set_use_child(db, use_id, new_pid, new_name)
    logger.info(
        "[scope_service] duplicate_placement: %s now places '%s' (%s), a copy of %s",
        use_id, new_name, new_pid, use["child_pipeline_id"],
    )
    _notify_scope_changed("duplicate_placement")
    return {"ok": True, "pipeline_id": new_pid, "use_id": use_id}


def paste_nodes(
    source_pipeline_id: str,
    node_ids: list,
    target_pipeline_id: str,
    x: float,
    y: float,
) -> dict:
    """Copy a selection (Cmd/Ctrl+C -> Cmd/Ctrl+V, or the canvas toolbar's
    Copy/Paste buttons) from one scope into another — or the same scope
    twice — via ``_clone_nodes`` at selection granularity (to-do #5).

    Unlike ``duplicate_pipeline``, this does NOT validate that the result
    compiles: a pasted subgraph is expected to often be a dangling
    fragment right after paste, exactly like manually dragging in a few nodes
    one at a time. On another tab, an input from outside the selection is
    connected to the same-named node there (``_reconnect``); the rest are
    returned as ``unconnected``.
    The user re-wires boundaries same as any other partially-wired state
    the GUI already tolerates (matches the project's "reversible, not
    restrictive" stance used for hidden edges/ports).

    Returns the old->new id map so the caller can select the freshly
    pasted nodes.
    """
    from scistack_gui.runtime.db import get_db

    if not node_ids:
        return {"ok": True, "node_id_map": {}}

    db = get_db()
    paste: dict = {}
    old_to_new, n_nodes, n_edges = _clone_nodes(
        db, source_pipeline_id, node_ids, target_pipeline_id,
        anchor=(x, y), name_instances=True, paste=paste,
    )
    logger.info(
        "[scope_service] paste_nodes: %d node(s) from '%s' -> '%s' (%d "
        "internal edge(s) kept; reconnected %s; left unconnected %s)",
        n_nodes, source_pipeline_id, target_pipeline_id, n_edges,
        paste["reconnected"], paste["unconnected"],
    )
    return {"ok": True, "node_id_map": old_to_new, **paste}


def duplicate_hypothesis(pipeline_id: str, new_name: str) -> dict:
    """Duplicate a hypothesis's pipeline AND tag the copy as its own
    hypothesis (see duplicate_pipeline) — used by the tab strip's
    "Duplicate" action so the result shows up as a new tab, e.g. "gait
    symmetry" -> "gait speed"."""
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    result = duplicate_pipeline(pipeline_id, new_name)
    ps.tag_as_hypothesis(get_db(), result["pipeline_id"])
    return result


def pipeline_interface(pipeline_id: str) -> dict:
    """A submodule's ports, in order, from its input/output nodes (the one
    owner: ``domain.ports.ports_of_scope``)."""
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.runtime.db import get_db

    from scistack_gui.domain.visibility import Visibility

    db = get_db()
    manual_nodes = ps.get_manual_nodes(db)
    return ports.ports_of_scope(
        pipeline_id,
        manual_nodes,
        Visibility.load(db, manual_nodes).hidden_node_ids(pipeline_id),
        layout_store.read_positions_by_scope().get(pipeline_id),
    )


def _steps_by_canvas(fn_states: dict, vis) -> dict[str, dict[str, str]]:
    """{canvas: {function node id: run_state}} for the steps not hidden on
    their own canvas (``Visibility.canvas_of_node``, the membership owner)."""
    out: dict[str, dict[str, str]] = {}
    for node_id, state in fn_states.items():
        if vis.node_hidden(node_id):
            continue
        out.setdefault(vis.canvas_of_node(node_id), {})[node_id] = state
    return out


def _steps_inside(child_id: str, by_canvas: dict, children_of: dict, seen=()) -> dict[str, str]:
    """Every step inside *child_id*, through nested placements (a placement
    cycle is refused when placed; *seen* guards anyway)."""
    if child_id in seen:
        logger.warning("[scope_service] placement cycle through %s; stopped", child_id)
        return {}
    seen = (*seen, child_id)
    steps = dict(by_canvas.get(child_id, {}))
    for grandchild in children_of.get(child_id, ()):
        steps.update(_steps_inside(grandchild, by_canvas, children_of, seen))
    return steps


def steps_inside_placements(db, scope_id: str, step_ids, vis) -> set[str]:
    """Which of *step_ids* (function node ids) sit inside a submodule placed
    on *scope_id*, at any depth: exactly the steps whose states
    :func:`build_pipeline_nodes` rolls up into those placements."""
    from scistack_gui.stores import pipeline_store as ps

    if scope_id not in vis.use_parent.values():
        return set()
    children_of = _children_of(ps.get_pipeline_uses(db))
    by_canvas = _steps_by_canvas(dict.fromkeys(step_ids, ""), vis)
    inside: set[str] = set()
    for child_id in children_of.get(scope_id, ()):
        inside |= set(_steps_inside(child_id, by_canvas, children_of))
    return inside


def _children_of(uses: list[dict]) -> dict[str, list[str]]:
    """``{canvas: [submodule placed on it, ...]}``."""
    out: dict[str, list[str]] = {}
    for u in uses:
        out.setdefault(u["parent_pipeline_id"], []).append(u["child_pipeline_id"])
    return out


def submodule_canvases(db, nodes: list, edges: list) -> "tuple[dict, dict]":
    """``({submodule id: (nodes, edges)}, {use id: submodule id})``: what every
    placed submodule's canvas draws, from the build's full graph before it
    narrows to one canvas. Read by ``ports.runnable_routes``.

    Each canvas is ``scope_filter.resolve_scope_view``, the same narrowing a
    user gets by opening the submodule, less the nodes hidden on that canvas
    (a removed port is a hidden input/output node)."""
    from scistack_gui.domain.scope_filter import resolve_scope_view
    from scistack_gui.domain.visibility import Visibility
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps

    all_uses = ps.get_pipeline_uses(db)
    if not all_uses:
        return {}, {}
    manual_nodes = ps.get_manual_nodes(db)
    vis = Visibility.load(db, manual_nodes)
    positions_by_scope = layout_store.read_positions_by_scope()
    child_of_use = {u["use_id"]: u["child_pipeline_id"] for u in all_uses}
    canvases: dict = {}
    for child_id in sorted(set(child_of_use.values())):
        c_nodes, c_edges = resolve_scope_view(
            nodes, edges, child_id, manual_nodes, positions_by_scope
        )
        c_nodes = [n for n in c_nodes if not vis.node_hidden_on(child_id, n["id"])]
        kept = {n["id"] for n in c_nodes}
        c_edges = [
            e for e in c_edges
            # A line into a nested placement ends on a use id, which is not a
            # node in the build's graph (placements are added per canvas).
            if (e["source"] in kept or e["source"] in child_of_use)
            and (e["target"] in kept or e["target"] in child_of_use)
        ]
        canvases[child_id] = (c_nodes, c_edges)
        logger.debug(
            "[scope_service] submodule canvas %s: %d node(s), %d edge(s) for the route trace",
            child_id,
            len(c_nodes),
            len(c_edges),
        )
    return canvases, child_of_use


#: Node types whose label is a function a run is recorded under.
_STEP_NODE_TYPES = ("functionNode", "glueNode")


def pipeline_members(
    db, nodes: list, edges: list, pipeline_id: str, *, manual_nodes: dict, vis, positions_by_scope: dict
) -> "dict | None":
    """``{"canvases", "variables", "functions"}``: what *pipeline_id* contains,
    its own canvas plus every submodule placed on it at any depth
    (``pipeline_store.pipelines_inside``). The left panel's "this pipeline
    only" (docs/claude/left-panel.md).

    *nodes*/*edges* are the build's full graph before it narrows to one
    canvas. Each canvas is ``scope_filter.resolve_scope_view`` less the nodes
    hidden on it, the same narrowing :func:`submodule_canvases` uses, so a
    member is exactly a node the user sees on one of those canvases.
    *manual_nodes*, *vis* (``Visibility``) and *positions_by_scope* are the
    build's own, passed in rather than read again (statement budget,
    tests/test_get_pipeline_statement_budget.py). None,
    logged, if it cannot be worked out: the canvas never fails over it."""
    from scistack_gui.domain.scope_filter import resolve_scope_view
    from scistack_gui.stores import pipeline_store as ps

    t0 = time.perf_counter()
    variables: set[str] = set()
    functions: set[str] = set()
    try:
        canvases = {pipeline_id} | ps.pipelines_inside(db, pipeline_id)
        for canvas in sorted(canvases):
            c_nodes, _ = resolve_scope_view(nodes, edges, canvas, manual_nodes, positions_by_scope)
            for n in c_nodes:
                label = (n.get("data") or {}).get("label")
                if not label or vis.node_hidden_on(canvas, n["id"]):
                    continue
                if n.get("type") == "variableNode":
                    variables.add(label)
                elif n.get("type") in _STEP_NODE_TYPES:
                    functions.add(label)
    except Exception as e:
        logger.warning("[scope_service] pipeline_members %s not computed: %s: %s",
                       pipeline_id, type(e).__name__, e)
        return None
    logger.info(
        "[scope_service] pipeline_members %s: %d canvas(es) %s, %d variable(s), "
        "%d function(s) in %.1f ms",
        pipeline_id, len(canvases), sorted(canvases), len(variables), len(functions),
        (time.perf_counter() - t0) * 1000,
    )
    return {"canvases": canvases, "variables": variables, "functions": functions}


def build_pipeline_nodes(
    db,
    scope_id: str,
    fn_states: "dict | None" = None,
    *,
    canvas_edges=(),
    fn_disconnected: "dict | None" = None,
    inner: "tuple[dict, dict] | None" = None,
    port_wiring=None,
    judged=None,
    drawn_edges=(),
    unchecked=frozenset(),
) -> list[dict]:
    """The pipelineNode entries for one canvas: one per use row on
    ``scope_id``, carrying the child's name, binding, ports and, given the
    build's step states (*fn_states*: ``{function node id: run_state}``), the
    placement's own state rolled up from every step inside
    (``run_state.placement_state``).

    The two badges (GitHub #27):

    - ``open_ports``: this placement's ports with no line in *canvas_edges*
      (what ``scope_id``'s canvas draws), ``ports.open_ports_of_placement``.
      An input port with a default is never open: it feeds its default;

    Port defaults, for the handle labels: ``port_defaults`` (``{port name:
    value}``, the definition) and ``defaults_in_use`` (the names whose
    default actually feeds something, from *port_wiring*, the resolver's
    answer: a port another placement connects is not using its default).
    - ``disconnected_members``: the labels of the steps inside, nested
      placements included, that *fn_disconnected* (``{function node id:
      label}``, every canvas) names, with ``disconnected_severity``
      ``"warning"`` while ``ports.runnable_routes`` over *inner*
      (:func:`submodule_canvases`) finds a route from a start to an output
      port, else ``"error"``.

    *judged* (``submodule_status_service.JudgedSteps``) and *drawn_edges* (the
    build's live edges, every canvas): with them each placement also carries
    its steps, its bar and why it is red (``submodule_status_service.describe``).

    *unchecked*: function node ids whose state this build did not ask for
    (``graph_service._steps_to_check``). One of them inside a placement here is
    a bug in that choice and is logged; the rollup leaves it out.
    """
    from scistack_gui.domain.run_state import placement_state
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps

    uses = ps.get_pipeline_uses(db, scope_id)
    if not uses:
        return []
    from scistack_gui.domain.visibility import Visibility

    manual_nodes = ps.get_manual_nodes(db)
    vis = Visibility.load(db, manual_nodes)
    positions_by_scope = layout_store.read_positions_by_scope()
    names = {p["pipeline_id"]: p["name"] for p in ps.list_pipelines(db)}
    by_canvas: dict = {}
    off_by_canvas: dict = {}
    children_of: dict[str, list[str]] = {}
    if fn_states is not None or fn_disconnected:
        all_uses = ps.get_pipeline_uses(db)
        children_of = _children_of(all_uses)
    if fn_states is not None:
        by_canvas = _steps_by_canvas(fn_states, vis)
    unchecked_by_canvas = _steps_by_canvas(dict.fromkeys(unchecked, ""), vis)
    if fn_disconnected:
        off_by_canvas = _steps_by_canvas(fn_disconnected, vis)
    canvases, child_of_use = inner if inner is not None else ({}, {})
    route_memo: dict = {}
    from scistack_gui.domain.edge_view import load_port_defaults

    defaults_by_id = load_port_defaults(db, manual_nodes)

    hidden_ports = vis.hidden_port_ids() if judged is not None else set()

    def interface_of(child_id: str) -> dict:
        # A removed port is hidden on the child's canvas, for every placement
        # (user decision D3, 2026-11-19).
        return ports.ports_of_scope(
            child_id,
            manual_nodes,
            vis.hidden_node_ids(child_id),
            positions_by_scope.get(child_id),
        )

    nodes = []
    for use in uses:
        child_id = use["child_pipeline_id"]
        iface = interface_of(child_id)
        data = {
            "label": names.get(child_id, child_id),
            "child_pipeline_id": child_id,
            "binding": use["binding"],
            "inputs": iface["inputs"],
            "outputs": iface["outputs"],
        }
        if fn_states is not None:
            steps = _steps_inside(child_id, by_canvas, children_of)
            missing = _steps_inside(child_id, unchecked_by_canvas, children_of)
            if missing:
                logger.warning(
                    "[run_state] placement %s on scope=%s needs the colour of %d step(s) "
                    "that were not checked: %s",
                    use["use_id"], scope_id, len(missing), sorted(missing)[:5],
                )
            state, deciding = placement_state(steps)
            if state is not None:
                data["run_state"] = state
            if judged is not None:
                from scistack_gui.services.submodule_status_service import describe

                try:
                    data.update(describe(
                        use, data["label"], steps, judged=judged, by_canvas=by_canvas, uses=all_uses,
                        names=names, interface_of=interface_of, edges=drawn_edges,
                        manual_nodes=manual_nodes, hidden_ports=hidden_ports,
                        positions_by_scope=positions_by_scope,
                    ))
                except Exception:  # a bar is never worth a failed canvas
                    logger.exception("[submodule] placement %s (%s): not described", use["use_id"], data["label"])
            logger.info(
                "[scope_service] placement %s (%s): %s from %d step(s)%s",
                use["use_id"],
                data["label"],
                state or "no state",
                len(steps),
                f"; {state}: {deciding}" if deciding else "",
            )
        port_defaults = {
            manual_nodes[nid]["label"]: value
            for nid, value in defaults_by_id.items()
            if manual_nodes.get(nid, {}).get("pipeline_id") == child_id
            and manual_nodes[nid].get("label") in iface["inputs"]
        }
        if port_defaults:
            data["port_defaults"] = port_defaults
            data["defaults_in_use"] = (
                port_wiring.defaults_in_use(child_id) if port_wiring is not None else []
            )
        open_ports = ports.open_ports_of_placement(
            use["use_id"], iface, canvas_edges, defaulted=set(port_defaults)
        )
        if open_ports["inputs"] or open_ports["outputs"]:
            data["open_ports"] = open_ports
        off_inside = _steps_inside(child_id, off_by_canvas, children_of) if off_by_canvas else {}
        if off_inside:
            routes = ports.runnable_routes(child_id, canvases, child_of_use, _memo=route_memo)
            data["disconnected_members"] = sorted(set(off_inside.values()))
            data["disconnected_severity"] = "warning" if routes else "error"
        if open_ports["inputs"] or open_ports["outputs"] or off_inside:
            logger.info(
                "[scope_service] placement %s (%s) badges: open input port(s) %s, "
                "open output port(s) %s; disconnected inside %s (%s)",
                use["use_id"],
                data["label"],
                open_ports["inputs"],
                open_ports["outputs"],
                data.get("disconnected_members", []),
                data.get("disconnected_severity", "-"),
            )
        nodes.append(
            {
                "id": use["use_id"],
                "type": "pipelineNode",
                "position": {"x": 0, "y": 0},
                "data": data,
            }
        )
    logger.info(
        "[scope_service] built %d pipelineNode(s) for scope %s", len(nodes), scope_id
    )
    return nodes


def export_pipeline(pipeline_id: str) -> dict:
    """Write a portable document for ``pipeline_id`` (+ everything it
    uses) to ``exports/`` and return its path + the document itself
    (to-do #7) — see services.portability_service."""
    from scistack_gui.runtime.db import get_db
    from scistack_gui.services.portability_service import export_pipeline_to_file

    return export_pipeline_to_file(get_db(), pipeline_id)


def import_pipeline(document: dict, is_open: bool = True) -> dict:
    """Recreate an exported document with fresh ids (to-do #7) — see
    services.portability_service."""
    from scistack_gui.runtime.db import get_db
    from scistack_gui.services.portability_service import import_pipeline_document

    return import_pipeline_document(get_db(), document, is_open=is_open)


def export_pipeline_code(pipeline_id: str) -> dict:
    """Translate ``pipeline_id`` (+ everything it uses) into a standalone
    Python or MATLAB script, written to ``exports/`` (to-do #6) — see
    services.code_export_service."""
    from scistack_gui.runtime.db import get_db
    from scistack_gui.services.code_export_service import export_pipeline_to_code

    return export_pipeline_to_code(get_db(), pipeline_id)
