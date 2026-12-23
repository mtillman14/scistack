"""The edges a scope's canvas draws, as one value every reader uses.

Step 1 of the unified edge model (.claude/plan-unified-edge-model.md,
D-2026-10-01-1). Before this, each reader (graph build, run targets, the
"why can't this run" check, the pipeline-run skip report, the MATLAB command)
loaded the raw stored manual edges and hidden edge ids itself and filtered
them its own way. They disagreed five times on 2026-10-01 alone. The run
path also unioned every scope's hidden edges, so an edge hidden in one
hypothesis tab disconnected the node in another.

``effective_edges(db, scope)`` is now the ONE place a reader gets:

- ``drawn``: the stored manual edges that are live, each judged on ITS OWN
  canvas (``domain.visibility``: neither the edge nor an end hidden there).
  This does not depend on *scope*: a hide inside a submodule never cuts the
  parent's lines into its ports, whichever canvas asks
  (docs/claude/visibility-model.md);
- ``hidden_edge_ids``: the connections hidden on *scope* (what its history
  edges are matched against), plus connections severed at a removed segment;
- ``manual_nodes``;
- ``stale_port``: edges left out of ``drawn`` because their target port is
  no longer an argument of the node's function (:func:`missing_port`);
- ``wiring_list``: the same connections with submodule ports traced through
  (``domain.ports``). ``drawn`` is what a canvas draws; ``wiring_list`` is what
  a node is wired to. They are the same list when no canvas has a port.

Only this module and the edge MUTATORS (layout_service, scope_service,
layout.py, pipeline_store) may call ``pipeline_store.get_manual_edges`` or
``get_hidden_edge_ids``. ``tests/test_edge_view_guard.py`` enforces that.

A submodule's ports are resolved for ONE TAB (``domain.tabs.tab_for``): the
tab the request came from when it holds *scope*, else the only one that does.
Several tabs, none named, and they differ: ``tabs_differ`` says so, and a run
is refused.

``scope=None`` (no asking canvas: readers that want every canvas's edges) is
the project-wide view: every canvas's hidden connections, every placement.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace

from scistack_gui.domain import ports
from scistack_gui.domain.ports import Wiring
from scistack_gui.domain.tabs import canvases_under, tab_for, tabs_placing
from scistack_gui.domain.visibility import Visibility
from scistack_gui.ids import IN_HANDLE_PREFIX, PARAM_ID_PREFIX, handle_name, strip_placement

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SeveredRoute:
    """A connection that a route through submodule ports carried until one of
    its segments was removed, with the nodes at the route's two ends.

    *connection* says WHAT was connected (``graph_builder.connection_id``);
    *cut_ends* says WHICH occurrences lost it (:func:`_occurrence`): the ends
    of the route that no live line with the same connection id reaches. Two
    routes, or a route and a direct line, can share a connection id and still
    be different wires: the same variable drawn on two canvases."""

    connection: str
    source: str
    target: str
    cut_ends: frozenset = frozenset()


def _occurrence(node_id: str, vis: Visibility) -> tuple:
    """One drawn node, however its id is spelled: its bare id and the canvas
    it is on (``Visibility.canvas_of_node``, the one owner of membership)."""
    from scistack_gui.ids import strip_placement

    return (str(strip_placement(node_id or "")), vis.canvas_of_node(node_id or ""))


@dataclass(frozen=True)
class EdgeView:
    scope: "str | None"
    drawn: tuple
    hidden_edge_ids: frozenset
    manual_nodes: dict = field(default_factory=dict)
    #: Stored, not-hidden edges set aside because their target port is no
    #: longer an argument of the node's function (:func:`missing_port`).
    #: Refresh Code hides them (layout_service.disconnect_removed_arguments).
    stale_port: tuple = ()
    #: Connections traced through submodule ports (``domain.ports.Wiring``),
    #: or ``None`` when no canvas has an input/output node.
    port_wiring: "Wiring | None" = None
    #: The hides this view was judged by (``domain.visibility.Visibility``).
    visibility: "Visibility | None" = field(default=None, compare=False, repr=False)
    #: Connection ids cut at a removed port segment that NO live line carries
    #: (:func:`_severed_connections`). Independent of the asking canvas
    #: (segments are judged on their own canvas); part of ``hidden_edge_ids``
    #: too, which is matched by id alone, so it never holds a drawn line's id.
    severed: frozenset = frozenset()
    #: The cut routes themselves, with the nodes at their ends
    #: (:class:`SeveredRoute`): which OCCURRENCES lost the connection.
    severed_routes: tuple = ()
    #: The tab this view's ports are resolved for (``domain.tabs``). ``None``:
    #: every placement (a project-wide question, or :attr:`tabs_differ`).
    tab: "str | None" = None
    #: ``{node id: {argument or output: {tab: [what it is connected to]}}}``:
    #: steps of a submodule on several tabs that connect it differently, when
    #: the asker named none of them. Such a step has no one answer: a run
    #: refuses it (``execution_service._wiring_blocker``).
    tabs_differ: dict = field(default_factory=dict)
    #: The same view with every tab's connections (:attr:`project_wide`).
    _project: "EdgeView | None" = field(default=None, compare=False, repr=False)

    @property
    def project_wide(self) -> "EdgeView":
        """This view over EVERY placement, whichever tab asks: for what is
        global (node identity, adoption, which Parameters are in use)."""
        return self._project or self

    def hidden_edge_ids_of_node(self, node_id: str) -> set:
        """The hidden connections a node's OWN wiring is judged by: its own
        canvas's hides, the severed connection ids, and every route cut at
        THIS node (``severed_routes``), whichever canvas this view was built
        for. A node then has one disconnected answer, and one colour, from
        every canvas (scistack-debug.log 2026-11-19: 12 green from main, 6 red
        from load_filter_emg).

        A route cut at this node counts even when another occurrence's line
        shares its id: that line feeds the other occurrence, not this node."""
        if self.visibility is None:
            return set(self.hidden_edge_ids)
        canvas = self.visibility.canvas_of_node(node_id)
        occurrence = _occurrence(node_id, self.visibility)
        own = {r.connection for r in self.severed_routes if occurrence in r.cut_ends}
        return self.visibility.hidden_edge_ids(canvas) | set(self.severed) | own

    @property
    def drawn_list(self) -> list[dict]:
        """``drawn`` as the list the domain functions take. What a CANVAS
        draws: a connection crossing a submodule is two edges here. A reader
        asking what a node is wired to wants :attr:`wiring_list`."""
        return list(self.drawn)

    @property
    def wiring_list(self) -> list[dict]:
        """Every connection, with submodule ports traced through: the edges a
        canvas with no submodules would store. With no port on any canvas it
        is exactly :attr:`drawn_list`."""
        return self.port_wiring.edges if self.port_wiring else list(self.drawn)

    def open_arguments(self, node_id: str) -> list[str]:
        """Arguments of *node_id* fed by a port with nothing connected."""
        if self.port_wiring is None:
            return []
        return self.port_wiring.open_arguments(node_id)

    def port_fed_arguments(self, node_id: str) -> list[str]:
        """Arguments of *node_id* a submodule port feeds with nothing
        connected, whether open or through its default. Either way the step
        traces back to an input port, so the argument is not disconnected
        (``graph_builder.hidden_wirings``): an open one is the placement's
        problem, a defaulted one is fed."""
        return sorted(set(self.open_arguments(node_id)) | set(self.defaulted_arguments(node_id)))

    def defaulted_arguments(self, node_id: str) -> dict:
        """``{argument: ports.PortDefault}`` of *node_id*: fed by a port with
        nothing connected, through that port's default."""
        if self.port_wiring is None:
            return {}
        return self.port_wiring.defaulted_arguments(node_id)


def effective_edges(db, scope: "str | None", *, caller: str) -> EdgeView:
    """The edges *scope*'s canvas draws: see the module docstring.

    *caller* names the reader in the INFO line, so a run's view can be matched
    against the canvas's in scistack.log.
    """
    from scistack_gui.stores import pipeline_store

    stored = pipeline_store.get_manual_edges(db)
    manual_nodes = pipeline_store.get_manual_nodes(db)
    vis = Visibility.load(db, manual_nodes)
    # What THIS canvas's history edges are matched against. With no asking
    # canvas, every canvas's hidden connections.
    if scope is not None:
        hidden = frozenset(vis.hidden_edge_ids(scope))
    else:
        hidden = frozenset().union(*vis.edge_hides.values()) if vis.edge_hides else frozenset()
    signatures: dict = {}
    hidden_edge_rows: list[dict] = []
    # An edge into or out of a HIDDEN node is not drawn and binds nothing
    # (canvas-as-document, 2026-10-22): hiding a PathInput and drawing another
    # onto the same port must not run an EachOf of both. Judged on the EDGE's
    # canvas (domain.visibility), never the asking canvas's.
    on_hidden_node: list[tuple[str, str]] = []
    stale_port: list[dict] = []
    drawn_list = []
    for e in stored:
        if vis.edge_hidden(e):
            hidden_edge_rows.append(e)
            continue
        if _on_retired_port(e):
            continue
        if _on_missing_port(e, manual_nodes, signatures):
            stale_port.append(e)
            continue
        hidden_end = vis.hidden_end(e)
        if hidden_end is not None:
            on_hidden_node.append((e.get("id"), hidden_end))
            continue
        drawn_list.append(e)
    _log_left_out(caller, hidden_edge_rows, on_hidden_node, vis)
    drawn = tuple(drawn_list)
    own_hidden = hidden
    tab, tabs_differ, project = None, {}, None
    port_wiring, severed, severed_routes = None, frozenset(), ()
    if ports.has_port_nodes(manual_nodes):
        uses = pipeline_store.get_pipeline_uses(db)
        everywhere = _trace_ports(db, stored, drawn_list, manual_nodes, vis, uses)
        port_wiring, severed, severed_routes = everywhere
        if scope is not None:
            tab = tab_for(db, scope, uses)
            if tab is None:
                tabs_differ = _tabs_differ(
                    db, drawn_list, manual_nodes, vis, uses, tabs_placing(db, scope, uses)
                )
                if tabs_differ:
                    logger.warning(
                        "[edge_view] %s: canvas %s is on several tabs that connect it "
                        "differently and none was named: %s",
                        caller, scope, tabs_differ,
                    )
            elif not canvases_under(tab, uses) >= {u["parent_pipeline_id"] for u in uses}:
                project = everywhere
                port_wiring, severed, severed_routes = _trace_ports(
                    db, stored, drawn_list, manual_nodes, vis, uses, tab, everywhere[0]
                )
    # Severed connections are never a drawn edge's (_severed_connections),
    # so adding them here cannot hide a line this view draws.
    hidden = own_hidden | severed
    logger.info(
        "[edge_view] %s: scope=%s, %d drawn of %d stored manual edge(s), "
        "%d hidden edge id(s), %d edge(s) on a hidden node, %d on a port that "
        "is no longer an argument, ports from tab %s",
        caller,
        scope if scope is not None else "(all scopes)",
        len(drawn),
        len(stored),
        len(hidden),
        len(on_hidden_node),
        len(stale_port),
        tab or "(all)",
    )
    view = EdgeView(
        scope=scope,
        drawn=drawn,
        hidden_edge_ids=hidden,
        manual_nodes=manual_nodes,
        stale_port=tuple(stale_port),
        port_wiring=port_wiring,
        visibility=vis,
        severed=frozenset(severed),
        severed_routes=severed_routes,
        tab=tab,
        tabs_differ=tabs_differ,
    )
    if project is None:
        return view
    wiring, cut, routes = project
    return replace(
        view,
        _project=replace(
            view, port_wiring=wiring, severed=frozenset(cut), severed_routes=routes,
            hidden_edge_ids=own_hidden | cut, tab=None,
        ),
    )


def on_tab(edges, uses: list, tab: str) -> "tuple[list, list]":
    """``(edges, uses)`` without the placements that are not on *tab*."""
    canvases = canvases_under(tab, uses)
    foreign = {u["use_id"] for u in uses if u["parent_pipeline_id"] not in canvases}
    return (
        [e for e in edges if e.get("source") not in foreign and e.get("target") not in foreign],
        [u for u in uses if u["use_id"] not in foreign],
    )


def _within_tab_trace(trace, edges: list, uses: list, tab: str, vis, manual_nodes: dict, whole: Wiring):
    """*trace* (``(edges, uses) -> Wiring``) resolved for *tab*: ports of the
    submodules on it follow only the placements on it.

    A wire belongs to the step it feeds, or, into a variable, the step that
    writes it. A step on another tab only (upstream of something drawn here)
    keeps its wiring from *whole*, the trace over every placement: this tab
    has nothing to say about it."""
    canvases = canvases_under(tab, uses)
    here = trace(*on_tab(edges, uses, tab))

    def step_here(node_id: str) -> bool:
        return vis.canvas_of_node(node_id) in canvases

    def owned(wire) -> bool:
        source, target = wire.edge.get("source") or "", wire.edge.get("target") or ""
        into_variable = ports.entity_type(target, manual_nodes) == "variableNode"
        return step_here(source if into_variable else target)

    return Wiring(
        wires=tuple(w for w in here.wires if owned(w)) + tuple(w for w in whole.wires if not owned(w)),
        open_inputs={k for k in here.open_inputs if step_here(k[0])}
        | {k for k in whole.open_inputs if not step_here(k[0])},
        dangling=here.dangling,
        illegal=here.illegal,
        defaulted_inputs={k: d for k, d in here.defaulted_inputs.items() if step_here(k[0])}
        | {k: d for k, d in whole.defaulted_inputs.items() if not step_here(k[0])},
    )


def _tabs_differ(db, drawn: list, manual_nodes: dict, vis, uses: list, tabs) -> dict:
    """:attr:`EdgeView.tabs_differ` for *tabs*. A tab with nothing connected to
    a port differs from none."""

    def trace(edges, some_uses):
        return trace_through_ports(db, edges, manual_nodes, some_uses, vis)

    whole = trace(drawn, uses)
    said: dict[str, dict[str, dict[str, set]]] = {}
    for tab in sorted(tabs):
        wiring = _within_tab_trace(trace, drawn, uses, tab, vis, manual_nodes, whole)
        for w in wiring.wires:
            if not w.traced:
                continue
            source, target = w.edge.get("source") or "", w.edge.get("target") or ""
            if ports.entity_type(target, manual_nodes) == "variableNode":
                node, port, other = source, w.edge.get("sourceHandle") or "output", target
            else:
                node, port, other = target, handle_name(w.edge.get("targetHandle"), IN_HANDLE_PREFIX) or "", source
            said.setdefault(strip_placement(node), {}).setdefault(port, {}).setdefault(
                tab, set()
            ).add(ports.source_ref(other, manual_nodes))
    out: dict = {}
    for node, by_port in said.items():
        for port, by_tab in by_port.items():
            if len({frozenset(refs) for refs in by_tab.values()}) > 1:
                out.setdefault(node, {})[port] = {t: sorted(r) for t, r in by_tab.items()}
    return out


def _log_left_out(caller: str, hidden_rows: list, on_hidden_node: list, vis: Visibility) -> None:
    """DEBUG: which stored edges a hide left out, and on which canvas."""
    if not (hidden_rows or on_hidden_node) or not logger.isEnabledFor(logging.DEBUG):
        return
    logger.debug(
        "[edge_view] %s: %d stored edge(s) hidden on their canvas %s; %d on a "
        "node hidden on the edge's canvas %s",
        caller,
        len(hidden_rows),
        [(e.get("id"), list(vis.canvases_of_edge(e))) for e in hidden_rows[:20]],
        len(on_hidden_node),
        [
            (edge_id, end, vis.canvas_of_node(end))
            for edge_id, end in on_hidden_node[:20]
        ],
    )


def _trace_ports(
    db, stored: list, drawn: list, manual_nodes: dict, vis: Visibility, uses: list,
    tab: "str | None" = None, whole: "Wiring | None" = None,
) -> "tuple[Wiring, frozenset, tuple]":
    """``(domain.ports.Wiring, severed connection ids, severed routes)`` over
    every placement, or for *tab* (*whole*: the wiring over every placement).

    A segment (an edge touching an input/output node or a placement) lives on
    exactly one canvas, and its hides are that canvas's (``domain.visibility``),
    so a run of a node inside a submodule sees an outer edge removed on the
    parent, and a node hidden inside never cuts the parent's segment. Each
    hidden segment also hides the connection it carried (*severed*), which is
    what disconnects a node that has recorded history: removing the line
    ``[submodule] -> C`` removes ``B -> C``.
    """
    from scistack_gui.domain.graph_builder import edge_connection_id

    def live(edges, some_uses):
        return trace_through_ports(db, edges, manual_nodes, some_uses, vis)

    if tab is None:
        wiring = live(drawn, uses)
    else:
        wiring = _within_tab_trace(live, drawn, uses, tab, vis, manual_nodes, whole)
    is_segment = _segment_test(manual_nodes, uses)
    drawn_ids = {e.get("id") for e in drawn}
    unhidden = list(drawn) + [
        e for e in stored if e.get("id") not in drawn_ids and is_segment(e)
    ]
    possible = ports.resolve_wiring(unhidden, manual_nodes, uses)
    if tab is not None:
        possible = _within_tab_trace(
            lambda edges, some_uses: ports.resolve_wiring(edges, manual_nodes, some_uses),
            unhidden, uses, tab, vis, manual_nodes, possible,
        )
    severed, severed_routes = _severed_connections(possible, wiring, manual_nodes, vis)
    # A traced connection hidden as a whole (adoption retires a rewired node's
    # old connections on the node's canvas) counts on either end's canvas,
    # never the asking canvas's.
    kept = tuple(
        w
        for w in wiring.wires
        if not w.traced
        or not vis.connection_hidden(
            edge_connection_id(w.edge, manual_nodes),
            w.edge.get("source") or "",
            w.edge.get("target") or "",
        )
    )
    if len(kept) != len(wiring.wires):
        logger.debug(
            "[edge_view] %d traced connection(s) hidden as a whole: %s",
            len(wiring.wires) - len(kept),
            [
                edge_connection_id(w.edge, manual_nodes)
                for w in wiring.wires
                if w not in kept
            ][:20],
        )
        wiring.wires = kept
    for source, target, reason, via in wiring.illegal:
        _warn_once(
            f"illegal:{source}:{target}",
            "[edge_view] connection %s -> %s through ports binds nothing: %s "
            "(edges %s)",
            source,
            target,
            reason,
            list(via),
        )
    for edge in wiring.dangling:
        _warn_once(
            f"dangling:{edge.get('id')}",
            "[edge_view] edge %s (%s -> %s, port %s) names a port that does not "
            "exist; binds nothing",
            edge.get("id"),
            edge.get("source"),
            edge.get("target"),
            edge.get("targetHandle"),
        )
    logger.info(
        "[edge_view] ports: tab=%s, %d connection(s) (%d traced), %d severed, %d open "
        "input(s), %d defaulted, %d dangling, %d illegal",
        tab or "(all)",
        len(wiring.wires),
        sum(1 for w in wiring.wires if w.traced),
        len(severed),
        len(wiring.open_inputs),
        len(wiring.defaulted_inputs),
        len(wiring.dangling),
        len(wiring.illegal),
    )
    return wiring, severed, severed_routes


def _severed_connections(
    possible: Wiring, live: Wiring, manual_nodes: dict, vis: Visibility
) -> "tuple[frozenset, tuple]":
    """THE rule for "this connection was cut at a removed port segment".
    Returns ``(severed connection ids, severed routes)``.

    A **route** would run through ports if no segment were removed
    (*possible*). Each of its two end NODES has lost the connection unless a
    live line (*live*, through ports or drawn directly) with the same
    connection id reaches that same node (:func:`_occurrence`). Matched by
    node, not by the id alone: a connection id says what the ends are, not
    which occurrence (``graph_builder.endpoint_ref``), and the same variable
    is drawn on several canvases. A route with an end that lost it is a
    severed route; those ends are what a node's own wiring is judged by
    (``EdgeView.hidden_edge_ids_of_node``).

    A **connection id** is severed when a route carrying it is cut and NO
    live line anywhere carries that id. The ids join ``hidden_edge_ids``,
    which every reader matches by id alone, so an id a live line carries must
    stay out of it: ``fn -> [output X] -> X on the parent`` removed and
    ``fn -> X`` drawn inside the submodule are one id, and the drawn line was
    stored, called "already stored and drawn" by put_edge, and left out of
    every build by its own severed id (scistack-debug.log 2026-12-11 09:45,
    six redraws; 2026-11-19 the same with a glue node). So nothing downstream
    of the view can drop a line the view draws.
    """
    from scistack_gui.domain.graph_builder import edge_connection_id

    def ends_of(edge: dict) -> tuple:
        return (
            _occurrence(edge.get("source") or "", vis),
            _occurrence(edge.get("target") or "", vis),
        )

    live_by_id: dict[str, list] = {}
    for w in live.wires:
        live_by_id.setdefault(edge_connection_id(w.edge, manual_nodes), []).append(w)

    routes: list[SeveredRoute] = []
    for w in possible.wires:
        if not w.traced:
            continue
        connection = edge_connection_id(w.edge, manual_nodes)
        source, target = ends_of(w.edge)
        same_id = live_by_id.get(connection, ())
        cut_ends = set()
        if not any(ends_of(lw.edge)[0] == source for lw in same_id):
            cut_ends.add(source)
        if not any(ends_of(lw.edge)[1] == target for lw in same_id):
            cut_ends.add(target)
        direct = [lw.edge.get("id") for lw in same_id if not lw.traced]
        if direct and len(cut_ends) < 2 and not any(lw.traced for lw in same_id):
            _log_once(
                logging.INFO,
                f"carried:{connection}",
                "[edge_view] connection %s was cut at a removed port segment, "
                "but line(s) %s drawn directly at the same node carry it; that "
                "node is not disconnected and the line stays drawn",
                connection,
                direct,
            )
        if cut_ends:
            routes.append(
                SeveredRoute(
                    connection=connection,
                    source=w.edge.get("source") or "",
                    target=w.edge.get("target") or "",
                    cut_ends=frozenset(cut_ends),
                )
            )
    severed = frozenset(r.connection for r in routes if r.connection not in live_by_id)
    for route in routes:
        if route.connection in severed or len(route.cut_ends) < 2:
            continue
        # Cut at BOTH ends, yet a line of another occurrence has the same id:
        # this route's nodes are disconnected (severed_routes), while the id
        # stays out of the id-matched set so that other line is still drawn.
        _log_once(
            logging.INFO,
            f"cut-elsewhere-live:{route.connection}:{route.source}:{route.target}",
            "[edge_view] connection %s (%s -> %s) was cut at a removed port "
            "segment; line(s) %s of another occurrence share its id and stay "
            "drawn, so it disconnects only the nodes at its own ends",
            route.connection,
            route.source,
            route.target,
            [lw.edge.get("id") for lw in live_by_id[route.connection]],
        )
    return severed, tuple(routes)


def _segment_test(manual_nodes: dict, uses: list):
    """``is_segment(edge)``: whether *edge* touches an input/output node or a
    placement, i.e. is one half of a connection through a port."""
    use_ids = {u["use_id"] for u in uses}

    def is_segment(edge: dict) -> bool:
        return any(
            end in use_ids or (manual_nodes.get(end) or {}).get("type") in ports.PORT_NODE_TYPES
            for end in (edge.get("source") or "", edge.get("target") or "")
        )

    return is_segment


def trace_through_ports(
    db, edges, manual_nodes: dict, uses: list, vis: "Visibility | None" = None
) -> Wiring:
    """THE trace of *edges* through submodule ports, as every reader must see
    it: the canvas (via :func:`_trace_ports`) and put_edge's legality check.

    A segment lives on exactly one canvas, and only that canvas's hides apply
    to it (``domain.visibility``), whichever canvas is asking. A caller's edge
    list may hold segments that are not live (put_edge adds its own edge to a
    view), so they are judged again here, and a removed port (an input/output
    node hidden on its own canvas) ends the trace. Before this was the one
    owner, put_edge traced the raw view and refused a connection through a
    segment the user had already removed (scistack-debug.log 2026-11-18 11:41,
    GitHub #24).
    """
    if vis is None:
        vis = Visibility.load(db, manual_nodes)
    is_segment = _segment_test(manual_nodes, uses)
    live = []
    removed = []
    for e in edges:
        if is_segment(e) and not vis.edge_live(e):
            removed.append(e.get("id"))
        else:
            live.append(e)
    if removed:
        logger.debug(
            "[edge_view] trace_through_ports: %d removed segment(s) left out: %s",
            len(removed),
            removed[:20],
        )
    return ports.resolve_wiring(
        live, manual_nodes, uses, vis.hidden_port_ids(), load_port_defaults(db, manual_nodes)
    )


def load_port_defaults(db, manual_nodes: dict) -> dict:
    """``{input node id: value}`` for every input node with a default: the
    one loader, so the resolver and the canvas read the same values."""
    from scistack_gui.stores import pipeline_store

    port_ids = [
        node_id for node_id, meta in manual_nodes.items()
        if meta.get("type") == ports.INPUT_PORT_NODE
    ]
    defaults = ports.port_defaults_of(port_ids, pipeline_store.get_saved_configs(db, port_ids))
    if defaults:
        logger.debug("[edge_view] port defaults: %s", defaults)
    return defaults


def port_targets(db, port_id: str, *, caller: str) -> list[tuple[str, "str | None"]]:
    """What the input node *port_id* feeds (``ports.port_targets``), over the
    live edges of every canvas, with removed ports ending the trace as
    everywhere else."""
    from scistack_gui.stores import pipeline_store

    view = effective_edges(db, None, caller=caller)
    vis = view.visibility or Visibility.load(db, view.manual_nodes)
    targets = ports.port_targets(
        port_id,
        view.drawn_list,
        view.manual_nodes,
        pipeline_store.get_pipeline_uses(db),
        vis.hidden_port_ids(),
    )
    logger.debug("[edge_view] port_targets(%s): %s", port_id, targets)
    return targets


#: Messages already logged by :func:`_log_once`.
_REPORTED_PORT_PROBLEMS: set[str] = set()


def _log_once(level: int, key: str, message: str, *args) -> None:
    """Once per process: the view is read many times per graph build."""
    if key not in _REPORTED_PORT_PROBLEMS:
        _REPORTED_PORT_PROBLEMS.add(key)
        logger.log(level, message, *args)


def _warn_once(key: str, message: str, *args) -> None:
    """:func:`_log_once` at WARNING."""
    _log_once(logging.WARNING, key, message, *args)


#: The Parameter port, retired 2026-10-01 (step 2): every input port is in__X.
#: It reused the Parameter node-id prefix, so ids is still the one spelling.
_RETIRED_PORT_PREFIX = PARAM_ID_PREFIX

#: Stored edge ids already reported by _on_retired_port, so the WARN is once per
#: process rather than once per graph build.
_REPORTED_RETIRED: set[str] = set()


def _on_retired_port(edge: dict) -> bool:
    """A stored edge drawn onto a `param__X` port, which no node renders since
    step 2. Clean break (beta rule, no migration): it is not drawn and binds
    nothing. The user redraws it onto in__X. History's own Parameter edges
    moved to in__X with the same ids, so a run that recorded the Parameter
    still shows it."""
    handle = edge.get("targetHandle") or edge.get("target_handle") or ""
    if not handle.startswith(_RETIRED_PORT_PREFIX):
        return False
    if edge.get("id") not in _REPORTED_RETIRED:
        _REPORTED_RETIRED.add(edge.get("id"))
        logger.warning(
            "[edge_view] stored edge %s (%s -> %s) targets the retired port %r; "
            "not drawn and binds nothing. Redraw it onto the in__ port.",
            edge.get("id"),
            edge.get("source"),
            edge.get("target"),
            handle,
        )
    return True


#: Stored edge ids already reported by _on_missing_port (once per process).
_REPORTED_MISSING_PORT: set[str] = set()

#: The node types whose ``in__X`` ports are their function's arguments.
_SIGNATURE_NODE_TYPES = ("functionNode", "glueNode")


def missing_port(
    edge: dict, manual_nodes: dict, signatures: dict
) -> "tuple[str, list[str]] | None":
    """THE rule for "this edge's target port is no longer an argument".

    A stored edge into a function or glue node's ``in__X`` where the node's
    function no longer takes ``X`` returns ``(function label, its current
    argument names)``; any other edge returns ``None``.

    Renaming an argument removes its port, so the canvas cannot draw the edge
    and the user cannot select it to delete it, yet a stored row used to keep
    binding it: glue 2026-10-21 (``in__value`` beside the live
    ``in__filepath``), function 2026-10-27 (``in__df_in`` after renaming to
    ``data_path`` -> "unexpected keyword argument 'df_in'"). Two readers use
    this: :func:`effective_edges` (not drawn, binds nothing) and Refresh Code's
    ``layout_service.disconnect_removed_arguments`` (hides the edge, so the
    user redraws it).

    *signatures* memoizes ``{label: arguments}`` for one pass. An edge is kept
    when nothing is known to be stale (:func:`removed_argument`).
    """
    from scistack_gui.ids import IN_HANDLE_PREFIX

    target = edge.get("target") or ""
    handle = edge.get("targetHandle") or edge.get("target_handle") or ""
    if not handle.startswith(IN_HANDLE_PREFIX):
        return None
    return removed_argument(
        target, handle[len(IN_HANDLE_PREFIX):], manual_nodes, signatures
    )


def removed_argument(
    node_id: str, port: str, manual_nodes: dict, signatures: dict
) -> "tuple[str, list[str]] | None":
    """The port form of :func:`missing_port`: is argument *port* of node
    *node_id* gone from its function? ``(function label, its current argument
    names)`` when it is, else ``None``.

    The second reader is the disconnected-port check
    (``execution_service.document_disconnected_ports``): a HIDDEN edge on a
    removed argument is not a disconnected input, there is no input left to
    reconnect. Before 2026-10-27 it was, so renaming ``df_in`` to
    ``data_path`` and deleting the old edge left the node refusing every run
    with "input 'df_in' is disconnected".

    Nothing is known to be stale, so ``None``, when the node is not a function
    or glue node, the signature cannot be read (no arguments: MATLAB not
    scanned, an import error) or the function takes ``**kwargs``, which
    accepts any name.
    """
    from scifor.signature import accepted_names

    from scistack_gui.ids import strip_placement

    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id))
    if not meta or meta.get("type") not in _SIGNATURE_NODE_TYPES:
        return None
    label = meta.get("label") or strip_placement(node_id)
    if label not in signatures:
        from scistack_gui.services.graph_service import fn_arguments

        signatures[label] = fn_arguments(label)
    arguments = signatures[label]
    if accepted_names(arguments) is None:
        return None
    params = [a.name for a in arguments if not a.private]
    if port in params:
        return None
    return label, params


def _on_missing_port(edge: dict, manual_nodes: dict, signatures: dict) -> bool:
    """:func:`missing_port`, warned once per edge: not drawn, binds nothing."""
    stale = missing_port(edge, manual_nodes, signatures)
    if stale is None:
        return False
    if edge.get("id") not in _REPORTED_MISSING_PORT:
        _REPORTED_MISSING_PORT.add(edge.get("id"))
        label, params = stale
        logger.warning(
            "[edge_view] stored edge %s (%s -> %s) targets port %r, but %r now "
            "takes %s; not drawn and binds nothing (the argument was renamed "
            "or removed). Wire the source to the current port.",
            edge.get("id"),
            edge.get("source"),
            edge.get("target"),
            edge.get("targetHandle") or edge.get("target_handle"),
            label,
            params,
        )
    return True


def run_scope(db, node_id: "str | None") -> "str | None":
    """The canvas a run asks from: the clicked node's canvas
    (``intent_store.scope_of_node``), or ``None`` when no node is named. It
    decides which history-edge hides the node's own wiring is matched against;
    stored edges are judged on their own canvases whatever it is
    (docs/claude/visibility-model.md)."""
    if not node_id:
        return None
    from scistack_gui.stores import intent_store

    return intent_store.scope_of_node(db, node_id)
