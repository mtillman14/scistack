"""Submodule ports: the one owner of "outside -> port -> inside".

Plan ``.claude/plan-submodule-ports.md``; concept doc
``docs/claude/submodule-ports.md``.

A connection crossing a submodule boundary is stored as ordinary rows on the
two canvases it touches:

    B -> [output node "C"]     on the submodule's canvas (an inner edge)
    [placement].out__C -> C    on the parent's canvas    (an outer edge)

:func:`resolve_wiring` joins them back into the **resolved connection**
``B -> C``, the same edge a canvas with no submodule would store. Everything
that asks what a node is wired to (runs, identity, the MATLAB command, reports)
reads resolved connections through ``edge_view``, so a port never reaches a
wiring id, a connection id or a computation's identity.

**A submodule has one wiring PER TAB** (user decision 2026-12-23; one for the
whole project until then). Its steps are shared; what its ports are connected to
belongs to the tab it is placed on, so 5x STS can feed ``preprocess_emg`` from
``emgPath_STS`` while 6MWT feeds it from ``emgPath_6MWT``. This module resolves
the placements it is given; ``domain.edge_view`` gives it one tab's. Two
placements on ONE tab must match (:func:`placement_conflict`); Duplicate makes
an independent copy.

An input/output node owns its port's name, and its height on the submodule's
canvas is the port's order: top to bottom, so the canvas shows what the placement
shows. A placement's ports are read from those nodes (:func:`ports_of_scope`),
never inferred from edges.

Pure: no database. ``domain.edge_view`` is the one caller that reads the rows.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from scistack_gui.ids import (
    FN_ID_PREFIX,
    IN_HANDLE_PREFIX,
    NODE_TYPE_PREFIXES,
    OUT_HANDLE_PREFIX,
    VAR_ID_PREFIX,
    handle_name,
    strip_placement,
)

logger = logging.getLogger(__name__)

INPUT_PORT_NODE = "inputPortNode"
OUTPUT_PORT_NODE = "outputPortNode"
PORT_NODE_TYPES = frozenset({INPUT_PORT_NODE, OUTPUT_PORT_NODE})

#: Prefix of a placement's id (``pipeline_store.add_pipeline_use``). An edge
#: naming one that no longer exists points at a removed placement.
_USE_ID_PREFIX = "use_"


def has_port_nodes(manual_nodes: dict) -> bool:
    return any(m.get("type") in PORT_NODE_TYPES for m in manual_nodes.values())


def ports_of_scope(
    scope_id: str,
    manual_nodes: dict,
    hidden_node_ids: "set[str] | frozenset" = frozenset(),
    positions: "dict | None" = None,
) -> dict:
    """A submodule's ports in order: ``{"inputs": [names], "outputs": [names]}``.

    The one reader of what a placement shows. Ordered by height on the canvas
    (*positions*: ``{node id: {"x", "y"}}`` for this scope), then by name; a node
    with no position sorts last. A hidden input/output node is a removed port.
    """
    positions = positions or {}
    found: dict[str, list[tuple[float, str]]] = {
        INPUT_PORT_NODE: [],
        OUTPUT_PORT_NODE: [],
    }
    for node_id, meta in manual_nodes.items():
        node_type = meta.get("type")
        if node_type not in PORT_NODE_TYPES or meta.get("pipeline_id") != scope_id:
            continue
        if node_id in hidden_node_ids:
            continue
        height = (positions.get(node_id) or {}).get("y", float("inf"))
        found[node_type].append((height, meta.get("label") or ""))
    return {
        "inputs": [name for _height, name in sorted(found[INPUT_PORT_NODE])],
        "outputs": [name for _height, name in sorted(found[OUTPUT_PORT_NODE])],
    }


def _edge_key(edge: dict) -> tuple:
    return (
        edge.get("source"),
        edge.get("target"),
        edge.get("sourceHandle"),
        edge.get("targetHandle"),
    )


@dataclass
class Wire:
    """One resolved connection, and the stored edges it was traced through (one
    for a direct edge)."""

    edge: dict
    via: tuple[str, ...] = ()

    @property
    def traced(self) -> bool:
        return len(self.via) > 1


class _Topology:
    """The lookups a trace needs: built once per resolve."""

    def __init__(self, edges, manual_nodes: dict, uses: list, hidden_node_ids) -> None:
        self.manual_nodes = manual_nodes
        self.uses = {u["use_id"]: u for u in uses}
        self.placements_of: dict[str, list[str]] = {}
        for use in uses:
            self.placements_of.setdefault(use["child_pipeline_id"], []).append(use["use_id"])
        self.ports: dict[tuple[str, str, str], str] = {}
        for node_id, meta in manual_nodes.items():
            if meta.get("type") in PORT_NODE_TYPES and node_id not in hidden_node_ids:
                key = (meta.get("pipeline_id"), meta["type"], meta.get("label"))
                self.ports[key] = node_id
        self.outgoing: dict[str, list[dict]] = {}
        for edge in edges:
            self.outgoing.setdefault(edge.get("source") or "", []).append(edge)
        self.dangling: list[dict] = []

    def type_of(self, node_id: str) -> "str | None":
        meta = self.manual_nodes.get(node_id) or self.manual_nodes.get(
            strip_placement(node_id)
        )
        return meta.get("type") if meta else None

    def is_junction(self, node_id: str) -> bool:
        return node_id in self.uses or self.type_of(node_id) in PORT_NODE_TYPES

    def is_removed_placement(self, node_id: str) -> bool:
        return (
            node_id.startswith(_USE_ID_PREFIX)
            and node_id not in self.uses
            and self.type_of(node_id) is None
        )

    def walk(self, edge: dict, via=()):
        """Follow *edge* to every ordinary node it reaches: ``(final edge, stored
        edge ids walked)``."""
        edge_id = edge.get("id")
        if edge_id in via:
            logger.warning("[ports] loop through ports at edge %s; stopped tracing", edge_id)
            return
        via = via + (edge_id,)
        target = edge.get("target") or ""
        use = self.uses.get(target)
        if use is not None:
            name = handle_name(edge.get("targetHandle"), IN_HANDLE_PREFIX)
            port = self.ports.get((use["child_pipeline_id"], INPUT_PORT_NODE, name))
            if port is None:
                self.dangling.append(edge)
                return
            for inner in self.outgoing.get(port, []):
                yield from self.walk(inner, via)
            return
        target_type = self.type_of(target)
        if target_type == OUTPUT_PORT_NODE:
            meta = self.manual_nodes.get(target) or {}
            for placement in self.placements_of.get(meta.get("pipeline_id"), []):
                for outer in self.outgoing.get(placement, []):
                    if handle_name(outer.get("sourceHandle"), OUT_HANDLE_PREFIX) == meta.get("label"):
                        yield from self.walk(outer, via)
            return
        if target_type == INPUT_PORT_NODE or self.is_removed_placement(target):
            self.dangling.append(edge)
            return
        yield edge, via

    def port_targets(self, port_id: str):
        """Every ``(final edge, via)`` an input node's inner edges reach,
        through nested placements: what the port FEEDS. The one walk behind
        ``open_inputs`` and :func:`port_targets`."""
        for inner in self.outgoing.get(port_id, []):
            yield from self.walk(inner)


def _node_kind(node_id: str, topology: _Topology) -> "str | None":
    node_type = topology.type_of(node_id)
    bare = strip_placement(node_id)
    if node_type == "functionNode" or bare.startswith(FN_ID_PREFIX):
        return "function"
    if node_type == "variableNode" or bare.startswith(VAR_ID_PREFIX):
        return "variable"
    return None


def illegal_reason(source: str, target: str, topology: _Topology) -> "str | None":
    """Why a connection traced through ports could not exist as a direct edge,
    or ``None``. A function's output and a function's input need a variable
    between them, and two variables need a function."""
    kinds = (_node_kind(source, topology), _node_kind(target, topology))
    if kinds == ("function", "function"):
        return "two functions need a variable between them"
    if kinds == ("variable", "variable"):
        return VARIABLE_TO_VARIABLE
    return None


#: :func:`illegal_reason` for a variable traced to a variable.
VARIABLE_TO_VARIABLE = "two variables need a function between them"


def illegal_remedy(reason: str) -> str:
    """What to do instead, for the message put_edge shows with *reason* (user
    decision 2026-11-18: keep refusing a variable passed through a port to a
    variable, but say how to wire it). Empty when there is nothing to add."""
    if reason == VARIABLE_TO_VARIABLE:
        return (
            " Connect the step that makes the variable to the output port, or "
            "connect the port to the step that uses the variable."
        )
    return ""


@dataclass
class Wiring:
    """Every resolved connection, plus what a reader needs to ask of a node."""

    wires: tuple[Wire, ...]
    #: ``{(bare node id, argument)}`` fed by a port with nothing connected.
    open_inputs: set[tuple[str, str]]
    #: Edges naming a port that doesn't exist.
    dangling: tuple[dict, ...]
    #: ``(source, target, reason, stored edge ids)`` for connections refused.
    illegal: tuple[tuple[str, str, str, tuple[str, ...]], ...]
    #: ``{(bare node id, argument): PortDefault}``: fed by a port with nothing
    #: connected that has a default, so the default is the argument's value.
    #: Never in ``open_inputs``: every "is this port open?" reader reads that
    #: set, so a defaulted port counts as fed without each of them knowing.
    defaulted_inputs: dict = field(default_factory=dict)

    @property
    def edges(self) -> list[dict]:
        return [w.edge for w in self.wires]

    def open_arguments(self, node_id: str) -> list[str]:
        """Arguments of *node_id* fed by a port with nothing connected."""
        bare = strip_placement(node_id)
        return sorted(arg for node, arg in self.open_inputs if node == bare)

    def defaulted_arguments(self, node_id: str) -> "dict[str, PortDefault]":
        """``{argument: PortDefault}`` of *node_id* fed by a port default."""
        bare = strip_placement(node_id)
        return {arg: d for (node, arg), d in sorted(self.defaulted_inputs.items()) if node == bare}

    def defaults_in_use(self, scope_id: str) -> list[str]:
        """Names of *scope_id*'s input ports whose default feeds something."""
        return sorted({d.port for d in self.defaulted_inputs.values() if d.scope == scope_id})


@dataclass(frozen=True)
class PortDefault:
    """A port default feeding one argument: the value and the port it came from."""

    value: object
    port: str
    scope: str
    port_id: str


def resolve_wiring(
    edges,
    manual_nodes: dict,
    uses: list,
    hidden_node_ids: "set[str] | frozenset" = frozenset(),
    port_defaults: "dict | None" = None,
) -> Wiring:
    """Trace *edges* through every port: see the module docstring.

    *port_defaults* is ``{input node id: value}`` for the input nodes that
    have a default (:func:`port_defaults_of`). An argument a port feeds is
    resolved as: a connection reaches it (on any placement) > a default >
    open. Nested, the OUTERMOST default met walking inward wins: an outer
    port with no default falls through to an inner one's."""
    from scistack_gui.domain.graph_builder import connection_id

    topology = _Topology(edges, manual_nodes, uses, hidden_node_ids)
    wires: dict[tuple, Wire] = {}
    illegal: list[tuple[str, str, str, tuple[str, ...]]] = []
    seen_illegal: set[tuple] = set()

    for edge in edges:
        source = edge.get("source") or ""
        if topology.is_junction(source):
            continue  # reached by a walk from its ordinary source
        if topology.is_removed_placement(source):
            topology.dangling.append(edge)
            continue
        for last, via in topology.walk(edge):
            target = last.get("target") or ""
            if len(via) == 1:
                resolved = edge
            else:
                reason = illegal_reason(source, target, topology)
                if reason is not None:
                    if (source, target) not in seen_illegal:
                        seen_illegal.add((source, target))
                        illegal.append((source, target, reason, via))
                    continue
                target_handle = last.get("targetHandle")
                resolved = {
                    "id": connection_id(source, target, target_handle, manual_nodes),
                    "source": source,
                    "target": target,
                }
                if edge.get("sourceHandle"):
                    resolved["sourceHandle"] = edge["sourceHandle"]
                if target_handle:
                    resolved["targetHandle"] = target_handle
            wires.setdefault(_edge_key(resolved), Wire(edge=resolved, via=via))

    arrived = {
        (strip_placement(w.edge.get("target") or ""), w.edge.get("targetHandle"))
        for w in wires.values()
    }
    port_defaults = port_defaults or {}
    unfed: set[tuple[str, str]] = set()
    #: (target, argument) -> (depth, PortDefault): the deepest walk is the outermost port.
    candidates: dict[tuple[str, str], tuple[int, PortDefault]] = {}
    for (scope, node_type, name), port in topology.ports.items():
        if node_type != INPUT_PORT_NODE:
            continue
        reached = list(topology.port_targets(port))
        default = _usable_default(port, name, reached, port_defaults, manual_nodes)
        for last, via in reached:
            target = strip_placement(last.get("target") or "")
            handle = last.get("targetHandle")
            argument = handle_name(handle, IN_HANDLE_PREFIX)
            if not argument or (target, handle) in arrived:
                continue
            unfed.add((target, argument))
            if default is None:
                continue
            held = candidates.get((target, argument))
            if held is None or len(via) > held[0]:
                candidates[(target, argument)] = (
                    len(via),
                    PortDefault(value=port_defaults[port], port=name, scope=scope, port_id=port),
                )
    defaulted = {key: d for key, (_depth, d) in candidates.items()}
    open_inputs = unfed - set(defaulted)
    for (target, argument), d in sorted(defaulted.items()):
        logger.info(
            "[ports] resolve_wiring: port %s on %s -> %s.%s uses its default %r "
            "(nothing connected)",
            d.port, d.scope, target, argument, d.value,
        )

    return Wiring(
        wires=tuple(wires.values()),
        open_inputs=open_inputs,
        dangling=tuple(topology.dangling),
        illegal=tuple(illegal),
        defaulted_inputs=defaulted,
    )


def _usable_default(port: str, name: str, reached, port_defaults: dict, manual_nodes: dict):
    """``True`` when input node *port* has a default it may use, else ``None``.
    A default that an inner edit made illegal (the port now also feeds a
    variable) is ignored with a WARN, never half-applied."""
    if port not in port_defaults:
        return None
    targets = [(last.get("target") or "", last.get("targetHandle")) for last, _via in reached]
    reason = default_target_reason(targets, manual_nodes)
    if reason is not None:
        logger.warning("[ports] port %s: default ignored, %s", name, reason)
        return None
    return True


# ---------------------------------------------------------------------------
# Port defaults (plan-submodule-port-defaults.md, docs/claude/defaults-and-port-defaults.md)
# ---------------------------------------------------------------------------

#: Key of an input node's default in its saved config (``_node_config``). The
#: value is wrapped, ``{"value": x}``, because ``None`` is a valid default and
#: "no default" has to be a different state. Stored in the config blob so
#: duplicate, canvas snapshots (and so ``definition_hash``), export and undo
#: carry it with no code of their own.
PORT_DEFAULT_KEY = "portDefault"

_NO_DEFAULT = object()


def port_default(config: "dict | None"):
    """``(has_default, value)`` for an input node's saved *config*. The one
    reader of the stored shape."""
    held = (config or {}).get(PORT_DEFAULT_KEY)
    if not isinstance(held, dict) or "value" not in held:
        if held is not None:
            logger.warning(
                "[ports] malformed %s %r in an input node's config; read as no default",
                PORT_DEFAULT_KEY, held,
            )
        return False, None
    return True, held["value"]


def with_port_default(config: "dict | None", value=_NO_DEFAULT) -> dict:
    """*config* with the default set to *value*, or cleared when *value* is
    omitted. The one writer of the stored shape."""
    out = {k: v for k, v in (config or {}).items() if k != PORT_DEFAULT_KEY}
    if value is not _NO_DEFAULT:
        out[PORT_DEFAULT_KEY] = {"value": value}
    return out


def port_defaults_of(port_node_ids, configs: dict) -> dict:
    """``{input node id: value}`` for the input nodes in *port_node_ids* that
    have a default, from their saved *configs* (``{node id: config}``)."""
    out = {}
    for node_id in port_node_ids:
        has, value = port_default(configs.get(node_id))
        if has:
            out[node_id] = value
    return out


def port_targets(
    port_id: str,
    edges,
    manual_nodes: dict,
    uses: list,
    hidden_node_ids: "set[str] | frozenset" = frozenset(),
) -> list[tuple[str, "str | None"]]:
    """What the input node *port_id* feeds: ``[(target node id, targetHandle)]``,
    traced through nested placements, in a stable order. The same walk that
    finds open inputs, so "what a port feeds" has one answer."""
    topology = _Topology(edges, manual_nodes, uses, hidden_node_ids)
    found = {
        (last.get("target") or "", last.get("targetHandle"))
        for last, _via in topology.port_targets(port_id)
    }
    return sorted(found, key=lambda t: (t[0], t[1] or ""))


def port_sources(
    scope_id: str,
    port_name: str,
    edges,
    manual_nodes: dict,
    uses: list,
    hidden_node_ids: "set[str] | frozenset" = frozenset(),
    _seen: tuple = (),
) -> list[tuple[str, "str | None"]]:
    """What comes out of *scope_id*'s output port *port_name*: ``[(source node
    id, sourceHandle)]``, through nested placements. :func:`port_targets` for
    the other side."""
    if (scope_id, port_name) in _seen:
        return []
    seen = (*_seen, (scope_id, port_name))
    child_of = {u["use_id"]: u["child_pipeline_id"] for u in uses}
    wanted = {
        node_id for node_id, meta in manual_nodes.items()
        if meta.get("type") == OUTPUT_PORT_NODE and meta.get("pipeline_id") == scope_id
        and meta.get("label") == port_name and node_id not in hidden_node_ids
    }
    found: list = []
    for edge in edges:
        if edge.get("target") not in wanted:
            continue
        source, handle = edge.get("source") or "", edge.get("sourceHandle")
        if source in child_of:
            inner = handle_name(handle, OUT_HANDLE_PREFIX)
            found += port_sources(child_of[source], inner, edges, manual_nodes, uses, hidden_node_ids, seen)
        else:
            found.append((source, handle))
    return list(dict.fromkeys(found))


#: Node types a literal default can feed: a function's argument.
_ARGUMENT_NODE_TYPES = frozenset({"functionNode", "glueNode"})


def default_target_reason(
    targets: "list[tuple[str, str | None]]", manual_nodes: dict
) -> "str | None":
    """Why a port feeding *targets* can't hold a default, or ``None``. A
    literal value can only be a function's argument: a port that feeds a
    variable node, a Merge or anything else has no argument to put it in.
    A port that feeds nothing yet may hold one (it binds nothing until it
    does)."""
    for target, handle in targets:
        meta = manual_nodes.get(target) or manual_nodes.get(strip_placement(target)) or {}
        node_type = meta.get("type")
        is_function = node_type in _ARGUMENT_NODE_TYPES or (
            node_type is None and strip_placement(target).startswith(FN_ID_PREFIX)
        )
        argument = handle_name(handle, IN_HANDLE_PREFIX) if handle else None
        if not is_function or not argument:
            label = meta.get("label") or strip_placement(target)
            return (
                f"it feeds '{label}', which is not a function argument. A default "
                "is a value, so it can only go into a function's argument"
            )
    return None


def placement_conflict(edge: dict, edges, manual_nodes: dict, uses: list) -> "str | None":
    """What another placement of the submodule already connects an end of
    *edge* to, when *edge* would connect it to something else, else ``None``.
    *edges* and *uses* are ONE tab's (``edge_view.on_tab``): placements on
    different tabs are free to differ, placements on the same tab are not (user
    decision D1, 2026-12-23), since a tab's run reads one wiring per step.

    Compared end to end, not port to port: ``PathInput -> [sub]`` on the tab
    and ``PathInput -> [outer] -> [sub]`` through a submodule around it agree.
    A route is told from another by the placements it enters (or leaves), so
    two lines into one placement's port are not a conflict (they are an
    EachOf). A placement with nothing connected conflicts with nothing. A glue
    node is compared by its function (:func:`source_ref`).
    """
    use_ids = {u["use_id"] for u in uses}
    by_id = {e.get("id"): e for e in [*edges, edge]}
    routes: list[tuple[bool, str, str | None, tuple, str]] = []
    for wire in resolve_wiring(list(by_id.values()), manual_nodes, uses).wires:
        mine = edge.get("id") in wire.via
        steps = [by_id[i] for i in wire.via]
        source, target = wire.edge.get("source") or "", wire.edge.get("target") or ""
        entered = tuple(e["target"] for e in steps if e.get("target") in use_ids)
        left = tuple(e["source"] for e in steps if e.get("source") in use_ids)
        if entered:
            routes.append((mine, f"in:{target}", wire.edge.get("targetHandle"), entered,
                           source_ref(source, manual_nodes)))
        if left:
            routes.append((mine, f"out:{source}", wire.edge.get("sourceHandle"), left,
                           source_ref(target, manual_nodes)))
    for _mine, node, handle, path, ref in (r for r in routes if r[0]):
        others = [
            r[4] for r in routes if not r[0] and r[1:3] == (node, handle) and r[3] != path
        ]
        if others and ref not in others:
            return others[0]
    return None


def source_ref(node_id: str, manual_nodes: dict) -> str:
    """What an end of a port connection IS, for comparing two placements.

    ``graph_builder.endpoint_ref`` everywhere except a glue node, which is its
    function (``glue:{label}``). A glue node's CONNECTION id is the node itself
    (two glues are two wires to hide), but a duplicated hypothesis tab holds
    its own copy of the glue, and that copy feeds the placement just as well.
    scistack-debug.log 2026-11-19: ``glue_delsysEMG_config -> load_filter_emg``
    on main was refused because the tab's copy fed the tab's placement.
    """
    from scistack_gui.domain.graph_builder import endpoint_ref

    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id)) or {}
    if meta.get("type") == "glueNode" and meta.get("label"):
        return f"glue:{meta['label']}"
    return endpoint_ref(node_id, manual_nodes)


def port_fed_arguments(scope: str, edges, manual_nodes: dict, uses: list) -> set[tuple[str, str]]:
    """``{(function label, argument)}`` fed by an input port in *scope* or a
    submodule nested in it."""
    topology = _Topology(edges, manual_nodes, uses, frozenset())
    children: dict[str, list[str]] = {}
    for use in uses:
        children.setdefault(use["parent_pipeline_id"], []).append(use["child_pipeline_id"])
    closure: set[str] = set()
    stack = [scope]
    while stack:
        current = stack.pop()
        if current not in closure:
            closure.add(current)
            stack.extend(children.get(current, []))
    fed: set[tuple[str, str]] = set()
    for (port_scope, node_type, _name), port in topology.ports.items():
        if node_type != INPUT_PORT_NODE or port_scope not in closure:
            continue
        for inner in topology.outgoing.get(port, []):
            for last, _via in topology.walk(inner):
                argument = handle_name(last.get("targetHandle"), IN_HANDLE_PREFIX)
                target = last.get("target") or ""
                meta = manual_nodes.get(target) or manual_nodes.get(strip_placement(target)) or {}
                if argument and meta.get("label"):
                    fed.add((meta["label"], argument))
    return fed


def params_on_ports(params: "dict | None", fed: set[tuple[str, str]]) -> list[str]:
    """The ``binding.params`` keys naming an argument a port feeds. ``"fn.arg"``
    names one function's argument; a bare name, any function's."""
    conflicts = []
    for key in params or {}:
        if "." in key:
            fn, argument = key.rsplit(".", 1)
            hit = (fn, argument) in fed
        else:
            hit = any(argument == key for _fn, argument in fed)
        if hit:
            conflicts.append(key)
    return sorted(conflicts)


#: Data nodes, which stay on the parent when they start or end the selection
#: (GitHub #22, user decision 2026-11-18: entity nodes only; steps always move).
BOUNDARY_ENTITY_TYPES = frozenset({"variableNode", "parameterNode", "pathInputNode"})


def entity_type(node_id: str, manual_nodes: dict) -> "str | None":
    """The node's type if it is a data node (:data:`BOUNDARY_ENTITY_TYPES`),
    else ``None``. A stored row's type wins over the id's prefix: a glue node's
    id starts ``var__`` but it is a step."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id))
    if meta is not None:
        kind = meta.get("type")
        return kind if kind in BOUNDARY_ENTITY_TYPES else None
    bare = strip_placement(node_id)
    for kind, prefix in NODE_TYPE_PREFIXES.items():
        if kind in BOUNDARY_ENTITY_TYPES and bare.startswith(prefix):
            return kind
    return None


@dataclass
class SelectionSplit:
    """What an extraction moves, and the selected nodes it leaves outside."""

    moved: set
    #: Data nodes nothing feeds (a PathInput, a Parameter, a root variable).
    sources: list[str]
    #: Data nodes that feed nothing (a final result).
    sinks: list[str]
    #: Glue nodes left outside: something feeding them or fed by them stays out.
    glue: list[str] = field(default_factory=list)


def split_selection(selected, edges, manual_nodes: dict, owner_of) -> SelectionSplit:
    """Leave the selection's sources and sinks on the parent (GitHub #22).

    A data node with no incoming edge on the canvas is a source; one with no
    outgoing edge is a sink. They stay where they are, so :func:`plan_boundary`
    sees their edges as crossing and gives each an input or output port, wired
    to them on the parent. Steps (functions, glue, merges, placements) always
    move, except glue.

    **Glue** (user decision 2026-11-19) is a situation-specific adapter that
    makes code from different origins fit, which a reusable submodule should
    not carry. A selected glue node stays out when it is on the selection's
    edge: nothing that feeds it moves, or nothing it feeds moves.
    ``PathInput -> glue -> fn`` leaves it beside the PathInput, feeding the new
    input port. It moves when at least one feeder AND at least one consumer
    move: ``fn -> var -> glue -> fn`` moves it, and so does
    ``var -> glue <- Parameter`` then ``glue -> fn``, whose Parameter becomes an
    input port. Keeping such a glue out would make a path leave the selection
    and come back (:func:`find_reentry`), so the extract would always be
    refused (scistack-debug.log 2026-12-08 19:09:12,
    ``LoadedGAITRite -> glue_convert_gait_events_seconds_to_samples ->
    splitTrials...``). This is repeated until nothing changes, so a glue chain
    off an outside source stays out whole.

    *edges* are the edges drawn on the canvas; *owner_of(edge end)* is the
    selected node id an end names (bare or placed spelling), else ``None``.
    """
    has_in: set = set()
    has_out: set = set()
    feeders: dict = {}
    consumers: dict = {}
    for edge in edges:
        source = owner_of(edge.get("source") or "")
        target = owner_of(edge.get("target") or "")
        if source is not None:
            has_out.add(source)
            consumers.setdefault(source, []).append(target)
        if target is not None:
            has_in.add(target)
            feeders.setdefault(target, []).append(source)
    entities = {n for n in selected if entity_type(n, manual_nodes) is not None}
    sources = sorted(n for n in entities if n not in has_in)
    sinks = sorted(n for n in entities if n in has_in and n not in has_out)
    moved = set(selected) - set(sources) - set(sinks)

    glue_out: set = set()
    changed = True
    while changed:
        changed = False
        for node in sorted(moved):
            if not is_glue(node, manual_nodes):
                continue
            ins, outs = feeders.get(node, []), consumers.get(node, [])
            if any(n in moved for n in ins) and any(n in moved for n in outs):
                continue
            moved.discard(node)
            glue_out.add(node)
            changed = True
            logger.debug(
                "[ports] split_selection: glue %s stays out (on the selection's "
                "edge): feeders %s, consumers %s (None = not selected)",
                node,
                [(n, n in moved) for n in ins],
                [(n, n in moved) for n in outs],
            )
    return SelectionSplit(moved, sources, sinks, sorted(glue_out))


def is_glue(node_id: str, manual_nodes: dict) -> bool:
    """Whether *node_id* is a glue node (always a stored row)."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id)) or {}
    return meta.get("type") == "glueNode"


@dataclass
class PlannedPort:
    """One port an extraction creates, and how its crossing edges attach."""

    direction: str  # INPUT_PORT_NODE or OUTPUT_PORT_NODE
    name: str
    #: The crossing edges this port carries.
    edges: list[dict] = field(default_factory=list)


def plan_boundary(
    crossing: list[dict], is_moved, var_label_of, label_of, is_glue_node=lambda _n: False
) -> list[PlannedPort]:
    """The ports a selection needs: one per source crossing the boundary, in a
    stable order. A source feeding several nodes across the boundary is one
    port; two sources are two ports.

    *is_moved(node id)* says whether a node is in the selection.
    *var_label_of(node id)* is its variable type or ``None``; *label_of(node
    id)* its display name. A port is named after the variable crossing, else
    the node outside the selection for an input (a PathInput, a Parameter) or
    the source for an output. An input fed by a glue node (*is_glue_node*) is
    named after the argument it feeds: the glue is this situation's adapter,
    the argument is what any reuser supplies (user decision 2026-11-19).
    """
    grouped: dict[tuple, PlannedPort] = {}
    for edge in crossing:
        source, target = edge.get("source") or "", edge.get("target") or ""
        direction = OUTPUT_PORT_NODE if is_moved(source) else INPUT_PORT_NODE
        key = (direction, source, edge.get("sourceHandle"))
        planned = grouped.get(key)
        if planned is None:
            argument = handle_name(edge.get("targetHandle"), IN_HANDLE_PREFIX)
            if direction == INPUT_PORT_NODE and argument and is_glue_node(source):
                name = argument
            else:
                name = var_label_of(source) or var_label_of(target) or label_of(source)
            planned = grouped[key] = PlannedPort(direction, name)
        planned.edges.append(edge)

    ordered = sorted(grouped.values(), key=lambda p: (p.direction, p.name))
    taken: dict[str, set[str]] = {INPUT_PORT_NODE: set(), OUTPUT_PORT_NODE: set()}
    for planned in ordered:
        planned.name = unique_port_name(planned.name, taken[planned.direction])
        taken[planned.direction].add(planned.name)
    return ordered


def unique_port_name(name: str, taken: "set[str]") -> str:
    """*name*, suffixed if a port of that direction already has it."""
    if name not in taken:
        return name
    suffix = 2
    while f"{name}_{suffix}" in taken:
        suffix += 1
    return f"{name}_{suffix}"


def find_reentry(crossing: list[dict], edges: list[dict], is_moved) -> "list[str] | None":
    """A path leaving the selection and coming back into it, or ``None``.

    Selecting B and D but not C in ``B -> C -> D`` is such a path: the submodule
    would feed and read the same outside node (user decision 2026-11-03: refuse).
    """
    outgoing: dict[str, list[str]] = {}
    for edge in edges:
        outgoing.setdefault(edge.get("source") or "", []).append(edge.get("target") or "")
    for edge in crossing:
        start = edge.get("source") or ""
        if not is_moved(start):
            continue
        stack: list[list[str]] = [[start, edge.get("target") or ""]]
        seen: set[str] = set()
        while stack:
            path = stack.pop()
            node = path[-1]
            if is_moved(node):
                return path
            if node in seen:
                continue
            seen.add(node)
            stack.extend(path + [next_node] for next_node in outgoing.get(node, []))
    return None


# --- A placement's badges (GitHub #27, user decisions 2026-11-19) -----------
#
# The submodule node on a parent canvas says two things a step inside can't:
#
# - a port of THIS placement with no line on the parent (an error: what the
#   port's steps take or make goes nowhere), :func:`open_ports_of_placement`;
# - steps inside that are disconnected (a warning while something inside can
#   still run end to end, an error when nothing can),
#   :func:`runnable_routes`.

PATH_INPUT_NODE = "pathInputNode"
FUNCTION_NODE = "functionNode"


def open_ports_of_placement(
    use_id: str, interface: dict, edges, defaulted: "set[str] | frozenset" = frozenset()
) -> dict:
    """``{"inputs": [...], "outputs": [...]}``: the ports of placement *use_id*
    with no line on the canvas that places it.

    *interface* is :func:`ports_of_scope` for the placement's submodule (its
    order is kept); *edges* is what that parent canvas draws. Per placement, by
    what the parent canvas shows: a second placement's lines don't fill this
    one's ports on screen, even though one wiring is shared. An input port
    named in *defaulted* has a default, so it is never open."""
    fed_in: set[str] = set()
    fed_out: set[str] = set()
    for edge in edges:
        if edge.get("target") == use_id:
            name = handle_name(edge.get("targetHandle"), IN_HANDLE_PREFIX)
            if name:
                fed_in.add(name)
        if edge.get("source") == use_id:
            name = handle_name(edge.get("sourceHandle"), OUT_HANDLE_PREFIX)
            if name:
                fed_out.add(name)
    return {
        "inputs": [
            p for p in interface.get("inputs", []) if p not in fed_in and p not in defaulted
        ],
        "outputs": [p for p in interface.get("outputs", []) if p not in fed_out],
    }


def runnable_routes(
    canvas_id: str,
    canvases: dict,
    child_of_use: dict,
    *,
    _memo: "dict | None" = None,
    _seen: tuple = (),
) -> frozenset:
    """THE answer to "can anything inside this submodule run end to end?".

    ``{(start, output port name)}``: every output node of *canvas_id* reached
    from a start through steps that are not disconnected. A start is an input
    node (its port name) or a PathInput on the canvas (``None``: a library that
    loads its own data). Empty: nothing inside runs from start to finish.

    *canvases* is ``{canvas id: (nodes, edges)}``, what each submodule canvas
    draws (``scope_filter.resolve_scope_view``; a function node carries
    ``data.disconnected``). *child_of_use* is ``{use id: submodule id}`` for
    every placement. A nested placement is passed through: a line into its
    ``in__a`` continues out of each ``out__b`` that its own submodule routes
    ``a`` (or an inner PathInput) to, so nesting is traced, not assumed.

    Variables, Parameters, glue and Merge nodes pass a route on; only a
    disconnected function stops it (user decision 2026-11-19).
    """
    from collections import deque

    from scistack_gui.ids import out_handle

    memo = {} if _memo is None else _memo
    if canvas_id in memo:
        return memo[canvas_id]
    if canvas_id in _seen:
        logger.warning("[ports] runnable_routes: placement cycle through %s; stopped", canvas_id)
        return frozenset()
    seen = (*_seen, canvas_id)
    nodes, edges = canvases.get(canvas_id, ((), ()))
    by_id = {n["id"]: n for n in nodes}
    out_edges: dict[str, list[dict]] = {}
    for edge in edges:
        out_edges.setdefault(edge.get("source") or "", []).append(edge)

    def nested(use_id: str) -> frozenset:
        return runnable_routes(
            child_of_use[use_id], canvases, child_of_use, _memo=memo, _seen=seen
        )

    queue: deque = deque()

    def push_from(node_id: str, start, only_handle: "str | None" = None) -> None:
        for edge in out_edges.get(node_id, ()):
            if only_handle is None or edge.get("sourceHandle") == only_handle:
                queue.append((edge.get("target") or "", start, edge.get("targetHandle")))

    for node in nodes:
        node_type = node.get("type")
        if node_type == INPUT_PORT_NODE:
            push_from(node["id"], (node.get("data") or {}).get("label"))
        elif node_type == PATH_INPUT_NODE:
            push_from(node["id"], None)
    # A nested placement that loads its own data starts a route too.
    for use_id in out_edges:
        if use_id in child_of_use:
            for start, out_name in nested(use_id):
                if start is None:
                    push_from(use_id, None, out_handle(out_name))

    routes: set = set()
    blocked: set[str] = set()
    visited: set = set()
    while queue:
        node_id, start, handle = queue.popleft()
        is_use = node_id in child_of_use
        key = (node_id, start, handle if is_use else None)
        if key in visited:
            continue
        visited.add(key)
        if is_use:
            argument = handle_name(handle, IN_HANDLE_PREFIX)
            for inner_start, out_name in nested(node_id):
                if inner_start == argument:
                    push_from(node_id, start, out_handle(out_name))
            continue
        node = by_id.get(node_id)
        if node is None:
            continue
        data = node.get("data") or {}
        if node.get("type") == OUTPUT_PORT_NODE:
            routes.add((start, data.get("label")))
            continue
        if node.get("type") == FUNCTION_NODE and data.get("disconnected"):
            blocked.add(data.get("label") or node_id)
            continue
        push_from(node_id, start)

    result = frozenset(routes)
    memo[canvas_id] = result
    logger.info(
        "[ports] runnable_routes(%s): %d route(s) start -> output port %s; "
        "stopped at disconnected step(s) %s",
        canvas_id,
        len(result),
        sorted(result, key=lambda r: (r[0] or "", r[1] or "")),
        sorted(blocked),
    )
    return result
