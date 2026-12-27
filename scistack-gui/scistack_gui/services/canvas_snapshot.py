"""
A canvas as data: the one owner of "copy what a pipeline's canvas shows".

``capture`` reads one or more scopes (or a selection inside one) into a
:class:`CanvasSnapshot` of plain data; ``apply`` writes a snapshot into a
target scope with fresh ids. Every copy of canvas state goes through this
pair (plan ``.claude/plan-portability.md`` Stage 2):

* duplicate a pipeline / paste a selection (``scope_service._clone_nodes``):
  capture + apply in one database;
* export a pipeline (``portability_service``): capture + :meth:`to_dict`;
* import it, here or in another database: :meth:`from_dict` + apply.

Before this module, export/import re-implemented a weaker copy of the
duplicate path: settings on nodes that had run were dropped, intent
statements and hides never travelled, and ids were minted ad hoc.

**What a snapshot holds is what the canvas shows**, read from the RESOLVED
graph (``pipeline_service.get_pipeline_graph``), so a node that exists only
because of run history is captured like any other. ``apply`` always writes
manual nodes: the copy never depends on history the target may not have
(a copy in the same database graduates onto that history again on its next
build, exactly as duplicating always did).

Settings travel as intent STATEMENTS (``intent_store.resolved_statements``:
as resolved in the source scope, written at the target's), plus whatever is
left in a node's legacy config blob. A snapshot is pure data, so a later
transformation (Stage 6's schema-key remap) is a function over it, applied
before ``apply``.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)

PIPELINE_NODE = "pipelineNode"


@dataclass
class NodeSnap:
    node_id: str
    pipeline_id: str
    node_type: str
    label: str
    x: float = 0.0
    y: float = 0.0
    #: Whether the source had a SAVED position (else the frontend lays the
    #: node out itself, and (x, y) is only a fallback).
    has_position: bool = False
    #: Whether the source node was a manual row (vs. drawn from history).
    manual: bool = False
    #: What is left in the node's legacy config blob once every aspect that
    #: lives as a statement is removed (:func:`_blob_leftovers`). Statements
    #: are the authority for everything else.
    config: dict = field(default_factory=dict)
    #: Intent statements about the node, minus subject and scope:
    #: ``{subject_kind, aspect, key, value, surface, stated_at}``, and ``tab``
    #: for a submodule step's level, locations and filters, which each tab has
    #: its own of (``domain.tabs.settings_scopes``).
    statements: list[dict] = field(default_factory=list)


@dataclass
class UseSnap:
    """A placed submodule (a ``pipelineNode`` on the parent's canvas)."""

    use_id: str
    parent_pipeline_id: str
    child_pipeline_id: str
    binding: dict = field(default_factory=dict)
    x: float = 0.0
    y: float = 0.0


@dataclass
class EdgeSnap:
    source: str
    target: str
    source_handle: "str | None" = None
    target_handle: "str | None" = None


@dataclass
class BoundarySnap:
    """A connection INTO a copied node from one left out of the selection."""

    target: str
    source_type: str
    source_label: str
    source_handle: "str | None" = None
    target_handle: "str | None" = None


@dataclass
class HideSnap:
    """A hidden edge, as stored (endpoints are the SOURCE's ids: a hide
    matches a connection by its stored endpoints, so a same-database copy
    takes them verbatim -- see ``scope_service._clone_nodes``)."""

    pipeline_id: str
    edge_id: str
    source: str
    target: str
    source_handle: "str | None" = None
    target_handle: "str | None" = None


@dataclass
class CanvasSnapshot:
    nodes: list[NodeSnap] = field(default_factory=list)
    uses: list[UseSnap] = field(default_factory=list)
    edges: list[EdgeSnap] = field(default_factory=list)
    hides: list[HideSnap] = field(default_factory=list)
    #: Only for a paste in this session; not part of :meth:`to_dict` (an
    #: export captures whole pipelines, which have none).
    boundary: list[BoundarySnap] = field(default_factory=list)
    #: ``(pipeline_id, direction, var_type)``

    def to_dict(self) -> dict:
        # Sorted, so the same canvas always writes the same document: the
        # graph's node order follows the append-only views' row order (WP A3),
        # which is not stable between reads (an exported library differed
        # between two exports of an unchanged canvas, 2026-12-08).
        def _key(d: dict) -> str:
            return json.dumps(d, sort_keys=True, default=str)

        return {
            "nodes": sorted((asdict(n) for n in self.nodes), key=_key),
            "uses": sorted((asdict(u) for u in self.uses), key=_key),
            "edges": sorted((asdict(e) for e in self.edges), key=_key),
            "hides": sorted((asdict(h) for h in self.hides), key=_key),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "CanvasSnapshot":
        return cls(
            nodes=[NodeSnap(**n) for n in data.get("nodes", [])],
            uses=[UseSnap(**u) for u in data.get("uses", [])],
            edges=[EdgeSnap(**e) for e in data.get("edges", [])],
            hides=[HideSnap(**h) for h in data.get("hides", [])],
        )

    def describe(self) -> str:
        return (
            f"{len(self.nodes)} node(s), {len(self.uses)} use(s), "
            f"{len(self.edges)} edge(s), {len(self.hides)} hide(s), "
            f"{sum(len(n.statements) for n in self.nodes)} statement(s)"
        )


# ---------------------------------------------------------------------------
# Capture
# ---------------------------------------------------------------------------


def _blob_leftovers(config: dict) -> dict:
    """*config* minus every key whose aspect lives in the intent store
    (``intent_store.NODE_CONFIG_KEYS``, ``SCHEMA_LOCATION_KEYS``): those are
    captured as statements, resolved for the source scope, and replaying the
    blob's overlay too could write a different scope's value."""
    from scistack_gui.stores.intent_store import NODE_CONFIG_KEYS, SCHEMA_LOCATION_KEYS

    graduated = set(NODE_CONFIG_KEYS.values()) | set(SCHEMA_LOCATION_KEYS)
    return {k: v for k, v in (config or {}).items() if k not in graduated}


def _statement_dict(st) -> dict:
    return {
        "subject_kind": st.subject_kind,
        "aspect": st.aspect,
        "key": st.key,
        "value": st.value,
        "surface": st.surface,
        "stated_at": st.stated_at,
    }


def _captured_statements(db, node_id: str, canvas: str, captured_tabs: "dict[str, str]") -> list[dict]:
    """*node_id*'s statements as data. *captured_tabs* (``{tab: scope}``): the
    captured tabs that keep their own settings for *canvas*; each travels.
    With none captured (a submodule on its own) the asking tab's do."""
    from scidb.provenance.intent import ASPECT_SCHEMA_LOCATION
    from scistack_gui.ids import strip_placement
    from scistack_gui.stores import intent_store

    out = [_statement_dict(st) for st in intent_store.resolved_statements(db, node_id, canvas)]
    if not captured_tabs:
        return out
    out = [s for s in out if s["aspect"] != ASPECT_SCHEMA_LOCATION]
    tab_of = {scope: tab for tab, scope in captured_tabs.items()}
    for st in intent_store.load_statements(
        db, aspect=ASPECT_SCHEMA_LOCATION, subject_refs=[strip_placement(node_id)], scopes=list(tab_of)
    ):
        if st.scope in tab_of:
            out.append({**_statement_dict(st), "tab": tab_of[st.scope]})
    return out


def capture(db, pipeline_ids: list[str], node_ids: "list[str] | None" = None) -> CanvasSnapshot:
    """Read the canvas of each pipeline in *pipeline_ids* (its OWN content,
    never recursing; pass the closure to get submodules too).

    *node_ids* restricts the capture to a selection; only valid with a single
    pipeline. An edge is kept only when both endpoints are captured, and a
    hide only when both its endpoints are among the captured nodes.
    """
    from scistack_gui import ids
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps
    from scistack_gui.services.pipeline_service import get_pipeline_graph

    if node_ids is not None and len(pipeline_ids) != 1:
        raise ValueError("capture: a node selection needs exactly one pipeline")
    wanted = None if node_ids is None else set(node_ids)

    from scistack_gui.domain.tabs import settings_scopes

    snap = CanvasSnapshot()
    for pid in pipeline_ids:
        captured_tabs = {
            tab: scope for tab, scope in settings_scopes(db, pid).items()
            if tab in pipeline_ids and scope != pid
        }
        # Structure only: the step verdicts are most of a build, and unread here.
        graph = get_pipeline_graph(db, pid, run_states=False)
        # Read AFTER the graph build: building graduates manual nodes onto
        # their history-derived twins and MOVES their saved positions (and
        # manual rows) to the placed id (layout.graduate_manual_node). A read
        # taken before the build still has them under the old manual id.
        manual = ps.get_manual_nodes(db, pid)
        positions = layout_store.read_positions_by_scope().get(pid, {})
        uses_by_id = {u["use_id"]: u for u in ps.get_pipeline_uses(db, pid)}
        # One batched read per pipeline (keyed by bare id), never one per node:
        # get_node_config rebuilds the whole statement overlay on every call.
        configs = ps.get_node_configs(db, pid)
        captured: set[str] = set()

        for node in graph["nodes"]:
            nid = node["id"]
            if wanted is not None and nid not in wanted:
                continue
            # A position may be keyed by the graph's id, the bare id, or the
            # placed id a graduation wrote (`{bare}::{pipeline}`) -- the
            # placement-id lookup trap (ids.py). Try all three.
            bare = ids.strip_placement(nid)
            pos = (
                positions.get(nid)
                or positions.get(bare)
                or positions.get(ids.placement_id(bare, pid))
            )
            if node["type"] == PIPELINE_NODE:
                use = uses_by_id.get(nid)
                if use is None:
                    logger.warning("[canvas_snapshot] %s: placed submodule %s has no use row", pid, nid)
                    continue
                p = pos or {"x": 0.0, "y": 0.0}
                snap.uses.append(
                    UseSnap(nid, pid, use["child_pipeline_id"], dict(use["binding"] or {}), p["x"], p["y"])
                )
                captured.add(nid)
                continue
            label = (
                manual.get(nid, {}).get("label")
                or manual.get(bare, {}).get("label")
                or node.get("data", {}).get("label", "")
            )
            p = pos or {"x": 0.0, "y": 0.0}
            snap.nodes.append(
                NodeSnap(
                    node_id=nid,
                    pipeline_id=pid,
                    node_type=node["type"],
                    label=label,
                    x=p["x"],
                    y=p["y"],
                    has_position=pos is not None,
                    manual=nid in manual or bare in manual,
                    config=_blob_leftovers(configs.get(bare, {})),
                    statements=_captured_statements(db, nid, pid, captured_tabs),
                )
            )
            captured.add(nid)

        for e in graph["edges"]:
            if e["source"] in captured and e["target"] in captured:
                snap.edges.append(
                    EdgeSnap(e["source"], e["target"], e.get("sourceHandle"), e.get("targetHandle"))
                )

        if wanted is not None:
            by_id = {n["id"]: n for n in graph["nodes"]}
            snap.boundary = [
                BoundarySnap(
                    e["target"],
                    by_id[e["source"]]["type"],
                    (by_id[e["source"]].get("data") or {}).get("label") or "",
                    e.get("sourceHandle"),
                    e.get("targetHandle"),
                )
                for e in graph["edges"]
                if e["target"] in captured and e["source"] not in captured and e["source"] in by_id
            ]
        captured_bare = {ids.strip_placement(n) for n in captured}
        for hide in ps.list_hidden_edges(db, pid):
            src = ids.strip_placement(hide.get("source") or "")
            tgt = ids.strip_placement(hide.get("target") or "")
            if wanted is not None and not (src in captured_bare and tgt in captured_bare):
                continue
            snap.hides.append(
                HideSnap(
                    pid,
                    hide["edge_id"],
                    hide.get("source") or "",
                    hide.get("target") or "",
                    hide.get("source_handle"),
                    hide.get("target_handle"),
                )
            )

    unpositioned = [n.node_id for n in snap.nodes if not n.has_position]
    logger.info(
        "[canvas_snapshot] capture %s: %s; %d node(s) without a saved position%s",
        pipeline_ids,
        snap.describe(),
        len(unpositioned),
        f" (e.g. {unpositioned[:3]})" if unpositioned else "",
    )
    return snap


# ---------------------------------------------------------------------------
# Apply
# ---------------------------------------------------------------------------


def apply(
    db,
    snap: CanvasSnapshot,
    pipeline_map: "dict[str, str]",
    *,
    translation: "tuple[float, float]" = (0.0, 0.0),
    include_hides: bool = True,
    node_id_for: "Callable[[NodeSnap], str] | None" = None,
    use_id_for: "Callable[[UseSnap], str] | None" = None,
) -> dict[str, str]:
    """Write *snap* with fresh ids; return ``{old_id: new_id}``.

    *pipeline_map* sends each captured pipeline id to the target pipeline id;
    a node, use, edge or hidden port whose pipeline is not in the map is
    skipped (an import that REUSES an identical local pipeline leaves that
    pipeline's own content alone). Use children are mapped too, falling back
    to the captured child id (a same-database paste places the SAME
    submodule). *translation* offsets every position. *include_hides* writes
    the hidden edges (meaningful only where the hidden connections exist,
    i.e. in the same database). *node_id_for* / *use_id_for* give each node
    / placed submodule a DERIVED id instead of a fresh one (a library
    pipeline's re-sync must write the same ids every time:
    ``ids.library_node_id`` / ``ids.library_use_id``).
    """
    from scidb.provenance.intent import ASPECT_SCHEMA_LOCATION, SURFACE_STORE, Statement

    from scistack_gui import ids
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import layout as layout_store
    from scistack_gui.stores import pipeline_store as ps

    dx, dy = translation
    old_to_new: dict[str, str] = {}
    n_statements = 0

    for n in snap.nodes:
        target_pid = pipeline_map.get(n.pipeline_id)
        if target_pid is None:
            continue
        new_id = node_id_for(n) if node_id_for else ids.new_manual_node_id(n.node_type, n.label)
        old_to_new[n.node_id] = new_id
        ps.write_manual_node(db, new_id, n.node_type, n.label, target_pid)
        if n.config:
            ps.update_node_config(db, new_id, n.config)
        rows, settings = [], []
        for s in n.statements:
            tab = pipeline_map.get(s.get("tab"))
            st = Statement(
                subject_kind=s["subject_kind"],
                subject_ref=new_id,
                aspect=s["aspect"],
                value=s["value"],
                key=s.get("key"),
                scope=f"{target_pid}@{tab}" if tab else target_pid,
                surface=s.get("surface") or SURFACE_STORE,
                stated_at=s.get("stated_at"),
            )
            # A library's are its canvas's, one for every tab.
            per_tab = st.aspect == ASPECT_SCHEMA_LOCATION and not tab and node_id_for is None
            (settings if per_tab else rows).append(st)
        if rows:
            intent_store.put_statements(db, rows)
        n_statements += len(rows)
        if settings:
            n_statements += intent_store.put_locations_on(db, target_pid, settings)
        layout_store.write_node_position(new_id, n.x + dx, n.y + dy, pipeline_id=target_pid)

    for u in snap.uses:
        parent = pipeline_map.get(u.parent_pipeline_id)
        if parent is None:
            continue
        child = pipeline_map.get(u.child_pipeline_id, u.child_pipeline_id)
        new_use = ps.add_pipeline_use(
            db, parent, child, dict(u.binding), use_id=use_id_for(u) if use_id_for else None
        )
        old_to_new[u.use_id] = new_use
        layout_store.write_node_position(new_use, u.x + dx, u.y + dy, pipeline_id=parent)

    n_edges = 0
    for e in snap.edges:
        src, tgt = old_to_new.get(e.source), old_to_new.get(e.target)
        if src is None or tgt is None:
            continue
        ps.write_manual_edge(
            db,
            {
                "id": ids.new_manual_edge_id(),
                "source": src,
                "target": tgt,
                "sourceHandle": e.source_handle,
                "targetHandle": e.target_handle,
            },
        )
        n_edges += 1

    n_hides = 0
    if include_hides:
        for h in snap.hides:
            target_pid = pipeline_map.get(h.pipeline_id)
            if target_pid is None:
                continue
            ps.hide_edge(
                db, h.edge_id, h.source, h.target, h.source_handle, h.target_handle, target_pid
            )
            n_hides += 1

    logger.info(
        "[canvas_snapshot] apply -> %s: %d node/use id(s), %d statement(s), "
        "%d edge(s), %d hide(s)",
        sorted(set(pipeline_map.values())),
        len(old_to_new),
        n_statements,
        n_edges,
        n_hides,
    )
    return old_to_new


# ---------------------------------------------------------------------------
# Content signature (import's reuse-or-fork decision)
# ---------------------------------------------------------------------------


def _canon(value: Any) -> str:
    import json

    return json.dumps(value if value is not None else {}, sort_keys=True, default=str)


def signature(snap: CanvasSnapshot, pipeline_id: str, child_identity: "dict[str, str]") -> tuple:
    """An order-independent fingerprint of one pipeline's OWN content in
    *snap*, comparable across databases: nodes by (type, label, settings,
    statements), edges by their endpoints' (type, label), uses by the
    RESOLVED child identity (*child_identity*: captured child id -> local id),
    hidden ports. Ids, scopes and timestamps are left out -- they never match
    across a database boundary.

    Both sides of import's comparison are snapshots (the document's, and a
    fresh capture of the local pipeline), so the two can never be computed
    by different rules.
    """
    label_of: dict[str, tuple] = {}
    nodes = set()
    for n in snap.nodes:
        if n.pipeline_id != pipeline_id:
            continue
        label_of[n.node_id] = (n.node_type, n.label)
        stmts = sorted(
            _canon({k: s.get(k) for k in ("subject_kind", "aspect", "key", "value")})
            for s in n.statements
            if not s.get("tab")  # a tab's own settings are not the submodule's content
        )
        nodes.add((n.node_type, n.label, _canon(n.config), tuple(stmts)))
    uses = set()
    for u in snap.uses:
        if u.parent_pipeline_id != pipeline_id:
            continue
        child = child_identity.get(u.child_pipeline_id, u.child_pipeline_id)
        label_of[u.use_id] = (PIPELINE_NODE, child)
        uses.add((child, _canon(u.binding)))
    edges = frozenset(
        (label_of[e.source], label_of[e.target], e.source_handle, e.target_handle)
        for e in snap.edges
        if e.source in label_of and e.target in label_of
    )
    return (frozenset(nodes), edges, frozenset(uses))


# ---------------------------------------------------------------------------
# Which tables travel how
# ---------------------------------------------------------------------------

PORTABILITY_CLASSES = ("canvas", "global", "history")


def table_portability() -> dict[str, str]:
    """``{table: class}`` for every GUI table, read from each owner module's
    ``PORTABILITY`` (one owner per table, as ``history.tracked_tables`` reads
    ``UNDOABLE_TABLES``). The guard test ``test_every_gui_table_is_classified``
    fails when a new table is not classified, so nothing is left out of an
    export by accident."""
    from scistack_gui.stores import history
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import layout
    from scistack_gui.stores import node_wiring
    from scistack_gui.stores import pipeline_store

    out: dict[str, str] = {}
    for module in (pipeline_store, intent_store, node_wiring, layout, history):
        out.update(module.PORTABILITY)
    return out


# ---------------------------------------------------------------------------
# Into another schema (portability Stage 6)
# ---------------------------------------------------------------------------


def remap_schema_keys(snap: CanvasSnapshot, key_map, report) -> CanvasSnapshot:
    """*snap* with every schema key renamed through *key_map*
    (``scidb.project.schema_map.KeyMap``) -- a pure function over the data, applied
    before :func:`apply`, so the canvas lands in the recipient's schema.

    Two places name schema keys: a node's location statement (its stated
    iteration level and its location selection) and a placed submodule's
    binding (``key_map`` both sides, since child and parent are both
    exporter pipelines, and the ``iterate`` overrides keyed by key). What the map drops or flags goes to
    *report* (``schema_map.MapReport``).
    """
    from dataclasses import replace

    from scidb.provenance.intent import ASPECT_SCHEMA_LOCATION

    if key_map is None or key_map.is_identity:
        return snap

    nodes = []
    for n in snap.nodes:
        statements = []
        for s in n.statements:
            if s.get("aspect") == ASPECT_SCHEMA_LOCATION and isinstance(s.get("value"), dict):
                where = f"node {n.label} ({n.pipeline_id})"
                s = {**s, "value": remap_location_value(s["value"], key_map, where, report)}
            statements.append(s)
        nodes.append(replace(n, statements=statements))

    uses = []
    for u in snap.uses:
        where = f"submodule use {u.use_id} ({u.parent_pipeline_id})"
        # Child and parent are both the exporter's pipelines: both sides map.
        binding = remap_binding(u.binding, key_map, where, report, child_side=True)
        uses.append(replace(u, binding=binding))

    out = replace(snap, nodes=nodes, uses=uses)
    logger.info(
        "[canvas_snapshot] remapped into another schema (%s)", key_map.describe()
    )
    return out


def remap_location_value(value: dict, key_map, where: str, report) -> dict:
    """A node's ``schema_location`` statement value with every key it names
    renamed through *key_map*: the stated level, the location selection and
    the ``where=`` filters (``intent_store.SCHEMA_LOCATION_KEYS``). The ONE
    remap of that value: an import's snapshot and an in-place key change
    both call it."""
    out = dict(value)
    if "schemaLevel" in out:
        out["schemaLevel"] = key_map.level(out["schemaLevel"], where, report)
    if out.get("schemaSelection"):
        out["schemaSelection"] = key_map.locations(out["schemaSelection"], where, report)
    if out.get("whereFilters"):
        out["whereFilters"] = key_map.where_filters(out["whereFilters"], where, report)
    return out


def remap_binding(binding: "dict | None", key_map, where: str, report, *, child_side: bool) -> dict:
    """A placed submodule's binding with its keys renamed: ``key_map``'s
    parent side (the project's keys) always, its child side only when
    *child_side* (the child pipeline speaks the same keys -- not a library
    pipeline, whose native keys are its own), and the ``iterate`` overrides,
    which are keyed by parent-side names."""
    binding = dict(binding or {})
    if binding.get("key_map"):
        mapped = {}
        for child_key, parent_key in binding["key_map"].items():
            c = key_map.key(child_key) if child_side else child_key
            p = key_map.key(parent_key)
            key_map.flag_retired([parent_key, *([child_key] if child_side else [])], where, report)
            if c is None or p is None:
                report.dropped.append((where, f"{child_key}->{parent_key}"))
                continue
            mapped[c] = p
        binding["key_map"] = mapped
    if binding.get("iterate"):
        # {key: values}: keys renamed; the values are the dataset's levels.
        before = set(binding["iterate"])
        binding["iterate"] = key_map.table(binding["iterate"], where, report) or {}
        if not key_map.in_place and any(key_map.key(k) != k for k in before):
            report.flagged.append(
                (where, "iteration-value overrides name the exporter's levels; review them")
            )
    return binding


def rename_schema_keys_in_place(db, key_map, report) -> dict:
    """The project's OWN keys changed (``scidb.project.key_rename``): every
    canvas statement and submodule binding that names a key, renamed where it
    is stored. What a library pipeline says is in the library's own keys and
    is left alone (its placement's binding maps them). Returns
    ``{"statements": n, "bindings": n}`` rewritten."""
    from dataclasses import replace

    from scidb.provenance.intent import ASPECT_SCHEMA_LOCATION
    from scistack_gui.stores import intent_store, pipeline_store

    if key_map.is_identity:
        return {"statements": 0, "bindings": 0}
    library = {r["pipeline_id"] for r in pipeline_store.list_library_pipelines(db)}

    changed = []
    for s in intent_store.load_statements(db, aspect=ASPECT_SCHEMA_LOCATION):
        if s.scope in library or not isinstance(s.value, dict):
            continue
        where = f"node {s.subject_ref} ({s.scope})"
        try:
            value = remap_location_value(s.value, key_map, where, report)
        except (TypeError, ValueError) as exc:
            # A stored value this cannot read is left as it is and named,
            # rather than stopping every other node's rename.
            logger.warning("[canvas_snapshot] %s: settings not renamed: %s", where, exc)
            report.flagged.append((where, f"settings could not be read ({exc}); not renamed"))
            continue
        if value != s.value:
            changed.append(replace(s, value=value))
    intent_store.put_statements(db, changed)

    bindings = 0
    for u in pipeline_store.get_pipeline_uses(db):
        if u["parent_pipeline_id"] in library:
            continue
        where = f"submodule use {u['use_id']} ({u['parent_pipeline_id']})"
        binding = remap_binding(
            u["binding"], key_map, where, report,
            child_side=u["child_pipeline_id"] not in library,
        )
        if binding != (u["binding"] or {}):
            pipeline_store.update_use_binding(db, u["use_id"], binding)
            bindings += 1

    out = {"statements": len(changed), "bindings": bindings}
    logger.info(
        "[canvas_snapshot] renamed keys in place (%s): %s; library pipelines skipped: %s",
        key_map.describe(), out, sorted(library),
    )
    return out
