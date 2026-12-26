"""
The pipeline graph: React Flow nodes and edges built from the database, the
registries and the stored canvas (``build_graph``), plus the node-identity
and function-signature helpers other services share.

Node types:
  - "variableNode": a named variable type (RawEMG, FilteredEMG, ...)
  - "functionNode": a pipeline function (bandpass_filter, ...)

Positions are set to (0, 0) here; the layout endpoint overwrites them with
saved positions, and the frontend assigns dagre positions for new nodes.
"""

import logging
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass

from scidb.store.database import DatabaseManager
from scidb.model.roles import endpoint_kind

from scistack_gui.domain.tabs import asked_from_its_tab

from scistack_gui.stores import layout as layout_store
from scistack_gui.project import registry
from scistack_gui.ids import (
    ROOT_SCOPE,
    fn_node_id,
    handle_name,
    legacy_fn_node_id,
    var_node_id,
)

logger = logging.getLogger(__name__)


def fn_params_from_registry(fn_name: str) -> list[str]:
    """Return non-private parameter names from the registered function's
    signature, read through ``registry.function_arguments`` (the GUI's one
    reader: user code, library references such as ``pandas.read_csv``, and
    MATLAB functions)."""
    return [a.name for a in fn_arguments(fn_name) if not a.private]


def fn_arguments(fn_name: str) -> list:
    """``registry.function_arguments``, ``[]`` when unknown."""
    return registry.function_arguments(fn_name) or []


def _entities_file_name() -> "str | None":
    """The entities file this project reads (``registry._config``), as text."""
    cfg = registry._config
    return str(cfg.entities_file) if cfg is not None and cfg.entities_file is not None else None


def _figure_output_setting(data: dict, fed_ports=()) -> dict:
    """A ``plot_`` node's Output section, from its graph data: where its figure
    is saved and what it is called (``pathoutput_inputs.figure_output``, as a
    run reads it), the defaults, and the project's plot folder. *fed_ports*: the
    arguments a line is drawn into, glue included."""
    from scidb import DEFAULT_FIGURE_TEMPLATE, FIGURE_PATH_PARAM, default_output_name
    from scifor.project.outputs import plot_folder

    from scistack_gui.domain.pathoutput_inputs import figure_output

    name = data["label"]
    fed = {p for p, t in (data.get("input_params") or {}).items() if t} | set(fed_ports)
    output = figure_output(
        name, registry.python_function(name), fn_params_from_registry(name),
        fed | set(data.get("constant_params") or []),
        data.get("pathOutputs"), data.get("pathOutputNames"), data.get("pathOutputFormats"),
    ) or {"param": None, "template": DEFAULT_FIGURE_TEMPLATE, "name": default_output_name(name),
          "formats": [], "stated": False}
    stated = list(data.get("pathOutputs") or {})
    return {
        **output,
        # The key the setting is stored under: the one it has, else the section's own.
        "key": output["param"] if output["param"] in stated else (stated[0] if stated else FIGURE_PATH_PARAM),
        "default_template": DEFAULT_FIGURE_TEMPLATE,
        "default_name": default_output_name(name),
        "folder": plot_folder(),
    }


def _build_matlab_fn_proxy(fn_name: str):
    """Build a MatlabFunctionIdentity proxy for use in check_node_state.

    Uses the source hash from the MATLAB registry so the proxy's ``.hash``
    matches what was stored at save time.
    """
    from scimatlab.bridge import MatlabFunctionIdentity

    from scistack_gui.matlab import registry as matlab_registry

    # The file's CURRENT hash, not the last scan's: a run hashes the file as
    # it is now, so a scan-time hash false-reds a just-run node after an edit.
    info = matlab_registry.current_matlab_function(fn_name, purpose="state check")
    # Native MATLAB multi-output (`[a,b,c] = fn(...)`) uses unpack_output=False
    # and is unpacked at runtime by the n_out>1 branch. unpack_output=True
    # is only for the rarer single-cell-array-return pattern.
    proxy = MatlabFunctionIdentity(info.source_hash, fn_name, unpack_output=False)
    logger.debug(
        "[pipeline] matlab proxy fn=%s source_hash=%s unpack=False hash=%s",
        fn_name,
        info.source_hash[:12],
        proxy.hash[:12],
    )
    proxy.__name__ = fn_name
    return proxy


#: Ambiguity signatures already reported in this process, so "two nodes are
#: wired identically" is said ONCE rather than on every graph build. The popup
#: still arrives with every response (the panel that shows it may have mounted
#: since), but the log — where a repeated warning is noise that buries the next
#: one — records it the first time only.
_AMBIGUITIES_LOGGED: set[str] = set()


def _should_log_ambiguity(signature: str) -> bool:
    """True the FIRST time this exact ambiguity is seen in this process.

    The popup is per response; the log line is per process. A graph build runs
    on every refresh and on every ``dag_updated``, so logging the same pair
    each time would bury whatever came next under a warning the reader has
    already acted on (or decided not to).
    """
    if signature in _AMBIGUITIES_LOGGED:
        return False
    _AMBIGUITIES_LOGGED.add(signature)
    return True


def _node_scope(db, node_id: str) -> str:
    """The scope a node sits in, for the ambiguity report."""
    from scistack_gui.stores import intent_store

    return intent_store.scope_of_node(db, node_id)


def _end_on_canvas_test(db, pipeline_id: str, nodes: list, manual_nodes: dict, positions_by_scope: dict):
    """``end_on_canvas(end)``: will this edge end be a node on *pipeline_id*'s
    canvas? The same membership ``resolve_scope_view`` applies later
    (``scope_filter._resolve_in_scope``), plus: the node is built at all, or
    is a placement drawn here. ``document_view`` uses it to prefer, among
    stored edges over one connection, the one that will be drawn."""
    from scistack_gui import ids
    from scistack_gui.domain.scope_filter import _resolve_in_scope
    from scistack_gui.stores import pipeline_store as _ps

    built = {str(ids.strip_placement(n["id"])) for n in nodes}
    uses_here = {u["use_id"] for u in _ps.get_pipeline_uses(db, pipeline_id)}

    def end_on_canvas(end: str) -> bool:
        if end in uses_here:
            return True
        if str(ids.strip_placement(end)) not in built:
            return False
        return _resolve_in_scope(end, pipeline_id, manual_nodes, positions_by_scope) is not None

    return end_on_canvas


#: ``(edge id, stage)`` already reported by :class:`_DrawnEdgeTracer`.
_LOST_EDGES_LOGGED: set[tuple[str, str]] = set()


class _DrawnEdgeTracer:
    """Diagnostic: a stored edge with both ends on the canvas being built must
    reach the response. Where one is lost, say at which stage and why.

    The client reported ``server_omitted`` for a PathInput -> glue edge on a
    parent canvas (scistack-debug.log 2026-11-18 11:57, GitHub #24), and no
    log line said which step of the build dropped it. Each stage is checked
    once per edge (WARN once per edge and stage, then DEBUG).
    """

    def __init__(self, pipeline_id: str, drawn: list, manual_nodes: dict, positions_by_scope: dict):
        from scistack_gui.domain.scope_filter import node_scope

        self.pipeline_id = pipeline_id
        self.manual_nodes = manual_nodes
        self.scope_of = lambda end: node_scope(end, manual_nodes, positions_by_scope)
        self.expected = {
            e["id"]: e
            for e in drawn
            if self.scope_of(e.get("source") or "") == pipeline_id
            and self.scope_of(e.get("target") or "") == pipeline_id
        }
        self.lost: set[str] = set()

    def check(self, stage: str, edges: list) -> None:
        from scistack_gui.domain.graph_builder import edge_connection_id

        present = {e.get("id") for e in edges}
        by_connection = {edge_connection_id(e, self.manual_nodes): e.get("id") for e in edges}
        for edge_id, e in self.expected.items():
            if edge_id in present or edge_id in self.lost:
                continue
            self.lost.add(edge_id)
            connection = edge_connection_id(e, self.manual_nodes)
            standing_in = by_connection.get(connection)
            why = (
                f"merged into {standing_in} (same connection {connection})"
                if standing_in
                else f"no edge over its connection {connection} survives; ends resolve to "
                f"{self.scope_of(e.get('source') or '')!r} / {self.scope_of(e.get('target') or '')!r}"
            )
            first = (edge_id, stage) not in _LOST_EDGES_LOGGED
            _LOST_EDGES_LOGGED.add((edge_id, stage))
            (logger.warning if first else logger.debug)(
                "[pipeline] drawn edge %s (%s -> %s, %s) on canvas %s lost at %s: %s",
                edge_id,
                e.get("source"),
                e.get("target"),
                e.get("targetHandle"),
                self.pipeline_id,
                stage,
                why,
            )


def identity_for_view(db, identity, view) -> "tuple[object, dict[str, set[str]]]":
    """``(identity, {node id: wirings})`` as the canvas's tab sees them.

    A step of a submodule on several tabs has run once per tab, each tab's
    connections a wiring of its own. "The wiring it has now" is then the asking
    tab's, never the newest run's: running 5x STS must not redraw 6MWT, and 5x
    STS must not show 6MWT's results as its own (2026-12-23: both submodules
    were green there with nothing connected).

    The dict holds each step whose connections on this tab differ from the
    project's as a whole, with the wirings this tab states: its verdict counts
    those runs only. A step this tab has never run keeps the shape of its newest
    run (its handles have to come from somewhere) but none of its results."""
    from dataclasses import replace

    from scistack_gui.domain import graph_builder as gb
    from scistack_gui import ids

    everywhere = view.project_wide
    if everywhere is view:
        return identity, {}
    from scistack_gui.services.execution_service import with_implicit_figure

    here, whole = view.wiring_list, everywhere.wiring_list

    def shape(edges) -> dict:
        ends: dict[str, set] = {}
        for e in edges:
            key = (e.get("source"), e.get("target"), e.get("targetHandle"))
            for end in key[:2]:
                ends.setdefault(str(ids.strip_placement(end or "")), set()).add(key)
        return ends

    ours, all_of = shape(here), shape(whole)
    stated: dict[str, set[str]] = {}
    current = {}
    for node_id, meta in view.manual_nodes.items():
        bare = str(ids.strip_placement(node_id))
        if meta.get("type") != "functionNode" or ours.get(bare) == all_of.get(bare):
            continue
        fn = meta.get("label")
        wirings = gb.document_wirings(
            node_id, fn, here, view.manual_nodes,
            # A plot_ step with no output drawn still records its figure.
            complete=lambda resolved, n=node_id, f=fn: with_implicit_figure(db, n, f, resolved),
        )
        stated[bare] = wirings
        ran = frozenset(w for w in wirings if (fn, w) in identity.node_by_wiring)
        parsed = ids.parse_fn_node_id(bare)
        if ran and parsed is not None:
            current[parsed] = ran
    if stated:
        logger.info(
            "[pipeline] tab %s connects %d step(s) its own way; judged on that wiring: %s",
            view.tab, len(stated), {n: sorted(w) for n, w in sorted(stated.items())},
        )
    return replace(identity, current_on_tab=current), stated


def ensure_node_identities(db):
    """Resolve and persist a node id for every wiring in history, for a
    caller that needs node ids WITHOUT building the whole graph. Returns the
    :class:`~scistack_gui.domain.node_identity.IdentityPlan`.

    **Why a Run path needs this.** A node id is no longer derivable from a
    wiring (D-2026-09-22-3), so anything that used to spell
    ``fn__{fn}__{wiring_id}`` now has to look one up — and a lookup only
    answers for a wiring some build has already seen.
    ``execution_service._scope_function_node_ids`` is the case: it lists the
    nodes a scope compiles, from history, and can legitimately reach a wiring
    written since the canvas last refreshed (a script run, a terminal MATLAB
    run, another window).

    Fabricating an id there would be the old bug wearing a new hat — two
    surfaces inventing an id for one node — so it asks here instead, and this
    runs the same ONE resolution `build_graph` does. Idempotent: on the
    common path every wiring is already associated and nothing is written.
    """
    from scistack_gui.domain.edge_view import effective_edges

    # Identity is global (node ids are shared across scopes), so every scope's
    # hides apply, as before edge_view.
    # Identity reads live and history together (live-vs-history.md, scopes).
    agg = build_aggregate(db, db.get_aggregated_variants(include_history=True))
    with _identity_turn():
        view = effective_edges(db, None, caller="ensure_node_identities")
        plan, _warnings = _resolve_node_identity(
            db, agg, view.wiring_list, view.manual_nodes, set(view.hidden_edge_ids)
        )
    return plan


def build_aggregate(db, scidb_agg: dict):
    """``get_aggregated_variants()`` → :class:`graph_builder.AggregatedData`.

    ONE conversion. It was written inline in ``build_graph`` and again, in a
    narrower form, in ``execution_service.disconnected_report_entries`` — and
    the narrow copy silently omitted the PathInput resolution, which is the
    difference between a hidden PathInput edge matching and not
    (``convert_scidb_path_inputs``). Identity resolution needs the same shape
    as both, so this is the moment to have one of it.

    PathInputs are keyed by DECLARED name, not by the parameter they fill:
    a PathInput's identity is its source declaration (see
    ``docs/claude/code-discovery-categories.md``), and the raw DB extraction
    knows nothing about source.
    """
    from scistack_gui.stores import node_wiring
    from scistack_gui.stores import pipeline_store as _store
    from scistack_gui.domain import graph_builder as gb

    agg = gb.aggregate_from_scidb(
        scidb_agg,
        registry.get_path_inputs_registry(),
        _store.path_input_history_index(db),
        registry.get_project_root(),
        path_input_renames=_store.path_input_rename_index(db),
    )
    # A call site holding several output types is split by what Runs claimed
    # together (scidb.provenance.graph.split_call_site_outputs) BEFORE anything
    # hashes a wiring, so every FnKey below has exactly one. Without it a
    # rewired node's call site hashed old+new outputs together and minted a
    # phantom node (scistack.log 2026-09-29).
    return gb.split_call_sites_by_claims(agg, node_wiring.claimed_wirings(db))


#: Serializes identity resolution: read the association table, decide, write.
#: Two builds on two threads (a dag_updated refresh racing a run-end refresh)
#: both read the table before either wrote, both planned a re-key of the same
#: hand-placed node, and each minted a DIFFERENT random id; the loser left a
#: claim under its id on `main` — a phantom node (scistack-debug.log
#: 2026-12-10 15:59:11, docs/claude/node-rekey-and-per-node-glue.md §1).
#: The canvas is read INSIDE the lock too: a build that read its nodes first
#: and then waited went on with ids the other build had just replaced, and
#: adoption stored the old one again, a second node of the step (a slowed
#: browser run of the Best Player journey, 2026-12-16).
#: Re-entrant: held only around `_resolve_node_identity` and the reads it
#: needs, never across a whole build, which takes seconds.
_IDENTITY_LOCK = threading.RLock()


@contextmanager
def _identity_turn():
    """One build at a time reads the canvas and gives out node ids."""
    t0 = time.perf_counter()
    with _IDENTITY_LOCK:
        waited = time.perf_counter() - t0
        if waited > 0.05:
            logger.info(
                "[node_identity] waited %.3fs for another build's identity "
                "resolution to finish",
                waited,
            )
        yield


def _resolve_node_identity(
    db: DatabaseManager,
    agg,
    manual_edges,
    manual_nodes: dict,
    hidden_edge_ids,
):
    """One thread at a time through :func:`_resolve_node_identity_unlocked`.
    A caller reads *manual_edges* and *manual_nodes* in the same
    :func:`_identity_turn`."""
    with _identity_turn():
        return _resolve_node_identity_unlocked(
            db, agg, manual_edges, manual_nodes, hidden_edge_ids
        )


def _resolve_node_identity_unlocked(
    db: DatabaseManager,
    agg,
    manual_edges,
    manual_nodes: dict,
    hidden_edge_ids,
):
    """Assign a node id to every wiring in history (D-2026-09-22-1/-2).

    Returns ``(IdentityPlan, warnings)``. The plan's ``token`` is handed to
    every ``token_for=`` seam in ``graph_builder``; the warnings ride out on
    the graph response so the GUI can raise the §7b popup.

    One pass, reading two things: which nodes already exist (the association
    table) and which wiring each of them currently STATES (its latest recorded
    shape with the user's drawn edges folded in). A wiring history holds is
    that node's if either says so, and otherwise it is a node nobody has seen
    before and gets an id.

    **It does not migrate.** On the first build of an existing database the
    table is empty, so every wiring in history mints a fresh id and every
    setting keyed by an old ``fn__{fn}__{wiring_id}`` stops resolving. That is
    the clean break, taken deliberately (D-2026-09-22-3/-4): the alternative —
    minting the old spelling so the rows still match — is a compatibility shim
    that leaves node ids looking like wiring hashes forever, which is the
    confusion this whole change exists to end.

    **It does not swallow failures.** If identity cannot be resolved, the GUI
    cannot say which node a run belongs to, and node state, the Run button and
    every saved setting are then describing something unverified. The build
    fails, loudly, rather than falling back to a derivation that has just been
    removed for being wrong.
    """
    from scistack_gui.stores import node_wiring
    from scistack_gui.domain import graph_builder as gb
    from scistack_gui.domain import node_identity

    pi_by_fkey = gb.path_input_bindings_by_fkey(agg.path_inputs)

    # Every distinct wiring history holds.
    history: set[tuple[str, str]] = set()
    for fkey, params in agg.fn_input_params.items():
        fn, _cid = fkey
        history.add(
            (
                fn,
                gb.wiring_id(
                    fn,
                    params,
                    agg.fn_outputs.get(fkey, set()),
                    pi_by_fkey.get(fkey, {}),
                ),
            )
        )

    associations = node_wiring.associations(db)
    current_by_node = node_wiring.current_wiring_by_node(db)
    stated_by = gb.stated_wiring_claims(
        agg.fn_input_params,
        agg.fn_outputs,
        agg.fn_constants,
        agg.path_inputs,
        manual_edges,
        manual_nodes,
        hidden_edge_ids,
        current_by_node,
    )
    # Stored nodes that have never run state a wiring too (rule 1). Without
    # this, a hand-placed node whose exact wiring a script then ran got a
    # third node beside it once graduation was removed (Stage 5).
    # A removed (hidden) row keeps its row (never delete) but must not claim —
    # resolve_identities(hidden_node_ids=) is the one owner of that rule, for
    # stated AND recorded claims (a hidden node used to out-claim a visible
    # twin through its _node_wiring row: scistack.log 2026-10-26 16:53:09).
    # A row is hidden on its OWN canvas (domain.visibility): a node removed in
    # hypothesis B keeps its claim in hypothesis A, where it is still drawn.
    from scistack_gui.domain.visibility import Visibility

    hidden_everywhere = Visibility.load(db, manual_nodes).hidden_rows()
    for key, holders in gb.document_stated_claims(
        manual_nodes, manual_edges, current_by_node, history
    ).items():
        merged = stated_by.setdefault(key, [])
        for node_id in holders:
            if node_id not in merged:
                merged.append(node_id)
    # Named runs (for_each(step=...)) claim before anything a node merely
    # states: a step name says which node a script run IS, even when the run
    # changed the wiring (Q6, step_names). A wiring already associated with a
    # node keeps it (resolve_identities checks the record first).
    from scistack_gui.project import step_names as _step_names

    names = _step_names.step_names(db)
    by_step = _step_names.step_claims(
        agg,
        lambda fkey: gb.wiring_id(
            fkey[0],
            agg.fn_input_params.get(fkey, {}),
            agg.fn_outputs.get(fkey, set()),
            pi_by_fkey.get(fkey, {}),
        ),
        # Not a second claim owner: step_claims takes the NEWEST step name with
        # a holder, so a hidden holder must not be seen at all or it would
        # shadow an older visible one before resolve_identities could drop it.
        {nid: meta for nid, meta in manual_nodes.items() if nid not in hidden_everywhere},
        names,
    )
    for key, holders in by_step.items():
        stated_by[key] = list(holders)
    plan = node_identity.resolve_identities(
        history,
        associations=associations,
        stated_by=stated_by,
        current_by_node=current_by_node,
        scope_of=lambda node_id: _node_scope(db, node_id),
        hidden_node_ids=hidden_everywhere,
    )
    # Re-keys FIRST: they move the old id's `_node_wiring` rows (and every other
    # node-keyed row) onto the new id, which `to_record` then writes under.
    # The same two movers a PathInput rename uses — one owner for "a canonical
    # node id changed", not a graduation-specific copy.
    if plan.rekeys:
        from scistack_gui.stores import layout as layout_store
        from scistack_gui.stores import pipeline_store as _ps

        moved_nothing: set[str] = set()
        for old, new in plan.rekeys.items():
            counts = _ps.rebase_node(db, old, new)
            counts["positions"] = layout_store.rebase_node_positions(old, new)
            if not any(counts.values()):
                # The old id is already gone — another build (or process)
                # re-keyed it first. Recording a claim for THIS build's minted
                # id would leave a second node claiming the same wiring, on
                # `main` because `scope_of(old)` no longer finds old.
                moved_nothing.add(new)
                logger.warning(
                    "[pipeline] re-key %s -> %s moved nothing: %s no longer "
                    "exists (already re-keyed elsewhere?) — recording no claim "
                    "for %s",
                    old,
                    new,
                    old,
                    new,
                )
                continue
            logger.info(
                "[pipeline] re-keyed function node %s -> %s (id grammar): %s",
                old,
                new,
                counts,
            )
        if moved_nothing:
            plan.to_record = [
                row for row in plan.to_record if row[0] not in moved_nothing
            ]
    for node_id, wiring, scope in plan.to_record:
        node_wiring.record(db, node_id, wiring, scope=scope)

    # A NAMED script run that gave its node a wiring the node had not run as
    # is a rewire of that node from code. The build retires the node's stored
    # edges the new wiring lacks (services.adoption.retire_rewired_edges), so
    # the canvas follows the script instead of drawing both wirings.
    previously_recorded = {row["wiring_id"] for row in associations}
    for (fn, wiring), holders in by_step.items():
        node = plan.node_by_wiring.get((fn, wiring))
        if node is None or wiring in previously_recorded:
            continue
        node = str(node)
        if node not in holders and not any(plan.rekeys.get(h) == node for h in holders):
            continue
        before = current_by_node.get(node) or next(
            (current_by_node.get(h) for h in holders if plan.rekeys.get(h) == node), None
        )
        if before and before != wiring:
            plan.rewired_by_step[node] = wiring
            logger.info(
                "[pipeline] step %r of '%s' ran as a new wiring %s (was %s): node %s "
                "follows it",
                names.get(node) or next((names.get(h) for h in holders), None),
                fn,
                wiring,
                before,
                node,
            )

    warnings = []
    for ambiguity in plan.ambiguities:
        warnings.append(
            {
                "kind": "wiring_ambiguity",
                "function_name": ambiguity.function_name,
                "wiring_id": ambiguity.wiring_id,
                "chosen": ambiguity.chosen,
                "others": list(ambiguity.others),
                "scope": ambiguity.scope,
                "signature": ambiguity.signature,
                "message": ambiguity.message(),
            }
        )
        if _should_log_ambiguity(ambiguity.signature):
            logger.warning("[pipeline] %s", ambiguity.message())

    superseded = [
        (fn, wiring)
        for (fn, wiring) in sorted(plan.node_by_wiring)
        if not plan.is_current(fn, wiring)
    ]
    if superseded:
        # The shapes a node has run as but no longer HAS. Its handles, edges
        # and Run button follow its current wiring only; these stay visible as
        # history, in the Variants panel and in provenance.
        logger.info(
            "[pipeline] %d wiring(s) are history rather than a node's current "
            "shape: %s",
            len(superseded),
            superseded,
        )
    return plan, warnings


def fn_registry_for(fn_names) -> dict:
    """``{fn_name: callable}`` for the state checks: the Python registry plus
    the two kinds of function that aren't in ``registry._functions``:
    library references (pandas.read_csv, resolved by import) and MATLAB
    functions (a proxy carrying the right hash). Only for *fn_names*, so
    neither lookup is paid for the whole registry. One owner for the canvas
    colour pass and the step verdicts."""
    from scistack_gui.matlab import registry as matlab_registry

    fn_registry = dict(registry._functions)  # Copy Python functions
    for fn_name_str in fn_names:
        if fn_name_str in fn_registry:
            continue
        library_fn = registry.lookup_function(fn_name_str)
        if library_fn is not None:
            fn_registry[fn_name_str] = library_fn
        elif matlab_registry.is_matlab_function(fn_name_str):
            fn_registry[fn_name_str] = _build_matlab_fn_proxy(fn_name_str)
    return fn_registry


@dataclass(frozen=True)
class _StepsToCheck:
    """Which steps one canvas build judges (:func:`_steps_to_check`)."""

    #: Grouped keys ``(fn, node token)`` of recorded steps.
    steps: frozenset
    #: Node ids of hand-placed function nodes no recorded step is.
    never_run: frozenset
    #: ``{variable: {step}}``: the steps whose live records are its data.
    makers: dict


def _steps_to_check(
    db,
    pipeline_id: str,
    agg,
    *,
    token_for,
    cascade_inputs: dict[tuple, dict],
    left_out: set[tuple],
    edge_view,
) -> _StepsToCheck:
    """The steps whose verdict the canvas *pipeline_id* needs, so the build
    does not judge every step in the project to draw two of them
    (.claude/plan-get-pipeline-pileup.md, 3a):

    1. the steps drawn here, and the makers of the variables drawn here;
    2. the steps inside submodules placed here (a placement's colour is rolled
       up from them);
    3. everything upstream of those, on whatever canvas.

    Owns none of the memberships: "drawn here" is
    ``scope_filter.resolve_scope_view`` (the narrowing the finished graph goes
    through), "inside" is ``scope_service.steps_inside_placements``. *left_out*:
    call sites that take no part (removed by the user, superseded).

    A variable's MAKERS are the steps with live records in it, never a step
    that is only drawn to write it (user's rule 2026-12-21).
    """
    from scistack_gui import ids
    from scistack_gui.domain import graph_builder as gb
    from scistack_gui.domain.edge_resolver import resolve_function_edges
    from scistack_gui.domain.run_state import input_types, with_upstream
    from scistack_gui.domain.scope_filter import resolve_scope_view
    from scistack_gui.services.scope_service import steps_inside_placements

    # --- The project's steps, as nodes, and who made each variable ---
    pi_by_fkey = gb.path_input_bindings_by_fkey(agg.path_inputs)
    n_sites: dict[tuple, int] = {}
    inputs: dict[tuple, set] = {}
    outputs: dict[tuple, set] = {}
    for fkey, params in agg.fn_input_params.items():
        if fkey in left_out:
            continue
        fn = fkey[0]
        fn_outs = agg.fn_outputs.get(fkey, set())
        step = (fn, token_for(fn, gb.wiring_id(fn, params, fn_outs, pi_by_fkey.get(fkey, {}))))
        n_sites[step] = n_sites.get(step, 0) + 1
        inputs.setdefault(step, set()).update(input_types(cascade_inputs[fkey]))
        outputs.setdefault(step, set()).update(
            row["output_type"] for row in agg.fn_variants_map.get(fkey, [])
            if row.get("output_type") and gb.is_live_row(row)
        )
    makers: dict[str, set] = {}
    for step, made in outputs.items():
        for vtype in made:
            makers.setdefault(vtype, set()).add(step)
    step_of_id = {fn_node_id(*step): step for step in n_sites}

    # --- What this canvas draws, by the same narrowing the graph gets ---
    vis = edge_view.visibility
    never_run = {
        nid: meta["label"]
        for nid, meta in edge_view.manual_nodes.items()
        if meta.get("type") == "functionNode" and ids.strip_placement(nid) not in step_of_id
    }
    candidates = [{"id": nid, "step": step} for nid, step in step_of_id.items()]
    candidates += [{"id": nid, "never_run": nid} for nid in never_run]
    candidates += [{"id": var_node_id(v), "variable": v} for v in agg.all_var_types]
    # A hand-placed variable box, before it folds into the variable's node.
    candidates += [
        {"id": nid, "variable": meta["label"]}
        for nid, meta in edge_view.manual_nodes.items()
        if meta.get("type") == "variableNode"
    ]
    # A row stored under a placed id (``var__X::scope``) is left out of the rows
    # asked: its id names its canvas, and the finished graph has folded it into
    # ``var__X`` by the time it is narrowed (a row's id must be bare there).
    rows = {
        nid: meta
        for nid, meta in edge_view.manual_nodes.items()
        if ids.parse_placement_id(nid) is None
    }
    here, _ = resolve_scope_view(
        candidates, edge_view.drawn_list, pipeline_id, rows, vis.positions_by_scope
    )
    drawn = {n["step"] for n in here if "step" in n}
    variables = {n["variable"] for n in here if "variable" in n}
    inside_ids = steps_inside_placements(db, pipeline_id, [*step_of_id, *never_run], vis)
    inside = {step_of_id[nid] for nid in inside_ids if nid in step_of_id}
    never_run_here = {n["never_run"] for n in here if "never_run" in n}
    never_run_here |= {nid for nid in inside_ids if nid in never_run}
    for nid in never_run_here:
        wired = resolve_function_edges({nid}, edge_view.wiring_list, edge_view.manual_nodes, {})
        variables |= input_types(wired.input_type_candidates)

    needed = with_upstream(drawn | inside, variables, inputs, outputs)
    unchecked = set(n_sites) - needed

    def sites(steps) -> int:
        return sum(n_sites[s] for s in steps)

    skipped = sorted({fn for fn, _ in unchecked})
    logger.info(
        "[run_state] scope=%s checking %d of %d call site(s): %d drawn, %d inside pipeline "
        "boxes, %d upstream; %d never-run node(s) (skipped: %s)",
        pipeline_id,
        sites(needed),
        len(agg.fn_input_params),
        sites(drawn),
        sites(inside - drawn),
        sites(needed - inside - drawn),
        len(never_run_here),
        ", ".join(skipped[:5]) + (f", +{len(skipped) - 5} more" if len(skipped) > 5 else "")
        or "none",
    )
    return _StepsToCheck(
        steps=frozenset(needed), never_run=frozenset(never_run_here), makers=makers
    )


def _own_call_ids(
    nodes: list[dict], history_agg, agg, stated_wirings: dict, values_of, edge_view
) -> dict[str, set[str]]:
    """``{function node id: its own scidb call ids}`` (``gb.own_call_ids``) for
    every function node in *nodes*. An empty set: this node has never run,
    whatever another node of the same function saved. *values_of*: ``node id ->
    {Parameter: current value texts}`` on that node's own canvas."""
    from scistack_gui import ids
    from scistack_gui.domain import graph_builder as gb
    from scistack_gui.domain.edge_resolver import resolve_function_edges

    out: dict[str, set[str]] = {}
    for node in nodes:
        if node.get("type") != "functionNode":
            continue
        node_id = node["id"]
        bare = str(ids.strip_placement(node_id))
        fn = node["data"].get("label")
        wirings = stated_wirings.get(node_id) or stated_wirings.get(bare)
        if wirings is None:
            wirings = agg.current_wirings.get(ids.parse_fn_node_id(bare), set())
        drawn = resolve_function_edges(
            fn_node_ids={node_id, bare},
            manual_edges=edge_view.wiring_list,
            manual_nodes=edge_view.manual_nodes,
            existing_node_labels={var_node_id(t): t for t in history_agg.all_var_types},
        )
        sites = [f for w in sorted(wirings) for f in agg.sites_by_wiring.get((fn, w), [])]
        out[node_id] = gb.own_call_ids(
            history_agg, sites, drawn.input_type_candidates, drawn.parameter_params,
            values_of(node_id),
        )
        logger.debug(
            "[step_status] %s judged on %d of %d call site(s) of its wiring: %s",
            node_id, len(out[node_id]), len(sites), sorted(out[node_id]),
        )
    return out


def _on_their_own_canvas(db, nodes: list[dict], edge_view) -> list[dict]:
    """Copies of steps not drawn here, with the settings of the canvas each
    sits on: this build read its own canvas's, and a stated level or location
    selection is part of what a step has to do."""
    from scistack_gui.stores import pipeline_store as _ps

    by_canvas: dict[str, dict] = {}
    out = []
    for node in nodes:
        canvas = edge_view.visibility.canvas_of_node(node["id"])
        if canvas not in by_canvas:
            by_canvas[canvas] = _ps.get_node_configs(db, canvas)
        configs = by_canvas[canvas]
        config = {**configs.get(node["id"], {}), **configs.get(f"{node['id']}::{canvas}", {})}
        stated = {key: config.get(key) for key in ("schemaLevel", "schemaSelection")}
        out.append({**node, "data": {**node["data"], **stated}})
    return out


def _colour_nodes(
    nodes: list[dict],
    elsewhere: list[dict],
    to_check: _StepsToCheck,
    reads: "dict[str, dict]",
    has_data: set[str],
    all_var_types: set[str],
) -> "tuple[dict[str, str], dict[str, list[str]]]":
    """``data.run_state`` on every function and variable node in *nodes*, by
    the one rule (``run_state.propagate_run_states``) over the step verdicts
    already attached to *nodes* and *elsewhere* (upstream or inside a
    placement, not drawn here). *reads*: ``{bare node id: {argument:
    variable(s)}}``. Returns ``{bare function node id: state}`` and, for the
    same steps, the variables each reads that are not up to date.

    A variable whose maker was not judged gets no colour and a WARN: a bug in
    :func:`_steps_to_check`'s choice, never a reason to guess."""
    from scistack_gui import ids
    from scistack_gui.domain.run_state import input_types, propagate_run_states
    from scistack_gui.services.step_status_service import own_state

    t0 = time.monotonic()
    own: dict[tuple, str] = {}
    bare_of: dict[tuple, str] = {}
    for node in [*nodes, *elsewhere]:
        if node.get("type") != "functionNode":
            continue
        bare = str(ids.strip_placement(node["id"]))
        key = ids.parse_fn_node_id(bare) or (node["data"].get("label"), bare)
        own[key], bare_of[key] = own_state(node["data"]), bare
    made = {key: set() for key in own}
    unjudged: dict[str, list] = {}
    for vtype, steps in to_check.makers.items():
        for step in steps:
            if step in own:
                made[step].add(vtype)
            else:
                unjudged.setdefault(vtype, []).append(step)
    result = propagate_run_states(
        own,
        {key: reads.get(bare, {}) for key, bare in bare_of.items()},
        made,
        {v: "red" for v in all_var_types if v not in has_data and v not in to_check.makers},
    )
    states = {bare: result[fn_node_id(*key)] for key, bare in bare_of.items()}

    waits = {
        bare: sorted(
            v for v in input_types(reads.get(bare, {})) if result.get(var_node_id(v), "green") != "green"
        )
        for bare in states
    }

    guessed: set[str] = set()
    for node in nodes:
        data = node["data"]
        if node.get("type") == "functionNode":
            bare = str(ids.strip_placement(node["id"]))
            state = data["run_state"] = states[bare]
            key = ids.parse_fn_node_id(bare) or (data.get("label"), bare)
            if state != "green":
                from_inputs = waits[bare]
                logger.info(
                    "[run_state] %s (%s) is %s: its own runs %s (%s)%s",
                    node["id"], data.get("label"), state, own[key],
                    (data.get("verdict") or {}).get("chip") or "no verdict",
                    f"; reads {from_inputs}, not up to date" if from_inputs else "",
                )
                for row in data.get("variants") or []:
                    if from_inputs and state == "red" and not row.get("staged"):
                        row["state"] = "red"
        elif node.get("type") == "variableNode":
            vtype = data.get("label")
            if vtype in unjudged:
                guessed.add(vtype)
                continue
            data["run_state"] = result.get(
                var_node_id(vtype), "green" if vtype in has_data else "red"
            )
    if guessed:
        logger.warning(
            "[run_state] %d variable(s) drawn without a colour, made by step(s) that "
            "were not judged: %s",
            len(guessed), {v: unjudged[v] for v in sorted(guessed)},
        )
    logger.info(
        "[run_state] coloured %d drawn node(s) from %d step(s) (%d not drawn here) in %.1f ms",
        sum(1 for n in nodes if "run_state" in n["data"]), len(own), len(elsewhere),
        (time.monotonic() - t0) * 1000,
    )
    return states, waits


def matlab_class_handle_functions(
    matlab_functions, matlab_output_order: dict, recorded_output_orders: dict
) -> list[str]:
    """MATLAB functions whose newest run wrote MORE outputs than the
    signature declares (a for_columns split: one return value per group, one
    output variable per group). They draw one handle per output CLASS, in
    recorded order, like a Python function, instead of one per signature
    output, which would leave the extra outputs' edges nowhere to attach."""
    out = []
    for fn in sorted(matlab_functions):
        newest = (recorded_output_orders.get(fn) or [[]])[0]
        declared = (matlab_output_order or {}).get(fn, [])
        if declared and len(newest) > len(declared):
            logger.info(
                "[pipeline] matlab fn=%s wrote %s but declares %s output(s): "
                "class-named handles in recorded order",
                fn,
                newest,
                len(declared),
            )
            out.append(fn)
    return out


def _matlab_param_to_class_from_db(
    aggregated_functions: dict,
    matlab_functions: set,
    matlab_output_order: dict,
    recorded_output_params: "dict[str, dict[str, str]] | None" = None,
) -> dict[str, dict[str, str]]:
    """``{fn_name: {output_param_name: class_name}}`` derived from DB variants.

    **The recorded output NAMES win** (``_run_outputs.output_params``,
    2026-10-28): a MATLAB run records which variable each named signature
    output saved to, so ``time`` maps to the class ``time`` wrote even after
    the signature is reordered. Mapped BY NAME, for the names the current
    signature still declares; ``output_num`` below only fills names no run
    recorded (runs from before it was recorded).

    The DB-derived half of ``matlab_param_to_class``;
    ``infer_manual_fn_param_to_class`` supplies the manual-edge half. When BOTH
    come up empty the fn node renders handle ``out__{param}`` while build_edges
    points its edge at ``out__{Class}``, and React Flow silently drops an edge
    whose sourceHandle does not exist — the fn appears disconnected from an
    output variable that run_state marks green.

    **``output_num`` is only a signature slot sometimes** (2026-09-22). It is
    the PK half of ``_invocation_output`` and names *which output of this
    invocation* a record is, which coincides with the signature slot only for
    an ordinary multi-output call. Two cases where it does not:

    * a ``distribute`` run emits one record per slice, so ``output_num`` is the
      slice index (``database.py``'s latest-collapse says so in as many words);
    * a batch loader shares one invocation across runs and a re-run's record
      takes the next free slot, so one file's record was output #34 on the
      first run and #60 on the second (``provenance_save``, Fix B).

    So for a function declaring exactly ONE output, ``output_num`` cannot
    disambiguate anything and must not be consulted: the single declared name
    maps to the variant's ``output_type``, whatever the number says. Until
    this was noticed every such function fell down the out-of-range branch,
    contributed nothing, and logged a line PER DB RECORD — 100,758 of the
    120,351 lines in the 2026-09-22 log, and `from_db` empty for all seven
    MATLAB functions in that project.

    Only a genuinely multi-output function consults the number, and an
    out-of-range one there is summarised once per function rather than per
    record.
    """
    from_db: dict[str, dict[str, str]] = {}
    for (fn_name, _call_id), fn_data in aggregated_functions.items():
        if fn_name not in matlab_functions:
            continue
        names = matlab_output_order.get(fn_name) or []
        by_name = (recorded_output_params or {}).get(fn_name) or {}
        named = {p: by_name[p] for p in names if p in by_name}
        if named:
            from_db.setdefault(fn_name, {}).update(named)
            if len(named) == len(names):
                continue
        variants = fn_data.get("variants", [])
        if len(names) == 1:
            # One declared output: the number is noise here.
            seen = {
                v.get("output_type") for v in variants if v.get("output_type")
            }
            if not seen:
                continue
            if len(seen) > 1:
                # One param cannot name two classes, so the map can only hold
                # one. Say which and why rather than picking silently.
                logger.warning(
                    "[pipeline] matlab_param_to_class: fn=%s declares one output "
                    "%r but its records carry %d different types %s — using %r; "
                    "the others' edges will fall back to the manual-edge source",
                    fn_name,
                    names[0],
                    len(seen),
                    sorted(seen),
                    sorted(seen)[0],
                )
            from_db.setdefault(fn_name, {})[names[0]] = sorted(seen)[0]
            continue

        unresolved: set = set()
        for variant in variants:
            onum = variant.get("output_num")
            out_type = variant.get("output_type")
            if out_type is None:
                continue
            if onum is not None and 0 <= int(onum) < len(names):
                # A recorded name already mapped wins over a slot number.
                from_db.setdefault(fn_name, {}).setdefault(names[int(onum)], out_type)
            else:
                unresolved.add(onum)
        if unresolved:
            # DEBUG and aggregated: this runs per DB record on every canvas
            # refresh, and one line each is what made scistack.log 24 MB.
            logger.debug(
                "[pipeline] matlab_param_to_class: fn=%s left %d variant(s) "
                "unmapped — output_num %s names no slot in its %d declared "
                "output(s) %s; those edges fall back to the manual-edge source",
                fn_name,
                len(unresolved),
                sorted(n for n in unresolved if n is not None) or "(absent)",
                len(names),
                names,
            )
    return from_db


def _call_site_param_to_class(
    function_map: "dict[str, str]",
    declared: list,
    outputs: set,
    drawn: "dict[str, str]",
) -> dict[str, str]:
    """``{output name: class}`` for ONE call site of a MATLAB function.

    *function_map* is the function's mapping over every call site
    (:func:`_matlab_param_to_class_from_db`); one name holds one class there,
    so a function placed twice and writing a different class at each site has
    only one site's answer. A call site keeps the entries whose class it
    actually wrote (*outputs*); when that leaves exactly one declared name and
    one written class, they are each other's (the per-site form of "one
    declared output: the number is noise"). *drawn* is the mapping read from
    the lines drawn out of this node alone; it fills the names still open.

    Empty when the site wrote nothing and has no lines: the reader
    (``graph_builder.param_to_class_of``) then uses the function's mapping.
    """
    site = {p: c for p, c in function_map.items() if c in outputs}
    open_names = [p for p in declared if p not in site]
    open_classes = sorted(set(outputs) - set(site.values()))
    if len(open_names) == 1 and len(open_classes) == 1:
        site[open_names[0]] = open_classes[0]
    for param, class_name in drawn.items():
        site.setdefault(param, class_name)
    return site


def _annotate_port_defaults(db, nodes: list[dict], manual_nodes: dict, port_wiring) -> None:
    """An input node's default on its own canvas: ``data.port_default``
    (``{"value": x}``, absent with none) and ``data.default_in_use`` (whether
    the resolver feeds it to anything, ``ports.Wiring.defaulted_inputs``)."""
    from scistack_gui.domain.edge_view import load_port_defaults
    from scistack_gui.domain.ports import INPUT_PORT_NODE
    from scistack_gui.ids import strip_placement

    defaults = load_port_defaults(db, manual_nodes)
    if not defaults:
        return
    in_use = (
        {d.port_id for d in port_wiring.defaulted_inputs.values()}
        if port_wiring is not None else set()
    )
    for node in nodes:
        if node.get("type") != INPUT_PORT_NODE:
            continue
        bare = str(strip_placement(node["id"]))
        if bare in defaults:
            node["data"]["port_default"] = {"value": defaults[bare]}
            node["data"]["default_in_use"] = bare in in_use


def _current_value_texts(hidden: dict[str, set]) -> dict[str, set[str]]:
    """``{Parameter: {value string}}``: each declared Parameter's current
    values (``domain.parameter_values``) without the ones unticked here
    (*hidden*): what a run of this canvas would compute."""
    from scistack_gui.domain.parameter_values import current_values
    from scistack_gui.domain.variant_resolver import is_hidden_value

    declared = registry.get_parameters_registry()
    return {
        name: {
            str(v)
            for v in current_values(name, declared)
            if not is_hidden_value(v, hidden.get(name, set()))
        }
        for name in declared
    }


@asked_from_its_tab
def build_graph(
    db: DatabaseManager,
    pipeline_id: str = ROOT_SCOPE,
    *,
    run_states: bool = True,
    include_history: bool = False,
) -> dict:
    """
    Build nodes and edges from list_pipeline_variants() and list_variables(),
    restricted to one pipeline SCOPE.

    *include_history* (the canvas's "Show history" toggle) adds each function
    node's recorded calls that hold no live data, as
    ``data["historyVariants"]`` (``graph_builder.attach_history_rows``). It
    changes nothing else: the live rows, states and edges are the same build.

    Delegates pure logic to domain.graph_builder and domain.edge_resolver;
    this function orchestrates data fetching and side effects. The full
    graph is built once, then scope-filtered (domain.scope_filter): manual
    nodes belong by pipeline_id, DB-derived nodes by where their position
    is saved (unsaved -> root), edges by both-endpoints-kept. pipelineNode
    entries for the scope's use edges are appended last (scope_service).
    """
    logger.info("[pipeline] Starting graph build orchestration (scope=%s)", pipeline_id)

    from scistack_gui.matlab import registry as _mr
    from scistack_gui.stores import pipeline_store as _ps
    from scistack_gui import ids
    from scistack_gui.domain import graph_builder as gb
    from scistack_gui.domain.edge_resolver import (
        path_input_arm_bindings,
        resolve_function_edges,
        variable_arm_inputs,
    )

    # --- Fetch aggregated data from scidb (replaces steps 2-5) ---
    logger.info("[pipeline] Fetching aggregated variants from scidb")
    # History included for STRUCTURE only (which call sites a node had, so a
    # node whose data was cleared is known to have run and says "not run").
    # What is DRAWN as a variant row is live: graph_builder.is_live_row
    # (docs/claude/live-vs-history.md).
    scidb_agg = db.get_aggregated_variants(include_history=True)
    logger.info(
        "[pipeline] fetched data for %d functions, %d variables, %d constants, %d path inputs",
        len(scidb_agg["functions"]),
        len(scidb_agg["variables"]),
        len(scidb_agg["constants"]),
        len(scidb_agg["path_inputs"]),
    )

    # Convert scidb format to AggregatedData format. ONE conversion, shared
    # with `ensure_node_identities` and `disconnected_report_entries` — see
    # `build_aggregate`.
    logger.info("[pipeline] Converting to AggregatedData format")
    agg = build_aggregate(db, scidb_agg)

    # NO hidden-node filtering here. Everything from here to the grouping
    # step — identity, disconnected wirings, run states, grouping — reads
    # what history RECORDED, because every one of them hashes wiring_id and
    # a hide is a view decision that must not change any node's identity.
    # A pre-identity filter pass used to live here and leaked one kind at a
    # time: hidden output variables first (fixed with a flag), then hidden
    # PathInputs, which minted a phantom node for the same call site
    # (docs/claude/hidden-path-input-identity.md). The ONE filter runs after
    # grouping; test_hidden_path_input_identity pins that order.

    logger.info("[pipeline] Using record counts from scidb")
    record_counts = {
        vtype: vdata["record_count"] for vtype, vdata in scidb_agg["variables"].items()
    }

    # --- Disconnected wirings (hidden required inbound edges) ---
    # Computed on the PRE-GROUPING agg — every call site sharing a wiring
    # recomputes the same wiring_id regardless of grouping (see
    # graph_builder.hidden_wirings). Drives both run-state forcing below
    # and the per-node "disconnected" flag attached to function nodes.
    # The drawn edges and nodes are read below, with the node ids, before any
    # of this: a manual reconnect onto a previously-hidden handle clears the
    # disconnected state in the same pass (hidden_wirings' manual_edges).

    # --- Node identity (D-2026-09-22-1) -----------------------------------
    # BEFORE anything derives a node id from a wiring. Every call below that
    # used to spell `fn__{fn}__{wiring_id}` now asks `identity.token` for the
    # trailing segment, so a node that was rewired and run keeps its id (and
    # its position, config, scope membership and every `_intent` statement)
    # instead of a second node appearing beside it.
    # The edges this canvas draws: the ONE loader every reader shares
    # (domain.edge_view, plan-unified-edge-model step 1). Its visibility is
    # the one owner of hides (domain.visibility); this canvas's hidden ids are
    # what it draws by.
    from scistack_gui.domain.edge_view import effective_edges

    with _identity_turn():
        edge_view = effective_edges(db, pipeline_id, caller=f"build_graph({pipeline_id})")
        hidden_edge_ids = set(edge_view.hidden_edge_ids)
        hidden_ids = edge_view.visibility.hidden_node_ids(pipeline_id)
        logger.debug(
            "[pipeline] loaded %d hidden node ID(s) for scope=%s", len(hidden_ids), pipeline_id
        )
        manual_edges_for_fn_lookup = edge_view.wiring_list
        manual_nodes = edge_view.manual_nodes
        logger.debug("[pipeline] loaded %d manual node(s)", len(manual_nodes))
        # Which node a recorded wiring belongs to is one answer for the whole
        # project, whichever tab asks.
        everywhere = edge_view.project_wide
        identity, identity_warnings = _resolve_node_identity(
            db,
            agg,
            everywhere.wiring_list,
            manual_nodes,
            set(everywhere.hidden_edge_ids),
        )
        token_for = identity.token
        if identity.rekeys:
            # The re-key rewrote node-keyed rows this build already read; re-read
            # them so THIS build draws the node with its edges and hides, rather
            # than one build late.
            edge_view = effective_edges(
                db, pipeline_id, caller=f"build_graph({pipeline_id}) after re-key"
            )
            hidden_edge_ids = set(edge_view.hidden_edge_ids)
            hidden_ids = edge_view.visibility.hidden_node_ids(pipeline_id)
            manual_edges_for_fn_lookup = edge_view.wiring_list
            manual_nodes = edge_view.manual_nodes

    # What each step has run as from THIS tab (a node's id never depends on it).
    identity, tab_wirings = identity_for_view(db, identity, edge_view)
    if run_states and edge_view.tabs_differ:
        # Opened with no tab named while its tabs connect it differently: no
        # colour is right for all of them (user decision D2, 2026-12-23).
        logger.info(
            "[pipeline] scope=%s: no step colours; its tabs connect it differently "
            "and none was named", pipeline_id,
        )
        run_states = False

    disconnected_wirings = gb.hidden_wirings(
        agg.fn_input_params,
        agg.fn_outputs,
        agg.fn_constants,
        agg.path_inputs,
        hidden_edge_ids,
        manual_edges=manual_edges_for_fn_lookup,
        manual_nodes=manual_nodes,
        token_for=token_for,
        is_current=identity.is_current,
        fn_parameter_names=agg.fn_parameter_names,
        # Each node by its OWN canvas's hides: one colour from every canvas.
        hidden_edge_ids_of=edge_view.hidden_edge_ids_of_node,
        # A step fed by an input port is connected on its own canvas (#27).
        open_arguments=edge_view.port_fed_arguments,
    )
    if disconnected_wirings:
        logger.info(
            "[pipeline] %d wiring(s) disconnected (fn, token, judged on canvas): %s",
            len(disconnected_wirings),
            sorted(
                (fn, wid, edge_view.visibility.canvas_of_node(ids.fn_node_id(fn, wid)))
                for fn, wid in disconnected_wirings
            ),
        )

    # --- Which steps need a verdict (their colours come at the end) ---
    # Verdicts are the most expensive part of a build, so only the steps this
    # canvas needs are judged. A caller that draws no state (the Plot Studio
    # pickers) asks for the graph without them, and gets nodes with NO
    # run_state rather than a guessed one.
    from scidb import within_canvas_facts

    from scistack_gui.services.canvas_facts_service import CanvasFacts

    facts = CanvasFacts(db, edge_view)
    with_run_states = run_states
    to_check = None
    hidden_steps: set[str] = set()
    if with_run_states:
        # Steps the user removed, each judged on its OWN canvas: what a step
        # colours must not depend on which tab is asking.
        vis = edge_view.visibility
        hidden_steps = {n for n in vis.hidden_node_ids_any_canvas() if vis.node_hidden(n)}
        hidden_steps |= set(vis.combos)
        left_out = gb.hidden_fn_fkeys(
            agg.fn_input_params,
            agg.fn_outputs,
            agg.path_inputs,
            hidden_steps,
            token_for,
        ) | gb.superseded_fkeys(
            # Nor does a wiring the node has moved on from colour anything.
            agg.fn_input_params,
            agg.fn_outputs,
            agg.path_inputs,
            token_for=token_for,
            is_current=identity.is_current,
        )
        to_check = _steps_to_check(
            db,
            pipeline_id,
            agg,
            token_for=token_for,
            # Red travels along the lines the user drew too (2026-09-22). A
            # copy: agg.fn_input_params itself is node identity (wiring_id).
            cascade_inputs=gb.input_params_with_manual_edges(
                agg.fn_input_params,
                agg.fn_outputs,
                agg.fn_constants,
                agg.path_inputs,
                manual_edges_for_fn_lookup,
                token_for,
                manual_nodes=manual_nodes,
                hidden_edge_ids=hidden_edge_ids,
            ),
            left_out=left_out,
            edge_view=edge_view,
        )
    else:
        logger.info("[pipeline] run states not requested — no step is judged")

    # --- Group call sites by wiring (one canvas node per fn + IO shape) ---
    # Constant-value call sites become variant rows inside one node; staged
    # pending values get synthesized rows.
    # The per-call-site aggregate, before grouping: canvas adoption reads the
    # recorded steps from it (services/adoption.gui_recorded_wirings).
    history_agg = agg
    logger.info("[pipeline] Grouping call sites by wiring")
    _values_by_canvas: dict[str, dict] = {}

    def values_of(node_id: str) -> dict[str, set[str]]:
        """The Parameter values a run of this node would compute: the ones
        ticked on ITS canvas, whichever tab is asking."""
        canvas = edge_view.visibility.canvas_of_node(node_id)
        if canvas not in _values_by_canvas:
            _values_by_canvas[canvas] = _current_value_texts(
                edge_view.visibility.hidden_values_on(canvas)
            )
        return _values_by_canvas[canvas]

    agg = gb.group_call_sites_by_wiring(
        agg,
        values_of=lambda step: values_of(ids.fn_node_id(*step)),
        manual_edges=manual_edges_for_fn_lookup,
        manual_nodes=manual_nodes,
        token_for=token_for,
        is_current=identity.is_current,
        removed_constants=gb.removed_constants_by_fkey(agg, fn_arguments),
    )
    for bare in tab_wirings:
        # Never run from this tab: the rows are another tab's results.
        step = ids.parse_fn_node_id(bare)
        if step in agg.fn_variants_map and step not in identity.current_on_tab:
            agg.fn_variants_map[step] = []
    # What each step reads, the lines drawn onto it included, for the colours.
    reads: dict[str, dict] = {
        ids.fn_node_id(*step): params
        for step, params in gb.input_params_with_manual_edges(
            agg.fn_input_params,
            agg.fn_outputs,
            agg.fn_constants,
            agg.path_inputs,
            manual_edges_for_fn_lookup,
            token_for,
            manual_nodes=manual_nodes,
            hidden_edge_ids=hidden_edge_ids,
        ).items()
    }
    # The ONE hidden-node filter, for display — identity is fixed by now.
    # Grouped keys are (fn, node token), which is what a hidden function
    # node's id parses to, so hiding a function node matches here.
    logger.info("[pipeline] Filtering hidden nodes")
    gb.filter_hidden(agg, hidden_ids)

    # --- Build fn_params_map and saved_configs ---
    # fn_params_map and saved_configs are keyed by fn_name (the signature
    # and saved settings don't vary across call sites).
    logger.info("[pipeline] Building function parameter maps and saved configs")
    fn_names = {fn for fn, _ in agg.fn_input_params.keys()}
    logger.debug(
        "[pipeline] building parameter maps for %d unique function(s)", len(fn_names)
    )
    fn_params_map: dict[str, list[str]] = {
        fn: fn_params_from_registry(fn) for fn in fn_names
    }

    # Config keyed by node_id -- the authoritative store, and the only one that
    # can hold a setting for a node that has already run (a DB-derived node has
    # no _pipeline_nodes row at all). Passed alongside the fn_name-keyed map
    # below, which stays as the fallback for manual nodes.
    node_configs = _ps.get_node_configs(db, pipeline_id)

    saved_configs: dict[str, dict | None] = {}
    for fn in fn_names:
        # Only the legacy pre-call-id `fn__{fn}` node. Until 2026-10-22 this
        # also took the config of ANY hand-placed node with the same label,
        # so a fresh node's settings showed on the history node it would
        # graduate into. Function nodes no longer graduate (canvas-as-document
        # Stage 5), so that fallback put one node's settings on another.
        # A node's settings are keyed by its own id (node_configs).
        saved_configs[fn] = node_configs.get(legacy_fn_node_id(fn)) or manual_nodes.get(
            legacy_fn_node_id(fn), {}
        ).get("config")

    matlab_functions = set(_mr.get_all_function_names())
    matlab_output_order = {
        name: _mr.get_matlab_function(name).output_names for name in matlab_functions
    }

    # Build matlab_param_to_class from DB variants' output_num and, as a
    # fallback for ungraduated fns with no DB history yet, from persisted
    # manual edges.
    # Output order (domain.output_order owns it): each function's recorded
    # outputs= orders, newest run first. One query for every function; the
    # MATLAB mapping below and build_function_nodes both read it.
    from scistack_gui.domain.output_order import recorded_orders

    recorded_output_orders = recorded_orders(
        db, {fn for (fn, _cid) in agg.fn_input_params} | set(matlab_functions)
    )

    # Source 1: the recorded output NAMES (else DB variants' output_num) →
    # the fn's signature output name.
    from scistack_gui.domain.output_order import recorded_params

    from_db = _matlab_param_to_class_from_db(
        scidb_agg["functions"],
        matlab_functions,
        matlab_output_order,
        recorded_params(db, matlab_functions),
    )
    # Keyed by function name; a call site's own entry is added below under
    # (fn, cid). Read only through graph_builder.param_to_class_of.
    matlab_param_to_class: dict = {
        fn: dict(mapping) for fn, mapping in from_db.items()
    }

    from scistack_gui.domain.edge_resolver import infer_manual_fn_param_to_class
    from scistack_gui.ids import fn_node_id

    existing_node_labels_pre = {var_node_id(t): t for t in agg.all_var_types}
    for fn in matlab_functions:
        # Collect all DB-derived node IDs for this fn (one per call site)
        # plus any manual nodes that share the label.
        fn_ids = {
            fn_node_id(fn_name, cid)
            for (fn_name, cid) in agg.fn_input_params.keys()
            if fn_name == fn
        }
        fn_ids |= {
            nid
            for nid, meta in manual_nodes.items()
            if meta.get("type") == "functionNode" and meta.get("label") == fn
        }
        edge_map = infer_manual_fn_param_to_class(
            fn_node_ids=fn_ids,
            manual_edges=manual_edges_for_fn_lookup,
            manual_nodes=manual_nodes,
            existing_node_labels=existing_node_labels_pre,
        )
        if edge_map:
            existing = matlab_param_to_class.setdefault(fn, {})
            for p, c in edge_map.items():
                existing.setdefault(p, c)
        # INFO, not DEBUG, and attributed per source. An empty merged map is
        # the precondition for the fn↔output-variable edge disappearing from
        # the canvas, and at DEBUG the log showed only the empty result with
        # no way to tell which of the two sources failed.
        if fn in matlab_param_to_class or edge_map or fn in from_db:
            logger.info(
                "[pipeline] matlab_param_to_class: fn=%s from_db_output_num=%s "
                "from_manual_edges=%s merged=%s",
                fn,
                from_db.get(fn, {}),
                edge_map,
                matlab_param_to_class.get(fn, {}),
            )

    # Per call site (graph_builder.param_to_class_of reads these first): one
    # function placed twice can write a different class from the same named
    # output at each site, which the per-function map above cannot hold.
    site_differs: list[str] = []
    for fn, cid in agg.fn_input_params:
        if fn not in matlab_functions:
            continue
        site = _call_site_param_to_class(
            from_db.get(fn, {}),
            list(matlab_output_order.get(fn) or []),
            set(agg.fn_outputs.get((fn, cid), set())),
            infer_manual_fn_param_to_class(
                fn_node_ids={fn_node_id(fn, cid)},
                manual_edges=manual_edges_for_fn_lookup,
                manual_nodes=manual_nodes,
                existing_node_labels=existing_node_labels_pre,
            ),
        )
        if not site:
            continue
        matlab_param_to_class[(fn, cid)] = site
        if site != matlab_param_to_class.get(fn, {}):
            site_differs.append(f"{fn}/{cid}: {site}")
    if site_differs:
        logger.info(
            "[pipeline] matlab_param_to_class: %d call site(s) map their "
            "outputs differently from their function's map: %s",
            len(site_differs),
            "; ".join(site_differs),
        )

    # Python output ports declared on a node (outputPorts): drawn and wired
    # exactly like a MATLAB signature's outputs, through the same two maps
    # (domain.output_order.declared_python_ports; plan-python-output-ports).
    from scistack_gui.domain.output_order import declared_python_ports

    py_ports, py_port_to_class = declared_python_ports(
        node_configs,
        manual_nodes,
        matlab_functions,
        {
            fn: {fn_node_id(f, c) for (f, c) in agg.fn_input_params if f == fn}
            for fn in {f for (f, _c) in agg.fn_input_params}
        },
        manual_edges_for_fn_lookup,
        existing_node_labels_pre,
        recorded_output_orders,
        recorded_params(db, {f for (f, _c) in agg.fn_input_params}),
    )
    for fn, ports in py_ports.items():
        matlab_output_order[fn] = ports
        matlab_param_to_class[fn] = py_port_to_class.get(fn, {})

    # --- Load sweeps (source-scanned — see docs/claude/code-discovery-categories.md).
    # "Delete" only hides the node (layout_service.delete_parameter) — the source
    # declaration is never touched — so this must filter by hidden_ids
    # explicitly; unlike var__/pathInput__ nodes, a Parameter's declared
    # values have no DB-derived aggregation path that filter_hidden covers.
    source_parameters = {
        name: p
        for name, p in registry.get_parameters_registry().items()
        if f"{ids.PARAM_ID_PREFIX}{name}" not in hidden_ids
    }
    logger.debug(
        "[pipeline] loaded %d parameter(s) from registry", len(source_parameters)
    )

    # --- Build nodes (pure) ---
    logger.info("[pipeline] Building nodes (delegating to graph_builder)")
    nodes = gb.build_variable_nodes(agg.all_var_types, record_counts)
    var_node_count = len(nodes)
    # The Parameter nodes drawn here show THIS canvas's unticked values.
    hidden_const_values: dict[str, set] = edge_view.visibility.hidden_values_on(pipeline_id)
    # Constants and Sweeps are ONE node kind (Parameters, D6) — built
    # together so a Parameter never changes node type or id when a second
    # value turns its declaration from a Constant into a Sweep.
    entities_file = (
        str(registry._config.entities_file)
        if registry._config is not None and registry._config.entities_file is not None
        else None
    )
    nodes += gb.build_parameter_nodes(
        agg.const_counts,
        source_parameters,
        hidden_const_values,
        _ps.get_parameter_value_groups(db),
        entities_file,
    )
    const_node_count = len(nodes) - var_node_count
    nodes += gb.build_path_input_nodes(agg.path_inputs, _entities_file_name())
    # Merge nodes history recorded (docs/claude/merge-node.md). The node's own
    # setting (config mergeHow, written by the panel or by adoption) is what
    # the next canvas run uses, so it is what the node shows.
    for merge_node in gb.build_merge_nodes(gb.merge_specs_from_history(agg.fn_input_params)):
        merge_cfg = (manual_nodes.get(merge_node["id"]) or {}).get("config") or {}
        if "mergeInputs" in merge_cfg:
            # The stated per-port settings are what the next run uses.
            from scistack_gui.domain.edge_resolver import merge_unreproducible_slots

            merge_node["data"]["inputs"] = dict(merge_cfg.get("mergeInputs") or {})
            merge_node["data"]["unreproducible"] = merge_unreproducible_slots(
                merge_cfg.get("mergeInputs")
            )
        stated = merge_cfg.get("mergeHow")
        if stated:
            merge_node["data"]["how"] = stated
            if stated != merge_node["data"]["recorded_how"]:
                logger.info(
                    "[merge-node] %s: how=%s on the canvas, %s in history -- the "
                    "next canvas run uses %s",
                    merge_node["id"], stated, merge_node["data"]["recorded_how"], stated,
                )
        nodes.append(merge_node)
    path_input_node_count = len(nodes) - var_node_count - const_node_count
    sweep_node_count = 0
    # A MATLAB function whose run wrote MORE outputs than its signature
    # declares (a for_columns split: one return value per group, one output
    # variable per group) cannot draw one handle per signature output: it
    # draws one per output CLASS, in recorded order, like a Python function.
    # Dropping its param mapping here makes build_function_nodes and
    # build_edges both use class-named handles.
    for fn in matlab_class_handle_functions(
        matlab_functions, matlab_output_order, recorded_output_orders
    ):
        matlab_output_order.pop(fn, None)
        # Its call sites' entries too: (fn, cid) keys.
        for key in [
            k for k in matlab_param_to_class
            if k == fn or (isinstance(k, tuple) and k[0] == fn)
        ]:
            matlab_param_to_class.pop(key)
    nodes += gb.build_function_nodes(
        agg.fn_input_params,
        agg.fn_outputs,
        agg.fn_constants,
        agg.fn_variants_map,
        fn_params_map,
        matlab_functions,
        saved_configs,
        matlab_output_order=matlab_output_order,
        matlab_param_to_class=matlab_param_to_class,
        node_configs=node_configs,
        recorded_output_orders=recorded_output_orders,
    )
    # Every recorded step as a node, before the document view keeps only the
    # stored ones: a step upstream is judged whether or not a canvas draws it.
    recorded_steps = {n["id"]: n for n in nodes if n["type"] == "functionNode"}
    fn_node_count = (
        len(nodes)
        - var_node_count
        - const_node_count
        - path_input_node_count
        - sweep_node_count
    )
    logger.info(
        "[pipeline] built %d nodes: %d variable, %d constant, %d path input, "
        "%d sweep, %d function",
        len(nodes),
        var_node_count,
        const_node_count,
        path_input_node_count,
        sweep_node_count,
        fn_node_count,
    )

    # Inputs drawn onto a node are shown from its stored edges, after the
    # document view (gb.document_input_params). The overlay that patched a
    # history node with the edges drawn onto it is gone (canvas-as-document
    # Stage 5): there is one source for an input, its edge.

    # --- Tag disconnected function nodes ---
    # By this point agg is grouped by NODE, so a function node id's trailing
    # segment is the same token `hidden_wirings` was given `token_for` for —
    # directly comparable to disconnected_wirings with no further translation.
    # Visual/state only (see run_state above
    # for the actual color); execution_service enforces un-runnability
    # independently at run time.
    if disconnected_wirings:
        tagged = 0
        for node in nodes:
            if node["type"] != "functionNode":
                continue
            parsed = ids.parse_fn_node_id(node["id"])
            if parsed is not None and parsed in disconnected_wirings:
                node["data"]["disconnected"] = True
                tagged += 1
        logger.debug("[pipeline] tagged %d function node(s) disconnected", tagged)

    # --- Build edges (pure) ---
    logger.info("[pipeline] Building edges (delegating to graph_builder)")
    # What the canvas draws (a connection crossing a submodule is two edges);
    # every "what is this node wired to" below uses manual_edges_for_fn_lookup.
    manual_edges_list = edge_view.drawn_list
    edges = gb.build_edges(
        agg.fn_input_params,
        agg.fn_outputs,
        agg.const_fns,
        agg.path_inputs,
        manual_edges_list,
        hidden_ids,
        matlab_param_to_class=matlab_param_to_class,
        hidden_edge_ids=hidden_edge_ids,
        fn_parameter_names=agg.fn_parameter_names,
        fn_glue_chains=agg.fn_glue_chains,
        manual_nodes=manual_nodes,
    )
    logger.info("[pipeline] built %d edges", len(edges))

    # --- Merge manual nodes ---
    # pipelineNode entries are NOT generic manual nodes: they are built by
    # scope_service (ports + binding) after filtering, so exclude them here.
    logger.info("[pipeline] Merging manual nodes (delegating to graph_builder)")
    positions_by_scope = layout_store.read_positions_by_scope()
    saved_positions: dict = {}
    for _scope_positions_map in positions_by_scope.values():
        saved_positions.update(_scope_positions_map)
    logger.debug(
        "[pipeline] loaded %d saved position(s) across %d scope(s)",
        len(saved_positions),
        len(positions_by_scope),
    )
    # Hidden rows are not drawn. A removed node keeps its stored row (never
    # delete; layout.delete_node only hides it), so the hide is what takes it
    # off this canvas. Asked of THIS canvas's occurrence of each row: a shared
    # entity's one row is drawn on several canvases (domain.visibility).
    hidden_rows = sorted(
        nid
        for nid in manual_nodes
        if edge_view.visibility.node_hidden_on(pipeline_id, nid)
    )
    if hidden_rows:
        logger.debug("[pipeline] %d hidden stored row(s) not drawn: %s", len(hidden_rows), hidden_rows)
    mergeable_manual_nodes = {
        nid: meta
        for nid, meta in manual_nodes.items()
        if meta.get("type") != "pipelineNode" and nid not in hidden_rows
    }
    to_add, graduations = gb.merge_manual_nodes(
        nodes, mergeable_manual_nodes, saved_positions
    )

    # Function nodes no longer graduate (plan-canvas-as-document Stage 5):
    # `merge_manual_nodes` folds entity boxes only. The wiring-matching passes
    # that used to sit here (reject a label match whose wiring conflicts,
    # promote a unique wiring match, prefer the graduation with wiring
    # evidence) existed to decide which same-named history node a hand-placed
    # function node "really" was. A node that ran claims its wiring at
    # dispatch, so it IS that history node under its own id, and nothing is
    # left to decide.
    existing_node_labels = {n["id"]: n["data"]["label"] for n in nodes}

    # Collision guard, entities only: two hand-placed boxes of one entity can
    # both resolve to the same canonical node. One folds; the others stay
    # separate boxes (today's behaviour, user decision D3) rather than being
    # deleted with nothing left to show for them.
    by_target: dict[str, list[gb.GraduationAction]] = {}
    for action in graduations:
        by_target.setdefault(action.new_id, []).append(action)
    deduped_graduations = []
    for target_id, actions in by_target.items():
        winner, losers = actions[0], actions[1:]
        deduped_graduations.append(winner)
        for loser in losers:
            logger.warning(
                "[pipeline] fold collision on target %s: %s and %s both fold "
                "into it — keeping %s, %s stays a separate box",
                target_id,
                winner.old_id,
                loser.old_id,
                winner.old_id,
                loser.old_id,
            )
            to_add.append(loser.old_id)
    graduations = deduped_graduations

    # Execute graduation side effects.
    logger.info("[pipeline] Executing %d graduation action(s)", len(graduations))
    for action in graduations:
        layout_store.graduate_manual_node(
            action.old_id, action.new_id, take_old_position=action.take_old_position
        )
        logger.debug(
            "[pipeline] graduated manual node: %s -> %s", action.old_id, action.new_id
        )
        # graduate_manual_node rewrites edge endpoints in the DB
        # (pipeline_store.rename_edge_endpoints), but `edges` here was
        # already built earlier in this same call — patch it in-memory too
        # so this response isn't missing edges that just got graduated.
        for e in edges:
            if e["source"] == action.old_id:
                e["source"] = action.new_id
            if e["target"] == action.old_id:
                e["target"] = action.new_id
        # Same in-memory patch for the node's config: build_function_nodes
        # and apply_placement_configs read the pre-graduation node_configs
        # snapshot, so without this the first response after a graduation
        # shows defaults and every toggle looks reset until the next
        # rebuild (pipeline_store.migrate_node_config moved the row).
        # The snapshot must also FORGET the fresh id, or apply_placement_
        # configs' orphan check (which reads this dict, not the DB) names a
        # row that was just moved.
        old_bare = ids.strip_placement(action.old_id)
        for stale_key in [k for k in node_configs if ids.strip_placement(k) == old_bare]:
            node_configs.pop(stale_key, None)
        moved_cfg = _ps.get_node_config(db, action.new_id)
        if moved_cfg:
            node_configs[action.new_id] = moved_cfg
            target_node = next(
                (n for n in nodes if n["id"] == action.new_id), None
            ) or next(
                (n for n in nodes if n["id"] == ids.strip_placement(action.new_id)),
                None,
            )
            if target_node is not None:
                gb._apply_saved_config(target_node["data"], moved_cfg)
                logger.debug(
                    "[pipeline] applied graduated config %s onto %s in this response",
                    sorted(moved_cfg),
                    target_node["id"],
                )

    # Build and append manual nodes that should be added.
    logger.info("[pipeline] Building %d manual node(s) to add", len(to_add))
    # The wirings a hand-placed node states, for its verdict (_own_call_ids).
    stated_wirings: dict[str, set[str]] = dict(tab_wirings)
    for node_id in to_add:
        meta = manual_nodes[node_id]
        # For function nodes, resolve edges and compute state.
        resolved_input_params = None
        resolved_output_types = None
        state_output_types: list[str] = []
        if meta["type"] == "glueNode":
            # Handles only. A glue node has no run state to compute (D5) and
            # no output type to resolve — its output is fused into whatever
            # consumes it and is never saved, so a glue node feeding nothing
            # renders inert rather than red.
            fn_label = meta["label"]
            resolved_input_params = {
                p: "" for p in fn_params_from_registry(fn_label)
            }
            glue_resolved = resolve_function_edges(
                fn_node_ids={node_id},
                manual_edges=manual_edges_for_fn_lookup,
                manual_nodes=manual_nodes,
                existing_node_labels=existing_node_labels,
            )
            # Display only: handle labels are strings, so a multi-type input
            # shows its first candidate. Never an identity input.
            for p, ts in glue_resolved.input_type_candidates.items():
                if ts:
                    resolved_input_params[p] = ts[0]
        elif meta["type"] == "functionNode":
            fn_label = meta["label"]
            sig_params = fn_params_from_registry(fn_label)
            resolved = resolve_function_edges(
                fn_node_ids={node_id},
                manual_edges=manual_edges_for_fn_lookup,
                manual_nodes=manual_nodes,
                existing_node_labels=existing_node_labels,
            )
            # Display only (see the glue branch above): first candidate per
            # handle. Never an identity input.
            inferred_inputs = {
                p: ts[0] for p, ts in resolved.input_type_candidates.items() if ts
            }
            resolved_input_params = {p: inferred_inputs.get(p, "") for p in sig_params}
            for p, t in inferred_inputs.items():
                if p not in resolved_input_params:
                    resolved_input_params[p] = t
            # Output order (domain.output_order): a recorded order for this
            # function if any run of it recorded one, else the order the
            # output edges were drawn (manual edges come back drawn-first).
            from scistack_gui.domain.output_order import node_output_order
            from scistack_gui.services.execution_service import with_implicit_figure

            resolved_output_types = node_output_order(
                resolved.output_types,
                recorded_output_orders.get(fn_label),
                edge_order=resolved.output_types,
            )
            # For state computation, always use the edge-resolved output types
            # (the actual variable class names like 'XSENSLoaded'), NOT the
            # MATLAB declared output parameter names (like 'extracted_data').
            # A plot_ node with no output drawn states its figure's implicit type.
            state_output_types = resolved_output_types or with_implicit_figure(
                db, node_id, fn_label, resolved
            ).output_types
            # For manual MATLAB function nodes, always use the declared output
            # names from the function signature as handles. Connected edges carry
            # the actual var-label mapping via sourceHandle, so the handle set
            # must always match the full signature regardless of what's wired up.
            if _mr.is_matlab_function(fn_label):
                info = _mr.get_matlab_function(fn_label)
                resolved_output_types = list(info.output_names)
                logger.debug(
                    "manual fn %s (MATLAB): using declared output_names=%s, "
                    "edge-resolved output_types=%s",
                    fn_label,
                    resolved_output_types,
                    state_output_types,
                )
            elif fn_label in py_ports:
                # Python ports declared on the node: drawn like a MATLAB
                # signature (edges carry out__{port}).
                resolved_output_types = list(py_ports[fn_label])
            if state_output_types:
                # The step this node STATES: its verdict is that wiring's own
                # recorded runs (_own_call_ids), or "never ran".
                # One wiring per arm of an EachOf (several variables or path
                # inputs on one input), as a Run records and claims them
                # (execution_service.record_dispatch_wirings). Until
                # 2026-12-15 the list itself was hashed, which matches no
                # history, so such a node stayed red after its run.
                stated_wiring = [
                    gb.wiring_id(fn_label, arm_inputs, set(state_output_types), arm)
                    for arm_inputs in variable_arm_inputs(
                        {p: t for p, t in resolved.input_types.items() if t}
                    )
                    for arm in path_input_arm_bindings(resolved.path_input_params)
                ]
                stated_wirings[node_id] = set(stated_wiring)
                logger.info(
                    "[pipeline] manual fn node %s (%s): states wiring %s (outputs=%s, inputs=%s)",
                    node_id,
                    fn_label,
                    stated_wiring,
                    state_output_types,
                    inferred_inputs,
                )
            reads[str(ids.strip_placement(node_id))] = {
                p: ts for p, ts in resolved.input_type_candidates.items() if ts
            }

        node = gb.build_manual_node(
            node_id,
            meta,
            resolved_input_params,
            resolved_output_types,
            matlab_functions,
            node_config=node_configs.get(node_id),
        )
        if state_output_types:
            # The Variable class behind each handle, as a recorded node has:
            # a MATLAB handle is a signature name scidb never stored.
            node["data"]["output_classes"] = list(state_output_types)
        nodes.append(node)
        logger.debug(
            "[pipeline] built manual node: %s (type=%s, label=%s)",
            node_id,
            meta["type"],
            meta["label"],
        )

    # --- Scope filtering (nested pipelines) ---
    # Graduations above MOVE positions (the scope-membership record for
    # DB-derived nodes) and delete manual-node rows; filtering on the
    # pre-graduation snapshots would place a just-graduated node in the
    # root scope (no position found) while its position actually lives in
    # a sub scope — so refresh both inputs when any graduation ran.
    if graduations:
        positions_by_scope = layout_store.read_positions_by_scope()
        manual_nodes = _ps.get_manual_nodes(db)
        logger.debug(
            "[pipeline] refreshed scope-membership inputs after %d graduation(s)",
            len(graduations),
        )

    # --- Adoption (plan-canvas-as-document Stage 2) ---
    # Whatever history would draw that the document does not store yet is
    # stored now, once, under the id it already has, so this build and every
    # later one draw the same picture whether or not history is still there.
    # Inside an undoable handler's recording window it is NOT written (it is
    # not an undo step; see services/adoption.py) and the plan is only drawn.
    from scistack_gui.stores import history as _history
    from scistack_gui.domain.adoption import document_view
    from scistack_gui.services import adoption as _adoption

    # A named script run that rewired a step (Q6): the step's old stored
    # edges are hidden first, so adoption below adds the new wiring's edges
    # instead of drawing both wirings on one node.
    retired = _adoption.retire_rewired_edges(
        db, identity.rewired_by_step, edges, manual_edges_for_fn_lookup, manual_nodes,
        frozenset(tab_wirings),
    )
    if retired:
        edge_view = effective_edges(
            db, pipeline_id, caller=f"build_graph({pipeline_id}) after a named rewire"
        )
        manual_edges_list = edge_view.drawn_list
        manual_edges_for_fn_lookup = edge_view.wiring_list
        hidden_edge_ids = set(edge_view.hidden_edge_ids)
    adoption_plan, combo_hides = _adoption.plan_for_build(
        db,
        nodes=nodes,
        edges=edges,
        manual_nodes=manual_nodes,
        # Every tab's connections: one drawn on another tab is stored already.
        drawn_edges=manual_edges_list + edge_view.project_wide.wiring_list,
        positions_by_scope=positions_by_scope,
        agg=history_agg,
        scidb_agg=scidb_agg,
    )
    adoption_event = None
    deferred_adoption = None
    if not adoption_plan.empty or combo_hides:
        if _history.is_recording():
            deferred_adoption = adoption_plan
            logger.info(
                "[pipeline] adoption deferred (inside an undoable edit's recording "
                "window; the next plain build stores it): %s",
                adoption_plan.summary(),
            )
        else:
            # No node may get another id between adoption's check and its write.
            with _identity_turn():
                adoption_event = _adoption.write(db, adoption_plan, combo_hides)
            manual_nodes = _ps.get_manual_nodes(db)
            edge_view = effective_edges(
                db, pipeline_id, caller=f"build_graph({pipeline_id}) after adoption"
            )
            manual_edges_list = edge_view.drawn_list
            manual_edges_for_fn_lookup = edge_view.wiring_list

    # --- The document view (Stage 3) ---
    # Only stored rows are drawn. History annotates the nodes kept (run
    # state, counts, variant rows), joined by id; it no longer decides what
    # exists. This also replaces the duplicate-edge cleanup graduation needed
    # (drop_superseded_manual_edges): one edge per connection survives.
    edge_tracer = _DrawnEdgeTracer(pipeline_id, manual_edges_list, manual_nodes, positions_by_scope)
    edge_tracer.check("build_edges/filter_hidden/adoption", edges)
    nodes, edges, document_counts = document_view(
        nodes,
        edges,
        manual_nodes=manual_nodes,
        drawn_edges=manual_edges_list,
        pending=deferred_adoption,
        end_on_canvas=_end_on_canvas_test(db, pipeline_id, nodes, manual_nodes, positions_by_scope),
    )
    edge_tracer.check("document_view", edges)
    logger.info("[pipeline] document view scope=%s: %s", pipeline_id, document_counts)
    inputs_changed = gb.document_input_params(
        nodes,
        manual_edges_for_fn_lookup + (deferred_adoption.edges if deferred_adoption else []),
        manual_nodes,
        existing_node_labels,
    )
    if inputs_changed:
        logger.info(
            "[pipeline] %d function node(s) show inputs from their stored edges "
            "that differ from what history recorded",
            inputs_changed,
        )

    # Every function node, on EVERY canvas, before the view narrows to this one.
    all_steps = {**recorded_steps, **{n["id"]: n for n in nodes if n["type"] == "functionNode"}}
    # For a placement's two badges (GitHub #27): which steps inside
    # are disconnected, and what each submodule canvas draws, so the route
    # trace can say whether anything inside still runs end to end.
    from scistack_gui.services.scope_service import build_pipeline_nodes, submodule_canvases

    fn_disconnected = {
        n["id"]: n["data"].get("label") or n["id"]
        for n in nodes
        if n.get("type") == "functionNode" and (n.get("data") or {}).get("disconnected")
    }
    inner = submodule_canvases(db, nodes, edges) if fn_disconnected else None
    # What this pipeline contains, submodules included, for the left panel's
    # "this pipeline only" and its Data colours (docs/claude/left-panel.md).
    # Read from the full graph, before it narrows to this canvas.
    from scistack_gui.services.scope_service import pipeline_members

    members = (
        pipeline_members(
            db, nodes, edges, pipeline_id, manual_nodes=manual_nodes,
            vis=edge_view.visibility, positions_by_scope=positions_by_scope,
        )
        if with_run_states
        else None
    )

    logger.info("[pipeline] Filtering graph to scope %s", pipeline_id)
    from scistack_gui.domain.scope_filter import resolve_scope_view

    nodes, edges = resolve_scope_view(
        nodes, edges, pipeline_id, manual_nodes, positions_by_scope
    )
    edge_tracer.check("resolve_scope_view", edges)
    # Config saved under a placement-qualified id (``...::scope``) is only
    # findable once the ids have been resolved -- build_function_nodes above
    # ran on bare ids. See gb.apply_placement_configs.
    applied = gb.apply_placement_configs(nodes, node_configs)
    stale_settings = gb.stale_settings_warning(gb.config_orphans(nodes, node_configs)[1])
    if applied:
        logger.info(
            "[pipeline] rehydrated placement-qualified config on %d node(s)", applied
        )

    # --- Verdicts and colours ---
    # Now, when the settings of every node drawn here are final and before the
    # pipeline boxes roll their steps up. scidb's words and answer; the GUI
    # only adds the ✂ chip (step_status_service).
    fn_states: "dict[str, str] | None" = None
    judged_steps = None
    if with_run_states:
        from scistack_gui.services.step_status_service import attach_step_verdicts

        drawn_ids = {str(ids.strip_placement(n["id"])) for n in nodes}
        needed = {ids.fn_node_id(*step) for step in to_check.steps} | to_check.never_run
        elsewhere = _on_their_own_canvas(
            db, [all_steps[i] for i in sorted(needed - drawn_ids) if i in all_steps], edge_view
        )
        judged = [n for n in nodes if n["type"] == "functionNode"] + elsewhere
        verdicts = attach_step_verdicts(
            db,
            judged,
            _own_call_ids(judged, history_agg, agg, stated_wirings, values_of, edge_view),
            facts=facts,
        )
        fn_states, waits = _colour_nodes(
            nodes, elsewhere, to_check, reads,
            {v for v, count in record_counts.items() if count > 0}, agg.all_var_types,
        )
        from scistack_gui.services.submodule_status_service import JudgedSteps

        judged_steps = JudgedSteps(
            nodes={str(ids.strip_placement(n["id"])): n for n in judged},
            verdicts={str(ids.strip_placement(i)): v for i, v in verdicts.items()},
            waits=waits, hidden=frozenset(hidden_steps),
        )

    # Which for_columns groups each output handle carries (its tooltip).
    grouped = gb.mark_output_groups(nodes)
    if grouped:
        logger.debug("[pipeline] %d node(s) carry for_columns output groups", grouped)

    # Declared Python output ports vs the order the newest run recorded
    # (user decision 3a: the declared order wins for canvas runs, and says so).
    from scistack_gui.domain.output_order import declared_order_note

    for n in nodes:
        fn = (n.get("data") or {}).get("label")
        if n.get("type") != "functionNode" or fn not in py_ports:
            continue
        note = declared_order_note(
            py_ports[fn], py_port_to_class.get(fn, {}), recorded_output_orders.get(fn)
        )
        if note:
            n["data"]["outputOrderNote"] = note
            logger.info("[pipeline] %s: %s", fn, note)

    # Intent the last run did not use (decision A: a script run ignores the
    # GUI's statements) — one batched provenance query for every function
    # with a saved selection, or whose runs filtered an input by a derived key
    # (the node may no longer say so), then a pure pass over the nodes.
    from scidb.provenance import query as _pq

    function_data = [n["data"] for n in nodes if n.get("type") == "functionNode"]
    fn_with_selections = {d.get("label") for d in function_data if d.get("columnSelections")}
    if function_data:
        try:
            fn_with_selections |= _pq.filtered_functions(db._duck) & {d.get("label") for d in function_data}
        except Exception:  # a marker must never break the graph build
            logger.warning("[pipeline] filtered_functions lookup failed", exc_info=True)
    if fn_with_selections:
        try:
            latest = _pq.latest_runs(db._duck, fn_with_selections)
        except Exception:  # a marker must never break the graph build
            logger.warning("[pipeline] latest_runs lookup failed", exc_info=True)
            latest = {}
        marked = gb.mark_unused_intent(nodes, latest)
        if marked:
            logger.info(
                "[pipeline] %d node(s) state an input selection their last run "
                "did not use",
                marked,
            )
    n_options = gb.mark_unreflected_run_options(nodes)
    if n_options:
        logger.info(
            "[pipeline] %d node(s) state run options their last saved run did not use",
            n_options,
        )
    if include_history:
        n_history = gb.attach_history_rows(nodes, agg.fn_history_rows)
        logger.info(
            "[pipeline] history asked for (scope=%s): %d history row(s) attached",
            pipeline_id,
            n_history,
        )
    nodes += build_pipeline_nodes(
        db,
        pipeline_id,
        fn_states,
        canvas_edges=edges,
        fn_disconnected=fn_disconnected,
        inner=inner,
        port_wiring=edge_view.port_wiring,
        judged=judged_steps,
        drawn_edges=edge_view.drawn_list,
        unchecked=set() if fn_states is None else set(all_steps) - set(fn_states) - hidden_steps,
    )
    _annotate_port_defaults(db, nodes, manual_nodes, edge_view.port_wiring)
    from scistack_gui.domain.scope_filter import warn_dangling_edges

    warn_dangling_edges(pipeline_id, nodes, edges)

    # --- Input port order ---
    # Last, so every overlay that can add an input (manual edges onto history
    # nodes, manual and glue nodes) is already in. gb.input_port_order owns
    # the order and gb.port_visibility which ports are drawn (fed = the edges
    # this canvas draws); the frontend draws data.input_ports as is.
    arguments: dict[str, list] = {}
    for n in nodes:
        label = n["data"].get("label")
        if n["type"] in ("functionNode", "glueNode") and label not in arguments:
            arguments[label] = fn_arguments(label)
    fed_ports: dict[str, set[str]] = {}
    for e in edges:
        arg = handle_name(e.get("targetHandle"))
        if arg:
            fed_ports.setdefault(e.get("target"), set()).add(arg)
    ported = gb.assign_input_ports(nodes, arguments, fed_ports)
    logger.info("[pipeline] assigned input port order on %d node(s)", ported)

    # --- Endpoint classification (plot_/stat_ prefixes) ---
    # Detection lives in scidb (roles.endpoint_kind — same source of truth as
    # Pipeline.endpoints()/for_each's endpoint policy); the GUI only tags.

    endpoint_count = 0
    for n in nodes:
        if n["type"] == "functionNode":
            kind = endpoint_kind(n["data"]["label"])
            if kind is not None:
                n["data"]["endpoint_kind"] = kind
                endpoint_count += 1
                if kind == "plot":
                    n["data"]["figure_output"] = _figure_output_setting(n["data"], fed_ports.get(n["id"], ()))
    if endpoint_count:
        logger.info("[pipeline] tagged %d endpoint node(s)", endpoint_count)

    # Which variant each Variable node shows: the popup's "current" card(s)
    # (scidb _mark_defaults), never re-derived here. Asked now, when the graph
    # holds only what this canvas draws: until 2026-12-21 every build asked for
    # every variable in the project (12 for a tab that draws 2, ~6 s of 18).
    # The left panel also counts the variables inside this pipeline's
    # submodules (members_wire), so their cards come from the same read.
    from scistack_gui.services.variant_cards_service import (
        attach_canvas_variants,
        attach_scope_counts,
    )

    with within_canvas_facts(facts.on(pipeline_id)):
        variant_cards = attach_canvas_variants(
            db,
            nodes,
            record_counts,
            also=(members or {}).get("variables", ()) if with_run_states else (),
        )
    attach_scope_counts(db, nodes, pipeline_id, variant_cards)

    if with_run_states:
        from scistack_gui.services.step_status_service import attach_outdated_variants

        attach_outdated_variants(db, nodes, variant_cards)
        from scistack_gui.services.step_status_service import members_wire

        pipeline_members_wire = members_wire(db, members, nodes, record_counts, variant_cards)

    logger.info("[pipeline] Graph build complete - assembling final result")
    node_types = {}
    for n in nodes:
        t = n["type"]
        node_types[t] = node_types.get(t, 0) + 1
    logger.info(
        "[pipeline] graph built successfully (scope=%s): %d total nodes (%s), %d edges",
        pipeline_id,
        len(nodes),
        ", ".join(f"{c} {t}" for t, c in sorted(node_types.items())),
        len(edges),
    )
    # Which Parameter nodes, by id, and what each is wired into. A count
    # alone could not tell a duplicate apart from a second real Parameter
    # (cleanup-audit B1 had to be diagnosed from counts).
    if logger.isEnabledFor(logging.DEBUG):
        param_targets: dict[str, list[str]] = {}
        for e in edges:
            if str(e.get("source", "")).startswith(ids.PARAM_ID_PREFIX):
                param_targets.setdefault(e["source"], []).append(
                    f"{e.get('target')}.{e.get('targetHandle')}"
                )
        logger.debug(
            "[pipeline] parameter nodes: %s",
            {
                n["id"]: param_targets.get(n["id"], [])
                for n in nodes
                if n["type"] == "parameterNode"
            },
        )

    from scistack_gui.services.scope_service import accepts_ports, is_hypothesis

    # Top-level canvas (any hypothesis tab) or submodule: scope_service owns the
    # answer, and readers take what follows from it here, never from their own
    # idea of which scope id is the root.
    #   accepts_ports:  the canvas shows "Add input/output port" (a submodule).
    #   whole_pipeline: this graph describes a whole pipeline with its verdicts,
    #                   so the left panel shows it (a hypothesis, built with run
    #                   states; not a submodule, not Plot Studio's stateless
    #                   picker build).
    top_level = is_hypothesis(db, pipeline_id)
    result = {
        "nodes": nodes,
        "edges": edges,
        "pipeline_id": pipeline_id,
        "accepts_ports": accepts_ports(db, pipeline_id),
        "whole_pipeline": top_level and with_run_states,
    }
    logger.info(
        "[pipeline] scope=%s hypothesis=%s accepts_ports=%s whole_pipeline=%s",
        pipeline_id, top_level, result["accepts_ports"], result["whole_pipeline"],
    )
    if with_run_states:
        # The Activity Bar tree's "Exclusions (N)" (GitHub #28): carried on the
        # graph the extension host already relays, so it needs no endpoint.
        from scistack_gui.services.step_status_service import exclusions_wire

        result["exclusions"] = exclusions_wire(db)
        result["pipeline_members"] = pipeline_members_wire
    # How much of this canvas is stored rows vs. re-derived from run history
    # on every build (plan-canvas-as-document Stage 0). The stages that
    # follow drive `nodes_derived` and `edges_derived` to zero.
    from scistack_gui.domain.canvas_shape import canvas_sources

    logger.info(
        "[pipeline] canvas_sources scope=%s: %s",
        pipeline_id,
        canvas_sources(result, set(manual_nodes)),
    )
    # Plot Studio's "Which variable?" picker can pick only what this canvas
    # draws. Which registered variables it does not draw, and why
    # (.claude/plan-plot-picker-off-canvas-variables.md). One cheap SELECT;
    # a diagnostic never fails a build.
    try:
        from scistack_gui.domain.canvas_shape import variables_not_drawn

        gap = variables_not_drawn(
            result,
            db.record_store.variable_names(),
            hidden_ids,
            scidb_agg["variables"],
        )
        logger.info(
            "[pipeline] variables_not_drawn scope=%s: registered %d, drawn %d, "
            "not drawn %d; hidden %s; no_run_history %s; no_records %s; other %s",
            pipeline_id,
            gap["registered"],
            gap["drawn"],
            gap["not_drawn"],
            gap["hidden"],
            gap["no_run_history"],
            gap["no_records"],
            gap["other"],
        )
    except Exception:
        logger.warning("[pipeline] variables_not_drawn failed", exc_info=True)
    if identity_warnings:
        # §7b: a popup, not just a log line. Two nodes stating identical
        # wiring compute identical things, so the state is almost certainly
        # unintended — and a warning buried in scistack.log is a warning nobody
        # reads. It is also recoverable (rewire one), which is why nothing is
        # merged and the message says what will happen until they differ.
        result["warnings"] = identity_warnings
    # Q1 (user, 2026-10-21): adoption is automatic, with a notification.
    notice = _adoption.notification(adoption_plan, adoption_event) if adoption_event else None
    if notice is not None:
        result.setdefault("warnings", []).append(notice)
    # Settings saved on a node from an older session that no node reads any
    # more: until 2026-12-20 only a WARN in the log said so
    # (.claude/plan-gui-state-one-owner.md, stage 1).
    if stale_settings is not None:
        result.setdefault("warnings", []).append(stale_settings)
    return result
