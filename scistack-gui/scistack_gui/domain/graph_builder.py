"""
Pure graph-building logic for the pipeline DAG.

Builds React Flow nodes and edges from pre-fetched data. No I/O — works
entirely on plain Python data structures (dicts, lists, sets, strings).
"""

from __future__ import annotations

import json
import logging
from collections import defaultdict, deque
from collections.abc import Callable
from dataclasses import dataclass, field

from scidb.provenance.graph import compute_wiring_id as _compute_wiring_id
from scidb.provenance.graph import parse_path_input_spec as _parse_path_input_spec
from scidb.provenance.graph import strip_path_input_specs as _strip_path_input_specs

from scistack_gui.ids import (
    FN_ID_PREFIX,
    IN_HANDLE_PREFIX,
    MERGE_ID_PREFIX,
    MERGE_OUT_HANDLE,
    PARAM_ID_PREFIX,
    PATH_INPUT_ID_PREFIX,
    ROOT_SCOPE,
    VAR_ID_PREFIX,
    fn_node_id,
    handle_name,
    in_handle,
    out_handle,
    merge_node_id,
    merge_slot_handle,
    param_node_id,
    parse_fn_node_id,
    parse_placement_id,
    path_input_node_id,
    placement_id,
    strip_placement,
    var_node_id,
)
from scistack_gui.domain.output_order import node_output_order
from scistack_gui.domain.scope_filter import DECLARED_ONLY

logger = logging.getLogger(__name__)


FnKey = tuple[str, str]
"""(fn_name, call_id) — uniquely identifies a for_each call site.

Two for_each() invocations of the same fn that differ in inputs, constants,
where, distribute, or as_table produce different call_ids and therefore
different FnKeys. Since 2026-07-18 the CANVAS no longer shows one node per
call site: call sites are grouped by WIRING (see ``wiring_id`` /
``group_call_sites_by_wiring``) and render as variant rows inside one
node — a new constant value forks a new call_id in scidb (by design) but
lands in the SAME canvas node. State computation stays per call site.
"""


@dataclass
class AggregatedData:
    """Aggregated pipeline data from DB variants.

    Function-keyed fields use ``FnKey = (fn_name, call_id)`` so the same
    function reused from multiple for_each call sites appears as multiple
    distinct entries (and therefore multiple distinct function nodes).

    ``const_fns`` keeps a per-FnKey set of which call sites use each
    constant — that determines which call-site node receives the
    constant→function edge.
    """

    all_var_types: set[str] = field(default_factory=set)
    fn_input_params: dict[FnKey, dict] = field(
        default_factory=lambda: defaultdict(dict)
    )
    fn_outputs: dict[FnKey, set] = field(default_factory=lambda: defaultdict(set))
    const_counts: dict[str, dict] = field(
        default_factory=lambda: defaultdict(lambda: defaultdict(int))
    )
    const_fns: dict[str, set] = field(default_factory=lambda: defaultdict(set))
    fn_constants: dict[FnKey, set] = field(default_factory=lambda: defaultdict(set))
    path_inputs: dict[str, dict] = field(default_factory=dict)
    """Keyed by the PathInput's SOURCE-DECLARED name (resolved via
    ``resolve_path_input_name``, content-matched against the registry) —
    NOT the function parameter name, which can differ (``RAW_EMG`` bound to
    a ``signal`` param). Each entry: ``{"template", "root_folder",
    "alternate_templates", "functions": set[tuple[FnKey, param_name]]}`` —
    the per-membership ``param_name`` is needed because one PathInput can
    feed differently-named params across different functions."""
    fn_variants_map: dict[FnKey, list] = field(
        default_factory=lambda: defaultdict(list)
    )
    #: The recorded rows :func:`is_live_row` left out of ``fn_variants_map``:
    #: calls whose data was deleted, cleared or superseded. Kept apart so no
    #: reader of the live rows can pick one up by accident; drawn only when
    #: the user asks for history (:func:`attach_history_rows`).
    fn_history_rows: dict[FnKey, list] = field(
        default_factory=lambda: defaultdict(list)
    )
    fn_parameter_names: dict[FnKey, dict[str, str]] = field(
        default_factory=lambda: defaultdict(dict)
    )
    """``{fkey: {argument: Parameter node name}}`` — which Parameter node each
    constant argument belongs to, as scidb resolved it
    (``get_aggregated_variants`` / ``scidb.model.parameter.parameter_node_name``).
    ``const_counts``/``const_fns`` are keyed by NODE; ``fn_constants`` and
    variant rows by ARGUMENT (the handle). The two differ when a Parameter
    declared ``gaitrite_config`` feeds ``gaitRiteConfig`` (cleanup-audit B1);
    translate with :meth:`constant_node` / :meth:`constant_args`, never by
    assuming they are equal."""

    fn_glue_chains: dict[FnKey, dict[str, list[str]]] = field(
        default_factory=lambda: defaultdict(dict)
    )
    """``{fkey: {argument: [glue node names]}}`` — the glue chain the recorded
    runs passed each argument through (either head), as scidb recorded it
    (``get_aggregated_variants``). :func:`build_edges` uses it so a glued
    history input is drawn through its glue node rather than straight into
    the function — see :func:`history_glue_on_canvas`."""

    fn_steps: dict[tuple[str, str], list[str]] = field(default_factory=dict)
    """``{(fn_name, REAL call id): [step names]}`` — the ``for_each(step=...)``
    names of the runs behind each call site, oldest first (canvas-as-document
    Q6). Keyed by the real call id (:func:`call_id_of`), so splitting a call
    site by claims never loses it."""

    sites_by_wiring: dict[tuple[str, str], list[FnKey]] = field(default_factory=dict)
    """``{(fn_name, wiring id): [call sites]}``, set by
    :func:`group_call_sites_by_wiring`, without the ones passing an argument
    the function no longer takes. Read by :func:`own_call_ids`."""

    current_wirings: dict[FnKey, set[str]] = field(default_factory=dict)
    """``{(fn_name, node token): {wiring id}}``: what each node runs as NOW,
    not what it used to run as."""

    def constant_node(self, fkey: FnKey, argument: str) -> str:
        """The Parameter node a call site's constant *argument* belongs to."""
        return self.fn_parameter_names.get(fkey, {}).get(argument) or argument

    def constant_args(self, fkey: FnKey, node: str) -> list[str]:
        """The arguments of *fkey* that Parameter *node* fills (handles)."""
        args = [
            a for a in sorted(self.fn_constants.get(fkey, set()))
            if self.constant_node(fkey, a) == node
        ]
        return args or [node]


def edge_dedup_key(
    source: str, target: str, target_handle: str | None = None
) -> tuple:
    """The identity of a *connection*, independent of the edge's id.

    Two edges with this same key describe the same wire and must never both
    be rendered. Compare on BARE ids: DB-derived keys are always canonical,
    while a graduated manual edge can carry a ``::scope`` placement suffix
    (graduate_manual_node -> placement_id). resolve_scope_view resolves each
    endpoint into the viewing scope afterwards, so two edges over the same
    canonical pair are the same connection.

    An edge into an input port also keys on the argument it fills, whatever
    feeds it: one variable wired into three inputs of a function is three
    connections. Until 2026-12-21 only PathInputs did, so of ``Demographics``
    -> ``age`` / ``gender`` / ``smmi_value`` one line was drawn, and the other
    two hand-drawn ones were dropped as its duplicates.

    This is the single definition used both to dedup manual edges against
    DB-derived ones inside build_edges AND to re-check that invariant after
    something rewrites edge endpoints mid-build (graduation, the legacy
    wiring migration) — since 2026-10-22 the build dedups by connection in
    ``domain.adoption.document_view`` (drop_superseded_manual_edges is gone).
    """
    src = strip_placement(source)
    tgt = strip_placement(target)
    handle = target_handle or ""
    if handle.startswith(IN_HANDLE_PREFIX):
        return (src, tgt, handle[len(IN_HANDLE_PREFIX) :])
    return (src, tgt)


def is_manual_edge(edge: dict) -> bool:
    """Whether a built edge came from a manual (user-drawn) row.

    build_edges tags manual edges with ``data.manual``; DB-derived edges
    carry no ``data`` at all.
    """
    return bool((edge.get("data") or {}).get("manual"))


@dataclass
class GraduationAction:
    """Side-effect to execute after merge_manual_nodes (pure return value)."""

    old_id: str
    new_id: str
    #: True when the target placement already had a saved position and the
    #: hand-placed node's position should replace it (the user just placed and
    #: wired the manual node; the twin's position is usually stale). False keeps
    #: the original rule: the target's position is never overwritten.
    take_old_position: bool = False


#: Node types that name ONE entity, so two of them for the same label on one
#: canvas is never meaningful: a hand-placed one always folds into its DB twin,
#: even when the twin's placement is already positioned (2026-10-01). Function
#: nodes are not here: a second same-named function node can be a genuinely
#: new call site, and they graduate by wiring (graph_service refinement).
ENTITY_NODE_TYPES = frozenset(
    {"variableNode", "pathInputNode", "parameterNode", "mergeNode"}
)


# ---------------------------------------------------------------------------
# Wiring grouping (one canvas node per function + input/output shape)
# ---------------------------------------------------------------------------

_STATE_WORST_ORDER = {"red": 0, "pending": 1, "green": 2}


def strip_path_input_params(input_params: dict) -> dict:
    """*input_params* without the entries that are really PathInput specs —
    ``scidb.provenance.graph.strip_path_input_specs``, kept under the GUI's name."""
    return _strip_path_input_specs(input_params)


def wiring_id(fn_name: str, input_params: dict, out_types, path_inputs: dict) -> str:
    """16-hex id for a function's WIRING — the id a canvas node is keyed by
    and the subject every ``_intent`` statement is about.

    **The recipe is scidb's** (``scidb.provenance.graph.compute_wiring_id``), the
    same way ``call_id`` is: one owner below every caller, computed here by
    IMPORT rather than predicted. Until 2026-09-20 this module held the only
    copy, and each time the canvas and the run path disagreed the fix was a
    normalisation patch on this side (``strip_path_input_params``); the
    normalisation now lives inside the recipe, so both views hash alike by
    construction. The bytes are unchanged — node ids key saved layout
    positions and scope membership.
    """
    return _compute_wiring_id(fn_name, input_params, out_types, path_inputs)


def identity_token(fn_name: str, wiring: str) -> str:
    """A ``token_for`` that says a node's identity token IS its wiring.

    **The seam for allocated node ids** (D-2026-09-22-1,
    ``docs/claude/node-identity.md``). Every function below that used to
    derive a node id as ``fn__{fn}__{wiring_id}`` now asks a ``token_for``
    callable for the trailing segment instead.

    **``token_for`` is a REQUIRED parameter and this is not its default.**
    Deriving a node id from its wiring is the bug the whole change removes;
    if forgetting to pass the mapping silently fell back to doing exactly
    that, the regression would be invisible — no error, no log line, just the
    old behaviour. A missing argument is a ``TypeError`` at the call site
    instead (user decision 2026-09-23, the same reasoning as D-2026-09-22-5).

    So this exists for callers for which the equivalence is TRUE and worth
    stating: the pure-domain tests, which have no nodes and no database and
    are testing the graph shape rather than identity. Passing it there reads
    as an assumption declared, not a default inherited.

    Why a callable rather than a dict: the mapping is per graph build, is
    computed from the database, and is not available to the pure layer.
    """
    return wiring


def path_input_bindings_by_fkey(path_inputs: dict) -> dict[FnKey, dict[str, str]]:
    """Invert ``AggregatedData.path_inputs`` into ``{fkey: {param: declared
    PathInput name}}`` — the per-call-site shape ``wiring_id`` needs.

    ``path_inputs`` is keyed by DECLARED name with a ``functions`` list of
    ``(fkey, param_name)`` memberships, which is the wrong way round for
    every wiring_id call site.
    """
    out: dict[FnKey, dict[str, str]] = {}
    for pi_name, pi in (path_inputs or {}).items():
        for fkey, param_name in pi["functions"]:
            out.setdefault(fkey, {})[param_name] = pi_name
    return out


def is_live_row(row: dict) -> bool:
    """Whether a recorded variant row is in the LIVE database: scidb's
    ``live_record_count`` (``provenance.query.pipeline_variants``), the one
    owner. A row whose every record was deleted, cleared or superseded is
    history: kept in the database, not drawn. A row without the field (a
    synthesized or hand-built one) is live."""
    count = row.get("live_record_count")
    return count is None or count > 0


def attach_history_rows(nodes: list, fn_history_rows: "dict[FnKey, list]") -> int:
    """Give each function node ``data["historyVariants"]``: its recorded
    calls that hold no live data, IN PLACE. Returns how many rows.

    Only for a build the user asked history of (the canvas's "Show history"
    toggle, ``get_pipeline(include_history=True)``). The rows are for display
    alone: no state, never a run target (``execution_service`` reads live
    rows), and never mixed into ``data["variants"]``.

    Each row says what set that run apart: its constants, and its run options
    in full (``run_options``), since a history row is often one the node was
    since re-run away from.
    """
    by_node = {fn_node_id(*gkey): rows for gkey, rows in fn_history_rows.items() if rows}
    n = 0
    for node in nodes:
        rows = by_node.get(node.get("id"))
        if not rows or node.get("type") != "functionNode":
            continue
        node.setdefault("data", {})["historyVariants"] = [
            {
                "constants": row.get("constants") or {},
                "run_options": row.get("run_options"),
                "last_saved": row.get("last_saved"),
                "record_count": row.get("record_count"),
                "history": True,
            }
            for row in sorted(rows, key=lambda r: str(r.get("last_saved") or ""))
        ]
        n += len(rows)
    logger.info(
        "[graph_builder] history rows attached: %d on %d node(s) %s",
        n,
        len(by_node),
        sorted(by_node),
    )
    return n


def _one_row_per_variant(rows: list) -> list:
    """A node's recorded rows with one kept per call id, constants and run
    options: what one chip names.

    scidb reports a variant per OUTPUT TYPE, so a call that saved two
    variables is two rows and drew two identical chips. The kept row's
    ``output_type`` / ``output_num`` / ``record_count`` are the first
    output's. Run options are in the key because a call id does not tell
    ``distribute="group"`` from ``distribute="trial"``.
    """
    from scidb.provenance.graph import constants_identity_key

    kept: dict[tuple, dict] = {}
    for row in rows:
        key = (
            row.get("call_id"),
            constants_identity_key(row.get("constants") or {}),
            row.get("run_options"),
        )
        kept.setdefault(key, row)
    return list(kept.values())


def _mark_distinguishing_options(fn_variants_map: "dict[FnKey, list]") -> None:
    """Give each variant row ``distinguishing_options``: the run options that
    set it apart from the node's other rows, IN PLACE.

    Two call sites can share every constant and differ only in ``distribute``;
    their chips both read "sheet_name=ROM" (scistack-debug.log 2026-12-16).
    Which options those are is scidb's ``distinguishing_run_options``.
    """
    from scidb.provenance.query import distinguishing_run_options

    for (fn, token), rows in fn_variants_map.items():
        options = distinguishing_run_options([r.get("run_options") for r in rows])
        for row, text in zip(rows, options, strict=True):
            row["distinguishing_options"] = text
        if any(options):
            logger.debug(
                "[graph_builder] %s: variant rows differ in run options: %s",
                fn_node_id(fn, token),
                [
                    (r.get("call_id"), r.get("constants"), r.get("run_options"))
                    for r in rows
                ],
            )


def removed_constants_by_fkey(
    agg: AggregatedData, arguments_of: "Callable[[str], list | None]"
) -> dict[FnKey, set[str]]:
    """``{call site: constant arguments it passed that its function no longer
    takes}``, only call sites with one. *arguments_of*: a function name's
    signature. A wiring id leaves constants out, so such a call site still has
    its node's current wiring; a removed variable or PathInput changes the
    wiring, which ``is_current`` already judges."""
    from scifor.signature import accepted_names

    accepted: dict[str, "list[str] | None"] = {}
    out: dict[FnKey, set[str]] = {}
    for fkey, constants in agg.fn_constants.items():
        fn = fkey[0]
        if not constants:
            continue
        if fn not in accepted:
            accepted[fn] = accepted_names(arguments_of(fn))
        if accepted[fn] is not None and (gone := set(constants) - set(accepted[fn])):
            out[fkey] = gone
    return out


def group_call_sites_by_wiring(
    agg: AggregatedData,
    run_states: dict[str, str],
    current_values: dict[str, set] | None = None,
    *,
    token_for,
    is_current,
    manual_edges: "list[dict] | tuple" = (),
    manual_nodes: "dict[str, dict] | None" = None,
    hidden_edge_ids: "set[str] | frozenset[str]" = frozenset(),
    hidden_node_ids: "set[str] | frozenset[str]" = frozenset(),
    removed_constants: "dict[FnKey, set[str]] | None" = None,
    unchecked: "set[FnKey] | frozenset[FnKey]" = frozenset(),
) -> tuple[AggregatedData, dict[str, str], dict[str, list[str]]]:
    """Re-key the aggregated call-site data to (fn_name, node token) groups.

    User decision 2026-07-18: one canvas node per function + wiring;
    constant-value call sites become variant rows INSIDE the node (each row
    keeps its own per-call-site state chip — the no-blur guarantee moves
    from separate nodes to separate chips). scidb call identity is
    untouched; this is presentation-layer grouping only.

    Args:
        agg: call-site-keyed aggregate (NOT mutated).
        run_states: propagate_run_states output — per-call-site
            ``fn__{fn}__{call_id}`` keys plus ``var__*`` keys.
        current_values: each Parameter's current values ({name: {value
            string, ...}}, unticked ones left out); one a group has not run
            gets a SYNTHESIZED ``staged`` variant row on it, so a step whose
            Parameter was edited shows what its next run computes and is not
            drawn up to date.
        removed_constants: :func:`removed_constants_by_fkey`. Those call sites
            are history: no port, line or variant row of the removed
            arguments, and their state does not colour the node. A node with
            nothing else is red, its function has not run as it reads now.
        unchecked: grouped keys whose own state was not asked for, because
            the canvas being built does not need them
            (``graph_service._steps_to_check``). They get no state at all,
            not even the "pending" of a value not run yet.

    Returns:
        (grouped AggregatedData,
         node_states — run_states re-keyed to group node ids, group own
         state = worst member state (red < pending < green — including any
         synthesized pending row), re-propagated through the DAG (domain.
         run_state.propagate_run_states) on the GROUPED wiring so a value
         not run yet cascades to every downstream var__/fn__ node, not
         just the group it was staged on,
         member_map — {group_node_id: [legacy member node ids]} for the
         one-time position/edge adoption).

    ``token_for(fn_name, wiring_id) -> token`` decides the id the group is
    keyed by, and ``is_current(fn_name, wiring_id)`` says whether that wiring
    is the node's shape NOW or one it merely used to run as. Both come from
    the build's ``IdentityPlan`` and both are REQUIRED — deriving a node id
    from its wiring is the bug this removes, and a default that quietly did it
    would make the regression invisible (see ``identity_token``).

    Under allocation, TWO wirings can map to ONE token — a node that was
    rewired and then run. Its call sites all land in one group, so it keeps
    its saved position, config and scope membership instead of a second node
    appearing beside it; but only the CURRENT wiring's call sites contribute
    its inputs, outputs and constants (``docs/claude/node-identity.md``).
    """
    current_values = current_values or {}
    removed_constants = removed_constants or {}
    grouped = AggregatedData()
    grouped.all_var_types = agg.all_var_types
    grouped.const_counts = agg.const_counts
    grouped.path_inputs = {}

    fkey_to_gkey: dict[FnKey, FnKey] = {}
    historical_fkeys: set[FnKey] = set()
    member_map: dict[str, list[str]] = {}
    group_member_states: dict[FnKey, list[str]] = defaultdict(list)
    n_history_rows = 0
    n_gone_rows = 0
    gone_calls: set[str] = set()
    gone_gkeys: set[FnKey] = set()

    pi_by_fkey = path_input_bindings_by_fkey(agg.path_inputs)
    for fkey in sorted(agg.fn_input_params.keys()):
        fn, cid = fkey
        wid = wiring_id(
            fn,
            agg.fn_input_params[fkey],
            agg.fn_outputs.get(fkey, set()),
            pi_by_fkey.get(fkey, {}),
        )
        token = token_for(fn, wid)
        gkey = (fn, token)
        fkey_to_gkey[fkey] = gkey
        if fkey not in removed_constants:
            grouped.sites_by_wiring.setdefault((fn, wid), []).append(fkey)
        if is_current(fn, wid):
            grouped.current_wirings.setdefault(gkey, set()).add(wid)

        # A node's SHAPE comes from its current wiring only — never the union
        # of every shape it has ever run as. A node that was rewired owns its
        # older wirings (they are its history), but drawing handles, edges and
        # variant rows for a shape the user
        # rewired away from would put a node on the canvas that is not the
        # node they see. `is_current` is the identity plan's answer; with the
        # default `token_for` every wiring is its own token and so always
        # current, which is the pre-allocation behaviour exactly.
        if is_current(fn, wid):
            grouped.fn_input_params[gkey].update(agg.fn_input_params[fkey])
            grouped.fn_outputs[gkey] |= set(agg.fn_outputs.get(fkey, set()))
            grouped.fn_constants[gkey] |= set(
                agg.fn_constants.get(fkey, set())
            ) - removed_constants.get(fkey, set())
            grouped.fn_parameter_names[gkey].update(
                agg.fn_parameter_names.get(fkey, {})
            )
            grouped.fn_glue_chains[gkey].update(agg.fn_glue_chains.get(fkey, {}))
        else:
            # Still reserve the group, so a node whose every call site is
            # historical does not vanish from the canvas between the run that
            # rewired it and the next one.
            grouped.fn_input_params.setdefault(gkey, {})
            grouped.fn_outputs.setdefault(gkey, set())
            grouped.fn_constants.setdefault(gkey, set())
            historical_fkeys.add(fkey)

        member_state = run_states.get(fn_node_id(fn, cid))
        if member_state and fkey not in removed_constants:
            group_member_states[gkey].append(member_state)
        rows = agg.fn_variants_map.get(fkey, [])
        if fkey in historical_fkeys or fkey in removed_constants:
            n_history_rows += len(rows)
            rows = []
        # The canvas shows the live database (2026-12-17): a call whose data
        # was cleared, deleted or superseded draws no row. Per ROW, before the
        # one-per-call fold below, so a call that still holds one of its
        # outputs keeps its chip.
        gone = [row for row in rows if not is_live_row(row)]
        if gone:
            n_gone_rows += len(gone)
            gone_calls.add(fn_node_id(fn, cid))
            gone_gkeys.add(gkey)
            rows = [row for row in rows if is_live_row(row)]
            grouped.fn_history_rows[gkey].extend(
                {**row, "call_id": call_id_of(cid)} for row in gone
            )
        for row in rows:
            grouped.fn_variants_map[gkey].append(
                {
                    **row,
                    # The REAL call id: a row's call_id goes back to scidb
                    # (run one variant), which knows no split sub-site key.
                    "call_id": call_id_of(cid),
                    **({"state": member_state} if member_state else {}),
                }
            )

        member_map.setdefault(fn_node_id(fn, token), []).append(fn_node_id(fn, cid))

    if removed_constants:
        logger.info(
            "[graph_builder] %d call site(s) passed argument(s) their function no "
            "longer takes; kept as history, not drawn: %s",
            len(removed_constants),
            {fn_node_id(*f): sorted(args) for f, args in sorted(removed_constants.items())},
        )
        if run_states:
            for fkey in removed_constants:
                if not group_member_states[fkey_to_gkey[fkey]]:
                    group_member_states[fkey_to_gkey[fkey]].append("red")

    n_rows = sum(len(rows) for rows in grouped.fn_variants_map.values())
    for gkey, rows in grouped.fn_variants_map.items():
        grouped.fn_variants_map[gkey] = _one_row_per_variant(rows)
    n_kept = sum(len(rows) for rows in grouped.fn_variants_map.values())
    if n_history_rows or n_gone_rows or n_kept != n_rows:
        logger.debug(
            "[graph_builder] variant rows: %d drawn; left out %d of a wiring "
            "the node no longer has, %d repeating a call for another output, "
            "%d with no live data (deleted, cleared or superseded; history "
            "kept) from call site(s) %s",
            n_kept,
            n_history_rows,
            n_rows - n_kept,
            n_gone_rows,
            sorted(gone_calls),
        )
    _mark_distinguishing_options(grouped.fn_variants_map)
    for gkey, rows in grouped.fn_history_rows.items():
        grouped.fn_history_rows[gkey] = _one_row_per_variant(rows)

    # const/path-input edge targets follow their call sites into the groups.
    #
    # A Parameter edge follows the CURRENT wiring, like the handle it lands on
    # (fn_constants above). Mapping a historical call site here drew
    # `param__X -> node` onto a `param__X` handle the node no longer renders.
    # React Flow dropped that edge silently, and because it shares its
    # endpoints with the user's drawn `in__X` edge, build_edges dropped the
    # drawn one as superseded too: the edge "just disappeared" (scistack.log
    # 2026-10-01 12:38, formulaNum -> calculateSymmetryOneVector).
    dropped_history_const_edges: list[str] = []
    for const_name, fkeys in agg.const_fns.items():
        targets = set()
        for f in fkeys:
            if f in historical_fkeys:
                dropped_history_const_edges.append(
                    f"{const_name}->{fn_node_id(*fkey_to_gkey[f])}"
                )
                continue
            removed = removed_constants.get(f)
            if removed and removed.issuperset(agg.constant_args(f, const_name)):
                continue
            targets.add(fkey_to_gkey.get(f, f))
        # The key stays even with no targets: the Parameter node itself is
        # still part of the canvas, only the edge is not.
        grouped.const_fns[const_name] = targets
    if dropped_history_const_edges:
        logger.info(
            "[graph_builder] %d Parameter edge(s) come only from a node's "
            "history wiring and are not drawn (the node's current wiring has "
            "no such parameter handle): %s",
            len(dropped_history_const_edges),
            sorted(set(dropped_history_const_edges)),
        )
    # PathInput edges follow the current wiring for the same reason. Mapping
    # history here drew a rewired node's OLD PathInput edge forever, next to
    # the new one on the same port, while the run used only the new one. The
    # key stays (with no functions), so the PathInput node is still built.
    # Identity is unaffected: it is resolved before grouping, from the raw agg.
    dropped_history_pi_edges: list[str] = []
    for pi_name, pi in agg.path_inputs.items():
        functions = set()
        for f, pname in pi["functions"]:
            if f in historical_fkeys:
                dropped_history_pi_edges.append(
                    f"{pi_name}->{fn_node_id(*fkey_to_gkey[f])}.{pname}"
                )
                continue
            functions.add((fkey_to_gkey.get(f, f), pname))
        # "recorded": it HAS run history, even when none of it is current, so
        # build_path_input_nodes does not mistake it for declared-only.
        grouped.path_inputs[pi_name] = {
            **pi,
            "functions": functions,
            "recorded": bool(pi["functions"]) or pi.get("recorded", False),
        }
    if dropped_history_pi_edges:
        logger.info(
            "[graph_builder] %d PathInput edge(s) come only from a node's history "
            "wiring and are not drawn: %s",
            len(dropped_history_pi_edges),
            sorted(set(dropped_history_pi_edges)),
        )

    # Current values a group has not run: a synthesized row per (argument,
    # value). Judged by the group's OWN current call sites: a sibling wiring
    # that shares the Parameter and ran the value says nothing about this one.
    for gkey, arg, value in _values_not_run(
        agg,
        grouped,
        fkey_to_gkey,
        historical_fkeys | removed_constants.keys(),
        current_values,
        manual_edges,
        manual_nodes,
    ):
        grouped.fn_variants_map[gkey].append(
            {"constants": {arg: value}, "state": "pending", "staged": True}
        )
        if "pending" not in group_member_states[gkey]:
            group_member_states[gkey].append("pending")

    # A node that ran and holds nothing now (cleared, deleted, superseded) says
    # so: one bare "not run" row when no value row above already does (user
    # decision 2026-12-17). The row names no input or variant; the node's
    # colour stays its call sites' own.
    for gkey in sorted(gone_gkeys):
        if not grouped.fn_variants_map[gkey]:
            grouped.fn_variants_map[gkey].append(
                {"constants": {}, "state": "pending", "staged": True}
            )
            logger.debug(
                "[graph_builder] %s: every recorded run is history; drawn as not run",
                fn_node_id(*gkey),
            )

    # Group own state = worst member state (including any synthesized
    # pending row) — then re-propagated through the DAG on the GROUPED
    # wiring so a value not run yet cascades downstream to every
    # var__/fn__ node that depends on it, not just the group it was staged
    # on. A plain "worst member state" assignment (the old approach) only
    # ever set the group's OWN node — a pending row on bandpass_filter
    # never reached var__FilteredSignal, since pass 1's DAG propagation
    # (graph_service._compute_run_states) necessarily runs BEFORE
    # this staged row even exists.
    from scistack_gui.domain.run_state import propagate_run_states

    group_own_states = {
        gkey: min(states, key=lambda s: _STATE_WORST_ORDER.get(s, 0))
        for gkey, states in group_member_states.items()
        if states and gkey not in unchecked
    }
    # Same rule as pass 1 (graph_service.build_graph): the cascade follows the
    # edges visible on the canvas, drawn ones included. Applied again here
    # because this pass re-propagates on the GROUPED wiring, which is rebuilt
    # from the recorded call sites and so carries no manual bindings either.
    # `grouped.fn_input_params` itself is left alone — it is what the node ids
    # were derived from.
    node_states = propagate_run_states(
        group_own_states,
        input_params_with_manual_edges(
            grouped.fn_input_params,
            grouped.fn_outputs,
            grouped.fn_constants,
            grouped.path_inputs,
            manual_edges,
            token_for,
            manual_nodes=manual_nodes,
            hidden_edge_ids=hidden_edge_ids,
        ),
        outputs_with_manual_edges(grouped.fn_outputs, manual_edges, manual_nodes),
        # Hidden nodes take no part here either (pass 1 dropped their call
        # sites via hidden_fn_fkeys). Grouped keys ARE (fn, node token), so a
        # hidden node id parses straight to one. Without this, a hidden node
        # that alone produced a variable a visible node reads would leave that
        # consumer unresolved: marked red as a "possible cycle".
        hidden_fkeys={
            parsed
            for parsed in (parse_fn_node_id(nid) for nid in hidden_node_ids or ())
            if parsed is not None and parsed in grouped.fn_input_params
        },
    )

    # A variable pass 1 coloured but pass 2 no longer reaches gets NO state,
    # and build_variable_nodes draws a missing state as green — which is how a
    # red function's only output showed green on 2026-10-20. Say so.
    lost = sorted(
        k
        for k, s in run_states.items()
        if k.startswith(VAR_ID_PREFIX) and k not in node_states and s != "green"
    )
    if lost:
        logger.warning(
            "[graph_builder] wiring grouping: %d variable(s) coloured by the "
            "call-site pass have no producer on the grouped graph and will "
            "draw green: %s",
            len(lost),
            {k: run_states[k] for k in lost},
        )

    n_groups = len(grouped.fn_input_params)
    n_sites = len(agg.fn_input_params)
    if n_groups != n_sites:
        logger.info(
            "[graph_builder] wiring grouping: %d call site(s) -> %d node(s)",
            n_sites,
            n_groups,
        )
    return grouped, node_states, member_map


def parse_path_input(value: str) -> dict | None:
    """If *value* (from __inputs) represents a PathInput spec, return
    ``{"template": ..., "root_folder": ...}``, else ``None``.

    The parser is scidb's (``scidb.provenance.graph.parse_path_input_spec``); this
    name is kept for the GUI's call sites. Three copies of it existed before
    2026-09-20 (here, ``scidb.inspect.graph``, ``scidb.store.database``).
    """
    return _parse_path_input_spec(value)


def _path_input_content_variants(obj) -> list[tuple[str, str | None]]:
    """(template, root_folder) pairs *obj* can match a historical DB value
    against — one for a bare PathInput, one per alternative for an EachOf
    of PathInputs (alternate templates)."""
    from scifor import EachOf, PathInput

    if isinstance(obj, PathInput):
        candidates = [obj]
    elif isinstance(obj, EachOf):
        candidates = [a for a in obj.alternatives if isinstance(a, PathInput)]
    else:
        return []
    return [
        (c.path_template, str(c.root_folder) if c.root_folder is not None else None)
        for c in candidates
    ]


def path_input_display(obj) -> dict:
    """{"template", "root_folder", "aliases", "key_regex", "alternate_templates"} for a
    registry PathInput/EachOf-of-PathInput object — what a ``pathInput__``
    node shows. The first alternative is the primary template; the rest
    render as ``alternate_templates`` (same shape the old layout.json-authored
    version used), each with its own ``aliases``.

    ``aliases`` (``{key: {canonical: [spellings]}}``, ``{}`` when none) MUST
    ride along: every writer that re-renders a declaration from this dict
    (the sidebar's update, deep copy, the MATLAB command) would otherwise
    drop them silently."""
    from scifor import EachOf, PathInput

    alts = obj.alternatives if isinstance(obj, EachOf) else [obj]
    primary, *rest = [a for a in alts if isinstance(a, PathInput)] or [obj]
    return {
        "template": primary.path_template,
        "root_folder": (
            str(primary.root_folder) if primary.root_folder is not None else None
        ),
        "aliases": _path_input_aliases(primary),
        "key_regex": dict(getattr(primary, "key_regex", None) or {}),
        "alternate_templates": [
            {
                "template": a.path_template,
                "root_folder": str(a.root_folder) if a.root_folder is not None else None,
                "aliases": _path_input_aliases(a),
                "key_regex": dict(getattr(a, "key_regex", None) or {}),
            }
            for a in rest
        ],
    }


def _path_input_aliases(pi) -> dict:
    """A JSON-safe copy of one PathInput's ``aliases`` (lists, not tuples)."""
    return {
        key: {canonical: list(spellings) for canonical, spellings in canon_map.items()}
        for key, canon_map in (getattr(pi, "aliases", None) or {}).items()
    }


def _is_project_root(root_folder: "str | None", project_root) -> bool:
    """True when *root_folder* names *project_root*.

    A PathInput rooted at the project root is indistinguishable, in what it
    resolves to, from one with no root at all — see
    ``resolve_path_input_name`` step 3. Compared as resolved paths so a
    trailing slash or an unnormalized path does not decide the answer.
    """
    if not root_folder or project_root is None:
        return False
    from pathlib import Path

    try:
        return Path(root_folder).resolve() == Path(project_root).resolve()
    except OSError:  # pragma: no cover - unresolvable path on this machine
        return str(root_folder) == str(project_root)


def resolve_path_input_name(
    observed: dict,
    registry: "dict[str, object]",
    history: "dict[tuple, str] | None" = None,
    project_root=None,
) -> tuple[str, dict]:
    """Match a DB-history-observed ``{"template", "root_folder"}`` against
    the source-scanned PathInput registry by CONTENT. Used only for runs
    recorded WITHOUT a declared name (``_invocation_input.declared_name`` on
    the PathInput edge, recorded since 2026-09-24 — cleanup-audit F38; see
    ``convert_scidb_path_inputs``). Returns ``(registry_name, display_dict)``.

    Four strategies, in order:

    1. **Live registry content-match** — the template a declaration
       currently holds.
    2. **Recorded history** (D7) — ``{(template, root_folder): name}`` from
       ``pipeline_store.list_path_input_history``, covering templates a GUI
       edit has since overwritten. Without this, editing a template detaches
       every run recorded against the old one, because content-matching is
       the ONLY link between a run and a node. The display still comes from
       the CURRENT declaration, so the node shows what source says now while
       keeping its history attached.
    3. **Project-root-rooted match** — a run whose ``root_folder`` is exactly
       the project root, matched against a declaration that has none. A
       rootless PathInput resolves against the project root anyway, so the two
       name the same files; this is the same input recorded two ways.
       Generated MATLAB commands used to substitute the project root for a
       missing ``root_folder`` (see ``matlab_command_format._format_path_input``),
       so every run made that way is on disk under the rooted key. The
       generator no longer does that, but the recorded rows are permanent —
       without this step they keep an ``__unresolved__`` ghost node beside
       the declaration that produced them, forever. Skipped when the caller
       passes no ``project_root`` — there is then nothing to normalize against.
    4. **Unresolved** — a synthetic ``__unresolved__:{template}`` key with a
       WARN. Now genuinely rare, and meaning what it was designed to mean:
       the declaration was removed, or renamed *and* re-templated, so there
       is nothing left to attribute it to. The node still renders
       best-effort from the historical value.
    """
    key = (observed["template"], observed.get("root_folder"))
    for name, obj in registry.items():
        if key in _path_input_content_variants(obj):
            return name, path_input_display(obj)

    historical_name = (history or {}).get(key)
    if historical_name is not None and historical_name in registry:
        logger.info(
            "[graph_builder] PathInput usage matched a PREVIOUS template of "
            "%r (template=%r) — attributing history to the current node",
            historical_name,
            observed["template"],
        )
        return historical_name, path_input_display(registry[historical_name])

    if _is_project_root(observed.get("root_folder"), project_root):
        rootless = (observed["template"], None)
        for name, obj in registry.items():
            if rootless in _path_input_content_variants(obj):
                logger.info(
                    "[graph_builder] PathInput usage recorded with the project "
                    "root as its root_folder (template=%r) — attributing to the "
                    "rootless declaration %r, which resolves to the same files",
                    observed["template"],
                    name,
                )
                return name, path_input_display(obj)
        historical_name = (history or {}).get(rootless)
        if historical_name is not None and historical_name in registry:
            logger.info(
                "[graph_builder] PathInput usage recorded with the project root "
                "as its root_folder matched a PREVIOUS template of %r "
                "(template=%r)",
                historical_name,
                observed["template"],
            )
            return historical_name, path_input_display(registry[historical_name])

    logger.warning(
        "[graph_builder] PathInput usage with no matching source "
        "declaration: template=%r root_folder=%r — renamed or removed?",
        observed["template"],
        observed.get("root_folder"),
    )
    return f"__unresolved__:{observed['template']}", {
        "template": observed["template"],
        "root_folder": observed.get("root_folder"),
        "alternate_templates": [],
    }


def resolve_renamed_path_input(
    recorded: str,
    renames: "dict[str, str] | None",
    registry: "dict[str, object]",
) -> str:
    """The name a run's RECORDED PathInput name goes by now.

    The one reader of the GUI's rename record
    (``pipeline_store.path_input_rename_index``). A name that is declared
    right now is returned as is -- a rename only redirects a name that no
    longer exists, so re-using an old name for a new declaration is never
    second-guessed. Otherwise the chain ``A -> B -> C`` is followed to the
    first declared name. A cycle (``A -> B -> A`` with neither declared), or
    a chain that ends at an undeclared name, returns *recorded* unchanged, so
    the caller's existing "not declared now" handling applies.
    """
    if not renames or recorded in registry:
        return recorded
    seen = {recorded}
    current = recorded
    while current in renames:
        current = renames[current]
        if current in registry:
            logger.info(
                "[graph_builder] recorded PathInput name %r was renamed -> "
                "attributing to %r",
                recorded,
                current,
            )
            return current
        if current in seen:
            logger.warning(
                "[graph_builder] PathInput rename cycle from %r (%s) — none "
                "of them is declared now",
                recorded,
                sorted(seen),
            )
            return recorded
        seen.add(current)
    return recorded


def convert_scidb_path_inputs(
    scidb_path_inputs: dict,
    path_input_registry: "dict[str, object]",
    path_input_history: "dict[tuple, str] | None" = None,
    project_root=None,
    path_input_renames: "dict[str, str] | None" = None,
) -> dict[str, dict]:
    """``db.get_aggregated_variants()["path_inputs"]`` (keyed by SPEC, each
    entry naming its ``(fkey, param_name)`` pairs — raw DB-history extraction,
    no knowledge of source code) -> ``AggregatedData.path_inputs`` shape (keyed
    by resolved registry name, ``"functions"`` as ``set[(FnKey, param_name)]``).

    Single shared conversion — do not re-inline this at a new call site;
    ``services/graph_service.py`` and ``execution_service.disconnected_report_entries``
    both need the exact same resolution (registry name, not param name) for
    their hidden-edge-id lookups to line up with what ``build_edges``
    actually produced. That includes ``project_root``: a caller that omits it
    resolves one PathInput to a different name than a caller that passes it,
    and the two sides stop lining up. The same goes for
    ``path_input_renames`` (``pipeline_store.path_input_rename_index``): a
    recorded name the GUI has since renamed resolves to its new name only
    where the index is passed.
    """
    result: dict[str, dict] = {}
    for pi_data in scidb_path_inputs.values():
        matched: list = []  # [(name, display)] once computed

        def _match(pi_data=pi_data, matched=matched):
            """The registry content match — only when something needs it, so
            a recorded name never triggers its 'no matching declaration'
            warning for a template edited since."""
            if not matched:
                matched.append(
                    resolve_path_input_name(
                        {
                            "template": pi_data["template"],
                            "root_folder": pi_data["root_folder"],
                        },
                        path_input_registry,
                        path_input_history,
                        project_root,
                    )
                )
            return matched[0]

        # The name a run RECORDED wins over the content match (cleanup-audit
        # F38): it is the fact `scidb graph` groups by too, and it survives a
        # template edit or two declarations sharing one template, where
        # matching by content cannot tell. The match is the fallback for runs
        # recorded without a name.
        recorded = {
            (tuple(fkey), param): name
            for (fkey, param), name in (pi_data.get("declared_names") or {}).items()
        }
        for fkey, param_name in pi_data["functions"]:
            membership = (tuple(fkey), param_name)
            pi_name = recorded.get(membership)
            if pi_name is not None:
                pi_name = resolve_renamed_path_input(
                    pi_name, path_input_renames, path_input_registry
                )
            if pi_name is None:
                pi_name = _match()[0]
            elif pi_name not in path_input_registry:
                logger.info(
                    "[graph_builder] PathInput %s.%s: recorded declared name %r "
                    "is not declared now (removed or renamed) — drawn from its "
                    "recorded template",
                    fkey[0],
                    param_name,
                    pi_name,
                )
            existing = result.get(pi_name)
            if existing is None:
                display = (
                    path_input_display(path_input_registry[pi_name])
                    if pi_name in path_input_registry
                    else {
                        "template": pi_data["template"],
                        "root_folder": pi_data["root_folder"],
                        "alternate_templates": [],
                    }
                )
                result[pi_name] = {**display, "functions": {membership}}
            else:
                existing["functions"].add(membership)
    return result


def seed_undiscovered_path_inputs(
    path_inputs: dict[str, dict], registry: "dict[str, object]"
) -> dict[str, dict]:
    """Add every registry PathInput that has no DB run history yet (so it
    still appears as an available, unconnected node) — the source-scanned
    replacement for the old layout.json-authored ``overlay_saved_path_inputs``.
    Mutates ``path_inputs`` in place and returns it."""
    for name, obj in registry.items():
        if name not in path_inputs:
            path_inputs[name] = {**path_input_display(obj), "functions": set()}
    return path_inputs


def aggregate_from_scidb(
    scidb_agg: dict,
    path_input_registry: "dict[str, object] | None" = None,
    path_input_history: "dict[tuple, str] | None" = None,
    project_root=None,
    path_input_renames: "dict[str, str] | None" = None,
) -> AggregatedData:
    """``get_aggregated_variants()`` (or the pure
    ``scidb.store.database.aggregate_pipeline_variants``) -> :class:`AggregatedData`.

    PURE — the registry, history index and root are passed in; ``services/graph_service
    .build_aggregate`` is the thin wrapper that reads them. THE one conversion:
    a second, test-only one (``aggregate_variants``, from raw variant rows)
    was deleted 2026-09-23 so the tests exercise the path production runs
    (cleanup-audit F19).

    PathInputs are keyed by DECLARED name, not by the parameter they fill: a
    PathInput's identity is its source declaration (see
    ``docs/claude/code-discovery-categories.md``), and the raw DB extraction
    knows nothing about source. Declared PathInputs with no history are seeded
    so they still appear as available nodes.
    """
    path_input_registry = path_input_registry or {}
    agg = AggregatedData()
    for (fn_name, call_id), fn_data in scidb_agg["functions"].items():
        fkey = (fn_name, call_id)
        agg.fn_input_params[fkey] = fn_data["input_params"]
        agg.fn_outputs[fkey] = set(fn_data["outputs"])
        # {argument: Parameter node} as scidb resolved it — never re-derived
        # here (cleanup-audit B1: the canvas invented param__{argument}).
        agg.fn_parameter_names[fkey] = dict(fn_data.get("parameter_names") or {})
        agg.fn_glue_chains[fkey] = {
            arg: list(names) for arg, names in (fn_data.get("glue_chains") or {}).items()
        }
        for arg, values in fn_data["constants"].items():
            agg.fn_constants[fkey].add(arg)
            node = agg.constant_node(fkey, arg)
            for val in values:
                # No per-value record counts in this projection; const_counts
                # is display-only, so an approximation is honest here and the
                # real counts land from scidb_agg["constants"] below.
                agg.const_counts[node][str(val)] = 1
        agg.fn_variants_map[fkey] = fn_data["variants"]
        if fn_data.get("steps"):
            agg.fn_steps[fkey] = list(fn_data["steps"])

    for const_name, const_data in scidb_agg["constants"].items():
        for val_entry in const_data["values"]:
            agg.const_counts[const_name][val_entry["value"]] = val_entry["record_count"]
        for fkey in const_data["functions"]:
            agg.const_fns[const_name].add(tuple(fkey))

    agg.all_var_types = set(scidb_agg["variables"].keys())
    agg.path_inputs = convert_scidb_path_inputs(
        scidb_agg["path_inputs"], path_input_registry, path_input_history, project_root,
        path_input_renames=path_input_renames,
    )
    seed_undiscovered_path_inputs(agg.path_inputs, path_input_registry)
    _log_multi_output_call_sites(agg)
    logger.info(
        "[graph_builder] aggregate_from_scidb: %d call site(s), %d var type(s), "
        "%d constant(s), %d path input(s)",
        len(agg.fn_outputs),
        len(agg.all_var_types),
        len(agg.const_counts),
        len(agg.path_inputs),
    )
    return agg


#: Separates a call id from the wiring a split sub-site carries:
#: ``"{call_id}#{wiring_id}"``. Never in a real call id (16 hex).
SPLIT_SEP = "#"


def call_id_of(cid: str) -> str:
    """The REAL call id behind an FnKey's second element — the same string for
    an unsplit call site, the part before :data:`SPLIT_SEP` for a split one.
    Anything that asks scidb about a call site (run state, targets) must send
    this, never the sub-site key."""
    return str(cid).split(SPLIT_SEP, 1)[0]


def split_call_sites_by_claims(agg: "AggregatedData", claimed_wirings) -> "AggregatedData":
    """Split each call site whose recorded outputs form more than one wiring
    into one sub-site per wiring, IN PLACE; returns *agg*.

    Which outputs belong together is ``scidb.provenance.graph.split_call_site_outputs``
    — the one owner, also asked by the run path — given the wirings Runs have
    claimed (``_node_wiring``). A call site that does not split is untouched, so
    single-output history (nearly all of it) keeps its FnKey exactly.

    A sub-site is ``(fn, "{call_id}#{wiring}")`` with the call site's inputs,
    constants and PathInputs, only ITS outputs, and only the variant rows for
    those outputs. After this every FnKey has exactly one wiring, which is what
    every per-call-site loop downstream (identity, hidden wirings, run-state
    propagation, grouping) already assumes — before, a rewired call site hashed
    the union of old and new outputs, a wiring no Run had claimed, and the
    build minted a phantom node for it (scistack.log 2026-09-29, pandas.read_csv).
    """
    from scidb.provenance.graph import split_call_site_outputs

    pi_by_fkey = path_input_bindings_by_fkey(agg.path_inputs)
    replaced: dict[FnKey, list[FnKey]] = {}
    for fkey in sorted(agg.fn_input_params.keys()):
        outputs = agg.fn_outputs.get(fkey, set())
        if len(outputs) < 2:
            continue
        fn, cid = fkey
        splits = split_call_site_outputs(
            fn,
            agg.fn_input_params[fkey],
            outputs,
            pi_by_fkey.get(fkey, {}),
            claimed_wirings,
        )
        if len(splits) < 2:
            continue
        subs = []
        for wid, subset in splits:
            sub = (fn, f"{cid}{SPLIT_SEP}{wid}")
            subs.append(sub)
            agg.fn_input_params[sub] = dict(agg.fn_input_params[fkey])
            agg.fn_outputs[sub] = set(subset)
            agg.fn_constants[sub] = set(agg.fn_constants.get(fkey, set()))
            agg.fn_parameter_names[sub] = dict(agg.fn_parameter_names.get(fkey, {}))
            agg.fn_glue_chains[sub] = dict(agg.fn_glue_chains.get(fkey, {}))
            agg.fn_variants_map[sub] = [
                row
                for row in agg.fn_variants_map.get(fkey, [])
                if row.get("output_type") in subset
            ]
        for table in (
            agg.fn_input_params,
            agg.fn_outputs,
            agg.fn_constants,
            agg.fn_parameter_names,
            agg.fn_glue_chains,
            agg.fn_variants_map,
        ):
            table.pop(fkey, None)
        replaced[fkey] = subs
        logger.info(
            "[graph_builder] call site %s/%s split into %d wiring(s) by Run "
            "claims: %s",
            fn,
            cid,
            len(subs),
            {wid: sorted(subset) for wid, subset in splits},
        )
    if not replaced:
        return agg
    for const_name, fkeys in list(agg.const_fns.items()):
        agg.const_fns[const_name] = {
            sub for f in fkeys for sub in replaced.get(tuple(f), [tuple(f)])
        }
    for pi in agg.path_inputs.values():
        pi["functions"] = {
            (sub, pname)
            for (f, pname) in pi.get("functions", ())
            for sub in replaced.get(tuple(f), [tuple(f)])
        }
    return agg


def _log_multi_output_call_sites(agg: "AggregatedData") -> None:
    """Name every call site whose history node will draw >1 output.

    A call site is the function plus its inputs (a PathInput by its template)
    and constants — NOT its output type. So two runs reading the same inputs
    into different variables are ONE call site, and its node shows both
    outputs. Legitimate for a multi-output function; for a one-output function
    it means a run saved into a variable its inputs were not meant for
    (scistack.log 2026-09-25: GaitSpeedTable read from the Symmetry CSV).
    """
    path_inputs_by_fkey: dict[FnKey, dict[str, str]] = defaultdict(dict)
    for pi_name, pi in agg.path_inputs.items():
        for fkey, param_name in pi.get("functions", ()):
            path_inputs_by_fkey[tuple(fkey)][param_name] = pi_name
    for fkey, outputs in agg.fn_outputs.items():
        if len(outputs) < 2:
            continue
        fn_name, call_id = fkey
        logger.info(
            "[graph_builder] call site %s/%s records %d output types %s from ONE "
            "set of inputs (inputs %s, path inputs %s, constants %s) — one node "
            "draws them all unless Runs claimed them apart (a 'split into' line "
            "follows if so). Unless %s returns several values, separate runs "
            "saved the same inputs into different variables.",
            fn_name,
            call_id,
            len(outputs),
            sorted(outputs),
            agg.fn_input_params.get(fkey, {}),
            path_inputs_by_fkey.get(fkey, {}),
            sorted(agg.fn_constants.get(fkey, ())),
            fn_name,
        )


def filter_hidden(agg: AggregatedData, hidden_ids: set[str]) -> AggregatedData:
    """Remove hidden nodes from the aggregated data (mutates in place).

    **Display only — call it AFTER identity and grouping, never before.**
    Every step before grouping hashes ``wiring_id`` from this data, and a
    hide is a view decision that must not change any node's identity. A
    pre-identity pass (with a ``strip_var_type_values`` flag to spare hidden
    variable types) used to exist and leaked a hidden PathInput into the
    wiring, minting a phantom node for the same call site
    (docs/claude/hidden-path-input-identity.md). Removed rather than
    re-flagged: a flag per node kind is the pattern that leaked.

    Args:
        agg: GROUPED aggregated data (``group_call_sites_by_wiring`` output),
            whose function keys are ``(fn, node token)`` — what a hidden
            function node's id parses to.
        hidden_ids: Set of node IDs the user has explicitly deleted.

    Returns:
        The same AggregatedData, mutated.
    """
    logger.info(
        "[graph_builder] filter_hidden: filtering %d hidden node(s)",
        len(hidden_ids),
    )

    hidden_var_types = {
        nid.replace(VAR_ID_PREFIX, "", 1) for nid in hidden_ids if nid.startswith(VAR_ID_PREFIX)
    }
    # fn IDs in hidden_ids are ``fn__{fn_name}__{node token}`` — the grouped
    # key. Ignore IDs that don't match (manual nodes' short suffixes).
    hidden_fkeys: set[FnKey] = set()
    for nid in hidden_ids:
        parsed = parse_fn_node_id(nid)
        if parsed is not None:
            hidden_fkeys.add(parsed)
    hidden_const_names = {
        nid.replace(PARAM_ID_PREFIX, "", 1)
        for nid in hidden_ids
        if nid.startswith(PARAM_ID_PREFIX)
    }
    hidden_path_names = {
        nid.replace(PATH_INPUT_ID_PREFIX, "", 1)
        for nid in hidden_ids
        if nid.startswith(PATH_INPUT_ID_PREFIX)
    }

    agg.all_var_types -= hidden_var_types

    for fkey in list(agg.fn_outputs.keys()):
        agg.fn_outputs[fkey] -= hidden_var_types

    for fkey in list(agg.fn_input_params.keys()):
        agg.fn_input_params[fkey] = {
            p: t
            for p, t in agg.fn_input_params[fkey].items()
            if t not in hidden_var_types
        }

    # Counted BEFORE popping: a hidden fn id that matches no key means this
    # ran on ungrouped (call_id-keyed) data — the misuse the docstring names.
    matched_fkeys = hidden_fkeys & set(agg.fn_input_params)
    for fkey in hidden_fkeys:
        agg.fn_input_params.pop(fkey, None)
        agg.fn_outputs.pop(fkey, None)
        agg.fn_constants.pop(fkey, None)

    for cname in hidden_const_names:
        agg.const_counts.pop(cname, None)
        agg.const_fns.pop(cname, None)

    for pname in hidden_path_names:
        agg.path_inputs.pop(pname, None)

    if hidden_ids:
        logger.info(
            "[graph_builder] filter_hidden complete: removed %d var, %d fn "
            "(%d hidden fn id(s) matched a node), %d const, %d pathInput",
            len(hidden_var_types),
            len(hidden_fkeys),
            len(matched_fkeys),
            len(hidden_const_names),
            len(hidden_path_names),
        )
        logger.debug(
            "[graph_builder] hidden nodes: var=%s fn=%s const=%s pathInput=%s",
            hidden_var_types,
            sorted(hidden_fkeys),
            hidden_const_names,
            hidden_path_names,
        )
    return agg


def own_call_ids(
    agg: AggregatedData,
    sites: "list[FnKey]",
    drawn_inputs: "dict[str, list[str]]",
    drawn_parameters: "dict[str, str]",
    current_values: "dict[str, set[str]]",
) -> set[str]:
    """The scidb call ids among *sites* that are one node's OWN runs: same
    inputs and Parameter values as the node has now (user's rule 2026-12-21,
    .claude/plan-gui-state-one-owner.md). *sites* already share its function
    and wiring; *agg* is the per-call-site aggregate.

    A wiring id has no Parameter in it, so two nodes alike but for their
    Parameter share *sites*; the VALUE tells them apart, never the Parameter's
    name (renaming one makes no run stale).

    An argument with nothing drawn into it does not count against a run: a
    removed line says "not connected" and leaves the results up to date."""
    from scistack_gui.domain.variant_resolver import is_hidden_value

    own: set[str] = set()
    for fkey in sites:
        recorded = agg.fn_input_params.get(fkey, {})
        if any(
            types and recorded.get(arg) in agg.all_var_types and recorded[arg] not in types
            for arg, types in drawn_inputs.items()
        ):
            continue
        rows = agg.fn_variants_map.get(fkey) or [{}]
        constants = rows[0].get("constants") or {}
        if any(
            arg in constants and name in current_values
            and not is_hidden_value(constants[arg], current_values[name])
            for arg, name in drawn_parameters.items()
        ):
            continue
        own.add(call_id_of(fkey[1]))
    return own


def _values_not_run(
    agg: AggregatedData,
    grouped: AggregatedData,
    fkey_to_gkey: dict[FnKey, FnKey],
    historical_fkeys: set[FnKey],
    current_values: dict[str, set[str]],
    manual_edges,
    manual_nodes: "dict[str, dict] | None",
) -> list[tuple[FnKey, str, str]]:
    """``[(group, argument, value)]``: every current Parameter value a group's
    current wiring has no recorded run with.

    The Parameter is the one DRAWN into the argument; a step rewired to another
    Parameter is judged by that one, not by the name its old runs recorded."""
    from scistack_gui.domain.edge_resolver import resolve_function_edges
    from scistack_gui.domain.variant_resolver import is_hidden_value

    if not current_values:
        return []
    recorded: dict[tuple[FnKey, str], list] = defaultdict(list)
    for fkey, gkey in fkey_to_gkey.items():
        if fkey in historical_fkeys:
            continue
        for row in agg.fn_variants_map.get(fkey, []):
            # A value whose only runs are history (is_live_row) has not been
            # run as far as the live database goes: it gets its staged row.
            if not is_live_row(row):
                continue
            for arg, value in (row.get("constants") or {}).items():
                recorded[(gkey, arg)].append(value)
    out: list[tuple[FnKey, str, str]] = []
    for gkey in list(grouped.fn_constants):
        if not grouped.fn_constants[gkey]:
            continue
        drawn = resolve_function_edges(
            fn_node_ids={fn_node_id(*gkey)},
            manual_edges=manual_edges,
            manual_nodes=manual_nodes or {},
            existing_node_labels={},
        ).parameter_params
        for arg in sorted(grouped.fn_constants[gkey]):
            name = drawn.get(arg) or grouped.constant_node(gkey, arg)
            for value in sorted(current_values.get(name, set())):
                # is_hidden_value: the text rule for "this value" (6.0 is "6").
                if not any(is_hidden_value(seen, {value}) for seen in recorded[(gkey, arg)]):
                    out.append((gkey, arg, value))
    if out:
        logger.info(
            "[graph_builder] %d current Parameter value(s) not run yet: %s",
            len(out),
            [f"{fn_node_id(*g)}.{a}={v}" for g, a, v in out],
        )
    return out


def build_variable_nodes(
    all_var_types: set[str],
    record_counts: dict[str, int],
    run_states: dict[str, str],
    unchecked: "set[str] | frozenset[str]" = frozenset(),
) -> list[dict]:
    """Build React Flow variable nodes.

    ``total_records`` is the pooled count of every variant. The current
    card(s) the node shows instead are added once the graph is narrowed to its
    canvas (``variant_cards_service.attach_canvas_variants``).

    A variable with no producer has no entry in *run_states* and is green. One
    in *unchecked* (node ids) has a producer whose state was not asked for, so
    it gets no ``run_state`` at all.
    """
    logger.info(
        "[graph_builder] build_variable_nodes: building %d variable node(s)",
        len(all_var_types),
    )
    nodes = []
    for vtype in sorted(all_var_types):
        data: dict = {
            "label": vtype,
            "total_records": record_counts.get(vtype, 0),
        }
        if var_node_id(vtype) not in unchecked:
            data["run_state"] = run_states.get(var_node_id(vtype), "green")
        nodes.append(
            {
                "id": var_node_id(vtype),
                "type": "variableNode",
                "position": {"x": 0, "y": 0},
                "data": data,
            }
        )
    logger.debug("[graph_builder] built %d variable node(s)", len(nodes))
    return nodes


def render_value_group_label(kind: str, spec: dict, count: int) -> str:
    """The compact label for a generated value set — ``0:2:20 — 11 values``.

    Rendered HERE, backend-side, and shipped in the node's ``data``, because
    both surfaces that show it (``ParameterNode`` on the canvas and
    ``ParameterSettingsPanel`` in the sidebar, which receives the node's
    ``values`` as a prop) then render the identical string by construction.
    Two frontend implementations of "the same repr" would only have to agree
    by convention.

    Range sets use colon notation, which reads natively to the MATLAB half
    of this project. A pasted list has no range to state, so it shows its
    first few members and the count.
    """
    if kind == "range":
        start, step, end = spec.get("start"), spec.get("step"), spec.get("end")
        if start is not None and step is not None and end is not None:
            span = f"{_trim_number(start)}:{_trim_number(step)}:{_trim_number(end)}"
            return f"{span} — {count} values"
    members = [str(m) for m in (spec.get("members") or [])]
    if members:
        shown = ", ".join(members[:6])
        return f"{shown} — {count} values" if len(members) > 6 else shown
    return f"{count} values"


def _trim_number(n) -> str:
    """``2.0`` -> ``2``, ``0.5`` -> ``0.5`` — a generated range is usually
    whole, and ``0.0:2.0:20.0`` reads worse than ``0:2:20``."""
    if isinstance(n, float) and n.is_integer():
        return str(int(n))
    return str(n)


def _collapse_value_group(
    const_name: str,
    values: list[dict],
    group: "dict | None",
    declared: set,
) -> list[dict]:
    """Fold *group*'s members into a single row, or leave *values* alone.

    A group survives only while it still describes what source declares: if
    any member has left the declaration (a hand edit to the entities file, a
    removal in the panel), the grouping is stale and every value renders
    individually. Reconciliation is a READ-side check on purpose — source is
    the truth for which values exist, and a stale group must never be able
    to hide a value that is really declared.

    Rows outside the group (values added individually afterwards, and DB
    history rows) keep their existing shape untouched, which is what keeps
    their presentation identical to before this feature.
    """
    if not group:
        return values
    members = [str(m) for m in group.get("values", [])]
    if not members:
        return values
    missing = [m for m in members if m not in declared]
    if missing:
        logger.info(
            "[graph_builder] parameter %r: ignoring a stale generated set — "
            "%d of its %d value(s) are no longer declared in source (%s)",
            const_name,
            len(missing),
            len(members),
            missing,
        )
        return values

    member_set = set(members)
    grouped = [v for v in values if v["value"] in member_set]
    if not grouped:
        return values
    rest = [v for v in values if v["value"] not in member_set]

    row = {
        "kind": "generated",
        "value": render_value_group_label(
            group.get("kind", "list"), group.get("spec") or {}, len(members)
        ),
        "members": members,
        # Shipped so the panel's Generate section can re-seed its inputs with
        # the generation that produced what is on screen, instead of its
        # hardcoded 0/10/1 defaults.
        "spec": group.get("spec") or {},
        "record_count": sum(v["record_count"] for v in grouped),
        # Unchecked as soon as ANY member is hidden: the set is the unit the
        # user toggles, so "partly excluded" is not a state its one checkbox
        # can represent. No tri-state — the only way to reach a mixed set is
        # to hide members individually before generating, and the next toggle
        # resolves it either way.
        "checked": all(v["checked"] for v in grouped),
        "is_current_source_value": all(
            v.get("is_current_source_value", False) for v in grouped
        ),
    }
    logger.debug(
        "[graph_builder] parameter %r: %d value(s) collapsed into one "
        "generated row (%s)",
        const_name,
        len(grouped),
        row["value"],
    )
    # The group leads, individually added values follow — the set was written
    # first, in one action, and the rest were appended to it.
    return [row, *rest]


def is_declared_in_entities_file(
    source_file: "str | None", entities_file: "str | None"
) -> bool:
    """Whether *source_file* (a Parameter's ``source_file``) is the
    configured writable entities file -- the single comparison behind both
    the canvas node's and the sidebar row's "declared in entities file"
    flag, kept in one place so the two never drift."""
    return source_file is not None and entities_file is not None and source_file == entities_file


def build_parameter_nodes(
    const_counts: dict[str, dict],
    source_parameters: "dict[str, object] | None" = None,
    hidden_values: "dict[str, set[str]] | None" = None,
    value_groups: "dict[str, dict] | None" = None,
    entities_file: "str | None" = None,
) -> list[dict]:
    """Build React Flow **Parameter** nodes.

    A Parameter is a named thing with one or more values -- one class,
    ``scidb.Parameter``, whatever the count. Adding a value is adding an
    argument, so a node never changes type or id under the user (D6).

    source_parameters: ``{name: Parameter}`` from
    ``registry.get_parameters_registry()``. Its values are the node's values,
    all of them and nothing else (``domain.parameter_values``, user decision
    2026-12-16): a value that was overwritten is in the database's history, not
    on the node. *const_counts* only says how many records each one has.

    A Parameter history knows and nothing declares still gets a node, with no
    values and ``not_declared: True``: a step fed by it cannot run until it is
    declared.

    hidden_values: {const_name: {hidden value strings}} from
    ``pipeline_store.list_hidden_parameter_values`` — every value row gets a
    ``"checked"`` bool (``value not in hidden_values.get(const_name, ...)``)
    so ``ParameterNode.tsx``'s checkbox reflects PERSISTED state instead of
    a hardcoded true. Applies to every value, whether the Parameter holds
    one or many.

    value_groups: ``{param_name: {"kind", "spec", "values"}}`` from
    ``pipeline_store.get_parameter_value_groups`` — values written in one go
    by the panel's "Replace values" button. Each group collapses into ONE
    row carrying ``kind: "generated"``, a compact label and a ``members``
    list; every other row keeps the exact shape it has always had, so values
    added one at a time render exactly as before. See
    :func:`_collapse_value_group`.

    entities_file: the configured writable entities file path (as a string),
    used only to set each node's ``declared_in_entities_file`` flag via
    :func:`is_declared_in_entities_file` -- lets the GUI offer "refresh from
    file" only where a re-read of that file can actually change the value.
    """
    source_parameters = source_parameters or {}
    hidden_values = hidden_values or {}
    value_groups = value_groups or {}
    from scistack_gui.domain.parameter_values import current_values
    from scistack_gui.domain.variant_resolver import is_hidden_value

    # One shape for every Parameter: its declared values, stringified.
    source_values: dict[str, list] = {
        name: [str(v) for v in current_values(name, source_parameters)]
        for name in source_parameters
    }
    all_names = sorted(set(const_counts) | set(source_values))
    logger.info(
        "[graph_builder] build_parameter_nodes: building %d parameter node(s)",
        len(all_names),
    )
    # A node that exists ONLY because history names it. Legitimate for a
    # Parameter since removed from source, but it is also exactly what a run
    # recorded under an argument name instead of the declared Parameter looks
    # like (cleanup-audit B1) — so it is named, not left to be counted.
    history_only = sorted(set(const_counts) - set(source_values))
    if history_only and source_values:
        logger.info(
            "[graph_builder] build_parameter_nodes: %d node(s) come from run "
            "history alone, not a declaration: %s (declared: %s)",
            len(history_only),
            history_only,
            sorted(source_values),
        )
    nodes = []
    for const_name in all_names:
        hidden_for_name = hidden_values.get(const_name, set())
        counts = const_counts.get(const_name, {})
        source_set = set(source_values.get(const_name, []))
        values = []
        for value, text in zip(
            current_values(const_name, source_parameters),
            source_values.get(const_name, []),
            strict=True,
        ):
            values.append(
                {
                    "value": text,
                    "record_count": sum(n for seen, n in counts.items() if is_hidden_value(value, {seen})),
                    "checked": text not in hidden_for_name,
                    "is_current_source_value": True,
                }
            )
        overwritten = sorted(set(counts) - source_set)
        if overwritten and const_name in source_values:
            logger.debug(
                "[graph_builder] parameter %r: %d overwritten value(s) in history, "
                "not shown: %s",
                const_name,
                len(overwritten),
                overwritten,
            )

        # Last, so the group sees final record counts, checked state and
        # source badges and can fold them into its single row.
        values = _collapse_value_group(
            const_name, values, value_groups.get(const_name), source_set
        )

        param = source_parameters.get(const_name)
        source_file = getattr(param, "source_file", None) if param is not None else None
        source_line = getattr(param, "source_line", None) if param is not None else None

        nodes.append(
            {
                "id": param_node_id(const_name),
                "type": "parameterNode",
                "position": {"x": 0, "y": 0},
                "data": {
                    "label": const_name,
                    "values": values,
                    "source_file": source_file,
                    "source_line": source_line,
                    "declared_in_entities_file": is_declared_in_entities_file(
                        source_file, entities_file
                    ),
                    "not_declared": const_name not in source_values,
                    # No DB history: it exists only because source declares
                    # it. Such a node is on a canvas only where it has been
                    # placed (scope_filter).
                    DECLARED_ONLY: const_name not in const_counts,
                },
            }
        )
    logger.debug("[graph_builder] built %d parameter node(s)", len(nodes))
    return nodes


def build_path_input_nodes(path_inputs: dict[str, dict]) -> list[dict]:
    """Build React Flow path input nodes.

    ``path_inputs`` is keyed by the PathInput's SOURCE-DECLARED name (see
    ``AggregatedData.path_inputs`` / ``resolve_path_input_name`` /
    ``seed_undiscovered_path_inputs``) — no longer the function parameter
    name, and no longer layout.json-authored (see
    ``docs/claude/code-discovery-categories.md``).
    """
    logger.info(
        "[graph_builder] build_path_input_nodes: building %d path input node(s)",
        len(path_inputs),
    )
    nodes = []
    for pi_name in sorted(path_inputs.keys()):
        pi = path_inputs[pi_name]
        nodes.append(
            {
                "id": path_input_node_id(pi_name),
                "type": "pathInputNode",
                "position": {"x": 0, "y": 0},
                "data": {
                    "label": pi_name,
                    "template": pi["template"],
                    "root_folder": pi.get("root_folder"),
                    "aliases": pi.get("aliases") or {},
                    "key_regex": pi.get("key_regex") or {},
                    "alternate_templates": pi.get("alternate_templates", []),
                    # Seeded from the registry with no run history
                    # (seed_undiscovered_path_inputs) — see DECLARED_ONLY.
                    # A PathInput whose history is all on rewired-away wirings
                    # draws no edge but has run, so it is not declared-only
                    # ("recorded", group_call_sites_by_wiring).
                    DECLARED_ONLY: not (pi.get("functions") or pi.get("recorded")),
                },
            }
        )
    logger.debug("[graph_builder] built %d path input node(s)", len(nodes))
    return nodes




def merge_specs_from_history(fn_input_params: dict[FnKey, dict]) -> dict[str, dict]:
    """``{Merge name: spec}`` from every call site's recorded inputs.

    A Merge-fed argument is recorded as the Merge's ``to_key()``
    (``scidb.provenance.graph.parse_merge_spec`` is THE parser). Each spec:
    ``{"how", "types", "tables", "functions": [(fkey, argument)],
    "conflict": bool}``. One NAME is one node; a name recorded with two
    different how/constituent lists is drawn from the first and flagged
    ``conflict`` (WARN), never split silently.
    """
    from scidb.provenance.graph import parse_merge_spec

    specs: dict[str, dict] = {}
    for fkey, params in fn_input_params.items():
        for arg, value in params.items():
            spec = parse_merge_spec(value) if isinstance(value, str) else None
            if spec is None:
                continue
            name = spec["name"] or "merge"
            entry = specs.get(name)
            if entry is None:
                entry = specs[name] = {
                    "how": spec["how"],
                    "types": spec["types"],
                    "tables": spec["tables"],
                    "constituents": spec["constituents"],
                    "functions": [],
                    "conflict": False,
                }
            elif (entry["how"], entry["tables"]) != (spec["how"], spec["tables"]):
                if not entry["conflict"]:
                    logger.warning(
                        "[merge-node] Merge %r recorded with two definitions: "
                        "how=%s %s and how=%s %s -- drawing the first",
                        name, entry["how"], entry["tables"], spec["how"], spec["tables"],
                    )
                entry["conflict"] = True
            entry["functions"].append((fkey, arg))
    return specs


def build_merge_nodes(specs: dict[str, dict]) -> list[dict]:
    """One ``mergeNode`` per Merge name history recorded. ``hows`` is
    ``scifor.merge.MERGE_HOWS`` (THE list) so the panel offers no other."""
    from scifor.merge import MERGE_HOWS

    from scistack_gui.domain.edge_resolver import (
        history_merge_ref,
        merge_inputs_config,
        merge_unreproducible_ports,
    )

    nodes = []
    for name, spec in sorted(specs.items()):
        # Per-slot port settings -- columns, excl, Fixed/Variant/AcrossVariants
        # (slot i = constituent i, as history draws the slot edges); adoption
        # writes them as config mergeInputs. A constituent the canvas cannot
        # rebuild is kept as {"unreproducible": spelling} and flagged.
        ref = history_merge_ref({"name": name, **spec})
        inputs = merge_inputs_config(ref.get("inputs"))
        unreproducible = [f"m{port - 1}" for port, _ in merge_unreproducible_ports(ref)]
        if unreproducible:
            logger.warning(
                "[merge-node] %s: constituent(s) %s were written in code in a "
                "shape the canvas cannot rebuild; a canvas run will refuse",
                name, [sp for _, sp in merge_unreproducible_ports(ref)],
            )
        nodes.append(
            {
                "id": merge_node_id(name),
                "type": "mergeNode",
                "position": {"x": 0, "y": 0},
                "data": {
                    "label": name,
                    "how": spec["how"],
                    "recorded_how": spec["how"],
                    "constituents": list(spec["types"]),
                    "inputs": inputs,
                    "recorded_inputs": inputs,
                    "unreproducible": unreproducible,
                    "conflict": spec["conflict"],
                    "hows": list(MERGE_HOWS),
                },
            }
        )
    logger.debug("[graph_builder] built %d Merge node(s)", len(nodes))
    return nodes


def input_port_order(signature: list[str], names) -> list[str]:
    """THE order of a function node's input ports.

    Signature declaration order, then any name outside the signature (stale
    DB data) alphabetically. What feeds an argument -- a variable, a
    Parameter, a PathInput or nothing -- never moves it: the node used to
    draw variable-fed ports first and Parameter-fed ones after, so a
    Parameter-fed second argument was drawn last
    (docs/claude/function-node-input-params.md §4).
    """
    rank = {name: i for i, name in enumerate(signature)}
    return sorted(set(names), key=lambda n: (rank.get(n, len(signature)), n))


def port_visibility(
    arguments: "list | None",
    params: dict[str, str],
    constants: "list[str]",
    fed: "set[str]",
) -> "tuple[list[str], list[dict]]":
    """THE rule for which of a function node's input ports are drawn.

    *arguments* is the function's signature (``scifor.signature.Argument``,
    from ``registry.function_arguments``), ``None`` when unknown. A port is
    SHOWN when its argument has no default, or is fed (a variable type in
    *params*, a Parameter in *constants*, or a name in *fed*: drawn edges,
    column selections, arguments the user revealed). A name the function no
    longer takes is never drawn, whatever an earlier run recorded
    (``scifor.signature.accepted_names``; nothing can be wired to it and a run
    does not pass it). With no signature to read, or ``**kwargs``, every name
    is shown, and so is every argument whose default is unknown (MATLAB).
    Every other signature argument is OPTIONAL: offered behind "+ argument"
    (``[{"name", "default"}]``, signature order).

    Returns ``(input_ports, optional_ports)``, ports in
    :func:`input_port_order`. Used by :func:`assign_input_ports` (the canvas)
    and ``pipeline_service.get_function_full_info`` (a freshly dropped node),
    so the two can never disagree.
    """
    from scifor.signature import accepted_names

    signature = [a for a in (arguments or []) if not a.private]
    sig_names = [a.name for a in signature]
    fed_names = {p for p, t in params.items() if t} | set(constants) | set(fed)
    optional = [a for a in signature if a.optional and a.name not in fed_names]
    hidden = {a.name for a in optional}
    names = (set(sig_names) | set(params) | set(constants)) - hidden
    if accepted_names(arguments) is not None:
        names &= set(sig_names)
    return (
        input_port_order(sig_names, names),
        [{"name": a.name, "default": a.default_repr()} for a in optional],
    )


def assign_input_ports(
    nodes: list[dict],
    arguments: "dict[str, list | None]",
    fed: "dict[str, set[str]] | None" = None,
) -> int:
    """Write ``data.input_ports`` and ``data.optional_ports`` on every
    function and glue node.

    The one final pass, after every overlay that can add an input (manual
    edges onto history nodes, manual nodes), so nothing appended later can
    land out of order. Which ports are drawn is :func:`port_visibility`
    (*arguments*: ``{label: signature}``; *fed*: ``{node_id: argument names
    the canvas's drawn edges feed}``, plus each node's own
    ``columnSelections``, ``colNameInputs``, ``pathOutputs`` and ``shownArguments``). The frontend draws
    ``input_ports`` as is and never re-orders. ``input_params`` keeps exactly
    the drawn ports, re-ordered with the same rule, so the Inputs panel lists
    arguments the way the node draws them (its ``""`` fill-in is display-only:
    docs/claude/function-node-input-params.md §2).

    Logs INFO for a node that hides optional arguments and for one whose
    ports the old variable-first rendering would have drawn in a different
    order, DEBUG for every node. Returns the number of nodes written.
    """
    fed = fed or {}
    written = 0
    for node in nodes:
        if node.get("type") not in ("functionNode", "glueNode"):
            continue
        data = node["data"]
        params = dict(data.get("input_params") or {})
        constants = data.get("constant_params") or []
        node_fed = (
            set(fed.get(node.get("id"), ()))
            | set(data.get("columnSelections") or {})
            | set(data.get("colNameInputs") or [])
            | set(data.get("pathOutputs") or {})
            | set(data.get("shownArguments") or [])
        )
        variable_first = list(params) + [c for c in constants if c not in params]
        ports, optional = port_visibility(
            arguments.get(data.get("label")), params, constants, node_fed
        )
        hidden = {o["name"] for o in optional}
        gone = (set(params) | set(constants)) - set(ports) - hidden
        if gone:
            logger.info(
                "[graph_builder] %s (%s): no port for %s: no longer argument(s) of "
                "its function; an earlier run recorded them",
                node.get("id"),
                data.get("label"),
                sorted(gone),
            )
            constants = data["constant_params"] = [c for c in constants if c not in gone]
        params = {p: t for p, t in params.items() if p not in hidden | gone}
        for p in ports:
            if p not in params and p not in constants:
                params[p] = ""
        signature = [a.name for a in arguments.get(data.get("label")) or [] if not a.private]
        data["input_params"] = {
            p: params[p] for p in input_port_order(signature, params)
        }
        data["input_ports"] = ports
        data["optional_ports"] = optional
        written += 1
        if optional:
            logger.info(
                "[graph_builder] %s (%s): %d port(s) shown, %d optional hidden",
                node.get("id"),
                data.get("label"),
                len(ports),
                len(optional),
            )
        if variable_first != ports and not optional:
            logger.info(
                "[graph_builder] %s (%s): input ports in signature order %s "
                "(variable-fed first would have drawn %s; Parameter-fed %s)",
                node.get("id"),
                data.get("label"),
                ports,
                variable_first,
                constants,
            )
        else:
            logger.debug(
                "[graph_builder] %s (%s): input ports %s, optional %s",
                node.get("id"),
                data.get("label"),
                ports,
                [o["name"] for o in optional],
            )
    return written


def param_to_class_of(matlab_param_to_class, fn: str, cid) -> dict:
    """THE reader of ``matlab_param_to_class`` for one call site:
    ``{output name: Variable class}`` of ``(fn, cid)``.

    A call site's own entry (key ``(fn, cid)``) wins over the function's
    (key ``fn``). One function placed twice writes a different class from the
    same named output at each site, and a map keyed by function alone can
    hold only one of them: the other site's edge pointed at ``out__{Class}``
    while its node rendered ``out__{name}``, so React Flow dropped it
    (scistack-debug.log 2026-12-11: splitTrialsByGaitCycle wrote SegmentedEMG
    at one site and SegmentedXSENS at the other, 44 WARNs). The node's
    handles (build_function_nodes) and its edges' handles (build_edges) both
    read through here, so they cannot name different handles.
    """
    mapping = matlab_param_to_class or {}
    return mapping.get((fn, cid)) or mapping.get(fn, {})


def build_function_nodes(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    fn_constants: dict[FnKey, set],
    fn_variants_map: dict[FnKey, list],
    fn_params_map: dict[str, list[str]],
    run_states: dict[str, str],
    matlab_functions: set[str],
    saved_configs: dict[str, dict | None],
    matlab_output_order: dict[str, list[str]] | None = None,
    matlab_param_to_class: dict[str, dict[str, str]] | None = None,
    node_configs: dict[str, dict] | None = None,
    recorded_output_orders: dict[str, list[list[str]]] | None = None,
) -> list[dict]:
    """Build React Flow function nodes — one per aggregate key.

    Keys arrive as ``(fn_name, wiring_id)`` when the caller grouped call
    sites via ``group_call_sites_by_wiring`` (the canvas default since
    2026-07-18); the builder is agnostic and works for raw
    ``(fn_name, call_id)`` keys too (unit tests, ungrouped callers).
    ``data.call_id`` is set to the key's suffix either way — the node id
    always ends with it.

    Args:
        fn_input_params: {(fn_name, call_id): {param: var_type}}.
        fn_outputs: {(fn_name, call_id): {output_types}}.
        fn_constants: {(fn_name, call_id): {constant_param_names}}.
        fn_variants_map: {(fn_name, call_id): [variant_dicts]} for settings panel.
        fn_params_map: {fn_name: [all_sig_params]} from registry.  Keyed by
            fn_name only because the function's signature does not vary
            across call sites.
        run_states: {node_id: state} keyed by composite ``fn__{fn}__{cid}`` IDs.
        matlab_functions: Set of MATLAB function names.
        saved_configs: {fn_name: config_dict or None} from manual nodes.  Same
            saved config applies to every call site of fn_name.  The FALLBACK
            source -- see node_configs.
        node_configs: {node_id: config_dict} from the _node_config table, the
            authoritative per-node source.  Keyed by the composite node id, so
            unlike saved_configs it can hold a setting for a node that has
            already run, and it distinguishes two call sites of one function.
            Checked first; saved_configs answers when it has no entry.
        matlab_output_order: {fn_name: [output_names in signature order]}.
        matlab_param_to_class: {fn_name: {param_name: class_name}} — explicit
            mapping from MATLAB signature param names to connected Variable class
            names. Used to decide which declared params got wired up so their
            handles are rendered (handle id `out__{param_name}`).
    """
    logger.info(
        "[graph_builder] build_function_nodes: building %d function node(s)",
        len(fn_input_params),
    )
    nodes = []
    # Sort by (fn_name, call_id) for stable output across runs.
    for fkey in sorted(fn_input_params.keys()):
        fn, cid = fkey
        # Order by registry signature declaration order (falling back to
        # alphabetical for any param not in the signature, e.g. stale DB
        # data) so DB-derived handle order matches the manual-node path,
        # which already orders by signature (pipeline.py fn_params_from_registry).
        sig_order = fn_params_map.get(fn, [])
        constant_params = input_port_order(sig_order, fn_constants.get(fkey, set()))

        # Fill in any params the DB didn't capture, THEN order: appending
        # after the sort put an unrecorded argument last whatever its
        # position in the signature.
        params = dict(fn_input_params[fkey])
        known = set(params) | set(constant_params)
        for name in sig_order:
            if name not in known:
                params[name] = ""
        input_params = {p: params[p] for p in input_port_order(sig_order, params)}

        # MATLAB fns render handles in MATLAB-signature order using param names
        # (e.g. "time", "force_left"). Non-MATLAB fns use the class names directly.
        actual_outputs = fn_outputs.get(fkey, set())
        # A declared output order: a MATLAB signature, or Python ports declared
        # on the node (domain.output_order.declared_python_ports).
        if fn in (matlab_output_order or {}):
            declared = matlab_output_order.get(fn, [])
            p2c = param_to_class_of(matlab_param_to_class, fn, cid)
            connected_classes = set(p2c.values()) | actual_outputs
            # Signature order, but only for params that actually map to a class
            # (either via an explicit edge or a DB variant).
            out_types = [
                p for p in declared if p in p2c or p2c.get(p) in connected_classes
            ]
            if not out_types:
                out_types = list(declared)
            # Any class in DB variants that is not covered by the declared
            # signature is a real anomaly — log it so we can see it.
            covered = {p2c.get(p) for p in out_types if p in p2c}
            orphan = actual_outputs - covered - {None}
            if orphan:
                # Not cosmetic: build_edges falls back to sourceHandle
                # 'out__{class}' when p2c has no entry, while this node
                # renders handles named 'out__{param}'. React Flow drops an
                # edge whose sourceHandle does not exist on its source node,
                # so the canvas shows the function disconnected from an
                # output variable that run_state still marks green (states
                # propagate over node ids, not handles).
                logger.warning(
                    "[graph_builder] matlab fn=%s call_id=%s: DB variants %s "
                    "have no declared param mapping (matlab_param_to_class=%s) "
                    "— its output edge(s) will target handle(s) %s while this "
                    "node renders %s, and will not render",
                    fn,
                    cid,
                    sorted(orphan),
                    p2c,
                    sorted(out_handle(o) for o in orphan),
                    sorted(out_handle(p) for p in out_types),
                )
            logger.debug(
                "[graph_builder] matlab fn=%s call_id=%s handles=%s param→class=%s",
                fn,
                cid,
                out_types,
                p2c,
            )
            # The Variable class behind each handle, in handle order. A
            # MATLAB handle is a signature PARAM name ("loaded_data"), not a
            # type scidb stores; anything asking scidb about this node's
            # outputs (the step verdict) must use these, or it counts records
            # of a type that does not exist and reports "N not run" on a
            # green node. An unmapped param stays as itself (never run).
            out_classes = [p2c.get(p, p) for p in out_types]
        else:
            # Output order: domain.output_order owns it (recorded outputs=
            # order, newest run first), never alphabetical by default.
            out_types = node_output_order(
                actual_outputs, (recorded_output_orders or {}).get(fn)
            )
            out_classes = list(out_types)  # Python handles ARE class names

        node_id = fn_node_id(fn, cid)
        fn_data: dict = {
            "label": fn,
            "call_id": cid,
            "variants": fn_variants_map.get(fkey, []),
            "input_params": input_params,
            "output_types": out_types,
            "output_classes": out_classes,
            "constant_params": constant_params,
        }
        state = run_states.get(node_id)
        if state:
            fn_data["run_state"] = state
        if fn in matlab_functions:
            fn_data["language"] = "matlab"

        # Apply saved config (schemaSelection, schemaLevel, whereFilters,
        # runOptions). This node's own config wins; the fn_name-keyed manual
        # config is the fallback for a node that has never been saved under
        # its composite id. Without the node_id lookup, a function that has
        # run has no reachable config at all and every toggle silently resets
        # on rebuild -- see docs/claude/gui-run-options-flow.md.
        saved = (node_configs or {}).get(node_id) or saved_configs.get(fn)
        _apply_saved_config(fn_data, saved)

        nodes.append(
            {
                "id": node_id,
                "type": "functionNode",
                "position": {"x": 0, "y": 0},
                "data": fn_data,
            }
        )
    logger.debug("[graph_builder] built %d function node(s)", len(nodes))
    return nodes


def history_glue_on_canvas(
    fn_glue_chains: "dict[FnKey, dict[str, list[str]]]",
    manual_edges: list[dict],
    manual_nodes: "dict[str, dict] | None",
) -> tuple[set[tuple[str, str]], list[str]]:
    """Which glued history inputs the canvas already draws through their glue.

    Returns ``(represented, undrawn)``. ``represented`` holds ``(fn node id,
    argument)`` for every argument whose recorded glue chain
    (``fn_glue_chains``, scidb's fact) matches the chain a drawn glue node
    feeds into that argument's handle — resolved by
    ``edge_resolver.resolve_glue_chain``, the same owner the run uses, so the
    picture and the run agree. For those, the DB-derived ``source → fn`` edge
    would be a second, false path past the glue: history says the value went
    ``source → glue → fn``, and the drawn chain already says exactly that.

    ``undrawn`` names the glued history inputs with NO matching chain on the
    canvas (glue node removed, renamed, or never placed); those keep their
    direct edge, since dropping it would lose the connection entirely.

    ``manual_edges`` must be the DRAWN edges (``edge_view.drawn_list``).
    """
    from scistack_gui.domain.edge_resolver import is_glue_node, resolve_glue_chain

    nodes = manual_nodes or {}
    drawn_chains: dict[tuple[str, str], list[str]] = {}
    for edge in manual_edges:
        source = edge.get("source", "")
        handle = edge.get("targetHandle") or edge.get("target_handle") or ""
        if not handle.startswith(IN_HANDLE_PREFIX) or not is_glue_node(source, nodes):
            continue
        chain, _head = resolve_glue_chain(source, manual_edges, nodes, {})
        target = strip_placement(edge.get("target", ""))
        drawn_chains[(target, handle[len(IN_HANDLE_PREFIX) :])] = chain

    represented: set[tuple[str, str]] = set()
    undrawn: list[str] = []
    for fkey, chains in fn_glue_chains.items():
        target = fn_node_id(*fkey)
        for arg, recorded in sorted(chains.items()):
            drawn = drawn_chains.get((target, arg))
            if drawn is not None and list(drawn) == list(recorded):
                represented.add((target, arg))
            else:
                undrawn.append(
                    f"{fkey[0]}.{arg} via {recorded} (canvas: {drawn or 'no glue'})"
                )
    return represented, undrawn


def build_edges(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    const_fns: dict[str, set],
    path_inputs: dict[str, dict],
    manual_edges: list[dict],
    hidden_ids: set[str],
    matlab_param_to_class: dict[str, dict[str, str]] | None = None,
    hidden_edge_ids: set[str] | None = None,
    fn_parameter_names: "dict[FnKey, dict[str, str]] | None" = None,
    fn_glue_chains: "dict[FnKey, dict[str, list[str]]] | None" = None,
    manual_nodes: "dict[str, dict] | None" = None,
) -> list[dict]:
    """Build React Flow edges (DB-derived + manual).

    A history input recorded as passing through glue (``fn_glue_chains``)
    whose glue chain is drawn on the canvas gets NO direct ``source → fn``
    edge: the drawn ``source → glue → fn`` chain is that history fact
    (:func:`history_glue_on_canvas`). Before, history drew the source straight
    into the function beside the glue edge — two paths into one handle.

    Edges target/source the per-call-site node IDs (``fn__{fn}__{cid}``)
    so an input variable that feeds two different call sites of the same
    function produces two distinct edges.

    Args:
        fn_input_params: {(fn_name, call_id): {param: var_type}}.
        fn_outputs: {(fn_name, call_id): {output_types}}.
        const_fns: {Parameter node name: {(fn_name, call_id), ...}}.
        fn_parameter_names: {fkey: {argument: Parameter node name}}
            (``AggregatedData.fn_parameter_names``). An edge leaves the
            NODE and lands on the ARGUMENT's handle; they differ when a
            Parameter feeds an argument of another name (cleanup-audit B1).
            Absent → the node name is the argument, the pre-2026-09-23 shape.
        path_inputs: {param_name: {"functions": set[FnKey], ...}}.
        manual_edges: List of manual edge dicts from pipeline_store.
        hidden_ids: Set of hidden node IDs.
        matlab_param_to_class: {fn_name: {param_name: class_name}} — for MATLAB
            fns, the explicit mapping from signature param name to connected
            Variable class. Drives sourceHandle=out__{param_name} for output
            edges instead of the class-name-based handle.
        hidden_edge_ids: Set of edge IDs the user has explicitly hidden (see
            pipeline_store.hide_edge) — excluded from the DB-derived edges
            they'd otherwise regenerate every rebuild. Never deletes data,
            only excludes rendering (and, for inbound edges, marks the
            target wiring "disconnected" — see hidden_wirings).
    """
    logger.info(
        "[graph_builder] build_edges: building edges from DB-derived data and manual edges"
    )
    edges = []
    seen_edges: set[tuple] = set()
    p2c_all = matlab_param_to_class or {}
    hidden_edge_ids = hidden_edge_ids or set()
    # Named, not just counted: "an edge appeared that I never drew" is only
    # answerable from the log when it says WHICH edges came from history.
    hidden_hits: list[str] = []
    superseded_ids: list[str] = []
    via_glue, glue_undrawn = history_glue_on_canvas(
        fn_glue_chains or {}, manual_edges, manual_nodes
    )
    via_glue_hits: list[str] = []

    # Variable → function edges (one per call-site target).
    logger.debug("[graph_builder] building variable → function edges")
    hidden_var_to_fn = 0
    from scidb.provenance.graph import parse_merge_spec

    drawn_merges: set[str] = set()
    for fkey, params in fn_input_params.items():
        fn, cid = fkey
        target_id = fn_node_id(fn, cid)
        for param_name, in_type in params.items():
            merge = parse_merge_spec(in_type) if isinstance(in_type, str) else None
            if merge is not None:
                # A Merge-fed argument: Merge node -> fn, and once per Merge
                # name its constituents -> the Merge node's slots (join order).
                mid = merge_node_id(merge["name"])
                history_edges = [
                    (mid, target_id, in_handle(param_name), MERGE_OUT_HANDLE)
                ]
                if mid not in drawn_merges:
                    drawn_merges.add(mid)
                    history_edges += [
                        (var_node_id(t), mid, merge_slot_handle(i), None)
                        for i, t in enumerate(merge["types"])
                        if t
                    ]
                for src, tgt, th, sh in history_edges:
                    edge_id = connection_id(src, tgt, th)
                    if edge_id in hidden_edge_ids:
                        hidden_hits.append(edge_id)
                        continue
                    edge = {"id": edge_id, "source": src, "target": tgt, "targetHandle": th}
                    if sh:
                        edge["sourceHandle"] = sh
                    edges.append(edge)
                continue
            if (target_id, param_name) in via_glue:
                via_glue_hits.append(f"{var_node_id(in_type)}->{fn}.{param_name}")
                continue
            key = edge_dedup_key(var_node_id(in_type), target_id, in_handle(param_name))
            if key not in seen_edges:
                seen_edges.add(key)
                edge_id = connection_id(
                    var_node_id(in_type), target_id, in_handle(param_name)
                )
                if edge_id in hidden_edge_ids:
                    hidden_var_to_fn += 1
                    hidden_hits.append(edge_id)
                    continue
                edges.append(
                    {
                        "id": edge_id,
                        "source": var_node_id(in_type),
                        "target": target_id,
                        "targetHandle": in_handle(param_name),
                    }
                )
    var_to_fn_count = len(edges)
    logger.debug(
        "[graph_builder] built %d variable → function edge(s) (%d hidden)",
        var_to_fn_count,
        hidden_var_to_fn,
    )

    # Function → variable edges.  For MATLAB fns, use the call site's
    # param↔class mapping (param_to_class_of, the reader build_function_nodes
    # shares) so sourceHandle=out__{param_name} names a handle the node renders.
    logger.debug("[graph_builder] building function → variable edges")
    hidden_fn_to_var = 0
    for fkey, out_types in fn_outputs.items():
        fn, cid = fkey
        source_id = fn_node_id(fn, cid)
        class_to_param = {
            c: p for p, c in param_to_class_of(p2c_all, fn, cid).items()
        }
        for out_type in out_types:
            key = (source_id, var_node_id(out_type))
            if key in seen_edges:
                continue
            seen_edges.add(key)
            edge_id = connection_id(source_id, var_node_id(out_type))
            if edge_id in hidden_edge_ids:
                hidden_fn_to_var += 1
                hidden_hits.append(edge_id)
                continue
            param = class_to_param.get(out_type)
            source_handle = out_handle(param) if param else out_handle(out_type)
            edges.append(
                {
                    "id": edge_id,
                    "source": source_id,
                    "target": var_node_id(out_type),
                    "sourceHandle": source_handle,
                }
            )
    fn_to_var_count = len(edges) - var_to_fn_count
    logger.debug(
        "[graph_builder] built %d function → variable edge(s) (%d hidden)",
        fn_to_var_count,
        hidden_fn_to_var,
    )

    # Constant → function edges (one per call site that uses the constant).
    logger.debug("[graph_builder] building constant → function edges")
    hidden_const_to_fn = 0
    names_by_fkey = fn_parameter_names or {}
    renamed_edges: list[str] = []
    for const_name, fkeys in const_fns.items():
        for fkey in fkeys:
            fn, cid = fkey
            target_id = fn_node_id(fn, cid)
            args = [
                a for a, n in sorted(names_by_fkey.get(fkey, {}).items())
                if n == const_name
            ] or [const_name]
            for arg in args:
                if (target_id, arg) in via_glue:
                    via_glue_hits.append(f"{param_node_id(const_name)}->{fn}.{arg}")
                    continue
                key = (param_node_id(const_name), target_id, arg)
                if key in seen_edges:
                    continue
                seen_edges.add(key)
                # Keyed by the ARGUMENT (the handle it fills), which is what
                # hidden_wirings and the disconnected report spell — and the
                # same id as before whenever node and argument share a name.
                edge_id = connection_id(
                    param_node_id(const_name), target_id, in_handle(arg)
                )
                if edge_id in hidden_edge_ids:
                    hidden_const_to_fn += 1
                    hidden_hits.append(edge_id)
                    continue
                if arg != const_name:
                    renamed_edges.append(f"{const_name}->{fn}.{arg}")
                edges.append(
                    {
                        "id": edge_id,
                        "source": param_node_id(const_name),
                        "target": target_id,
                        # The argument's one port, whatever feeds it
                        # (ids: a port is the argument and nothing else).
                        "targetHandle": in_handle(arg),
                    }
                )
    if renamed_edges:
        logger.info(
            "[graph_builder] %d Parameter edge(s) feed an argument of another "
            "name (declared Parameter -> fn.argument): %s",
            len(renamed_edges),
            ", ".join(renamed_edges),
        )
    const_to_fn_count = len(edges) - var_to_fn_count - fn_to_var_count
    logger.debug(
        "[graph_builder] built %d constant → function edge(s) (%d hidden)",
        const_to_fn_count,
        hidden_const_to_fn,
    )

    # PathInput → function edges. ``pi_name`` (the source-declared name) and
    # ``param_name`` (the function's parameter it fills) can differ, so both
    # must be part of the dedup/edge-id key — unlike var/const edges, the
    # source id no longer encodes the parameter by itself.
    logger.debug("[graph_builder] building pathInput → function edges")
    hidden_path_to_fn = 0
    for pi_name, pi in path_inputs.items():
        for fkey, param_name in pi["functions"]:
            fn, cid = fkey
            target_id = fn_node_id(fn, cid)
            # A PathInput-fed glue (issue #21) the canvas already draws: the
            # direct history edge would be a second, false path past it.
            if (target_id, param_name) in via_glue:
                via_glue_hits.append(f"{path_input_node_id(pi_name)}->{fn}.{param_name}")
                continue
            key = (path_input_node_id(pi_name), target_id, param_name)
            if key not in seen_edges:
                seen_edges.add(key)
                edge_id = connection_id(
                    path_input_node_id(pi_name), target_id, in_handle(param_name)
                )
                if edge_id in hidden_edge_ids:
                    hidden_path_to_fn += 1
                    hidden_hits.append(edge_id)
                    continue
                edges.append(
                    {
                        "id": edge_id,
                        "source": path_input_node_id(pi_name),
                        "target": target_id,
                        "targetHandle": in_handle(param_name),
                    }
                )
    path_to_fn_count = (
        len(edges) - var_to_fn_count - fn_to_var_count - const_to_fn_count
    )
    logger.debug(
        "[graph_builder] built %d pathInput → function edge(s) (%d hidden)",
        path_to_fn_count,
        hidden_path_to_fn,
    )

    # Merge manually-created edges.
    logger.debug("[graph_builder] merging %d manual edge(s)", len(manual_edges))
    db_edge_count = len(edges)
    superseded = 0
    hidden_manual: list[str] = []
    for me in manual_edges:
        if me["source"] in hidden_ids or me["target"] in hidden_ids:
            continue
        if manual_edge_is_hidden(me, hidden_edge_ids, manual_nodes):
            # Own id hidden, or its history twin is (the twin is also caught
            # as "superseded" below; checking here keeps the one rule the
            # binding index uses, manual_edge_handle_index). manual_nodes is
            # passed so a glue end resolves to its node, as edge_view's does.
            hidden_manual.append(f"{me['id']} ({edge_connection_id(me, manual_nodes)})")
            continue
        if any(e["id"] == me["id"] for e in edges):
            continue
        # Endpoint dedup, not just id dedup. A manual edge keeps its random
        # ``manual__xxxx`` id forever, and on graduation its endpoints are
        # rewritten onto the DB-derived node ids (pipeline_store.
        # rename_edge_endpoints) — so it ends up describing the very same
        # connection as a ``e__...`` edge while never colliding by id. The
        # canvas then drew both, permanently, and deleting one left its twin.
        # The row stays in _pipeline_edges (hide, never delete): if the
        # DB-derived edge later disappears, this renders again.
        #
        # NOTE: this pass only catches manual edges that ALREADY name the
        # DB-derived ids. Ones graduated later in this same build are caught
        # by domain.adoption.document_view, which keeps one edge per connection.
        dedup_key = edge_dedup_key(
            me["source"],
            me["target"],
            me.get("targetHandle") or me.get("target_handle"),
        )
        # A row without a port (stored before ports were) names no argument:
        # any history line between its ends is the same one.
        if dedup_key in seen_edges or (
            len(dedup_key) == 2 and any(k[:2] == dedup_key for k in seen_edges)
        ):
            superseded += 1
            superseded_ids.append(me["id"])
            logger.debug(
                "[graph_builder] manual edge %s superseded by the DB-derived "
                "edge for the same connection (%s -> %s)",
                me["id"],
                me["source"],
                me["target"],
            )
            continue
        edge: dict = {
            "id": me["id"],
            "source": me["source"],
            "target": me["target"],
            "data": {"manual": True},
        }
        if me.get("sourceHandle"):
            edge["sourceHandle"] = me["sourceHandle"]
        if me.get("targetHandle"):
            edge["targetHandle"] = me["targetHandle"]
        edges.append(edge)
    manual_edge_count = len(edges) - db_edge_count
    logger.debug("[graph_builder] added %d manual edge(s)", manual_edge_count)
    if hidden_manual:
        # A drawn edge reaching here was already let through by edge_view,
        # which judges it on its OWN canvas, and a severed port connection is
        # never a drawn edge's (edge_view._severed_connections; before
        # 2026-12-11 it could be, and a redrawn line vanished on every
        # refresh). So one dropped now is another canvas's edge whose
        # connection THIS canvas hides: it is not drawn here either way.
        logger.info(
            "[graph_builder] %d drawn manual edge(s) left out, their connection "
            "is hidden: %s",
            len(hidden_manual),
            _edge_list_summary(hidden_manual),
        )

    total_hidden = (
        hidden_var_to_fn + hidden_fn_to_var + hidden_const_to_fn + hidden_path_to_fn
    )
    logger.info(
        "[graph_builder] build_edges complete: %d total edges (%d DB-derived, "
        "%d manual, %d hidden, %d manual superseded by DB-derived)",
        len(edges),
        db_edge_count,
        manual_edge_count,
        total_hidden,
        superseded,
    )
    if via_glue_hits:
        logger.info(
            "[graph_builder] %d history edge(s) drawn through their glue node "
            "instead of straight into the function (recorded glue chain matches "
            "the canvas): %s",
            len(via_glue_hits),
            _edge_list_summary(via_glue_hits),
        )
    if glue_undrawn:
        logger.info(
            "[graph_builder] %d glued history input(s) have no matching glue "
            "chain on the canvas, so their history edge goes straight into the "
            "function: %s",
            len(glue_undrawn),
            _edge_list_summary(glue_undrawn),
        )
    if db_edge_count or hidden_hits or superseded_ids:
        logger.info(
            "[graph_builder] build_edges detail: DB-derived (regenerated from "
            "history every build; hide one to remove it) %s; hidden %s; "
            "manual superseded by DB-derived %s",
            _edge_list_summary(
                [f"{e['source']}->{e['target']}" for e in edges[:db_edge_count]]
            ),
            _edge_list_summary(hidden_hits),
            _edge_list_summary(superseded_ids),
        )
    return edges


#: Most edges one ``build_edges detail`` list spells out before "... +N more".
_EDGE_LOG_CAP = 20


def _edge_list_summary(items: list[str]) -> str:
    """``[a, b, ... +N more]`` — a bounded, greppable edge list for INFO logs."""
    if len(items) <= _EDGE_LOG_CAP:
        return "[" + ", ".join(items) + "]"
    shown = ", ".join(items[:_EDGE_LOG_CAP])
    return f"[{shown}, ... +{len(items) - _EDGE_LOG_CAP} more]"


# ---------------------------------------------------------------------------
# Disconnected wirings — hiding an INBOUND edge (variable/constant/
# pathInput -> function) means that wiring is missing a required input
# entirely, not just decluttered from the canvas. Every call site sharing
# that wiring is affected (run_state forced red, execution blocked) — see
# domain.run_state.propagate_run_states(disconnected_fkeys=...) and
# domain.variant_resolver.reconcile_manual_inputs. Hiding an OUTBOUND
# (function -> variable) edge is deliberately excluded here: it's cosmetic
# only, since the function's real output still exists in the DB either way.
# ---------------------------------------------------------------------------


def inbound_edge_candidates_by_handle(
    fn: str,
    wid: str,
    input_params: dict,
    const_names=(),
    path_names=(),
    parameter_names: "dict[str, str] | None" = None,
) -> dict[str, str]:
    """``{connection id: in__ port}`` for every recorded inbound edge of one
    wiring (variable, Parameter and PathInput -> fn), whether or not the edge
    exists yet. Callers check "is this call site's required input hidden, and
    is a drawn edge covering that port?" (hidden_wirings,
    manual_input_overrides, variant_resolver.reconcile_manual_inputs).

    The ids are :func:`connection_id`, the same build_edges gives the edges:
    - `input_params`: {param: var_type or list of var_types}, a call site's
      recorded variable inputs; a list contributes one id per type;
    - `const_names`: the ARGUMENTS fed by Parameters; `parameter_names` maps
      an argument to its declared Parameter (the edge's source), defaulting to
      the argument itself;
    - `path_names`: {param: declared PathInput name}, or an iterable of params
      whose PathInput shares the param's name.
    """
    target = fn_node_id(fn, wid)
    parameter_names = parameter_names or {}
    result: dict[str, str] = {}
    for param_name, type_val in input_params.items():
        handle = in_handle(param_name)
        types = type_val if isinstance(type_val, (list, set, tuple)) else [type_val]
        for vt in types:
            if vt:
                result[connection_id(var_node_id(vt), target, handle)] = handle
    for cname in const_names:
        source = param_node_id(parameter_names.get(cname) or cname)
        result[connection_id(source, target, in_handle(cname))] = in_handle(cname)
    pi_of = path_names if isinstance(path_names, dict) else {p: p for p in path_names}
    for pname, pi_name in pi_of.items():
        source = path_input_node_id(pi_name)
        result[connection_id(source, target, in_handle(pname))] = in_handle(pname)
    return result


def manual_edge_handle_index(
    manual_edges: "list[dict] | tuple",
) -> dict[tuple[str, str, str], dict]:
    """Index manual edges by the (fn_name, node token, target_handle) call
    site they currently feed — the "is this exact input handle covered by
    a manual reconnect?" lookup used by hidden_wirings/
    reconcile_manual_inputs to stop treating a hidden DB-derived edge
    as disconnected once the user has manually wired a replacement onto
    the same handle. Matches by parsing each edge's ``target`` the same
    way execution_service.derive_fn_targets already matches manual edges
    to function nodes (parse_fn_node_id, which strips any placement
    suffix first) — so a bare, wiring-grouped, or scope-placed target id
    all resolve to the same key.

    **The key's second element is the NODE's token, not a wiring id.** It
    always was — it is read off the ``target`` node id — and until
    2026-09-22 the two were the same string, which is why the parameter was
    called ``wid`` everywhere. Under allocated node ids they can differ, and
    every caller that computes a wiring must map it through ``token_for``
    before looking in here (``docs/claude/node-identity.md``).

    **Every** edge on a handle, not the last one scanned (2026-09-22). The
    index used to hold one edge per key, which silently lost the others: two
    manual edges on one handle showed only one source (the "Known limitations"
    entry in the doc above), and the supersession rewrite could only move one
    of them per build — so a node with two edges per handle needed two builds
    to migrate, doing half the work each time and logging it twice. Values are
    lists in scan order; every caller that only asks ``in`` is unaffected.

    **Only edges the canvas can draw** (2026-10-01): *manual_edges* come from
    `edge_view.effective_edges`, the one owner of that rule. The index used to
    hold every stored row, so an old hand-drawn edge under a history edge the
    user had since disconnected still bound its variable. The run then
    disagreed with the DAG (the calculateSymmetryOneVector
    ``['GAITRiteLoaded', 'GaitRiteLoaded_UA']`` EachOf that MATLAB command
    generation refused).
    """
    index: dict[tuple[str, str, str], list[dict]] = {}
    for edge in manual_edges:
        handle = edge.get("targetHandle")
        target = edge.get("target")
        if not handle or not target:
            continue
        parsed = parse_fn_node_id(target)
        if parsed is None:
            continue
        index.setdefault((parsed[0], parsed[1], handle), []).append(edge)
    logger.debug(
        "[graph_builder] manual_edge_handle_index: %d edge(s) on %d handle(s)",
        sum(len(v) for v in index.values()),
        len(index),
    )
    return index


def visible_manual_edges(
    manual_edges: "list[dict] | tuple",
    hidden_edge_ids: "set[str] | frozenset[str]",
    manual_nodes: "dict[str, dict] | None" = None,
) -> list[dict]:
    """The stored manual edges ONE canvas's hides leave: every row that
    :func:`manual_edge_is_hidden` does not hide.

    Single-canvas form only. Readers get their edges from
    `edge_view.effective_edges` (tests/test_edge_view_guard.py), which judges
    each edge on its own canvas through `domain.visibility` with the same
    matching rule (:func:`manual_edge_is_hidden`). The binding functions
    (manual_edge_handle_index, edge_resolver.resolve_function_edges and
    friends) take the view's edges and filter nothing themselves. They each
    used to filter too, the second copy added after the index was fixed while
    resolve_function_edges still read raw rows, so a never-graduated node
    still bound the stale twin and the MATLAB run still failed.
    """
    kept: list[dict] = []
    dropped: list[dict] = []
    for edge in manual_edges:
        if manual_edge_is_hidden(edge, hidden_edge_ids, manual_nodes):
            dropped.append(edge)
        else:
            kept.append(edge)
    _log_dropped_manual_edges(dropped, hidden_edge_ids, manual_nodes)
    return kept


def endpoint_ref(node_id: str, manual_nodes: "dict[str, dict] | None" = None) -> str:
    """The canonical text of one end of a connection: WHAT the node is, not
    which id or placement it has. `fn:{name}:{token}` for a function node, and
    `var:{type}`, `param:{declared name}`, `pi:{declared name}`, `mg:{Merge name}`
    for an entity,
    whether the node is DB-derived (`var__X`, `var__X::main`) or hand-placed
    (`var__X__abc123`, read through its stored label). Anything else (a glue
    node, an unrecognised id) is `node:{bare id}`.
    """
    from scistack_gui.domain.edge_resolver import node_id_to_var_label

    manual_nodes = manual_nodes or {}
    bare = strip_placement(node_id or "")
    parsed = parse_fn_node_id(node_id or "")
    if parsed is not None:
        return f"fn:{parsed[0]}:{parsed[1]}"
    meta = manual_nodes.get(node_id) or manual_nodes.get(bare) or {}
    kind = meta.get("type")
    if bare.startswith(PATH_INPUT_ID_PREFIX) or kind == "pathInputNode":
        return f"pi:{meta.get('label') or bare[len(PATH_INPUT_ID_PREFIX):]}"
    if bare.startswith(MERGE_ID_PREFIX) or kind == "mergeNode":
        return f"mg:{meta.get('label') or bare[len(MERGE_ID_PREFIX):]}"
    if bare.startswith(PARAM_ID_PREFIX) or kind == "parameterNode":
        return f"param:{meta.get('label') or bare[len(PARAM_ID_PREFIX):]}"
    if kind == "glueNode":
        # A glue node is ITSELF, not its function: two glue nodes running one
        # function are two sources. Its id (`var__glue_x__abc`) parses like a
        # variable's, so before 2026-11-19 every `glue_x` node shared one
        # connection, and a hide of a removed port's route into a submodule's
        # glue also hid a fresh line into a same-function glue on main.
        return f"node:{bare}"
    var = node_id_to_var_label(node_id or "", {}, manual_nodes)
    if var:
        return f"var:{var}"
    return f"node:{bare}"


def connection_id(
    source: str,
    target: str,
    target_handle: "str | None" = None,
    manual_nodes: "dict[str, dict] | None" = None,
) -> str:
    """THE id of a connection: source endpoint, target endpoint and the
    argument it fills (the `in__` port; empty for an output edge).

    Step 3 of the unified edge model (D-2026-10-01-1). History edges take this
    as their id (build_edges), and a drawn edge over the same connection
    computes the same id from its own endpoints, whatever kind they are. That
    replaced four per-kind id formats and the `history_twin_edge_id` rebuild
    that translated between them. A hide is matched by the connection id of
    its STORED endpoints (pipeline_store.get_hidden_edge_ids), so it applies
    to every edge over that connection, history or drawn.
    """
    handle = target_handle or ""
    port = handle[len(IN_HANDLE_PREFIX):] if handle.startswith(IN_HANDLE_PREFIX) else ""
    return (
        f"e__{endpoint_ref(source, manual_nodes)}"
        f"__{endpoint_ref(target, manual_nodes)}__{port}"
    )


def edge_connection_id(edge: dict, manual_nodes: "dict[str, dict] | None" = None) -> str:
    """:func:`connection_id` of an edge dict (stored or built)."""
    return connection_id(
        edge.get("source") or "",
        edge.get("target") or "",
        edge.get("targetHandle") or edge.get("target_handle"),
        manual_nodes,
    )


def manual_edge_is_hidden(
    edge: dict,
    hidden_edge_ids: "set[str] | frozenset[str]",
    manual_nodes: "dict[str, dict] | None" = None,
) -> bool:
    """Whether a stored manual edge is hidden: its CONNECTION is hidden
    (:func:`connection_id`), the same id a history edge over that connection
    carries. Its own id is checked too, for a hide made on the manual edge.

    The one rule build_edges (drawing) and manual_edge_handle_index
    (binding, disconnection, run-state, execution) share. A manual edge over
    the same connection as a history edge is the same wire. build_edges
    never draws both, so disconnecting the drawn one disconnects the pair.
    Re-drawing that connection auto-unhides the history edge
    (layout_service.put_edge), so a deliberate re-draw is never caught here.
    """
    if not hidden_edge_ids:
        return False
    if edge.get("id") in hidden_edge_ids:
        return True
    return edge_connection_id(edge, manual_nodes) in hidden_edge_ids


#: Manual edge ids already reported at INFO by _log_dropped_manual_edges.
#: The index is rebuilt several times per graph build. Reporting each stale
#: edge once per process keeps the line findable without repeating it.
_REPORTED_HIDDEN_MANUAL_EDGES: set[str] = set()


def _log_dropped_manual_edges(
    dropped: list[dict],
    hidden_edge_ids: "set[str] | frozenset[str]",
    manual_nodes: "dict[str, dict] | None",
) -> None:
    fresh = [e for e in dropped if e.get("id") not in _REPORTED_HIDDEN_MANUAL_EDGES]
    if not fresh:
        return
    _REPORTED_HIDDEN_MANUAL_EDGES.update(e.get("id") for e in fresh)
    logger.info(
        "[graph_builder] %d stored manual edge(s) are hidden and bind nothing "
        "(own id or connection hidden): %s",
        len(fresh),
        ", ".join(
            f"{e.get('id')} ({e.get('source')} -> {e.get('target')}."
            f"{e.get('targetHandle')}; "
            + (
                "own id hidden"
                if e.get("id") in hidden_edge_ids
                else f"connection {edge_connection_id(e, manual_nodes)} hidden"
            )
            + ")"
            for e in fresh
        ),
    )


def manual_input_overrides(
    fn: str,
    wid: str,
    input_params: dict,
    const_names,
    manual_index: dict[tuple[str, str, str], dict],
    manual_nodes: "dict[str, dict] | None" = None,
    hidden_edge_ids: "set[str] | frozenset[str]" = frozenset(),
) -> dict:
    """``{param: variable_type_or_list}`` — the VISIBLE variable sources of
    every ``in__<param>`` handle of the ``(fn, wid)`` call site that a manual
    variable edge lands on.

    ``wid`` is the **node's token** — the trailing segment of its id, which
    is what ``manual_index`` and the reconstructed edge ids are keyed by. It
    equalled the wiring id until allocated node ids (2026-09-22) and still
    does for every node that has not been rewired; a caller holding a WIRING
    must map it through ``token_for`` first.

    This is the one owner of the rule (docs/claude/manual-edges-on-history-
    nodes.md): **the edges visible on the DAG are the ground truth**, for
    display and for execution, whether they came from history or were drawn
    by the user. A history node's inputs are therefore resolved exactly as a
    fresh node's are (edge_resolver.resolve_function_edges): per handle, the
    variable sources of every visible edge — history types whose edge is
    not hidden, plus the manual edge's variable. One source → bare string;
    several → a list, which is EachOf; a handle with no manual edge is not
    in the result at all (history stands, hidden or not — the hidden-and-
    uncovered case stays "disconnected", see reconcile_manual_inputs).

    That covers, with no special cases: a parameter history never bound
    (added to the signature after the recorded runs — the grSides/
    Demographics ``n/a`` of 2026-09-15), a hidden history edge the user
    reconnected to a different variable (the reconnect flow hidden_wirings /
    variant_resolver already handled on its own), and a manual edge beside a
    still-visible history edge (EachOf of both — the same picture means the
    same thing on a fresh node; replacing is what hiding the edge is for).

    Used by identity (``stated_wiring_claims``: the wiring a node STATES) and
    the run-state cascade (``input_params_with_manual_edges``). The display
    overlay and the run-path splice that also used it are gone
    (plan-canvas-as-document Stage 5): a node's inputs and its run now both
    come from its stored edges directly.

    ``input_params``: the call site's RECORDED variable inputs, DB shape
    (bare string when single). ``manual_index``: manual_edge_handle_index.
    """
    from scistack_gui.domain.edge_resolver import node_id_to_var_label

    handle_map = inbound_edge_candidates_by_handle(
        fn, wid, input_params, const_names=const_names
    )
    # Visible history sources per handle, in recorded order.
    visible: dict[str, list[str]] = {}
    for param, type_val in input_params.items():
        handle = in_handle(param)
        types = type_val if isinstance(type_val, (list, set, tuple)) else [type_val]
        visible[handle] = [
            vt
            for vt in types
            if vt
            and connection_id(var_node_id(vt), fn_node_id(fn, wid), handle)
            not in hidden_edge_ids
        ]
    hidden_handles = {h for eid, h in handle_map.items() if eid in hidden_edge_ids}

    overrides: dict = {}
    for (ifn, iwid, handle), edges in manual_index.items():
        if ifn != fn or iwid != wid or not handle.startswith(IN_HANDLE_PREFIX):
            continue
        sources = list(visible.get(handle, []))
        drawn = False
        for edge in edges:
            var_label = node_id_to_var_label(
                edge.get("source", ""), {}, manual_nodes or {}
            )
            if not var_label:
                # PathInput / Parameter / glue sources have their own binding
                # rules (edge_resolver); this rule is about variables only.
                continue
            if var_label in sources:
                # Re-drawing an edge history already shows, or the same
                # variable wired twice: nothing new to override
                # (layout_service.put_edge auto-unhides the first case).
                continue
            sources.append(var_label)
            drawn = True
        if drawn:
            # Two manual edges naming two variables on one handle is an
            # EachOf, exactly as history-plus-manual already was. Before
            # 2026-09-22 the index kept only one of them and the second was
            # silently dropped.
            overrides[handle[len(IN_HANDLE_PREFIX) :]] = (
                sources[0] if len(sources) == 1 else sources
            )

    if overrides:
        logger.debug(
            "[graph_builder] manual_input_overrides(%s, %s): %s (recorded=%s, "
            "hidden handles=%s)",
            fn,
            wid,
            overrides,
            input_params,
            sorted(hidden_handles),
        )
    return overrides


def manual_path_input_overrides(
    fn: str,
    wid: str,
    manual_index: dict[tuple[str, str, str], list],
    manual_nodes: "dict[str, dict] | None" = None,
) -> dict:
    """``{param: declared PathInput name | [names]}`` — the PathInput(s) manual
    edges draw onto each ``in__<param>`` handle of the ``(fn, wid)`` node.

    The PathInput half of :func:`manual_input_overrides` — the same rule
    (**the edges visible on the DAG are the ground truth**, for display and
    execution) for the one source kind that rule skipped. Kept as its own
    function rather than a mixed-kind return because every consumer of
    ``manual_input_overrides`` treats its values as variable types, and a
    PathInput is never one (it resolves files, not a versioned record).

    **A drawn PathInput replaces the recorded one** on that handle; the
    2026-09-28 case is exactly this — the recorded ``DemographicsPath`` hidden
    and ``DemographicsPath2`` drawn onto ``filepath_or_buffer``
    (docs/claude/hidden-path-input-identity.md). **Several drawn PathInputs
    are an EachOf** (a list, read with ``edge_resolver.path_input_names``),
    as several variables are — user decision 2026-10-20. Before, the last
    drawn won and the others never ran.

    ``wid`` is the node's TOKEN, as for ``manual_input_overrides``. The source
    is resolved by ``edge_resolver.resolve_source_binding``, the one owner of
    "what does this source node bind", so a history node and a fresh node
    read the same drawn edge the same way.
    """
    from scistack_gui.domain.edge_resolver import BINDING_PATHINPUT, resolve_source_binding

    overrides: dict = {}
    for (ifn, iwid, handle), edges in manual_index.items():
        if ifn != fn or iwid != wid or not handle.startswith(IN_HANDLE_PREFIX):
            continue
        names: list[str] = []
        for edge in edges:
            binding = resolve_source_binding(edge.get("source", ""), manual_nodes or {}, {})
            if binding and binding["kind"] == BINDING_PATHINPUT and binding["ref"] not in names:
                names.append(binding["ref"])
        if not names:
            continue
        param = handle[len(IN_HANDLE_PREFIX) :]
        if len(names) > 1:
            logger.info(
                "[graph_builder] %s node %s: %d PathInputs drawn onto '%s' — an "
                "EachOf, every one runs: %s",
                fn,
                wid,
                len(names),
                param,
                names,
            )
        overrides[param] = names[0] if len(names) == 1 else names
    if overrides:
        logger.debug(
            "[graph_builder] manual_path_input_overrides(%s, %s): %s", fn, wid, overrides
        )
    return overrides


def input_params_with_manual_edges(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    fn_constants: dict[FnKey, set],
    path_inputs: dict,
    manual_edges: "list[dict] | tuple",
    token_for,
    manual_nodes: "dict[str, dict] | None" = None,
    hidden_edge_ids: "set[str] | frozenset[str]" = frozenset(),
) -> dict[FnKey, dict]:
    """``fn_input_params`` with manual variable edges folded in — **for run-state
    propagation only**.

    The third consumer of "the edges visible on the DAG are the ground truth"
    (docs/claude/archive/manual-edges-on-history-nodes.md). Display got it
    (``overlay_manual_inputs``) and execution got it
    (``variant_resolver.reconcile_manual_inputs``); COLOUR did not, and colour
    is computed from the recorded wiring ~200 lines before the overlay is
    applied to the built nodes. So a step fed only by an edge the user drew had
    no upstream at all as far as ``propagate_run_states`` could see, and red
    stopped dead at the last history edge: on 2026-09-22 ``loadGaitRiteOneFile``
    was red while ``grSides`` and ``calculateSymmetryOneVector`` downstream of
    it stayed green, because both read their inputs through drawn edges.

    **Never use this for identity.** ``wiring_id`` hashes ``input_params``, so
    folding an override into the dict a node id is derived from would rename the
    node, orphaning its saved position, scope membership and config (the
    placement-id lookup trap). The doc's rule is explicit — node identity does
    not change when an edge is drawn — and it is why this returns a copy that
    goes to ``propagate_run_states`` and nowhere else.

    Works on both run-state passes without a flag: the wiring id is recomputed
    from each entry and then mapped through ``token_for``, which for a
    per-call-site key derives the group it belongs to and for an already-grouped
    key returns that same key's token. Under allocated node ids the second case
    is what needs the mapping rather than the identity: a grouped key's params
    are the UNION of the wirings the node has run as, so recomputing gives the
    node's STATED wiring, and only ``token_for`` knows that this is still the
    same node (``docs/claude/node-identity.md``).
    """
    if not manual_edges:
        return fn_input_params
    manual_index = manual_edge_handle_index(manual_edges)
    if not manual_index:
        return fn_input_params

    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    out: dict[FnKey, dict] = {}
    applied: dict[str, dict] = {}
    for fkey, params in fn_input_params.items():
        fn, _ = fkey
        token = token_for(
            fn,
            wiring_id(
                fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})
            ),
        )
        overrides = manual_input_overrides(
            fn,
            token,
            params,
            fn_constants.get(fkey, set()),
            manual_index,
            manual_nodes,
            hidden_edge_ids,
        )
        out[fkey] = {**params, **overrides} if overrides else params
        if overrides:
            applied[fn_node_id(fn, token)] = overrides
    if applied:
        logger.info(
            "[graph_builder] run-state propagation follows %d manual edge "
            "binding(s): %s",
            len(applied),
            applied,
        )
    return out


def outputs_with_manual_edges(
    fn_outputs: dict[FnKey, set],
    manual_edges: "list[dict] | tuple",
    manual_nodes: "dict[str, dict] | None" = None,
) -> dict[FnKey, set]:
    """``fn_outputs`` of GROUPED keys ``(fn, node token)`` with each node's
    drawn output edges folded in — **for run-state propagation only**; the
    output-side mirror of :func:`input_params_with_manual_edges`.

    A grouped node takes its outputs from its CURRENT wiring's call sites
    only. A node rewired by a run that saved nothing (scistack.log 2026-10-20: a
    PathInput swapped, every iteration raised) has no current call site, so
    its outputs were empty and the cascade never reached the variable its
    drawn edge feeds: ``load_cbrace`` red, ``CosmedData`` green. The edges
    visible on the DAG are the ground truth
    (docs/claude/archive/manual-edges-on-history-nodes.md).

    Never use this for identity: ``wiring_id`` hashes outputs.
    """
    if not manual_edges:
        return fn_outputs
    out = {k: set(v) for k, v in fn_outputs.items()}
    added: dict[str, list[str]] = {}
    for edge in manual_edges:
        parsed = parse_fn_node_id(edge.get("source") or "")
        if parsed is None or parsed not in out:
            continue
        ref = endpoint_ref(edge.get("target") or "", manual_nodes)
        if not ref.startswith("var:"):
            continue
        var = ref[len("var:") :]
        if var not in out[parsed]:
            out[parsed].add(var)
            added.setdefault(fn_node_id(*parsed), []).append(var)
    if added:
        logger.info(
            "[graph_builder] run-state propagation follows %d drawn output "
            "edge(s) no current call site records: %s",
            sum(len(v) for v in added.values()),
            added,
        )
    return out


def unproduced_output_fkeys(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    path_inputs: dict,
    manual_edges: "list[dict] | tuple",
    token_for,
    manual_nodes: "dict[str, dict] | None" = None,
) -> dict[FnKey, list[str]]:
    """``{fkey: [variable, ...]}`` — call sites whose canvas node has a DRAWN
    output edge to a variable that none of the node's call sites has ever
    recorded. **For run state only**; the output-side mirror of
    :func:`input_params_with_manual_edges`.

    Own state (``scidb.check_multiple_nodes_state``) is asked about the
    RECORDED outputs, so a node rewired to a new, empty output kept the colour
    of the output it used to write. scistack.log 2026-10-17: ``pandas.read_csv``
    stayed green with its only visible output ``Rating`` holding 0 records,
    because the hidden ``RatingsData`` it had written was complete. The edges
    visible on the DAG are the ground truth
    (docs/claude/archive/manual-edges-on-history-nodes.md), so an output the node is
    drawn to write but has never written means it has not done its work.

    Per NODE, not per call site: a node grouping several call sites (variants,
    or sub-sites split by Run claims) has done the drawn output's work when
    ANY of them recorded it — a run of the node writes every drawn output.
    *manual_edges* are the visible ones (``edge_view.effective_edges``); this
    filters nothing itself.
    """
    if not manual_edges:
        return {}
    drawn: dict[tuple[str, str], set[str]] = defaultdict(set)
    for edge in manual_edges:
        parsed = parse_fn_node_id(edge.get("source") or "")
        if parsed is None:
            continue
        ref = endpoint_ref(edge.get("target") or "", manual_nodes)
        if ref.startswith("var:"):
            drawn[(parsed[0], parsed[1])].add(ref[len("var:"):])
    if not drawn:
        return {}

    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    fkeys_by_node: dict[tuple[str, str], list[FnKey]] = defaultdict(list)
    for fkey, params in fn_input_params.items():
        fn, _ = fkey
        token = token_for(
            fn,
            wiring_id(
                fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})
            ),
        )
        fkeys_by_node[(fn, token)].append(fkey)

    out: dict[FnKey, list[str]] = {}
    for node_key, wired in drawn.items():
        fkeys = fkeys_by_node.get(node_key)
        if not fkeys:
            continue  # a never-run manual node: graph_service colours it
        recorded = set().union(*(fn_outputs.get(f, set()) for f in fkeys))
        missing = sorted(wired - recorded)
        if not missing:
            continue
        for fkey in fkeys:
            out[fkey] = missing
        logger.info(
            "[graph_builder] %s: drawn output(s) %s never recorded by its %d "
            "call site(s) (recorded %s) — run state forced red until it runs",
            fn_node_id(*node_key),
            missing,
            len(fkeys),
            sorted(recorded),
        )
    return out


def stated_wiring_claims(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    fn_constants: dict[FnKey, set],
    path_inputs: dict,
    manual_edges: "list[dict] | tuple",
    manual_nodes: "dict[str, dict] | None",
    hidden_edge_ids: "set[str] | frozenset[str]",
    current_by_node: dict,
) -> dict[tuple[str, str], list[str]]:
    """``{(fn_name, stated_wiring): [node_id, ...]}`` — rule 2 of
    ``domain.node_identity``.

    A node's **stated** wiring is its recorded bindings with the edges the
    user has DRAWN folded in: the shape a run of it would record. So this
    answers "which node, if run right now, would produce that wiring?" —
    which is how a wiring appearing in history for the first time is
    recognised as a node that already exists rather than as a new one.

    It is deliberately computed from the stated wiring and not from a repair
    applied afterwards: before the run the node states W2 (the drawn edge is
    part of what it states), the run records W2, same node. The duplicate
    never forms, and it is prevented by the thing the user controls
    (``docs/claude/node-identity.md`` §7a).

    Only nodes that ALREADY EXIST can state anything — ``current_by_node`` is
    ``{node_id: its current wiring}`` straight from ``_node_wiring``, not an
    assignment being built. That is what makes ``resolve_identities`` a single
    pass: nothing minted in a pass can claim anything in the same pass,
    because a node whose id did not exist a moment ago has no edges drawn onto
    it.

    The node's CURRENT wiring is the one its drawn edges are folded into — not
    every shape it has ever run as. A node rewired twice states one wiring,
    the one it would record if run now.

    Pure: computes, never writes. A claim whose stated wiring equals the
    recorded one is dropped, since that is the node's own key and claiming it
    would say nothing.
    """
    if not manual_edges or not current_by_node:
        return {}
    manual_index = manual_edge_handle_index(manual_edges)
    if not manual_index:
        return {}
    # A LIST per wiring, not one node: two nodes can share a current shape
    # (the §7b ambiguity), and collapsing them here would hide it from the
    # resolution that is supposed to report it.
    nodes_of_wiring: dict[str, list[str]] = {}
    for node_id, wiring in sorted(current_by_node.items()):
        nodes_of_wiring.setdefault(wiring, []).append(node_id)

    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    claims: dict[tuple[str, str], list[str]] = {}
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        recorded = wiring_id(
            fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})
        )
        prefix = f"{FN_ID_PREFIX}{fn}__"
        for node_id in nodes_of_wiring.get(recorded, ()):
            # A node id names its function: one that does not start with this
            # prefix runs something else (a wiring reused after a rename).
            if not str(node_id).startswith(prefix):
                continue
            token = str(node_id)[len(prefix) :]
            _claim_stated_wirings(
                claims,
                fn,
                token,
                node_id,
                params,
                recorded,
                fn_outputs.get(fkey, set()),
                fn_constants.get(fkey, set()),
                pi_by_fkey.get(fkey, {}),
                manual_index,
                manual_nodes,
                hidden_edge_ids,
            )
    if claims:
        logger.debug("[graph_builder] stated_wiring_claims: %s", claims)
    return claims


def _claim_stated_wirings(
    claims: dict,
    fn: str,
    token: str,
    node_id: str,
    params: dict,
    recorded: str,
    outputs,
    const_names,
    path_input_bindings: dict,
    manual_index: dict,
    manual_nodes,
    hidden_edge_ids,
) -> None:
    """One node's claims, appended to *claims* in place.

    Split out of :func:`stated_wiring_claims` so the per-node body reads as
    one thing: what does the run of THIS node, with the edges drawn on it,
    record?
    """
    overrides = manual_input_overrides(
        fn,
        token,
        params,
        const_names,
        manual_index,
        manual_nodes,
        hidden_edge_ids,
    )
    # A drawn PathInput is part of what the node states too — without it, a
    # script run through the drawn PathInput records a wiring nothing claims,
    # and it forks a node.
    pi_overrides = manual_path_input_overrides(fn, token, manual_index, manual_nodes)
    if not overrides and not pi_overrides:
        return
    from scistack_gui.domain.edge_resolver import path_input_names

    params = {p: t for p, t in params.items() if p not in pi_overrides}
    # A PathInput EachOf splits into one wiring per arm too — each arm records
    # its own name. Same one-handle-at-a-time rule as the variables below.
    pi_as_list = {p: path_input_names(n) for p, n in pi_overrides.items()}
    path_input_bindings = {
        **path_input_bindings,
        **{p: names[0] for p, names in pi_as_list.items()},
    }
    # provenance records ONE variable type per input, so an EachOf override
    # splits into ONE WIRING PER SOURCE — and the node states every one of
    # them, not just the first. Claiming only the first is how the second
    # source's run would still fork a node: the run writes both shapes and
    # only one of them is spoken for.
    as_list = {
        param: (list(sources) if isinstance(sources, list) else [sources])
        for param, sources in overrides.items()
    }
    base = {**params, **{param: s[0] for param, s in as_list.items()}}
    stated_wirings = {wiring_id(fn, base, outputs, path_input_bindings)}
    # One param varied at a time rather than the full Cartesian product: a
    # drawn edge is per handle, and the product of several EachOf handles is a
    # combinatorial claim over shapes nothing has run.
    for param, sources in as_list.items():
        for source in sources:
            stated_wirings.add(
                wiring_id(
                    fn, {**base, param: source}, outputs, path_input_bindings
                )
            )
    for param, names in pi_as_list.items():
        for name in names:
            stated_wirings.add(
                wiring_id(fn, base, outputs, {**path_input_bindings, param: name})
            )
    for stated in stated_wirings:
        if stated == recorded:
            # The node's own key. Claiming it would say nothing.
            continue
        holders = claims.setdefault((fn, stated), [])
        if str(node_id) not in holders:
            holders.append(str(node_id))


def document_stated_claims(
    manual_nodes: "dict[str, dict]",
    drawn_edges: "list[dict] | tuple",
    current_by_node: dict,
    history,
) -> dict[tuple[str, str], list[str]]:
    """``{(fn_name, wiring): [node_id, ...]}`` for stored function nodes that
    have NEVER run, by the wiring their stored edges state, restricted to
    wirings *history* holds.

    Rule 1 of ``node-identity.md`` §7a ("exactly one node states W → that
    node"), for the nodes ``stated_wiring_claims`` cannot see: that one folds
    drawn edges into a node's RECORDED wiring, so only nodes already in
    ``_node_wiring`` can state anything. A hand-placed node a SCRIPT then ran
    (same wiring, no dispatch record) used to be folded in by graduation;
    graduation is gone (canvas-as-document Stage 5), so it claims here instead
    of a third node being minted beside it.

    One wiring per arm of an EachOf (variable sources and PathInputs alike),
    since a run records one per arm. Pure.
    """
    from itertools import product

    from scistack_gui.domain.edge_resolver import path_input_arm_bindings, resolve_function_edges

    history = set(history or ())
    claims: dict[tuple[str, str], list[str]] = {}
    for node_id, meta in sorted((manual_nodes or {}).items()):
        if meta.get("type") != "functionNode" or node_id in (current_by_node or {}):
            continue
        fn = meta.get("label")
        resolved = resolve_function_edges(
            fn_node_ids={node_id},
            manual_edges=drawn_edges,
            manual_nodes=manual_nodes,
            existing_node_labels={},
        )
        if not fn or not resolved.output_types:
            continue
        variables = {p: ts for p, ts in resolved.input_type_candidates.items() if ts}
        names = sorted(variables)
        for combo in product(*(variables[p] for p in names)):
            inputs = dict(zip(names, combo, strict=True))
            for arm in path_input_arm_bindings(resolved.path_input_params):
                key = (fn, wiring_id(fn, inputs, set(resolved.output_types), arm))
                if key in history:
                    holders = claims.setdefault(key, [])
                    if node_id not in holders:
                        holders.append(node_id)
    if claims:
        logger.info("[graph_builder] never-run stored nodes state recorded wiring(s): %s", claims)
    return claims


def document_input_params(
    nodes: list[dict],
    drawn_edges: "list[dict] | tuple",
    manual_nodes: "dict[str, dict] | None",
    existing_node_labels: "dict[str, str] | None" = None,
) -> int:
    """Every function node's displayed inputs, from its STORED edges.

    plan-canvas-as-document Stage 3/5: the edges ARE the inputs. This
    replaces the overlay that patched a history node's recorded inputs with
    the edges drawn onto it (``collect_manual_input_overrides`` +
    ``overlay_manual_inputs``, deleted): there were two sources for one input,
    kept in agreement by hand. Now:

    * a handle fed by a drawn variable edge shows that variable (an EachOf
      shows its first source, as a hand-placed node always has);
    * a handle history recorded a variable on, with NO drawn edge any more
      (the user removed it), shows ``""`` (unwired), not the stale type;
    * PathInput- and Parameter-fed handles are left as built.

    ``input_params`` stays ``{param: str}`` (every frontend consumer types it
    that way). Run on bare ids, before scope resolution. Returns the number of
    nodes whose inputs changed; one DEBUG line per such node.
    """
    from scistack_gui.domain.edge_resolver import resolve_function_edges

    manual_nodes = manual_nodes or {}
    labels = existing_node_labels or {n["id"]: n["data"].get("label") for n in nodes}
    changed = 0
    for node in nodes:
        if node.get("type") != "functionNode":
            continue
        data = node["data"]
        before = dict(data.get("input_params") or {})
        resolved = resolve_function_edges(
            fn_node_ids={node["id"]},
            manual_edges=drawn_edges,
            manual_nodes=manual_nodes,
            existing_node_labels=labels,
        )
        drawn = {p: ts[0] for p, ts in resolved.input_type_candidates.items() if ts}
        not_variables = (
            set(resolved.path_input_params)
            | set(resolved.parameter_params)
            | set(data.get("constant_params") or [])
        )
        after = dict(before)
        for param, value in before.items():
            if param in drawn or param in not_variables:
                continue
            if isinstance(value, str) and value and _parse_path_input_spec(value) is None:
                after[param] = ""
        after.update(drawn)
        if after != before:
            data["input_params"] = after
            changed += 1
            logger.debug(
                "[graph_builder] %s inputs from its stored edges: %s (was %s)",
                node["id"],
                after,
                before,
            )
    return changed


def hidden_wirings(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    fn_constants: dict[FnKey, set],
    path_inputs: dict[str, dict],
    hidden_edge_ids: set[str],
    token_for,
    manual_edges: "list[dict] | tuple" = (),
    manual_nodes: "dict[str, dict] | None" = None,
    *,
    is_current,
    fn_parameter_names: "dict | None" = None,
    hidden_edge_ids_of=None,
    open_arguments=None,
) -> set[tuple[str, str]]:
    """(fn_name, node token) pairs with at least one hidden inbound edge that
    is NOT currently covered by a manual reconnect.

    *open_arguments(node_id)*, when given, names the arguments a submodule
    input port feeds that has nothing connected on the parent
    (``EdgeView.open_arguments``, owned by ``ports.Wiring.open_inputs``). Such
    an argument is covered: the step traces back to an input port, so it is
    connected on its own canvas (GitHub #27, user decision 2026-11-19). The
    open port is the placement's problem, badged on the parent
    (``scope_service.build_pipeline_nodes``), and a run still refuses it
    (``execution_service._wiring_blocker``).

    *hidden_edge_ids_of(node_id)*, when given, is the set each node is judged
    by (``EdgeView.hidden_edge_ids_of_node``: its own canvas's hides), in place
    of the one *hidden_edge_ids* for every node. With one set, a node's colour
    depended on which canvas asked (docs/claude/visibility-model.md).

    The second element is the NODE TOKEN, not the wiring — the two coincide
    unless the node was rewired and run (``identity_token`` /
    ``docs/claude/node-identity.md``). It has to be the token, because both
    things compared here are keyed by the node id: the reconstructed edge ids
    (``build_edges`` builds them from the post-grouping node id) and the
    manual-edge index (keyed by each edge's ``target``).

    Reconstructs each call site's candidate inbound edge ids the same way
    build_edges does (without needing edges to already exist) and checks
    them against ``hidden_edge_ids``. Works on the PRE-GROUPING agg (raw
    per-call-site FnKeys) — every call site sharing a wiring recomputes
    the same wiring_id, so the result is correct regardless of grouping.

    A hidden inbound edge only keeps its wiring "disconnected" if the
    target_handle it fed still has no manual edge wired onto it — the user
    reconnecting a DIFFERENT variable to the same handle (not the same
    source, which layout_service.put_edge already auto-unhides) must clear
    the disconnected state too. A wiring with MULTIPLE hidden handles stays
    disconnected until every one of them is covered (partial reconnection
    doesn't make it runnable) — see manual_edge_handle_index.
    """
    if not hidden_edge_ids and hidden_edge_ids_of is None:
        return set()
    from scistack_gui.domain.edge_view import removed_argument

    manual_index = manual_edge_handle_index(manual_edges)
    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    result: set[tuple[str, str]] = set()
    port_cleared: list[tuple[str, str, str]] = []
    signatures: dict = {}

    def _port_fed(fn: str, wid: str, handle: str) -> bool:
        if open_arguments is None:
            return False
        fed = handle_name(handle) in open_arguments(fn_node_id(fn, wid))
        if fed:
            port_cleared.append((fn, wid, handle))
        return fed

    # Only a node's CURRENT wiring can disconnect it. The result is keyed by
    # node TOKEN and wiring_disconnected_fkeys maps it back to every call site
    # of the node, so a hidden edge that only a rewired-away (history) wiring
    # names used to turn the whole node red, current call sites included.
    # `is_current` is the identity plan's answer, the same rule the node's
    # handles and edges follow (group_call_sites_by_wiring). Required, so no
    # caller can quietly check history.
    skipped_history: list[tuple[str, str]] = []
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        wiring = wiring_id(
            fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})
        )
        if not is_current(fn, wiring):
            skipped_history.append((fn, wiring))
            continue
        wid = token_for(fn, wiring)
        handle_map = inbound_edge_candidates_by_handle(
            fn,
            wid,
            params,
            const_names=fn_constants.get(fkey, set()),
            parameter_names=(fn_parameter_names or {}).get(fkey),
        )
        hidden_here = (
            hidden_edge_ids_of(fn_node_id(fn, wid))
            if hidden_edge_ids_of is not None
            else hidden_edge_ids
        )
        hidden_handles = {h for cid_, h in handle_map.items() if cid_ in hidden_here}
        # A hidden edge on an argument the function no longer takes
        # disconnects nothing: there is no input left to reconnect. The run
        # already judged it so (execution_service.document_disconnected_ports,
        # the same edge_view.removed_argument); until 2026-12-13 the canvas
        # did not, so loadGaitRiteOneFile stayed "input not connected" on a
        # removed `colName` whatever the user drew onto it.
        gone = {
            h for h in hidden_handles
            if removed_argument(
                fn_node_id(fn, wid), handle_name(h), manual_nodes or {}, signatures
            ) is not None
        }
        if gone:
            hidden_handles -= gone
            logger.info(
                "[graph_builder] wiring (%s, %s): hidden edge(s) on %s ignored for "
                "the disconnected check: no longer argument(s) of its function "
                "(now %s)",
                fn,
                wid,
                sorted(gone),
                [a.name for a in signatures.get(fn) or [] if not a.private],
            )
        if not hidden_handles:
            continue
        uncovered = [
            h for h in hidden_handles
            if (fn, wid, h) not in manual_index and not _port_fed(fn, wid, h)
        ]
        if uncovered:
            result.add((fn, wid))
            logger.info(
                "[graph_builder] wiring (%s, %s) disconnected: %s hidden, no line "
                "drawn in its place and no input port feeding it",
                fn,
                wid,
                sorted(uncovered),
            )
        else:
            logger.info(
                "[graph_builder] wiring (%s, %s) reconnected via manual edge(s) "
                "covering %s — clearing disconnected state",
                fn,
                wid,
                sorted(hidden_handles),
            )
    for pi_name, pi in path_inputs.items():
        for fkey, param_name in pi["functions"]:
            fn, _cid = fkey
            wiring = wiring_id(
                fn,
                fn_input_params.get(fkey, {}),
                fn_outputs.get(fkey, set()),
                pi_by_fkey.get(fkey, {}),
            )
            if not is_current(fn, wiring):
                continue
            wid = token_for(fn, wiring)
            handle = in_handle(param_name)
            pi_edge = connection_id(
                path_input_node_id(pi_name), fn_node_id(fn, wid), in_handle(param_name)
            )
            # Judged by the node's OWN canvas's hides, as the branch above is
            # (fa55b45b left this one on the asking canvas's set).
            hidden_here = (
                hidden_edge_ids_of(fn_node_id(fn, wid))
                if hidden_edge_ids_of is not None
                else hidden_edge_ids
            )
            if pi_edge not in hidden_here:
                continue
            if removed_argument(
                fn_node_id(fn, wid), param_name, manual_nodes or {}, signatures
            ) is not None:
                logger.info(
                    "[graph_builder] wiring (%s, %s): hidden pathInput '%s' line "
                    "into %s ignored for the disconnected check: no longer an "
                    "argument of its function",
                    fn,
                    wid,
                    pi_name,
                    handle,
                )
                continue
            if (fn, wid, handle) in manual_index or _port_fed(fn, wid, handle):
                logger.info(
                    "[graph_builder] wiring (%s, %s) pathInput '%s' reconnected via "
                    "manual edge or input port — clearing disconnected state",
                    fn,
                    wid,
                    param_name,
                )
                continue
            result.add((fn, wid))
            logger.info(
                "[graph_builder] wiring (%s, %s) disconnected: pathInput '%s' line "
                "into %s hidden, nothing drawn in its place",
                fn,
                wid,
                pi_name,
                handle,
            )
    if skipped_history:
        logger.debug(
            "[graph_builder] hidden_wirings: %d history wiring(s) not checked "
            "(not their node's current shape): %s",
            len(set(skipped_history)),
            sorted(set(skipped_history)),
        )
    if port_cleared:
        logger.info(
            "[graph_builder] hidden_wirings: %d hidden input(s) count as connected, "
            "fed by a submodule input port with nothing connected outside "
            "(the placement is badged instead): %s",
            len(set(port_cleared)),
            sorted(set(port_cleared)),
        )
    if result:
        logger.info("[graph_builder] hidden_wirings: %s", sorted(result))
    return result


def superseded_fkeys(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    path_inputs: dict[str, dict],
    *,
    token_for,
    is_current,
) -> set[FnKey]:
    """The PRE-GROUPING call sites of a wiring their node no longer has, where
    the node has run as its current one.

    Left out of the state cascade like a hidden node's: a node is judged by
    what it runs now. Before, inputs rewired away from could hold a node, its
    output variables and every step after them red, with nothing on the canvas
    to say why.

    A node with ONLY older wirings keeps them: they are all that is known of
    it, and it would otherwise have no state, which draws as up to date.
    """
    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    old: dict[tuple[str, str], set[FnKey]] = defaultdict(set)
    ran_as_current: set[tuple[str, str]] = set()
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        wid = wiring_id(
            fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})
        )
        node = (fn, token_for(fn, wid))
        if is_current(fn, wid):
            ran_as_current.add(node)
        else:
            old[node].add(fkey)
    result = {f for node in ran_as_current for f in old.get(node, ())}
    if result:
        logger.info(
            "[graph_builder] superseded_fkeys: %d call site(s) of a wiring their "
            "node no longer has are left out of the state cascade: %s",
            len(result),
            sorted(result),
        )
    return result


def hidden_fn_fkeys(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    path_inputs: dict[str, dict],
    hidden_ids: "set[str] | frozenset[str]",
    token_for,
) -> set[FnKey]:
    """The PRE-GROUPING call sites whose canvas node the user hid.

    Run states are computed on ungrouped call sites, before
    :func:`filter_hidden` runs (which works on grouped keys), so without this a
    hidden node stayed in the state cascade: invisible on the canvas, yet still
    a producer of its output variables. A variable takes its WORST producer's
    state, so a hidden, disconnected phantom node held ``DemographicsTable`` red
    after the visible node had re-run it green (2026-10-01; the phantom
    ``fn__pandas.read_csv__4b9cac03f80c4fc1`` was hidden twice).

    The node token is derived exactly as :func:`hidden_wirings` derives it
    (``token_for(fn, wiring_id(...))``), so a call site maps to the same node
    id here as everywhere else.
    """
    hidden_tokens: set[tuple[str, str]] = set()
    for nid in hidden_ids or ():
        for candidate in (nid, strip_placement(nid)):
            parsed = parse_fn_node_id(candidate)
            if parsed is not None:
                hidden_tokens.add(parsed)
    if not hidden_tokens:
        return set()
    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    result: set[FnKey] = set()
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        wid = token_for(
            fn,
            wiring_id(fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})),
        )
        if (fn, wid) in hidden_tokens:
            result.add(fkey)
    if result:
        logger.info(
            "[graph_builder] hidden_fn_fkeys: %d call site(s) belong to hidden node(s) "
            "and are left out of the state cascade: %s",
            len(result),
            sorted(result),
        )
    return result


def wiring_disconnected_fkeys(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    wirings: set[tuple[str, str]],
    path_inputs: dict[str, dict],
    token_for,
) -> set[FnKey]:
    """Map a (fn_name, node token) set back to raw pre-grouping call-site
    FnKeys — for feeding domain.run_state.propagate_run_states, which
    still operates per real call site at the point it runs.

    ``token_for`` must be the SAME one ``hidden_wirings`` was given, or the
    two sides of the comparison are keyed differently and every call site
    reads as connected.
    """
    if not wirings:
        return set()
    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    result: set[FnKey] = set()
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        wid = token_for(
            fn,
            wiring_id(fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})),
        )
        if (fn, wid) in wirings:
            result.add(fkey)
    return result


def wirings_downstream_of(
    fn_input_params: dict[FnKey, dict],
    fn_outputs: dict[FnKey, set],
    seed_wirings: set[tuple[str, str]],
    path_inputs: dict[str, dict],
    token_for,
) -> set[tuple[str, str]]:
    """Every wiring that transitively consumes a seed wiring's output —
    used to report which OTHER functions become un-runnable as a
    consequence of a disconnected wiring (starved of an input) without
    being directly disconnected themselves. Returns only the downstream
    wirings, never the seeds (callers already have those)."""
    if not seed_wirings:
        return set()
    pi_by_fkey = path_input_bindings_by_fkey(path_inputs)
    wiring_outputs: dict[tuple[str, str], set] = {}
    wiring_inputs: dict[tuple[str, str], set] = {}
    for fkey, params in fn_input_params.items():
        fn, _cid = fkey
        wid = token_for(
            fn,
            wiring_id(fn, params, fn_outputs.get(fkey, set()), pi_by_fkey.get(fkey, {})),
        )
        wiring_inputs.setdefault((fn, wid), set()).update(params.values())
        wiring_outputs.setdefault((fn, wid), set()).update(fn_outputs.get(fkey, set()))

    affected = set(seed_wirings)
    frontier = set(seed_wirings)
    while frontier:
        produced: set = set()
        for w in frontier:
            produced |= wiring_outputs.get(w, set())
        next_frontier = set()
        for w, inputs in wiring_inputs.items():
            if w in affected:
                continue
            if inputs & produced:
                affected.add(w)
                next_frontier.add(w)
        frontier = next_frontier
    return affected - seed_wirings


# ---------------------------------------------------------------------------
# Cycle detection
# ---------------------------------------------------------------------------


def find_cycle(
    edges: list[dict], new_source: str, new_target: str
) -> list[str] | None:
    """Would adding an edge new_source -> new_target close a cycle?

    ``edges`` is the FULL current graph for one scope (DB-derived + manual,
    as returned by services.pipeline_service.get_pipeline_graph) — checking
    manual edges alone would miss a cycle closed through existing
    DB-derived data-lineage edges. A self-loop (new_source == new_target)
    is always a cycle.

    Returns the cycle path new_source -> new_target -> ... -> new_source if
    adding the edge would create one, else None.
    """
    if new_source == new_target:
        return [new_source, new_target]

    adjacency: dict[str, list[str]] = defaultdict(list)
    for e in edges:
        adjacency[e["source"]].append(e["target"])

    # BFS forward from new_target: if new_source is reachable, the new edge
    # would close a loop back to itself.
    parent: dict[str, str] = {}
    frontier = deque([new_target])
    seen = {new_target}
    while frontier:
        current = frontier.popleft()
        if current == new_source:
            path = [current]
            while current != new_target:
                current = parent[current]
                path.append(current)
            path.reverse()
            return [new_source] + path
        for nxt in adjacency[current]:
            if nxt not in seen:
                seen.add(nxt)
                parent[nxt] = current
                frontier.append(nxt)
    return None


#: Every key FunctionSettingsPanel.updateNodeData persists. Rehydration has to
#: cover the same set the panel writes, or a setting saves successfully and
#: comes back missing -- which reads to the user as "it didn't save".
_SAVED_CONFIG_KEYS = (
    "schemaSelection",
    "schemaLevel",
    "whereFilters",
    "runOptions",
    # Per-parameter column picks — {param: {"columns": [...], "iterate": bool}}.
    # See docs/claude/column-selection.md §From the GUI. Omitting a key the
    # panel writes is the 2026-09-14 snap-back bug in miniature: it saves
    # fine, is never read back, and the control visibly reverts on the next
    # dag_updated refetch.
    "columnSelections",
    # Parameters that receive the current for_columns column name (deferred
    # ColName()) — a list of names. See domain/colname_inputs.py.
    "colNameInputs",
    # Parameters that receive an output path (PathOutput) — {param: template}.
    # See domain/pathoutput_inputs.py.
    "pathOutputs",
    # Each output path's NAME (the figure's identity) — {param: name}.
    "pathOutputNames",
    # Each output path's file types — {param: ["png", "svg"]}.
    "pathOutputFormats",
    # Optional arguments the user revealed with "+ argument" (a list of
    # names); port_visibility draws them even while nothing feeds them.
    "shownArguments",
    # Python output ports declared on the node (a list of names, in return
    # order); domain.output_order.declared_python_ports reads them.
    "outputPorts",
)


def where_chips(rows) -> list[dict]:
    """One chip per filled filter row: its text (scidb's `filter_label`, the
    one spelling) and the variable / column it names. The frontend draws
    these and never words a filter itself (docs/claude/where-in-gui.md).
    A half-filled row is a chip saying so rather than a missing one."""
    from scidb.model.filters import filter_label, is_blank_filter_dict

    chips = []
    for index, row in enumerate(rows if isinstance(rows, list) else []):
        if is_blank_filter_dict(row):
            continue
        try:
            text = filter_label(row)
        except ValueError as error:
            logger.warning("[where] chip for row %d: %s", index, error)
            text = f"{row.get('variable') or '?'} (incomplete)"
        chips.append(
            {
                "index": index,
                "text": text,
                "variable": str(row.get("variable") or ""),
                "column": str(row.get("column") or "") or None,
            }
        )
    return chips


def _apply_saved_config(node_data: dict, config: dict | None) -> None:
    """Copy a node's saved settings onto its React Flow ``data``."""
    if not config:
        return
    for key in _SAVED_CONFIG_KEYS:
        if key in config:
            node_data[key] = config[key]
    if "whereFilters" in config:
        node_data["whereChips"] = where_chips(config["whereFilters"])


def config_orphans(
    nodes: list[dict], node_configs: dict[str, dict] | None
) -> tuple[list[str], list[str]]:
    """Saved node configs that match no node in the resolved graph.

    Returns ``(orphans, stale_fresh)``. ``orphans`` match no node by exact or
    bare id: usually a node in another tab or a wiring no longer drawn.
    ``stale_fresh`` is the subset whose bare id is a FRESH node's id
    (``fn__{fn}__{suffix}`` with a suffix that is not a call id): before
    2026-09-15 graduation left a fresh node's config behind
    (``pipeline_store.migrate_node_config`` moves it now), so these are
    settings from an older session that no node will read again.

    The one owner of both lists: ``apply_placement_configs`` logs them and
    ``stale_settings_warning`` shows the stale ones to the user.
    """
    if not node_configs:
        return [], []
    graph_ids = {n["id"] for n in nodes}
    bare_ids = {strip_placement(nid) for nid in graph_ids}
    orphans = sorted(
        nid
        for nid in node_configs
        if nid not in graph_ids and strip_placement(nid) not in bare_ids
    )
    stale_fresh = [
        nid
        for nid in orphans
        if strip_placement(nid).startswith(FN_ID_PREFIX)
        and parse_fn_node_id(nid) is None
        and strip_placement(nid).count("__") >= 2
    ]
    return orphans, stale_fresh


def stale_settings_warning(stale_fresh: list[str]) -> dict | None:
    """The canvas warning for settings from an older session (one entry in
    get_pipeline's ``warnings``, the popup channel). None when there are none."""
    if not stale_fresh:
        return None
    fns = sorted({strip_placement(nid).split("__")[1] for nid in stale_fresh})
    n = len(stale_fresh)
    return {
        "kind": "stale_settings",
        "signature": "stale_settings:" + ",".join(stale_fresh),
        "function_name": fns[0] if len(fns) == 1 else None,
        "message": (
            f"{n} saved node setting{'s' if n != 1 else ''} from an older session "
            f"no longer appl{'y' if n != 1 else 'ies'} to any node "
            f"({', '.join(fns)}). Re-apply {'them' if n != 1 else 'it'} on the "
            f"{'node' if len(fns) == 1 else 'nodes'} in the canvas: the run "
            "options, schema level or column choices there are what runs now."
        ),
    }


def apply_placement_configs(
    nodes: list[dict], node_configs: dict[str, dict] | None
) -> int:
    """Rehydrate config saved under a node's FINAL (scope-resolved) id.

    ``build_function_nodes`` runs before ``scope_filter.resolve_scope_view``
    and so can only look a config up by the bare canonical id
    (``fn__{fn}__{cid}``). But the id the frontend saves under -- and the id
    ``execution_service._scope_function_node_ids`` runs under -- is the
    placement-qualified one (``fn__{fn}__{cid}::{scope}``) whenever the node
    has a qualified placement. Without this pass, a setting saved for such a
    node is written fine and simply never read back: every ``dag_updated``
    refetch hands the canvas a node with no ``schemaLevel``/``runOptions``
    and the checkbox visibly snaps back (2026-09-14, loadGaitRiteOneFile).

    Call it AFTER scope resolution, on the resolved node list. The
    per-placement config overrides whatever the bare-id pass already put on
    ``data``; a node without a qualified config keeps the bare-id result.
    Returns the number of nodes a qualified config was applied to.

    Also warns about ORPHAN configs -- rows whose node id matches no node in
    the resolved graph -- because that is exactly the signature of a fourth
    id shape nobody thought of, and in the 2026-09-14 case a single WARN
    here would have named the mismatch directly in scistack.log instead of it
    hiding behind a "checkbox flickers" report.
    See docs/claude/placement-qualified-ids.md.
    """
    if not node_configs:
        return 0
    applied = 0
    for n in nodes:
        if n.get("type") != "functionNode":
            continue
        if parse_placement_id(n["id"]) is None:
            continue  # bare id: build_function_nodes already looked it up
        cfg = node_configs.get(n["id"])
        if cfg:
            _apply_saved_config(n["data"], cfg)
            applied += 1
            logger.debug(
                "[graph_builder] applied placement-qualified config for %s: keys=%s",
                n["id"],
                sorted(cfg),
            )
    orphans, stale_fresh = config_orphans(nodes, node_configs)
    if stale_fresh:
        # The user sees these too: graph_service turns them into a canvas
        # warning (stale_settings_warning). Settings from an older session
        # that no node will ever read again.
        logger.info(
            "[graph_builder] %d saved node setting(s) from an older session no "
            "longer apply to any node: %s -- re-apply them on the graduated node",
            len(stale_fresh),
            stale_fresh,
        )
    rest = [nid for nid in orphans if nid not in stale_fresh]
    if rest:
        # Usually normal: a node in another tab, or a wiring no longer drawn.
        # DEBUG, not WARN: it fired on every build (19x in the 2026-12-18 log)
        # and said nothing the user could act on. Still in scistack-debug.log,
        # where an unexpected id shape (2026-09-14) would show up.
        logger.debug(
            "[graph_builder] %d saved node config(s) match no node in the "
            "resolved graph (by exact or bare id): %s",
            len(rest),
            rest,
        )
    return applied


def build_manual_node(
    node_id: str,
    meta: dict,
    manual_fn_state: str | None,
    resolved_input_params: dict[str, str] | None,
    resolved_output_types: list[str] | None,
    matlab_functions: set[str],
    node_config: dict | None = None,
) -> dict:
    """Build a single manual node dict.

    Args:
        node_id: The manual node ID.
        meta: {"type": ..., "label": ..., "config": ...} from pipeline_store.
        manual_fn_state: Pre-computed run state for function nodes (or None).
        resolved_input_params: Pre-resolved {param: var_type} for function nodes.
        resolved_output_types: Pre-resolved output types for function nodes.
        matlab_functions: Set of MATLAB function names.
        node_config: This node's entry from the _node_config table, if any.
            Takes precedence over the legacy ``meta["config"]`` column.
    """
    fn_label = meta["label"]
    extra: dict = {}

    if meta["type"] == "variableNode":
        extra = {"total_records": 0, "run_state": "red"}
    elif meta["type"] == "parameterNode":
        # Built here only when nothing declares it and no run used it
        # (build_parameter_nodes draws every other one).
        extra = {"values": [], "not_declared": True}
    elif meta["type"] == "pathInputNode":
        extra = {"template": "", "root_folder": None, "aliases": {}, "key_regex": {}, "alternate_templates": []}
    elif meta["type"] == "mergeNode":
        from scifor.merge import MERGE_HOWS

        from scistack_gui.domain.edge_resolver import merge_unreproducible_slots

        cfg = node_config or meta.get("config") or {}
        extra = {
            "how": cfg.get("mergeHow") or "exact",
            "constituents": [],
            "inputs": dict(cfg.get("mergeInputs") or {}),
            "unreproducible": merge_unreproducible_slots(cfg.get("mergeInputs")),
            "conflict": False,
            "hows": list(MERGE_HOWS),
        }
    elif meta["type"] == "glueNode":
        # A glue node is a functionNode VARIANT: same in__{param} / out__
        # handle contract, so edges resolve with no new branch. What it does
        # NOT have is a run state — it is transient by construction, so a
        # badge would describe nothing and a red one would be a lie (D5).
        # No mode field: the GUI cannot set GlueSpec.whole_table, so every GUI
        # glue runs per iteration (the GlueSpec default), and a field here
        # would only restate that default in a second place.
        extra = {
            "input_params": resolved_input_params or {},
            "output_types": [],
        }
        if fn_label in matlab_functions:
            extra["language"] = "matlab"
    elif meta["type"] == "functionNode":
        extra = {
            "input_params": resolved_input_params or {},
            "output_types": list(resolved_output_types or []),
            "constant_params": [],
            "run_state": manual_fn_state or "red",
        }
        if fn_label in matlab_functions:
            extra["language"] = "matlab"

    node_data: dict = {"label": fn_label, **extra}
    if meta["type"] == "functionNode":
        # _node_config is where the panel writes now; meta["config"] is the
        # legacy _pipeline_nodes column, kept as the fallback so settings saved
        # before the split survive. See docs/claude/gui-run-options-flow.md.
        _apply_saved_config(node_data, node_config or meta.get("config"))

    return {
        "id": node_id,
        "type": meta["type"],
        "position": {"x": 0, "y": 0},
        "data": node_data,
    }


def merge_manual_nodes(
    existing_nodes: list[dict],
    manual_nodes: dict[str, dict],
    saved_positions: dict[str, dict],
) -> tuple[list[str], list[GraduationAction]]:
    """Determine which manual nodes to add and which entity boxes to fold.

    **Entity folding only** (since 2026-10-22, plan-canvas-as-document Stage
    5): a hand-placed variable, Parameter or PathInput box folds into the one
    canonical node of that entity, because edges, hides and runs name an
    entity by type or name (``endpoint_ref``), so two boxes of one entity
    could not mean two things (user decision D3: keep today's folding).
    Function nodes are always added as themselves; they used to graduate onto
    a same-named history node, which swapped their id.

    An entity box folds when there is exactly one existing node with the same
    (type, label).

    Folding targets the manual node's OWN placement
    (``placement_id(canonical_id, meta["pipeline_id"])``), not the bare
    canonical id — this is what lets two manual nodes with the same label
    in DIFFERENT scopes (e.g. a duplicated pipeline re-running identical,
    unedited wiring) graduate independently instead of racing for one
    shared slot and stealing it from each other (the root cause fixed by
    this rework — see plan-placement-qualified-node-ids.md).

    Returns:
        Tuple of:
        - List of manual node IDs that should be added to the graph.
        - List of GraduationAction objects (side-effects for the service layer).
    """
    logger.info(
        "[graph_builder] merge_manual_nodes: processing %d manual node(s) against %d existing node(s)",
        len(manual_nodes),
        len(existing_nodes),
    )

    existing_ids = {n["id"] for n in existing_nodes}
    db_nodes_by_label: dict[tuple, list[str]] = {}
    for n in existing_nodes:
        key = (n["type"], n["data"]["label"])
        db_nodes_by_label.setdefault(key, []).append(n["id"])

    to_add: list[str] = []
    graduations: list[GraduationAction] = []

    for node_id, meta in manual_nodes.items():
        if node_id in existing_ids:
            continue
        if meta["type"] not in ENTITY_NODE_TYPES:
            # Function (and glue) nodes never graduate (plan-canvas-as-document
            # Stage 5). A hand-placed function node is its own step: a run
            # claims its wiring at dispatch, so the node that ran IS the
            # history node, with the same id, and there is no twin to fold
            # into. The id swap graduation used to do is where node config
            # was orphaned (D-2026-09-22-4).
            to_add.append(node_id)
            continue
        key = (meta["type"], meta["label"])
        candidates = db_nodes_by_label.get(key, [])
        if len(candidates) == 1:
            canonical_id = candidates[0]
            target_id = placement_id(
                canonical_id, meta.get("pipeline_id") or ROOT_SCOPE
            )
            if target_id not in saved_positions:
                graduations.append(
                    GraduationAction(old_id=node_id, new_id=target_id)
                )
                continue
            if meta["type"] in ENTITY_NODE_TYPES:
                # The twin is already positioned in this scope, often by a stale
                # earlier placement (2026-10-01: a 09-30 node's position blocked
                # `GaitRiteLoaded_UA` forever and both nodes stayed drawn).
                # Graduate anyway, keeping the hand-placed node's position:
                # the user just placed and wired it (user decision).
                logger.info(
                    "[graph_builder] merge_manual_nodes: graduating %s onto the "
                    "already-placed %s, keeping the hand-placed position (the "
                    "target's saved position is replaced)",
                    node_id,
                    target_id,
                )
                graduations.append(
                    GraduationAction(
                        old_id=node_id, new_id=target_id, take_old_position=True
                    )
                )
                continue
            # INFO, not DEBUG (2026-10-01): this branch leaves a hand-placed
            # node BESIDE its DB-derived twin on the canvas, and "why is there
            # a duplicate node" had no answer in scistack.log.
            logger.info(
                "[graph_builder] merge_manual_nodes: NOT graduating %s into %s — "
                "the target already has a saved position, so both stay on the "
                "canvas (a duplicate %r node)",
                node_id,
                target_id,
                meta["label"],
            )
        elif len(candidates) > 1:
            logger.info(
                "[graph_builder] merge_manual_nodes: NOT graduating %s — %d DB nodes "
                "share label %r %s; it stays a separate manual node",
                node_id,
                len(candidates),
                meta["label"],
                sorted(candidates),
            )
        to_add.append(node_id)

    logger.info(
        "[graph_builder] merge_manual_nodes complete: %d to add, %d to graduate",
        len(to_add),
        len(graduations),
    )
    if graduations:
        logger.debug(
            "[graph_builder] graduations: %s",
            [(g.old_id, g.new_id) for g in graduations],
        )
    return to_add, graduations


# ---------------------------------------------------------------------------
# Intent the last run did not use
# ---------------------------------------------------------------------------

#: Why a stated selection is not what the data reflects.
UNUSED_SCRIPT_RUN = "script_run"  # the last run read source only (rule 3)
UNUSED_CHANGED_SINCE = "changed_since"  # stated after the last run, not yet run
UNUSED_NEVER_RUN = "never_run"  # no run recorded for this function at all


def mark_output_groups(nodes: list[dict]) -> int:
    """Attach ``outputGroups`` to each function node whose for_columns
    selection uses column groups: ``{output_type: [{"name", "columns"}]}``,
    what each output handle's tooltip lists. Split: each output gets the one
    group paired with it; combine: the one output gets every group.

    The pairing is ``column_selection.plan_groups``' (scifor's rule, the
    node's ``output_types`` in handle order), the same answer the Inputs
    picker shows and a run uses. A selection that cannot run, or no
    for_columns at all, attaches nothing. Pure: no I/O. Returns the number of
    nodes marked.
    """
    from scistack_gui.domain.column_selection import plan_groups

    marked = 0
    for n in nodes:
        if n.get("type") != "functionNode":
            continue
        data = n.get("data") or {}
        outputs = list(data.get("output_types") or [])
        for raw in (data.get("columnSelections") or {}).values():
            plan = plan_groups(raw, outputs)
            if not plan["ok"] or not plan["groups"]:
                continue
            if plan["mode"] == "split":
                groups = {g["name"]: [g] for g in plan["groups"]}
            elif outputs:
                groups = {outputs[0]: plan["groups"]}
            else:
                continue
            data["outputGroups"] = groups
            marked += 1
            break
    return marked


def mark_unreflected_run_options(nodes: list[dict]) -> int:
    """Stamp ``unreflectedRunOptions`` on function nodes whose stored
    ``distribute`` / ``as_table`` differ from what their most recently saved
    LIVE run used.

    The node's options are intent (``_node_config``); a recorded row is fact.
    They may differ on purpose (the option was changed and not run yet, or a
    script ran with its own). Status then reads the node as not run, with
    nothing saying why: the same silence :func:`mark_unused_intent` removes
    for column selections (2026-12-17, docs/claude/live-vs-history.md).

    Per NODE, from its own variant rows, never per function name: two nodes
    of one function may state different options (pandas.read_excel per sheet).
    Only live rows are on a node, so a cleared node is never marked.

    ``unreflectedRunOptions`` is ``{option: {"stated", "recorded"}}``.
    ``True`` (every input / the default target) agrees with any recorded
    non-empty value: it names no specific one to disagree with.
    Pure: no I/O. Returns the number of nodes marked.
    """
    from scidb.run.foreach_config import RunOptions
    from scifor.distribute import distribute_option

    marked = 0
    for n in nodes:
        if n.get("type") != "functionNode":
            continue
        data = n.get("data") or {}
        recorded_rows = [
            r for r in data.get("variants") or [] if not r.get("staged") and r.get("last_saved")
        ]
        if not recorded_rows:
            continue
        last = max(recorded_rows, key=lambda r: str(r["last_saved"]))
        stated = RunOptions.from_config(data.get("runOptions"))
        differs: dict = {}

        stated_dist = distribute_option(stated.distribute)
        recorded_dist = distribute_option(last.get("distribute"))
        if stated_dist != recorded_dist and not (stated_dist is True and recorded_dist):
            differs["distribute"] = {"stated": stated_dist, "recorded": recorded_dist}

        recorded_table = sorted(last.get("as_table") or [])
        stated_table = stated.as_table
        if stated_table is True:
            table_differs = not recorded_table
        else:
            table_differs = sorted(stated_table or []) != recorded_table
        if table_differs:
            differs["as_table"] = {
                "stated": stated_table if stated_table is True else sorted(stated_table or []),
                "recorded": recorded_table,
            }

        if differs:
            data["unreflectedRunOptions"] = differs
            marked += 1
            logger.info(
                "[graph_builder] %s: stored run options not reflected by its last "
                "saved run (call %s, saved %s): %s",
                n["id"],
                last.get("call_id"),
                last.get("last_saved"),
                "; ".join(
                    f"{k}: stated {d['stated']!r}, recorded {d['recorded']!r}"
                    for k, d in differs.items()
                ),
            )
    return marked


def mark_unused_intent(nodes: list[dict], latest_runs: dict) -> int:
    """Stamp ``unusedIntent`` on function nodes whose saved column selection
    is not what their most recent run actually bound.

    Decision A (``docs/claude/intent-and-fact.md`` §7): a script run ignores
    GUI intent. The canvas can therefore show a statement the last run never
    used, and that must not be silent — a chip describing a selection the
    data does not reflect is this whole model's bug class wearing a
    different hat. *latest_runs* is ``provenance_query.latest_runs``:
    ``{fn_name: {"origin", "selectors", ...}}``, batched by function so a
    render asks once.

    ``unusedIntent`` is ``{param: {"stated", "recorded", "origin", "reason"}}``
    — the two facts and why they differ, in the same spirit as the
    ``[selector-dropped]`` log line. Nothing is marked for a run older than
    the ``origin`` column (``origin`` is ``None``): "unknown" must never be
    reported as "ignored".

    Pure: no I/O. Returns the number of nodes marked.
    """
    from scidb.provenance.intent import ORIGIN_SCRIPT, normalize_columns, same_columns

    marked = 0
    for n in nodes:
        if n.get("type") != "functionNode":
            continue
        selections = (n.get("data") or {}).get("columnSelections") or {}
        if not selections:
            continue
        fn_name = n["data"].get("label")
        last = latest_runs.get(fn_name)
        unused: dict = {}
        for param, raw in selections.items():
            stated = normalize_columns(raw)
            if stated is None:
                continue
            if last is None:
                unused[param] = {
                    "stated": stated,
                    "recorded": None,
                    "origin": None,
                    "reason": UNUSED_NEVER_RUN,
                }
                continue
            recorded = (last.get("selectors") or {}).get(param)
            if same_columns(stated, recorded):
                continue
            origin = last.get("origin")
            if origin is None:
                continue  # older than the column: unknown, not ignored
            unused[param] = {
                "stated": stated,
                "recorded": recorded,
                "origin": origin,
                "reason": UNUSED_SCRIPT_RUN
                if origin == ORIGIN_SCRIPT
                else UNUSED_CHANGED_SINCE,
            }
        if unused:
            n["data"]["unusedIntent"] = unused
            marked += 1
            logger.info(
                "[graph_builder] %s: saved column selection not reflected by its "
                "last run — %s",
                n["id"],
                "; ".join(
                    f"{p}: stated {u['stated']}, last run ({u['origin'] or 'none'}) "
                    f"bound {u['recorded'] or 'whole variable'} [{u['reason']}]"
                    for p, u in unused.items()
                ),
            )
    return marked
