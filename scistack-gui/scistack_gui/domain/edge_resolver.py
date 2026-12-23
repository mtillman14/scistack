"""
Pure edge resolution logic for pipeline graphs.

Resolves input types, output types, and constant names from manual edges
and node metadata. No I/O — works entirely on plain Python data structures.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from scistack_gui.ids import (
    IN_HANDLE_PREFIX,
    MERGE_ID_PREFIX,
    OUT_HANDLE_PREFIX,
    PARAM_ID_PREFIX,
    PATH_INPUT_ID_PREFIX,
    VAR_ID_PREFIX,
    merge_slot_of,
    strip_placement,
)

logger = logging.getLogger(__name__)

# Binding kinds. A function parameter is fed by exactly one of these.
BINDING_VARIABLE = "variable"  # ref: [variable type names] (>1 ⇒ EachOf)
BINDING_PATHINPUT = "pathinput"  # ref: declared name; [names] (>1 ⇒ EachOf)
BINDING_PARAMETER = "parameter"  # ref: declared Parameter name
# ref: None. The parameter receives the name of the column the for_columns
# iteration is on (deferred ``ColName()``). Stated on the node, never drawn as
# an edge — see ``domain/colname_inputs.py``.
BINDING_COLNAME = "colname"
# ref: the output-path TEMPLATE (a string). The parameter receives
# ``PathOutput(template)``, resolved per combo by scifor; relative templates go
# under the project's [outputs] folder. Stated on the node, never drawn as an
# edge — see ``domain/pathoutput_inputs.py``.
BINDING_PATHOUTPUT = "pathoutput"
# ref: {"name", "how", "tables": [variable type names in slot order]}. The
# parameter receives ``scidb.Merge(*tables, name=, how=)`` -- the joined table
# (docs/claude/merge-node.md). Fed by a Merge node, never by a variable edge.
BINDING_MERGE = "merge"
MERGE_NODE_TYPE = "mergeNode"

# Manual-node type for a glue node. A glue node is a *variant of a function
# node*, not a new kind of thing: same ``in__{param}`` / ``out__`` handles, so
# edge resolution below needs one extra source case and nothing else.
#
# Deliberately NOT a fourth binding kind. A glue node is transient — it has no
# saved output, so nothing can bind *to* it. What it does is interpose on the
# binding of whichever function parameter it feeds: the parameter still binds
# to whatever is at the HEAD of the chain, and the chain rides alongside in
# ``ResolvedEdges.glue_chains``. See docs/claude/free-code-glue-nodes.md §5.
#
# The head may be any binding kind, not only a variable. Restricting it to
# variables is what made ``Parameter -> glue -> fn`` drop the parameter
# entirely (2026-09-10): the head resolved to None, the binding was skipped,
# and a MATLAB run then bound the REMAINING arguments by position.
GLUE_NODE_TYPE = "glueNode"


def variable_binding(
    type_names: list[str],
    columns: "list[str] | None" = None,
    iterate: bool = False,
    pool_variants: bool = False,
    groups: "list | None" = None,
    keep: "dict | None" = None,
) -> dict:
    """A variable binding, optionally restricted to named columns.

    ``keep``: the input's derived-key filter (``scidb.Keep``), ``{key:
    value}``, omitted when there is none.

    ``groups``: for_columns column groups in scifor's wire form
    (``[{"name"?, "columns"}]``), omitted when there are none.

    ``columns``/``iterate`` express the GUI's column selection
    (``MyVar["col"]`` / ``MyVar.for_columns([...])``) and are OMITTED entirely
    when there is no selection, so an ordinary whole-variable binding keeps
    exactly the two keys it always had. That matters beyond tidiness:
    ``resolve_function_edges._bind`` compares bindings with ``==`` to detect
    two edges fighting over one handle, and every consumer that reads the
    binding's shape (``bindings_of_kind``, ``variable_types_view``,
    ``variant_resolver.compute_call_id``) reads ``ref`` alone.

    See ``domain/column_selection.py`` for why the selection deliberately does
    NOT reach ``wiring_id``/``compute_call_id``.
    """
    binding = {"kind": BINDING_VARIABLE, "ref": type_names}
    if columns or iterate:
        binding["columns"] = list(columns or [])
        binding["iterate"] = bool(iterate)
    if groups:
        binding["groups"] = [dict(g) for g in groups]
    if keep:
        binding["keep"] = dict(keep)
    # ``pool_variants`` (``AcrossVariants``): every variant group of the
    # input in ONE aggregating call instead of one call per group. Recorded
    # on ``_invocation.across_variants`` by a run and carried back here by
    # ``_attach_db_bindings`` so a history-derived re-run pools what the
    # original pooled; same omit-when-false rule as ``columns``.
    if pool_variants:
        binding["pool_variants"] = True
    return binding


def merge_port_is_plain(port: "dict | None") -> bool:
    """A Merge port that is just its variable: no columns, no exclusions, no
    wrappers (Fixed / Variant / AcrossVariants), nothing unreproducible."""
    port = port or {}
    return not (
        port.get("columns") or port.get("excl") or port.get("wrappers")
        or port.get("unreproducible")
    )


def _clean_port(port: "dict | None") -> dict:
    """A port spec without its type, empty fields left out (one spelling)."""
    port = dict(port or {})
    out: dict = {}
    if port.get("unreproducible"):
        return {"unreproducible": str(port["unreproducible"])}
    if port.get("columns"):
        out["columns"] = [str(c) for c in port["columns"]]
    if port.get("excl"):
        out["excl"] = [str(c) for c in port["excl"]]
    if port.get("wrappers"):
        out["wrappers"] = [dict(w) for w in port["wrappers"]]
    return out


def merge_binding(
    name: str, how: str, tables: list[str], inputs: "list[dict] | None" = None
) -> dict:
    """A Merge binding. ``inputs`` is aligned with ``tables``: each port's
    spec without its type (``{"columns", "excl", "wrappers"}``, the shape of
    ``scidb.model.merge.constituent_from_spec``; ``{"unreproducible":
    spelling}`` for a constituent recorded in a shape the canvas cannot
    build). OMITTED when every port is plain, so a Merge without selections
    or pins keeps the ref (and identity) it always had."""
    ref: dict = {"name": name, "how": how, "tables": list(tables)}
    ports = [_clean_port(p) for p in (inputs or [])]
    if any(not merge_port_is_plain(p) for p in ports):
        ref["inputs"] = (ports + [{}] * len(tables))[: len(tables)]
    return {"kind": BINDING_MERGE, "ref": ref}


def merge_ref_specs(ref: dict) -> list[dict]:
    """Each constituent's full spec (``type`` + its port), aligned with
    ``ref["tables"]``. THE reader of ``ref["inputs"]``."""
    tables = list(ref.get("tables") or [])
    ports = list(ref.get("inputs") or [])
    ports = (ports + [{}] * len(tables))[: len(tables)]
    return [{"type": t, **_clean_port(p)} for t, p in zip(tables, ports)]


def merge_spec_key(spec: dict) -> str:
    """One constituent's identity spelling: built from the objects
    (``scidb.model.merge.constituent_key``) so it IS ``to_key()``; an
    unreproducible constituent keeps the spelling history recorded."""
    if spec.get("unreproducible"):
        return str(spec["unreproducible"])
    from scidb import constituent_key

    return constituent_key({"wrappers": [], "columns": [], **spec})


def merge_binding_key(ref: dict) -> str:
    """The identity key of a Merge binding -- ``scifor.merge.merge_key`` of
    the constituents' own ``to_key()`` spellings, so a canvas Merge and its
    history twin hash alike by construction."""
    from scifor.merge import merge_key

    return merge_key(
        ref["name"], ref.get("how") or "exact", [merge_spec_key(s) for s in merge_ref_specs(ref)]
    )


def history_merge_ref(merge: dict) -> dict:
    """A parsed recorded Merge (``parse_merge_spec``) as a binding ref:
    ``tables`` = the types, ``inputs`` = each constituent's port spec, an
    unparseable one kept as ``{"unreproducible": spelling}``. THE converter:
    the MATLAB history path and the GUI's history node both use it."""
    ports = []
    for spelling, spec in zip(merge["tables"], merge.get("constituents") or []):
        if spec is None:
            ports.append({"unreproducible": spelling})
        else:
            ports.append({k: v for k, v in spec.items() if k != "type"})
    tables = [t or s for t, s in zip(merge["types"], merge["tables"])]
    return merge_binding(merge["name"], merge["how"], tables, ports)["ref"]


def merge_unreproducible_ports(ref: dict) -> list[tuple[int, str]]:
    """``[(port number, recorded spelling)]`` of the constituents the canvas
    cannot rebuild; a run of a function fed by this Merge must refuse."""
    return [
        (i + 1, s["unreproducible"])
        for i, s in enumerate(merge_ref_specs(ref))
        if s.get("unreproducible")
    ]


def pathinput_binding(declared_name: str) -> dict:
    return {"kind": BINDING_PATHINPUT, "ref": declared_name}


def path_input_names(ref) -> list[str]:
    """Every declared PathInput name a PathInput binding's *ref* names.

    THE reader of that ref. One PathInput is a bare name — the shape wiring
    ids hash and DB history spells — and several drawn onto one port are a
    list, an EachOf (user decision 2026-10-20, mirroring two variables on a
    port). Each name is its own PathInput: a run records one wiring per arm.
    """
    if isinstance(ref, (list, tuple)):
        return [str(r) for r in ref]
    return [str(ref)] if ref else []


def path_input_arm_bindings(path_inputs: dict) -> list[dict[str, str]]:
    """``{param: name}`` per arm of a ``{param: name | [names]}`` map — the
    Cartesian product, i.e. each wiring a run of it records. One element (the
    map itself) when nothing is an EachOf."""
    import itertools

    params = sorted(path_inputs or {})
    choices = [path_input_names(path_inputs[p]) for p in params]
    return [dict(zip(params, combo)) for combo in itertools.product(*choices)]


def variable_arm_inputs(inputs: dict) -> list[dict]:
    """The same for a ``variable_types_view``: ``{param: type}`` per arm of an
    EachOf of variables (several variables on one input)."""
    import itertools

    params = sorted(inputs or {})
    choices = [ref if isinstance(ref, list) else [ref] for ref in (inputs[p] for p in params)]
    return [dict(zip(params, combo)) for combo in itertools.product(*choices)]


def parameter_binding(declared_name: str) -> dict:
    return {"kind": BINDING_PARAMETER, "ref": declared_name}


def colname_binding() -> dict:
    return {"kind": BINDING_COLNAME, "ref": None}


def pathoutput_binding(template: str, name: "str | None" = None, formats=None) -> dict:
    """An output-path binding: ``ref`` is the template, ``name`` the
    PathOutput's name (its identity; ``None`` = the function's default,
    ``scidb.model.figure_identity.default_output_name``). ``formats``, its file
    types, is there only when stated."""
    binding = {"kind": BINDING_PATHOUTPUT, "ref": template, "name": name}
    return {**binding, "formats": list(formats)} if formats else binding


def bindings_of_kind(bindings: dict[str, dict], kind: str) -> dict:
    """``{param_name: ref}`` for one binding kind."""
    return {p: b["ref"] for p, b in (bindings or {}).items() if b["kind"] == kind}


def declared_by_argument(target: dict) -> dict[str, str]:
    """``{argument: declared Parameter name}`` for every constant a target
    carries — its Parameter binding's ref, else the argument itself.

    THE translation between the two names a Parameter has (cleanup-audit
    B1/F20). GUI state about a Parameter — pending values, hidden values — is
    keyed by the DECLARED name (the node the user clicks); a target's
    ``constants`` are keyed by the ARGUMENT. Comparing them directly matches
    nothing whenever a Parameter declared ``gaitrite_config`` feeds
    ``gaitRiteConfig``. Edge-derived targets carry Parameter bindings from
    the wiring; history targets from the name their run recorded
    (``execution_service._attach_db_path_inputs``).
    """
    declared = bindings_of_kind(target.get("bindings") or {}, BINDING_PARAMETER)
    return {arg: declared.get(arg, arg) for arg in (target.get("constants") or {})}


def by_argument(named: dict, target: dict) -> dict:
    """*named* (keyed by declared Parameter name) re-keyed to *target*'s
    arguments — only the entries this target has a constant for. See
    :func:`declared_by_argument`."""
    out = {}
    for arg, declared in declared_by_argument(target).items():
        if declared in named:
            out[arg] = named[declared]
            if declared != arg:
                logger.debug(
                    "[edge_resolver] Parameter %r feeds argument %r", declared, arg
                )
    return out


def variable_types_view(bindings: dict[str, dict]) -> dict:
    """``{param_name: type}`` for variable bindings, in the shape the REST of
    the system uses: a bare string when one type is bound, a list only for a
    genuine multi-type (EachOf) input.

    That shape is load-bearing, not cosmetic. ``graph_builder.wiring_id``
    hashes the value as-is, so ``"RawEMG"`` and ``["RawEMG"]`` produce
    DIFFERENT wiring ids — and DB history (``list_pipeline_variants``) always
    spells it bare. A view that returned single-element lists would silently
    compute wiring ids that match nothing, breaking hidden-edge lookup.
    """
    out: dict = {}
    for param, ref in bindings_of_kind(bindings, BINDING_VARIABLE).items():
        if isinstance(ref, list) and len(ref) == 1:
            out[param] = ref[0]
        else:
            out[param] = ref
    # A Merge-fed argument as history spells it: its key (scidb records the
    # Merge's to_key() as that argument's input type).
    for param, ref in bindings_of_kind(bindings, BINDING_MERGE).items():
        out[param] = merge_binding_key(ref)
    return out


def loadable_bindings(bindings: dict[str, dict]) -> dict[str, dict]:
    """The bindings scidb serializes into ``__inputs`` — variables AND
    PathInputs, matching ``ForEachConfig._serialize_inputs``. Parameters are
    excluded: they expand into concrete values that travel in ``__constants``.
    """
    return {
        p: b
        for p, b in (bindings or {}).items()
        if b["kind"] in (BINDING_VARIABLE, BINDING_PATHINPUT, BINDING_MERGE)
    }


@dataclass
class ResolvedEdges:
    """Result of scanning edges for a function node.

    ``bindings`` is keyed by the FUNCTION PARAMETER the edge feeds, taken
    from the edge's ``targetHandle`` — never inferred from a node's name or
    from argument position. For PathInputs and Parameters the ``ref`` is the
    SOURCE-DECLARED name of the node feeding it, because the two can
    legitimately differ (a PathInput declared ``test_pi`` filling
    ``read_csv``'s ``filepath_or_buffer``). Callers that need the live object
    look it up in the registry by the declared name and bind it under the
    parameter name.

    **One dict, not three.** These used to be three parallel maps
    (``input_types`` / ``path_input_params`` / ``parameter_params``) and
    every consumer had to remember all of them. The ones that forgot were
    wrong: ``variant_resolver.compute_call_id`` hashed only ``input_types``,
    so its predicted call_id omitted the PathInput that scidb's
    ``ForEachConfig._serialize_inputs`` puts *into* ``__inputs`` — meaning a
    combo hidden before its first run landed on a different id than the
    record the run produced. ``wiring_id`` had the same blind spot, so two
    call sites fed by different PathInputs collapsed onto one canvas node.
    The three names survive below as read-only VIEWS over ``bindings`` for
    display and wire-format consumers; they are not separate state.
    """

    bindings: dict[str, dict]  # param_name → {"kind": ..., "ref": ...}
    output_types: list[str]  # ordered list of output variable labels
    # ``{param_name: [glue node name, ...]}`` in application order, for
    # parameters fed through one or more glue nodes. The parameter's own
    # binding names whatever sits at the HEAD of the chain — a variable, a
    # Parameter or a PathInput. Glue interposes on a binding, it is never a
    # binding of its own, and it is never a step.
    #
    # Where each head RUNS is scidb's call, not this module's
    # (``scidb.run.glue.split_chains``): a variable head at the Step-10/11
    # fusion point, a Parameter head before fan-out, a PathInput head once per
    # distinct resolved path in the loop. Resolving the binding honestly here
    # and letting scidb decide (or refuse — ``check_glue_executable``) is what
    # keeps an unsupported chain a loud error instead of a silently missing
    # argument.
    #
    # Stored as LINKS, ``{param: [{"name", "extras": {glue arg: binding}}]}``
    # (``resolve_glue_links``); ``glue_chains`` (names) and ``glue_extras`` are
    # views of it, so the two can never disagree (plan-glue-extra-inputs E7).
    glue_links: dict[str, list[dict]] = field(default_factory=dict)

    @property
    def glue_chains(self) -> dict[str, list[str]]:
        """``{param: [glue node name, ...]}`` in application order."""
        return {p: [link["name"] for link in links] for p, links in self.glue_links.items()}

    @property
    def glue_extras(self) -> dict[str, dict[str, dict[str, dict]]]:
        """``{param: {glue name: {glue arg: binding}}}`` for glue with extra
        inputs; params without any are absent."""
        out: dict = {}
        for p, links in self.glue_links.items():
            by_glue = {link["name"]: dict(link["extras"]) for link in links if link["extras"]}
            if by_glue:
                out[p] = by_glue
        return out

    @property
    def input_types(self) -> dict:
        """View: ``{param: type}`` in the ONE shape every target and wiring
        id uses — :func:`variable_types_view`: bare for one type, a list only
        for a genuine multi-type (EachOf) input.

        This used to return the always-list candidate view, so a never-run
        target (``execution_service._edge_targets``) carried
        ``["GAITRiteLoaded"]`` where every history target carried
        ``"GAITRiteLoaded"``, and each consumer flattened it (or didn't) on
        its own. The single-node MATLAB route didn't, and crashed with
        ``unhashable type: 'list'`` (grSides, 2026-09-23).
        """
        return variable_types_view(self.bindings)

    @property
    def input_type_candidates(self) -> dict[str, list[str]]:
        """View: ``{param: [variable type names]}``, always a list — for
        consumers that render every candidate (the MATLAB generator's
        ``variable_inputs``). NOT an identity shape: never hash it or put it
        in a target's ``input_types``; use :attr:`input_types`."""
        return {
            p: (list(ref) if isinstance(ref, (list, tuple)) else [ref])
            for p, ref in bindings_of_kind(self.bindings, BINDING_VARIABLE).items()
        }

    @property
    def path_input_params(self) -> dict:
        """View: ``{param: declared PathInput name}`` — a list of names for an
        EachOf of PathInputs; read it with :func:`path_input_names`."""
        return bindings_of_kind(self.bindings, BINDING_PATHINPUT)

    @property
    def parameter_params(self) -> dict[str, str]:
        """View: ``{param: declared Parameter name}``."""
        return bindings_of_kind(self.bindings, BINDING_PARAMETER)


def node_id_to_var_label(
    node_id: str,
    existing_node_labels: dict[str, str],
    manual_nodes: dict[str, dict],
) -> str | None:
    """Resolve a node ID to its variable label, or None if not a variable node.

    Args:
        node_id: The node ID to resolve (e.g. "var__RawEMG" or a manual node UUID).
        existing_node_labels: {node_id: label} for all DB-derived nodes already built.
        manual_nodes: {node_id: {"type": ..., "label": ...}} from pipeline_store.
    """
    # DB-derived nodes use the convention "var__TypeName", optionally
    # placement-qualified as "var__TypeName::{pipeline_id}" — strip that
    # suffix before parsing so a placed node still resolves correctly.
    bare_id = strip_placement(node_id)
    if bare_id.startswith(VAR_ID_PREFIX):
        # Check existing DB nodes first.
        if node_id in existing_node_labels:
            return existing_node_labels[node_id]
        # Fall back to extracting from the (bare) ID itself.
        parts = bare_id.split("__")
        if len(parts) >= 2:
            return parts[1]
    # Check the manual_nodes dict.
    meta = manual_nodes.get(node_id)
    if meta and meta.get("type") == "variableNode":
        return meta.get("label")
    return None


def resolve_source_binding(
    source_node_id: str,
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> dict | None:
    """The binding a SOURCE node contributes, or ``None`` if it is not a
    bindable source (a function node, a glue node, an unknown id).

    This answers only "what kind of thing is feeding this edge, and what is its
    declared name" — never "which parameter does it fill", which is the
    ``targetHandle``'s job alone and stays with the caller.

    One function because there are two callers that must agree: an edge
    arriving directly at a function node, and the head of a glue chain. They
    disagreed until 2026-09-10 — the glue path recognised only variables — and
    the disagreement cost a silently-dropped ``Parameter`` argument.

    Resolution order matches the edge scan it was extracted from: PathInput
    prefix, then Parameter (by id prefix or by manual-node type), then
    variable. Order matters because ``node_id_to_var_label`` falls back to
    parsing the id, so it must not see a ``param__``/``pi__`` id first.
    """
    bare = strip_placement(source_node_id)

    if bare.startswith(PATH_INPUT_ID_PREFIX):
        return pathinput_binding(bare[len(PATH_INPUT_ID_PREFIX) :])

    # Parameter node (Constant and Sweep are one concept and one id prefix
    # since D6) — either DB-derived (``param__`` prefix) or a still-manual
    # node whose metadata says parameterNode.
    src_meta = manual_nodes.get(source_node_id)
    if bare.startswith(PARAM_ID_PREFIX):
        return parameter_binding(
            src_meta["label"] if src_meta else bare[len(PARAM_ID_PREFIX) :]
        )
    if src_meta and src_meta.get("type") == "parameterNode":
        return parameter_binding(src_meta["label"])

    var_label = node_id_to_var_label(
        source_node_id, existing_node_labels, manual_nodes
    )
    if var_label:
        return variable_binding([var_label])
    return None


def bare_fn_node_ids(fn_node_ids) -> set[str]:
    """A function's node-id set reduced to bare canonical ids.

    Every ``fn_node_ids`` membership test in this module goes through this.
    Callers assemble that set from mixed sources — ``ids.fn_node_id``
    returns the BARE id (``fn__f__<call_id>``), while manual-node keys and edge
    endpoints may carry a ``::{scope}`` placement suffix — and an edge endpoint
    is rewritten from one form to the other by graduation
    (``pipeline_store.rename_edge_endpoints``).

    Comparing those forms with ``==`` is therefore a bug that only appears
    AFTER a function's first successful run. It cost us exactly one: the
    param→class map for a MATLAB fn came back empty once graduation had
    rewritten its output edge to the placement-qualified id, so the fn node
    rendered handle ``out__{param}`` while the edge pointed at
    ``out__{Class}`` — React Flow silently drops an edge whose sourceHandle
    does not exist, and the canvas showed the function disconnected from an
    output variable that was nonetheless green.

    See ``ids.strip_placement``: "For every ad-hoc prefix-parser
    that only ever wants the bare id (never the scope), call this FIRST."
    """
    return {strip_placement(i) for i in fn_node_ids}


def is_glue_node(node_id: str, manual_nodes: dict[str, dict]) -> bool:
    """Whether ``node_id`` names a glue node."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id))
    return bool(meta) and meta.get("type") == GLUE_NODE_TYPE


def is_merge_node(node_id: str, manual_nodes: dict[str, dict]) -> bool:
    """Whether ``node_id`` names a Merge node (stored row or history id)."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id))
    if meta:
        return meta.get("type") == MERGE_NODE_TYPE
    return str(strip_placement(node_id)).startswith(MERGE_ID_PREFIX)


def merge_node_name(node_id: str, manual_nodes: dict[str, dict]) -> str:
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id)) or {}
    return meta.get("label") or str(strip_placement(node_id))[len(MERGE_ID_PREFIX):]


def merge_node_how(node_id: str, manual_nodes: dict[str, dict]) -> str:
    """The node's ``how`` -- its config ``mergeHow`` (the settings panel and
    adoption write it), else ``exact``."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id)) or {}
    return (meta.get("config") or {}).get("mergeHow") or "exact"


def merge_inputs_config(ports: "list[dict | None] | None") -> dict[str, dict]:
    """The config ``mergeInputs`` value for per-slot *ports* (slot ``i`` is
    position ``i``, as history draws slots): ``{"m0": {"columns": [...],
    "wrappers": [...]}}``, plain ports left out. THE writer of that
    spelling; :func:`merge_node_inputs` is its reader."""
    from scistack_gui.ids import merge_slot_handle

    return {
        merge_slot_handle(i)[len(IN_HANDLE_PREFIX):]: _clean_port(port)
        for i, port in enumerate(ports or [])
        if not merge_port_is_plain(port)
    }


def merge_unreproducible_slots(config_inputs: "dict | None") -> list[str]:
    """The slot keys (``"m0"``) of a stored ``mergeInputs`` the canvas cannot
    rebuild, for the node's warning."""
    return sorted(
        key for key, port in (config_inputs or {}).items()
        if isinstance(port, dict) and port.get("unreproducible")
    )


def merge_node_inputs(node_id: str, manual_nodes: dict[str, dict]) -> dict[int, dict]:
    """``{slot: port}`` from the node's config ``mergeInputs`` (keyed by slot
    id so a disconnect never shifts a port's settings). A plain or absent
    entry = the whole variable (left out). The TYPE always comes from the
    wired edge, never from here."""
    meta = manual_nodes.get(node_id) or manual_nodes.get(strip_placement(node_id)) or {}
    raw = (meta.get("config") or {}).get("mergeInputs") or {}
    out: dict[int, dict] = {}
    for key, port in raw.items():
        slot = merge_slot_of(f"{IN_HANDLE_PREFIX}{key}")
        if slot is not None and isinstance(port, dict) and not merge_port_is_plain(port):
            out[slot] = _clean_port(port)
    return out


def merge_constituent_edges(
    merge_node_id: str, manual_edges: list[dict]
) -> list[tuple[int, dict]]:
    """``[(slot, edge)]`` into the Merge node's slot ports, in join order."""
    bare = strip_placement(merge_node_id)
    out = []
    for e in manual_edges:
        if strip_placement(e.get("target", "")) != bare:
            continue
        slot = merge_slot_of(e.get("targetHandle"))
        if slot is not None:
            out.append((slot, e))
    return sorted(out, key=lambda p: p[0])


def resolve_merge_node(
    merge_node_id: str,
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> dict | None:
    """The Merge binding a Merge node contributes, or None when fewer than two
    variables are wired to it. Constituents are read in slot order; a
    non-variable source on a slot is reported and left out (put_edge refuses
    drawing one; this guards stored rows)."""
    name = merge_node_name(merge_node_id, manual_nodes)
    port_settings = merge_node_inputs(merge_node_id, manual_nodes)
    tables: list[str] = []
    ports: list[dict] = []
    for slot, e in merge_constituent_edges(merge_node_id, manual_edges):
        src = resolve_source_binding(e.get("source", ""), manual_nodes, existing_node_labels)
        if src is None or src["kind"] != BINDING_VARIABLE:
            logger.warning(
                "[edge_resolver] Merge %r slot %d is fed by %s, not a variable "
                "-- left out", name, slot, e.get("source"),
            )
            continue
        tables.append(src["ref"][0])
        ports.append(port_settings.get(slot, {}))
    if len(tables) < 2:
        logger.warning(
            "[edge_resolver] Merge %r has %d variable(s) wired; it needs at least 2",
            name, len(tables),
        )
        return None
    how = merge_node_how(merge_node_id, manual_nodes)
    logger.debug(
        "[merge-node] %s <- Merge(%s, how=%s, ports=%s)", name, tables, how, ports
    )
    return merge_binding(name, how, tables, ports)


def resolve_glue_chain(
    glue_node_id: str,
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> tuple[list[str], dict | None]:
    """``(chain_names, head_binding)``: :func:`resolve_glue_links` without the
    extras, for callers that compare chains by name
    (``graph_builder.history_glue_on_canvas``). One walk, two views."""
    links, head = resolve_glue_links(
        glue_node_id, manual_edges, manual_nodes, existing_node_labels, with_extras=False
    )
    return [link["name"] for link in links], head


def resolve_glue_links(
    glue_node_id: str,
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
    _seen: set[str] | None = None,
    *,
    with_extras: bool = True,
) -> tuple[list[dict], dict | None]:
    """Walk back from a glue node to the thing it ultimately reshapes.

    Returns ``(links, head_binding)``. ``links`` are the glue nodes in
    APPLICATION order (upstream first), each ``{"name", "extras"}`` with
    ``extras`` = ``{glue parameter: binding}`` for its extra inputs. The head
    is the binding of whatever sits at the start of the chain, or ``None``
    when the chain is not wired to a bindable source at all.

    **The piped edge is chosen by parameter, not by edge order** (since
    2026-12-08). It is the edge on ``in__<first parameter>``
    (``glue_extras.piped_param``, the order the node's handles are drawn in).
    Every other edge on a handle naming one of the glue's parameters is an
    EXTRA input, resolved by ``resolve_source_binding`` (the owner shared with
    direct edges). Until then only the first edge in the list was followed and
    the rest were dropped with a warning, so a two-parameter glue failed mid-run
    with a TypeError, or piped the wrong input when the edges were listed in
    the other order.

    An edge on a handle that is NOT one of the glue's parameters is stale (the
    parameter was renamed) and is reported, never used. When the signature is
    unknown, the first edge is followed as before, with a warning.

    The head is resolved by ``resolve_source_binding``, so a Parameter or a
    PathInput head resolves exactly as it would on a direct edge. A glue node
    may be fed by another glue node (a two-step reshape); the recursion is
    guarded by ``_seen`` so a cycle on the canvas cannot hang the graph build.

    ``with_extras=False``: the caller wants names only. Extras are then not
    resolved, so edges as DRAWN (cut in two at a submodule port) don't warn
    that a port is no source; a run reads the joined edges, where it is.
    """
    from scistack_gui.domain.glue_extras import glue_params

    if _seen is None:
        _seen = set()
    bare = strip_placement(glue_node_id)
    if bare in _seen:
        logger.warning(
            "[edge_resolver] glue node %s is part of a cycle — chain truncated",
            bare,
        )
        return [], None
    _seen.add(bare)

    meta = manual_nodes.get(glue_node_id) or manual_nodes.get(bare) or {}
    name = meta.get("label") or bare
    link: dict = {"name": name, "extras": {}}

    incoming = [
        e
        for e in manual_edges
        if strip_placement(e.get("target", "")) == bare
        and (e.get("targetHandle") or "").startswith(IN_HANDLE_PREFIX)
    ]
    if not incoming:
        logger.debug(
            "[edge_resolver] glue node %r has no incoming edge — nothing to reshape",
            name,
        )
        return [link], None

    params = glue_params(name)
    by_param = {e["targetHandle"][len(IN_HANDLE_PREFIX):]: e for e in incoming}
    if params:
        piped = params[0]
        stale = [
            f"{e.get('id')}:{e.get('targetHandle')}<-{e.get('source')}"
            for p, e in by_param.items()
            if p not in params
        ]
        if stale:
            # The common cause is a rename: an edge drawn to ``in__value``,
            # the parameter renamed, a second edge drawn to ``in__<new>``.
            logger.warning(
                "[edge_resolver] glue node %r: edge(s) %s target no parameter "
                "of the glue (its parameters: %s) and are ignored. If one names "
                "a parameter the glue no longer has, delete that edge",
                name,
                stale,
                params,
            )
        piped_edge = by_param.get(piped)
        for arg in params[1:] if with_extras else ():
            edge = by_param.get(arg)
            if edge is None:
                continue
            binding = resolve_source_binding(
                edge.get("source", ""), manual_nodes, existing_node_labels
            )
            if binding is None:
                logger.warning(
                    "[edge_resolver] glue node %r: extra input %r is fed by %s, "
                    "which is not a bindable source; the parameter stays unbound",
                    name,
                    arg,
                    edge.get("source"),
                )
                continue
            link["extras"][arg] = binding
        if link["extras"]:
            logger.info(
                "[edge_resolver] glue node %r: piped %r, extra input(s) %s",
                name,
                piped,
                {a: (b["kind"], b["ref"]) for a, b in link["extras"].items()},
            )
        if piped_edge is None:
            logger.warning(
                "[edge_resolver] glue node %r has no edge on its piped "
                "parameter %r (handle in__%s) — nothing to reshape",
                name,
                piped,
                piped,
            )
            return [link], None
    else:
        piped_edge = incoming[0]
        if len(incoming) > 1:
            logger.warning(
                "[edge_resolver] glue node %r: its signature is unknown, so the "
                "piped input cannot be told from extra inputs; following the "
                "first edge %s and ignoring %s. If one names a parameter the "
                "glue no longer has, delete that edge",
                name,
                f"{piped_edge.get('id')}:{piped_edge.get('targetHandle')}",
                [
                    f"{e.get('id')}:{e.get('targetHandle')}<-{e.get('source')}"
                    for e in incoming[1:]
                ],
            )

    source = piped_edge.get("source", "")
    if is_glue_node(source, manual_nodes):
        upstream, head = resolve_glue_links(
            source, manual_edges, manual_nodes, existing_node_labels, _seen,
            with_extras=with_extras,
        )
        return [*upstream, link], head

    return [link], resolve_source_binding(source, manual_nodes, existing_node_labels)


def resolve_function_edges(
    fn_node_ids: set[str],
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> ResolvedEdges:
    """Resolve input/output/parameter connections for a function from edges.

    This is the single source of truth for edge inference, replacing the
    duplicated logic that was in services/graph_service.py, services/run_service.py, and server.py.

    **Every binding comes from an edge.** An incoming edge names the
    parameter it feeds in its ``targetHandle``; an edge that doesn't is
    dropped with a warning rather than guessed at. Two guesses used to live
    here and both produced silently-wrong wiring:

    * unhandled edges were matched to leftover signature params BY POSITION,
      so dropping a connection on a node with many params bound whichever
      param happened to be unfilled;
    * a Parameter edge with an unrecognized handle fell back to the source
      node's LABEL as the param name, which is only right when the declared
      name and the parameter name coincide.

    Args:
        fn_node_ids: Set of node IDs that represent this function
            (e.g. {"fn__my_func", "fn__my_func__abc123"}).
        manual_edges: List of edge dicts with id, source, target,
            sourceHandle, targetHandle.
        manual_nodes: {node_id: {"type": ..., "label": ...}} from pipeline_store.
        existing_node_labels: {node_id: label} for all DB-derived variable nodes.

    The edges are already the ones the canvas draws: callers get them from
    `edge_view.effective_edges`, the one owner of that rule (guarded by
    tests/test_edge_view_guard.py). Nothing is filtered here.
    """
    bindings: dict[str, dict] = {}
    output_types: list[str] = []
    glue_links: dict[str, list[dict]] = {}
    dropped = 0

    def _bind(param: str, binding: dict, edge: dict) -> None:
        """Bind one parameter, warning if that rebinds it to a different
        source. One handle takes one edge, so this means two edges are
        fighting over the same parameter — silently keeping the last one is
        how wiring bugs hide."""
        existing = bindings.get(param)
        if existing is not None and existing != binding:
            logger.warning(
                "[edge_resolver] parameter %r rebound by edge %s: %s %r "
                "replaces %s %r — the canvas has two edges on one handle",
                param,
                edge.get("id"),
                binding["kind"],
                binding["ref"],
                existing["kind"],
                existing["ref"],
            )
        bindings[param] = binding

    def _drop(edge: dict, why: str) -> None:
        nonlocal dropped
        dropped += 1
        logger.warning(
            "[edge_resolver] ignoring edge %s (%s -> %s, handle=%r): %s — "
            "reconnect it to the parameter's handle on the function node",
            edge.get("id"),
            edge.get("source"),
            edge.get("target"),
            edge.get("targetHandle"),
            why,
        )

    fn_ids = bare_fn_node_ids(fn_node_ids)

    for edge in manual_edges:
        source = edge.get("source", "")
        target = edge.get("target", "")
        bare_source = strip_placement(source)

        if bare_source in fn_ids:
            # Edge from this function → a variable node (output).
            var_label = node_id_to_var_label(target, existing_node_labels, manual_nodes)
            if var_label and var_label not in output_types:
                output_types.append(var_label)

        elif strip_placement(target) in fn_ids:
            # Edge into this function (variable input, PathInput, Parameter).
            th = edge.get("targetHandle") or ""

            # Merge → fn. The parameter receives the joined table of the
            # variables wired into the Merge node's slots.
            if is_merge_node(source, manual_nodes):
                if not th.startswith(IN_HANDLE_PREFIX):
                    _drop(edge, "Merge edge carries no 'in__<param>' handle")
                    continue
                param = th[len(IN_HANDLE_PREFIX) :]
                binding = resolve_merge_node(
                    source, manual_edges, manual_nodes, existing_node_labels
                )
                if binding is not None:
                    _bind(param, binding, edge)
                    logger.info(
                        "[merge-node] %r <- Merge %r how=%s %s",
                        param, binding["ref"]["name"], binding["ref"]["how"],
                        binding["ref"]["tables"],
                    )
                continue

            # Glue → fn. The parameter binds to whatever is at the HEAD of the
            # chain — variable, Parameter or PathInput — and the glue chain
            # rides alongside so the run can fuse it in memory. This is the
            # only new case a glue node adds to edge resolution — it reuses
            # the same in__/out__ handles a function node has.
            if is_glue_node(source, manual_nodes):
                if not th.startswith(IN_HANDLE_PREFIX):
                    _drop(edge, "glue edge carries no 'in__<param>' handle")
                    continue
                param = th[len(IN_HANDLE_PREFIX) :]
                links, head = resolve_glue_links(
                    source, manual_edges, manual_nodes, existing_node_labels
                )
                chain = [link["name"] for link in links]
                if links:
                    glue_links[param] = links
                if head is not None:
                    _bind(param, head, edge)
                    # §6's diagnostic trail assumed the head was always a
                    # variable. State the kind: it decides WHERE scidb applies
                    # the chain (fusion point / before fan-out / refused).
                    logger.info(
                        "[edge_resolver] parameter %r is fed through glue [%s] "
                        "from %s %r",
                        param,
                        " > ".join(chain),
                        head["kind"],
                        head["ref"],
                    )
                else:
                    logger.warning(
                        "[edge_resolver] parameter %r is fed by glue [%s], but "
                        "the chain is not wired to anything — connect a "
                        "variable, Parameter or PathInput to the first glue "
                        "node's input handle",
                        param,
                        " > ".join(chain) or "<unnamed>",
                    )
                continue

            # What kind of source is this, and what is its declared name? One
            # decision, shared with the glue-chain head above.
            src_binding = resolve_source_binding(
                source, manual_nodes, existing_node_labels
            )
            src_kind = src_binding["kind"] if src_binding else None

            # PathInput → fn. The declared name and the parameter it fills
            # routinely differ, so ONLY the handle can say which param this
            # is; build_edges encodes both names in the DB-derived edge id
            # for the same reason (see graph_builder.connection_id).
            if src_kind == BINDING_PATHINPUT:
                if th.startswith(IN_HANDLE_PREFIX):
                    param = th[len(IN_HANDLE_PREFIX) :]
                    # Several PathInputs onto one handle is an EachOf, as
                    # several variables are (user decision 2026-10-20) —
                    # accumulate instead of going through _bind.
                    existing = bindings.get(param)
                    if existing is not None and existing["kind"] == BINDING_PATHINPUT:
                        names = path_input_names(existing["ref"])
                        if src_binding["ref"] not in names:
                            names.append(src_binding["ref"])
                            existing["ref"] = names
                            logger.info(
                                "[edge_resolver] parameter %r is an EachOf of "
                                "PathInputs %s",
                                param,
                                names,
                            )
                    else:
                        _bind(param, src_binding, edge)
                else:
                    _drop(edge, "PathInput edge carries no 'in__<param>' handle")
                continue

            if src_kind == BINDING_PARAMETER:
                # One port per argument, whatever feeds it (ids). A stored
                # edge on the pre-2026-10-01 param__X port is dropped like
                # any other edge with no in__ port: redraw it.
                if th.startswith(IN_HANDLE_PREFIX):
                    _bind(th[len(IN_HANDLE_PREFIX) :], src_binding, edge)
                else:
                    _drop(edge, "Parameter edge carries no 'in__<param>' handle")
                continue

            # Variable → fn.
            if src_kind == BINDING_VARIABLE:
                if th.startswith(IN_HANDLE_PREFIX):
                    param = th[len(IN_HANDLE_PREFIX) :]
                    var_label = src_binding["ref"][0]
                    # Several variable edges onto one handle is EachOf, not a
                    # conflict — accumulate instead of going through _bind.
                    existing = bindings.get(param)
                    if existing is not None and existing["kind"] == BINDING_VARIABLE:
                        if var_label not in existing["ref"]:
                            existing["ref"].append(var_label)
                    else:
                        _bind(param, src_binding, edge)
                else:
                    _drop(edge, "variable edge carries no 'in__<param>' handle")

    logger.debug(
        "resolve_function_edges: bindings=%s outputs=%s glue=%s dropped=%d",
        bindings,
        output_types,
        glue_links,
        dropped,
    )
    return ResolvedEdges(
        bindings=bindings, output_types=output_types, glue_links=glue_links
    )


def infer_manual_fn_output_types(
    fn_node_ids: set[str],
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> list[str]:
    """Infer output types from manual edges for a function (no positional matching needed).

    Used by the run path when DB variants exist but the user has rewired outputs.

    The edges are already the ones the canvas draws: callers get them from
    `edge_view.effective_edges`, the one owner of that rule (guarded by
    tests/test_edge_view_guard.py). Nothing is filtered here.
    """
    fn_ids = bare_fn_node_ids(fn_node_ids)
    output_types: list[str] = []
    for edge in manual_edges:
        if strip_placement(edge.get("source", "")) in fn_ids:
            var_label = node_id_to_var_label(
                edge.get("target", ""), existing_node_labels, manual_nodes
            )
            if var_label and var_label not in output_types:
                output_types.append(var_label)
    return output_types


def infer_manual_fn_param_to_class(
    fn_node_ids: set[str],
    manual_edges: list[dict],
    manual_nodes: dict[str, dict],
    existing_node_labels: dict[str, str],
) -> dict[str, str]:
    """Extract {param_name: class_name} for a fn from its outgoing manual edges.

    Each manual edge from a function node carries the MATLAB signature param
    name in ``sourceHandle`` (``out__{param_name}``) and the downstream
    Variable class via the edge target. This gives an explicit mapping that
    does not rely on naming conventions — e.g. ``output1 → Result`` works.

    Edges without an ``out__`` prefix or without a resolvable target class
    are skipped. On duplicate param names the first wins.

    Endpoint matching is placement-insensitive — see :func:`bare_fn_node_ids`,
    which documents the canvas bug an exact match caused here.

    The edges are already the ones the canvas draws: callers get them from
    `edge_view.effective_edges`, the one owner of that rule (guarded by
    tests/test_edge_view_guard.py). Nothing is filtered here.
    """
    fn_ids = bare_fn_node_ids(fn_node_ids)
    mapping: dict[str, str] = {}
    for edge in manual_edges:
        if strip_placement(edge.get("source", "")) not in fn_ids:
            continue
        sh = edge.get("sourceHandle") or ""
        if not sh.startswith(OUT_HANDLE_PREFIX):
            continue
        param = sh[len(OUT_HANDLE_PREFIX) :]
        if not param or param in mapping:
            continue
        class_name = node_id_to_var_label(
            edge.get("target", ""), existing_node_labels, manual_nodes
        )
        if class_name:
            mapping[param] = class_name
    return mapping
