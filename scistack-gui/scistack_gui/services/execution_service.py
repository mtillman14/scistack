"""
Execution service — the document→backend pipeline compiler (G2).

Two jobs:

1. **Target derivation** (`derive_fn_targets`): what for_each call(s) does a
   function node represent? DB history (pipeline variants) first, manual
   edges + pending constants as the never-run fallback — extracted from the
   run thread so per-node runs and pipeline runs derive identically.
2. **Compilation** (`build_backend_pipeline`): turn a GUI pipeline scope
   (document nodes + use edges) into an in-session ``scidb.Pipeline`` —
   each function node's targets register via ``for_each(...,
   pipeline=pipe)``; use rows become ``parent.use(child.bind(**binding))``.
   Pipelines are built fresh per request (in-session objects; the document
   is the persistent form — spec persistence stays deliberately unbuilt).

``plan_pipeline`` is the plan-preview data source (R2): every canvas step
(``scope_steps``, each name resolved by ``registry.resolve_function``) on the
route ``start_pipeline_run`` takes (``run_route``) — nothing executes.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

from scidb.run.foreach_config import RunOptions
from scidb.provenance.graph import constants_identity_key
from scifor.failures import ActionableError

from scistack_gui.domain.edge_view import effective_edges, run_scope
from scistack_gui.domain.tabs import asked_from_its_tab, settings_tab
from scistack_gui.ids import (
    FN_ID_PREFIX,
    ROOT_SCOPE,
    fn_node_id,
    fn_nodes_prefix,
    handle_name,
)
from scistack_gui.services.run_failures import (
    on_error_from_config,
)

logger = logging.getLogger(__name__)


def rejected_parameters() -> dict[str, str]:
    """``{name: reason}`` for entries of the project's entities file that could
    not be declared (a Parameter named like a schema key, say). Read only to
    word a refusal (``domain.parameter_values.value_problem``)."""
    from scidb.project.entities import load

    from scistack_gui.project import registry

    path = getattr(registry._config, "entities_file", None)
    if path is None:
        return {}
    try:
        return {err.name: err.message for err in load(path).errors}
    except Exception as exc:  # noqa: BLE001 - it only adds the why to a refusal
        logger.warning("[execution] could not read %s for rejected entries: %s", path, exc)
        return {}


def _parameter_blocker(resolved) -> "str | None":
    """Why the wiring's Parameters give it nothing to run with, or None: every
    Parameter feeding an argument, or an extra input of a glue on one, needs a
    declared value (``domain.parameter_values``, the owner)."""
    from scistack_gui.domain.edge_resolver import BINDING_PARAMETER, bindings_of_kind
    from scistack_gui.domain.parameter_values import value_problem
    from scistack_gui.project import registry

    names = set(resolved.parameter_params.values())
    for by_glue in (resolved.glue_extras or {}).values():
        for extras in by_glue.values():
            names |= set(bindings_of_kind(extras, BINDING_PARAMETER).values())
    declared = registry.get_parameters_registry()
    if not any(value_problem(name, declared) for name in names):
        return None
    rejected = rejected_parameters()
    return "; ".join(p for name in sorted(names) if (p := value_problem(name, declared, rejected)))


def _path_input_blocker(resolved) -> "str | None":
    """Why the wiring's PathInputs give it nothing to read, or None: every
    PathInput drawn into an argument must be declared now. One drawn only
    from a run's recorded template used to be LEFT OUT of a MATLAB call,
    which then failed at every place with "Not enough input arguments"
    (2026-12-21, emgPath_6MWT)."""
    from scistack_gui.domain.edge_resolver import path_input_names
    from scistack_gui.project import registry

    declared = registry.get_path_inputs_registry()
    missing = sorted(
        {n for ref in resolved.path_input_params.values() for n in path_input_names(ref)}
        - set(declared)
    )
    if not missing:
        return None
    cfg = registry._config
    where = getattr(cfg, "entities_file", None) or "the entities file"
    return (
        f"PathInput(s) {', '.join(repr(n) for n in missing)} "
        f"{'is' if len(missing) == 1 else 'are'} not declared in {where} "
        "(the canvas draws it from an earlier run only)"
    )


def _glue_blocker(resolved, defaulted=()) -> "str | None":
    """Why a glue on the wiring has nothing to reshape, or None: every glue
    chain drawn into an argument needs a source at its first glue. A run
    without one used to go ahead with the argument unfilled, and a ``plot_``
    step then gave it the figure's save path (2026-12-22,
    glue_spm_removals_emg). *defaulted*: arguments a port default fills."""
    unwired = {
        arg: names for arg, names in (resolved.glue_chains or {}).items()
        if arg not in resolved.bindings and arg not in set(defaulted)
    }
    if not unwired:
        return None
    return "; ".join(
        f"argument '{arg}' comes from glue '{' > '.join(names)}', and nothing is "
        f"connected to the input of '{names[0]}' (connect a PathInput, Parameter or "
        "variable; if a line is already drawn there it names no current argument: "
        "delete it and draw it again)"
        for arg, names in sorted(unwired.items())
    )


def _target_inputs(targets) -> "tuple[set[str], list]":
    """``(variable type names, PathInput objects)`` the targets read."""
    from scistack_gui.domain.edge_resolver import (
        BINDING_MERGE,
        BINDING_PATHINPUT,
        BINDING_VARIABLE,
        path_input_names,
    )
    from scistack_gui.project import registry

    registry_pis = registry.get_path_inputs_registry()
    type_names: set[str] = set()
    path_inputs: list = []
    for t in targets or []:
        for binding in (t.get("bindings") or {}).values():
            kind, ref = binding.get("kind"), binding.get("ref")
            if kind == BINDING_VARIABLE:
                type_names.update(ref if isinstance(ref, (list, tuple)) else [ref])
            elif kind == BINDING_MERGE:
                type_names.update(ref.get("tables") or [])
            elif kind == BINDING_PATHINPUT:
                path_inputs.extend(
                    registry_pis[n] for n in path_input_names(ref) if n in registry_pis
                )
    return {str(n) for n in type_names if n}, path_inputs


def run_preflight(
    db, node_id: "str | None", function_name: str, targets, level=None, rule=None,
    produced: "set[str] | None" = None,
) -> "str | None":
    """Why a run of *function_name* would find nothing to work on, checked
    BEFORE it starts, or None. Both run routes (Python, MATLAB) ask here.

    * an input Variable with no data within the tab's scope ("Within"),
      unless an earlier step of the same run makes it (*produced*);
    * a schema key the node STATES (D2, 2026-12-21) that has no values: not
      in the database, not named by a PathInput template the step reads
      (a loader finds them on disk), not stated by the tab's scope.

    A loader in a scope with no data yet (Within task=6MWT, no 6MWT record)
    is never refused: it reads files, not Variables, and the scope names
    its task. Making that data is what the run is for.

    Undeclared PathInputs and Parameters are wiring (:func:`_wiring_blocker`).
    """
    from scidb import types_without_data
    from scidb.run.schema_level import RULE_STATED, path_input_level

    from scistack_gui.services import key_scope_service

    scope = key_scope_service.node_values(db, node_id) if node_id else {}
    type_names, path_inputs = _target_inputs(targets)
    problems: list[str] = []
    wanted = sorted(type_names - set(produced or ()))
    try:
        empty = types_without_data(wanted, scope, db) if wanted else []
    except Exception as exc:  # noqa: BLE001 - a check, never the run's failure
        logger.warning("[preflight] %s: data check skipped (%r)", function_name, exc)
        empty = []
    if empty:
        where = f" within {', '.join(f'{k} = {chr(44).join(v)}' for k, v in scope.items())}" if scope else ""
        problems.append(
            f"{', '.join(empty)} {'has' if len(empty) == 1 else 'have'} no data{where} "
            "(run the step that makes it first)"
        )
    if level is not None and rule == RULE_STATED:
        schema_keys = list(db.dataset_schema_keys)
        from_files: set[str] = set()
        for pi in path_inputs:
            from_files |= set(path_input_level(pi, schema_keys) or [])
        valueless = [
            k for k in level.keys
            if k not in from_files and k not in scope and not db.distinct_schema_values(k)
        ]
        if valueless:
            problems.append(
                f"the stated key(s) {', '.join(valueless)} have no values in the "
                "database and no file template names them (untick them in the "
                "node's settings)"
            )
    if problems:
        logger.warning("[preflight] %s (node %s): refused — %s", function_name, node_id or "-", problems)
        return "; ".join(problems)
    logger.info(
        "[preflight] %s (node %s): ok (%d input variable(s), %d PathInput(s), scope %s)",
        function_name, node_id or "-", len(type_names), len(path_inputs), scope or "none",
    )
    return None


def _db_path_input_params(db, function_name: str) -> dict[str, dict[str, str]]:
    """``{call_id: {param_name: declared PathInput name}}`` for *function_name*
    from real DB history.

    A PathInput is never a citizen of ``input_types``/``constants`` (it
    resolves *files*, not a versioned record), so a target derived from DB
    history carries no trace of one. The mapping does exist, though, in
    ``get_aggregated_variants()["path_inputs"]`` — keyed by PARAM name, with
    a ``functions`` list of the call sites that used it — and
    ``convert_scidb_path_inputs`` already resolves each recorded spec back to
    its source-declared name (via the registry, falling back to the D7
    name↔value history). This inverts that into per-call-site bindings.

    This is what lets the run path be wiring-only with no name-matching
    fallback: a source-declared pipeline that has already run has no MANUAL
    edge on the canvas — its PathInput edges are synthesised from exactly
    this data by ``graph_builder.build_edges`` — so without this it would
    have nothing to resolve from.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.project import registry
    from scistack_gui.domain.graph_builder import convert_scidb_path_inputs

    path_inputs = convert_scidb_path_inputs(
        db.get_aggregated_variants(include_history=True)["path_inputs"],
        registry.get_path_inputs_registry(),
        pipeline_store.path_input_history_index(db),
        registry.get_project_root(),
        path_input_renames=pipeline_store.path_input_rename_index(db),
    )
    by_call: dict[str, dict[str, str]] = {}
    for pi_name, pi in path_inputs.items():
        for fkey, param_name in pi["functions"]:
            fn, call_id = fkey
            if fn == function_name:
                by_call.setdefault(call_id, {})[param_name] = pi_name
    return by_call


def history_variant_wirings(
    db, function_name: str, variants: list[dict], pi_by_call: "dict | None" = None
) -> list[tuple[dict, str]]:
    """``[(variant, wiring_id), ...]`` — the wiring each DB-history variant of
    *function_name* belongs to, as ``scidb.provenance.graph.split_call_site_outputs``
    decides it from the call site's recorded outputs and the wirings Runs have
    claimed. THE run path's answer; the canvas build asks the same owner
    (``graph_builder.split_call_sites_by_claims``), so a node's wiring and its
    history's wirings can no longer be hashed two ways.

    A variant carries ONE output type, but its call site may hold several.
    Hashing the variant's own output alone (what every run-path site did until
    2026-09-29) disagreed with the canvas whenever the call site had >1 output
    — after an output rewire the node's wiring matched none of its own history
    ("matches none of the 2 candidate variant(s)"). A variant appears once per
    wiring whose outputs include it (twice only where two claims overlap).
    """
    from scidb.provenance.graph import split_call_site_outputs

    from scistack_gui.stores import node_wiring as _node_wiring_store

    if not variants:
        return []
    if pi_by_call is None:
        pi_by_call = _db_path_input_params(db, function_name)
    claimed = _node_wiring_store.claimed_wirings(db)
    by_call: dict[str, list[dict]] = {}
    for i, v in enumerate(variants):
        # A variant with no call id is its own call site, never pooled with
        # another one's outputs.
        by_call.setdefault(v.get("call_id") or f"\0{i}", []).append(v)
    out: list[tuple[dict, str]] = []
    for cid, group in by_call.items():
        splits = split_call_site_outputs(
            function_name,
            group[0].get("input_types") or {},
            {v.get("output_type") for v in group},
            pi_by_call.get(cid, {}),
            claimed,
        )
        for v in group:
            for wid, subset in splits:
                if v.get("output_type") in subset:
                    out.append((v, wid))
    return out


def _attach_db_path_inputs(db, function_name: str, targets: list[dict]) -> list[dict]:
    """Give each DB-history target its unified ``bindings``, so every target
    reaching ``build_run_inputs`` has the same shape regardless of whether it
    came from history or from inference.

    A history target arrives with ``input_types`` holding its recorded inputs
    — INCLUDING a PathInput-fed parameter, whose raw spec sits there next to
    the real variable inputs. The declared-name mapping it needs lives in the
    aggregated variants instead, which ``_db_path_input_params`` inverts. Both
    become bindings here (the PathInput loop runs second and overwrites the
    variable binding this made for that param), and this is the ONLY place a
    target's bindings are assembled from history.

    Note what this does NOT do: it leaves ``input_types`` alone. Callers that
    hash an input shape must therefore not treat it as the partitioned view
    the canvas uses — ``graph_builder.wiring_id`` normalises this itself, and
    that discrepancy is exactly what once made a graduated PathInput-fed node
    unrunnable.

    Parameter bindings name the DECLARED Parameter each constant's run
    recorded (``scidb.model.parameter.parameter_node_name``), so a history target
    translates between declared name and argument exactly as an edge-derived
    one does (``edge_resolver.declared_by_argument``, cleanup-audit F20).
    They never look anything up: ``build_run_inputs`` skips a Parameter
    binding whose argument already holds a recorded value.
    """
    if not targets:
        return targets
    from scidb.model.parameter import parameter_node_name

    from scistack_gui.domain.edge_resolver import (
        parameter_binding,
        pathinput_binding,
        variable_binding,
    )

    by_call = _db_path_input_params(db, function_name)
    for t in targets:
        bindings: dict[str, dict] = {}
        selectors = t.get("selectors") or {}
        for param, type_val in (t.get("input_types") or {}).items():
            # The column selection the recorded call used
            # (`pipeline_variants[].selectors`) is the binding's DEFAULT; a
            # selection saved on the node (`_attach_column_selections`, run
            # later) still overrides it. Without this a step authored in
            # Python as `Var["knee"]` re-ran from the canvas with the whole
            # table and failed in the function (integration suite,
            # 2026-09-19).
            sel = selectors.get(param) or {}
            pooled = param in (t.get("across_variants") or [])
            bindings[param] = variable_binding(
                list(type_val) if isinstance(type_val, (list, tuple, set)) else [type_val],
                columns=list(sel.get("columns") or []) if sel else None,
                iterate=bool(sel.get("iterate", False)),
                pool_variants=pooled,
                groups=sel.get("groups") if sel else None,
            )
            if sel.get("keep"):
                # NOT a default: a filter runs only when the node shows it
                # (`_attach_column_selections`), or one the user removed would
                # come back from the last run. Adoption puts a recorded one on
                # the node.
                logger.info(
                    "[execution] '%s': '%s' was recorded with the derived-key "
                    "filter %s; it applies again only if the node states it",
                    function_name, param, sel["keep"],
                )
            if pooled:
                logger.info(
                    "[execution] '%s': '%s' keeps its recorded AcrossVariants pooling",
                    function_name, param,
                )
            if sel:
                logger.info(
                    "[execution] '%s': '%s' keeps its recorded column selection %s%s",
                    function_name, param, sel.get("columns") or "every column",
                    " (per column)" if sel.get("iterate") else "",
                )
        for param, decl_name in by_call.get(t.get("call_id"), {}).items():
            bindings[param] = pathinput_binding(decl_name)
        recorded = t.get("parameter_names") or {}
        for arg in t.get("constants") or {}:
            bindings[arg] = parameter_binding(parameter_node_name(arg, recorded))
        t.setdefault("bindings", bindings)
    return targets


def column_selections_for_nodes(
    db, node_ids, function_name: str = ""
) -> dict[str, dict]:
    """``{param: {"columns": [...], "iterate": bool}}`` saved for any of
    *node_ids*, merged.

    Matching is PLACEMENT-INSENSITIVE. A config is stored under whichever id
    the canvas showed when it was saved, and that is the placement-qualified
    ``fn__{fn}__{cid}::{scope}`` form whenever the node has a qualified
    placement — while the id sets assembled by the derivation paths are a mix
    of bare canonical ids, manual-node uuids and edge endpoints. Comparing
    those with ``==`` is the same trap ``edge_resolver.bare_fn_node_ids``
    documents, and here it would silently run with the whole variable.

    Passing *function_name* additionally admits any ``fn__{function_name}__*``
    config id, whether or not it is in *node_ids*. That is the NAME-scoped
    reading, and the only one that works for a source-declared pipeline: such
    a function has no manual edge rows at all once it has run, so the id set
    assembled from edges and manual nodes does not contain the canvas id the
    panel actually saved under. Node-scoped callers omit it, so one call
    site's selection can never leak onto another's run.

    A parameter selected differently on two node ids of the same function is a
    genuine conflict (two call sites of one name, configured apart). The first
    wins and the loser is WARNed rather than merged, because a union of column
    sets is not a thing the user asked for on either node.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain import column_selection as _cs
    from scistack_gui.ids import parse_fn_node_id, strip_placement

    wanted = {strip_placement(i) for i in (node_ids or set())}
    if not wanted and not function_name:
        return {}

    def _matches(nid: str) -> bool:
        bare = strip_placement(nid)
        if bare in wanted:
            return True
        if not function_name:
            return False
        parsed = parse_fn_node_id(bare)
        if parsed is not None:
            return parsed[0] == function_name
        # `parse_fn_node_id` answers only for a CANONICAL id — it requires a
        # 16-hex call_id and returns None for every other suffix. A config is
        # saved under whatever id the canvas showed, and a node that has never
        # run carries a 6-char manual suffix (`fn__{fn}__a1b2c3`), so the
        # name-scoped reading this function documents has to admit those too;
        # going through the canonical parser alone silently ran the whole
        # variable for exactly the case the panel was used for.
        #
        # One trailing segment only: `fn__{fn}__{suffix}` with no further
        # `__`, so a function named `load` can never claim a config saved for
        # `load__raw`.
        prefix = fn_nodes_prefix(function_name)
        return bare.startswith(prefix) and "__" not in bare[len(prefix) :]

    merged: dict[str, dict] = {}
    source: dict[str, str] = {}
    for nid, config in sorted(pipeline_store.get_node_configs(db).items()):
        if not _matches(nid):
            continue
        for param, raw in ((config or {}).get("columnSelections") or {}).items():
            sel = _cs.normalize(raw)
            if sel is None:
                continue
            previous = merged.get(param)
            if previous is not None and previous != sel:
                logger.warning(
                    "[execution] parameter %r has conflicting column "
                    "selections: %s (node %s) vs %s (node %s) — keeping the "
                    "first. Configure the two call sites' Inputs sections to "
                    "agree, or run them as separate nodes.",
                    param,
                    _cs.describe(previous),
                    source.get(param),
                    _cs.describe(sel),
                    nid,
                )
                continue
            merged[param] = sel
            source[param] = nid

    if not merged:
        # The silent case, made loud: a selection saved on a node that no id
        # in this derivation matches looks exactly like no selection at all,
        # and the run then loads whole tables with nothing in the log to say
        # why. Naming both sides turns that into a one-line diagnosis.
        unmatched = sorted(
            nid
            for nid, config in pipeline_store.get_node_configs(db).items()
            if (config or {}).get("columnSelections")
        )
        if unmatched:
            logger.info(
                "[execution] '%s': no saved column selection applies — "
                "selections exist on node(s) %s, and this derivation asked "
                "for %s%s. If the run loads whole tables and the panel shows "
                "a selection, these two id sets are why.",
                function_name or "?",
                unmatched,
                sorted(wanted) or "(no node ids)",
                f" plus any fn__{function_name}__* id" if function_name else "",
            )
    return merged


def _attach_column_selections(
    db,
    node_ids,
    targets: list[dict],
    function_name: str = "",
) -> list[dict]:
    """Stamp the column selections saved on *node_ids* onto every target's bindings.

    Modelled directly on :func:`_attach_db_path_inputs`. Since 2026-09-19
    history DOES carry a call's selection (``_invocation_input.selector``,
    surfaced as ``pipeline_variants[].selectors`` and stamped on the bindings
    as their default in :func:`_attach_db_path_inputs`); what is saved on the
    node is the user's OVERRIDE of it, applied here on top.

    Node-scoped only: called from :func:`derive_target_for_node` with the
    node clicked, so two call sites of one name stay independent. A run by
    function name (:func:`derive_fn_targets`) is the union of node-scoped
    derivations over the function's canvas nodes, so each node's own
    selection still applies; a config saved under an id that is no canvas
    node applies to nothing (2026-11-01, user decision).
    """
    if not targets:
        return targets
    from scistack_gui.domain import column_selection as _cs

    selections = column_selections_for_nodes(db, node_ids)
    if not selections:
        return targets

    context = f"'{function_name}'" if function_name else ""
    for t in targets:
        t["bindings"] = _cs.apply_to_bindings(
            t.get("bindings"), selections, context=context
        )

    # One line per parameter, not per target: its ABSENCE is the diagnostic
    # when a selection shows in the panel and the run loads whole tables, and
    # N identical lines per derivation make that harder to see, not easier.
    for param, sel in sorted(selections.items()):
        logger.info(
            "[execution] '%s': '%s' restricted to %s (%s) on %d target(s)",
            function_name or "?",
            param,
            _cs.describe(sel),
            (sel["columns"] or "all data columns") if _cs.selects_columns(sel) else "derived-key filter",
            len(targets),
        )
    return targets


def _attach_colname_inputs(
    db, node_id: str, targets: list[dict], function_name: str = ""
) -> list[dict]:
    """Bind the node's stated ColName parameters on every target.

    Runs AFTER :func:`_attach_column_selections`, because the iterate input
    a ColName needs may come from the node's own column selection. Reads the
    ``colNameInputs`` the node's canvas resolves (``get_node_config``: the
    node's scope over ``global``) — node-scoped, so two call sites of one
    function name keep their own. History never records ColName (scidb keeps
    it out of version keys), so this statement is the only source and is
    re-applied on every run. Rules: ``domain/colname_inputs.apply_to_target``.
    """
    if not targets:
        return targets
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain import colname_inputs as _cn
    from scistack_gui.domain.edge_resolver import BINDING_COLNAME

    params = _cn.normalize(
        (pipeline_store.get_node_config(db, node_id) or {}).get("colNameInputs")
    )
    if not params:
        return targets
    context = f"'{function_name or '?'}' (node {node_id})"
    out = [_cn.apply_to_target(t, params, context=context) for t in targets]
    # One line per derivation: its ABSENCE is the diagnostic when the panel
    # shows ColName and the function receives nothing for that argument.
    logger.info(
        "[execution] %s: ColName stated for %s; bound on %d of %d target(s)",
        context,
        params,
        sum(
            1
            for t in out
            if any(
                (t.get("bindings") or {}).get(p, {}).get("kind") == BINDING_COLNAME
                for p in params
            )
        ),
        len(out),
    )
    return out


def _attach_pathoutput_inputs(
    db, node_id: str, targets: list[dict], function_name: str = ""
) -> list[dict]:
    """Bind the node's stated output paths (``pathOutputs``) on every target.

    The twin of :func:`_attach_colname_inputs`, for the same reasons: the
    statement is node-scoped, history never records a PathOutput (scidb keeps
    it out of version keys), so the statement is the only source and is
    re-applied on every run. Rules: ``domain/pathoutput_inputs.apply_to_target``.
    """
    if not targets:
        return targets
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain import pathoutput_inputs as _po

    from scidb import function_role

    config = pipeline_store.get_node_config(db, node_id) or {}
    stated = _po.normalize(config.get("pathOutputs"))
    names = dict(config.get("pathOutputNames") or {})
    formats = dict(config.get("pathOutputFormats") or {})
    context = f"'{function_name or '?'}' (node {node_id})"
    if function_role(function_name) == "plot":
        output = _figure_output(function_name, targets[0], stated, names, formats)
        if output is None:
            logger.info(
                "[execution] %s: no path for its figure yet, a required argument is unfilled",
                context,
            )
            return targets
        stated, names = {output["param"]: output["template"]}, {output["param"]: output["name"]}
        formats = {output["param"]: output["formats"]}
    if not stated:
        return targets
    out = [_po.apply_to_target(t, stated, context=context, names=names, formats=formats) for t in targets]
    # Its ABSENCE is the diagnostic when a plot_ node fails with "no path was
    # resolved" although the panel shows a template.
    logger.info(
        "[execution] %s: output path(s) stated %s, names %s, file types %s on %d target(s)",
        context,
        stated,
        names or "(the function's default)",
        {p: f for p, f in formats.items() if f} or "(the path's own)",
        len(out),
    )
    return out


def _figure_output(function_name: str, target: dict, stated, names, formats) -> "dict | None":
    """``pathoutput_inputs.figure_output`` for one run target."""
    from scistack_gui.domain.pathoutput_inputs import figure_output
    from scistack_gui.project import registry
    from scistack_gui.services.graph_service import fn_params_from_registry

    return figure_output(
        function_name,
        registry.python_function(function_name),
        fn_params_from_registry(function_name),
        {*(target.get("bindings") or {}), *(target.get("constants") or {}),
         *(target.get("input_types") or {}),
         # Fed by glue, even one with no source: never free for a path.
         *(target.get("glue_chains") or {})},
        stated,
        names,
        formats,
    )


def _attach_stated_inputs(
    db, node_id: str, targets: list[dict], function_name: str = ""
) -> list[dict]:
    """Every per-node input statement that is not an edge, in order: ColName
    (after column selections, which it may need), then output paths."""
    return _attach_pathoutput_inputs(
        db,
        node_id,
        _attach_colname_inputs(db, node_id, targets, function_name),
        function_name,
    )


def hidden_values_for_node(db, node_id: "str | None") -> dict[str, set[str]]:
    """{declared Parameter name: {hidden values}} (the ``ConstantNode.tsx``
    checkbox) for a run of *node_id*: each Parameter's unticked values come
    from the canvas of the Parameter occurrence that feeds the node, traced
    through submodule ports (``Visibility.hidden_values_for_node``). Unticking
    a value on a Parameter on main reaches a step inside a submodule.

    With no node (the name-scoped fallback) there is no canvas, so every
    canvas's hidden values apply."""
    from scistack_gui.domain.visibility import Visibility

    if not node_id:
        return Visibility.load(db).hidden_values_any_canvas()
    view = effective_edges(db, run_scope(db, node_id), caller=f"hidden_values({node_id})")
    return view.visibility.hidden_values_for_node(node_id, view.wiring_list)


def _edge_targets(resolved, constants: dict) -> list[dict]:
    """Targets built from the wiring alone, for one combination of argument
    values no recorded run has: one per output, each carrying the edge-derived
    bindings so ``build_run_inputs`` can resolve them."""
    # ``input_types`` rides along as the display/wire view of the variable
    # bindings (run metadata, node params); ``bindings`` is the source of
    # truth every identity and execution path reads.
    #
    # ``glue_chains`` is a property of the target's INPUT BINDING, never a
    # step of its own — a glue node has no run button and no run state, and
    # ``build_backend_pipeline`` must never emit a StepSpec for one (D5).
    base = {
        "bindings": resolved.bindings,
        "input_types": resolved.input_types,
        "glue_chains": dict(resolved.glue_chains),
        # {param: {glue: {glue arg: binding}}}: the glue's extra inputs
        # (domain/glue_extras.py), resolved to values by build_run_glue.
        "glue_extras": resolved.glue_extras,
    }
    return [{**base, "output_type": out, "constants": dict(constants)} for out in resolved.output_types]


def _document_function_nodes(db, function_name: str) -> list[str]:
    """Stored function-node rows labelled *function_name*, every scope, that
    are not hidden in their own scope. The name-scoped run's node set."""
    from scistack_gui.domain.visibility import Visibility
    from scistack_gui.stores import pipeline_store

    manual_nodes = pipeline_store.get_manual_nodes(db)
    vis = Visibility.load(db, manual_nodes)
    out = []
    for nid, meta in sorted(manual_nodes.items()):
        if meta.get("type") != "functionNode" or meta.get("label") != function_name:
            continue
        if vis.node_hidden(nid):
            continue
        out.append(nid)
    return out


def ensure_document(db, scope: "str | None" = None, *, reason: str) -> None:
    """Build *scope*'s graph (without run states) so canvas adoption has stored
    whatever history holds that the document does not yet.

    For a run path reached before any canvas was built since the last script
    run (a test, the CLI, a run request from a stale tab): it would otherwise
    find history the document does not hold and run nothing. The build is the
    ONE place adoption happens, so this asks it rather than adopting here.
    """
    from scistack_gui.services.graph_service import build_graph

    scope = scope or ROOT_SCOPE
    logger.info("[execution] building %s's canvas so adoption is current (%s)", scope, reason)
    build_graph(db, scope, run_states=False)


def _target_key(t: dict) -> str:
    return json.dumps(
        [
            t.get("output_type"),
            constants_identity_key(t.get("constants")),
            t.get("bindings") or {},
            t.get("glue_chains") or {},
            t.get("glue_extras") or {},
        ],
        sort_keys=True,
        default=str,
    )


def derive_fn_targets(db, function_name: str) -> list[dict]:
    """The for_each target(s) of every stored function node labelled
    *function_name*: the NAME-scoped run (no node named).

    Since 2026-10-22 (plan-canvas-as-document Stage 4) this is exactly the
    union of :func:`derive_target_for_node` over those nodes, so the
    name-scoped and node-scoped runs can no longer disagree. The name-scoped
    path used to run history's recorded wirings with the drawn edges spliced in
    (``reconcile_manual_inputs``, deleted) and fall back to inferring from
    hand-placed nodes' edges, a second derivation of what a node runs.

    Returns ``[]`` when no stored node has that label (after making adoption
    current: :func:`ensure_document`). Duplicate targets (two nodes stating
    the same wiring) are kept once.
    """
    node_ids = _document_function_nodes(db, function_name)
    if not node_ids:
        ensure_document(db, ROOT_SCOPE, reason=f"name-scoped run of '{function_name}'")
        node_ids = _document_function_nodes(db, function_name)
    if not node_ids:
        logger.warning(
            "[execution] '%s': no function node with that label is on any canvas "
            "— no targets derivable",
            function_name,
        )
        return []
    out: list[dict] = []
    seen: set[str] = set()
    for nid in node_ids:
        for t in derive_target_for_node(db, nid):
            key = _target_key(t)
            if key in seen:
                continue
            seen.add(key)
            out.append(t)
    logger.info(
        "[execution] '%s' (name-scoped): %d target(s) from %d stored node(s) %s",
        function_name,
        len(out),
        len(node_ids),
        node_ids,
    )
    return out


def document_disconnected_ports(
    node_id: str,
    hidden_edge_ids,
    resolved,
    manual_nodes: "dict | None" = None,
    port_fed=(),
) -> list[str]:
    """Input ports of *node_id* whose edge is HIDDEN with no visible stored
    edge covering the port: the node is disconnected and must not run.

    The document form of ``graph_builder.hidden_wirings``. Every edge is a
    stored row now, and removing one hides its connection
    (``layout_service.delete_edge``), so the hidden connection ids name the
    node's ports directly (``graph_builder.connection_id``: ``e__{src}__{tgt}
    __{port}``). A port fed by another visible edge is covered. A port that
    is no longer an argument of the node's function is not an input at all
    (``edge_view.removed_argument``), so its hidden edge disconnects nothing.
    An argument in *port_fed* (``EdgeView.port_fed_arguments``: a submodule
    port feeds it, through its default or with nothing connected) is covered
    too: removing the Parameter's line into a port that has a default leaves
    the argument fed by the default, not disconnected.
    """
    from scistack_gui.domain.edge_view import removed_argument
    from scistack_gui.domain.graph_builder import endpoint_ref

    ref = endpoint_ref(node_id, manual_nodes)
    marker = f"__{ref}__"
    covered = set(resolved.bindings) if resolved is not None else set()
    covered |= set(port_fed or ())
    ports: set[str] = set()
    gone: dict[str, list[str]] = {}
    signatures: dict = {}
    for cid in hidden_edge_ids or ():
        if not cid.startswith("e__") or marker not in cid:
            continue
        port = cid.rsplit("__", 1)[-1]
        if not port or port in covered or port in gone:
            continue
        stale = removed_argument(node_id, port, manual_nodes or {}, signatures)
        if stale is not None:
            gone[port] = stale[1]
            continue
        ports.add(port)
    if gone:
        logger.info(
            "[execution] node %s: hidden edge(s) on %s ignored for the "
            "disconnected check: no longer argument(s) of its function (now %s)",
            node_id,
            sorted(gone),
            next(iter(gone.values())),
        )
    return sorted(ports)


def _records_implicit_figure(function_name: str) -> bool:
    """Is *function_name* a Python ``plot_`` step? (MATLAB declares its output.)"""
    from scidb import function_role

    from scistack_gui.matlab import registry as matlab_registry

    return function_role(function_name) == "plot" and not matlab_registry.is_matlab_function(function_name)


def implicit_figure_of(function_name: str, path_output_names) -> "str | None":
    """The type a Python ``plot_`` step's figure is recorded into, or None for
    any other step. *path_output_names*: the node's ``pathOutputNames``."""
    if not _records_implicit_figure(function_name):
        return None
    from scidb import implicit_figure_type_name

    return implicit_figure_type_name(function_name, path_output_names)


def with_implicit_figure(db, node_id: str, function_name: str, resolved):
    """*resolved* with the output a Python ``plot_`` step has without one being
    drawn: the implicit type its figure is recorded into (docs/claude/
    plotting-leaf-nodes.md), named by :func:`implicit_figure_of`.

    Until 2026-12-15 nothing did, so a ``plot_`` node dragged onto the canvas
    was refused ("no output line is drawn from it"), and one with a line was
    refused by scidb (a ``plot_`` step takes no ``outputs=``). A drawn line is
    kept, and scidb says what is wrong with it. MATLAB steps still declare
    their output."""
    from dataclasses import replace

    from scistack_gui.stores import pipeline_store

    if resolved.output_types or not _records_implicit_figure(function_name):
        return resolved
    names = (pipeline_store.get_node_config(db, node_id) or {}).get("pathOutputNames")
    implicit = implicit_figure_of(function_name, names)
    logger.debug("[execution] node %s: '%s' records its figure as %s", node_id, function_name, implicit)
    return replace(resolved, output_types=[implicit])


def _tabs_differ_blocker(db, node_id: str, view) -> "str | None":
    """Why a step of a submodule on several tabs has no one wiring to run: the
    tabs connect it differently and the request named none of them (opened from
    the sidebar; user decision D2, 2026-12-23). Never a guess, and never all of
    them together."""
    from scistack_gui.ids import strip_placement

    differ = view.tabs_differ.get(strip_placement(node_id))
    if not differ:
        return None
    from scistack_gui.stores import pipeline_store

    names = {p["pipeline_id"]: p["name"] for p in pipeline_store.list_pipelines(db)}
    said = "; ".join(
        f"{port}: " + ", ".join(
            f"{' + '.join(refs)} on '{names.get(tab, tab)}'" for tab, refs in by_tab.items()
        )
        for port, by_tab in differ.items()
    )
    return (
        "its submodule is on several tabs that connect it differently "
        f"({said}). Open the submodule from the tab you want to run"
    )


def _wiring_blocker(db, node_id: str, function_name: str, view, resolved) -> "str | None":
    """THE reason a stored function node's wiring runs nothing, or None.
    Logged at INFO; the text is user-facing (:func:`no_target_reason`).

    A port with nothing connected is checked BEFORE the hidden-edge rule: when
    a submodule port feeds the argument, "nothing is connected to the port" is
    the thing to fix, and the hidden inner edge it replaced is not.
    """
    open_arguments = view.open_arguments(node_id)
    tabs_differ = _tabs_differ_blocker(db, node_id, view)
    if tabs_differ:
        reason = tabs_differ
    elif open_arguments:
        reason = (
            f"argument(s) {', '.join(open_arguments)} come from a submodule input "
            "port that nothing is connected to on the canvas that places it"
        )
    else:
        # The node's own answer (EdgeView.hidden_edge_ids_of_node), the one
        # the canvas colours it by: a route cut at THIS node counts even when
        # another occurrence's line shares its connection id.
        disconnected = document_disconnected_ports(
            node_id, view.hidden_edge_ids_of_node(node_id), resolved, view.manual_nodes,
            port_fed=view.port_fed_arguments(node_id),
        )
        if disconnected:
            reason = (
                f"input(s) {', '.join(disconnected)} were disconnected (the line "
                "was removed and nothing is drawn in its place)"
            )
        elif not resolved.output_types:
            reason = "no output line is drawn from it"
            if _feeds_an_output_port(node_id, view):
                reason += (
                    " (its output goes to a submodule output port that leads to "
                    "no variable on the canvas that places it)"
                )
        else:
            reason = (
                _path_input_blocker(resolved)
                or _parameter_blocker(resolved)
                or _glue_blocker(resolved, view.defaulted_arguments(node_id))
            )
            if reason is None:
                return None
    logger.info(
        "[execution] node %s ('%s'): no targets — %s", node_id, function_name, reason
    )
    return reason


def _feeds_an_output_port(node_id: str, view) -> bool:
    from scistack_gui.domain.ports import OUTPUT_PORT_NODE

    return any(
        e.get("source") == node_id
        and (view.manual_nodes.get(e.get("target") or "") or {}).get("type") == OUTPUT_PORT_NODE
        for e in view.drawn
    )


def no_target_reason(db, node_id: str) -> "str | None":
    """Why :func:`derive_target_for_node` finds nothing to run for *node_id*,
    in words for the user, or None when the wiring itself is runnable (its
    targets may still all be filtered as hidden or never run)."""
    view, meta = _node_meta(db, node_id, caller=f"no_target_reason({node_id})")
    if meta is None:
        return "it is not a stored node on any canvas (refresh the canvas)"
    if meta.get("type") != "functionNode":
        return f"it is a {meta.get('type')}, not a function node"
    function_name = meta.get("label") or node_id
    return _wiring_blocker(
        db, node_id, function_name, view, _stated_wiring(db, node_id, function_name, view)
    )


def _node_meta(db, node_id: str, caller: str):
    """``(edge view of its canvas, its stored row or None)``."""
    from scistack_gui.ids import strip_placement

    view = effective_edges(db, run_scope(db, node_id), caller=caller)
    nodes = view.manual_nodes
    return view, nodes.get(node_id) or nodes.get(str(strip_placement(node_id)))


def _stated_wiring(db, node_id: str, function_name: str, view):
    """What the canvas draws into and out of *node_id*, resolved."""
    from scistack_gui.domain.edge_resolver import resolve_function_edges

    resolved = resolve_function_edges(
        fn_node_ids={node_id},
        manual_edges=view.wiring_list,
        manual_nodes=view.manual_nodes,
        existing_node_labels={},
    )
    return with_implicit_figure(db, node_id, function_name, resolved)


def refuse_unrunnable_steps(db, pipeline_id: str) -> None:
    """Stop a whole-pipeline run, script or export before it starts when one
    of its steps cannot run: a PathInput or Parameter feeding it is not
    declared or has no value, or an input Variable has no data within the
    scope and no earlier step of the pipeline makes it (:func:`run_preflight`).
    Such a step has no targets, so without this the run would leave it out
    and report success. The plan lists it as skipped instead
    (:func:`plan_pipeline`)."""
    from scistack_gui.domain.parameter_values import ParameterValueError

    steps = []
    for step in scope_steps(db, pipeline_id):
        view, meta = _node_meta(
            db, step["node_id"], caller=f"refuse_unrunnable_steps({pipeline_id})"
        )
        if meta is None:
            continue
        logger.debug(
            "[execution] pipeline %s: '%s' (node %s) resolved for tab %s",
            pipeline_id, step["function"], step["node_id"], view.tab or "(none)",
        )
        steps.append((step, view, _stated_wiring(db, step["node_id"], step["function"], view)))
    produced = {t for _s, _v, resolved in steps for t in resolved.output_types}

    problems: list[str] = []
    for step, view, resolved in steps:
        problem = (
            _tabs_differ_blocker(db, step["node_id"], view)
            or _path_input_blocker(resolved)
            or _parameter_blocker(resolved)
            or _glue_blocker(resolved, view.defaulted_arguments(step["node_id"]))
        )
        # Only when it is THE reason: a step cut off from its inputs is
        # skipped for that, whatever its Parameters hold.
        if problem and _wiring_blocker(db, step["node_id"], step["function"], view, resolved) == problem:
            problems.append(f"'{step['function']}': {problem}")
            continue
        problem = run_preflight(
            db, step["node_id"], step["function"], [{"bindings": resolved.bindings}],
            produced=produced,
        )
        if problem:
            problems.append(f"'{step['function']}': {problem}")
    if problems:
        logger.warning("[execution] pipeline %s refused: %s", pipeline_id, problems)
        raise ParameterValueError(f"The pipeline can't run. {'; '.join(problems)}.")


def no_targets_message(db, function_name: str, node_id: "str | None") -> str:
    """THE sentence a run with nothing to run shows the user. The Python run
    (``run_service``) and the MATLAB single-node command
    (``matlab_command_service.generate_matlab_command``) both refuse with it,
    so the same node gets the same answer however it is run.

    A node names its own blocker (:func:`no_target_reason`: a port with
    nothing connected, a removed line, no output); a run by name falls back
    to the hidden-edge check (:func:`disconnected_reason`).
    """
    reason = (no_target_reason(db, node_id) if node_id else None) or disconnected_reason(
        db, function_name, node_id
    )
    if reason:
        return f"'{function_name}' can't run: {reason}."
    return (
        f"No pipeline history or output connections found for '{function_name}'. "
        "Connect it to an output variable node first."
    )


def derive_target_for_node(db, node_id: str) -> list[dict]:
    """The for_each target(s) that ONE stored function node represents.

    **From the document** (plan-canvas-as-document Stage 4, user decision D1
    2026-10-22). The node's STORED edges decide what runs:

    1. its stated wiring is computed from its stored edges, nothing else;
    2. its Parameters' CURRENT values decide the combinations
       (``domain.parameter_values``, the owner). History never chooses a value;
    3. a combination the wiring already ran reuses its recorded rows, with
       their exact typed constants, column selectors and AcrossVariants pooling
       (no superfluous re-runs). Any other is built from the edges.

    A node with a hidden input and no visible edge on that port is
    disconnected and runs nothing (:func:`document_disconnected_ports`), and so
    is one fed by a submodule port with nothing connected, or by a Parameter
    with no declared value (:func:`_wiring_blocker` says which).

    What is gone: running a node's last RECORDED wiring (``_node_wiring``'s
    current shape) with the drawn edges spliced in. Under adoption every node
    on a canvas is a stored row with stored edges, so the recorded wiring is
    something to compare against, not something to execute.

    Returns ``[]`` for anything that is not a stored function node (after one
    attempt to make adoption current), or when nothing is derivable. Every
    returned target has already been filtered against hidden constant values.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain.edge_resolver import resolve_function_edges
    from scistack_gui.domain.graph_builder import wiring_id
    from scistack_gui.domain.variant_resolver import filter_hidden_constant_value_targets
    from scistack_gui.ids import strip_placement

    # The clicked node's canvas decides which history-edge hides its own
    # wiring is matched against (decision a, plan-unified-edge-model); stored
    # edges and Parameter values are judged on their own canvases
    # (domain.visibility), so an edge hidden in another hypothesis tab does
    # not disconnect this node, and a value unticked on the Parameter that
    # feeds it through a submodule port does exclude it.

    def _view():
        return effective_edges(
            db, run_scope(db, node_id), caller=f"derive_target_for_node({node_id})"
        )

    view = _view()
    bare = str(strip_placement(node_id))
    meta = view.manual_nodes.get(node_id) or view.manual_nodes.get(bare)
    if meta is None and bare.startswith(FN_ID_PREFIX):
        # A function node history knows but the document does not hold yet:
        # a run reached before any build adopted it.
        ensure_document(db, run_scope(db, node_id), reason=f"run of {node_id}")
        view = _view()
        meta = view.manual_nodes.get(node_id) or view.manual_nodes.get(bare)
    if meta is None:
        logger.warning(
            "[execution] node %s: no targets — it is not a stored node on any "
            "canvas (refresh the canvas; a node from a run is stored when a "
            "build adopts it)",
            node_id,
        )
        return []
    if meta["type"] != "functionNode":
        logger.info(
            "[execution] node %s: no targets — it is a %s, not a function node",
            node_id,
            meta["type"],
        )
        return []
    function_name = meta["label"]
    manual_nodes = view.manual_nodes
    all_edges = view.wiring_list
    hidden_values = view.visibility.hidden_values_for_node(node_id, all_edges)

    resolved = resolve_function_edges(
        fn_node_ids={node_id},
        manual_edges=all_edges,
        manual_nodes=manual_nodes,
        existing_node_labels={},
    )
    resolved = with_implicit_figure(db, node_id, function_name, resolved)
    if _wiring_blocker(db, node_id, function_name, view, resolved) is not None:
        return []
    # Arguments fed by a submodule port with nothing connected that has a
    # default (ports.Wiring.defaulted_inputs): the default is the value, a
    # constant like any Parameter-fed one (docs/claude/defaults-and-port-defaults.md).
    port_defaults = {arg: d.value for arg, d in view.defaulted_arguments(node_id).items()}
    if port_defaults:
        logger.info(
            "[execution] node %s ('%s'): argument(s) fed by a port default: %s",
            node_id, function_name,
            {arg: f"{d.port}={d.value!r}" for arg, d in view.defaulted_arguments(node_id).items()},
        )
    # The variable_types_view shape — the same one record_dispatch_wirings
    # hashes, and the one history records.
    stated_inputs = {p: t for p, t in resolved.input_types.items() if t}
    stated_wiring = wiring_id(
        function_name,
        stated_inputs,
        set(resolved.output_types),
        resolved.path_input_params,
    )

    # Live rows only (plan-live-view Stage 3): a recorded row adds its exact
    # detail to a target, and only a row the database still holds describes
    # a call worth repeating. A cleared, deleted or superseded call is built
    # from the stored edges and the node's settings, like a first run.
    all_variants = db.list_pipeline_variants(include_history=False)
    # Bind first, so every filter below sees the target's real wiring rather
    # than an empty one.
    fn_variants = _attach_db_path_inputs(
        db,
        function_name,
        [v for v in all_variants if v["function_name"] == function_name],
    )
    # Each variant's wiring from the ONE owner the canvas uses (the call
    # site's outputs split by Run claims).
    pi_by_call = _db_path_input_params(db, function_name)
    candidate_wirings = history_variant_wirings(db, function_name, fn_variants, pi_by_call)
    matching = [v for v, wid in candidate_wirings if wid == stated_wiring]
    logger.info(
        "[execution] node %s ('%s') from tab %s: stated wiring %s (inputs=%s, outputs=%s, "
        "path inputs=%s) — %d recorded row(s) of it among %d of this function%s",
        node_id,
        function_name,
        view.tab or "(none)",
        stated_wiring,
        stated_inputs,
        sorted(resolved.output_types),
        resolved.path_input_params,
        len(matching),
        len(candidate_wirings),
        "" if matching else "; first run of this wiring",
    )
    from scistack_gui.domain.edge_resolver import parameter_binding
    from scistack_gui.domain.parameter_values import combinations, ran_with
    from scistack_gui.project import registry

    # What the node states now. A recorded row may name another Parameter (the
    # node was rewired to one with the same value); hides are looked up by it.
    stated_params = {a: parameter_binding(n) for a, n in resolved.parameter_params.items()}
    pooled = RunOptions.from_config(
        (pipeline_store.get_node_config(db, node_id) or {}).get("runOptions")
    ).across_variants
    context = f"node {node_id} ('{function_name}')"
    targets: list[dict] = []
    for combination in combinations(
        resolved.parameter_params,
        registry.get_parameters_registry(),
        port_defaults,
        log_context=context,
    ):
        rows = [r for r in matching if ran_with(r.get("constants") or {}, combination)]
        # Diagnostics for plan-live-view Stage 3: a combination matched by a
        # history-only row, or by more than one row, is the case to look at.
        history_rows = [r for r in rows if not r.get("live_record_count", 1)]
        if history_rows or len(rows) > 1:
            logger.info(
                "[execution] %s: %r matched %d recorded row(s), %d history only "
                "(no live data): %s. Run options come from the node, not the row.",
                context,
                combination,
                len(rows),
                len(history_rows),
                [(r.get("call_id"), r.get("run_options"), r.get("live_record_count")) for r in rows],
            )
        if not rows:
            logger.info("[execution] %s: %r has not run; built from the edges", context, combination)
            targets += _apply_node_pooling(_edge_targets(resolved, combination), pooled, context)
            continue
        # A recorded row has the stated wiring's types by construction (equal
        # wiring ids); what it adds is the exact recorded detail. Glue chains
        # come from the stored edges when the row did not record one.
        for t in rows:
            t["bindings"] = {**(t.get("bindings") or {}), **stated_params}
            if resolved.glue_chains and not t.get("glue_chains"):
                t["glue_chains"] = dict(resolved.glue_chains)
            # Extras are bindings, which only the canvas has; history records
            # their values. The canvas's win, as for the chain itself.
            # Never keep the recorded ones: they are plain values, and
            # build_run_glue reads bindings (a re-run crashed on 2000.0.get).
            recorded_extras = t.pop("glue_extras", None)
            if recorded_extras or resolved.glue_extras:
                logger.info("[execution] %s: glue extras from the canvas %s (recorded: %s)",
                            context, resolved.glue_extras, recorded_extras)
            t["glue_extras"] = resolved.glue_extras
            targets.append(t)
    stale = len(matching) - sum(1 for t in targets if any(t is m for m in matching))
    if stale:
        logger.info(
            "[execution] %s: %d recorded row(s) ran with arguments or values that "
            "are no longer current; not run again: %s (now %s)",
            context,
            stale,
            [m.get("constants") or {} for m in matching if not any(t is m for t in targets)],
            [t["constants"] for t in targets],
        )
    return _attach_stated_inputs(
        db,
        node_id,
        _attach_column_selections(
            db,
            {node_id},
            filter_hidden_constant_value_targets(
                _attach_declared_values(targets, port_defaults), hidden_values
            ),
            function_name,
        ),
        function_name,
    )


def _attach_declared_values(targets: list[dict], port_defaults: dict) -> list[dict]:
    """Stamp each target with ``declared_values`` (``{argument: value}``):
    the port defaults it runs with, so a run states them to scidb's
    ``declared_spelling`` and MATLAB's 6.0 is recorded as the declared 6.
    Absent when the node has none."""
    if port_defaults:
        for t in targets:
            t["declared_values"] = dict(port_defaults)
    return targets


def declared_values_of(targets: list[dict]) -> "dict | None":
    """The ``declared_values=`` for a call made from *targets* (one node's,
    so they agree), or ``None``."""
    merged: dict = {}
    for t in targets:
        merged.update(t.get("declared_values") or {})
    return merged or None


def _apply_node_pooling(targets: list[dict], pooled, log_context: str) -> list[dict]:
    """Mark the node's ``across_variants`` inputs as pooled on targets built
    from its edges. A recorded row already carries its pooling on the binding
    (``_attach_db_path_inputs``); a target built from edges (never run, or
    after a clear-data) gets it from the node's run options, which adoption
    copies from the recorded runs (``services.adoption.recorded_node_settings``).
    """
    pooled = set(pooled or ())
    if not pooled or not targets:
        return targets
    from scistack_gui.domain.edge_resolver import BINDING_VARIABLE

    applied: set[str] = set()
    out = []
    for t in targets:
        bindings = dict(t.get("bindings") or {})
        for param in pooled:
            b = bindings.get(param)
            if b and b.get("kind") == BINDING_VARIABLE and not b.get("pool_variants"):
                bindings[param] = {**b, "pool_variants": True}
                applied.add(param)
        out.append({**t, "bindings": bindings})
    missing = sorted(pooled - {p for t in out for p in (t.get("bindings") or {})})
    logger.info(
        "[execution] %s: inputs %s pool every variant (AcrossVariants, from the "
        "node's run options)%s",
        log_context,
        sorted(applied) or sorted(pooled),
        f"; not an input of this node: {missing}" if missing else "",
    )
    return out


def record_dispatch_wirings(
    db, node_id: "str | None", function_name: str, targets: list[dict], run_id: "str | None"
) -> int:
    """Record, at dispatch, which wiring(s) the node being run will produce.

    **The first half of D-2026-09-22-2.** For a GUI-started run there is
    nothing to infer: the GUI already holds the node id — it is in the run
    request — so the association is written now, and the graph build that
    happens after the run finds the new wiring already claimed. No duplicate
    node can form, no statement is stranded, and no repair path runs.

    Inference (``domain.node_identity`` rule 2) exists only for what this
    cannot cover: a script or a terminal MATLAB run, which carries no node id.

    Computed from the targets AFTER reconciliation, so it is the wiring the
    run will actually record — history's bindings with the edges the user drew
    substituted in — rather than the one history currently holds.

    **It raises.** An unrecorded dispatch means the next build cannot tell
    which node produced these records, and the answer it reaches instead is a
    guess — about which node is green, which one a click runs, and which one
    your settings apply to. Letting the run proceed anyway would write records
    nothing can attribute; refusing is the honest outcome.
    """
    if not node_id or not targets:
        return 0
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import node_wiring as _node_wiring_store
    from scistack_gui.domain.edge_resolver import (
        BINDING_PATHINPUT,
        bindings_of_kind,
        path_input_arm_bindings,
        variable_arm_inputs,
        variable_types_view,
    )
    from scistack_gui.domain.graph_builder import wiring_id
    from scistack_gui.ids import FN_ID_PREFIX, strip_placement

    # A function node, DB-derived or manual. A manual node's id is already its
    # own allocated id (it got one when the user dragged it in), so it claims
    # its wiring here exactly as a graduated node does — and
    # `graduate_manual_node` carries the row across when it graduates.
    # Anything else (a variable, a Parameter, a glue node) has no wiring.
    if not str(strip_placement(node_id)).startswith(FN_ID_PREFIX):
        return 0

    scope = intent_store.scope_of_node(db, node_id)
    # ONE claim per input shape, covering EVERY output this Run writes for it:
    # the claim is what `scidb.provenance.graph.split_call_site_outputs` later splits
    # the call site's recorded outputs by, so a node run with outputs {A, B}
    # must claim hash(A, B) — two per-output claims would split it into two
    # nodes. Constants are not in a wiring, so constant variants of one shape
    # share the claim (as before). For a one-output node this is the same hash
    # as the per-target claim it replaced.
    outputs_by_shape: dict[str, tuple[dict, dict, set]] = {}
    for target in targets:
        inputs = variable_types_view(target.get("bindings") or {})
        pis = bindings_of_kind(target.get("bindings") or {}, BINDING_PATHINPUT)
        shape = json.dumps([inputs, pis], sort_keys=True, default=str)
        entry = outputs_by_shape.setdefault(shape, (inputs, pis, set()))
        if target.get("output_type"):
            entry[2].add(target.get("output_type"))
    wirings = {}
    for inputs, pis, outputs in outputs_by_shape.values():
        # An EachOf, of variables or of PathInputs, records one wiring PER ARM
        # (each arm records its own name), so claim each — a list-valued shape
        # is a wiring no run ever records, and an unclaimed arm forks a node.
        # Until 2026-12-15 variables were not split here: running a node with
        # two variables on one input left one more node per variable.
        for arm_inputs in variable_arm_inputs(inputs):
            for arm in path_input_arm_bindings(pis):
                wirings[wiring_id(function_name, arm_inputs, outputs, arm)] = sorted(outputs)
    written = 0
    for wiring in sorted(wirings):
        if _node_wiring_store.record(db, node_id, wiring, run_id=run_id, scope=scope):
            written += 1
    logger.info(
        "[execution] run %s on node %s ('%s') claims %d wiring(s) %s "
        "(%d new) — recorded at dispatch so the next graph build attributes "
        "the run to THIS node",
        run_id,
        node_id,
        function_name,
        len(wirings),
        {w: outs for w, outs in sorted(wirings.items())},
        written,
    )
    return written


def disconnected_reason(db, function_name: str, node_id: "str | None" = None) -> "str | None":
    """Human-readable reason *function_name* (or one specific node's own
    wiring, if ``node_id`` is given) can't run right now because a
    required input edge is hidden — None if it's runnable, INCLUDING the
    case where it simply has no DB history yet (a different, unrelated
    situation the caller already messages separately).

    Cheap, independent of ``derive_fn_targets``/``derive_target_for_node``
    (which already silently exclude disconnected targets) — this exists so
    callers that get an empty target list can tell "disconnected" apart
    from "never run" and surface the right explicit error (see services/run_service.py).
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain.graph_builder import (
        inbound_edge_candidates_by_handle,
        manual_edge_handle_index,
    )
    from scistack_gui.ids import parse_fn_node_id


    # Same scope rule as the run it explains (derive_target_for_node).
    view = effective_edges(
        db,
        run_scope(db, node_id),
        caller=f"disconnected_reason({function_name}, {node_id})",
    )
    # A named node is judged by its own answer, as on the canvas
    # (EdgeView.hidden_edge_ids_of_node). With no node there is no occurrence
    # to ask about: every canvas's hidden connections (scope None).
    hidden_edge_ids = (
        view.hidden_edge_ids_of_node(node_id) if node_id else set(view.hidden_edge_ids)
    )
    if not hidden_edge_ids:
        return None

    # The document rule first: the one derive_target_for_node applies
    # (document_disconnected_ports), on the node named or on every stored
    # node of this function.
    from scistack_gui.domain.edge_resolver import resolve_function_edges

    for nid in [node_id] if node_id else _document_function_nodes(db, function_name):
        resolved = resolve_function_edges(
            fn_node_ids={nid},
            manual_edges=view.wiring_list,
            manual_nodes=view.manual_nodes,
            existing_node_labels={},
        )
        ports = document_disconnected_ports(
            nid, hidden_edge_ids, resolved, view.manual_nodes,
            port_fed=view.port_fed_arguments(nid),
        )
        if ports:
            return (
                f"input '{ports[0]}' is disconnected — reconnect it before running"
            )

    manual_index = manual_edge_handle_index(view.wiring_list)

    # Hidden edge ids and drawn edges are keyed by the NODE, which no longer
    # encodes its wiring (docs/claude/node-identity.md) — so every lookup below
    # needs the node's TOKEN, not the variant's wiring.
    #
    # Node-scoped: the node is named, so its token is its id's suffix and it is
    # asked about its CURRENT wiring only — the same pair
    # `derive_target_for_node` runs with, so "why can't this run" is answered
    # about the shape that would actually run.
    #
    # Name-scoped: no node is named, so each variant's wiring is mapped to
    # whichever node holds it. Without that the candidate edge ids are built
    # under the wiring, match no stored hide, and the caller reports "no
    # pipeline history" for a function that is in fact disconnected.
    from scistack_gui.stores import node_wiring as _node_wiring_store

    node_wiring_now: "str | None" = None
    node_token = None
    token_for = _node_wiring_store.token_resolver(db)
    if node_id:
        parsed = parse_fn_node_id(node_id)
        if parsed is not None:
            node_token = parsed[1]
            node_wiring_now = _node_wiring_store.current_wiring(db, node_id)

    all_variants = db.list_pipeline_variants(include_history=False)  # live, as derive_target_for_node
    pi_by_call = _db_path_input_params(db, function_name)
    # The same owner derive_target_for_node matches with (the call site's
    # outputs split by Run claims), so "why can't this run" is asked about
    # exactly the wirings a Run would consider.
    for v, wid in history_variant_wirings(
        db,
        function_name,
        [v for v in all_variants if v["function_name"] == function_name],
        pi_by_call,
    ):
        if node_wiring_now is not None and wid != node_wiring_now:
            continue
        key = node_token or token_for(function_name, wid)
        # The one owner of a wiring's inbound connection ids (variables first,
        # then Parameters, named by their DECLARED name).
        candidates = inbound_edge_candidates_by_handle(
            function_name,
            key,
            v.get("input_types") or {},
            const_names=list((v.get("constants") or {}).keys()),
            parameter_names=v.get("parameter_names"),
        )
        for candidate, handle in candidates.items():
            if candidate in hidden_edge_ids and (function_name, key, handle) not in manual_index:
                return (
                    f"input '{handle_name(handle)}' is disconnected — reconnect it "
                    "before running"
                )
    return None


@asked_from_its_tab
def disconnected_report_entries(db, pipeline_id: str) -> list[dict]:
    """Synthetic report entries (compatible in shape with scidb's
    Pipeline.last_run_report) for functions in *pipeline_id*'s scope that
    won't actually run because a required input is disconnected (direct)
    or because an upstream producer is (cascaded) — computed independently
    of the compiled scidb.Pipeline and merged into the response by
    run_pipeline/plan_pipeline, never mutating scidb's own report object
    (this "disconnected" concept is GUI-authored state, scistack-gui's own
    layer — see plan-edge-hide-delete.md).
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.services.graph_service import (
        build_aggregate,
        ensure_node_identities,
        identity_for_view,
    )
    from scistack_gui.domain.graph_builder import (
        hidden_wirings,
        inbound_edge_candidates_by_handle,
        wirings_downstream_of,
    )


    # Each node is judged by its OWN canvas's hides (a pipeline run reaches
    # into submodules), the same rule the canvas colours by.
    view = effective_edges(
        db, pipeline_id, caller=f"disconnected_report_entries({pipeline_id})"
    )
    hidden_edge_ids = set(view.hidden_edge_ids)
    if not hidden_edge_ids and not any(view.visibility.edge_hides.values()):
        return []

    # The SAME aggregate `build_graph` uses. A narrower hand-rolled copy sat
    # here and omitted nothing important by accident — the PathInput
    # resolution was already duplicated line for line — but two copies of a
    # conversion is two chances to drift, and the hidden-edge lookups below
    # only match if this side keys PathInputs exactly as `build_edges` does.
    agg = build_aggregate(db, db.get_aggregated_variants(include_history=True))
    fn_input_params = agg.fn_input_params
    fn_outputs = agg.fn_outputs
    fn_constants = agg.fn_constants
    path_inputs = agg.path_inputs

    manual_edges = view.wiring_list
    manual_nodes = view.manual_nodes
    # Hidden edge ids were stored against the NODE's id, so both sides of
    # every lookup below have to be keyed by the node's token rather than by
    # the wiring — they differ for a node that was rewired and run.
    identity = identity_for_view(db, ensure_node_identities(db), view)[0]
    token_for = identity.token
    seed = hidden_wirings(
        fn_input_params, fn_outputs, fn_constants, path_inputs, hidden_edge_ids,
        token_for,
        manual_edges=manual_edges,
        manual_nodes=manual_nodes,
        is_current=identity.is_current,
        fn_parameter_names=agg.fn_parameter_names,
        hidden_edge_ids_of=view.hidden_edge_ids_of_node,
        # Only DEFAULTED port arguments are covered here, on purpose: this
        # report asks "can it run?". A step fed by a port default can; one fed
        # by an input port with nothing connected and no default can't. The
        # canvas passes both (EdgeView.port_fed_arguments), because the step
        # itself is connected (#27); the reason below names the open port.
        open_arguments=lambda nid: sorted(view.defaulted_arguments(nid)),
    )
    if not seed:
        return []
    downstream = wirings_downstream_of(
        fn_input_params, fn_outputs, seed, path_inputs, token_for
    )

    scope_labels = set(_scope_function_labels(db, pipeline_id, identity))

    def _entry(fn: str, reason: str) -> dict:
        return {
            "step": fn,
            "label": fn,
            "pipeline": pipeline_id,
            "completed": 0,
            "failed": 0,
            "no_data": 0,
            "total": 0,
            "cancelled": False,
            "skipped": True,
            "skip_reason": reason,
        }

    from scistack_gui.domain.graph_builder import manual_edge_handle_index

    manual_index = manual_edge_handle_index(manual_edges)

    entries: list[dict] = []
    seen_labels: set[str] = set()
    for fn, wid in sorted(seed):
        if fn not in scope_labels or fn in seen_labels:
            continue
        seen_labels.add(fn)
        reason = "required input disconnected"
        open_args = view.open_arguments(fn_node_id(fn, wid))
        if open_args:
            entries.append(_entry(
                fn,
                f"input(s) {', '.join(open_args)} come from a submodule input port "
                "with nothing connected",
            ))
            continue
        hidden_for_node = view.hidden_edge_ids_of_node(fn_node_id(fn, wid))
        for fkey, params in fn_input_params.items():
            if fkey[0] != fn:
                continue
            candidates = inbound_edge_candidates_by_handle(
                fn,
                wid,
                params,
                const_names=fn_constants.get(fkey, set()),
                parameter_names=agg.fn_parameter_names.get(fkey),
            )
            for candidate, handle in candidates.items():
                if candidate in hidden_for_node and (fn, wid, handle) not in manual_index:
                    reason = f"input '{handle_name(handle)}' disconnected"
                    break
        entries.append(_entry(fn, reason))
    for fn, _wid in sorted(downstream):
        if fn not in scope_labels or fn in seen_labels:
            continue
        seen_labels.add(fn)
        entries.append(_entry(fn, "upstream input unavailable"))

    if entries:
        logger.info(
            "[execution] scope %s: %d function(s) skipped (disconnected/cascaded)",
            pipeline_id,
            len(entries),
        )
    return entries


def resolve_combo_call_ids(
    db, function_name: str, node_id: str | None, variant_key: dict
) -> list[str]:
    """Turn one Variants-table row (its constant axes) into the call_id(s)
    to hide/unhide — usually one, occasionally more if multiple output
    types share the same constants. Entries with no computable call_id
    (an unresolved multi-type input) are silently skipped — fail safe, see
    ``variant_resolver.compute_call_id``.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.domain.variant_resolver import constants_match, resolve_target_call_id

    targets = (
        derive_target_for_node(db, node_id)
        if node_id
        else derive_fn_targets(db, function_name)
    )
    matches = [t for t in targets if constants_match(t["constants"], variant_key)]

    # get_node_config reads _node_config (and falls back to the legacy
    # _pipeline_nodes column). The manual-nodes lookup this replaced returned
    # {} for every node that had ever run, so distribute/as_table -- both
    # identity-bearing -- silently defaulted here and the call_id computed
    # below was the one for a call the user had not asked for.
    node_config = pipeline_store.get_node_config(db, node_id) if node_id else {}
    run_opts = node_config.get("runOptions") or {}

    cids: list[str] = []
    for t in matches:
        cid = resolve_target_call_id(function_name, t, RunOptions.from_config(run_opts))
        if cid is not None:
            cids.append(cid)
    return cids


def _hidden_values_for_run(db, node_id: "str | None" = None) -> dict:
    """Hidden Parameter values for the run of *node_id*
    (:func:`hidden_values_for_node`), or {} when no database is
    reachable. Best-effort by design: a missing db means "cannot know what
    is unchecked", and running the full declared set is the safe reading --
    never silently running FEWER combos than declared."""
    if db is None:
        try:
            from scistack_gui.runtime.db import get_db

            db = get_db()
        except Exception as e:
            logger.warning(
                "[execution] no database while resolving hidden Parameter "
                "values (%s) -- running every declared value",
                e,
            )
            return {}
    if db is None:
        return {}
    return hidden_values_for_node(db, node_id)


def _apply_hidden_values(param, name: str, function_name: str, hidden: dict):
    """*param* with its unchecked values removed.

    *name* is the Parameter's DECLARED name — what the node checkbox writes
    into the hidden-value store — not the signature parameter it feeds.

    Matching is ``variant_resolver.is_hidden_value``'s, shared with
    ``filter_hidden_constant_value_targets``: the store holds rendered
    strings while a Parameter holds real ints/floats/strs, and the two
    routes a Parameter can take to execution must apply the same rule.

    Every value unchecked is a contradiction -- the user has excluded the
    whole fan-out yet left the parameter wired -- so it raises rather than
    running the full set or an arbitrary one. Both silent alternatives
    produce records the user explicitly asked not to produce.
    """
    from scidb import Parameter

    from scistack_gui.domain.variant_resolver import is_hidden_value

    hidden_for_name = hidden.get(name, set())
    if not hidden_for_name:
        return param

    kept = [v for v in param.values if not is_hidden_value(v, hidden_for_name)]
    if not kept:
        raise ValueError(
            f"every value of parameter '{name}' is unchecked, so "
            f"'{function_name}' has nothing to run -- re-check at least one "
            f"value on its node."
        )
    if len(kept) == len(param.values):
        return param

    logger.info(
        "[execution] '%s': parameter '%s' running %d of %d declared "
        "value(s) -- %s excluded by unchecked boxes",
        function_name,
        name,
        len(kept),
        len(param.values),
        sorted(hidden_for_name),
    )
    return Parameter(*kept, description=param.description)


def _apply_column_selection(var_cls, sel: "dict | None"):
    """*var_cls*, or a ``scidb.ColumnSelection`` around it when *sel* asks for
    one.

    The two spellings are not interchangeable and the difference is what the
    function receives: ``MyVar[cols]`` passes the column(s) as ONE argument
    (a numpy array for one column, a DataFrame subset for several), while
    ``MyVar.for_columns(cols)`` runs the function once per column and
    reassembles the results into a one-row table with the source column
    names. See docs/claude/for-columns-iteration.md.

    ``for_columns([])`` is legal and means "all data columns, resolved at
    for_each time"; ``MyVar[[]]`` is not a thing the UI can produce, because
    :func:`column_selection.normalize` drops an empty non-iterate selection.

    A derived-key filter (``sel["keep"]``) goes around it: ``scidb.Keep``.
    """
    from scistack_gui.domain import column_selection as _cs

    if sel is None:
        return var_cls
    if sel.get("keep"):
        from scidb import Keep

        columns = {k: v for k, v in sel.items() if k != "keep"}
        return Keep(_apply_column_selection(var_cls, _cs.normalize(columns)), **sel["keep"])
    spec = _cs.selection_spec(sel)
    if sel.get("iterate"):
        return var_cls.for_columns(spec)
    return var_cls[spec]


def run_output_types(
    inputs: dict,
    node_output_types: "list[str] | None",
    output_type: str,
    recorded: "list[list[str]] | None" = None,
) -> list[str]:
    """The output types ONE for_each call of a target writes, in order.

    ``node_output_types`` is the node's handle order, which
    ``domain.output_order`` owns (a run's recorded ``outputs=`` order, else
    the drawn edge order). Every output in one call, in that order, when:

    * a for_columns selection SPLITS its groups across them (group i saves as
      output i; scifor's ``resolve_column_groups`` decides, as in the run); or
    * the function writes them together (``output_order.writes_together``:
      a run recorded two or more of them in one ``outputs=``, or nothing is
      recorded and several are drawn). Before 2026-10-28 a canvas run wrote
      ONE output per call and de-duplication kept one target, so a
      two-output function's second output was never written
      (``test_output_order_diagnostics``).

    Otherwise (runs wrote them separately) the target's single output.
    ``recorded``: the function's recorded orders, newest first.
    """
    from scidb import without_keep
    from scifor.column_selection import SPLIT, ColumnGroupsError, resolve_column_groups

    from scistack_gui.domain.output_order import writes_together

    outputs = [str(t) for t in (node_output_types or []) if t]
    # The orders are the FUNCTION's; another node of it (meanStdStruct for EMG
    # and for XSENS) says nothing about this node's outputs.
    recorded = [r for r in (recorded or []) if set(r) & set(outputs)]
    if recorded and len(recorded[0]) >= 2:
        # An output only OLDER runs wrote (dropped from outputs= since) keeps
        # its handle while its records exist, but the function no longer
        # returns it: not passed. Never-recorded outputs (newly connected)
        # and the newest run's are. Only when the newest run wrote several
        # outputs together: a one-output newest run may be one of a
        # function's SEPARATE runs, which says nothing about the others.
        ever = set().union(*(set(r) for r in recorded))
        stale = [t for t in outputs if t in ever and t not in set(recorded[0])]
        if stale:
            logger.info(
                "[execution] outputs %s were written only by older runs (newest "
                "outputs= %s): not passed to this run",
                stale,
                recorded[0],
            )
            outputs = [t for t in outputs if t not in stale]
            if output_type in stale and outputs:
                output_type = outputs[0]
    if len(outputs) < 2:
        return [output_type]
    if writes_together(outputs, recorded):
        logger.info(
            "[execution] node outputs %s are written together (recorded %s): "
            "one call writes all of them",
            outputs,
            recorded,
        )
        return outputs
    for spec in (inputs or {}).values():
        cs = without_keep(spec)
        cs = cs.data if hasattr(cs, "fixed_metadata") else cs
        if not getattr(cs, "iterate", False) or not hasattr(cs, "groups"):
            continue
        if not cs.columns:
            # for_columns() (every column) never splits: data order would pair it.
            continue
        try:
            mode, _ = resolve_column_groups(list(cs.columns), cs.groups, outputs)
        except ColumnGroupsError as e:
            logger.info("[execution] for_columns grouping not runnable as split: %s", e)
            continue
        if mode == SPLIT:
            logger.info(
                "[execution] for_columns splits across the node's outputs %s: one "
                "call writes all of them",
                outputs,
            )
            return outputs
    return [output_type]


class UnconnectedOutputPortError(ActionableError, ValueError):
    """A declared Python output port has no variable connected, so its
    return value has nowhere to be saved (ports are positional)."""


def port_variables(db, node_id: str, function_name: str, ports: "list[str]") -> "dict[str, str]":
    """``{port: variable}`` for *ports* on one node, by the rule the canvas
    draws with (``domain.output_order.declared_python_ports``: the port's
    edge, a recorded name, a variable of the same name, then position).
    Ports it cannot map are absent; no error here."""
    from scistack_gui.domain.output_order import (
        declared_python_ports,
        recorded_orders,
        recorded_params,
    )

    view = effective_edges(db, run_scope(db, node_id), caller=f"port_variables({function_name})")
    _ports, mapping_by_fn = declared_python_ports(
        {node_id: {"outputPorts": list(ports)}},
        view.manual_nodes,
        set(),
        {function_name: {node_id}},
        view.wiring_list,
        {},
        recorded_orders(db, [function_name]),
        recorded_params(db, [function_name]),
    )
    return mapping_by_fn.get(function_name) or {}


def declared_output_classes(db, node_id: "str | None", function_name: str):
    """``(ports, classes)`` for a Python node whose output ports are declared
    on it (``outputPorts``), or ``None`` when they are not.

    *classes* is each port's connected variable, in PORT order: the
    ``outputs=`` of one canvas run, since port *i* is return value *i*. The
    mapping is ``domain.output_order.declared_python_ports``', the same the
    canvas draws with. A port with no variable refuses the run.
    """
    if not node_id:
        return None
    from scistack_gui.stores import pipeline_store

    ports = (pipeline_store.get_node_config(db, node_id) or {}).get("outputPorts") or []
    if not ports:
        return None
    mapping = port_variables(db, node_id, function_name, ports)
    missing = [p for p in ports if p not in mapping]
    if missing:
        raise UnconnectedOutputPortError(
            f"{function_name}: output port(s) {missing} are not connected to a "
            f"variable. Each port is one return value, in order, so every port "
            f"needs a variable to save to: connect it, or remove the port."
        )
    classes = [mapping[p] for p in ports]
    logger.info(
        "[execution] %s: declared output ports %s save to %s", function_name, ports, classes
    )
    return ports, classes


def _apply_pooling(spec, binding: dict):
    """*spec*, wrapped in ``scidb.AcrossVariants`` when the binding says the
    input pools every variant group into one call (a history-derived target
    whose run recorded ``across_variants``)."""
    if not binding.get("pool_variants"):
        return spec
    from scidb import AcrossVariants

    return AcrossVariants(spec)


def build_run_inputs(
    target: dict, function_name: str, db=None, node_id: "str | None" = None
) -> dict:
    """The for_each ``inputs=`` dict for a derived target: variable-class
    inputs, scalar constants, and any remaining signature params resolved
    via a stored PathInput or Parameter.

    Shared by the per-node Run path (``services/run_service.py``) and the compiled-
    pipeline path (``build_backend_pipeline`` below) — one place instead of
    two independently-drifting copies, which is what let PathInput
    resolution go missing from both for a long time.

    Every input comes from the target's ``bindings`` — one dict, keyed by
    function parameter, each entry tagged ``variable`` / ``pathinput`` /
    ``parameter``, produced by the WIRING (an edge's ``targetHandle`` for a
    never-run node, ``_attach_db_path_inputs`` for one with history). For the
    latter two kinds the ``ref`` is a DECLARED name resolved against the
    registry here; this is the single place a live ``scifor.PathInput`` object
    or a fanned-out ``Parameter`` is ever constructed for execution.

    Scalar ``constants`` stay a separate field, mirroring scidb's own split
    between ``__inputs`` and ``__constants``.

    **The binding is the edge, never the name.** This function used to
    resolve by elimination — whatever signature params were left unfilled
    got looked up by name in the PathInput/Parameter registries, which are
    keyed by DECLARED name — so a PathInput declared ``test_pi`` feeding
    ``read_csv``'s ``filepath_or_buffer`` matched nothing and the function
    silently ran with ``inputs={}``, iterating zero times and writing no
    records while reporting success. A declared name and the parameter it
    fills are simply different things (``graph_builder.build_edges`` has
    encoded both in its PathInput edge ids all along); the registry lookup
    below is therefore by declared name, and the result is bound under the
    parameter name.

    Hidden (unchecked) Parameter values are filtered out here (D6). A
    SCALAR constant is already excluded upstream --
    ``filter_hidden_constant_value_targets`` drops the whole target -- but a
    MULTI-VALUED Parameter is handed to ``for_each`` whole, which then fans
    it out INSIDE scidb, where the GUI's hidden-value state is not visible.
    Without filtering here, unchecking one value of a multi-value Parameter
    looked right in the UI and still ran.
    """
    from scidb import ColName, EachOf
    from scistack_gui.project import registry
    from scistack_gui.services.graph_service import fn_params_from_registry
    from scistack_gui.domain import column_selection as _column_selection
    from scistack_gui.domain.parameter_values import ParameterValueError, value_problem
    from scistack_gui.domain.edge_resolver import (
        BINDING_COLNAME,
        BINDING_MERGE,
        BINDING_PARAMETER,
        BINDING_PATHINPUT,
        BINDING_PATHOUTPUT,
        BINDING_VARIABLE,
        merge_ref_specs,
        merge_spec_key,
        merge_unreproducible_ports,
        path_input_names,
    )

    # The registry already holds live PathInput/Parameter objects — no
    # reconstruction needed (unlike the old layout.json-backed dicts, which
    # stored plain template/values data that had to be rebuilt here).
    path_inputs_by_name = registry.get_path_inputs_registry()
    params_by_name = registry.get_parameters_registry()
    # The run's node decides whose unticked values apply (each feeding
    # Parameter's own canvas); without one, every canvas's.
    hidden_values = _hidden_values_for_run(db, node_id)

    inputs: dict = {}
    # Constants first: a Parameter binding whose value was already recorded as
    # a concrete constant must not be re-expanded into the whole sweep.
    inputs.update(target["constants"])

    for param, binding in (target.get("bindings") or {}).items():
        kind = binding["kind"]
        ref = binding["ref"]

        if kind == BINDING_VARIABLE:
            type_names = ref if isinstance(ref, list) else [ref]
            sel = _column_selection.from_binding(binding)
            if len(type_names) > 1:
                # Each alternative is wrapped separately: EachOf documents
                # ColumnSelection as a legal alternative, and one selection
                # per PARAMETER (not per edge) is the stated v1 scope — a
                # column present in one type and absent in the other fails at
                # load with scifor's KeyError naming the available columns.
                inputs[param] = EachOf(
                    *(
                        _apply_pooling(
                            _apply_column_selection(
                                registry.get_variable_class(t), sel
                            ),
                            binding,
                        )
                        for t in type_names
                    )
                )
            elif type_names:
                inputs[param] = _apply_pooling(
                    _apply_column_selection(
                        registry.get_variable_class(type_names[0]), sel
                    ),
                    binding,
                )
            if sel is not None and type_names:
                logger.info(
                    "[execution] '%s': input '%s' (%s) restricted to %s",
                    function_name,
                    param,
                    ", ".join(type_names),
                    _column_selection.describe(sel),
                )

        elif kind == BINDING_MERGE:
            # The joined table of the Merge node's constituents, exactly as a
            # code-side scidb.Merge (docs/claude/merge-node.md).
            from scidb import Merge

            # Each port is built from its spec by THE builder
            # (scidb.model.merge.constituent_from_spec): Gait[["stride"]],
            # Fixed(...), Variant(...), AcrossVariants(...) exactly as code
            # writes them, so the recorded key is edge_resolver.merge_binding_key.
            from scidb import constituent_from_spec

            unreproducible = merge_unreproducible_ports(ref)
            if unreproducible:
                port, spelling = unreproducible[0]
                raise ActionableError(
                    f"Port {port} of Merge {ref['name']!r} was written in code as "
                    f"{spelling}, which the canvas cannot rebuild. Run "
                    f"{function_name!r} from code, or rewire that port."
                )
            constituents = [
                constituent_from_spec(spec, registry.get_variable_class)
                for spec in merge_ref_specs(ref)
            ]
            inputs[param] = Merge(
                *constituents,
                name=ref["name"],
                how=ref.get("how") or "exact",
            )
            logger.info(
                "[execution] '%s': input '%s' is Merge %r how=%s of %s",
                function_name,
                param,
                ref["name"],
                ref.get("how") or "exact",
                [merge_spec_key(spec) for spec in merge_ref_specs(ref)],
            )

        elif kind == BINDING_PATHINPUT:
            arms = []
            for name in path_input_names(ref):
                pi = path_inputs_by_name.get(name)
                if pi is None:
                    logger.warning(
                        "[execution] '%s': parameter '%s' is wired to PathInput "
                        "'%s', which is no longer declared in source — leaving "
                        "it out",
                        function_name,
                        param,
                        name,
                    )
                    continue
                # A declaration with alternate templates is itself an EachOf;
                # its arms join the others on one axis.
                arms.extend(pi.alternatives if isinstance(pi, EachOf) else [pi])
            if not arms:
                continue
            inputs[param] = arms[0] if len(arms) == 1 else EachOf(*arms)
            logger.info(
                "[execution] '%s': input '%s' resolved via PathInput %s (%d "
                "template(s))",
                function_name,
                param,
                path_input_names(ref),
                len(arms),
            )

        elif kind == BINDING_PARAMETER:
            if param in inputs:
                # A recorded scalar from DB history already fills it.
                continue
            p = params_by_name.get(ref)
            if p is None:
                # Left unbound, the function would run on its own default
                # (read_excel: the first sheet) and report success.
                raise ParameterValueError(value_problem(ref, params_by_name, rejected_parameters()))
            if not p.values:
                # Bound as-is it is a zero-length axis: for_each would iterate
                # zero times, write nothing and report success.
                raise ParameterValueError(value_problem(ref, params_by_name))
            # Hidden values are keyed by the PARAMETER NODE's declared name
            # (the checkbox writes that name), not the signature param it feeds.
            inputs[param] = _apply_hidden_values(
                p, ref, function_name, hidden_values
            )

        elif kind == BINDING_COLNAME:
            # Deferred: scifor substitutes the current for_columns column on
            # each per-column call. `_attach_colname_inputs` already removed
            # any recorded constant for this argument, and refused to bind it
            # without an iterate input.
            inputs[param] = ColName()
            logger.info(
                "[execution] '%s': input '%s' receives the current column name "
                "(ColName)",
                function_name,
                param,
            )

        elif kind == BINDING_PATHOUTPUT:
            # The function receives a finished output path per combo; scifor
            # resolves {keys}/{ColName} and the [outputs] folder.
            from scifor import PathOutput

            from scidb import default_output_name

            name = binding.get("name") or default_output_name(function_name)
            inputs[param] = PathOutput(str(ref), name=name, formats=binding.get("formats"))
            logger.info(
                "[execution] '%s': input '%s' receives output path %r named %r%s",
                function_name,
                param,
                ref,
                name,
                "" if binding.get("name") else " (the function's default name)",
            )

        else:
            logger.warning(
                "[execution] '%s': parameter '%s' has unknown binding kind %r "
                "— leaving it unbound",
                function_name,
                param,
                kind,
            )

    unbound = [p for p in fn_params_from_registry(function_name) if p not in inputs]
    if unbound:
        # Not necessarily an error — optional params with defaults are
        # legitimately unbound — but it is the first thing to check when a
        # run does nothing, so it is stated rather than left to be inferred
        # from an empty inputs dict.
        logger.info(
            "[execution] '%s': %d signature param(s) left unbound by the "
            "wiring (using their defaults): %s",
            function_name,
            len(unbound),
            ", ".join(unbound),
        )
    logger.info(
        "[execution] '%s': bindings — %s",
        function_name,
        describe_run_inputs(inputs, function_name),
    )
    return inputs


def _describe_input_value(value) -> str:
    """One input, in the spelling the canvas chip uses.

    ``scidb.provenance.intent.describe_columns`` owns the selection half, so the log line
    and the node cannot disagree about what a run was fed.
    """
    from scidb import Keep
    from scidb.provenance.intent import describe_columns
    from scifor import ColumnSelection, EachOf, Fixed, PathInput

    if isinstance(value, Keep):
        return f"{_describe_input_value(value.var_type)} keeping {value.text}"

    if isinstance(value, EachOf):
        # A Parameter IS an EachOf, and reports itself as one.
        kind = type(value).__name__
        alts = value.alternatives
        if kind != "EachOf":
            return f"{kind}({len(alts)} value(s))"
        return " | ".join(_describe_input_value(a) for a in alts) or f"{kind}(empty)"
    if isinstance(value, ColumnSelection):
        inner = getattr(value, "data", None)
        name = getattr(inner, "__name__", None) or str(inner)
        return f"{name} ({describe_columns(value)})"
    if isinstance(value, Fixed):
        inner = getattr(value, "data", None)
        return f"Fixed({_describe_input_value(inner)})"
    if isinstance(value, PathInput):
        return f"PathInput({value})"
    name = getattr(value, "__name__", None)
    if name:
        return f"{name} (whole variable)"
    return repr(value)


def describe_run_inputs(inputs: dict, function_name: str) -> str:
    """One line naming EVERY input this run feeds the function.

    ``value: TrialMeanSymmetry ("ankle") · cycles: CycleSymmetry (whole
    variable) · tol: 0.01 · side: (unbound)``

    Completeness is the point: the line is built from the function's
    SIGNATURE, not from the inputs dict, so a parameter nothing bound is
    named as unbound rather than silently absent. "What did this run actually
    feed the function?" took four round trips through the logs on 2026-09-19;
    this is the line that answers it. See
    ``docs/claude/input-binding-round-trip.md``.
    """
    from scistack_gui.services.graph_service import fn_params_from_registry

    try:
        params = list(fn_params_from_registry(function_name))
    except Exception:  # a log line must never break a run
        params = []
    for extra in inputs:
        if extra not in params:
            params.append(extra)
    if not params:
        return "(no inputs)"
    return " · ".join(
        f"{p}: {_describe_input_value(inputs[p]) if p in inputs else '(unbound)'}"
        for p in params
    )



def variable_inputs_view(targets: list[dict], function_name: str = "") -> dict:
    """The MATLAB generator's ``variable_inputs`` map, from the SAME resolved
    bindings :func:`build_run_inputs` consumes.

    ``{param: [type_names]}`` for a whole-variable binding and
    ``{param: {"types": [...], "columns": [...], "iterate": bool,
    "pool_variants": bool}}`` for one with a column selection or
    AcrossVariants pooling — the two shapes
    ``matlab_command_format._variable_binding_parts`` parses. Until 2026-09-19
    the MATLAB route assembled this from canvas edges plus the node config
    on its own, so a selection recorded in HISTORY (a Python-authored
    ``Var["knee"]`` step) reached a Python re-run and not a MATLAB one: two
    derivations of one fact, agreeing by convention. One derivation now;
    this is only a rendering of it.

    Targets of one call site agree on their bindings; if two disagree (a
    name-scoped derivation over two call sites of one name) the first wins
    and the loser is WARNed, matching ``column_selections_for_nodes``.

    A ``colname`` binding renders as ``{"colname": True}`` in the same map
    (``matlab_command_format._is_colname_entry``), so every MATLAB emit site
    that reads variable inputs emits ``scidb.ColName()`` with no new argument.
    """
    from scistack_gui.domain import column_selection as _cs
    from scistack_gui.domain.edge_resolver import (
        BINDING_COLNAME,
        BINDING_MERGE,
        BINDING_PATHOUTPUT,
        BINDING_VARIABLE,
    )

    out: dict = {}
    for t in targets or []:
        for param, binding in (t.get("bindings") or {}).items():
            if binding.get("kind") == BINDING_PATHOUTPUT:
                from scidb import DEFAULT_FIGURE_TEMPLATE, FIGURE_PATH_PARAM, default_output_name

                default_name = default_output_name(function_name)
                po = {"template": str(binding.get("ref")),
                      "name": binding.get("name") or default_name}
                if binding.get("formats"):
                    po["formats"] = binding["formats"]
                default = {"template": DEFAULT_FIGURE_TEMPLATE, "name": default_name}
                if param == FIGURE_PATH_PARAM and po == default:
                    continue  # scidb's own default: the command need not say it
                # Rendered as scifor.PathOutput(...)
                # (matlab_command_format._is_path_output_entry).
                out[param] = {"path_output": po}
                continue
            if binding.get("kind") == BINDING_COLNAME:
                out[param] = {"colname": True}
                continue
            if binding.get("kind") == BINDING_MERGE:
                # Rendered as scidb.Merge(...) (matlab_command_format._is_merge_entry).
                out[param] = {"merge": dict(binding["ref"])}
                continue
            if binding.get("kind") != BINDING_VARIABLE:
                continue
            ref = binding.get("ref")
            types = [str(x) for x in (ref if isinstance(ref, (list, tuple)) else [ref]) if x]
            if not types:
                continue
            sel = _cs.from_binding(binding)
            pooled = bool(binding.get("pool_variants"))
            entry: "dict | list"
            if sel or pooled:
                entry = {"types": types}
                if sel:
                    entry["columns"] = list(sel["columns"])
                    entry["iterate"] = bool(sel["iterate"])
                    if sel.get("keep"):
                        entry["keep"] = dict(sel["keep"])
                    if sel.get("groups"):
                        entry["groups"] = [dict(g) for g in sel["groups"]]
                # Omitted when false, the same rule `variable_binding` uses,
                # so a plain selection's rendering is byte-identical to what
                # it was before pooling existed.
                if pooled:
                    entry["pool_variants"] = True
            else:
                entry = list(types)
            previous = out.get(param)
            if previous is not None and previous != entry:
                logger.warning(
                    "[execution] '%s': parameter %r is bound differently on two "
                    "targets (%s vs %s) — keeping the first for the MATLAB command",
                    function_name or "?",
                    param,
                    previous,
                    entry,
                )
                continue
            out[param] = entry
    return out


def default_schema_level(
    db,
    function_name: str,
    targets: list[dict],
    *,
    stated=None,
    node_id: "str | None" = None,
    route: str = "",
    levels_out: "list | None" = None,
    _asking: frozenset = frozenset(),
):
    """``(SchemaLevel, rule)`` — which schema keys a run of *function_name*
    iterates. Every run route calls this, and so does the settings panel
    (``get_schema_level``), so what the panel shows is what a Run does.

    The decision is scidb's (``scidb.run.schema_level.resolve_schema_level``:
    stated > where this node last ran > its inputs > every key). This
    function only gathers the GUI-side facts it needs:

    * *stated* — the node's stored ``schemaLevel`` (``null`` / ``[]`` /
      ``[keys]``), read by ``SchemaLevel.from_stated``: ``[]`` is ONE CALL on
      every route (cleanup-audit F26);
    * the node's call sites — ``call_id`` of each HISTORY target. A target the
      user rewired carries none (``variant_resolver`` drops it), so a rewired
      or new node has no recorded level and falls to its inputs (user
      decision 2026-09-23: history counts only under the current wiring);
    * the bound inputs — variable types and PathInput objects (alternate
      templates included) from the targets' bindings.

    An input with no data in this tab yet takes the level planned for the step
    that makes it (:func:`_planned_input_level`; *_asking*: the steps already
    being asked, so a cycle ends).

    ``as_table`` plays NO part: it is the format inputs arrive in (tables
    keeping their schema-key columns), never how many calls there are. The
    Python Run used to read "as_table, no level" as one call over the whole
    dataset — a rule no other route had (cleanup-audit F32, dropped
    2026-09-23 by user decision). To aggregate, state the level on the node.

    Logs ONE ``[schema-level]`` line naming the route and the rule, so a run
    that iterates the wrong keys says why.
    """
    from scidb.provenance import query as _pq
    from scidb.run.schema_level import RULE_RECORDED, input_levels, resolve_schema_level
    from scistack_gui.project import registry
    from scistack_gui.services import key_scope_service
    from scistack_gui.domain.edge_resolver import (
        BINDING_MERGE,
        BINDING_PATHINPUT,
        BINDING_VARIABLE,
        path_input_names,
    )

    schema_keys = list(db.dataset_schema_keys)

    # The tab this is asked from: another tab's runs and records of a shared
    # step do not set the level here.
    within = key_scope_service.node_values(db, node_id)

    call_ids = {t.get("call_id") for t in targets or [] if t.get("call_id")}
    recorded = None
    if call_ids:
        try:
            recorded = _pq.recorded_schema_keys(
                db._duck, function_name, schema_keys, call_ids=call_ids,
                within=within,
            )
        except Exception:
            logger.warning(
                "[schema-level] '%s': recorded level lookup failed; using inputs",
                function_name,
                exc_info=True,
            )

    type_names: set[str] = set()
    path_inputs: list = []
    registry_pis = registry.get_path_inputs_registry()
    for t in targets or []:
        for binding in (t.get("bindings") or {}).values():
            kind = binding.get("kind")
            ref = binding.get("ref")
            if kind == BINDING_VARIABLE:
                type_names.update(ref if isinstance(ref, (list, tuple)) else [ref])
            elif kind == BINDING_MERGE:
                type_names.update(ref.get("tables") or [])
            elif kind == BINDING_PATHINPUT:
                path_inputs.extend(
                    registry_pis[n] for n in path_input_names(ref) if n in registry_pis
                )
    try:
        levels = input_levels(db._duck, type_names, path_inputs, schema_keys, within=within,
                              planned=lambda name: _planned_input_level(db, name, node_id, _asking))
    except Exception:
        logger.warning(
            "[schema-level] '%s': input level lookup failed",
            function_name,
            exc_info=True,
        )
        levels = []

    level, rule = resolve_schema_level(
        schema_keys, stated, recorded, levels, tree=db.schema_tree
    )
    if rule == RULE_RECORDED and (finer := [
        k for k in schema_keys if k not in level.keys and any(k in lv for lv in levels)
    ]):
        # What a planned level that was too coarse leaves behind; also any
        # step that aggregates without saying so.
        logger.info(
            "[schema-level] %s last ran once per %s, but its inputs also vary by %s here. "
            "If it should run once per %s, tick it under Schema Level.",
            function_name, level.describe(), finer, finer[-1],
        )
    if levels_out is not None:
        levels_out.extend(levels)  # the panel's offered keys read the same inputs
    logger.info(
        "[schema-level] %s node=%s stated=%s -> iterating %s (%s) via %s "
        "[within %s, call sites %d, recorded %s, input levels %s]",
        function_name,
        node_id or "-",
        "unset" if stated is None else stated,
        level.describe(),
        rule,
        route or "?",
        within or "no scope",
        len(call_ids),
        recorded,
        levels,
    )
    return level, rule


def _planned_input_level(db, variable: str, node_id: "str | None", asking: frozenset) -> "list[str] | None":
    """The level *variable* will be saved at by the step that makes it in
    *node_id*'s tab, or None when no step there does (or its own level is
    unknown). Every level of a pipeline run is chosen before its first step
    runs, so on a new tab a step's input has no record to read a level from
    (2026-12-26: renameFields on 5x STS would have iterated every key)."""
    from scidb.run.schema_level import RULE_NOTHING, output_level
    from scistack_gui.domain.edge_resolver import (
        BINDING_MERGE,
        BINDING_PATHINPUT,
        BINDING_VARIABLE,
        resolve_function_edges,
    )
    from scistack_gui.domain.tabs import canvases_under, tab_for, within_tab
    from scistack_gui.ids import strip_placement
    from scistack_gui.services import key_scope_service
    from scistack_gui.stores import pipeline_store

    canvas = run_scope(db, node_id)
    if canvas is None:
        return None
    uses = pipeline_store.get_pipeline_uses(db)
    tab = tab_for(db, canvas, uses)
    if tab is None:
        return None
    asking = asking | {str(strip_placement(node_id))}
    here = canvases_under(tab, uses)
    order = list(db.dataset_schema_keys)
    found: "set[str] | None" = None
    with within_tab(tab):
        view = effective_edges(db, canvas, caller="planned_input_level")
        for maker, meta in view.manual_nodes.items():
            if (
                meta.get("type") != "functionNode"
                or str(strip_placement(maker)) in asking
                or view.visibility.canvas_of_node(maker) not in here
            ):
                continue
            outputs = resolve_function_edges({maker}, view.wiring_list, view.manual_nodes, {}).output_types
            if variable not in outputs:
                continue
            config = pipeline_store.get_node_config(db, maker) or {}
            targets = derive_target_for_node(db, maker)
            level, rule = default_schema_level(
                db, meta["label"], targets, stated=config.get("schemaLevel"), node_id=maker,
                route=f"planned for {variable}", _asking=asking,
            )
            if rule == RULE_NOTHING:
                continue
            kinds = {b.get("kind") for t in targets for b in (t.get("bindings") or {}).values()}
            keys = output_level(
                db, level.iterate_keys(), [variable],
                loader=BINDING_PATHINPUT in kinds and not kinds & {BINDING_VARIABLE, BINDING_MERGE},
                distribute=RunOptions.from_config(config.get("runOptions")).distribute,
                scope=key_scope_service.node_values(db, maker),
            )
            logger.info(
                "[schema-level] %s has no data in this tab yet: level planned from %s: %s",
                variable, meta["label"], keys,
            )
            found = (found or set()) | set(keys)
    return None if found is None else [k for k in order if k in found]


def node_schema_level(
    db, node_id: "str | None", function_name: str, stated=None
) -> dict:
    """The level a Run of this node would iterate, for the settings panel:
    ``{"state", "keys", "rule", "schema_keys"}``, plus
    ``iterate_label``: what the studios call this idea (the ticked keys), from
    the one owner of role words (``scistackplot.model.role_labels``).

    Built from EXACTLY what a Run passes (``derive_target_for_node``) through
    the same resolver, so the panel cannot show a level the run then ignores
    (cleanup-audit F23). *stated* is the panel's current, possibly unsaved,
    value.
    """
    from scistack_gui.stores import pipeline_store

    targets = (
        derive_target_for_node(db, node_id)
        if node_id
        else derive_fn_targets(db, function_name)
    )
    levels: list = []
    level, rule = default_schema_level(
        db,
        function_name,
        targets,
        stated=stated,
        node_id=node_id,
        route="settings panel",
        levels_out=levels,
    )
    from scidb.run.schema_level import level_choices
    from scifor.distribute import distribute_target_choices
    from scistackplot.model.role_labels import role_label_for

    # In a tab with a key scope (`task = ROM`) only that scope's keys are
    # offered (scidb.store.key_orders.chain_for owns which those are).
    from scidb import key_chain_for as chain_for
    from scistack_gui.services import key_scope_service

    tab_scope = key_scope_service.node_values(db, node_id)
    chain = chain_for(tab_scope, db) if tab_scope else None
    offered = level_choices(db.schema_tree, levels, level.keys, chain=chain)
    return {
        **level.to_json(rule, offered),
        "schema_keys": list(db.dataset_schema_keys),
        # The keys the Distribute target dropdown offers (scifor owns the rule;
        # for_each refuses any other name).
        "distribute_targets": distribute_target_choices(db.dataset_schema_keys, level.keys),
        "iterate_label": role_label_for("iterate", "process"),
        # Which tab this level, the locations and the filters are for.
        "settings_tab": settings_tab(db, node_id),
    }


def build_run_declared_names(target: dict) -> dict[str, str]:
    """The for_each ``parameter_names=`` dict for a derived target:
    ``{argument: declared name}`` from its Parameter AND PathInput bindings.

    A PathInput's declared name is what groups PathInput-fed steps on the
    canvas and in ``scidb graph`` alike, so the run records it too
    (cleanup-audit F38).

    A value already recorded in history reaches ``for_each`` as a bare
    scalar (``build_run_inputs`` puts ``target["constants"]`` in first), so
    the name the canvas shows has to be stated or the run records only the
    argument — and the next graph build draws a second Parameter node named
    after it (cleanup-audit B1). The wiring is the only source; scidb merges
    it with any named Parameter (``scidb.model.parameter.declared_input_names``).
    """
    from scistack_gui.domain.edge_resolver import (
        BINDING_PARAMETER,
        BINDING_PATHINPUT,
        bindings_of_kind,
    )

    bindings = target.get("bindings") or {}
    # An EachOf of PathInputs names no single declaration; each arm records
    # its own name (scidb takes a PathInput's declared name from its key).
    return {
        **{
            p: ref
            for p, ref in bindings_of_kind(bindings, BINDING_PATHINPUT).items()
            if not isinstance(ref, (list, tuple))
        },
        **bindings_of_kind(bindings, BINDING_PARAMETER),
    }


def build_run_glue(target: dict, function_name: str) -> dict:
    """The for_each ``glue=`` dict for a derived target, or ``{}``.

    ``{param: [scidb.run.glue.GlueSpec, ...]}`` — resolved from the target's
    ``glue_chains`` (glue node names, in application order) against the
    registry, exactly as ``build_run_inputs`` resolves a PathInput or
    Parameter binding by declared name.

    Glue is a property of the consuming step's input binding, never a step
    of its own: this function is called *alongside* ``build_run_inputs`` for
    one function node, and never for a glue node (which has no run path at
    all — see ``services/run_service.py``). A MATLAB glue node crosses as source text so
    ``+scidb/for_each.m`` can run the body while Python still hashes it into
    the consumer's identity.
    """
    from scidb.run.glue import GlueSpec
    from scistack_gui.domain.glue_extras import extra_input, piped_param
    from scistack_gui.project import registry

    chains = target.get("glue_chains") or {}
    if not chains:
        return {}
    all_extras = target.get("glue_extras") or {}

    matlab_names, matlab_source = _matlab_glue_sources()

    out: dict[str, list] = {}
    for param, names in chains.items():
        specs = []
        for name in names:
            # Extra inputs by the glue's own parameter names. A declaration
            # that no longer exists leaves the parameter out, so scidb refuses
            # it as unbound, naming it (domain/glue_extras.extra_input).
            extras = {
                arg: obj
                for arg, binding in ((all_extras.get(param) or {}).get(name) or {}).items()
                if (obj := extra_input(binding)) is not None
            }
            if name in matlab_names:
                specs.append(
                    GlueSpec(
                        name=name,
                        language="matlab",
                        source_text=matlab_source(name),
                        extra_inputs=extras,
                    )
                )
                continue
            fn = registry.lookup_function(name)
            if fn is None:
                logger.warning(
                    "[execution] '%s': parameter '%s' is wired through glue "
                    "'%s', which is no longer discovered in source — the run "
                    "would silently reshape nothing, so the chain is dropped",
                    function_name,
                    param,
                    name,
                )
                specs = []
                break
            # The piped parameter is stated, never inferred by scidb: the GUI
            # chose the piped EDGE by this same rule (glue_extras.piped_param).
            specs.append(
                GlueSpec(
                    name=name,
                    fn=fn,
                    pipe_param=piped_param(name) if extras else None,
                    extra_inputs=extras,
                )
            )
            if extras:
                logger.info(
                    "[execution] '%s': glue '%s' on '%s' gets extra input(s) %s",
                    function_name,
                    name,
                    param,
                    sorted(extras),
                )
        if specs:
            out[param] = specs
            logger.info(
                "[execution] '%s': input '%s' passes through glue [%s]",
                function_name,
                param,
                ", ".join(s.name for s in specs),
            )
    return out


def _matlab_glue_sources():
    """``(names, source_text_fn)`` for MATLAB-declared glue functions."""
    try:
        from scistack_gui.matlab import registry as _mr

        names = set(_mr.get_all_function_names())

        def _source(name: str) -> str:
            fn = _mr.get_matlab_function(name)
            path = getattr(fn, "path", None)
            if path:
                try:
                    return Path(path).read_text(encoding="utf-8")
                except OSError:
                    pass
            return name

        return names, _source
    except Exception:
        return set(), (lambda name: name)


def _scope_function_node_ids(db, pipeline_id: str, identity=None) -> list[tuple[str, str]]:
    """``[(node_id, function label)]`` for every function node drawn on
    ``pipeline_id``'s canvas — one entry per NODE, never per function name.

    **Read off the canvas itself** (plan-canvas-as-document Stage 4): the
    scope's built graph, without run states. Until 2026-10-22 this assembled
    the list from three sources (hand-placed rows, positioned history nodes,
    and unplaced history wirings resolved through ``ensure_node_identities``),
    a second copy of the canvas's membership rules. The build is now the one
    owner of "what is on this canvas", and it also adopts whatever history
    holds that the document does not, so a step a script just ran compiles.

    The ids are the ones the canvas draws (placement-qualified where a node is
    placed in this scope by ``{id}::{scope}``); ``derive_target_for_node``
    accepts either spelling. ``identity`` is accepted for the callers that
    still pass it and is not needed.
    """
    from scistack_gui.services.graph_service import build_graph

    graph = build_graph(db, pipeline_id, run_states=False)
    out = [
        (n["id"], n["data"]["label"])
        for n in graph.get("nodes", [])
        if n.get("type") == "functionNode"
    ]
    logger.info(
        "[execution] scope %s compiles %d function node(s): %s",
        pipeline_id,
        len(out),
        [nid for nid, _ in out],
    )
    return out


def _scope_function_labels(db, pipeline_id: str, identity=None) -> list[str]:
    """Distinct function labels represented in ``pipeline_id`` — for
    reporting only (e.g. the disconnected-steps summary), where
    collapsing sibling wirings of the same name to one label is fine.
    Execution must stay wiring-scoped — see _scope_function_node_ids."""
    labels: list[str] = []
    for _nid, label in _scope_function_node_ids(db, pipeline_id, identity):
        if label not in labels:
            labels.append(label)
    return labels


def scope_steps(db, pipeline_id: str) -> list[dict]:
    """Every function node across ``pipeline_id`` and the pipelines it
    (transitively) uses, each resolved ONCE through
    ``registry.resolve_function``:
    ``[{scope_id, node_id, function, language, reason}]``.

    ``language`` is ``"python"``, ``"matlab"`` or ``None`` (missing from both
    registries; ``reason`` says why). Run routing
    (:func:`pipeline_has_matlab_steps`), the plan preview
    (:func:`plan_pipeline`) and the MATLAB pipeline script all read this
    list, so "what will Run do?" has one answer (plan-duckdb-owned-state C4).
    """
    from scistack_gui.project.registry import resolve_function
    from scistack_gui.services.portability_service import _closure_pipeline_ids

    out: list[dict] = []
    for scope_id in _closure_pipeline_ids(db, pipeline_id):
        for node_id, fn_label in _scope_function_node_ids(db, scope_id):
            resolved = resolve_function(fn_label)
            out.append(
                {
                    "scope_id": scope_id,
                    "node_id": node_id,
                    "function": fn_label,
                    "language": resolved.language,
                    "reason": resolved.reason,
                }
            )
    return out


def run_route(steps: list[dict]) -> str:
    """``"matlab"`` when any of *steps* (from :func:`scope_steps`) is a MATLAB
    function, else ``"python"``: the route ``start_pipeline_run`` takes. On
    the MATLAB route the script runs the MATLAB steps only; Python steps are
    excluded (``generate_matlab_pipeline_command``)."""
    return "matlab" if any(s["language"] == "matlab" for s in steps) else "python"


# What the plan and the MATLAB script say about a Python step on the MATLAB
# route. One string, so the dialog and the run's warnings read alike.
PYTHON_ON_MATLAB_ROUTE = (
    "Python function: excluded from the MATLAB pipeline run; run it separately"
)


def pipeline_has_matlab_steps(db, pipeline_id: str) -> bool:
    """True if ``pipeline_id``'s scope, or any pipeline it (transitively)
    uses, contains a MATLAB function node (:func:`run_route` over
    :func:`scope_steps`).

    ``build_backend_pipeline``/``run_pipeline`` compile Python steps only.
    ``start_pipeline_run`` (``services/run_service.py``) uses this check to
    route such a pipeline to host-side MATLAB execution instead (see
    plan-matlab-pipeline-execution.md).
    """
    return run_route(scope_steps(db, pipeline_id)) == "matlab"


def compile_node(
    db, pipe, node_id: str, fn_label: str, fn, *, route: str, vis, claim: bool = True
) -> None:
    """Register one function node's calls on *pipe* as deferred steps: its
    derived targets with its own options, level, filters and locations.

    The one node compile: a pipeline run (:func:`build_backend_pipeline`) and
    Plot Studio's view of a ``plot_`` node (``node_figure_service``) both use
    it. ``claim=False`` when nothing will be recorded, so no wiring is claimed
    for a run that never happens. *route* names the caller in the logs; *vis* is
    ``Visibility.load(db)``."""
    from scidb import for_each
    from scistack_gui.domain.variant_resolver import (
        filter_hidden_targets,
        hidden_call_ids_for_fn,
    )
    from scistack_gui.project import registry, step_names
    from scistack_gui.stores import pipeline_store

    # Scoped to THIS node's own wiring (derive_target_for_node), never
    # every node/call site sharing fn_label — see
    # _scope_function_node_ids for why (same fix as the single-node
    # Run path's node_id-scoped derivation in services/run_service.py).
    targets = derive_target_for_node(db, node_id)
    # The step's OWN run options, not defaults: they are identity-bearing
    # (folded into the call_id hidden-combo filtering matches on, and into
    # the invocation_id the run writes), so hard-coding them here filtered
    # against the id of a call this pipeline will never make AND ran every
    # step non-distributed regardless of what the node said. The
    # single-node Run path and the MATLAB path had both been fixed; this
    # one had not.
    step_on_error = on_error_from_config(
        (pipeline_store.get_node_config(db, node_id) or {}).get("runOptions")
    )
    step_options = RunOptions.from_config(
        (pipeline_store.get_node_config(db, node_id) or {}).get("runOptions")
    )
    targets = filter_hidden_targets(
        targets,
        fn_label,
        hidden_call_ids_for_fn(
            vis.hidden_node_ids(vis.canvas_of_node(node_id)), fn_label
        ),
        step_options,
    )
    # Same dispatch record as the single-node Run path (D-2026-09-22-2):
    # a pipeline run is still a GUI-started run and still holds the node
    # id, so nothing about it needs inferring afterwards.
    if claim:
        record_dispatch_wirings(db, node_id, fn_label, targets, None)
    # Which keys THIS node iterates, resolved ONCE from all its targets —
    # the same inputs the single-node Run passes, so a node runs at the
    # same level from its own Run button and from a pipeline run.
    level, why = default_schema_level(
        db,
        fn_label,
        targets,
        stated=(pipeline_store.get_node_config(db, node_id) or {}).get(
            "schemaLevel"
        ),
        node_id=node_id,
        route=route,
    )
    # ``[]`` means "every value the database has": scidb then runs only the
    # combinations that exist, as it does for this node's own Run button. The
    # full value lists were passed until 2026-12-17; scidb reads explicit
    # values as the caller's intent, so a pipeline run checked the whole
    # Cartesian product (7378 combinations for a 52-row input).
    # Iterables rather than ``schema_keys=`` so a use-edge binding's
    # ``iterate`` can replace one key's values (for_each refuses both).
    schema_iterables: dict[str, list] = {
        k: [] for k in level.iterate_keys() if k in db.dataset_schema_keys
    }
    logger.info(
        "[execution] %s: '%s' (node %s) iterates %s; scidb picks the existing combinations",
        route, fn_label, node_id, list(schema_iterables) or "nothing (one call)",
    )
    # This node's own where= filters, as its Run button uses them. Until
    # 2026-11-16 a pipeline run ignored them (issue #13).
    from scistack_gui.services import where_service

    step_where = where_service.where_for_node(
        db, node_id, route=route
    )
    seen_target_keys: set = set()
    for target in targets:
        target_key = (
            constants_identity_key(target["constants"]),
            target["output_type"],
        )
        if target_key in seen_target_keys:
            continue
        seen_target_keys.add(target_key)
        try:
            inputs = build_run_inputs(target, fn_label, db, node_id=node_id)
            output_cls = registry.get_variable_class(target["output_type"])
        except KeyError as exc:
            logger.warning(
                "[execution] %s: '%s' target skipped (%s)",
                route,
                fn_label,
                exc,
            )
            continue
        # Glue rides on the step's INPUT BINDING (glue=), never as a step
        # of its own — a glue node feeding nothing is simply never
        # executed, and a glue node on the canvas adds no StepSpec here.
        step_handle = for_each(
            fn,
            inputs,
            [output_cls],
            db=db,
            pipeline=pipe,
            glue=build_run_glue(target, fn_label) or None,
            parameter_names=build_run_declared_names(target) or None,
            declared_values=target.get("declared_values") or None,
            # This node's own location selection, as its Run button uses
            # (cleanup-audit F36: pipeline runs ignored it).
            locations=(pipeline_store.get_node_config(db, node_id) or {}).get(
                "schemaSelection"
            )
            or None,
            where=step_where,
            distribute=step_options.distribute,
            as_table=step_options.as_table,
            # The node's step name (Q6), so a compiled run and its code
            # export are named like the node.
            step=step_names.step_name_of(db, node_id),
            # Not identity (scistack_gui.services.run_failures).
            on_error=step_on_error,
            **schema_iterables,
        )
        # The run report echoes the tag, so a step's failures land on
        # THIS node (two nodes may share a function and a step name).
        step_handle.spec.tag = node_id


@asked_from_its_tab
def build_backend_pipeline(db, pipeline_id: str, _built: dict | None = None):
    """Compile one GUI pipeline scope into an in-session scidb.Pipeline.

    Function nodes register their derived targets as deferred steps
    (``pipeline=pipe`` — never ambient, so nothing else in the process is
    affected); use rows compose recursively with their bindings. Shared
    children compile once per request (``_built`` memo), preserving the
    backend's diamond dedup by object identity.
    """
    from scidb.run.pipeline import Pipeline

    from scistack_gui.project import registry
    from scistack_gui.stores import pipeline_store

    if _built is None:
        _built = {}

    if pipeline_id in _built:
        return _built[pipeline_id]

    names = {p["pipeline_id"]: p["name"] for p in pipeline_store.list_pipelines(db)}
    pipe = Pipeline(names.get(pipeline_id, pipeline_id), db=db)
    _built[pipeline_id] = pipe

    # The compiled pipeline may reach into submodules, so each node is judged
    # by its OWN canvas's hides (domain.visibility, in compile_node).
    from scistack_gui.domain.visibility import Visibility

    vis = Visibility.load(db)

    for node_id, fn_label in _scope_function_node_ids(db, pipeline_id):
        resolved = registry.resolve_function(fn_label)
        if resolved.language != "python":
            # A MATLAB step is the MATLAB route's to run (run_route); this
            # compile is Python's. The plan lists both (plan_pipeline).
            log = logger.info if resolved.language == "matlab" else logger.warning
            log(
                "[execution] scope %s: '%s' not compiled into the Python pipeline (%s)",
                pipeline_id,
                fn_label,
                resolved.reason or f"{resolved.language} function",
            )
            continue
        fn = resolved.fn
        compile_node(
            db, pipe, node_id, fn_label, fn, route=f"python pipeline {pipeline_id}", vis=vis
        )

    for use in pipeline_store.get_pipeline_uses(db, pipeline_id):
        child = build_backend_pipeline(db, use["child_pipeline_id"], _built)
        bound = _bound(db, use["child_pipeline_id"], child, use.get("binding") or {})
        pipe.use(bound if bound is not None else child)

    logger.info(
        "[execution] compiled scope %s -> pipeline '%s' (%d own step(s), %d use(s))",
        pipeline_id,
        pipe.name,
        len(pipe.steps),
        len(pipe.uses),
    )
    return pipe


class PortBindingError(ActionableError, ValueError):
    """A placement's ``binding.params`` sets an argument a port also feeds."""


def _refuse_params_on_ports(db, pipeline_id: str, binding: dict) -> None:
    """One value, one owner: an argument a port feeds gets its value through
    that port. Every run, preview and export compiles through here, so this is
    the one check, whichever way the binding was written."""
    from scistack_gui.domain import ports

    params = binding.get("params")
    if not params:
        return
    view = effective_edges(db, pipeline_id, caller=f"_refuse_params_on_ports({pipeline_id})")
    if view.port_wiring is None:
        return
    from scistack_gui.stores import pipeline_store

    fed = ports.port_fed_arguments(
        pipeline_id,
        view.drawn_list,
        view.manual_nodes,
        pipeline_store.get_pipeline_uses(db),
    )
    conflicts = ports.params_on_ports(params, fed)
    if conflicts:
        logger.warning(
            "[execution] pipeline %s: binding params %s also fed by a port; refused",
            pipeline_id,
            conflicts,
        )
        raise PortBindingError(
            f"This placement sets {conflicts}, but a port on the submodule also "
            "feeds them. Remove the placement's value, or disconnect the port."
        )


def _bound(db, pipeline_id: str, child, binding: dict):
    """``child.bind(...)`` for a placement's *binding*, or ``None`` when it
    is the identity. Step values that follow a Parameter (E5) are resolved
    to the project's Parameter here (``library_service.resolved_binding_params``)."""
    from scistack_gui.services.library_service import resolved_binding_params

    _refuse_params_on_ports(db, pipeline_id, binding or {})
    if not binding or not any(binding.get(k) for k in ("key_map", "params", "iterate")):
        return None
    return child.bind(
        key_map=binding.get("key_map"),
        params=resolved_binding_params(binding.get("params")) or None,
        iterate=binding.get("iterate"),
    )


def _as_placed(db, pipeline_id: str, pipe, built: dict):
    """Running a PLACED pipeline (its node's ▶ Run) runs it as placed: with
    each placement's step values (E3/E5). One placement, or several sharing
    a binding, is one run; several different ones are several variants, as
    a run of their parent would make. A pipeline whose placements set no
    step values runs as it is (unchanged behaviour)."""
    from scidb.run.pipeline import Pipeline


    from scistack_gui.stores import pipeline_store

    placements = [
        u for u in pipeline_store.get_pipeline_uses(db)
        if u["child_pipeline_id"] == pipeline_id
    ]
    if not any((u.get("binding") or {}).get("params") for u in placements):
        return pipe
    runner = Pipeline(f"{pipe.name} (as placed)", db=db)
    built[f"{pipeline_id}::placed"] = runner
    seen: set[str] = set()
    for u in placements:
        bound = _bound(db, pipeline_id, pipe, u.get("binding") or {})
        key = bound.signature() if bound is not None else "identity"
        if key in seen:
            continue
        seen.add(key)
        runner.use(bound if bound is not None else pipe)
    logger.info(
        "[execution] %s runs as placed: %d placement(s), %d distinct binding(s)",
        pipeline_id, len(placements), len(seen),
    )
    return runner


def _discard_compiled(built: dict) -> None:
    """Compiled pipelines are per-request transients: drop them from
    scidb's session bookkeeping so a long-running server doesn't
    accumulate them."""
    for pipe in built.values():
        pipe.discard()


@asked_from_its_tab
def plan_pipeline(db, pipeline_id: str, target: str = "") -> list[dict]:
    """The plan-preview data (R2): compile + plan; nothing executes.

    Entries: step, pipeline, language ("python"/"matlab"/None), endpoint,
    state (green/red/unknown), n_combos (None when unknown), and, for a step
    that will NOT run, a skip_reason. Every canvas step of the closure
    appears (plan-duckdb-owned-state C4): nothing is dropped silently.

    The route is :func:`run_route` over :func:`scope_steps`, as
    ``start_pipeline_run`` decides it:

    - **python**: the compiled pipeline's own ``plan()``. A Python node that
      compiled no step (no runnable target) is listed as skipped.
    - **matlab**: every MATLAB step, as the MATLAB script runs them (state
      unknown: the MATLAB route has no dry-run). Python steps are skipped
      with :data:`PYTHON_ON_MATLAB_ROUTE`, the MATLAB script's own warning.

    A function in neither registry is skipped with ``resolve_function``'s
    reason. Functions excluded because a required input is disconnected
    (direct) or starved (cascaded) are skipped with that reason.
    """
    from scidb.model.roles import endpoint_kind

    from scistack_gui.stores import pipeline_store

    steps = scope_steps(db, pipeline_id)
    route = run_route(steps)
    names = {p["pipeline_id"]: p["name"] for p in pipeline_store.list_pipelines(db)}

    result: list[dict] = []
    skipped: list[dict] = []
    if route == "python":
        built: dict = {}
        try:
            from scistack_gui.services import key_scope_service

            pipe = build_backend_pipeline(db, pipeline_id, built)
            with key_scope_service.pipeline_scope(db, pipeline_id):
                entries = pipe.plan(target=target or None)
            compiled_nodes = {
                spec.tag for p in built.values() for spec in p.steps
            }
        finally:
            _discard_compiled(built)
        result = [
            {
                "step": e["step"],
                "pipeline": e["pipeline"],
                "language": "python",
                "endpoint": bool(e["endpoint"]),
                "state": e["state"],
                "n_combos": len(e["combos"]),
            }
            for e in entries
        ]
        for step in steps:
            if step["language"] is None:
                skipped.append(_skipped_entry(names, step, step["reason"]))
            elif not target and step["node_id"] not in compiled_nodes:
                skipped.append(
                    _skipped_entry(
                        names,
                        step,
                        no_target_reason(db, step["node_id"])
                        or "nothing to run: every target was hidden, or it has "
                        "never run and has no output line",
                    )
                )
    else:
        for step in steps:
            if step["language"] == "matlab":
                result.append(
                    {
                        "step": step["function"],
                        "pipeline": names.get(step["scope_id"], step["scope_id"]),
                        "language": "matlab",
                        "endpoint": endpoint_kind(step["function"]) is not None,
                        "state": "unknown",
                        "n_combos": None,
                    }
                )
            elif step["language"] == "python":
                skipped.append(_skipped_entry(names, step, PYTHON_ON_MATLAB_ROUTE))
            else:
                skipped.append(_skipped_entry(names, step, step["reason"]))

    planned_steps = {e["step"] for e in result}
    language_of = {s["function"]: s["language"] for s in steps}
    for dis in disconnected_report_entries(db, pipeline_id):
        if dis["step"] in planned_steps:
            continue
        # The disconnected reason is the more specific one for the same step.
        skipped = [s for s in skipped if s["step"] != dis["step"]]
        skipped.append(
            {
                "step": dis["step"],
                "pipeline": dis["pipeline"],
                "language": language_of.get(dis["step"]),
                "endpoint": False,
                "state": "red",
                "n_combos": 0,
                "skip_reason": dis["skip_reason"],
            }
        )
    result.extend(skipped)
    _log_plan_summary(pipeline_id, route, target, steps, result)
    return result


def _skipped_entry(names: dict, step: dict, reason: str) -> dict:
    """A plan row for a :func:`scope_steps` step that will not run."""
    return {
        "step": step["function"],
        "pipeline": names.get(step["scope_id"], step["scope_id"]),
        "language": step["language"],
        "endpoint": False,
        "state": "red",
        "n_combos": 0,
        "skip_reason": reason,
    }


def _log_plan_summary(pipeline_id, route, target, steps, result) -> None:
    """The one plan summary line: what the dialog will show, and why any
    step won't run (plan-duckdb-owned-state C4)."""
    runnable = [e for e in result if not e.get("skip_reason")]
    skipped = [e for e in result if e.get("skip_reason")]
    logger.info(
        "[execution] plan %s (route=%s, target=%r): %d canvas step(s); "
        "%d python, %d matlab runnable; %d skipped%s",
        pipeline_id,
        route,
        target or "",
        len(steps),
        sum(1 for e in runnable if e["language"] == "python"),
        sum(1 for e in runnable if e["language"] == "matlab"),
        len(skipped),
        "".join(f"; {e['step']}: {e['skip_reason']}" for e in skipped),
    )


@asked_from_its_tab
def run_pipeline(
    db,
    pipeline_id: str,
    mode: str = "all",
    target: str = "",
    skip_computed: bool = True,
    report_sink: "list | None" = None,
    not_started_sink: "list | None" = None,
    hooks=None,
) -> dict:
    """Compile + execute through the backend verbs (synchronous — the run
    API wraps this in its background-thread/relay machinery).

    report_sink: filled with the per-step run report even when a step
    raises (on_error="stop"), when this function returns nothing.
    not_started_sink: filled with the steps a cancel or a raise kept from
    starting (``Pipeline.last_run_not_started``).

    hooks: the run's ``scifor.LoopHooks`` (its ``cancel_check``).

    mode: "all" -> run_all; "until" -> run_until(target);
    "endpoints" -> run_endpoints(); "show" -> show(target)
    (draft-run one endpoint + ancestors, zero endpoint records — the
    returned "rendered" list of paths/payloads is the ONLY handle on the
    draft outputs).
    """
    from scidb.provenance.intent import ORIGIN_GUI, run_origin

    from scistack_gui.services.library_service import missing_roots

    # D2: a library's PathInputs carry templates, never where the files are;
    # say which one needs the recipient's folder instead of reading nothing.
    roots = missing_roots(db, pipeline_id)
    if roots:
        raise ValueError(
            f"PathInput(s) {', '.join(roots)} have no root folder on this computer yet: "
            "select each on the canvas and type it under Root Folder, then run"
        )
    refuse_unrunnable_steps(db, pipeline_id)
    built: dict = {}
    rendered: list = []
    pipe = None
    try:
        pipe = _as_placed(db, pipeline_id, build_backend_pipeline(db, pipeline_id, built), built)
        # Compiled from the canvas, so it read the intent store: label every
        # run it starts (rule 3, docs/claude/intent-and-fact.md).
        from scistack_gui.services import key_scope_service

        # Inside the tab's key scope (`task = ROM`), submodules included.
        with run_origin(ORIGIN_GUI), key_scope_service.pipeline_scope(db, pipeline_id):
            if mode == "all":
                if pipe is built.get(f"{pipeline_id}::placed"):
                    # The as-placed runner has no own steps: run what it uses.
                    pipe.run_composed(skip_computed=skip_computed, hooks=hooks)
                else:
                    pipe.run_all(skip_computed=skip_computed, hooks=hooks)
            elif mode == "until":
                pipe.run_until(target, skip_computed=skip_computed, hooks=hooks)
            elif mode == "endpoints":
                pipe.run_endpoints(
                    skip_computed=skip_computed,
                    include_used=True,
                    hooks=hooks,
                )
            elif mode == "show":
                rendered = pipe.show(target, skip_computed=skip_computed, hooks=hooks)
            else:
                raise ValueError(f"unknown run mode {mode!r}")
    finally:
        _discard_compiled(built)
        if report_sink is not None and pipe is not None:
            report_sink.extend(pipe.last_run_report)
        if not_started_sink is not None and pipe is not None:
            not_started_sink.extend(pipe.last_run_not_started)
    # for_each never raises on iteration failures (continue-and-report),
    # so the caller decides success from the per-step report. Functions
    # excluded from compilation because a required input is disconnected
    # never reach scidb's own report — appended here instead of silently
    # vanishing from what the user sees (see disconnected_report_entries).
    report = list(pipe.last_run_report) + disconnected_report_entries(db, pipeline_id)
    return {
        "ok": True,
        "pipeline": pipe.name,
        "mode": mode,
        "report": report,
        "rendered": rendered,
    }
