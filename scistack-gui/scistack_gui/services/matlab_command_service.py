"""
MATLAB command service — generates ready-to-paste MATLAB commands.

Extracts the orchestration logic from server.py's _h_generate_matlab_command.
"""

from __future__ import annotations

import logging
import sys

from scidb.run.foreach_config import RunOptions
from scidb.provenance.graph import constants_identity_key
from scifor.failures import ActionableError

from scistack_gui.domain.parameter_values import ParameterValues
from scistack_gui.domain.tabs import asked_from_its_tab
from scistack_gui.services import canvas_facts_service, key_scope_service, where_service

logger = logging.getLogger(__name__)


def _entities_script() -> "str | None":
    """The configured legacy ``[matlab] entities_file`` script, if any — its
    declarations have to be in scope before a generated command references
    one by name."""
    from scistack_gui.matlab import registry as matlab_registry

    config = getattr(matlab_registry, "_config", None)
    entities = getattr(config, "matlab_entities_file", None)
    return str(entities) if entities else None


def _entities_file() -> "str | None":
    """The configured TOML ``entities_file``, if any.

    Read from the *Python* registry's config rather than
    ``matlab_registry``'s: the entities file is language-neutral now, so a
    MATLAB-only project still has one, and the two registries hold the same
    ``SciStackConfig`` anyway.
    """
    from scistack_gui.project import registry

    config = getattr(registry, "_config", None)
    entities = getattr(config, "entities_file", None)
    return str(entities) if entities else None


def _multi_type_params(target: dict) -> list[str]:
    """Params of *target* bound to more than one variable type (EachOf).

    A target's ``input_types`` is already in
    ``edge_resolver.variable_types_view``'s shape — bare for one type, a
    list only for a genuine multi-type input — for history AND never-run
    targets alike. So a list here always means "several candidates", never
    "one candidate spelled as a list"; there is nothing to flatten.
    """
    return sorted(
        param
        for param, type_val in (target.get("input_types") or {}).items()
        if isinstance(type_val, (list, tuple))
    )


def _matlab_runnable_targets(
    targets: list[dict], fn_label: str
) -> "tuple[list[dict], list[str]]":
    """The targets a MATLAB script can express, and a warning per skipped one.

    The generator has no ``EachOf(...)`` support, so a multi-type input has
    no single MATLAB-safe value; that target is skipped instead of guessing a
    type. The ONE rule for both MATLAB routes — the single-node Run
    (``scope_variants_to_node``) and the pipeline Run
    (``generate_matlab_pipeline_command``). Until 2026-09-23 only the
    pipeline route applied it (as ``_normalize_input_types``, which also
    flattened one-item lists the producer should never have made), so a
    never-run node Run from its own button crashed with
    ``unhashable type: 'list'`` (grSides).

    Returns ``(runnable_targets, warnings)``.
    """
    runnable: list[dict] = []
    warnings: list[str] = []
    for target in targets:
        multi = _multi_type_params(target)
        if multi:
            warnings.append(
                f"'{fn_label}': param(s) {multi} have more than one candidate "
                "producer type — target skipped (MATLAB generation doesn't "
                "support EachOf-style multi-type inputs)"
            )
            continue
        runnable.append(target)
    return runnable, warnings


def _sort_inferred_by_params_order(
    inferred: list[str], params_types: list[str]
) -> list[str]:
    """Sort edge-inferred class names to match the function signature order.

    ``inferred`` contains BaseVariable class names (e.g. ``["Force_Right", "Time"]``).
    ``params_types`` contains MATLAB output parameter names in signature order
    (e.g. ``["time", "force_right"]``).  Both are normalized to lowercase with
    underscores removed before matching so that ``"Force_Right"`` matches
    ``"force_right"`` and ``"Time"`` matches ``"time"``.

    Inferred types that cannot be matched to any param name are appended at the end.
    """

    def normalize(s: str) -> str:
        return s.lower().replace("_", "")

    norm_params = [normalize(p) for p in params_types]
    norm_to_class = {normalize(c): c for c in inferred}

    ordered: list[str] = []
    used: set[str] = set()
    for norm_p in norm_params:
        cls = norm_to_class.get(norm_p)
        if cls and cls not in used:
            ordered.append(cls)
            used.add(cls)

    for cls in inferred:
        if cls not in used:
            ordered.append(cls)

    return ordered


def _fn_node_ids(function_name: str, manual_edges: list[dict], manual_nodes: dict):
    """Every canvas node id that represents *function_name* — the legacy
    ``fn__{name}`` form, manual nodes carrying it as their label, and any
    edge endpoint whose bare id is ``fn__{name}`` or ``fn__{name}__{suffix}``
    (a wiring id, a manual suffix, or either with a ``::{scope}`` placement).
    """
    from scistack_gui.ids import fn_nodes_prefix, legacy_fn_node_id, strip_placement

    legacy = legacy_fn_node_id(function_name)
    ids = {legacy}
    for nid, meta in manual_nodes.items():
        if meta.get("type") == "functionNode" and meta.get("label") == function_name:
            ids.add(nid)
    for edge in manual_edges:
        for endpoint in (edge.get("source"), edge.get("target")):
            if not endpoint or endpoint in ids:
                continue
            bare = strip_placement(endpoint)
            if bare == legacy or bare.startswith(fn_nodes_prefix(function_name)):
                ids.add(endpoint)
    return ids


def _matlab_node_ids(
    function_name: str,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None",
) -> set[str]:
    """The node ids whose wiring ONE generated MATLAB call reads.

    A call is one node: ``{node_id}``, as every other caller of
    ``resolve_function_edges`` passes. ``resolve_function_edges`` merges the
    ids it is given into one slot per parameter, so handing it every node of
    the function made two placements of one function share their glue extras,
    last one winning (scistack-debug.log 2026-12-10 16:01:32: the FilteredEMG
    node's gait-event glue ran with the XSENS node's ``fs=100.0`` instead of
    its own ``delsys_sampling_frequency=2000``;
    docs/claude/node-rekey-and-per-node-glue.md §2).

    Without a node id (an API caller that named only the function) the
    function-wide set is the only answer there is; WARN when it merges more
    than one node, because then the call is a blend of several nodes.
    """
    if node_id:
        return {node_id}
    ids = _fn_node_ids(function_name, manual_edges, manual_nodes)
    from scistack_gui.ids import fn_nodes_prefix, strip_placement

    nodes = {
        strip_placement(n) for n in ids if strip_placement(n).startswith(fn_nodes_prefix(function_name))
    }
    if len(nodes) > 1:
        logger.warning(
            "generate_matlab_command: %s: no node_id given, so %d nodes of it "
            "are merged into one MATLAB call (%s) — where their wiring differs "
            "the last one wins",
            function_name,
            len(nodes),
            sorted(nodes),
        )
    else:
        logger.info(
            "generate_matlab_command: %s: no node_id given; reading the wiring "
            "of %s",
            function_name,
            sorted(nodes) or "no node",
        )
    return ids


def _resolve_matlab_wiring(
    function_name: str,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
):
    """``ResolvedEdges`` for *function_name*'s canvas wiring.

    The MATLAB command generators used to hand-roll this edge scan twice
    (once here per function, once in the pipeline generator), which is how
    they and the Python execution path drifted apart — they read the
    ``in__{param}`` handle to map a PathInput to the parameter it fills,
    while ``build_run_inputs`` matched by name and could not. One resolver
    now serves both (``feedback_avoid_scifor_scidb_duplication``).
    """
    from scistack_gui.domain.edge_resolver import resolve_function_edges

    # Both callers that load edges here pass them through
    # graph_builder.visible_manual_edges first, so nothing is left to hide.
    return resolve_function_edges(
        fn_node_ids=_matlab_node_ids(function_name, manual_edges, manual_nodes, node_id),
        manual_edges=manual_edges,
        manual_nodes=manual_nodes,
        existing_node_labels={},
    )


def _collect_sweep_params(
    function_name: str,
    parameter_values: ParameterValues,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
) -> dict[str, list]:
    """``{param_name: [values]}`` for every Parameter node wired into
    *function_name*.

    Unlike PathInput, a Parameter has no DB-history representation at all —
    it always fans out to ``EachOf`` fresh at execution time, never staged as
    one recorded value (see docs/claude/code-discovery-categories.md) — so
    this only ever has ONE source (registry + edge), not the two-source
    DB-variants-then-edges resolution ``path_input_params`` needs. Shared
    between ``generate_matlab_command`` (single function) and
    ``generate_matlab_pipeline_command`` (whole pipeline, called per node).
    *parameter_values*: the ones the tab this runs from uses.

    Keyed by parameter name, looked up by declared name — the two differ
    whenever a Parameter feeds a parameter of another name.
    """
    resolved = _resolve_matlab_wiring(function_name, manual_edges, manual_nodes, node_id)
    return {
        param_name: now
        for param_name, decl_name in resolved.parameter_params.items()
        if (now := parameter_values.values(decl_name))
    }


def _collect_declared_names(
    function_name: str,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
) -> dict[str, str]:
    """``{param_name: declared name}`` for every Parameter AND PathInput node
    wired into *function_name* — the generated call's ``parameter_names=``,
    so the run records the Parameter the canvas shows (cleanup-audit B1) and
    the PathInput that groups the step (F38). Every binding, valued or not:
    the name is a fact about the wiring, the values are
    ``_collect_sweep_params``' business.
    """
    resolved = _resolve_matlab_wiring(function_name, manual_edges, manual_nodes, node_id)
    # An EachOf of PathInputs names no single declaration; each arm records
    # its own name (scidb takes a PathInput's declared name from its key).
    names = {
        **{
            p: n
            for p, n in resolved.path_input_params.items()
            if not isinstance(n, (list, tuple))
        },
        **resolved.parameter_params,
    }
    if names:
        logger.info(
            "generate_matlab_command: %s: parameter_names %s",
            function_name,
            names,
        )
    return names


def _collect_variable_inputs(
    function_name: str,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
) -> dict[str, list[str]]:
    """``{param_name: [variable type names]}`` for every Variable node wired
    into *function_name*.

    The third binding kind, and the one this module had no collector for. A
    function with DB history got its variable inputs from each variant's
    ``input_types``, which hid the gap; a function that had never run got
    ``path_inputs`` and ``sweeps`` only, and every variable-fed parameter was
    silently missing from the emitted ``for_each`` struct — which MATLAB then
    filled by shifting the remaining arguments up (2026-09-02:
    ``filterDelsys(loaded_data, config, Fs)`` ran with the sampling frequency
    in ``loaded_data`` and nothing in ``Fs``).

    Reads the same ``ResolvedEdges`` the PathInput and Parameter collectors
    read, so all three kinds now come from one scan of the wiring — the
    Python run path (``execution_service.build_run_inputs``) has always
    consumed all three from that dict.
    """
    resolved = _resolve_matlab_wiring(function_name, manual_edges, manual_nodes, node_id)
    return dict(resolved.input_type_candidates)


def _collect_glue_chains(
    function_name: str,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
    parameter_values: "ParameterValues | None" = None,
) -> dict[str, list[dict]]:
    """``{param_name: [{"name", "language", "source_file"}, ...]}`` for every
    glue chain wired into *function_name*, in application order.

    Serializable on purpose: ``execution_service.build_run_glue`` produces live
    ``GlueSpec`` objects for an in-process Python run, but a MATLAB run crosses
    a generated script, so the chain has to survive as text. The language and
    the file are both load-bearing at the far end —
    ``+scidb/for_each.m:build_glue_chains`` emits a handle for MATLAB glue and
    a struct for Python glue, and ``scimatlab.bridge`` loads the Python body
    from the file because MATLAB's interpreter has no function registry.

    Reads the same ``ResolvedEdges`` the PathInput, Parameter and Variable
    collectors read — one scan of the wiring for all four kinds.
    """
    resolved = _resolve_matlab_wiring(function_name, manual_edges, manual_nodes, node_id)
    if not resolved.glue_chains:
        return {}

    from scistack_gui.domain.glue_extras import (
        NO_VALUE,
        extra_call_site_value,
        piped_param,
    )
    from scistack_gui.services.glue_service import list_glue_nodes

    by_name = {entry["name"]: entry for entry in list_glue_nodes()}
    all_extras = (parameter_values or ParameterValues.load(None, None)).with_glue_values(resolved.glue_extras)

    out: dict[str, list[dict]] = {}
    for param, names in resolved.glue_chains.items():
        chain = []
        for name in names:
            entry = by_name.get(name)
            if entry is None:
                logger.warning(
                    "generate_matlab_command: %s: parameter '%s' is wired "
                    "through glue '%s', which is not discovered in source — "
                    "the chain is dropped rather than emitted as a call that "
                    "would fail in MATLAB",
                    function_name,
                    param,
                    name,
                )
                chain = []
                break
            element = {
                "name": name,
                "language": entry.get("language", "python"),
                "source_file": str(entry.get("path") or ""),
            }
            extras_bindings = (all_extras.get(param) or {}).get(name) or {}
            if extras_bindings:
                if element["language"] != "python":
                    # A MATLAB handle is called with one argument
                    # (+scidb/for_each.m); its extras would never arrive, and
                    # MATLAB would fail mid-run with "Not enough input
                    # arguments". scidb refuses the same thing
                    # (glue.check_glue_executable).
                    raise MatlabBindingError(
                        f"Glue '{name}' on parameter '{param}' of "
                        f"'{function_name}' is MATLAB and has extra inputs "
                        f"{sorted(extras_bindings)}. Extra inputs are "
                        f"supported for Python glue only; rewrite '{name}' in "
                        f"Python, or remove its extra inputs."
                    )
                extras = {}
                for arg, binding in extras_bindings.items():
                    value = extra_call_site_value(binding)
                    if value is NO_VALUE:
                        # Not a single value (a multi-valued Parameter, a
                        # variable...). Left out, scidb refuses the glue as
                        # unbound before the run starts, naming the argument.
                        logger.warning(
                            "generate_matlab_command: %s: glue '%s' extra "
                            "input '%s' (%s %r) is not a single constant "
                            "value; scidb will refuse the run",
                            function_name,
                            name,
                            arg,
                            binding.get("kind"),
                            binding.get("ref"),
                        )
                        continue
                    extras[arg] = value
                element["pipe_param"] = piped_param(name) or ""
                element["extra_inputs"] = extras
            chain.append(element)
        if chain:
            out[param] = chain
            _warn_on_glue_language(function_name, param, chain)
    if out:
        logger.info(
            "generate_matlab_command: %s (node %s): glue chains %s",
            function_name,
            node_id or "<none: function-wide>",
            {
                p: [
                    s["name"]
                    + f"({s['language']})"
                    + (f" extras={s['extra_inputs']}" if s.get("extra_inputs") else "")
                    for s in c
                ]
                for p, c in out.items()
            },
        )
    return out


def _warn_on_glue_language(function_name: str, param: str, chain: list[dict]) -> None:
    """Warn before the run about a chain scidb will refuse in a MATLAB run.

    Since 2026-11-17 glue of either language runs in a MATLAB run, whatever
    feeds it (``docs/claude/free-code-glue-nodes.md`` §1, "Which language
    runs where"). The one refusal left here is a chain that MIXES languages
    on one parameter (``scidb.run.glue._validate_chain``).

    scidb raises with a message that explains itself. This exists only so the
    problem is visible in ``scistack.log`` *before* the user waits on a
    MATLAB launch — the canvas gives no signal today.
    """
    languages = sorted({s["language"] for s in chain})
    if len(languages) <= 1:
        return
    logger.warning(
        "generate_matlab_command: %s: parameter '%s' is fed through a glue "
        "chain that mixes languages (%s): %s. scidb will refuse this run; a "
        "chain on one parameter must be all Python or all MATLAB",
        function_name,
        param,
        ", ".join(languages),
        [f"{s['name']}({s['language']})" for s in chain],
    )


def _collect_edge_path_inputs(
    function_name: str,
    saved_pis: dict,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
) -> dict[str, dict]:
    """``{param_name: {"name", "template", "root_folder"}}`` for every PathInput node
    wired into *function_name*, resolved from the edge that names the
    parameter — never from a name coincidence."""
    from scistack_gui.domain.edge_resolver import path_input_names

    resolved = _resolve_matlab_wiring(function_name, manual_edges, manual_nodes, node_id)
    out: dict[str, dict] = {}
    for param_name, ref in resolved.path_input_params.items():
        declared = [n for n in path_input_names(ref) if n in saved_pis]
        missing = [n for n in path_input_names(ref) if n not in saved_pis]
        if missing:
            # Refused before here (execution_service._path_input_blocker);
            # leaving it out sent MATLAB a call with no argument, and every
            # place failed with "Not enough input arguments" (2026-12-21).
            raise NodeCannotRunError(
                f"'{function_name}' can't run: '{param_name}' is wired to "
                f"PathInput(s) {missing} that are not declared."
            )
        if declared:
            out[param_name] = _declared_path_inputs(declared, saved_pis)
    return out


def _declared_path_inputs(names: list[str], saved_pis: dict) -> dict:
    """One PathInput dict for an EachOf of DIFFERENT declarations on one
    argument (user decision 2026-10-20): the first declaration's dict, with
    every other declaration's templates appended to ``alternate_templates``
    carrying their OWN ``name`` — each arm records under its own identity.
    ``_format_path_input`` gives an alternate its own name when it has one."""
    first = _declared_path_input(names[0], saved_pis[names[0]])
    for name in names[1:]:
        other = _declared_path_input(name, saved_pis[name])
        first["alternate_templates"].append(
            {
                "name": name,
                "template": other["template"],
                "root_folder": other["root_folder"],
                "aliases": other["aliases"],
            }
        )
        first["alternate_templates"].extend(
            {"name": name, **alt} for alt in other["alternate_templates"]
        )
    return first


def _declared_path_input(decl_name: str, display: dict) -> dict:
    """``{"name", "template", "root_folder", "aliases", "alternate_templates"}``
    for the declared PathInput *decl_name* (*display* is its
    ``path_input_display``).

    The ONE place a MATLAB command's PathInput dict is built from a
    declaration. ``alternate_templates`` must ride along: dropping it here
    (2026-10-20) made a MATLAB run discover only the primary template while
    a Python run of the same declaration ran every alternative. ``aliases``
    likewise: without them a MATLAB run finds only the canonical spelling
    on disk while a Python run finds every declared one.
    """
    return {
        "name": decl_name,
        "template": display.get("template", ""),
        "root_folder": display.get("root_folder"),
        "aliases": dict(display.get("aliases") or {}),
        "key_regex": dict(display.get("key_regex") or {}),
        "alternate_templates": list(display.get("alternate_templates") or []),
    }


def resolve_path_input_params(
    function_name: str,
    history_rows: list[dict],
    saved_pis: dict,
    manual_edges: list[dict],
    manual_nodes: dict,
    node_id: "str | None" = None,
) -> dict[str, dict]:
    """``{param_name: PathInput dict}`` the MATLAB command binds for
    *function_name* — shared by the single-node and pipeline routes.

    Two sources: DB history (each row's ``input_types``), then canvas edges
    as the live overlay. A history entry whose recorded name is still
    declared is replaced by that declaration, so the templates (alternates
    included) always come from the entities file, never from whichever one
    template a past run happened to record.
    """
    from scistack_gui.domain.graph_builder import parse_path_input

    params: dict[str, dict] = {}
    for row in history_rows:
        for param_name, type_val in (row.get("input_types") or {}).items():
            pi = parse_path_input(str(type_val))
            if pi is None:
                continue
            name = pi.get("name")
            if name and name in saved_pis:
                pi = _declared_path_input(name, saved_pis[name])
            params[param_name] = pi
    params.update(
        _collect_edge_path_inputs(
            function_name, saved_pis, manual_edges, manual_nodes, node_id
        )
    )
    for param_name, pi in params.items():
        arms = [
            (pi.get("name"), pi.get("template"), pi.get("aliases"), pi.get("key_regex"))
        ] + [
            (
                a.get("name") or pi.get("name"),
                a.get("template"),
                a.get("aliases"),
                a.get("key_regex"),
            )
            for a in pi.get("alternate_templates") or []
        ]
        logger.info(
            "generate_matlab_command: %s: PathInput %s bound to '%s' emits "
            "%d template(s) %s",
            function_name,
            sorted({n for n, _, _, _ in arms}),
            param_name,
            len(arms),
            [
                f"{n}: {t}"
                + (f" aliases={sorted(al)}" if al else "")
                + (f" key_regex={kr}" if kr else "")
                for n, t, al, kr in arms
            ],
        )
    return params


def scope_variants_to_node(
    fn_variants: list[dict],
    targets: list[dict],
    node_id: "str | None",
    function_name: str,
) -> list[dict]:
    """Which variant rows the generated script should actually run.

    WHICH variants is a wiring question, not a name question, and this route
    asked it by name: ``[v for v in all_variants if v["function_name"] ==
    function_name]``. That spans every wiring the function has ever had, and
    ``matlab_command_format._group_variants`` emits one ``for_each`` per distinct
    ``(input_types, constants)`` — so one click ran them all.

    Seen 2026-09-22: ``grSides`` gained a second wiring after a run through a
    manual-edge overlay, ``_group_variants: 391 variant row(s) -> 2 for_each
    call(s)``, and every later run executed the function twice — the second
    pass saving ``0 new rows`` — while holding the DuckDB lock across both,
    which then made the GUI's own refreshes fail with ``DB LOCKED``. The
    node-scoped derivation was already being computed a few lines below and
    was correct (``1 target(s)`` in the same log); only the bindings used it.

    ``targets`` is ``execution_service.derive_target_for_node``'s answer — the
    same derivation the Python run path uses, and the only one that applies
    hidden constant values and manual-edge reconciliation, so deferring to it
    closes those gaps on this route too. The Python path has drawn this
    distinction since the RawVO2/RawHeartRate bug; MATLAB never did.

    Returns the name-scoped list when the request names no node (a "run
    this function" request with no canvas behind it). A named node with no
    targets never reaches here from ``generate_matlab_command`` since
    2026-12-11: it is refused first (``_refuse_a_node_with_nothing_to_run``).
    The one caller that still passes a node with no targets is the
    derivation-FAILED path (an exception while deriving), where the
    name-scoped list is all there is.

    A node whose targets are ALL multi-type (see :func:`_matlab_runnable_targets`)
    raises instead of falling back: history would be another wiring's, which
    is exactly the wrong-node run this function exists to prevent.
    """
    if not node_id or not targets:
        if node_id:
            logger.info(
                "generate_matlab_command: fn=%s node %s: target derivation "
                "failed — using %d name-scoped history row(s)",
                function_name,
                node_id,
                len(fn_variants),
            )
        return fn_variants
    runnable, warnings = _matlab_runnable_targets(targets, function_name)
    for warning in warnings:
        logger.warning("generate_matlab_command: %s", warning)
    if not runnable:
        raise ValueError(
            f"Cannot generate a MATLAB command for node {node_id}: "
            + "; ".join(warnings)
            + ". Wire exactly one variable type into each input."
        )
    # Where the rows came from matters when reading a failure: history rows
    # and edge-inferred rows (never run) reach the generator by one path.
    logger.info(
        "generate_matlab_command: fn=%s scoped to node %s — %d target(s) "
        "(%s), %d name-scoped history row(s)",
        function_name,
        node_id,
        len(runnable),
        "from history" if fn_variants else "inferred from edges, never run",
        len(fn_variants),
    )
    return runnable


def _refuse_a_node_with_nothing_to_run(
    db, node_id: str, function_name: str, history_rows: int
) -> None:
    """Raise :class:`NodeCannotRunError`: the clicked node has nothing to run.
    The same refusal, in the same words, as the Python run
    (``execution_service.no_targets_message``); the MATLAB pipeline script
    says it per step (``why_none``).

    This route used to fall back to the function's history by name. That is
    another node's wiring (the wrong-node run :func:`scope_variants_to_node`
    exists to prevent), and with no history either it wrote a script from the
    MATLAB signature alone, naming the output ARGUMENT as a variable type,
    warned that it would fail, and sent it (scistack-debug.log 2026-12-11
    09:51: timeNormalizeData's output went to a submodule output port that
    led to no variable; MATLAB answered "Unrecognized function or variable
    'timeNormalizedData'"). The fallback was removed 2026-12-11 (user
    decision): a node runs from its own stored lines or not at all, as in
    the Python run since canvas-as-document (2026-10-22).
    """
    from scistack_gui.services.execution_service import no_targets_message

    message = no_targets_message(db, function_name, node_id)
    logger.info(
        "generate_matlab_command: refused, no script sent: %s (node %s; %d "
        "name-scoped history row(s) are not run for a named node)",
        message, node_id, history_rows,
    )
    raise NodeCannotRunError(message)


def generate_matlab_command(function_name: str, db, params: dict) -> dict:
    """Generate a ready-to-paste MATLAB command for a pipeline function.

    Args:
        function_name: Name of the pipeline function.
        db: DatabaseManager instance.
        params: Full RPC params dict (schema_filter, schema_level, etc.).

    Returns:
        {"command": str} with the MATLAB command string.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.matlab import registry as matlab_registry
    from scistack_gui.project import registry
    from scistack_gui.services.matlab_command_format import generate_matlab_command as _fmt
    from scistack_gui.services.matlab_command_format import path_output_entries
    from scistack_gui.project.step_names import step_name_of as _step_name_of
    from scistack_gui.domain import schema_selection as _schema_selection
    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.domain.edge_resolver import infer_manual_fn_output_types
    from scistack_gui.domain.graph_builder import path_input_display

    db_path = str(get_db_path())

    # Collect addpath directories from MATLAB config.
    addpath_dirs: list[str] = []
    if matlab_registry._config is not None:
        addpath_dirs = [str(p) for p in matlab_registry._config.matlab_addpath]

    # Prepend the scimatlab MATLAB package directory.
    from scistack_gui.server import _find_scimatlab_matlab_dir

    scimatlab_dir = _find_scimatlab_matlab_dir()
    if scimatlab_dir:
        addpath_dirs = [scimatlab_dir] + addpath_dirs
        logger.info(
            "generate_matlab_command: prepended scimatlab dir: %s", scimatlab_dir
        )
    else:
        logger.warning(
            "generate_matlab_command: scimatlab MATLAB directory not found; "
            "scidb.* may be unavailable in MATLAB"
        )

    # Variable bindings come from the ONE derivation the Python run uses
    # (execution_service.derive_*: history with its recorded selectors, the
    # node's own statements on top, manual edges reconciled) and are only
    # RENDERED here. This route used to assemble its own map from edges plus
    # the node config, so a selection recorded in history — a Python-authored
    # `Var["knee"]` step — reached a Python re-run and not a MATLAB one.
    # Node-scoped when the request names a node, name-scoped otherwise —
    # the same distinction the Python run draws.
    from scistack_gui.services.execution_service import (
        declared_values_of,
        default_schema_level,
        derive_fn_targets,
        derive_target_for_node,
        variable_inputs_view,
    )

    _node_id = params.get("node_id")
    _derived = True
    try:
        _targets = (
            derive_target_for_node(db, _node_id)
            if _node_id
            else derive_fn_targets(db, function_name)
        )
    except Exception:
        logger.warning(
            "generate_matlab_command: target derivation failed for '%s' — "
            "falling back to canvas edges alone",
            function_name,
            exc_info=True,
        )
        _targets = []
        _derived = False

    # Resolve variants from DB history, scoped to the node that was clicked —
    # see scope_variants_to_node for why the name-only filter was wrong.
    # Live rows only, as execution_service.derive_target_for_node.
    all_variants = db.list_pipeline_variants(include_history=False)
    _by_name = [v for v in all_variants if v["function_name"] == function_name]
    if _node_id and _derived and not _targets:
        _refuse_a_node_with_nothing_to_run(db, _node_id, function_name, len(_by_name))
    fn_variants = scope_variants_to_node(
        _by_name,
        _targets,
        _node_id,
        function_name,
    )

    # D-2026-09-22-2, the MATLAB half. A terminal run is still a GUI-started
    # run — the node id is in the request — so the association is recorded
    # here, at dispatch, exactly as the Python route does. Only a run the GUI
    # never saw (a script, or MATLAB started by hand) is left to inference.
    #
    # Recorded AFTER scoping, and only for the targets that will actually run:
    # scope_variants_to_node refuses a node whose inputs are all multi-type,
    # and a refused run must not claim a wiring it never ran as.
    if _node_id and _targets:
        from scistack_gui.services.execution_service import record_dispatch_wirings

        record_dispatch_wirings(
            db, _node_id, function_name, fn_variants, params.get("run_id")
        )

    # PathInput param mappings: DB history, then canvas edges — for functions
    # not yet in the DB, and as the live overlay for those that are (see
    # resolve_path_input_params).
    saved_pis = {
        name: path_input_display(obj)
        for name, obj in registry.get_path_inputs_registry().items()
    }
    from scistack_gui.domain.edge_view import effective_edges, run_scope

    # Only the edges the clicked node's canvas draws (edge_view, the one
    # owner). A stale manual edge under a hidden history edge otherwise
    # reaches every helper below as a live input (2026-10-01: v bound to two
    # types, the run refused as EachOf).
    view = effective_edges(
        db,
        run_scope(db, params.get("node_id")),
        caller=f"generate_matlab_command({function_name})",
    )
    manual_nodes = view.manual_nodes
    manual_edges = view.wiring_list
    path_input_params = resolve_path_input_params(
        function_name, fn_variants, saved_pis, manual_edges, manual_nodes, _node_id
    )

    # Collect Parameter mappings (registry + edges only — no DB-history
    # source, see _collect_sweep_params).
    parameter_values = (
        ParameterValues.for_node(db, params["node_id"], view)
        if params.get("node_id") else ParameterValues.load(db, None)
    )
    sweep_params = _collect_sweep_params(
        function_name, parameter_values, manual_edges, manual_nodes, _node_id
    )

    # Bindings come from the same `_targets` derived above, and are only
    # RENDERED here. This route used to assemble its own map from edges plus
    # the node config, so a selection recorded in history — a Python-authored
    # `Var["knee"]` step — reached a Python re-run and not a MATLAB one.
    variable_inputs = variable_inputs_view(_targets, function_name)
    if not variable_inputs or set(variable_inputs) == set(path_output_entries(variable_inputs)):
        # No derivable target (never run, and no output wired yet): the
        # canvas edges are still the only source of what feeds what.
        variable_inputs = {**_collect_variable_inputs(
            function_name, manual_edges, manual_nodes, _node_id
        ), **variable_inputs}

    # Collect glue chains. Without this the generated script ran with the glue
    # silently dropped — the MATLAB half of the feature was built, but nothing
    # ever filled in the ``glue`` option (2026-09-10).
    glue_chains = _collect_glue_chains(
        function_name, manual_edges, manual_nodes, _node_id, parameter_values
    )

    # Infer output types from manual edges when no DB variants exist.
    # Always prefer edge inference over params-supplied output_types for
    # functions with no DB history — the node's output_types field may contain
    # MATLAB function output parameter names (e.g. "time") rather than the
    # BaseVariable class names (e.g. "Time") for first-run MATLAB functions.
    # Edge inference gives correct class names but in arbitrary edge order; we
    # re-sort them to match the function signature order from params.
    output_types: list[str] = params.get("output_types") or []
    # Output order: domain.output_order.matlab_output_order owns it. MATLAB
    # pairs return values with the outputs cell BY POSITION, so it is the
    # CURRENT signature, each output name mapped to its class by name (the
    # names a run recorded, then the node's edges), or the recorded order
    # for a for_columns split. Passed as CLASS names.
    from scistack_gui.domain.edge_resolver import infer_manual_fn_param_to_class
    from scistack_gui.domain.output_order import (
        matlab_output_order,
        recorded_orders,
        recorded_params,
    )

    recorded = recorded_orders(db, [function_name]).get(function_name)
    try:
        signature = list(matlab_registry.get_matlab_function(function_name).output_names)
    except Exception:
        signature = []
        logger.info("generate_matlab_command: no parsed signature for %s", function_name)
    param_to_class = dict(recorded_params(db, [function_name]).get(function_name) or {})
    for p, c in infer_manual_fn_param_to_class(
        _matlab_node_ids(function_name, manual_edges, manual_nodes, _node_id),
        manual_edges,
        manual_nodes,
        existing_node_labels={},
    ).items():
        param_to_class.setdefault(p, c)
    if fn_variants:
        classes = [v["output_type"] for v in fn_variants if v.get("output_type")]
        output_types = matlab_output_order(signature, param_to_class, classes, recorded)
        logger.info(
            "generate_matlab_command: output order %s (signature=%s, by name=%s, "
            "recorded=%s)",
            output_types,
            signature,
            param_to_class,
            recorded,
        )
    else:
        inferred = infer_manual_fn_output_types(
            _matlab_node_ids(function_name, manual_edges, manual_nodes, _node_id),
            manual_edges,
            manual_nodes,
            existing_node_labels={},
        )
        if inferred:
            # The signature order, as classes: params.output_types has the
            # signature order but may use lowercase MATLAB param names.
            params_output_types = params.get("output_types") or []
            declared = (
                _sort_inferred_by_params_order(inferred, params_output_types)
                if params_output_types
                else []
            )
            ordered = matlab_output_order(
                signature,
                param_to_class,
                inferred,
                recorded,
                edge_order=declared or inferred,
            )
            logger.info(
                "generate_matlab_command: inferred output_types=%s from manual edges "
                "(drawn order %s, signature order %s; overrides params "
                "output_types=%s)",
                ordered,
                inferred,
                declared,
                output_types,
            )
            output_types = ordered
        elif not output_types:
            logger.warning(
                "generate_matlab_command: no DB variants and no edge-inferred outputs "
                "for '%s' — outputs will be empty",
                function_name,
            )

    # Resolve the project root so the generated script can pin it as the
    # resolution base for rootless PathInput templates (MATLAB's cwd is a temp
    # dir, so cwd-relative resolution would be wrong). It is stated to scifor,
    # NOT written into each PathInput's root_folder — that rewrote the input's
    # recorded identity and grew __unresolved__ ghost nodes on the canvas; see
    # matlab_command_format._project_root_lines.
    _root = registry.get_project_root()
    project_root: str | None = str(_root) if _root is not None else None

    _drop_project_root_folder(path_input_params, _root)

    # Run options travel with the run request and are rendered into the
    # generated script's for_each call. They are logged here because this is
    # the last point at which "what the GUI asked for" and "what the script
    # will do" are still the same object -- a missing option downstream is
    # invisible, since the script stays well-formed and the run still
    # succeeds. See docs/claude/gui-run-options-flow.md.
    run_options = params.get("run_options") or None

    logger.info(
        "generate_matlab_command: fn=%s, total_variants=%d, fn_variants=%d, "
        "path_input_params=%d, sweep_params=%s, variable_inputs=%s, "
        "output_types=%s, project_root=%s, run_options=%s",
        function_name,
        len(all_variants),
        len(fn_variants),
        len(path_input_params),
        sorted(sweep_params),
        variable_inputs,
        output_types,
        project_root,
        run_options,
    )

    # Resolved by the one owner, exactly as a Python Run of this node
    # would (cleanup-audit F22): never a raw null the generator used to
    # read as "every key".
    resolved_level, _level_rule = default_schema_level(
        db,
        function_name,
        fn_variants,
        stated=params.get("schema_level"),
        node_id=_node_id,
        route="matlab run",
    )
    from scistack_gui.services.execution_service import run_preflight

    _problem = run_preflight(
        db, _node_id, function_name, fn_variants, resolved_level, _level_rule,
    )
    if _problem:
        logger.info("generate_matlab_command: refused, no script sent: %s", _problem)
        raise NodeCannotRunError(f"'{function_name}' can't run: {_problem}.")

    cmd = _fmt(
        function_name=function_name,
        db_path=db_path,
        schema_keys=list(db.dataset_schema_keys),
        variants=fn_variants if fn_variants else params.get("variants"),
        # One value list per ITERATED key: the per-key projection of a ragged
        # selection, which bounds what MATLAB resolves. The EXACT selection
        # travels beside it as `locations` (below), which the bridge applies
        # to the rows and combos it hands MATLAB (cleanup-audit F6).
        schema_filter=_schema_selection.report(
            params.get("schema_selection"),
            db,
            context=f"matlab command for {function_name}",
            iterated=resolved_level.iterate_keys(),
        ),
        schema_level=resolved_level,
        addpath_dirs=addpath_dirs if addpath_dirs else None,
        python_executable=sys.executable,
        path_inputs=path_input_params if path_input_params else None,
        sweeps=sweep_params if sweep_params else None,
        parameter_names=_collect_declared_names(
            function_name, manual_edges, manual_nodes, _node_id
        )
        or None,
        # Port defaults, stated so the bridge records their spelling.
        declared_values=declared_values_of(_targets),
        # The exact selection, beside the schema_filter projection above.
        locations=params.get("schema_selection") or None,
        # The node's stored filters, as every other run path reads them.
        where=where_service.matlab_where_for_node(db, _node_id, route="matlab run")
        or None,
        output_types=output_types if output_types else None,
        project_root=project_root,
        entities_script=_entities_script(),
        entities_file=_entities_file(),
        variable_inputs=variable_inputs if variable_inputs else None,
        glue=glue_chains if glue_chains else None,
        run_options=run_options,
        # Markers are only written for a run something is watching. The
        # caller (the VS Code host, via generate_matlab_command) passes the
        # run_id it got from start_run; a preview or a copy-to-clipboard
        # with no run behind it passes none and the script writes none.
        run_id=params.get("run_id"),
        # The node's step name (Q6), so a MATLAB run is named like the node.
        step=_step_name_of(db, _node_id) if _node_id else None,
        # The key scope of the tab the node sits on (`task = ROM`).
        key_scope=key_scope_service.node_values(db, _node_id) or None,
        canvas_facts=canvas_facts_service.on_node(db, _node_id) or None,
    )
    logger.info(
        "generate_matlab_command: fn=%s, command_length=%d", function_name, len(cmd)
    )
    # Advisory only -- MATLAB's path is the authority on what resolves (see
    # matlab_command._unresolvable_var_types). Returned so services/run_service.py can put
    # it in the run console before the user starts waiting on MATLAB, rather
    # than leaving it as a comment they may never read.
    #
    # Its own key, NOT "warnings": on the pipeline branch below that key
    # means "steps excluded from the script", which a caller may act on, and
    # mixing an unrelated diagnostic into it makes both unreadable.
    from scistack_gui.services.matlab_command_format import (
        collect_var_types,
        variable_input_type_names,
        unresolvable_var_type_warning,
    )

    # With variants, each variant's output_type is the class the command
    # emits; `output_types` is then still params' raw MATLAB output-argument
    # names (e.g. 'extracted_data' for class XSENS) and checking it warned
    # about a class the script never names (2026-10-21).
    checked = (
        (set() if fn_variants else set(output_types or []))
        | set(variable_input_type_names(variable_inputs))
        | collect_var_types(
            fn_variants if fn_variants else (params.get("variants") or [])
        )
    )
    diagnostics = [d for d in [unresolvable_var_type_warning(checked)] if d]
    return {"command": cmd, "diagnostics": diagnostics}


def _drop_project_root_folder(path_inputs: dict, project_root) -> None:
    """Normalize a DB-recorded ``root_folder`` that is just the project root
    back to ``None``, in place.

    Runs made before the generator stopped substituting the project root for a
    rootless declaration are on disk with that root baked into their
    ``PathInput`` key. ``path_input_params`` reads those rows back, so without
    this the next run re-emits the rooted form and records the divergent key
    all over again — one ``__unresolved__`` ghost node that never heals.

    Dropping it changes nothing about what resolves: the generated script pins
    the same directory as scifor's resolution base for rootless PathInputs (see
    ``matlab_command_format._project_root_lines``). Any other ``root_folder`` is a
    real declaration and is left alone.
    """
    if project_root is None:
        return
    from pathlib import Path

    root = Path(project_root).resolve()
    for param_name, pi in path_inputs.items():
        rf = pi.get("root_folder")
        if not rf:
            continue
        try:
            same = Path(rf).resolve() == root
        except OSError:  # pragma: no cover - unresolvable path on this machine
            same = str(rf) == str(project_root)
        if same:
            logger.info(
                "generate_matlab_command: dropping the project root recorded as "
                "%r's root_folder (%s) — it is the resolution base already, and "
                "keeping it would re-record a PathInput key no declaration has",
                param_name,
                rf,
            )
            pi["root_folder"] = None


class NodeCannotRunError(ActionableError, ValueError):
    """The clicked node has nothing to run, and the message says why
    (``execution_service.no_targets_message``): about the user's canvas, not
    a SciStack bug. A ValueError like this route's other refusals."""


class MatlabBindingError(ActionableError, ValueError):
    """A MATLAB pipeline script would ignore a placement's ``binding``."""


def unapplied_bindings(db, pipeline_id: str) -> list[str]:
    """What a generated MATLAB script for *pipeline_id* would silently ignore:
    one line per placement whose ``binding`` sets something.

    Covers the placements inside the pipeline, plus its own placements' step
    values when it is run directly (a Python run applies those:
    ``execution_service._as_placed``). The script flattens every step into one
    ``scidb.Pipeline``, so there is no use edge to carry a binding. One owner: a
    run refuses on this, and a MATLAB code export warns.
    """
    from scistack_gui.stores import pipeline_store
    from scistack_gui.services.portability_service import _closure_pipeline_ids

    closure = set(_closure_pipeline_ids(db, pipeline_id))
    names = {p["pipeline_id"]: p["name"] for p in pipeline_store.list_pipelines(db)}
    out: list[str] = []
    for use in pipeline_store.get_pipeline_uses(db):
        binding = use.get("binding") or {}
        if use["parent_pipeline_id"] in closure:
            keys = sorted(k for k in ("key_map", "params", "iterate") if binding.get(k))
        elif use["child_pipeline_id"] == pipeline_id and binding.get("params"):
            keys = ["params"]
        else:
            continue
        if keys:
            child = names.get(use["child_pipeline_id"], use["child_pipeline_id"])
            out.append(f"'{child}' sets {', '.join(keys)}")
    return sorted(set(out))


@asked_from_its_tab
def generate_matlab_pipeline_command(pipeline_id: str, db, params: dict) -> dict:
    """Generate a ready-to-paste whole-pipeline MATLAB script.

    Scopes to every MATLAB function node in ``pipeline_id`` and every
    submodule it uses (the set ``pipeline_has_matlab_steps`` routes on:
    ``execution_service.scope_steps``, which resolves each name through
    ``registry.resolve_function``), resolving each node's
    target(s) with ``execution_service.derive_target_for_node`` — the same
    per-node target derivation ``build_backend_pipeline`` uses for Python
    pipeline runs, so a MATLAB pipeline run sees identical targets to a
    Python pipeline run or a ``code_export_service`` export of the same
    scope. Python function nodes sharing the scope are excluded (a
    MATLAB-only script cannot register a Python step into the same
    in-process ``scidb.Pipeline`` the MATLAB session builds — see
    ``matlab_command_format.generate_matlab_pipeline_command``'s docstring)
    and reported back via ``warnings`` instead of silently vanishing.

    Args:
        pipeline_id: The GUI pipeline scope id.
        db: DatabaseManager instance.
        params: Full RPC params dict (``mode``, ``target``,
            ``skip_computed``, ``schema_filter``, ``schema_level``).

    Returns:
        {"command": str, "warnings": list[str]}
    """
    from scistack_gui.matlab import registry as matlab_registry
    from scistack_gui.stores import pipeline_store
    from scistack_gui.project import registry as _reg
    from scistack_gui.services.matlab_command_format import (
        generate_matlab_pipeline_command as _fmt,
        path_output_entries,
    )
    from scistack_gui.services.execution_service import refuse_unrunnable_steps

    refuse_unrunnable_steps(db, pipeline_id)

    from scistack_gui.runtime.db import get_db_path
    from scistack_gui.domain.graph_builder import path_input_display
    from scistack_gui.domain.variant_resolver import (
        filter_hidden_targets,
        hidden_call_ids_for_fn,
    )
    from scistack_gui.services.execution_service import (
        PYTHON_ON_MATLAB_ROUTE,
        declared_values_of,
        default_schema_level,
        derive_target_for_node,
        scope_steps,
        variable_inputs_view,
    )

    db_path = str(get_db_path())

    addpath_dirs: list[str] = []
    if matlab_registry._config is not None:
        addpath_dirs = [str(p) for p in matlab_registry._config.matlab_addpath]

    from scistack_gui.server import _find_scimatlab_matlab_dir

    scimatlab_dir = _find_scimatlab_matlab_dir()
    if scimatlab_dir:
        addpath_dirs = [scimatlab_dir] + addpath_dirs
        logger.info(
            "generate_matlab_pipeline_command: prepended scimatlab dir: %s",
            scimatlab_dir,
        )
    else:
        logger.warning(
            "generate_matlab_pipeline_command: scimatlab MATLAB directory not "
            "found; scidb.* may be unavailable in MATLAB"
        )

    _root = _reg.get_project_root()
    project_root: str | None = str(_root) if _root is not None else None

    saved_pis = {
        name: path_input_display(obj)
        for name, obj in _reg.get_path_inputs_registry().items()
    }
    parameter_values = ParameterValues.for_canvas(db, pipeline_id)
    from scistack_gui.domain.edge_view import effective_edges

    unapplied = unapplied_bindings(db, pipeline_id)
    if unapplied:
        logger.warning(
            "generate_matlab_pipeline_command: pipeline=%s refused, placement "
            "settings it can't apply: %s",
            pipeline_id,
            unapplied,
        )
        raise MatlabBindingError(
            "This MATLAB pipeline run can't apply submodule placement settings yet: "
            f"{'; '.join(unapplied)}. Clear them on the placement to run this pipeline."
        )

    # A submodule's steps are this pipeline's steps, as in a Python run
    # (build_backend_pipeline). Each scope's hides come from its own canvas.
    # Each name resolved once (registry.resolve_function), the same list
    # the plan preview and run routing read.
    scoped = scope_steps(db, pipeline_id)
    scoped_nodes = [(s["scope_id"], s["node_id"], s["function"]) for s in scoped]
    resolved_of = {(s["scope_id"], s["node_id"]): s for s in scoped}
    logger.info(
        "generate_matlab_pipeline_command: pipeline=%s covers %d function node(s) "
        "across %d scope(s)",
        pipeline_id,
        len(scoped_nodes),
        len({scope_id for scope_id, _node, _label in scoped_nodes}),
    )

    steps: list[dict] = []
    warnings: list[str] = []
    excluded_python: set[str] = set()
    missing: dict[str, str] = {}
    for scope_id, node_id, fn_label in scoped_nodes:
        resolved = resolved_of[(scope_id, node_id)]
        if resolved["language"] == "python":
            excluded_python.add(fn_label)
            continue
        if resolved["language"] is None:
            # Not a Python function either: say what it is (until 2026-12-07
            # a missing function was reported as "a Python function").
            missing[fn_label] = resolved["reason"]
            continue

        # Only the edges this node's canvas draws (edge_view, the one owner).
        view = effective_edges(
            db, scope_id, caller=f"generate_matlab_pipeline_command({scope_id})"
        )
        manual_nodes = view.manual_nodes
        manual_edges = view.wiring_list
        # The node's own canvas's hides (domain.visibility, the one owner).
        hidden_ids = view.visibility.hidden_node_ids(view.visibility.canvas_of_node(node_id))

        # This node's saved run options. A pipeline run has no live canvas
        # state to read -- it runs nodes the user never selected -- so the
        # stored config is the only source (docs/claude/gui-run-options-flow.md).
        step_run_options = pipeline_store.get_node_config(db, node_id).get(
            "runOptions"
        ) or {}

        targets = derive_target_for_node(db, node_id)
        # distribute/as_table are identity-bearing: they are folded into the
        # call_id that hidden-combo filtering matches on. Hardcoding them here
        # computed the call_id of a call this script will never make, so a
        # combo hidden on a distribute=true node stayed visible (and vice
        # versa). Pass what the step will actually run with.
        targets = filter_hidden_targets(
            targets,
            fn_label,
            hidden_call_ids_for_fn(hidden_ids, fn_label),
            RunOptions.from_config(step_run_options),
        )
        seen_target_keys: set = set()
        unique_targets: list[dict] = []
        for target in targets:
            key = (constants_identity_key(target["constants"]), target["output_type"])
            if key in seen_target_keys:
                continue
            seen_target_keys.add(key)
            unique_targets.append(target)
        unique_targets, skipped = _matlab_runnable_targets(unique_targets, fn_label)
        warnings.extend(skipped)

        # Same dispatch record as the single-node route: this step IS one
        # node, and the script about to run will write history under the
        # wiring its targets carry (D-2026-09-22-2).
        if unique_targets:
            from scistack_gui.services.execution_service import (
                record_dispatch_wirings,
            )

            record_dispatch_wirings(
                db, node_id, fn_label, unique_targets, params.get("run_id")
            )

        # Path inputs for this function — same two-source resolution
        # (DB-variant input_types, then canvas edges as the live overlay) as
        # generate_matlab_command, applied per-node here.
        path_input_params = resolve_path_input_params(
            fn_label, unique_targets, saved_pis, manual_edges, manual_nodes, node_id
        )
        _drop_project_root_folder(path_input_params, project_root)

        sweep_params = _collect_sweep_params(
            fn_label, parameter_values, manual_edges, manual_nodes, node_id
        )
        # A pipeline step IS one specific node, and its targets already carry
        # the resolved bindings (history's selectors, the node's own
        # statements on top) — rendered here, not re-derived.
        step_variable_inputs = variable_inputs_view(unique_targets, fn_label)
        if set(step_variable_inputs) == set(path_output_entries(step_variable_inputs)):
            step_variable_inputs = {**_collect_variable_inputs(
                fn_label, manual_edges, manual_nodes, node_id
            ), **step_variable_inputs}

        why_none = None
        if not unique_targets:
            from scistack_gui.services.execution_service import no_target_reason

            why_none = no_target_reason(db, node_id) or (
                "every target was hidden, or it has never run and has no output line"
            )
        steps.append(
            {
                "function_name": fn_label,
                "variants": unique_targets,
                # Why nothing runs, in words, for the script comment and the
                # error when no step is left (execution_service._wiring_blocker).
                "why_none": why_none,
                "schema_filter": params.get("schema_filter"),
                # Per NODE from its stored level, like the Python pipeline
                # route — not the pipeline request's one value for every step.
                "schema_level": default_schema_level(
                    db,
                    fn_label,
                    unique_targets,
                    stated=pipeline_store.get_node_config(db, node_id).get(
                        "schemaLevel"
                    ),
                    node_id=node_id,
                    route=f"matlab pipeline {pipeline_id}",
                )[0],
                "path_inputs": path_input_params if path_input_params else None,
                "sweeps": sweep_params if sweep_params else None,
                # Glue rides on the step's input bindings exactly as on a
                # single-node command; the pipeline script used to drop it,
                # so a glued step ran on unreshaped input (cleanup-audit F17).
                "glue": _collect_glue_chains(
                    fn_label, manual_edges, manual_nodes, node_id, parameter_values)
                or None,
                # This node's own location selection (cleanup-audit F36): the
                # pipeline script used one request-wide schema_filter for
                # every step and ignored each node's selection.
                "locations": pipeline_store.get_node_config(db, node_id).get(
                    "schemaSelection"
                )
                or None,
                "where": where_service.matlab_where_for_node(
                    db, node_id, route=f"matlab pipeline {pipeline_id}"
                )
                or None,
                "parameter_names": _collect_declared_names(
                    fn_label, manual_edges, manual_nodes, node_id
                )
                or None,
                "declared_values": declared_values_of(targets),
                "variable_inputs": (
                    step_variable_inputs if step_variable_inputs else None
                ),
                "run_options": step_run_options or None,
            }
        )

    for fn_label in sorted(excluded_python):
        warnings.append(f"'{fn_label}': {PYTHON_ON_MATLAB_ROUTE}")
    for fn_label in sorted(missing):
        warnings.append(f"'{fn_label}' skipped: {missing[fn_label]}")

    logger.info(
        "generate_matlab_pipeline_command: pipeline=%s, matlab_steps=%d, "
        "excluded_python=%d, missing=%s, project_root=%s",
        pipeline_id,
        len(steps),
        len(excluded_python),
        missing,
        project_root,
    )

    cmd = _fmt(
        pipeline_id=pipeline_id,
        steps=steps,
        db_path=db_path,
        schema_keys=list(db.dataset_schema_keys),
        mode=params.get("mode", "all"),
        target=params.get("target", ""),
        skip_computed=params.get("skip_computed", True),
        addpath_dirs=addpath_dirs if addpath_dirs else None,
        python_executable=sys.executable,
        project_root=project_root,
        entities_script=_entities_script(),
        entities_file=_entities_file(),
        run_id=params.get("run_id"),
        # The tab's key scope (`task = ROM`).
        key_scope=key_scope_service.pipeline_values(db, pipeline_id) or None,
        canvas_facts=canvas_facts_service.CanvasFacts(db).on(pipeline_id) or None,
    )
    logger.info(
        "generate_matlab_pipeline_command: pipeline=%s, command_length=%d",
        pipeline_id,
        len(cmd),
    )
    # See the single-function branch: advisory, surfaced in the run console,
    # and kept out of "warnings" so that list stays exactly the excluded
    # Python steps its callers and tests expect.
    from scistack_gui.services.matlab_command_format import (
        collect_var_types,
        variable_input_type_names,
        unresolvable_var_type_warning,
    )

    pipeline_var_types: set[str] = set()
    for step in steps:
        pipeline_var_types |= collect_var_types(step.get("variants") or [])
        pipeline_var_types |= set(
            variable_input_type_names(step.get("variable_inputs"))
        )
    diagnostics = [
        d for d in [unresolvable_var_type_warning(pipeline_var_types)] if d
    ]
    return {"command": cmd, "warnings": warnings, "diagnostics": diagnostics}
