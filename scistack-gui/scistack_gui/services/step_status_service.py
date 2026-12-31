"""Step verdicts, the data view and "Clean up outdated…" in the GUI (GitHub #28).

Thin wrappers over scidb: every state, word, chip and count comes from
``scidb.provenance.status`` / ``data_view`` / ``inspect.variant_cards``
(docs/claude/pipeline-status.md). This module only:

* attaches each canvas function node's verdict to the graph payload
  (:func:`attach_step_verdicts`), adding the one GUI-only reason (an input
  edge not connected) in the same chip;
* answers the ``data_view`` handler's parts;
* runs the bulk outdated clean-up as ONE delete (one trash batch, one Ctrl Z).
"""

from __future__ import annotations

import logging
import time

logger = logging.getLogger(__name__)

#: The GUI-only reason (an input edge not connected), shown in the same chip.
DISCONNECTED_REASON = {"kind": "disconnected", "count": None, "glyph": "✂", "text": "✂ input not connected"}

#: Variable nodes whose outdated variants are counted on a canvas build.
OUTDATED_VARIABLE_CAP = 200

PARTS = ("view", "step", "submodule", "outdated", "cleanup_plan", "roles", "cell")


def _compact(v) -> dict:
    """What a node carries: the words and counts, no per-location lists."""
    d = v.to_dict(location_limit=0)
    d.pop("outputs", None)
    for r in d.get("reasons", []):
        r["locations"] = r.get("locations", [])[:5]
    return d


def _outputs(data: dict) -> list:
    """The variables a function node's verdict is about. A Python ``plot_``
    step always records its figure, whether or not the figure's box is drawn:
    removing the box from the canvas also takes it off the node's outputs
    (``graph_builder.filter_hidden``), and until 2026-12-26 such a plot was
    never judged and stayed red."""
    named = data.get("output_classes") or data.get("output_types")
    if named:
        return list(named)
    from scistack_gui.services.execution_service import implicit_figure_of

    figure = implicit_figure_of(data.get("label") or "", data.get("pathOutputNames"))
    return [figure] if figure else []


def _question(data: dict, sites) -> dict:
    """What a canvas node's verdict is asked with, as plain data. It travels on
    the node (``data.judged_as``) and the step view sends it back, so the view
    asks what the node asked: which runs are its own (*sites*) is worked out
    only by a canvas build."""
    fn_name = data.get("label")
    # output_classes (graph_builder owns it): the Variable class per handle.
    # output_types are HANDLE names, which for MATLAB are signature params
    # scidb never stored. A node built without it (a manual node that never
    # ran) has Python-style handles.
    outputs = _outputs(data)
    return {
        "function_name": fn_name,
        "outputs": outputs,
        "call_ids": None if sites is None else sorted(sites),
        "inputs": {p: t for p, t in (data.get("input_params") or {}).items() if isinstance(t, str)},
        "level": data.get("schemaLevel"),
        # What every run of this node is limited to.
        "locations": data.get("schemaSelection"),
    }


def _judge(db, question: dict, registry: dict):
    """scidb's verdict for a :func:`_question`. The caller is inside the
    node's key scope."""
    from scidb import BaseVariable
    from scidb.provenance.status import step_status

    known = BaseVariable._all_subclasses
    fn_name = question["function_name"]
    return step_status(
        db,
        registry.get(fn_name) or fn_name,
        outputs=question.get("outputs") or None,
        call_id=question.get("call_ids"),
        fn_registry=registry,
        inputs={p: known[t] for p, t in (question.get("inputs") or {}).items() if t in known} or None,
        level=question.get("level"),
        locations=question.get("locations"),
    )


def attach_step_verdicts(
    db, nodes: list[dict], call_ids: "dict[str, set[str]]", facts=None,
) -> dict:
    """``node.data.verdict`` for every function node that names its outputs,
    and ``state`` on each of its variant rows. Never raises: a node whose
    verdict fails gets no chip, and is drawn red (:func:`own_state`).
    *call_ids*: ``{node id: its own call sites}``
    (``graph_service._own_call_ids``): two nodes of one function writing one
    variable are judged apart.
    *facts*: the build's ``CanvasFacts``, read here when absent.
    *nodes* may sit on other canvases: each is judged by its own.

    Returns ``{node id: scidb's full verdict}``, every place included: what a
    submodule's bar is counted from (``submodule_status_service``)."""
    t0 = time.perf_counter()
    fn_nodes = [
        n for n in nodes
        if n.get("type") == "functionNode" and _outputs(n.get("data") or {})
    ]
    judged_ids = {n["id"] for n in fn_nodes}
    unjudged = [
        str((n.get("data") or {}).get("label")) for n in nodes
        if n.get("type") == "functionNode" and n["id"] not in judged_ids
    ]
    registry = _status_registry(db, {n["data"].get("label") for n in fn_nodes if n["data"].get("label")})
    # Each node is judged inside the key scope of the tab it sits on
    # (`task = ROM`): a chip never counts another tab's locations.
    from scistack_gui.services import key_scope_service

    stated_scopes = key_scope_service.all_stated(db)
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    facts = facts or CanvasFacts(db)
    full: dict = {}
    done = failed = 0
    slowest = (0.0, "")
    for node in fn_nodes:
        data = node["data"]
        fn_name = data.get("label")
        t1 = time.perf_counter()
        try:
            question = _question(data, call_ids[node["id"]])
            data["judged_as"] = question
            if question["outputs"] != list(data.get("output_types") or []):
                logger.debug("[step_status] %s (%s): handles %s -> classes %s",
                             node["id"], fn_name, data.get("output_types"), question["outputs"])
            with key_scope_service.node_scope(db, node["id"], stated_scopes, facts):
                v = _judge(db, question, registry)
                # A row is one call site. Most nodes have one, already judged.
                by_site = {frozenset(call_ids[node["id"]]): v}
                for row in data.get("variants") or []:
                    if row.get("staged") or not row.get("call_id"):
                        continue
                    site = frozenset([row["call_id"]])
                    if site not in by_site:
                        by_site[site] = _judge(db, {**question, "call_ids": list(site)}, registry)
                    row["state"] = "red" if by_site[site].needs_running else "green"
            verdict = _compact(v)
            full[node["id"]] = v
            if data.get("disconnected"):
                verdict["reasons"] = [dict(DISCONNECTED_REASON), *verdict["reasons"]]
                verdict["chip"] = DISCONNECTED_REASON["text"]
                # A chip only (user's rule 2026-12-21): wiring says nothing
                # about whether the results are up to date.
            data["verdict"] = verdict
            if any(r.get("kind") == "code_changed" for r in verdict["reasons"]):
                offer = restore_offer(db, fn_name)
                if offer is not None:
                    data["restore_code"] = offer
            done += 1
        except Exception as e:  # a chip is never worth a failed canvas
            failed += 1
            logger.warning("[step_status] %s (%s): verdict not computed: %s: %s",
                           node["id"], fn_name, type(e).__name__, e)
        dt = time.perf_counter() - t1
        if dt > slowest[0]:
            slowest = (dt, str(fn_name))
    logger.info(
        "[step_status] %d verdict(s), %d failed, %d not judged (no output)%s, in %.1f ms (slowest %s %.1f ms)",
        done, failed, len(unjudged), f": {', '.join(sorted(unjudged))}" if unjudged else "", (time.perf_counter() - t0) * 1000, slowest[1], slowest[0] * 1000,
    )

    return full


def own_state(data: dict) -> str:
    """A function node's own state, before the variables it reads are looked
    at (``run_state.propagate_run_states``): its verdict's ``needs_running``.
    No verdict (no output drawn, or it failed) is red, never green. "pending":
    up to date, but a Parameter value staged in the GUI has not run."""
    verdict = data.get("verdict")
    if verdict is None or verdict["needs_running"]:
        return "red"
    staged = any(r.get("staged") and r.get("constants") for r in data.get("variants") or [])
    return "pending" if staged else "green"


def attach_outdated_variants(db, nodes: list[dict], variant_cards: dict) -> None:
    """``node.data.outdated_variants`` on the variable nodes. *variant_cards*:
    ``{variable: VariantCards}`` the build already made; a missing one is
    built here."""
    fns = {n["data"].get("label") for n in nodes if n.get("type") == "functionNode"}
    _attach_outdated_variants(db, nodes, _status_registry(db, fns - {None}), variant_cards)


def exclusions_wire(db) -> list[dict]:
    """The exclusions in force, for the Activity Bar tree ("Exclusions (N)"
    with reason and time). Read through Inspector (scidb owns them)."""
    from scidb.inspect import Inspector

    try:
        return [
            {"keys": e.schema, "reason": e.reason, "changed_at": e.changed_at, "variable": e.variable}
            for e in Inspector(db).exclusions()
        ]
    except Exception as e:  # the canvas never fails over its side panel
        logger.debug("[step_status] exclusions not read: %s", e)
        return []


def _attach_outdated_variants(
    db, nodes: list[dict], registry: dict, variant_cards: dict
) -> None:
    """``"2 outdated variants"`` on a variable node (scidb owns the flag).
    *variant_cards*: ``{variable: VariantCards}`` the build already made
    (``canvas_variants``), reused instead of built again."""
    var_nodes = [n for n in nodes if n.get("type") == "variableNode"][:OUTDATED_VARIABLE_CAP]
    t0 = time.perf_counter()
    names = [
        n["data"]["label"]
        for n in var_nodes
        if n["data"].get("label") and (n["data"].get("total_records") or n["data"].get("record_count"))
    ]
    counts = outdated_counts(db, names, registry, variant_cards)
    n_flagged = 0
    for node in var_nodes:
        n = counts.get(node["data"].get("label"), 0)
        if n:
            node["data"]["outdated_variants"] = n
            n_flagged += 1
    logger.info(
        "[step_status] outdated variants: %d of %d variable node(s) flagged in %.1f ms",
        n_flagged, len(var_nodes), (time.perf_counter() - t0) * 1000,
    )


def outdated_counts(db, names, registry: dict, variant_cards: dict) -> dict[str, int]:
    """``{variable: number of outdated variants}`` (scidb
    ``variant_outdated`` owns the flag). A variable whose flag fails is left
    out and logged; callers show it as not outdated, as the canvas always has."""
    from scidb.inspect.variant_cards import variant_outdated

    out: dict[str, int] = {}
    for name in names:
        if name in out:
            continue
        try:
            rows = variant_outdated(db, name, registry, cards=variant_cards.get(name))
        except Exception as e:
            logger.debug("[step_status] %s: outdated flag not computed: %s", name, e)
            continue
        out[name] = sum(1 for r in rows if r["outdated"] is True)
    return out


def members_wire(db, members: "dict | None", nodes: list[dict], record_counts: dict, variant_cards: dict) -> "dict | None":
    """The graph's ``pipeline_members`` (docs/claude/left-panel.md):
    ``{"variables": {name: outdated variants}, "functions": [names]}`` for
    the pipeline and every submodule inside it
    (``scope_service.pipeline_members``). A variable on this canvas reuses
    its node's count; one inside a submodule is counted here, by the same
    :func:`outdated_counts`. A variable whose flag failed is listed with 0. Never
    raises."""
    if members is None:
        return None
    from scistack_gui.services.graph_service import fn_registry_for

    t0 = time.perf_counter()
    on_canvas = {
        n["data"]["label"]: int(n["data"].get("outdated_variants") or 0)
        for n in nodes
        if n.get("type") == "variableNode" and (n.get("data") or {}).get("label")
    }
    inner = sorted(
        v for v in members["variables"]
        if v not in on_canvas and record_counts.get(v, 0) > 0
    )[:OUTDATED_VARIABLE_CAP]
    try:
        registry = fn_registry_for(members["functions"]) if inner else {}
        counts = outdated_counts(db, inner, registry, variant_cards)
    except Exception as e:  # the panel's colour is never worth a failed canvas
        logger.warning("[step_status] members: outdated not computed: %s: %s", type(e).__name__, e)
        counts = {}
    variables = {
        v: on_canvas[v] if v in on_canvas else counts.get(v, 0)
        for v in sorted(members["variables"])
    }
    logger.info(
        "[step_status] pipeline_members: %d variable(s) (%d inside submodules, %d outdated), "
        "%d function(s) in %.1f ms",
        len(variables), len(inner), sum(1 for c in variables.values() if c),
        len(members["functions"]), (time.perf_counter() - t0) * 1000,
    )
    return {"variables": variables, "functions": sorted(members["functions"])}


def data_view(
    db,
    part: str,
    *,
    variables: list[str] | None = None,
    variants: dict | None = None,
    everything: bool = False,
    function_name: str | None = None,
    node_id: str | None = None,
    judged_as: dict | None = None,
    variable: str | None = None,
    record_ids: list[str] | None = None,
    where: list[dict] | None = None,
    pipeline_id: str | None = None,
    name: str | None = None,
    steps: list[dict] | None = None,
    drawn: dict | None = None,
) -> dict:
    """The reply for one *part*:

    * ``view`` — every data-view column, its footer and the row locations,
      within the asking tab's key scope unless *everything*;
    * ``step`` — one step's verdict, and its inputs and outputs side by side
      at each location (the step view's "Now"). *judged_as* is the canvas
      node's own question (:func:`_question`); without it, every use of
      *function_name* is judged together;
    * ``submodule`` — every step inside a submodule read as one: its inputs,
      its end results (*variables*) and what is made inside, at each location
      (:func:`_submodule_view`);
    * ``outdated`` — one variable's cards, outdated or not;
    * ``cleanup_plan`` — every outdated variant with what deleting it removes;
    * ``roles`` — each schema key's role (crossed / planning / ragged) and
      the one-sentence meaning of each role, and whether ragged values are
      shared across variables;
    * ``cell`` — what made one cell's record(s) ("made by f v3 with …").
    """
    from scidb.inspect import Inspector

    from scistack_gui.services.graph_service import fn_registry_for

    if part not in PARTS:
        raise ValueError(f"data_view part must be one of {list(PARTS)}, got {part!r}")
    t0 = time.perf_counter()
    insp = Inspector(db)
    if part == "cell":
        from scidb.provenance.data_view import cell_detail

        if not variable:
            raise ValueError("data_view part 'cell' needs a variable")
        out = cell_detail(db, variable, list(record_ids or []))
    elif part == "roles":
        from scidb.store.key_roles import (
            EXAMPLE, MEANINGS, RAGGED_CHOICES, key_roles, ragged_shared,
        )

        out = {"roles": key_roles(db), "meanings": dict(MEANINGS),
               "schema_keys": list(db.dataset_schema_keys),
               "ragged_shared": ragged_shared(db),
               "ragged_choices": [{"shared": shared, **words} for shared, words in RAGGED_CHOICES.items()],
               "example": EXAMPLE}
    elif part == "view":
        from scidb.provenance.query import variable_type_edges, variable_types_in_pipeline_order
        from scidb.provenance.status import _producers

        duck = db._duck
        names = variables or variable_types_in_pipeline_order(duck, variable_type_edges(duck))
        fns = {p for n in names for p in _producers(duck, n)[:1]}
        # None (not the full list) for "every variable": scidb then lists every
        # saved location as a row, not only the shown columns' cells.
        import scidb
        from scistack_gui.domain.tabs import current_tab
        from scistack_gui.services import key_scope_service
        from scistack_gui.services.where_service import _variable_class

        # The tab's key scope, as its runs and its nodes' verdicts use: until
        # 2026-12-23 a 6MWT tab's view marked every other task's locations red.
        scope = {} if everything else key_scope_service.pipeline_values(db, current_tab())
        with scidb.within_key_scope(scope):
            out = insp.data_view(
                variables or None, fn_registry=_status_registry(db, fns), variants=variants,
                where=where, resolve_class=_variable_class,
            )
    elif part == "step":
        if not function_name:
            raise ValueError("data_view part 'step' needs a function_name")
        from scistack_gui.services import key_scope_service

        registry = _status_registry(db, [function_name])
        question = {**(judged_as or {}), "function_name": function_name}
        with key_scope_service.node_scope(db, node_id):
            v = _judge(db, question, registry)
            out = insp.step_view(v, fn_registry=registry, locations=question.get("locations"))
        out["cannot_run"] = _cannot_run(db, function_name, node_id)
        logger.info(
            "[step_view] %s node=%s: %s", function_name, node_id or "(none)", out["verdict"]["status_line"]
        )
    elif part == "submodule":
        out = _submodule_view(db, insp, pipeline_id, name or "", steps or [], variables or [], drawn or {})
    elif part == "outdated":
        if not variable:
            raise ValueError("data_view part 'outdated' needs a variable")
        from scidb.provenance.status import _producers

        out = {"variable": variable,
               "cards": insp.variant_outdated(variable, fn_registry_for(_producers(db._duck, variable)))}
    else:
        from scidb.provenance.query import variable_type_edges, variable_types_in_pipeline_order
        from scidb.provenance.status import _producers

        duck = db._duck
        names = variables or variable_types_in_pipeline_order(duck, variable_type_edges(duck))
        fns = {p for n in names for p in _producers(duck, n)}
        # Nothing binds the delete to this preview by fingerprint: the ticked
        # subset is not known here. cleanup_outdated re-checks each ticked
        # variant instead (scidb Mutator.delete_outdated).
        out = insp.outdated_cleanup(fn_registry_for(fns), names)
    logger.info("[data_view] part=%s in %.1f ms", part, (time.perf_counter() - t0) * 1000)
    return out


def _cannot_run(db, function_name: str, node_id: "str | None") -> "str | None":
    """``execution_service.cannot_run_reason``; a check that itself fails is
    logged and never costs the view."""
    from scistack_gui.services.execution_service import cannot_run_reason

    t0 = time.perf_counter()
    try:
        reason = cannot_run_reason(db, node_id)
    except Exception as e:  # noqa: BLE001 - the view is worth more than the check
        logger.warning("[step_view] %s node=%s: whether it can run was not checked: %r", function_name, node_id, e)
        return None
    logger.info("[step_view] %s node=%s: %s (checked in %.1f ms)", function_name, node_id or "(none)",
                f"can't run: {reason}" if reason else "can run", (time.perf_counter() - t0) * 1000)
    return reason


def _submodule_view(
    db, insp, pipeline_id: "str | None", name: str, steps: list[dict], outputs: list[str], drawn: dict
) -> dict:
    """*steps*: ``[{"ref", "title", "judged_as"}]`` in pipeline order, as the
    submodule's node carries them (``submodule_status_service``): each is
    judged on the question its canvas node asked, inside its own canvas's key
    scope. *drawn*: ``{"counts", "state"}`` the node is drawn with, compared
    here so that a view that disagrees with its node is in the log."""
    from scidb.provenance.query import current_record_snapshot
    from scistack_gui.services import key_scope_service
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    if not pipeline_id:
        raise ValueError("data_view part 'submodule' needs a pipeline_id")
    asked = [s for s in steps if (s.get("judged_as") or {}).get("function_name")]
    t0 = time.perf_counter()
    with current_record_snapshot(db._duck):  # one read of the current records for all of them
        registry = _status_registry(db, {s["judged_as"]["function_name"] for s in asked})
        stated, facts = key_scope_service.all_stated(db), CanvasFacts(db)
        members = []
        for s in asked:
            with key_scope_service.node_scope(db, s["ref"], stated, facts):
                members.append((s["ref"], s.get("title") or s["judged_as"]["function_name"],
                                _judge(db, s["judged_as"], registry)))
        judged_ms = (time.perf_counter() - t0) * 1000
        with key_scope_service.pipeline_scope(db, pipeline_id):
            out = insp.steps_view(name, members, outputs=outputs, fn_registry=registry)
    counts = out["group"]["state_counts"]
    logger.info(
        "[submodule_view] %s (%s): %d step(s) judged in %.1f ms; %s; to run: %s",
        name, pipeline_id, len(members), judged_ms, counts or "nothing counted",
        ", ".join(s["label"] for s in out["group"]["to_run"]) or "nothing",
    )
    if drawn.get("counts") is not None and drawn["counts"] != counts:
        logger.warning("[submodule_view] %s: its node was drawn with %s, the view counts %s "
                       "(normal once, right after a change)", name, drawn["counts"], counts)
    if drawn.get("state") == "green" and out["group"]["to_run"]:
        logger.warning("[submodule_view] %s: its node is green, but the view has step(s) to run", name)
    return out


def _matlab_file(fn_name: str) -> "str | None":
    """The ``.m`` file of a MATLAB function the registry knows, else None."""
    from scistack_gui.matlab import registry as matlab_registry

    if not fn_name or not matlab_registry.is_matlab_function(fn_name):
        return None
    return matlab_registry.get_matlab_function(fn_name).file_path


def restore_offer(db, fn_name: str) -> "dict | None":
    """``{"text"}`` when *fn_name*'s ``.m`` file can be put back to the version
    that last ran (``scimatlab.restore`` decides, as a dry run), else None:
    the node's "Use last-run code" button exists only when it would work."""
    path = _matlab_file(fn_name)
    if path is None:
        return None
    from scimatlab.restore import WOULD_RESTORE, restore_function

    try:
        row = restore_function(db, fn_name, path, dry_run=True)
    except Exception as e:  # an offer is never worth a failed canvas
        logger.warning("[restore] %s: offer not computed: %s: %s", fn_name, type(e).__name__, e)
        return None
    if row is None or row["action"] != WOULD_RESTORE:
        logger.info("[restore] %s: not offered (%s)", fn_name, row["text"] if row else "never ran")
        return None
    return {"text": row["text"]}


def restore_function_code(db, fn_name: str) -> dict:
    """Rewrite *fn_name*'s ``.m`` file to the version that last ran.
    ``{"ok", "action", "text", "path", "backup"}``; never raises for a
    function that cannot be restored, it says why in ``text``."""
    path = _matlab_file(fn_name)
    if path is None:
        text = f"{fn_name}: not a MATLAB function with a file in this project"
        logger.info("[restore] %s", text)
        return {"ok": False, "action": None, "text": text, "path": None, "backup": None}
    from scimatlab.restore import RESTORED, restore_function

    from scistack_gui.matlab import registry as matlab_registry

    row = restore_function(db, fn_name, path)
    if row is None:
        text = f"{fn_name}: has not saved any data, so there is no last-run version"
        return {"ok": False, "action": None, "text": text, "path": path, "backup": None}
    if row["action"] == RESTORED:
        # The registry's entry is the file as last scanned: re-read it now so
        # the canvas rebuild that follows compares the restored file.
        matlab_registry.current_matlab_function(fn_name, purpose="restore")
    logger.info("[restore] %s -> %s (backup=%s)", fn_name, row["action"], row["backup"])
    return {
        "ok": row["action"] == RESTORED, "action": row["action"], "text": row["text"],
        "path": row["path"], "backup": row["backup"],
    }


def _status_registry(db, fn_names) -> dict:
    """The function registry for a status question: *fn_names* plus every
    function that has recorded data, because a step is outdated when ANY
    function upstream of it was edited (scidb owns the rule:
    ``status._upstream_code_changed``), and scidb can only compare the
    functions it is handed."""
    from scidb.provenance.status import recorded_functions

    from scistack_gui.services.graph_service import fn_registry_for

    asked = {n for n in fn_names if n}
    upstream = set(recorded_functions(db)) - asked
    registry = fn_registry_for(asked | upstream)
    logger.debug(
        "[step_status] registry for %d function(s) + %d recorded upstream: %d not found %s",
        len(asked), len(upstream),
        len([n for n in asked | upstream if n not in registry]),
        sorted(n for n in asked | upstream if n not in registry),
    )
    return registry


def cleanup_outdated(db, targets: list[dict], reason: str) -> dict:
    """Delete the ticked outdated variants in ONE ``delete_variant`` call:
    one tombstone, one trash batch, one Ctrl Z. scidb refuses the call if a
    ticked variant is no longer outdated (``Mutator.delete_outdated``).

    Until 2026-12-20 this passed a fingerprint taken here, at delete time, so
    the guard compared the database with itself and never refused anything
    (.claude/plan-gui-state-one-owner.md, stage 1)."""
    from scidb.inspect.mutate import Mutator
    from scidb.provenance.status import _producers

    from scistack_gui.services.graph_service import fn_registry_for
    from scistack_gui.services.variant_cards_service import _jsonable
    from scistack_gui.stores import history

    if not targets:
        raise ValueError("Tick at least one variant to clean up.")
    reason = (reason or "").strip() or "clean up outdated variants"
    fns = {p for t in targets for p in _producers(db._duck, t["variable"])}
    result = Mutator(db).delete_outdated(targets, reason, fn_registry_for(fns))
    if result.extra.get("undoable"):
        history.note_trash(result.extra["tombstone_id"])
    logger.info(
        "[data_view] cleanup_outdated: %d target(s), deleted %s",
        len(targets), result.extra.get("by_variable"),
    )
    return _jsonable(result)


def set_key_roles(db, planning: list[str], ragged: list[str]) -> dict:
    """The Schema Keys dialog's role choice per key (scidb.store.key_roles
    owns the setting)."""
    from scidb.store.key_roles import key_roles, set_key_roles as _set

    changed = _set(db, planning=list(planning), ragged=list(ragged), source="gui")
    return {"roles": key_roles(db), "changed": changed}
