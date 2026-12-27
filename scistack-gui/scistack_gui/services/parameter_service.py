"""
Parameter creation and editing — the single source of truth for writing
named ``scidb.Parameter(...)`` declarations to source.

A Parameter is a named thing with one or more values, replacing the former
Constant (one) / Sweep (many) split — see
docs/claude/entity-editability-model.md (D6). One service, because there is
one concept: adding a value is adding an argument, never a change of kind.

A Parameter is source-scanned (see
docs/claude/code-discovery-categories.md), so "create from the GUI" means
appending a real declaration to the configured ``variable_file`` and
refreshing the registry — never writing a bare name to layout.json.

The declaration text is rendered by ``scifor.project.source_edit.render_parameter``
(Python) / ``matlab_parser.render_matlab_parameter`` (MATLAB), which own the
declaration grammar. :func:`update_parameter` rewrites an existing
declaration in place through ``target_file_service.update_declaration``,
which owns the write policy (entities-file confinement, stale-file guard,
atomic write, rollback).

Which of the declared values each TAB uses is a second fact, owned by
``domain.parameter_values``. :func:`edit_in_tab` is the one writer of it: every
edit in the panel or on the node is made from a tab, and changes no other tab
(``docs/claude/parameter-values-per-tab.md``).
"""

from __future__ import annotations

import logging

from scistack_gui.services.target_file_service import (
    append_and_refresh,
    validate_entity_name,
)

logger = logging.getLogger(__name__)


def create_parameter(
    name: str, values: "list | None" = None, description: str = ""
) -> dict:
    """Append ``NAME = scidb.Parameter(...)`` to the configured
    ``variable_file`` and refresh the registry.

    An empty *values* writes a Parameter with **no values** — the GUI's "New
    parameter" form only collects a name, and the user fills in the value(s)
    afterwards, in the panel or in source. It used to scaffold a placeholder
    ``0`` instead, which is indistinguishable from a declared value once
    written: it showed as a checked value on the node, fed ``for_each``, and
    any run started before the user noticed stamped ``0`` into records.

    Declared-but-unvalued is legal at rest and refused at execution — see
    ``scidb.model.parameter`` and ``scifor.require_alternatives``.

    Returns ``{"ok": True, "name": name}`` on success, ``{"ok": False,
    "error": ...}`` on failure (invalid name, name collision, no configured
    target file, or a write/refresh failure).
    """
    from scistack_gui.project import registry

    err = validate_entity_name(name)
    if err:
        return {"ok": False, "error": err}
    if name in registry.get_parameters_registry():
        return {"ok": False, "error": f"A Parameter named '{name}' already exists."}
    from scidb import parameter_name_refusal

    refusal = parameter_name_refusal(name)
    if refusal:
        return {"ok": False, "error": f"'{name}': {refusal}."}

    values = list(values or [])
    if not values:
        logger.info(
            "[parameter_service] create_parameter: %r declared with no values "
            "yet — it must be given at least one before anything wired to it "
            "can run",
            name,
        )

    from scistack_gui.services.target_file_service import (
        get_or_create_target_file,
        is_toml_target,
        write_entity,
    )

    target_file, target_err = get_or_create_target_file()
    if target_file is None:
        return {"ok": False, "error": target_err}

    logger.info(
        "[parameter_service] create_parameter: name=%r %d value(s) description=%r "
        "target=%s",
        name,
        len(values),
        description,
        target_file,
    )

    if is_toml_target(target_file):
        from scifor.project.entities_file import render_parameter_value

        if description:
            # The TOML format has no home for it (plan D4). Say so rather
            # than dropping it silently -- a description that vanishes with
            # no trace is worse than one that never appeared.
            logger.warning(
                "[parameter_service] Dropping description %r for %r: the TOML "
                "entities file has no description field; declare the Parameter "
                "in Python if you need one",
                description,
                name,
            )
        err = write_entity(
            target_file,
            section="parameters",
            name=name,
            rendered=render_parameter_value(values),
        )
    else:
        from scifor.project.source_edit import render_parameter

        line = f"\n{name} = {render_parameter(values, description)}\n"
        err = append_and_refresh(line, target_file)

    if err:
        return err
    return {"ok": True, "name": name}


def update_parameter(
    name: str,
    values: list,
    description: str = "",
    group: "dict | None" = None,
) -> dict:
    """Rewrite an existing Parameter's declaration in place, in whichever
    language declared it.

    Adding a value is just a longer *values* list — there is no separate
    "convert" operation, because there is no second kind to convert to
    (D6). An empty *values* is **accepted**: a Parameter's value set may be
    empty at any time, not only at creation, so removing the last value is
    allowed rather than blocked. Values that have already run keep their DB
    history and stay visible on the node as ``history`` rows; a run wired to
    the now-empty Parameter fails loudly at ``for_each`` expansion.

    *group* marks these values as one **generated set** —
    ``{"kind": "range"|"list", "spec": {...}}`` — which is display state
    only: the panel's "Replace values" button sends it, the "Add value"
    button does not, and that is the whole of how the two are told apart.
    It is recorded in the GUI's own store rather than in source, so the
    declaration stays a flat list of values in every language and nothing
    about ``version_keys`` or MATLAB parity changes. Passing ``None`` does
    NOT clear an existing group by itself — adding a value alongside a
    generated set leaves the set intact — it only drops one that has stopped
    describing what source declares (see :func:`_record_value_group`).
    ``group["values"]``: the generated ones, when *values* also holds other tabs'.

    What each tab uses is untouched: :func:`edit_in_tab` for that.
    """
    from scifor.project.entities_file import render_parameter_value
    from scifor.project.source_edit import render_parameter

    from scistack_gui.matlab.parser import render_matlab_parameter
    from scistack_gui.services.target_file_service import update_declaration

    if not values:
        # Worth a line in scistack.log: this is the one edit that can take a
        # wired, previously-runnable Parameter back to un-runnable.
        from scistack_gui.project import registry

        existing = registry.get_parameters_registry().get(name)
        logger.info(
            "[parameter_service] update_parameter: emptying %r (%d declared "
            "value(s) dropped) — anything wired to it cannot run until it has "
            "a value again",
            name,
            len(existing.values) if existing is not None else 0,
        )

    result = update_declaration(
        "parameter",
        name,
        python_expr=render_parameter(values, description),
        matlab_expr=render_matlab_parameter(values, description),
        toml_expr=render_parameter_value(values),
    )
    if result.get("ok"):
        _record_value_group(name, values, group)
    return result


def _record_value_group(name: str, values: list, group: "dict | None") -> None:
    """Persist (or clear) the generated-set marker for *name*.

    Best-effort and never fatal: the values are already written to source by
    the time this runs, and a missing database must not turn a successful
    edit into a reported failure. Losing the marker costs the compact row on
    the canvas, nothing else.
    """
    from scistack_gui.stores import pipeline_store

    try:
        from scistack_gui.runtime.db import get_db

        db = get_db()
    except Exception as e:  # pragma: no cover - depends on GUI db state
        logger.warning(
            "[parameter_service] no database while recording the value group "
            "for %r (%s) — values were written, grouping was not",
            name,
            e,
        )
        return
    if db is None:
        return

    if group:
        members = group.get("values") or values
        pipeline_store.set_parameter_value_group(
            db,
            name,
            kind=group.get("kind", "list"),
            spec=group.get("spec") or {},
            values=[str(v) for v in members],
        )
        logger.info(
            "[parameter_service] %r: %d value(s) recorded as one generated "
            "set (kind=%s)",
            name,
            len(members),
            group.get("kind", "list"),
        )
        return

    # No group given: this is an ordinary edit ("Add value", a removal, a
    # rewrite from source). It does NOT clear an existing group by itself —
    # adding a value alongside a generated set leaves the set intact, and the
    # extra value simply renders as its own row. The group only dies when it
    # stops describing what source declares, which is exactly the check
    # ``build_parameter_nodes`` applies on every read; doing it here too just
    # means the dead row is gone at the moment it dies, rather than being
    # ignored until something overwrites it.
    existing = pipeline_store.get_parameter_value_groups(db).get(name)
    if existing is None:
        return
    declared = {str(v) for v in values}
    missing = [m for m in existing["values"] if m not in declared]
    if missing:
        pipeline_store.clear_parameter_value_group(db, name)
        logger.info(
            "[parameter_service] %r: generated set dropped — %d of its %d "
            "value(s) are no longer declared (%s)",
            name,
            len(missing),
            len(existing["values"]),
            missing,
        )


# ---------------------------------------------------------------------------
# The values one tab uses
# ---------------------------------------------------------------------------


def tabs_holding(db, view) -> "dict[str, set[str]]":
    """``{Parameter: {tab}}``: the tabs with it on their canvas, or in a
    submodule placed there. *view*: an ``EdgeView`` of any canvas."""
    from scistack_gui.domain.graph_builder import endpoint_ref
    from scistack_gui.domain.tabs import tabs_placing

    vis, nodes = view.visibility, view.manual_nodes
    canvases: dict[str, set[str]] = {}

    def on(node_id: str, canvas: str) -> None:
        ref = endpoint_ref(node_id, nodes)
        if ref.startswith("param:") and not vis.node_hidden_on(canvas, node_id):
            canvases.setdefault(ref[len("param:"):], set()).add(canvas)

    for node_id in nodes:
        on(node_id, vis.canvas_of_node(node_id))
    for canvas, positions in vis.positions_by_scope.items():
        for node_id in positions:
            on(node_id, canvas)
    for edge in view.drawn:
        if endpoint_ref(edge.get("source") or "", nodes).startswith("param:"):
            for canvas in vis.canvases_of_edge(edge):
                on(edge["source"], canvas)
    tabs = {c: tabs_placing(db, c) or {c} for c in set().union(*canvases.values())}
    return {name: set().union(*(tabs[c] for c in on_)) for name, on_ in canvases.items()}


def used_in_other_tabs(db, view, here) -> "dict[str, dict[str, list[str]]]":
    """``{Parameter: {value text: [tab name]}}``: who else uses each value.
    *here*: the asking tab's ``ParameterValues``."""
    from scistack_gui.stores import pipeline_store

    names = {p["pipeline_id"]: p["name"] for p in pipeline_store.list_pipelines(db)}
    out: dict[str, dict[str, list[str]]] = {}
    for name, tabs in tabs_holding(db, view).items():
        for tab in sorted(tabs & set(names) - {here.tab}, key=names.get):
            for text in here.in_tab(tab).texts(name):
                out.setdefault(name, {}).setdefault(text, []).append(names[tab])
    return out


#: What :func:`edit_in_tab` can do with the values it is given.
ACTIONS = ("add", "remove", "tick", "untick", "edit", "replace")


def edit_in_tab(
    db, name: str, action: str, values: list, *, canvas: "str | None" = None,
    old=None, group: "dict | None" = None,
) -> dict:
    """Change which values of Parameter *name* the tab of *canvas* uses, and
    its declaration when the set of values itself changes:

    * ``add``: a typed value. It joins this tab's values, except in a tab that
      was only sharing other tabs' values: there it replaces them (``note``).
    * ``remove``: leaves this tab; leaves the declaration when no other tab
      uses it.
    * ``tick`` / ``untick``: declared values, this tab only.
    * ``replace``: exactly *values* here (*group*: they are a generated set).
    * ``edit``: *old* becomes ``values[0]`` in every tab using it (user
      decision D1, 2026-12-27).

    Choosing in one tab never changes another: a tab that has not chosen, and
    would now run with something else, keeps what it had as its own choice."""
    from scistack_gui.domain.edge_view import effective_edges
    from scistack_gui.domain.parameter_values import Choice, ParameterValues, is_one_of
    from scistack_gui.domain.tabs import current_tab, tab_for
    from scistack_gui.ids import ROOT_SCOPE
    from scistack_gui.project import registry
    from scistack_gui.stores import intent_store

    if action not in ACTIONS:
        return {"ok": False, "error": f"Unknown action {action!r}; one of {', '.join(ACTIONS)}."}
    tab = tab_for(db, canvas or current_tab() or ROOT_SCOPE)
    if tab is None:
        return {"ok": False, "error": "This submodule is on several tabs, each with its own "
                                      "values. Open it from the tab to change."}
    param = registry.get_parameters_registry().get(name)
    if param is None:
        return {"ok": False, "reason": "unknown", "error": f"Parameter '{name}' is not declared."}

    before = ParameterValues.load(db, tab)
    choices = before.choices.get(name) or {}
    holders = tabs_holding(db, effective_edges(db, None, caller="edit_in_tab")).get(name, set())
    others = {t: before.in_tab(t).values(name) for t in (holders | set(choices)) - {tab}}
    elsewhere = {str(v) for vs in others.values() for v in vs}
    declared, mine = param.values, before.values(name)
    given = {str(v) for v in values}
    new = [v for v in values if not is_one_of(v, map(str, declared))]
    note = None
    rows: dict = {}

    if action == "edit":
        if len(values) != 1:
            return {"ok": False, "error": "Give one new value."}
        was = {str(old)}

        def edited(vs) -> list:
            out: list = []
            for v in (values[0] if is_one_of(v, was) else v for v in vs):
                if not is_one_of(v, map(str, out)):
                    out.append(v)
            return out

        if not any(is_one_of(v, was) for v in declared):
            return {"ok": False, "error": f"'{old}' is not a value of '{name}'."}
        declared_now, mine_now = edited(declared), None
        rows = {
            (name, t): Choice(tuple(_storable(edited(c.values))), c.kept)
            for t, c in choices.items() if any(is_one_of(v, was) for v in c.values)
        }
    else:
        declared_now = [*declared, *new]
        if action == "add":
            own = tab in choices and not choices[tab].kept
            sharing = not own and any(t in holders for t in others)
            if sharing and mine and not all(is_one_of(v, map(str, mine)) for v in values):
                mine_now = values
                note = (
                    f"This tab now uses only {', '.join(map(str, values))}. "
                    + (f"Tick {mine[0]} to use both." if len(mine) == 1
                       else "Tick the others to use them too.")
                )
            else:
                mine_now = [*mine, *values]
        elif action == "tick":
            if new:
                return {"ok": False, "error": f"{new} not declared for '{name}'."}
            mine_now = [*mine, *values]
        elif action == "replace":
            mine_now = values
            declared_now = [v for v in declared if is_one_of(v, elsewhere | given)] + new
        else:
            mine_now = [v for v in mine if not is_one_of(v, given)]
            declared_now = [
                v for v in declared
                if action == "untick" or not is_one_of(v, given) or is_one_of(v, elsewhere)
            ]

    if [*map(repr, declared_now)] != [*map(repr, declared)] or group:
        if group:
            group = {**group, "values": values}
        result = update_parameter(name, declared_now, param.description, group)
        if not result.get("ok"):
            return result
    if mine_now is not None:
        texts = {str(v) for v in mine_now}
        chosen = [v for v in declared_now if is_one_of(v, texts)]
        # No values anywhere is not a choice: the next one typed is shared.
        rows[(name, tab)] = Choice(tuple(_storable(chosen))) if declared_now else None
        after = {**choices, tab: rows[(name, tab)]} if declared_now else {
            t: c for t, c in choices.items() if t != tab}
        now = ParameterValues({**before.declared, name: _of(declared_now)}, {name: after})
        for t, had in others.items():
            if t not in choices and had and now.in_tab(t).texts(name) != {str(v) for v in had}:
                rows[(name, t)] = Choice(tuple(_storable(had)), kept=True)
    if rows:
        intent_store.set_parameter_choices(db, rows)
    for (_n, t), c in rows.items():
        logger.info(
            "[parameter-values] '%s' in tab %s: %s (%s of %r in tab %s)",
            name, t,
            "no choice" if c is None else f"{list(c.values)!r}{' (kept)' if c.kept else ''}",
            action, values, tab,
        )
    return {"ok": True, "name": name, **({"note": note} if note else {})}


def _storable(values) -> list:
    """Choices are matched as text, so a value JSON would change (a tuple) is
    stored as its text."""
    return [v if isinstance(v, (str, int, float, bool)) else str(v) for v in values]


def _of(values: list):
    from scidb import Parameter

    return Parameter(*values)
