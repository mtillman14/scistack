"""A tab's key scope, for the GUI (the rule and the store are scidb's:
``scidb.store.key_scope``).

A hypothesis tab can state the schema key values its steps run within
(``task = ROM``). This module only answers "which scope is this node or
pipeline in" and hands the values to scidb; every run and status path of the
GUI enters the scope through :func:`node_scope` / :func:`pipeline_scope`.

The scope is the one stated on the canvas a node sits on
(``intent_store.scope_of_node``, the owner of "which canvas"). A submodule's
own canvas usually states none: then the tab it is placed on says it, at any
depth, for a run of one step as for a pipeline run (2026-12-21). Placed on
several tabs: the one the user opened it from (the run request's ``tab_id``),
else the one scope they agree on (:func:`node_values`).
"""

from __future__ import annotations

import logging
from contextlib import contextmanager

import scidb

logger = logging.getLogger(__name__)


def pipeline_values(db, pipeline_id: "str | None") -> dict:
    """The key values stated on *pipeline_id* (empty: none)."""
    if not pipeline_id:
        return {}
    try:
        return scidb.key_scope(pipeline_id, db)
    except Exception as exc:  # an old or read-only database has no table: no scope
        logger.debug("[key_scope] %s: not read (%r)", pipeline_id, exc)
        return {}


def node_values(
    db, node_id: "str | None", stated: "dict | None" = None, tab: "str | None" = None
) -> dict:
    """The key values *node_id* runs within. *stated*: every stored scope
    (``key_scope.key_scopes``) when the caller asks for many nodes; with none
    stored, no canvas lookup is made.

    The canvas the node sits on says it when it states a scope. A submodule's
    canvas usually states none: then the tab it is placed on, at any depth,
    says it (2026-12-21: loadDelsysEMGOneFile inside preprocess_emg inside
    segment_emg_joint_angles ran every task while the 6MWT tab said
    task=6MWT). Placed on several tabs: the one the user opened it from
    (*tab*, user decision D1), else the one scope those tabs agree on, else
    none (WARN)."""
    if not node_id:
        return {}
    if stated is not None and not stated:
        return {}
    from scistack_gui.stores import intent_store

    scopes = stated if stated is not None else None

    def values(pid: str) -> dict:
        return (scopes or {}).get(pid, {}) if scopes is not None else pipeline_values(db, pid)

    canvas = intent_store.scope_of_node(db, node_id)
    own = values(canvas)
    if own:
        return own
    tabs = _tabs_placing(db, canvas)
    if not tabs:
        return own
    if tab in tabs:
        chosen = values(tab)
        if chosen:
            logger.info(
                "[key_scope] %s: within %s from tab %s (opened from it; canvas %s)",
                node_id, chosen, tab, canvas,
            )
        return chosen
    distinct = {repr(sorted(v.items())): v for v in (values(t) for t in tabs) if v}
    if len(distinct) == 1:
        chosen = next(iter(distinct.values()))
        logger.info(
            "[key_scope] %s: within %s from the tab(s) %s placing canvas %s",
            node_id, chosen, sorted(tabs), canvas,
        )
        return chosen
    if len(distinct) > 1:
        logger.warning(
            "[key_scope] %s: canvas %s is placed on tabs %s with different scopes "
            "%s and no tab was named; running within none",
            node_id, canvas, sorted(tabs), list(distinct.values()),
        )
    return {}


def _tabs_placing(db, canvas: str) -> set[str]:
    """The top-level canvases (tabs) *canvas* is placed on, at any depth;
    empty for a tab itself or a canvas nothing places."""
    from scistack_gui.stores import pipeline_store as ps

    try:
        uses = ps.get_pipeline_uses(db)
    except Exception as exc:  # an old database: no placements
        logger.debug("[key_scope] placements not read (%r)", exc)
        return set()
    parents: dict[str, set[str]] = {}
    for u in uses:
        parents.setdefault(u["child_pipeline_id"], set()).add(u["parent_pipeline_id"])
    if canvas not in parents:
        return set()
    tabs: set[str] = set()
    seen: set[str] = set()
    todo = [canvas]
    while todo:
        c = todo.pop()
        if c in seen:
            continue
        seen.add(c)
        up = parents.get(c)
        if up:
            todo.extend(up)
        elif c != canvas:
            tabs.add(c)
    return tabs


def all_stated(db) -> dict:
    """Every stored scope, ``{pipeline_id: {key: [values]}}``; empty on a
    database without the table."""
    try:
        return scidb.key_scopes(db)
    except Exception as exc:
        logger.debug("[key_scope] scopes not read (%r)", exc)
        return {}


#: A key with more values than this offers no list in the scope editor
#: (a scope is stated on a key with a handful of values, such as a task).
MAX_CHOICES = 50


def choices(db) -> dict:
    """``{key: [values]}`` the scope editor offers: every schema key, with
    the values it holds (and those a stored scope names) when there are at
    most :data:`MAX_CHOICES`. A value not listed can still be typed."""
    try:
        keys = list(db.dataset_schema_keys)
        # Values a project has declared before any record holds them: by a
        # tab's scope, or by the scope of a stored key order (`task = ROM`).
        named: dict[str, list[str]] = {
            k: list(v) for k, v in scidb.key_order_stated_values(db).items()
        }
        for values in all_stated(db).values():
            for key, vals in values.items():
                named.setdefault(key, []).extend(vals)
        out: dict[str, list[str]] = {}
        for key in keys:
            known = scidb.key_scope_known_values(key, db)
            merged = list(dict.fromkeys([*known, *named.get(key, [])]))
            out[key] = merged if len(merged) <= MAX_CHOICES else []
        return out
    except Exception as exc:
        logger.debug("[key_scope] choices not read (%r)", exc)
        return {}


@contextmanager
def node_scope(
    db, node_id: "str | None", stated: "dict | None" = None, facts=None, tab: "str | None" = None
):
    """Run the body inside the scope of *node_id*'s canvas, and under what that
    canvas says about Parameter values (``canvas_facts_service``; *facts*: its
    ``CanvasFacts``, when the caller asks for many nodes)."""
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    said = (facts or CanvasFacts(db)).on_node(node_id)
    with scidb.within_key_scope(node_values(db, node_id, stated, tab)) as values, scidb.within_canvas_facts(said):
        yield values


@contextmanager
def pipeline_scope(db, pipeline_id: "str | None"):
    """Run the body inside the scope stated on *pipeline_id*, and under what
    that canvas says about Parameter values."""
    from scistack_gui.services.canvas_facts_service import CanvasFacts

    with (
        scidb.within_key_scope(pipeline_values(db, pipeline_id)) as values,
        scidb.within_canvas_facts(CanvasFacts(db).on(pipeline_id)),
    ):
        yield values
