"""A tab's key scope, for the GUI (the rule and the store are scidb's:
``scidb.store.key_scope``).

A hypothesis tab can state the schema key values its steps run within
(``task = ROM``). This module only answers "which scope is this node or
pipeline in" and hands the values to scidb; every run and status path of the
GUI enters the scope through :func:`node_scope` / :func:`pipeline_scope`.

The scope is the one stated on the canvas a node sits on
(``intent_store.scope_of_node``, the owner of "which canvas"). A submodule's
own canvas has its own (usually none); a pipeline run of a tab runs its
submodules inside the tab's scope.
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


def node_values(db, node_id: "str | None", stated: "dict | None" = None) -> dict:
    """The key values of the canvas *node_id* sits on. *stated*: every
    stored scope (``key_scope.key_scopes``) when the caller asks for many
    nodes; with none stored, no canvas lookup is made."""
    if not node_id:
        return {}
    if stated is not None and not stated:
        return {}
    from scistack_gui.stores import intent_store

    scope = intent_store.scope_of_node(db, node_id)
    return (stated or {}).get(scope, {}) if stated is not None else pipeline_values(db, scope)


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
def node_scope(db, node_id: "str | None", stated: "dict | None" = None, facts=None):
    """Run the body inside the scope of *node_id*'s canvas, and under what that
    canvas says about Parameter values (``canvas_facts_service``; *facts*: its
    ``CanvasFacts``, when the caller asks for many nodes)."""
    from scidb.store import canvas_facts

    from scistack_gui.services import canvas_facts_service
    from scistack_gui.stores import intent_store

    if facts is None:
        said = canvas_facts_service.on_node(db, node_id)
    else:
        said = facts.on(intent_store.scope_of_node(db, node_id) if node_id else None)
    with scidb.within_key_scope(node_values(db, node_id, stated)) as values, canvas_facts.within(said):
        yield values


@contextmanager
def pipeline_scope(db, pipeline_id: "str | None"):
    """Run the body inside the scope stated on *pipeline_id*, and under what
    that canvas says about Parameter values."""
    from scidb.store import canvas_facts

    from scistack_gui.services.canvas_facts_service import CanvasFacts

    with (
        scidb.within_key_scope(pipeline_values(db, pipeline_id)) as values,
        canvas_facts.within(CanvasFacts(db).on(pipeline_id)),
    ):
        yield values
