"""Which TAB a question is asked from: the one owner.

A submodule may be placed on several tabs, and each tab connects its ports its
own way (user decision 2026-12-23, docs/claude/submodule-ports.md "One wiring per
tab"). So "what feeds this step?" has an answer only for a tab, as "which key
values does it run within?" already did (``services.key_scope_service``).

The tab is the first crumb of the user's breadcrumb. It arrives with every
request (``api.handlers`` enters :func:`within_tab`), a run's thread keeps it
(``run_service._start_run_thread``), and readers ask :func:`tab_for`. It is
never a parameter handed from function to function: about 25 readers need it,
and one that forgot would silently mix two tabs' inputs.
"""

from __future__ import annotations

import functools
import inspect
import logging
from contextlib import contextmanager
from contextvars import ContextVar

logger = logging.getLogger(__name__)

_TAB: "ContextVar[str | None]" = ContextVar("scistack_gui_tab", default=None)


@contextmanager
def within_tab(tab: "str | None"):
    """Run the body as asked from *tab* (``None``: no tab named)."""
    token = _TAB.set(tab or None)
    try:
        yield tab
    finally:
        _TAB.reset(token)


def current_tab() -> "str | None":
    return _TAB.get()


def tabs_placing(db, canvas: str, uses: "list | None" = None) -> set[str]:
    """The top-level canvases (tabs) *canvas* is placed on, at any depth;
    empty for a tab itself or a canvas nothing places. A leftover parent that
    is no visible tab (a deleted tab, an unplaced submodule) counts only when
    there is no real one."""
    from scistack_gui.stores import pipeline_store as ps

    if uses is None:
        try:
            uses = ps.get_pipeline_uses(db)
        except Exception as exc:  # an old database: no placements
            logger.debug("[tabs] placements not read (%r)", exc)
            return set()
    parents: dict[str, set[str]] = {}
    for u in uses:
        parents.setdefault(u["child_pipeline_id"], set()).add(u["parent_pipeline_id"])
    tops: set[str] = set()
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
            tops.add(c)
    if len(tops) > 1:
        shown = {h["pipeline_id"] for h in ps.list_hypotheses(db)}
        return (tops & shown) or tops
    return tops


def tab_for(db, canvas: str, uses: "list | None" = None) -> "str | None":
    """The tab *canvas* is asked about from: itself when nothing places it,
    the request's tab when that one holds it, else the only tab that does.
    ``None``: several tabs hold it and none was named."""
    tabs = tabs_placing(db, canvas, uses)
    if not tabs:
        return canvas
    asked = current_tab()
    if asked in tabs:
        return asked
    return next(iter(tabs)) if len(tabs) == 1 else None


def settings_scopes(db, canvas: str, uses: "list | None" = None) -> "dict[str, str]":
    """``{tab: scope}``: where each tab keeps its level, location selection and
    where-filters for the steps on *canvas* (``intent_store``'s
    ``schema_location``). THE owner of that spelling.

    A tab's own canvas keeps them under its own id. A submodule's steps and
    wiring are one instance on every tab, but these three are each tab's own
    (user decision 2026-12-26: 6MWT has trials, 5x STS has none), kept under
    ``<submodule>@<tab>``. A library submodule cannot be edited here, so every
    tab uses the settings it ships with, kept on its canvas."""
    from scistack_gui.stores import pipeline_store as ps

    tabs = tabs_placing(db, canvas, uses)
    if not tabs:
        return {canvas: canvas}
    if ps.library_owner(db, canvas) is not None:
        return dict.fromkeys(tabs, canvas)
    return {tab: f"{canvas}@{tab}" for tab in tabs}


def settings_scope(db, canvas: str, uses: "list | None" = None) -> "str | None":
    """:func:`settings_scopes` for the tab this is asked from; ``None`` when
    several tabs hold *canvas*, each with its own, and none was named."""
    scopes = settings_scopes(db, canvas, uses)
    if len(set(scopes.values())) == 1:
        return next(iter(scopes.values()))
    return scopes.get(tab_for(db, canvas, uses) or "")


def settings_tab(db, node_id: "str | None") -> "dict | None":
    """For the settings panel: ``{"name"}`` of the tab a step's level, locations
    and filters are for, when other tabs have their own; ``name`` None when no
    tab was named, so they cannot be set. ``None``: the step has one set."""
    from scistack_gui.stores import intent_store
    from scistack_gui.stores import pipeline_store as ps

    if not node_id:
        return None
    canvas = intent_store.scope_of_node(db, node_id)
    if len(set(settings_scopes(db, canvas).values())) < 2:
        return None
    tab = tab_for(db, canvas)
    return {"name": next((p["name"] for p in ps.list_pipelines(db) if p["pipeline_id"] == tab), tab)}


def canvas_of_settings(scope: str) -> str:
    """The canvas a statement's scope is about (``pre@tab`` -> ``pre``)."""
    return scope.split("@", 1)[0]


def canvases_under(tab: str, uses: list) -> set[str]:
    """*tab* and every submodule placed on it, at any depth."""
    children: dict[str, list[str]] = {}
    for u in uses:
        children.setdefault(u["parent_pipeline_id"], []).append(u["child_pipeline_id"])
    found: set[str] = set()
    todo = [tab]
    while todo:
        c = todo.pop()
        if c not in found:
            found.add(c)
            todo.extend(children.get(c, ()))
    return found


@contextmanager
def within_tab_of(db, pipeline_id: "str | None"):
    """Run the body from the tab *pipeline_id* is asked about from: a tab's own
    build or run is that tab's, whatever tab the request came from."""
    with within_tab(tab_for(db, pipeline_id) if pipeline_id else current_tab()) as tab:
        yield tab


def asked_from_its_tab(fn):
    """For a function of a whole pipeline (arguments ``db`` and
    ``pipeline_id``): its body runs :func:`within_tab_of` that pipeline."""
    signature = inspect.signature(fn)

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        given = signature.bind(*args, **kwargs)
        given.apply_defaults()
        with within_tab_of(given.arguments["db"], given.arguments["pipeline_id"]):
            return fn(*args, **kwargs)

    return wrapper
