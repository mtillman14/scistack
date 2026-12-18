"""
Canvas refreshes, as the webview applied them, written into the shared log.

Symptom (user, 2026-10-22, after canvas-as-document): a node or edge just
placed disappears for a moment, then reappears. scistack.log shows each
``get_pipeline`` the server answered, but not which refresh the canvas
APPLIED, in what order, or what it wiped: the canvas replaces its node and
edge lists wholesale with every snapshot (frontend PipelineDAG
``fetchPipeline``), and the server answers each request on its own thread,
so an older snapshot can land after a newer edit.

The frontend (``components/DAG/canvasRefreshLog.ts``) numbers each refresh,
remembers each optimistically drawn node/edge until a snapshot carries it,
and reports every applied refresh here:

- INFO, one line per refresh: number, trigger (``dag_updated:db_watcher`` =
  the extension's ``.duckdb`` watcher, ``dag_updated:server`` = a server
  push, ``effect:graph_version=N`` = mount / scope switch / bumpGraph),
  counts, timings, and ``a newer refresh #N had started`` when one was in
  flight; ``stood in for N earlier request(s)`` when the canvas asked again
  while a refresh was out and sent only the last ask (frontend latestOnly.ts,
  2026-12-18).
- INFO, a refresh that was NOT drawn: ``DISCARDED`` with the reason.
  ``scope_changed`` = the user had left that canvas by the time it came back;
  ``newer_applied`` = a newer refresh was already on screen. Drawing either
  put the wrong picture up (scistack-debug.log 2026-11-04 09:19:45.680, main
  drawn over an open submodule).
- WARN, one line per wiped item: ``stale_snapshot`` = the refresh started
  before the item's write was confirmed (the race; fix in the frontend /
  watcher); ``server_omitted`` = it started after the confirm and the
  server still left the item out (a build-side bug: document view, scope
  filter).

Since 2026-11-18 (GitHub #23) the canvas no longer lets a stale snapshot undo
the user: it keeps the stale items on screen and leaves out items just deleted
(``canvasRefreshLog.overlayNodes``). So a ``stale_snapshot`` is now an INFO
"kept … on screen", not a wipe; ``left out N just-deleted`` names deletes a
snapshot started too early to see; WARN ``came back`` = a delete the server
confirmed BEFORE the refresh started, yet still draws (a build-side bug, like
``server_omitted``).

Reading it: a placement shows ``put_layout``/``put_edge`` lines from
layout_service, then refresh lines; the WARN names the refresh that wiped
the item, the next INFO with ``settled`` > 0 is the one that brought it back.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def _int(value: Any, default: int = -1) -> int:
    try:
        return int(round(float(value)))
    except (TypeError, ValueError):
        return default


def _items(params: dict[str, Any], key: str) -> list[dict[str, Any]]:
    return [d for d in (params.get(key) or []) if isinstance(d, dict)][:50]


def _when(confirm: Any) -> str:
    if confirm is None:
        return "its write was still unconfirmed"
    return (
        f"its write was confirmed {_int(confirm)} ms "
        + ("AFTER" if _int(confirm) > 0 else "before")
        + " this refresh started"
    )


def _log_position_sources(seq: int, scope: str, params: dict[str, Any]) -> None:
    """Where the refresh took each node's position (frontend positionSources.ts).

    A node laid out fresh by dagre has no saved key matching its id, so its
    place depends on the rest of the graph: the suspect when a canvas's nodes
    shift after leaving a submodule (2026-11-19). WARN when any node was laid
    out fresh while saved keys went unmatched (an id/key mismatch), INFO
    otherwise.
    """
    if params.get("placed_saved") is None and params.get("placed_dagre") is None:
        return
    dagre = [str(i)[:200] for i in (params.get("placed_dagre") or [])]
    unmatched = [str(k)[:200] for k in (params.get("saved_unmatched") or [])]
    log = logger.warning if dagre and unmatched else logger.info
    log(
        "[client] canvas refresh #%d (scope=%s): positions from screen %d, saved "
        "%d, laid out fresh %d %s; saved keys matching no node %d %s",
        seq,
        scope,
        _int(params.get("placed_on_screen"), 0),
        _int(params.get("placed_saved"), 0),
        len(dagre),
        dagre[:20],
        len(unmatched),
        unmatched[:20],
    )


def report_canvas_refresh(params: dict[str, Any]) -> dict[str, Any]:
    """Log one applied canvas refresh (and any item it wiped).

    ``params``: ``seq``, ``trigger``, ``scope``, ``nodes``, ``edges``,
    ``get_pipeline_ms``, ``get_layout_ms``, ``total_ms``, ``superseded_by``,
    ``coalesced`` (earlier requests this one stood in for), ``settled``, ``folded``, ``dropped`` (a list of ``{kind, id, age_ms,
    confirm_after_start_ms, verdict}``), ``kept`` (same shape: stale items the
    overlay drew from the screen), ``suppressed`` and ``returned`` (``{kind,
    id}``: deletes left out / deletes the server still draws) and
    ``discarded`` (why this refresh was not drawn, else None). Returns a
    summary of what was logged.
    """
    seq = _int(params.get("seq"))
    trigger = str(params.get("trigger") or "unknown")[:120]
    scope = str(params.get("scope") or "?")[:200]
    superseded_by = params.get("superseded_by")
    settled = _int(params.get("settled"), 0)
    folded = _int(params.get("folded"), 0)
    coalesced = _int(params.get("coalesced"), 0)
    dropped = _items(params, "dropped")
    kept = _items(params, "kept")
    suppressed = _items(params, "suppressed")
    returned = _items(params, "returned")

    discarded = params.get("discarded")
    if discarded:
        logger.info(
            "[client] canvas refresh #%d (%s, scope=%s): DISCARDED, %s; not drawn, "
            "%d ms; newest refresh started #%d",
            seq,
            trigger,
            scope,
            str(discarded)[:40],
            _int(params.get("total_ms")),
            _int(superseded_by, seq),
        )
        return {"seq": seq, "trigger": trigger, "wiped": 0, "discarded": str(discarded)[:40]}

    logger.info(
        "[client] canvas refresh #%d (%s, scope=%s): applied %d node(s), %d "
        "edge(s); get_pipeline %d ms + get_layout %d ms = %d ms; pending "
        "settled %d, folded %d, wiped %d%s%s%s",
        seq,
        trigger,
        scope,
        _int(params.get("nodes"), 0),
        _int(params.get("edges"), 0),
        _int(params.get("get_pipeline_ms")),
        _int(params.get("get_layout_ms")),
        _int(params.get("total_ms")),
        settled,
        folded,
        len(dropped),
        f", kept {len(kept)} on screen, left out {len(suppressed)} just-deleted"
        if kept or suppressed
        else "",
        f"; a newer refresh #{_int(superseded_by)} had started"
        if superseded_by is not None
        else "",
        f"; stood in for {coalesced} earlier request(s) that were never sent"
        if coalesced
        else "",
    )
    _log_position_sources(seq, scope, params)
    for d in kept:
        logger.info(
            "[client] canvas refresh #%d (%s) kept the just-placed %s %s on screen "
            "(on screen %d ms; %s) -> %s",
            seq,
            trigger,
            str(d.get("kind") or "?")[:10],
            str(d.get("id") or "?")[:200],
            _int(d.get("age_ms")),
            _when(d.get("confirm_after_start_ms")),
            str(d.get("verdict") or "?")[:40],
        )
    if suppressed:
        logger.info(
            "[client] canvas refresh #%d (%s) left out %d just-deleted item(s) it "
            "started too early to see: %s",
            seq,
            trigger,
            len(suppressed),
            [f"{d.get('kind')} {str(d.get('id'))[:200]}" for d in suppressed],
        )
    for d in returned:
        logger.warning(
            "[client] canvas refresh #%d (%s): the deleted %s %s came back; its "
            "delete was confirmed before this refresh started, so the server "
            "still draws it",
            seq,
            trigger,
            str(d.get("kind") or "?")[:10],
            str(d.get("id") or "?")[:200],
        )
    for d in dropped:
        when = _when(d.get("confirm_after_start_ms"))
        logger.warning(
            "[client] canvas refresh #%d (%s) wiped the just-placed %s %s "
            "(on screen %d ms; %s) -> %s",
            seq,
            trigger,
            str(d.get("kind") or "?")[:10],
            str(d.get("id") or "?")[:200],
            _int(d.get("age_ms")),
            when,
            str(d.get("verdict") or "?")[:40],
        )
    return {
        "seq": seq,
        "trigger": trigger,
        "wiped": len(dropped),
        "kept": len(kept),
        "suppressed": len(suppressed),
        "returned": len(returned),
    }


def report_scope_navigation(params: dict[str, Any]) -> dict[str, Any]:
    """Log one step into a submodule, as the breadcrumb took it.

    ``params``: ``pipeline_id`` (the submodule), ``before`` and ``after`` (the path,
    as pipeline ids). An ``after`` that doesn't end by adding the submodule means
    it was already on the path, so the breadcrumb went back to it instead
    (``context/descendInto.ts``). Nothing else can see this: the same scope
    fetches nothing, so repeated crumbs left no trace (2026-11-04).
    """
    pipeline_id = str(params.get("pipeline_id") or "?")[:200]
    before = [str(p)[:200] for p in (params.get("before") or [])][:50]
    after = [str(p)[:200] for p in (params.get("after") or [])][:50]
    repeated = pipeline_id in before
    logger.info(
        "[client] breadcrumb: into %s, path %s -> %s%s",
        pipeline_id,
        before,
        after,
        " (already on the path, no new crumb)" if repeated else "",
    )
    return {"pipeline_id": pipeline_id, "repeated": repeated}
