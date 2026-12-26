"""The run report in the GUI: thin wrappers over ``scidb.inspect``.

Every count, status, sentence and attention item comes from scidb
(``scidb.provenance.run_report``, through ``Inspector``), the same calls
``scidb run-report`` makes (docs/claude/run-report.md). This module only
picks the part asked for and shapes ``run_done.reports``.

One handler (``run_report``) with a ``part``:

* ``list`` — the recorded runs of a function node, newest first;
* ``latest`` — each of several steps' newest run (a submodule's step list);
* ``summary`` — one run without loading data (the step view's "Last run");
* ``data`` — what the run's records hold (loaded when the step view asks);
* ``runs`` — the stored counts of several runs in one query (the summary of a
  run of several steps);
* ``changes`` — what one run saved at one combination, before and now (a
  clicked row of a run too large to compare up front).
"""

from __future__ import annotations

import logging
import time

logger = logging.getLogger(__name__)

PARTS = ("list", "latest", "summary", "data", "runs", "changes")

#: Said of a step with no stored run and nothing recorded about why.
NO_STORED_RUN = "It left no stored run. See the run's log for why."
NOT_STARTED = "Not started: the run stopped before it."

#: Runs the picker lists.
LIST_LIMIT = 50


def _inspector(db):
    from scidb.inspect import Inspector

    return Inspector(db)


def run_report(
    db,
    part: str,
    *,
    function_name: str | None = None,
    outputs: list[str] | None = None,
    run_id: str | None = None,
    run_ids: list[str] | None = None,
    status: str | None = None,
    location: dict[str, str] | None = None,
    limit: int = 2000,
    steps: list[dict] | None = None,
) -> dict:
    """The reply for one *part* (see the module docstring)."""
    if part not in PARTS:
        raise ValueError(f"run_report part must be one of {list(PARTS)}, got {part!r}")
    t0 = time.perf_counter()
    insp = _inspector(db)
    if part == "list":
        if not function_name:
            raise ValueError("run_report part 'list' needs a function_name")
        runs = insp.run_reports(function_name, outputs=outputs or None, limit=LIST_LIMIT)
        out = {"function_name": function_name, "runs": [r.to_dict() for r in runs]}
        detail = f"{len(runs)} run(s) of {function_name}"
    elif part == "latest":
        # The run each step's own view opens on: the first of its "list".
        out = {"runs": {}}
        for s in steps or []:
            newest = insp.run_reports(s["function_name"], outputs=s.get("outputs") or None, limit=1)
            out["runs"][s["ref"]] = newest[0].to_dict() if newest else None
        detail = f"{sum(r is not None for r in out['runs'].values())} of {len(out['runs'])} step(s) have run"
    elif part == "runs":
        from scidb.provenance.run_summary import run_summaries

        asked = list(run_ids or [])
        found = {r.run_id: r for r in run_summaries(db._duck, run_ids=asked, limit=max(1, len(asked)))}
        # In the order asked for: the run's own step order.
        out = {"runs": [found[r].to_dict() for r in asked if r in found]}
        detail = f"{len(out['runs'])} of {len(asked)} run(s) found"
    else:
        if not run_id:
            raise ValueError(f"run_report part {part!r} needs a run_id")
        if part == "summary":
            out = insp.run_report(run_id).to_dict()
            detail = (
                f"run={run_id} verdict={out['summary']['verdict']} "
                f"{len(out['attention'])} attention item(s)"
            )
        elif part == "changes":
            out = insp.run_place_changes(run_id, dict(location or {}))
            detail = f"run={run_id} {location}: {len(out['entries'])} result(s)"
        else:
            out = insp.run_report_data(run_id, status=status or None, limit=max(0, limit)).to_dict()
            detail = f"run={run_id} {len(out['rows'])}/{out['total_rows']} row(s) sent"
    logger.info(
        "[run_report] part=%s %s in %.1f ms", part, detail, (time.perf_counter() - t0) * 1000
    )
    return out


def matlab_reports_since(dispatched_at: float, node_id: str | None) -> list[dict]:
    """``run_done.reports`` for a MATLAB run the GUI only watched: the MATLAB
    runs stored since it was dispatched (the bridge writes them; nothing
    tells this process their ids). A single-node run's rows all belong to
    its node; a pipeline run's are one entry per function, in start order,
    with no node. Never raises: a report that cannot be offered is not a
    failed run."""
    from datetime import datetime, timezone

    try:
        from scidb.provenance.run_summary import run_summaries
        from scistack_gui.runtime.db import db_connection, get_db

        since = datetime.fromtimestamp(dispatched_at, timezone.utc).replace(tzinfo=None)
        with db_connection("matlab_reports_since"):
            runs = run_summaries(get_db()._duck, since=since, language="matlab", limit=LIST_LIMIT)
    except Exception as e:
        logger.info("[run_report] MATLAB runs since dispatch not read: %s: %s", type(e).__name__, e)
        return []
    runs = list(reversed(runs))  # start order
    by_fn: dict[str, list[str]] = {}
    for r in runs:
        by_fn.setdefault(r.function_name, []).append(r.run_id)
    if node_id and len(by_fn) > 1:
        logger.info(
            "[run_report] node %s: MATLAB runs of %d functions since dispatch (%s); "
            "all listed without a node", node_id, len(by_fn), sorted(by_fn),
        )
    entries = [
        {"node_id": node_id if len(by_fn) == 1 else None, "function_name": fn, "run_ids": ids}
        for fn, ids in by_fn.items()
    ]
    logger.info(
        "[run_report] MATLAB run dispatched %.1f s ago stored %d run(s) of %d function(s)",
        time.time() - dispatched_at, len(runs), len(by_fn),
    )
    return reports_wire(entries)


def reports_wire(entries: list[dict]) -> list[dict]:
    """``run_done.reports``: the function nodes a run covered, in run order —
    ``[{node_id, function_name, run_ids, reason}]``. A step that left no
    stored run (it never started, or failed before its first combination)
    has no ``run_ids`` and a ``reason``, so the run summary lists it instead
    of leaving it out. Which run ids belong to which node is decided here,
    once."""
    out = []
    for e in entries:
        run_ids = [r for r in (e.get("run_ids") or []) if r]
        out.append({
            "node_id": e.get("node_id"),
            "function_name": e.get("function_name") or "",
            "run_ids": run_ids,
            "reason": None if run_ids else (e.get("reason") or NO_STORED_RUN),
        })
    missing = [e["function_name"] for e in out if not e["run_ids"]]
    if missing:
        logger.info("[run_report] %d of %d step(s) left no stored run: %s", len(missing), len(out), missing)
    return out


def step_entry(e: dict) -> dict:
    """One entry of a pipeline's per-step report as :func:`reports_wire` takes it."""
    failures = e.get("failures") or []
    return {
        "node_id": e.get("tag"),
        "function_name": e.get("step", ""),
        "run_ids": e.get("run_ids"),
        "reason": e.get("skip_reason") or (failures[0].get("reason") if failures else None),
    }
