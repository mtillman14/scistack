"""The VS Code left panel's two reads: its Runs tab and its Data tab.

Thin on purpose. Every fact here has its owner in scidb, and this module
only reads it:

* runs: ``scidb.provenance.run_summary.run_summaries`` (the ``_run_summary``
  table). A run's ``non_default`` settings were worked out by
  ``run_summary.non_default_settings`` when it ran. Runs that have no
  summary yet, running or crashed, are ``scidb.provenance.run_lifecycle``'s
  (``run_states``), listed with that state as their verdict.
* data tables: ``Inspector.variables()`` (record and variant counts, and
  ``last_saved`` from ``Inspector.last_saved_by_variable``).

Whether a variable is out of date is NOT read here. The panel takes that
from the canvas graph it already receives (``variableNode.data
.outdated_variants``), so the panel and the canvas cannot disagree.
docs/claude/left-panel.md.
"""

from __future__ import annotations

import logging
import time

import scidb

logger = logging.getLogger(__name__)

#: How many runs the Runs tab lists, newest first.
RUNS_LIMIT = 100


def list_runs(db, limit: int = RUNS_LIMIT) -> dict:
    """``{"runs": [...]}``, newest first: one card's fields per stored run."""
    from scidb.provenance.run_summary import run_summaries

    t0 = time.perf_counter()
    runs = run_summaries(db._duck, limit=max(1, int(limit)))
    out = [
        {
            "run_id": r.run_id,
            "function_name": r.function_name,
            "started_at": d["started_at"],
            "duration_ms": r.duration_ms,
            "verdict": r.verdict,
            "status_line": d["status_line"],
            "language": r.language,
            "non_default": d["non_default"],
        }
        for r in runs
        for d in (r.to_dict(),)
    ]
    # Runs with no summary yet: still running, or crashed (started, never
    # ended, process gone). scidb.provenance.run_lifecycle owns both words.
    from scidb.provenance.run_lifecycle import run_states

    unfinished = [
        {
            "run_id": s.run_id,
            "function_name": s.function_name,
            "started_at": s.started_at.isoformat() if hasattr(s.started_at, "isoformat") else s.started_at,
            "duration_ms": None,
            "verdict": s.state,
            "status_line": s.status_line(),
            "language": s.language,
            "non_default": [],
        }
        for s in run_states(db._duck, unfinished_only=True, limit=max(1, int(limit)))
    ]
    if unfinished:
        out = sorted(out + unfinished, key=lambda r: r["started_at"] or "", reverse=True)[: max(1, int(limit))]
    logger.info(
        "[side_panel] list_runs n=%d (running/crashed %s) in %.1f ms",
        len(out), [(r["run_id"], r["verdict"]) for r in unfinished], (time.perf_counter() - t0) * 1000,
    )
    return {"runs": out}


def list_data_tables(db) -> dict:
    """``{"tables": [...]}``, one per Variable type, alphabetical."""
    t0 = time.perf_counter()
    out = [
        {
            "name": v.name,
            "record_count": v.record_count,
            "current_record_count": v.current_record_count,
            "variant_count": v.variant_count,
            "last_saved": v.last_saved,
        }
        for v in db.inspect.variables()
        # A plot's figure is opened in Plot Studio, never as a data table.
        if not scidb.is_figure_type(v.name)
    ]
    logger.info(
        "[side_panel] list_data_tables n=%d (superseded records kept: %s) in %.1f ms",
        len(out),
        {t["name"]: t["record_count"] - t["current_record_count"] for t in out
         if t["record_count"] != t["current_record_count"]},
        (time.perf_counter() - t0) * 1000,
    )
    return {"tables": out}
