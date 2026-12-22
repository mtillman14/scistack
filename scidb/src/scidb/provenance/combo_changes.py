"""Changed schema key combinations: what a run added and removed, and why.

The run report's "Changed schema key combinations" section (replaced "What's
new?" 2026-12-02, user decision). Neutral: a run is compared with the
**previous recorded run of the same function** (the report's run picker
reaches older ones), per output variable.

**Covered by a run** (per output): the locations where the function has a
record of the output whose first save is at or before the run's end (the
previous run's end is cut at this run's start), and that were not excluded
when the run started. So a run that skipped
up-to-date locations still covers them.

**Added** (covered now, not by the previous run), with the reason:

* ``included_again``: excluded when the previous run started, not now;
* ``new_data``: otherwise (the location's first record came after it).

**Removed** (covered by the previous run, not now):

* ``excluded``: an exclusion in force when this run started (its reason is
  the group's label); records are never removed by a run, so this is the
  only reason a user's action gives. ``gone`` covers the rest (a deleted
  record is gone from both runs' view, so it is rare).

Exclusions are read as of each run's start through
``scidb.store.exclusions.governing_exclusions(as_of=...)``, the matching
rules' one owner, with the step's variables as scopes.

Times: ``_record_save.timestamp`` is local-clock ISO text, a run's
``started_at`` naive UTC; each run's window is converted to local text once
(:func:`_local_end`).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import timedelta, timezone
from typing import TYPE_CHECKING

from scidb.model.log import Log
from scidb.store.record_exclusion import not_excluded_sql

if TYPE_CHECKING:
    from scidb.provenance.run_summary import RunSummary
    from scidb.store.database import DatabaseManager

NEW_DATA = "new_data"
INCLUDED_AGAIN = "included_again"
EXCLUDED = "excluded"
GONE = "gone"
REASON_LABELS = {
    NEW_DATA: "new data",
    INCLUDED_AGAIN: "included again (an exclusion was lifted)",
    EXCLUDED: "excluded",
    GONE: "no longer saved",
}

#: Locations listed in full per group (the compact lines are always whole).
LIST_MAX = 500
#: Slack after the run's recorded duration (the summary is written after the save).
_SLACK = timedelta(seconds=1)


@dataclass
class ChangeGroup:
    """Some locations added or removed for one reason."""

    reason: str
    #: The sentence beside the count: "new data", "excluded: subject withdrew".
    label: str
    locations: list[dict] = field(default_factory=list)
    compact: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "reason": self.reason,
            "label": self.label,
            "count": len(self.locations),
            "compact": list(self.compact),
            "locations": [dict(x) for x in self.locations[:LIST_MAX]],
            "truncated": len(self.locations) > LIST_MAX,
        }


@dataclass
class VariableChanges:
    variable: str
    before: int = 0
    after: int = 0
    added: list[ChangeGroup] = field(default_factory=list)
    removed: list[ChangeGroup] = field(default_factory=list)

    def headline(self) -> str:
        """``RMS: +10 −2 (40 → 48 locations)``, or ``RMS: no change (40 locations)``."""
        plus = sum(len(g.locations) for g in self.added)
        minus = sum(len(g.locations) for g in self.removed)
        if not plus and not minus:
            return f"{self.variable}: no change ({self.after} location{'' if self.after == 1 else 's'})"
        parts = [p for p in (f"+{plus}" if plus else "", f"−{minus}" if minus else "") if p]
        return f"{self.variable}: {' '.join(parts)} ({self.before} → {self.after} locations)"

    def to_dict(self) -> dict:
        return {
            "variable": self.variable,
            "headline": self.headline(),
            "before": self.before,
            "after": self.after,
            "added": [g.to_dict() for g in self.added],
            "removed": [g.to_dict() for g in self.removed],
        }


@dataclass
class ComboChanges:
    run_id: str
    #: The run compared with ({run_id, started_at}), or None for the first run.
    compared_to: dict | None
    variables: list[VariableChanges]

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "compared_to": self.compared_to,
            "reason_labels": dict(REASON_LABELS),
            "variables": [v.to_dict() for v in self.variables],
        }


def run_local_start(summary: "RunSummary"):
    """The run's start on the local clock that ``_record_save.timestamp`` uses
    (naive local datetime), or ``None``. The one conversion of a run's
    ``started_at`` (naive UTC) into save-timestamp time; ``run_report`` uses
    it to tell what a run saved from what it only skipped."""
    start = summary.started_at
    if start is None or not hasattr(start, "replace"):
        return None
    return start.replace(tzinfo=timezone.utc).astimezone().replace(tzinfo=None)


def _local_end(summary: "RunSummary") -> str | None:
    local = run_local_start(summary)
    if local is None:
        return None
    return (local + timedelta(milliseconds=summary.duration_ms or 0) + _SLACK).isoformat()


def previous_run(db: "DatabaseManager", summary: "RunSummary") -> "RunSummary | None":
    """The same function's recorded run just before *summary* (same outputs)."""
    from scidb.provenance.run_summary import run_summaries

    runs = run_summaries(db._duck, summary.function_name, outputs=list(summary.output_types) or None, limit=500)
    older = [
        r for r in runs
        if r.run_id != summary.run_id and r.started_at is not None and summary.started_at is not None
        and r.started_at < summary.started_at
    ]
    return older[0] if older else None


def combo_changes(
    db: "DatabaseManager", summary: "RunSummary", scope_variables=None
) -> ComboChanges:
    """Per output of *summary*'s run: locations added and removed since the
    previous run of the function, each with its reason.

    *scope_variables*: the step's variables (inputs and outputs), whose
    scoped exclusions count too (``governing_exclusions``).
    """
    from scidb.provenance.inventory import describe_locations
    from scidb.provenance.query import _schema_locations
    from scidb.store.exclusions import governing_exclusions

    t0 = time.perf_counter()
    prev = previous_run(db, summary)
    duck = db._duck
    schema_keys = list(db.dataset_schema_keys)
    inputs = [v for v in scope_variables or [] if v not in summary.output_types]
    out: list[VariableChanges] = []
    end_now = _local_end(summary)
    end_prev = _local_end(prev) if prev is not None else None
    # The previous run's view never reaches into this run: its end (with the
    # slack) is cut at this run's start, so back-to-back runs (a test, a
    # quick re-run) cannot count this run's first saves as "before".
    start_now = run_local_start(summary)
    if end_prev is not None and start_now is not None:
        end_prev = min(end_prev, start_now.isoformat())
    for variable in summary.output_types:
        rows = duck.fetchall(
            "SELECT r.schema_id, MIN(rs.timestamp) FROM _record r "
            "JOIN _record_save rs ON rs.record_id = r.record_id "
            "JOIN _invocation_output io ON io.output_record_id = r.record_id "
            "JOIN _invocation inv ON inv.invocation_id = io.invocation_id "
            f"WHERE r.type = ? AND inv.function_name = ? AND {not_excluded_sql('r')} "
            "GROUP BY r.schema_id",
            [variable, summary.function_name],
        )
        first_at = {sid: str(ts) for sid, ts in rows}
        locs_by_sid = _schema_locations(duck, list(first_at), schema_keys)
        loc_of = {
            sid: {k: str(v) for k, v in locs_by_sid.get(sid, {}).items() if v is not None}
            for sid in first_at
        }
        sids = sorted(first_at, key=str)
        combos = [loc_of[s] for s in sids]

        def excluded_at(run):
            if run is None:
                return [None] * len(sids)
            return governing_exclusions(
                combos, schema_keys, db, outputs=[variable], inputs=inputs, as_of=run.started_at
            )

        ex_now = excluded_at(summary)
        ex_prev = excluded_at(prev)
        now = {s for s, e in zip(sids, ex_now) if e is None and end_now is not None and first_at[s] <= end_now}
        then = (
            {s for s, e in zip(sids, ex_prev) if e is None and end_prev is not None and first_at[s] <= end_prev}
            if prev is not None else set()
        )
        ex_now_of = dict(zip(sids, ex_now))
        ex_prev_of = dict(zip(sids, ex_prev))

        vc = VariableChanges(variable=variable, before=len(then), after=len(now))
        added: dict[str, ChangeGroup] = {}
        for s in sids:
            if s in now and s not in then:
                reason = INCLUDED_AGAIN if ex_prev_of.get(s) is not None else NEW_DATA
                added.setdefault(reason, ChangeGroup(reason, REASON_LABELS[reason])).locations.append(loc_of[s])
        removed: dict[str, ChangeGroup] = {}
        for s in sids:
            if s in then and s not in now:
                ex = ex_now_of.get(s)
                if ex is not None:
                    label = f"excluded: {ex.describe(variable)}"
                    key = f"{EXCLUDED}:{label}"
                    removed.setdefault(key, ChangeGroup(EXCLUDED, label)).locations.append(loc_of[s])
                else:
                    removed.setdefault(GONE, ChangeGroup(GONE, REASON_LABELS[GONE])).locations.append(loc_of[s])
        populated = [k for k in schema_keys if any(k in loc for loc in combos)]
        universe = [loc_of[s] for s in now | then]
        for g in [*added.values(), *removed.values()]:
            g.locations.sort(key=lambda d: [d.get(k, "") for k in populated])
            g.compact = describe_locations(populated, g.locations, universe)
        vc.added = sorted(added.values(), key=lambda g: g.reason)
        vc.removed = list(removed.values())
        out.append(vc)
        Log.info(
            f"[combo_changes] run={summary.run_id} vs run={prev.run_id if prev else None}: "
            f"{vc.headline()} added={ {g.label: len(g.locations) for g in vc.added} } "
            f"removed={ {g.label: len(g.locations) for g in vc.removed} }"
        )
    Log.debug(f"[combo_changes] run={summary.run_id} in {(time.perf_counter() - t0) * 1000:.1f} ms")
    return ComboChanges(
        run_id=summary.run_id,
        compared_to=(
            {"run_id": prev.run_id, "started_at": prev.started_at.isoformat() if prev.started_at else None}
            if prev is not None else None
        ),
        variables=out,
    )
