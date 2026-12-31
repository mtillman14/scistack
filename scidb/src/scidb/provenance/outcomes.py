"""Why a location got no output in a run (``_run_outcome``).

The provenance graph records what a run produced. It records nothing for a
location where the function failed or found no input data, and a run that
saved nothing writes no ``_run`` row at all. This module keeps those
outcomes, one row per location, so "missing" can later say why:

    FilteredEMG failed here when run on 2026-11-03 14:02: Error in your
    function filter_emg: IndexError: index 3 is out of bounds

**Writer:** the run's ``scidb.provenance.run_summary.RunRecorder`` collects
scifor's per-location ``combo_skip`` events (metadata + the small failure
form, which carries the blame category) and calls :func:`record_outcomes`
once per run, after the save, with the run's id, even when the run stopped
or was cancelled. A failure to write is
logged and never fails the run.

**Readers:** ``scidb.provenance.expectation`` appends :meth:`Outcome.describe`
to a missing row's why; ``coverage.follow`` therefore shows it too.

**Rules:** the newest row per (function, location) is current; a location
that has data is never explained by an outcome (readers only ask for missing
rows). An outcome explains a row when every key it names equals the row's
(``exclusions.most_specific_match``, the shared rule): a function run per
subject that failed at S02 explains every S02 trial it should have written.
Blame wording is ``scistacklog.journal.blame_headline``'s.

Since 2026-12-02 a location where the function computed a value that the
save dropped gets a :data:`NOT_SAVED` row (:func:`record_not_saved`); the
step status reads it as failed, and :meth:`Outcome.describe` says why.

MATLAB runs are covered since 2026-11-15 (the bridge's recorder; see
``scidb.provenance.run_summary``). Not covered yet: locations excluded at
run time.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Iterable

from scidb.model.log import Log
from scidb.store.schema_values import schema_str
from scidb.store.tables import RUN_OUTCOME

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

TABLE = RUN_OUTCOME.name

FAILED = "failed"
NO_DATA = "no_data"
#: The function computed a value here but the save dropped it (a dict
#: missing a key the rest of the batch has, ...). One row per location and
#: output variable (``output_types`` = that one variable), written by
#: :func:`record_not_saved`. Read as "failed" by the step status.
NOT_SAVED = "not_saved"
OUTCOMES = (FAILED, NO_DATA, NOT_SAVED)
#: Combinations a run left out before its loop, or never got to (2026-12-23).
#: What ONE run did, read by its report (``scidb.provenance.run_outcomes``)
#: and never by a step's status: an exclusion lifted since, or an input saved
#: since, would otherwise explain a location with yesterday's reason.
EXCLUDED = "excluded"
MISSING_INPUT = "missing_input"
NOT_REACHED = "not_reached"
#: A row left out of a combination that did run (an excluded trial of a step
#: that runs per subject). At the row's own, finer location.
EXCLUDED_ROW = "excluded_row"
#: Already up to date, so not run. The graph cannot say which locations: a
#: step that reads files is one call covering all of them.
UP_TO_DATE = "up_to_date"
#: Ran, and was never going to be saved: a draft run, or a step with no output.
NOT_KEPT = "not_kept"
LEFT_OUT = (EXCLUDED, MISSING_INPUT, NOT_REACHED, EXCLUDED_ROW, UP_TO_DATE, NOT_KEPT)
#: An anomaly finding on a saved record (``scidb.provenance.findings``, the
#: owner of those rows). Not an outcome of a missing location: every reader
#: here leaves them out.
FINDING = "finding"

#: What went wrong, by the blame ``scifor.failures.classify_blame`` stored, in
#: the order things happen: THE words of the Error tile's parts and of a run
#: that failed early. A result that could not be used and one that could not
#: be stored are both the save's.
ERROR_LABELS = {
    "setup": "Setup Error",
    "load": "Load Error",
    "user_code": "User Code Error",
    "user_value": "Save Error",
    "internal": "SciStack Error",
}


def error_label(blame: "str | None") -> str:
    return ERROR_LABELS.get(blame or "", ERROR_LABELS["internal"])


def failed_text(count: int, blames: "Iterable[tuple[str | None, int]]") -> str:
    """How many failed and with what kind of error: ``2 failed (User Code
    Error)``, ``3 failed (2 User Code Error, 1 Load Error)``. THE words for a
    failure count, of a run and of a step. A failure whose blame was never
    stored (an old row) is counted and not named."""
    kinds: dict[str, int] = {}
    unnamed = False
    for blame, n in blames:
        if blame in ERROR_LABELS:
            kinds[ERROR_LABELS[blame]] = kinds.get(ERROR_LABELS[blame], 0) + n
        else:
            unnamed = True
    if not kinds:
        return f"{count} failed"
    if len(kinds) == 1 and not unnamed:
        return f"{count} failed ({next(iter(kinds))})"
    said = ", ".join(f"{kinds[label]} {label}" for label in ERROR_LABELS.values() if label in kinds)
    return f"{count} failed ({said})"

#: Rows per INSERT statement.
_CHUNK = 500


@dataclass(frozen=True)
class Outcome:
    """One location where a run produced nothing, and why."""

    function_name: str
    output_types: tuple[str, ...]
    keys: dict[str, str]
    outcome: str
    blame: str | None
    probable: bool
    reason: str | None
    recorded_at: Any

    @property
    def error_kind(self) -> "str | None":
        """Which of :data:`ERROR_LABELS` it is: a result the save dropped is
        the save's, and has no blame stored."""
        return "user_value" if self.outcome == NOT_SAVED else self.blame

    @property
    def changed_at(self):
        """For ``exclusions.most_specific_match``."""
        return self.recorded_at

    def describe(self) -> str:
        """The one sentence: who ran, when, and what happened."""
        when = (
            self.recorded_at.strftime("%Y-%m-%d %H:%M")
            if hasattr(self.recorded_at, "strftime") else str(self.recorded_at)
        )
        if self.outcome == NO_DATA:
            return f"{self.function_name} found no input data here when run on {when}"
        if self.outcome == NOT_SAVED:
            return (
                f"{self.function_name} computed this when run on {when}, but it was NOT "
                f"saved: {self.reason}"
            )
        from scistacklog.journal import blame_headline

        headline = blame_headline(self.blame, self.probable, self.function_name)
        return f"{self.function_name} failed here when run on {when}: {headline}: {self.reason}"

    def to_dict(self) -> dict:
        return {
            "function_name": self.function_name,
            "output_types": list(self.output_types),
            "keys": dict(self.keys),
            "outcome": self.outcome,
            "blame": self.blame,
            "probable": self.probable,
            "reason": self.reason,
            "recorded_at": (
                self.recorded_at.isoformat()
                if hasattr(self.recorded_at, "isoformat") else self.recorded_at
            ),
            "description": self.describe(),
        }


@dataclass
class OutcomeCollector:
    """Gathers one run's ``combo_skip`` events (``scidb.run.foreach``)."""

    events: list[dict] = field(default_factory=list)

    def observe(self, info: dict) -> None:
        if info.get("event") == "combo_skip" and info.get("failure"):
            self.events.append(
                {"metadata": dict(info.get("metadata") or {}), "failure": dict(info["failure"])}
            )


def record_outcomes(
    db: DatabaseManager,
    function_name: str,
    output_types: list[str],
    events: list[dict],
    run_id: str | None = None,
) -> int:
    """Store one run's failed / no-data locations. Returns the rows written.

    *events*: ``{metadata, failure}`` per location, as ``combo_skip`` carries
    them. Metadata keys that are not schema keys are dropped (an EachOf or a
    ColName coordinate is not a location); an event with no schema key left is
    skipped. Nothing is written on a read-only database.
    *run_id*: the run that saw them (``_run_summary.run_id``).
    """
    if not events:
        return 0
    t0 = time.perf_counter()
    if getattr(db, "read_only", False):
        Log.debug(f"[outcomes] {function_name}: read-only database; {len(events)} outcome(s) not stored")
        return 0
    schema_keys = list(db.dataset_schema_keys)
    at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for e in events:
        meta, failure = e["metadata"], e["failure"]
        keys = {k: schema_str(meta[k]) for k in schema_keys if meta.get(k) is not None}
        if not keys:
            continue
        no_data = bool(failure.get("no_data"))
        rows.append([
            function_name,
            list(output_types),
            *[keys.get(k) for k in schema_keys],
            NO_DATA if no_data else FAILED,
            None if no_data else failure.get("blame"),
            None if no_data else bool(failure.get("probable")),
            str(failure.get("reason") or "")[:2000],
            at,
            run_id,
        ])
    if not rows:
        Log.debug(f"[outcomes] {function_name}: {len(events)} event(s), none at a schema location")
        return 0
    _insert(db, schema_keys, rows)
    n_failed = sum(1 for r in rows if r[len(schema_keys) + 2] == FAILED)
    Log.info(
        f"[outcomes] {function_name} -> {output_types}: stored {len(rows)} location(s) "
        f"({n_failed} failed, {len(rows) - n_failed} no data) in "
        f"{(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return len(rows)


def record_not_saved(
    db: "DatabaseManager",
    function_name: str,
    skips: list[tuple[str, dict, str]],
    run_id: str | None = None,
) -> int:
    """Store one run's computed-but-not-saved locations: ``(variable,
    location, reason)`` each, one :data:`NOT_SAVED` row per location, scoped
    to that variable (another output saved at the same location is not
    explained by it). Returns the rows written; nothing on a read-only db."""
    if not skips:
        return 0
    if getattr(db, "read_only", False):
        Log.debug(f"[outcomes] {function_name}: read-only database; {len(skips)} not-saved row(s) not stored")
        return 0
    t0 = time.perf_counter()
    schema_keys = list(db.dataset_schema_keys)
    at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for variable, location, reason in skips:
        keys = {k: schema_str(location[k]) for k in schema_keys if location.get(k) is not None}
        if not keys:
            continue
        rows.append([
            function_name, [variable], *[keys.get(k) for k in schema_keys],
            NOT_SAVED, None, None, str(reason or "")[:2000], at, run_id,
        ])
    if not rows:
        return 0
    _insert(db, schema_keys, rows)
    Log.info(
        f"[outcomes] {function_name}: stored {len(rows)} not-saved location(s) "
        f"in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return len(rows)


def record_left_out(
    db: "DatabaseManager",
    function_name: str,
    output_types: list[str],
    left_out: "list[tuple[str, dict, str]]",
    run_id: str | None = None,
) -> int:
    """Store what one run left out: ``(outcome, location, reason)`` each, the
    outcome one of :data:`LEFT_OUT`. Returns the rows written."""
    from collections import Counter

    if not left_out:
        return 0
    if getattr(db, "read_only", False):
        Log.debug(f"[outcomes] {function_name}: read-only database; {len(left_out)} left-out row(s) not stored")
        return 0
    t0 = time.perf_counter()
    schema_keys = list(db.dataset_schema_keys)
    at = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = []
    for outcome, location, reason in left_out:
        keys = {k: schema_str(location[k]) for k in schema_keys if location.get(k) is not None}
        if keys:
            rows.append([
                function_name, list(output_types), *[keys.get(k) for k in schema_keys],
                outcome, None, None, str(reason or "")[:2000], at, run_id,
            ])
    _insert(db, schema_keys, rows)
    by_outcome = dict(Counter(outcome for outcome, _loc, _r in left_out))
    by_reason = Counter(r for outcome, _loc, r in left_out if outcome == MISSING_INPUT).most_common(5)
    Log.info(
        f"[outcomes] {function_name}: stored {len(rows)} left-out location(s) {by_outcome}"
        + (f", missing input: {dict(by_reason)}" if by_reason else "")
        + f" in {(time.perf_counter() - t0) * 1000:.1f} ms"
    )
    return len(rows)


def _insert(db: "DatabaseManager", schema_keys: list[str], rows: list[list]) -> None:
    """Rows of ``function_name, output_types, *keys, outcome, blame, probable,
    reason, recorded_at, run_id``."""
    cols = ["function_name", "output_types", *schema_keys, "outcome", "blame", "probable", "reason", "recorded_at", "run_id"]
    col_sql = ", ".join('"' + c.replace('"', '""') + '"' for c in cols)
    one = "(" + ", ".join("?" for _ in cols) + ")"
    for i in range(0, len(rows), _CHUNK):
        chunk = rows[i:i + _CHUNK]
        db._duck.execute(
            f"INSERT INTO {TABLE} ({col_sql}) VALUES " + ", ".join(one for _ in chunk),
            [v for row in chunk for v in row],
        )


def other_site_runs(duck, function_name: str, call_ids, input_types: "dict | None") -> list[str]:
    """Run ids of *function_name* that ran as another instance than the one
    *call_ids* names, by what each run stored (``RunRecorder.prepared``).

    A call that never saved anything is in no variant config, so *call_ids*
    cannot hold it: it belongs to the instance whose *input_types*
    (``{argument: variable type}``) it ran with. A run stored before
    2026-12-21 does not say, and counts for every instance."""
    from scidb.provenance import query as pq
    from scidb.provenance.run_summary import TABLE as SUMMARY

    if not duck.table_exists(SUMMARY):
        return []
    known = {pq.config_call_id(function_name, c) for c in pq.function_variant_configs(duck, function_name)}
    out = []
    for run_id, settings in duck.fetchall(
        f"SELECT run_id, settings FROM {SUMMARY} WHERE function_name = ?", [function_name]
    ):
        site = json.loads(settings) if settings else {}
        ran_as = site.get("call_id")
        if not ran_as or ran_as in call_ids:
            continue
        if ran_as in known or site.get("input_types") != input_types:
            out.append(run_id)
    return out


def latest_outcomes(
    duck, schema_keys: list[str], variable: str, *, not_runs: "list[str] | tuple" = ()
) -> list[Outcome]:
    """The current outcome per (function, location) of every run that listed
    *variable* among its outputs. ``[]`` before the table exists. Outcomes
    recorded before the last clear (``deleted_records.last_clear``, the one
    owner of "cleared", plan D8) are history, not status, and are left out.
    *not_runs*: run ids whose outcomes are not asked about
    (:func:`other_site_runs`)."""
    from scidb.store.deleted_records import last_clear

    if not duck.table_exists(TABLE):
        return []
    marker = last_clear(duck)
    since = marker.cleared_at if marker is not None else datetime.min
    key_cols = ", ".join(f'"{k}"' for k in schema_keys)
    rows = duck.fetchall(
        f"""
        SELECT function_name, output_types, {key_cols}, outcome, blame, probable, reason, recorded_at
        FROM (
            SELECT *, ROW_NUMBER() OVER (
                PARTITION BY function_name, {key_cols}
                ORDER BY recorded_at DESC, rowid DESC
            ) AS rn
            FROM {TABLE}
            WHERE list_contains(output_types, ?) AND outcome IN {OUTCOMES}
              AND recorded_at > ? AND NOT coalesce(list_contains(?, run_id), false)
        ) WHERE rn = 1
        """,
        [variable, since, list(not_runs)],
    )
    n = len(schema_keys)
    out = []
    for row in rows:
        keys = {k: str(v) for k, v in zip(schema_keys, row[2:2 + n]) if v is not None}
        outcome, blame, probable, reason, at = row[2 + n:]
        out.append(Outcome(
            function_name=row[0],
            output_types=tuple(row[1] or ()),
            keys=keys,
            outcome=outcome,
            blame=blame,
            probable=bool(probable),
            reason=reason,
            recorded_at=at,
        ))
    return out


def outcome_for(outcomes: list[Outcome], combo: dict) -> Outcome | None:
    """The outcome that explains *combo* (the shared most-specific rule)."""
    from scidb.store.exclusions import most_specific_match

    return most_specific_match(outcomes, combo)
