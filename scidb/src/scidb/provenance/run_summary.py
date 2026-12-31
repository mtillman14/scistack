"""What only the run itself knows (``_run_summary``).

The provenance graph answers what a run **computed**: its invocations, their
input and output records, the identity-bearing options. Four things it
cannot answer, because nothing wrote them down:

* a run that saved nothing (every combination up to date, failed, or without
  data) writes no ``_run`` row at all;
* the counts and the timing: total, computed, already up to date, failed, no
  data; duration; cancelled / stopped;
* the options that are not identity: ``locations=``, ``on_error``,
  ``skip_computed``, ``save``;
* which run a ``_run_outcome`` row belongs to.

This module is the one owner of that record. One row per ``for_each``
execution. ``run_id`` is the ``_run`` row's when the run saved (so the two
join), else a fresh id. ``group_id`` is the journal run: one user-visible
call, shared by the alternatives of an EachOf, and the ``run=<id>`` token of
the debug log.

**Writer:** :class:`RunRecorder`. ``scidb.run.foreach._run_concrete`` makes
one per run, chains it into the progress callback (it reads scifor's
``summary`` and ``combo_skip`` events), the save tells it the ``_run`` id,
and :meth:`RunRecorder.finish` writes the row and the run's
``_run_outcome`` rows in a ``finally``, so a stopped, cancelled or failed
run is recorded too. A failure to write is a WARN, never a failed run.
After writing it sends one ``run_recorded`` progress event carrying the
``run_id``, which is how a caller (the GUI, a pipeline's step report)
learns which report to open.

The recorder also writes the run's lifecycle rows
(``scidb.provenance.run_lifecycle``, ``_run_event``): :meth:`RunRecorder.start`
mints the run id and writes the "started" row before anything else the run
does, so a run that fails while preparing is recorded with its error and what
it was going to cover (the save then writes ``_run`` under the same id), and ``finish`` writes the
"ended" row. So one id joins ``_run``, ``_run_summary`` and ``_run_event``.

**Reader:** :func:`run_summaries` / :func:`run_summary`. The run report
(``scidb.provenance.run_report``) and the GUI's left-panel Runs tab
(``list_runs``) are the consumers; nothing else reads the table.

**MATLAB runs** (their loop runs in MATLAB): ``scimatlab.bridge`` makes the
recorder in ``for_each_prepare``, and ``for_each_save`` feeds it the loop's
events, which ``scifor.matlab_loop.assemble`` kept in the Python loop's
shapes, then finishes it. ``for_each_prepare`` also calls ``start`` (the
run's started row), and every way out of MATLAB's ``for_each.m`` ends it:
``for_each_save`` in a ``finally``, or ``for_each_end`` from the ``.m``'s
``onCleanup`` (Ctrl-C, or an error before the save). ``on_error`` is not known there, and no
``run_recorded`` event is sent (nothing in MATLAB listens); the GUI finds
the rows with ``run_summaries(since=, language="matlab")``.
"""

from __future__ import annotations

import json
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable

from scidb.model.exceptions import OutputSaveError
from scidb.model.log import Log
from scidb.provenance.narrowing import Narrowing, log_zero
from scidb.provenance.outcomes import (
    EXCLUDED_ROW,
    FAILED,
    NO_DATA,
    NOT_KEPT,
    NOT_REACHED,
    NOT_SAVED,
    UP_TO_DATE,
    OutcomeCollector,
    error_label,
    failed_text,
    record_left_out,
    record_outcomes,
)
from scidb.provenance.run_coverage import place_of
from scidb.store.tables import RUN_SUMMARY

if TYPE_CHECKING:
    from scidb.store.database import DatabaseManager

TABLE = RUN_SUMMARY.name

#: The progress event sent once the row is written.
RUN_RECORDED_EVENT = "run_recorded"

_COLUMNS = (
    "run_id", "group_id", "function_name", "output_types", "started_at",
    "duration_ms", "total", "computed", "up_to_date", "failed", "no_data",
    "saved_records", "cancelled", "stopped", "language", "settings", "notes",
)

#: Failure groups kept in ``notes`` (the per-location rows are ``_run_outcome``).
_MAX_NOTE_GROUPS = 50
#: Locations kept per save-skip group in ``notes["save_skips"]``.
_MAX_SKIP_LOCATIONS = 20

#: Set inside :func:`recording_suppressed`: a run that must leave nothing
#: behind (Try, GitHub #28) writes no ``_run_summary``, no ``_run_outcome``
#: and no findings.
_SUPPRESSED: ContextVar[bool] = ContextVar("scidb_run_recording_suppressed", default=False)


@contextmanager
def recording_suppressed():
    """Runs started inside write no run record at all (Try mode: "nothing
    is written, not even ``_run_summary``"). Thread- and task-local."""
    token = _SUPPRESSED.set(True)
    try:
        yield
    finally:
        _SUPPRESSED.reset(token)


#: The run verdicts (``RunSummary.verdict``) in THE order, with their one
#: glyph, label and meaning: the run report's banner and its legend. The GUI
#: reads them from the wire (``verdict_legend``) and defines none of its own.
VERDICTS = ("ok", "partial", "failed", "nothing_ran", "stopped", "cancelled")
VERDICT_GLYPHS = {
    "ok": "✓", "partial": "⚠", "failed": "✗",
    "nothing_ran": "·", "stopped": "■", "cancelled": "⊘",
}
VERDICT_LABELS = {
    "ok": "Succeeded",
    "partial": "Partly failed",
    "failed": "Failed",
    "nothing_ran": "Nothing ran",
    "stopped": "Stopped",
    "cancelled": "Cancelled",
}
VERDICT_MEANINGS = {
    "ok": "Every combination it reached was computed or already up to date.",
    "partial": "Some combinations were computed; others failed, or a computed result could not be saved.",
    "failed": "Every combination it reached failed; nothing was computed.",
    "nothing_ran": "No combination was computed, up to date or failed (no input data, or nothing selected).",
    "stopped": "It stopped at the first error (on_error=stop); later combinations did not run.",
    "cancelled": "It was cancelled before it finished.",
}


def verdict_legend() -> list[dict]:
    """Every run verdict with its glyph, label and meaning, in order."""
    return [
        {"verdict": v, "glyph": VERDICT_GLYPHS[v], "label": VERDICT_LABELS[v], "meaning": VERDICT_MEANINGS[v]}
        for v in VERDICTS
    ]


@dataclass(frozen=True)
class RunSummary:
    """One stored run."""

    run_id: str
    group_id: str | None
    function_name: str
    output_types: tuple[str, ...]
    started_at: Any
    duration_ms: int | None
    total: int
    computed: int
    up_to_date: int
    failed: int
    no_data: int
    saved_records: int
    cancelled: bool
    stopped: bool
    language: str | None
    #: ``locations`` (the LocationFilter mapping or None), ``where``,
    #: ``on_error``, ``skip_computed``, ``save``, and ``non_default``
    #: (:func:`non_default_settings`, absent on rows written before it).
    settings: dict = field(default_factory=dict)
    #: ``failures`` ([{reason, count, no_data, blame, blame_label}]) and
    #: ``output_skips`` (scifor's wire shape).
    notes: dict = field(default_factory=dict)

    @property
    def not_saved(self) -> int:
        """Computed results the save dropped (``notes["save_skips"]``: a dict
        missing a key the rest of the batch has, ...)."""
        return sum(int(g.get("count") or 0) for g in self.notes.get("save_skips") or [])

    @property
    def failed_early(self) -> dict | None:
        """``{type, message, blame}`` of the error a run ended on
        before its first combination; None for every other run."""
        if self.cancelled or self.notes.get("reached_loop", True):
            return None
        return self.notes.get("error")

    @property
    def verdict(self) -> str:
        """``cancelled`` / ``stopped`` / ``failed`` (nothing computed, something
        failed) / ``partial`` (some failed, or a computed result was not
        saved: user decision 2026-12-02) / ``nothing_ran`` / ``ok``."""
        if self.cancelled:
            return "cancelled"
        if self.stopped:
            return "stopped"
        done = self.computed + self.up_to_date
        if self.notes.get("error") and not self.saved_records:
            return "failed"
        if self.failed and not done:
            return "failed"
        if self.failed or self.not_saved:
            return "partial"
        if not done:
            return "nothing_ran"
        return "ok"

    def ending(self) -> str:
        """Why the run ended before it was done, or "": the words beside its
        verdict, above tiles that hold the counts."""
        error = self.notes.get("error")
        if self.cancelled:
            return "The run was cancelled."
        if self.stopped:
            return "It stopped at the first error (on_error=stop)."
        if not error:
            return ""
        said = f"{error_label(error.get('blame'))}: {error.get('message')}"
        return f"Failed before it started. {said}" if self.failed_early else said

    def _failed_text(self) -> str:
        groups = [g for g in self.notes.get("failures") or [] if not g.get("no_data")]
        return failed_text(self.failed, [(g.get("blame"), int(g.get("count") or 0)) for g in groups])

    def status_line(self) -> str:
        """The one sentence of counts. THE wording; every surface shows it."""
        if self.failed_early:
            return self.ending()
        n = self.total
        parts = []
        if self.computed:
            parts.append(f"{self.computed} computed")
        if self.up_to_date:
            parts.append(f"{self.up_to_date} already up to date")
        if self.failed:
            parts.append(self._failed_text())
        if self.no_data:
            parts.append(f"{self.no_data} no data")
        if self.not_saved:
            parts.append(f"{self.not_saved} computed but not saved")
        not_reached = n - self.computed - self.up_to_date - self.failed - self.no_data
        if not_reached > 0:
            parts.append(f"{not_reached} not reached")
        line = f"{n} combination{'' if n == 1 else 's'}"
        if parts:
            line += ": " + ", ".join(parts)
        line += "."
        if self.cancelled:
            line += " The run was cancelled."
        elif self.stopped:
            line += " The run stopped at the first error (on_error=stop)."
        elif self.notes.get("error"):
            line += f" {self.ending()}"
        return line

    def short_count(self) -> str:
        """What a list of runs says of this one: ``3 computed, 9 skipped``,
        ``all skipped``, ``2 failed (User Code Error)``."""
        error = None if self.cancelled or self.stopped else self.notes.get("error")
        if self.failed_early:
            return f"failed ({error_label(error.get('blame'))})"
        parts = [
            f"{n} {word}" for n, word in (
                (self.computed, "computed"), (self.up_to_date, "skipped"),
            ) if n
        ]
        if self.failed:
            parts.append(self._failed_text())
        if self.no_data:
            parts.append(f"{self.no_data} without data")
        if error:
            parts.append(error_label(error.get("blame")))
        if parts == [f"{self.up_to_date} skipped"]:
            return "all skipped"
        return ", ".join(parts) or "nothing ran"

    def to_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "group_id": self.group_id,
            "function_name": self.function_name,
            "output_types": list(self.output_types),
            "started_at": _iso(self.started_at),
            "duration_ms": self.duration_ms,
            "total": self.total,
            "computed": self.computed,
            "up_to_date": self.up_to_date,
            "failed": self.failed,
            "no_data": self.no_data,
            "saved_records": self.saved_records,
            "cancelled": self.cancelled,
            "stopped": self.stopped,
            "language": self.language,
            "settings": dict(self.settings),
            "notes": dict(self.notes),
            "verdict": self.verdict,
            "verdict_glyph": VERDICT_GLYPHS[self.verdict],
            "verdict_label": VERDICT_LABELS[self.verdict],
            "status_line": self.status_line(),
            "short_count": self.short_count(),
            "ending": self.ending(),
            "non_default": list(self.settings.get("non_default") or []),
        }


def _iso(value: Any) -> Any:
    return value.isoformat() if hasattr(value, "isoformat") else value


def _json_default(value: Any) -> Any:
    """Settings hold whatever the caller passed; never fail a run over one."""
    if isinstance(value, (set, frozenset, tuple)):
        return list(value)
    return str(value)


def _locations_setting(locations: Any) -> Any:
    """``locations=`` as its JSON mapping, or None when it selects everything."""
    if locations is None:
        return None
    try:
        from scifor.locations import LocationFilter

        flt = LocationFilter.of(locations)
        return None if flt.is_empty() else flt.to_dict()
    except Exception as e:  # recorded as text rather than lost
        Log.debug(f"[run_summary] locations= not serialisable as a filter: {e}")
        return {"text": str(locations)}


#: The ``for_each`` options a run card shows when they differ from their
#: default. The defaults themselves are read from ``scifor.FOR_EACH_OPTIONS``
#: (their one owner), never copied here. Plumbing options (``db``,
#: ``hooks``, ``project_root``, ``glue``, ``step``, ...) are left out: they
#: say how the call was wired, not what it computed.
SHOWN_OPTIONS: tuple[str, ...] = (
    "distribute", "as_table", "where", "locations", "on_error",
    "skip_computed", "save", "share_limits",
)

#: A shown value longer than this is cut, so one huge ``where=`` cannot
#: swamp a run card.
_MAX_SETTING_CHARS = 80


def _setting_text(value: Any) -> str:
    if isinstance(value, bool):
        text = "true" if value else "false"
    elif isinstance(value, (list, tuple, set, frozenset)):
        text = "[" + ", ".join(str(v) for v in value) + "]"
    else:
        text = str(value)
    return text if len(text) <= _MAX_SETTING_CHARS else text[: _MAX_SETTING_CHARS - 1] + "…"


def non_default_settings(
    options: "dict[str, Any]",
    *,
    fn: Any = None,
    constants: "dict[str, Any] | None" = None,
    iterated: "dict[str, Any] | None" = None,
    dataset_keys: "list[str] | None" = None,
) -> list[str]:
    """What a run did differently from a plain call, as ``name=value`` strings.

    THE rule for "non-default"; the run card (GUI left panel) only shows it.

    * *options*: ``for_each`` keyword values. One of :data:`SHOWN_OPTIONS`
      appears when it differs from its ``scifor.FOR_EACH_OPTIONS`` default.
    * *iterated*: the metadata iterables the run looped over (keys
      already expanded from ``schema_keys``). ``level=a/b`` appears when the
      iterated keys are not the whole *dataset_keys* (order ignored);
      ``key=[...]`` appears for each key restricted to explicit values (a
      non-empty list or a scalar; ``[]`` means "every value").
    * *constants*: the function's constant keyword inputs. Each appears
      when it differs from the default in *fn*'s signature, or when it has
      no default to compare with (MATLAB functions, ``**kwargs``).
    """
    from scifor import FOR_EACH_OPTIONS

    from scidb.run.foreach_call import resolve_skip_computed

    defaults = {spec.name: spec.default for spec in FOR_EACH_OPTIONS}
    # Declared None ("scidb decides"); the default a run is compared with is
    # the one scidb decides (foreach_call.SKIP_COMPUTED_DEFAULT).
    defaults["skip_computed"] = resolve_skip_computed(None)
    out: list[str] = []
    for name in SHOWN_OPTIONS:
        if name not in options:
            continue
        value = options[name]
        if name == "locations":
            value = _locations_setting(value)
        if value is None and defaults.get(name) is None:
            continue
        try:
            same = value == defaults.get(name)
        except Exception:  # an exotic filter object; show it rather than guess
            same = False
        if not same:
            out.append(f"{name}={_setting_text(value)}")

    if iterated is not None and dataset_keys:
        keys = list(iterated)
        if sorted(keys) != sorted(dataset_keys):
            out.append("level=" + ("/".join(keys) if keys else "(one call)"))
        for key, values in iterated.items():
            restricted = (
                bool(values) if isinstance(values, (list, tuple, set, frozenset)) else values is not None
            )
            if restricted:
                out.append(f"{key}={_setting_text(values)}")

    if constants:
        import inspect

        try:
            params = inspect.signature(fn).parameters if fn is not None else {}
        except (TypeError, ValueError):
            params = {}
        for name, value in constants.items():
            param = params.get(name)
            default = param.default if param is not None else inspect.Parameter.empty
            if default is not inspect.Parameter.empty:
                try:
                    if value == default:
                        continue
                except Exception:
                    pass
            out.append(f"{name}={_setting_text(value)}")
    return out


class RunRecorder:
    """Collects one run and writes it (see the module docstring)."""

    def __init__(
        self,
        function_name: str,
        *,
        locations: Any = None,
        where: Any = None,
        on_error: str | None = None,
        skip_computed: bool = False,
        save: bool = True,
        language: str = "python",
        non_default: "list[str] | None" = None,
    ) -> None:
        self.function_name = function_name
        self.language = language
        self.started_at = datetime.now(timezone.utc).replace(tzinfo=None)
        self._t0 = time.perf_counter()
        if non_default is None:
            # A caller that knows only these (the MATLAB bridge) still gets
            # the same rule for them.
            known = {"locations": locations, "where": where, "skip_computed": skip_computed, "save": save}
            if on_error is not None:
                known["on_error"] = on_error
            non_default = non_default_settings(known)
        Log.debug(f"[run_summary] non_default fn={function_name} -> {non_default}")
        self.settings = {
            "locations": _locations_setting(locations),
            "where": None if where is None else str(where),
            "on_error": on_error,
            "skip_computed": bool(skip_computed),
            "save": bool(save),
            "non_default": list(non_default),
        }
        self.counts = {"total": 0, "completed": 0, "skipped": 0, "no_data": 0}
        self.cancelled = False
        self.stopped = False
        self.failures: list[dict] = []
        self.output_skips: dict = {}
        #: Computed results the save dropped, grouped by (variable, reason):
        #: [{variable, reason, count, locations}] (``save_skipped``).
        self.save_skips: list[dict] = []
        #: Every not-saved location, (variable, location, reason): the
        #: per-location ``_run_outcome`` rows (``outcomes.record_not_saved``).
        self.not_saved_locations: list[tuple[str, dict, str]] = []
        self.outcomes = OutcomeCollector()
        #: Anomaly findings over the saved records (scidb.provenance.findings).
        self.findings: list = []
        #: The preparation's trail (scidb.provenance.narrowing.Narrowing): why
        #: the run had the combinations it had. Set once prepare returned.
        self.narrowing: Any = None
        #: ``covers(narrowing)`` works out what the run was going to cover, for
        #: one that failed before its preparation did (scidb.provenance.run_coverage).
        self.covers: "Callable[[Narrowing], None] | None" = None
        #: The output variables, for a run that fails before it has a state.
        self.output_types: list[str] = []
        #: The exception the run ended on.
        self.error: "BaseException | None" = None
        #: Whether the preparation returned, and whether the loop reached its summary.
        self.is_prepared = False
        self.loop_done = False
        self.finished = False
        #: The combinations handed to the loop, in the loop's order.
        self.planned: list[dict] = []
        #: The combinations ``skip_computed`` found up to date.
        self.already_done: list[dict] = []
        #: The ``_run`` row's id, once the save has written one.
        self.saved_run_id: str | None = None
        self.saved_records = 0
        #: The run's id: minted by :meth:`start` (its "started" row), else by
        #: :meth:`finish`.
        self.run_id: str | None = None
        #: The database :meth:`start` wrote a started row to, so
        #: :meth:`finish` owes it the ended row (scidb.provenance.run_lifecycle).
        self._started_db: Any = None

    # ---- collecting ------------------------------------------------------

    def trail(self) -> Narrowing:
        """The trail the run's preparation fills, kept here from the start so
        that a preparation that fails leaves what it had worked out."""
        self.narrowing = Narrowing()
        return self.narrowing

    def prepared(self, state: Any) -> None:
        """What the run's preparation decided: its trail, and WHICH call site
        ran (``call_id``, and the variable type per argument). A failure row
        names only its function and output, so without the site one instance's
        error marked every instance (``outcomes.latest_outcomes``)."""
        from scidb.model.input_spec import type_name

        self.narrowing = state.narrowing
        self.is_prepared = True
        self.output_types = list(state.output_types or [])
        self.planned = list(state.full_combos or [])
        self.already_done = list(state.skipped_combos or [])
        self.settings["call_id"] = state.call_id
        self.settings["input_types"] = {
            p: t for p, t in ((p, type_name(v)) for p, v in (state.inputs or {}).items()) if t
        }

    def observe(self, info: dict) -> None:
        """One scifor progress event."""
        self.outcomes.observe(info)
        for k in ("total", "completed", "skipped"):
            if info.get(k) is not None:
                self.counts[k] = int(info[k])
        if info.get("event") == "summary":
            self.loop_done = True
            self.counts["no_data"] = int(info.get("no_data") or 0)
            self.cancelled = bool(info.get("cancelled"))
            self.stopped = bool(info.get("stopped"))
            self.failures = [
                {
                    "reason": g.get("reason"),
                    "count": g.get("count"),
                    "no_data": bool(g.get("no_data")),
                    "blame": g.get("blame"),
                    "blame_label": g.get("blame_label"),
                }
                for g in (info.get("failures") or [])[:_MAX_NOTE_GROUPS]
            ]
            self.output_skips = dict(info.get("output_skips") or {})

    def wrap(self, progress_fn: "Callable[[dict], None] | None") -> "Callable[[dict], None]":
        """*progress_fn* with this recorder listening first."""

        def _recording_progress_fn(info: dict) -> None:
            self.observe(info)
            if progress_fn is not None:
                progress_fn(info)

        return _recording_progress_fn

    def saved(self, run_id: str | None, n_records: int) -> None:
        """The save's verdict: the ``_run`` id it wrote (None when nothing
        reached the graph) and how many records it committed."""
        if run_id:
            self.saved_run_id = run_id
        self.saved_records += int(n_records or 0)

    def save_skipped(self, variable: str, location: dict, reason: str) -> None:
        """One computed result the save did not store (``save_batch(skipped=)``),
        and why. Grouped by variable and reason for the notes (the first
        locations kept); every location is kept for its outcome row."""
        self.not_saved_locations.append((variable, dict(location), reason))
        for g in self.save_skips:
            if g["variable"] == variable and g["reason"] == reason:
                g["count"] += 1
                if len(g["locations"]) < _MAX_SKIP_LOCATIONS:
                    g["locations"].append(dict(location))
                return
        self.save_skips.append({"variable": variable, "reason": reason, "count": 1, "locations": [dict(location)]})

    def add_findings(self, findings: list) -> None:
        """The save's anomaly findings, written with the run's id."""
        self.findings.extend(findings or [])

    # ---- writing ---------------------------------------------------------

    def _not_recorded(self, db) -> str | None:
        """Why this run writes no record to *db*, or None when it does."""
        if _SUPPRESSED.get():
            return "recording suppressed (Try)"
        if db is None:
            return "no database"
        if getattr(db, "read_only", False):
            return "read-only database"
        return None

    def start(self, db: "DatabaseManager | None") -> str | None:
        """Mint the run's id and write its "started" row
        (scidb.provenance.run_lifecycle), so the run is visible while it
        runs and a killed run reads as crashed. Call before anything that can
        fail (its inputs' keys, their loading); :meth:`finish` then writes the
        ended row. Returns the
        run id, or None when nothing was written. Never raises."""
        fn = self.function_name
        why = self._not_recorded(db)
        if why is not None:
            Log.debug(f"[run_lifecycle] {fn}: {why}; no started row")
            return None
        try:
            from scidb.provenance.graph import generate_run_id
            from scidb.provenance.run_lifecycle import record_started

            run_id = generate_run_id()
            record_started(db._duck, run_id, fn, language=self.language)
        except Exception as e:  # never fail a run over its record
            Log.warn(f"[run_lifecycle] {fn}: could not store the started row: {type(e).__name__}: {e}")
            return None
        self.run_id = run_id
        self._started_db = db
        return run_id

    def finish(
        self,
        db: "DatabaseManager | None",
        *,
        output_types: list[str],
        up_to_date: int = 0,
        progress_fn: "Callable[[dict], None] | None" = None,
        error: "BaseException | None" = None,
    ) -> str | None:
        """Write the row and the run's outcome rows; returns the run id, or
        None when nothing was stored. Then, when :meth:`start` wrote a
        started row, the ended row: *error* is the exception the run is
        ending with, if any (``run_lifecycle.end_status``). Never raises, and
        does nothing the second time."""
        if self.finished:
            return None
        self.finished = True
        self.error = error
        if isinstance(error, KeyboardInterrupt):
            self.cancelled = True
        try:
            self._cover_after_failure()
            self._explain_zero(int(up_to_date or 0), error)
            return self._finish(db, list(output_types or []), int(up_to_date or 0), progress_fn)
        except Exception as e:  # never fail a run over its record
            Log.warn(
                f"[run_summary] {self.function_name}: could not store the run "
                f"summary: {type(e).__name__}: {e}"
            )
            return None
        finally:
            self.end(error)

    def end(self, error: "BaseException | None" = None) -> None:
        """The ended row, written whatever happened to the summary: a run
        without one would read as running, then crashed. :meth:`finish`
        calls it; call it alone for a started run that records no summary
        (the MATLAB bridge, when its loop never reached its summary). Once
        per started run: later calls do nothing. Never raises."""
        db = self._started_db
        if db is None:
            return
        self._started_db = None
        fn = self.function_name
        try:
            from scidb.provenance.run_lifecycle import end_status, record_ended

            status = end_status(cancelled=self.cancelled, stopped=self.stopped, error=error)
            record_ended(db._duck, self.run_id, fn, status, language=self.language)
        except Exception as e:  # never fail a run over its record
            Log.warn(f"[run_lifecycle] {fn}: could not store the ended row: {type(e).__name__}: {e}")

    def _explain_zero(self, up_to_date: int, error: "BaseException | None") -> None:
        """A run that ended normally with zero combinations says why, whether
        or not it is recorded."""
        if self.narrowing is None or error is not None or self.cancelled or self.stopped:
            return
        total = self.counts["total"] + up_to_date
        self.narrowing.loop_ran(total)
        if total == 0:
            log_zero(self.function_name, self.narrowing.to_dict())

    def _cover_after_failure(self) -> None:
        """What a run that failed in its preparation was going to cover."""
        if self.error is None or self.is_prepared or self.covers is None:
            return
        trail = self.narrowing if self.narrowing is not None else self.trail()
        if trail.expected is None:
            try:
                self.covers(trail)
            except Exception as e:  # the run's error is still worth storing
                Log.warn(f"[coverage] {self.function_name}: not known: {type(e).__name__}: {e}")

    def _not_reached(self) -> list[dict]:
        """The combinations a run that ended early never got to: those its
        preparation had not ruled out, or, once it was looping, those after
        where it stopped (the loop goes through them in order)."""
        if not self.is_prepared:
            trail = self.narrowing
            if self.error is None or trail is None:
                return []
            out = {place_of(c, trail.level) for _o, c, _r in trail.left_out}
            out |= {place_of(c, trail.level) for c, _by in trail.left_out_before}
            return [c for c in trail.expected or [] if place_of(c, trail.level) not in out]
        if not (self.cancelled or self.stopped or (self.error is not None and not self.loop_done)):
            return []
        return self._looped()[self.counts["completed"] + self.counts["skipped"]:]

    def _looped(self) -> list[dict]:
        """The combinations the loop goes through, in its order."""
        from scifor.locations import filter_combos

        return filter_combos(self.planned, self.settings["locations"], context=f"{self.function_name} (run record)")

    def _computed(self) -> list[dict]:
        """The combinations the loop got a value for: those it reached, less
        those it reported as failed or without data."""
        from collections import Counter

        level = self.narrowing.level
        gone = Counter(place_of(e["metadata"], level) for e in self.outcomes.events)
        out = []
        for combo in self._looped()[: self.counts["completed"] + self.counts["skipped"]]:
            place = place_of(combo, level)
            if gone[place]:
                gone[place] -= 1
            else:
                out.append(combo)
        return out

    def _explain_unsaved(self, output_types: list[str]) -> None:
        """A row for each computed combination that has no result: never going
        to be saved, or lost when the save itself failed (a save is all or
        nothing)."""
        if not (self.is_prepared and self.narrowing is not None and self.counts["completed"]):
            return
        if not self.settings["save"] or not output_types:
            why = "This step saves no output." if self.settings["save"] else "A draft run saves nothing."
            for combo in self._computed():
                self.narrowing.leave_out(NOT_KEPT, combo, why)
        elif (
            self.error is not None and self.loop_done and not self.saved_records
            and not (self.stopped or self.cancelled)
        ):
            message = _error_note(self.error, self.function_name)["message"]
            lost = self._computed()
            for variable in output_types:
                for combo in lost:
                    self.save_skipped(variable, combo, message)
            Log.warn(f"[run_summary] {self.function_name}: the save failed, so {len(lost)} computed combination(s) were lost")

    def _notes(self, up_to_date: int) -> dict:
        notes: dict = {
            "failures": self.failures, "output_skips": self.output_skips, "save_skips": self.save_skips,
        }
        if self.error is not None:
            notes["error"] = _error_note(self.error, self.function_name)
            notes["reached_loop"] = self.loop_done or bool(self.counts["completed"] + self.counts["skipped"])
        trail = self.narrowing
        if trail is not None and trail.expected is not None:
            covered = {place_of(c, trail.level) for c in [*trail.expected, *self.planned, *self.already_done]}
            before = {place_of(c, trail.level) for c, _by in trail.left_out_before}
            notes["expected"] = len(covered - before)
            notes["wanted"] = trail.wanted
            if trail.left_out_before:
                notes["left_out_before"] = {
                    "places": sorted(list(p) for p in before),
                    "steps": sorted({n for _c, by in trail.left_out_before for n in by}),
                }
            if not trail.level:
                notes["whole_dataset"] = self._whole_dataset_rows()
        if trail is not None and trail.all_excluded:
            notes["all_excluded"] = trail.all_excluded
        if trail is not None:
            # Which rows of `_run_outcome` this run could write: a run from
            # before 2026-12-23 lacks it, and its report says "not recorded"
            # where this one says 0.
            notes["left_out_recorded"] = True
            notes["level"] = list(trail.level)
        if trail is not None and (trail.steps or self.counts["total"] + up_to_date == 0):
            notes["narrowing"] = trail.to_dict()
        return notes

    def _whole_dataset_rows(self) -> list[list]:
        """``[outcome, blame, reason, variables]`` per combination with no result, for a
        step that runs once over everything: ``_run_outcome`` keeps rows by
        location, and it has none."""
        rows = []
        for e in self.outcomes.events:
            failure = e["failure"]
            no_data = bool(failure.get("no_data"))
            rows.append([NO_DATA if no_data else FAILED, None if no_data else failure.get("blame"), failure.get("reason"), []])
        rows += [[o, None, reason, []] for o, _c, reason in self.narrowing.left_out if o != EXCLUDED_ROW]
        rows += [[UP_TO_DATE, None, "", []] for _ in self.already_done]
        rows += [[NOT_REACHED, None, "", []] for _ in self._not_reached()]
        rows += [
            [NOT_SAVED, None, reason, [variable]] for variable, loc, reason in self.not_saved_locations
            if all(str(k).startswith("__") for k in loc)
        ]
        return rows

    def _finish(self, db, output_types, up_to_date, progress_fn) -> str | None:
        fn = self.function_name
        why = self._not_recorded(db)
        if why is not None:
            Log.debug(f"[run_summary] {fn}: {why}; run not recorded")
            return None
        self._explain_unsaved(output_types)
        from scidb.provenance.graph import generate_run_id

        t0 = time.perf_counter()
        if self.saved_run_id and self.run_id and self.saved_run_id != self.run_id:
            Log.warn(
                f"[run_summary] {fn}: the save wrote _run {self.saved_run_id} but the run "
                f"started as {self.run_id}; the summary takes the _run id"
            )
        run_id = self.saved_run_id or self.run_id or generate_run_id()
        if self._started_db is None:
            self.run_id = run_id
        journal = Log.current_run()
        group_id = getattr(journal, "run_id", None)
        c = self.counts
        if self.error is not None and not c["total"]:
            # A loop that ended without a word (MATLAB's, when it raises).
            c["total"] = len(self.planned)
        failed = max(c["skipped"] - c["no_data"], 0)
        duration_ms = int((time.perf_counter() - self._t0) * 1000)
        row = [
            run_id,
            group_id,
            fn,
            [str(t) for t in output_types],
            self.started_at,
            duration_ms,
            c["total"] + up_to_date,
            c["completed"],
            up_to_date,
            failed,
            c["no_data"],
            self.saved_records,
            self.cancelled,
            self.stopped,
            self.language,
            json.dumps(self.settings, default=_json_default),
            json.dumps(self._notes(up_to_date), default=_json_default),
        ]
        db._duck.execute(
            f"INSERT INTO {TABLE} ({', '.join(_COLUMNS)}) VALUES "
            f"({', '.join('?' for _ in _COLUMNS)}) ON CONFLICT (run_id) DO NOTHING",
            row,
        )
        n_outcomes = 0
        if self.outcomes.events:
            try:
                n_outcomes = record_outcomes(
                    db, fn, output_types, self.outcomes.events, run_id=run_id
                )
            except Exception as e:  # never fail a run over its explanation
                Log.warn(
                    f"[outcomes] {fn}: could not store {len(self.outcomes.events)} "
                    f"location outcome(s): {type(e).__name__}: {e}"
                )
        if self.narrowing is not None:
            left_out = [*self.narrowing.left_out, *((UP_TO_DATE, c, "") for c in self.already_done)]
            try:
                left_out += [(NOT_REACHED, c, "The run ended before this one.") for c in self._not_reached()]
                n_outcomes += record_left_out(db, fn, output_types, left_out, run_id=run_id)
            except Exception as e:  # never fail a run over its explanation
                Log.warn(
                    f"[outcomes] {fn}: could not store {len(left_out)} left-out "
                    f"location(s): {type(e).__name__}: {e}"
                )
        if self.not_saved_locations:
            try:
                from scidb.provenance.outcomes import record_not_saved

                n_outcomes += record_not_saved(db, fn, self.not_saved_locations, run_id=run_id)
            except Exception as e:  # never fail a run over its explanation
                Log.warn(
                    f"[outcomes] {fn}: could not store {len(self.not_saved_locations)} "
                    f"not-saved location(s): {type(e).__name__}: {e}"
                )
        n_findings = 0
        if self.findings:
            try:
                from scidb.provenance.findings import write_findings

                n_findings = write_findings(db, fn, output_types, self.findings, run_id)
            except Exception as e:  # never fail a run over a finding
                Log.warn(
                    f"[findings] {fn}: could not store {len(self.findings)} finding(s): "
                    f"{type(e).__name__}: {e}"
                )
        Log.info(
            f"[run_summary] run={run_id} group={group_id or '-'} fn={fn} findings={n_findings} "
            f"total={row[6]} computed={c['completed']} up_to_date={up_to_date} "
            f"failed={failed} no_data={c['no_data']} saved_records={self.saved_records} "
            f"outcomes={n_outcomes} had_run_row={self.saved_run_id is not None} "
            f"not_saved={sum(g['count'] for g in self.save_skips)} "
            f"duration_ms={duration_ms} wrote in {(time.perf_counter() - t0) * 1000:.1f} ms"
        )
        for g in self.save_skips:
            Log.info(
                f"[run_summary] run={run_id} {g['variable']}: {g['count']} computed result(s) "
                f"not saved: {g['reason']}"
            )
        if progress_fn is not None:
            try:
                progress_fn({
                    "event": RUN_RECORDED_EVENT,
                    "run_id": run_id,
                    "group_id": group_id,
                    "function_name": fn,
                    # The positional fields every progress consumer reads.
                    "current": c["total"],
                    "total": c["total"],
                    "completed": c["completed"],
                    "skipped": c["skipped"],
                    "metadata": {},
                })
            except Exception as e:
                Log.debug(f"[run_summary] {fn}: run_recorded event not delivered: {e}")
        return run_id


def _error_note(exc: BaseException, fn_name: str) -> dict:
    """The error a run ended on, as its notes keep it."""
    from scifor.failures import failure_from_exception

    failure = failure_from_exception(exc, fn_name=fn_name, metadata={}, stage="run").to_dict()
    return {
        "type": type(exc).__name__, "message": failure["message"],
        "blame": "user_value" if isinstance(exc, OutputSaveError) else failure["blame"],
    }


def run_local_start(summary: RunSummary):
    """The run's start on the local clock that ``_record_save.timestamp`` uses
    (naive local datetime), or ``None``. The one conversion of a run's
    ``started_at`` (naive UTC) into save-timestamp time; ``run_report`` uses
    it to tell what a run saved from what it only skipped."""
    start = summary.started_at
    if start is None or not hasattr(start, "replace"):
        return None
    return start.replace(tzinfo=timezone.utc).astimezone().replace(tzinfo=None)


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def _loads(text: Any) -> dict:
    if not text:
        return {}
    try:
        value = json.loads(text)
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}


def _from_row(row) -> RunSummary:
    d = dict(zip(_COLUMNS, row))
    return RunSummary(
        run_id=d["run_id"],
        group_id=d["group_id"],
        function_name=d["function_name"],
        output_types=tuple(d["output_types"] or ()),
        started_at=d["started_at"],
        duration_ms=None if d["duration_ms"] is None else int(d["duration_ms"]),
        total=int(d["total"] or 0),
        computed=int(d["computed"] or 0),
        up_to_date=int(d["up_to_date"] or 0),
        failed=int(d["failed"] or 0),
        no_data=int(d["no_data"] or 0),
        saved_records=int(d["saved_records"] or 0),
        cancelled=bool(d["cancelled"]),
        stopped=bool(d["stopped"]),
        language=d["language"],
        settings=_loads(d["settings"]),
        notes=_loads(d["notes"]),
    )


def run_summaries(
    duck,
    function_name: str | None = None,
    *,
    outputs: "list[str] | None" = None,
    since: Any = None,
    language: str | None = None,
    run_ids: "list[str] | None" = None,
    reached_loop: bool = False,
    limit: int = 50,
) -> list[RunSummary]:
    """Stored runs, newest first. *outputs* keeps the runs that wrote to any
    of those variable types (two canvas nodes may share one function).
    *since* (a naive UTC datetime) keeps the runs started at or after it,
    *language* those of one language: how a caller that only watched a run
    from outside (the GUI and a MATLAB run) finds what it stored.
    *run_ids* keeps exactly those runs (a multi-step run's summary).
    *reached_loop* leaves out runs that failed before their first combination.
    ``[]`` before the table exists."""
    if not duck.table_exists(TABLE):
        return []
    where, params = [], []
    if function_name is not None:
        where.append("function_name = ?")
        params.append(function_name)
    if outputs:
        where.append("list_has_any(output_types, ?)")
        params.append([str(o) for o in outputs])
    if since is not None:
        where.append("started_at >= ?")
        params.append(since)
    if language is not None:
        where.append("language = ?")
        params.append(language)
    if run_ids is not None:
        where.append("list_contains(?::VARCHAR[], run_id)")
        params.append([str(r) for r in run_ids])
    if reached_loop:
        where.append("coalesce(json_extract_string(notes, '$.reached_loop'), 'true') = 'true'")
    sql = f"SELECT {', '.join(_COLUMNS)} FROM {TABLE}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY started_at DESC, run_id DESC LIMIT ?"
    params.append(int(limit))
    return [_from_row(r) for r in duck.fetchall(sql, params)]


def run_summary(duck, run_id: str) -> RunSummary | None:
    """One stored run, or None."""
    if not duck.table_exists(TABLE):
        return None
    rows = duck.fetchall(
        f"SELECT {', '.join(_COLUMNS)} FROM {TABLE} WHERE run_id = ?", [run_id]
    )
    return _from_row(rows[0]) if rows else None
