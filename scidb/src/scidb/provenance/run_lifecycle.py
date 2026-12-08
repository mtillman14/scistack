"""Is a run going, and how did it end? (``_run_event``; G3)

``_run`` and ``_run_summary`` are written when a run **ends**, so while a
run is going nothing in the database says so, and a run whose process was
killed leaves nothing at all. This module is the one owner of the answer:

* a **started** row when a run begins: run id, function, process id, host,
  time;
* an **ended** row when it ends: ``finished`` / ``failed`` / ``cancelled``.

Both are write-once (plan D1: the started row is never updated). A run with
a started row and no ended row is **running** while its process is alive,
and **crashed** once it is gone, checked against the stored process id.

**Writer:** ``scidb.provenance.run_summary.RunRecorder`` (``start`` writes
the started row with the run's id, ``finish`` the ended row), for every
Python ``for_each`` and every MATLAB one: ``scimatlab.bridge.for_each_prepare``
starts the run, and ``for_each_save`` (in a ``finally``) or ``for_each_end``
(MATLAB's ``onCleanup``: Ctrl-C, or an error before the save, which reads
as cancelled) ends it.

**Readers:** :func:`run_states` / :func:`run_state`. The GUI's Runs tab
lists running and crashed runs beside the recorded ones, and the run report
says why a run without a summary has no report.

Process liveness (:func:`pid_alive`) lives here too: it is the one owner of
"is this process still there", which the GUI's MATLAB run watcher reads.
"""

from __future__ import annotations

import logging
import os
import socket
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from scidb.store.tables import RUN_EVENT

logger = logging.getLogger(__name__)

TABLE = RUN_EVENT.name

STARTED = "started"
ENDED = "ended"

#: How a run ended (the ended row's ``status``).
FINISHED = "finished"
FAILED = "failed"
CANCELLED = "cancelled"
END_STATUSES = (FINISHED, FAILED, CANCELLED)

#: A started run with no ended row.
RUNNING = "running"
CRASHED = "crashed"

#: Every state :func:`run_states` reports, with its one wording.
STATE_LABELS = {
    RUNNING: "Running",
    CRASHED: "Crashed",
    FINISHED: "Finished",
    FAILED: "Failed",
    CANCELLED: "Cancelled",
}


def _now() -> datetime:
    """Naive UTC, like ``_run_summary.started_at``."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _host() -> str:
    try:
        return socket.gethostname()
    except Exception:  # a host name is never worth failing a run over
        return ""


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def record_started(duck, run_id: str, function_name: str, *, language: str | None) -> None:
    """Append the run's started row (this process's id and host). Commits at
    once when no transaction is open, so other connections see the run."""
    pid, host = os.getpid(), _host()
    duck.execute(
        f"INSERT INTO {TABLE} (run_id, event, status, function_name, language, pid, host, written_at) "
        f"VALUES (?, '{STARTED}', NULL, ?, ?, ?, ?, ?) ON CONFLICT (run_id, event) DO NOTHING",
        [run_id, function_name, language, pid, host, _now()],
    )
    logger.info(
        "[run_lifecycle] run=%s fn=%s started (pid=%s host=%s language=%s)",
        run_id, function_name, pid, host, language,
    )


def record_ended(
    duck, run_id: str, function_name: str, status: str, *, language: str | None
) -> None:
    """Append the run's ended row. *status* is one of :data:`END_STATUSES`."""
    if status not in END_STATUSES:
        raise ValueError(f"run end status {status!r} is not one of {END_STATUSES}")
    pid, host = os.getpid(), _host()
    duck.execute(
        f"INSERT INTO {TABLE} (run_id, event, status, function_name, language, pid, host, written_at) "
        f"VALUES (?, '{ENDED}', ?, ?, ?, ?, ?, ?) ON CONFLICT (run_id, event) DO NOTHING",
        [run_id, status, function_name, language, pid, host, _now()],
    )
    logger.info("[run_lifecycle] run=%s fn=%s ended: %s", run_id, function_name, status)


def end_status(*, cancelled: bool, stopped: bool, error: BaseException | None) -> str:
    """THE rule for how a run ended: cancelled (asked to stop, or
    interrupted), failed (stopped at an error, or raised), else finished.
    A run whose every combination failed still *finished*; its verdict
    (``RunSummary.verdict``) says what it computed."""
    if cancelled or isinstance(error, KeyboardInterrupt):
        return CANCELLED
    if stopped or error is not None:
        return FAILED
    return FINISHED


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def pid_alive(pid: int) -> bool:
    """Whether process *pid* currently exists.

    **When in doubt, say alive.** Every caller uses this to decide whether a
    run that has not reported is dead, and a false "dead" ends a run that is
    still working — the worse error by far, since the user then re-runs work
    that is already in flight against the same database. A false "alive"
    only delays the verdict.
    """
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32  # type: ignore[attr-defined]
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            # Could be "gone", could be "access denied". A denied handle for
            # a live process is possible when MATLAB runs elevated, so ask
            # once more in a way that does not need the handle.
            return _nt_pid_in_snapshot(pid)
        try:
            code = ctypes.c_ulong()
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return code.value == STILL_ACTIVE
            return True
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        # It exists; it just is not ours to signal.
        return True
    except OSError as exc:
        logger.debug("[run_lifecycle] pid_alive(%d): undecidable (%s) — assuming alive", pid, exc)
        return True
    return True


def _nt_pid_in_snapshot(pid: int) -> bool:
    """Windows fallback: is *pid* in the process list?

    Used only when ``OpenProcess`` fails, which conflates "gone" with
    "access denied" — and MATLAB started elevated is a real case.
    """
    try:
        import subprocess

        out = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
            capture_output=True,
            text=True,
            timeout=5,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        return str(pid) in (out.stdout or "")
    except Exception as exc:  # noqa: BLE001 — a probe must never raise
        logger.debug("[run_lifecycle] _nt_pid_in_snapshot(%d) failed (%s) — assuming alive", pid, exc)
        return True


@dataclass(frozen=True)
class RunState:
    """One run's lifecycle: :data:`RUNNING`, :data:`CRASHED` or how it ended."""

    run_id: str
    function_name: str
    language: str | None
    state: str
    pid: int | None
    host: str | None
    started_at: Any
    ended_at: Any

    @property
    def label(self) -> str:
        return STATE_LABELS[self.state]

    @property
    def unfinished(self) -> bool:
        """Started, and no ended row (running or crashed)."""
        return self.state in (RUNNING, CRASHED)

    def status_line(self) -> str:
        """THE sentence for a run that has no summary to describe it."""
        if self.state == RUNNING:
            return f"Running (process {self.pid}) since {_text(self.started_at)}."
        if self.state == CRASHED:
            return (
                f"Started {_text(self.started_at)}; its process ({self.pid}) is gone and "
                f"never recorded how the run ended (it crashed or was killed). "
                f"Whatever it saved before stopping is kept."
            )
        return f"{self.label} at {_text(self.ended_at)}."


def _text(value: Any) -> str:
    return value.isoformat(sep=" ", timespec="seconds") if hasattr(value, "isoformat") else str(value)


def _state(pid: int | None, host: str | None, status: str | None, here: str) -> str:
    if status is not None:
        return status
    if pid is None:
        return RUNNING
    if host and here and host != here:
        # Another machine's process cannot be checked: say alive (pid_alive).
        return RUNNING
    return RUNNING if pid_alive(int(pid)) else CRASHED


def run_states(
    duck,
    *,
    run_ids: "list[str] | None" = None,
    unfinished_only: bool = False,
    limit: int | None = None,
) -> list[RunState]:
    """Each started run's state, newest start first. *unfinished_only*:
    only runs with no ended row (running or crashed)."""
    where: list[str] = []
    params: list[Any] = []
    if run_ids is not None:
        if not run_ids:
            return []
        where.append(f"s.run_id IN ({', '.join('?' for _ in run_ids)})")
        params.extend(run_ids)
    if unfinished_only:
        where.append("e.run_id IS NULL")
    sql = (
        f"SELECT s.run_id, s.function_name, s.language, s.pid, s.host, s.written_at, e.status, e.written_at "
        f"FROM {TABLE} s LEFT JOIN {TABLE} e ON e.run_id = s.run_id AND e.event = '{ENDED}' "
        f"WHERE s.event = '{STARTED}'"
        + "".join(f" AND {w}" for w in where)
        + " ORDER BY s.written_at DESC, s.run_id"
        + (f" LIMIT {int(limit)}" if limit is not None else "")
    )
    here = _host()
    out = [
        RunState(
            run_id=rid, function_name=fn, language=lang,
            state=_state(pid, host, status, here),
            pid=pid, host=host, started_at=started, ended_at=ended,
        )
        for rid, fn, lang, pid, host, started, status, ended in duck.fetchall(sql, params)
    ]
    logger.debug(
        "[run_lifecycle] run_states(run_ids=%s, unfinished_only=%s) -> %s",
        None if run_ids is None else len(run_ids), unfinished_only,
        [(s.run_id, s.state) for s in out][:20],
    )
    return out


def run_state(duck, run_id: str) -> RunState | None:
    """One run's state, or None when it wrote no started row."""
    found = run_states(duck, run_ids=[run_id])
    return found[0] if found else None
