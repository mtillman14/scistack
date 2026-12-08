# MATLAB run dies on "file is being used by another process" (2026-12-08)

## What happened (scistack-debug.log, run fozibydo, loadDelsysEMGOneFile)

| time | MATLAB | GUI |
|---|---|---|
| 11:28:50.5 | script top: writes `.started` | |
| 11:28:51.1 | | watcher sees `.started`, starts counting "DB free" |
| ..11:29:12 | `pyenv_preamble` takes **21.8 s**, DB untouched | DB free on every probe |
| 11:29:11.3 | still loading | free for 20 s (`IDLE_GRACE_S`) -> verdict *unknown*, `run_done` + `dag_updated` |
| 11:29:14.1-14.9 | | refresh burst holds the DB read-write |
| 11:29:14.6 | `configure_database` opens the file -> Windows sharing violation | |

No `.done` was written: setup (pyenv .. configure_database) runs before the
script's `try`, so the catch that writes the failure marker never saw it.

## Root causes and fixes

1. **Watcher idle clock starts at `.started`, which precedes pyenv.**
   (scistack-gui `matlab/run_watch.py`)
   Count "stopped without reporting" only after the watcher has *seen* a live
   process hold the database since the run started. Until then the run waits
   on `STARTUP_GRACE_S` (from dispatch) and, if it never opens the DB, is
   reported "started but never opened the database". No new marker: the
   probe already says who holds the file. Log the first time a holder is seen.

2. **A first open that loses the race fails immediately.** (sciduckdb)
   `connect_file(..., lock_wait_s=0)` retries a lock conflict every 0.25 s up
   to `lock_wait_s`, logging each attempt with holder/PID.
   `DuckConnection.__init__` (the first open: MATLAB's `configure_database`,
   GUI startup) waits `OPEN_LOCK_WAIT_S = 10`. `reopen()` keeps 0: the GUI's
   acquire loop already owns its own backoff. The probe keeps 0.

3. **Lock-message recognition is owned by the GUI layer.** Move the
   POSIX/Windows phrases and holder/PID parsing to sciduckdb
   (`lock_conflict(exc) -> LockConflict | None`); GUI `_as_locked_error`
   consumes it. One owner (NOTE 4), right layer (NOTE 3).

4. **A setup failure writes no `.done`.** (scistack-gui
   `services/matlab_command_format.py`) Wrap setup (timing init .. configure
   database) in `try/catch` that resets the run origin (guarded), writes a
   failure `.done` (without the iteration tally: it was not reset yet, so it
   could carry the previous run's failures), and rethrows. Both generators.

5. **`DuckDB lock ACQUIRED` is logged before the open.** Log it after the
   open succeeds; log `DuckDB open FAILED` otherwise.

## Tests

- sciduckdb: `lock_conflict` parses both platform wordings; a non-lock
  IOException is not one; `connect_file` retries until a holder lets go
  (second process holding the file, released on a timer) and gives up after
  `lock_wait_s` with the original error; `lock_wait_s=0` makes one attempt.
- run_watch `classify`: started + DB never held + idle 20 s -> wait (the
  21.8 s pyenv case); started + never held past STARTUP grace -> unknown
  "never opened"; held then free 20 s -> unknown "stopped" (unchanged).
- generator: setup is inside a guard whose catch writes a failure marker
  before `configure_database`'s line and rethrows; no tally in that catch.

## Docs

- `docs/claude/matlab-run-watch.md`: markers, probe, grace periods, the race.
- sciduckdb README: `lock_conflict`, `lock_wait_s`.
