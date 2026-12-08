# Knowing when a MATLAB run ends, and whether it worked

How the GUI finds out what happened to a MATLAB run it dispatched to the
MathWorks terminal — a question it could not answer at all until
2026-09-22. Plan: `.claude/plan-matlab-run-completion.md`.

---

## 1. What it replaces

`dagPanel.ts::handleMatlabRun` used to synthesise the answer:

```ts
const tier = await this.dispatchMatlabCommand(command, runId, undefined);
if (tier !== 'sidecar') { finish(true); }
```

`finish(true)` fired the moment the script text reached the terminal. The
Runs console therefore reported **success before MATLAB had executed a
line**, and reported success when MATLAB then failed. Three other things
were broken by the same missing signal, and all three came right when it
was fixed:

* `MatlabRunTracker`'s begin/end spanned the hand-off, not the run, so the
  `.duckdb` file-watcher fired `dag_updated` *during* terminal runs — the
  very requests that can only fail;
* the cross-session MATLAB engine gate could only cover the dispatch window;
* `acquire_db_connection` could not tell a 200 ms MATLAB write from a
  20-minute run, so every click during a run cost 5 s before reporting.

The sidecar tier never had any of this: Python owns that process.

### "Exit code" is the wrong word here

In the terminal tier there is no exit code. MATLAB stays alive; the
*script* ends. So **success means the script ran to completion with no
uncaught error**, and failure carries MATLAB's `MException` identifier and
message — more useful than an integer. A real process exit code exists only
in the sidecar tier (`matlab -batch`), which already reports one.

---

## 2. Two signals, because MATLAB can die

| Leg | Signal | Answers | Needs MATLAB to cooperate? |
|---|---|---|---|
| **A — markers** | files the script writes (`scidb.run_markers`) | **how it ended** | yes |
| **B — lock holder** | who holds the DuckDB file, and is that PID alive (`db.probe_lock_holder`) | **is it still going** | **no** |

| `.done` | lock | verdict |
|---|---|---|
| present | — | success / failure, with MATLAB's own message |
| absent | held by a live process | still running — keep waiting |
| absent | never held since `.started` | still starting (loading Python) — wait up to `STARTUP_GRACE_S` |
| absent | held once, now free (or holder gone) | **unknown** — never success |

Leg B is what makes this tractable. `sciduckdb.lock_conflict` parses the
holder out of DuckDB's conflict message — both the POSIX and the Windows
spelling — and the GUI wraps it as `DatabaseLockedError.holder` / `.pid`. A failed open therefore already
told us *which process* owns the database; asking the OS whether that PID
exists costs nothing and cannot be defeated by MATLAB dying.

`probe_lock_holder` opens a throwaway **read-only** connection: DuckDB
allows many readers or one writer, so it succeeds exactly when nothing is
writing. It touches neither `_db` nor the refcount, so a watcher thread can
call it at any time. It reports `free` when *we* hold the database — this
process is not an answer to "is MATLAB still running".

### Why "unknown" is its own verdict

A marker lost to a network share is not a broken analysis. Reporting
failure would send the user to debug working code; reporting success is the
original bug. `RunLogContext` gained a fifth status (`unknown`, rendered
`?` in amber) and the run's row says what was and was not kept.

---

## 3. The markers

`scidb.run_markers` owns the directory and the format; `scimatlab`'s
`+scidb/run_marker.m` writes them; the GUI server reads them. In scidb
rather than in the GUI because "did this run finish, and did it work" is a
statement about a scidb run, not about a webview (CLAUDE.md NOTE 3).

* `<db stem>.runs/<run_id>.started` — written at the **very top of the
  generated script, before the pyenv preamble**. That ordering is the whole
  point: the preamble rethrows, and a misconfigured `pyenv` is the commonest
  way these scripts die, so a marker written after it could never tell
  "MATLAB never launched the script" from "the script died in setup".
  **Early placement means the marker brings its own path.** It also sits
  before the addpath block, and `+scidb/run_marker.m` lives in scimatlab's
  MATLAB dir — so `_run_marker_begin_lines` emits its own
  `addpath('<scimatlab dir>')` (from `_find_scimatlab_matlab_dir`, the one
  owner of that location) immediately before the call. The later addpath
  block re-adding it is a no-op. Without this a **freshly started** MATLAB
  died on the marker line with `Unable to resolve the name
  'scidb.run_marker'`; warm sessions hid it because `run()` leaves the
  previous run's path in place. The call is also wrapped in `try/catch` →
  `warning('SciStack:runMarker', …)`: `run_marker` never throws internally,
  but an unresolvable *name* throws before it is entered, and a lost start
  marker must mean an "unknown" verdict, not a failed analysis. Guarded by
  `test_the_start_marker_brings_its_own_path` (first-run, variant and
  pipeline generators) in `scistack-gui/tests/test_matlab_run_markers.py`.
  Side effect on the F29 addpath timing: the scimatlab dir now always reports
  `already_on_path=1`.
* `<db stem>.runs/<run_id>.done` — `ok`, `interrupted`, MATLAB's
  `identifier` and `message`.

Beside the database, matching `scistack.log`: per-database by construction,
and it still works when MATLAB runs on a different machine as long as the project path is shared.

One line of JSON, written to a temp file and renamed, so a polling reader
sees a complete file or none. The reader tolerates a half-written file
anyway (unparseable means "look again"), and **`ok` absent is not success**.

### onCleanup, and exactly what it does not cover

The script calls `finish` on its success path and again in its `catch`,
where MATLAB's own identifier and message are known. `begin` also returns an
`onCleanup` object as a best-effort net for the path a catch cannot see:
Ctrl-C, which MATLAB does not make catchable.

**Be precise about when that fires**, because the obvious reading is wrong:
the GUI dispatches with `run('<file>.m')`, which evaluates the script in the
*caller's* workspace, so the cleanup variable outlives the script. It fires
when that variable is cleared or replaced — which the script does itself on
success, and which the *next* run's `begin` does for a run that was
interrupted. A Ctrl-C'd run is therefore reported as interrupted at the
start of the following run, not when it was interrupted.

The window in between is covered by leg B, which needs nothing from MATLAB.

---

## 4. The watcher

`scistack_gui.matlab.run_watch`, one daemon thread per tracked run. The
thread observes; `classify()` decides, as a pure function so the verdicts
are tested without threads or MATLAB.

`classify` checks the report **first**, deliberately: a run that finished
between two polls has released the database, so the liveness half would
otherwise read the act of finishing as "stopped without reporting".

Grace periods, each earning its place:

| Constant | Default | Why |
|---|---|---|
| `POLL_INTERVAL_S` | 1 s | imperceptible next to a MATLAB run |
| `STARTUP_GRACE_S` | 120 s | MATLAB must parse the script and load `pyenv`, which is slow cold on Windows |
| `IDLE_GRACE_S` | 20 s | a run that has just called `close_database` is briefly lock-free while its marker is written. Counts only once the run has been **seen holding** the database (`TrackedRun.opened`) — see §8 |
| `CEILING_S` | 12 h | backstop; exceeding it on a real run reports "unknown" for work that is fine, so it is generous |

Verdicts reach the frontend as the **same** `run_output` / `run_done` frames
the sidecar tier already emits, so nothing downstream needed a new concept —
the signal simply became real. `run_done` gained one field, `unknown`.

---

## 5. What the signal bought

* **The deferred DAG refresh works.** `MatlabRunTracker` now spans the real
  run, so the file-watcher stops firing doomed refreshes mid-run.
* **The cross-session engine gate is exact** (`docs/claude/gui-multi-session.md`
  §7), not dispatch-window-only.
* **Clicking during a run is ~10× faster.** `db.ACQUIRE_RETRY_TIMEOUT_TRACKED`
  (0.5 s) replaces the 5 s backoff while a watched run holds the database.
  Deliberately not zero: if the hint is ever wrong, a 200 ms MATLAB write
  that would have succeeded must not start reporting failures. The hint may
  change how long we *wait*, never whether we *attempt*.
* **Clipboard runs stopped being a black hole.** A script pasted by hand
  writes the same markers, so it reports like any other run.
* **The canvas repaints when the run ends** (2026-09-22). See below — this
  one did not arrive with the rest and had to be added.

### The completion path had to announce that records changed

`_finish` delivered the verdict and stopped there. Every *in-process* run path
ends with `api/run._notify_records_changed()` — canvas refetch, Plot Studio
cache drop — but `_start_matlab_run` returns `host_execution_required` and
exits without spawning a thread, so on this side there was no caller. Measured
on a real session: **4 `dag_updated` messages in 55 minutes against 9 runs,
none of them after a run.** Node colours stayed as they were until something
else happened to refresh the canvas, and Plot Studio kept serving pre-run
frames.

`_finish` now calls it, on **every** verdict. The message means "records may
have changed", which is true of a run that failed halfway (it saved what it
got to) and of one classified unknown. Announcing too often costs a refetch;
announcing too rarely was the bug. It is wrapped, because a failed
announcement must never look like a failed run — a missed refresh is a stale
canvas, not lost data.

The verdict is pushed **before** the refresh, so a refetch cannot race the
run's own result. `test_every_verdict_announces_that_records_changed` asserts
the ordering, not just the presence.

`_notify_records_changed` gained a third job in the same pass:
`scidb.provenance.state.clear_discovery_cache()`. That function's docstring has said
"For tests, and after a run" since it was written, and only tests called it.
A loader's discovery cache holds "files on disk minus locations already
realized" — a run changes the second half while the filesystem sits still, so
nothing but the 5-second TTL ever refreshed it. Putting the call there fixes
every run path at once.

**No routing gap here**, which was worth confirming rather than assuming:
`matlab_run_watch` pushes through `notify.push_message` (JSON-RPC) while
`api/run` binds `ws_hub.push_message` at import, but `ws_hub.push_message` delegates
to the JSON-RPC one when the extension host is driving. The two converge.
(Contrast `gui-notification-routing.md` §"A third source", where they do not.)

### The UX change this forces

A MATLAB node used to flick to green almost instantly. It now sits on
"⏳ Running in MATLAB…" for the real duration, which is correct and will feel
slower. Because a node can now genuinely wait, it has a **✕ stop waiting**
control — which does *not* stop MATLAB (nothing here can reach into that
terminal); it stops the GUI waiting, for when MATLAB was closed or
interrupted and will never report back.

---

## 6. Diagnostics

**SciStack: Show MATLAB Run State** prints, per tracked run: run_id, label,
database, marker directory, whether each marker exists, MATLAB's PID,
seconds since dispatch, and the last lock probe. "Why is this node still
spinning?" has no other answer — the run is in another process, behind a
terminal nothing can query.

`scistack.log` carries the same transitions: tracking started, `.started` seen
with the PID, the verdict and why.

Stale markers (a MATLAB killed mid-run leaves its `.started` behind) are
swept at server startup, older than a week.

---

## 7. Deliberately not done

**`external_db_access` is still not reused for terminal runs.** It marks the
database explicitly owned and refuses acquisition outright; paired with an
end signal MATLAB can skip, a missed end would lock the GUI out of its own
database until restart. Leg B has no such failure mode — a dead PID is
self-evident — which is why the backoff hint only shortens a wait.

**No heartbeat.** MATLAB's `for_each` has a per-combination progress loop
(`+scifor/for_each.m`) that could touch the marker, giving per-iteration
liveness. Not needed: the run holds the DuckDB lock from
`configure_database` to `close_database`, so leg B already answers "still
going" without touching the lowest MATLAB layer. Revisit if runs that
legitimately release the lock mid-way turn out to matter.

---

## A run that saved nothing is a failure (2026-10-01)

`verdict=done` means the script finished without an uncaught error. A failed
**save** was not one: `foreach._save_results` caught each output's batch-insert
error, logged ERROR, and returned normally. On 2026-10-01 a run computed 420
`GaitRiteSymmetry` results, saved 0 (the table had no `A_Idx_GR` column), and
was reported `done`.

Now `_save_results` runs its writes (data, generates_file records, the
provenance graph, the function source) in ONE transaction. When any of them
fails it raises `scidb.OutputSaveError` inside that transaction, so nothing
from the call is kept: not even the outputs that saved before the failure
(decision D-2026-11-01-2). Outputs after the first failure are not attempted.
The error names the failed output (or "provenance graph not recorded"), how
many records were lost, and the cause. Nothing on either path catches it:
- **Python:** `for_each` → `_for_each_save_resolved` → `_save_results`;
- **MATLAB:** `+scidb/for_each.m` calls `bridge.for_each_save` outside any
  `try`. The Python error becomes a MATLAB error, and the generated script's
  `catch` writes the failure marker with the message.

Records that `save_batch` **skips** individually (schema-incompatible results,
which log WARN "N of M record(s) SKIPPED") are not a failure: the rest of that
output saved. With an EachOf (several Parameter values), a failed save stops
the remaining alternatives.

scistack.log: `[batch_save] <fn>: rolled back — nothing from this call was saved
(N record(s) discarded); the run fails: ...`. A clean save logs
`[batch_save] <fn>: committed N record(s) + graph in one transaction`.
Tests: `scidb/tests/test_output_save_error.py`,
`scidb/tests/test_save_provenance_failure.py`.

---

## A run whose iterations failed is a failure (2026-10-20)

`scifor.for_each` never throws when an iteration fails. It logs the failure
and moves on. On 2026-10-20 `load_cbrace` finished with `completed=0, failed=1`
(the user's function raised "Control data does not have data here"), and the
run was reported `verdict=done`. The Python Run already fails in this case:
`api/run.py` sets `success = False` when `combo_totals["failed"] > 0`.

MATLAB now follows the same rule:
- `+scifor/for_each.m` calls an optional `'_summary_fn'` once with its
  end-of-loop counts (`fn_name, completed, failed, no_data, total,
  first_reason`). NoData combos aren't counted as failures.
- `+scidb/for_each.m` passes
  `@(s) scidb.internal.iteration_tally('add', s)` as that function.
- The generated script (only when it has a `run_id`) calls
  `scidb.internal.iteration_tally('reset')` as the first line inside its
  `try`. After the last `for_each` / `pipe.run_*` it reads `'get'` and raises
  `SciStack:iterationsFailed` with the tally's message. The `catch` then
  closes the database and writes the failure marker. Records from the
  iterations that succeeded stay saved.

Scripts generated without a `run_id` (preview, copy to clipboard) don't
raise. Python's `for_each` doesn't raise either.

Tests: `scistack-gui/tests/test_matlab_run_markers.py::test_failed_iterations_fail_the_run`,
`scimatlab/tests/matlab/scidb/TestIterationTally.m`.

## 8. The first open races the GUI (2026-12-08)

`scistack-debug.log`, run `fozibydo` (`loadDelsysEMGOneFile`). MATLAB
logs into the same file, so the two sides line up:

| time | MATLAB | GUI |
|---|---|---|
| 11:28:50.5 | writes `.started` (top of script) | |
| ..11:29:12 | `pyenv_preamble` **21.8 s**; database untouched | probe: free, every second |
| 11:29:11.3 | still loading | free for `IDLE_GRACE_S` after `.started` -> "stopped without reporting"; `run_done` + `dag_updated` |
| 11:29:14.1-14.9 | | the refresh burst holds the file read-write |
| 11:29:14.6 | `configure_database` -> "being used by another process" | |

It is **systematic for a cold MATLAB**, not a one-off: the first run after
every MATLAB start loads Python in over 20 s and tripped it again at 11:55
(new PID 78816: "unknown" at +20.3 s, the GUI's refresh held the file
11:55:38.1-41.8 inside a 3.7 s `get_pipeline`, MATLAB's open at 41.3 was
refused). A re-run in the same session "worked" only because Python was
already loaded (pyenv 3-4 s, open ~5 s after `.started`), so the 20 s rule
never fired.

Four things lined up, each fixed where it lives:

1. **`.started` precedes the pyenv preamble** (on purpose: it separates
   "never launched" from "died in setup"), so "free since `.started`" is
   not "stopped". The watcher now sets `TrackedRun.opened` the first time a
   live process holds the database after `.started`; until then `classify`
   waits on `STARTUP_GRACE_S` and reports "never seen holding the database"
   if it runs out — or "process is gone" after `IDLE_GRACE_S` if MATLAB's
   PID died. No new marker: the probe already knew.
2. **A first open made one attempt.** `sciduckdb.connect_file(...,
   lock_wait_s=)` retries a lock conflict every 0.25 s, logging each
   attempt with the holder. `DuckConnection.__init__` (MATLAB's
   `configure_database`, GUI startup) waits `OPEN_LOCK_WAIT_S` = 10 s — a
   GUI request burst lasts a second or two. `reopen()` and the probe keep
   one attempt: the GUI's acquire loop owns its own backoff, and the probe
   must not wait.
3. **Setup failures wrote no `.done`.** pyenv .. `configure_database` ran
   before the run's `try`. Setup now has its own `try` (generated by
   `_setup_guard_open_lines` / `_setup_guard_close_lines`) whose catch
   resets the run origin, writes a failure `.done` **without** the
   iteration tally (not yet reset — it could hold the previous run's
   failures), and rethrows.
4. **The log lied.** `DuckDB lock ACQUIRED` was written before the open, so
   MATLAB "acquired" a lock it was refused. It is now logged after the
   open; a refused open logs `DuckDB open FAILED`. The watcher's final
   line carries `started`, `opened`, `matlab_pid` and the last probe.

Lock-message parsing moved from the GUI to `sciduckdb.lock_conflict` (one
owner for MATLAB's open and the GUI's). Moving it surfaced a bug: the
holder pattern stopped at the first `.`, so `MATLAB.exe` was reported as
`MATLAB` and `python3.11` as `python3`.

Even with all four, the GUI can still hold the file for longer than 10 s
while MATLAB opens it (a slow request). That case now fails with the real
error in the GUI instead of "unknown", which is the honest outcome.

Tests: `sciduckdb/tests/test_open_lock_wait.py` (a real second process
holds the file), `scistack-gui/tests/test_matlab_run_markers.py`
(`test_a_run_still_loading_python_is_not_declared_dead`, the watch loop on
the 2026-12-08 timeline, `test_a_setup_failure_reports_itself`).
