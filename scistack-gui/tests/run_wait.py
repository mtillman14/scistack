"""THE way a GUI test waits for its background runs to finish.

Waits on run_service's own registry (``_active_runs``), which a run joins
before its thread starts, AND on the run threads themselves
(``run_service.RUN_THREAD_PREFIX``). The registry alone is not enough: a run
leaves it BEFORE it pushes ``run_done`` (the pop is its claim to report), so
a test that read its messages the moment the registry emptied could find no
``run_done`` yet. Seen in CI on 2026-12-13
(``test_run_done_names_the_stored_run``: "expected 1, got 0").

The copies this replaced gave up silently after 2-10 s and let the test go on
to assert on a run that had not happened yet. On a slow CI runner (3.13,
2026-12-08) that showed up as "for_each was never called" / ``0 == 1``. A
run that outlives the timeout now fails here and says which run it was.
"""

import logging
import threading
import time

logger = logging.getLogger(__name__)


def wait_for_runs(timeout: float = 60.0) -> None:
    from scistack_gui.services import run_service

    start = time.monotonic()
    deadline = start + timeout
    while True:
        with run_service._active_runs_lock:
            busy = {
                rid: getattr(entry.get("thread"), "name", None)
                for rid, entry in run_service._active_runs.items()
            }
        # A run that has left the registry but whose thread is still alive is
        # between its pop and its run_done / dag_updated.
        for thread in threading.enumerate():
            if thread.name.startswith(run_service.RUN_THREAD_PREFIX) and thread.is_alive():
                busy.setdefault(thread.name[len(run_service.RUN_THREAD_PREFIX):], thread.name)
        if not busy:
            waited = time.monotonic() - start
            if waited > 2.0:
                logger.warning("GUI runs took %.1fs to finish", waited)
            return
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"GUI runs still active after {timeout:.0f}s: {busy}"
            )
        time.sleep(0.05)
