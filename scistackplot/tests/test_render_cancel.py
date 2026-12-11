"""A render waiting for matplotlib stops when its request is replaced
(plan-plot-render-time Stage 4).

scistack-debug.log 2026-12-10: a resolve waited 372.79 s behind a slow
figure, then laid out a figure nobody was still waiting for, and the wait
was only logged when it ended. Now the wait is logged when it starts
(naming what holds matplotlib), and a request whose ``render.cancel`` check
says it is stale raises ``Superseded`` while it waits.
"""

from __future__ import annotations

import logging
import threading
import time

import pytest

pytest.importorskip("matplotlib")

from scistackplot.render import mpl  # noqa: E402
from scistackplot.render.cancel import Superseded, cancel_when, check_cancelled  # noqa: E402


def _hold_matplotlib(release: threading.Event, holding: threading.Event) -> threading.Thread:
    def hold() -> None:
        with mpl._one_figure_at_a_time("slow figure"):
            holding.set()
            release.wait(10)

    thread = threading.Thread(target=hold, daemon=True)
    thread.start()
    assert holding.wait(5)
    return thread


def test_without_a_check_nothing_is_cancelled():
    check_cancelled("anything")  # no cancel_when: never raises


def test_a_stale_request_stops_while_waiting_and_the_wait_is_logged_when_it_starts(caplog):
    release, holding = threading.Event(), threading.Event()
    holder = _hold_matplotlib(release, holding)
    stale = threading.Event()
    outcome: dict = {}

    def waiter() -> None:
        with cancel_when(lambda: "a newer request" if stale.is_set() else None):
            try:
                with mpl._one_figure_at_a_time("queued figure"):
                    outcome["ran"] = True
            except Superseded as exc:
                outcome["superseded"] = str(exc)

    with caplog.at_level(logging.INFO):
        thread = threading.Thread(target=waiter, daemon=True)
        thread.start()
        time.sleep(0.3)
        stale.set()
        thread.join(5)
        release.set()
        holder.join(5)

    assert outcome == {"superseded": "a newer request"}
    text = caplog.text
    assert "queued figure waits for matplotlib: slow figure has laid out for" in text
    assert "[cancel] queued figure (waiting for matplotlib) stopped: a newer request" in text


def test_a_wanted_request_waits_and_then_runs():
    release, holding = threading.Event(), threading.Event()
    holder = _hold_matplotlib(release, holding)
    outcome: dict = {}

    def waiter() -> None:
        with cancel_when(lambda: None):
            with mpl._one_figure_at_a_time("queued figure"):
                outcome["ran"] = True

    thread = threading.Thread(target=waiter, daemon=True)
    thread.start()
    time.sleep(0.2)
    assert not outcome, "it waits while the slow figure holds matplotlib"
    release.set()
    thread.join(5)
    holder.join(5)
    assert outcome == {"ran": True}
    assert mpl._HOLDER is None, "the holder is cleared when the lock is released"


def test_a_stale_request_stops_before_its_next_layout():
    with cancel_when(lambda: "a newer request"):
        with pytest.raises(Superseded):
            with mpl._one_figure_at_a_time("layout_report"):
                pass
    assert mpl._MPL_LOCK.acquire(blocking=False), "a stop never leaves the lock held"
    mpl._MPL_LOCK.release()
