"""Stopping a render nobody is waiting for (plan-plot-render-time Stage 4).

matplotlib lays out one figure at a time (``render.mpl._MPL_LOCK``). A
request that waits behind a slow figure, and is then replaced by a newer
request from the same panel, used to wait and render anyway: scistack-debug.log
2026-12-10, a resolve waited 372.79 s for a figure the panel had already
given up on.

A caller that can tell when its request is stale (the GUI's
``plot_service``, which knows each panel's latest request) runs the render
inside :func:`cancel_when`. The render checks at its natural points: while
waiting for the lock, and before each layout (every auto-size trial is one).
A stale request raises :class:`Superseded`, which the caller turns into a
"superseded" answer. matplotlib cannot be interrupted mid-layout, so a
layout already running finishes.

A context variable, not a parameter: the check has to reach the lock from
every entry point (render, layout_decisions, layout_report) without a new
keyword on each. Each GUI request runs on its own thread, so one request's
check never applies to another's.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Callable, Iterator

from scistacklog import Log

LAYER = "scistackplot"

#: Returns why this render is no longer wanted, or None to go on.
_CHECK: ContextVar[Callable[[], str | None] | None] = ContextVar("scistackplot_cancel", default=None)


class Superseded(BaseException):
    """The request this render serves was replaced by a newer one.

    A ``BaseException``, like ``asyncio.CancelledError`` and for the same
    reason: the preview path has broad ``except Exception`` handlers that
    keep a preview alive over a failed decision (``plot_service._render_preview``),
    and a cancel must pass through them to the caller that asked for it."""


@contextmanager
def cancel_when(check: Callable[[], str | None]) -> Iterator[None]:
    """Run the body with ``check`` asked at each cancel point."""
    token = _CHECK.set(check)
    try:
        yield
    finally:
        _CHECK.reset(token)


def check_cancelled(where: str) -> None:
    """Raise :class:`Superseded` if the current request is no longer wanted."""
    check = _CHECK.get()
    if check is None:
        return
    why = check()
    if why:
        Log.info("[cancel] %s stopped: %s", where, why, layer=LAYER)
        raise Superseded(why)
