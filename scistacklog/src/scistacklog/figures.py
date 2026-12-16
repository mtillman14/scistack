"""The project's figure style while one figure is drawn, and the one lock on
matplotlib's global state.

``matplotlib.rcParams`` is process-wide. Two layers open ``rc_context`` on it:
scidb (a ``plot_`` step, drawn with the project's "before" figure hooks) and
scistackplot (its own renderer). Neither may import the other, and both
depend on this package, so the two things they must agree on live here:

* :data:`FIGURE_LOCK`: one figure at a time. ``rc_context`` saves on entry and
  restores on exit, so two overlapping ones leave the wrong settings behind.
* :func:`figure_style`: the settings the "before" hooks chose
  (``scidb.figure_hooks.before_settings``), for scistackplot to lay under what
  the user pinned in Plot Studio (``scistackplot.text.paper`` and
  ``textsize``). Passed this way, not as an argument, so a saved plot's
  generated function (``scistackplot.render``) follows it unchanged.

matplotlib is imported only when there is a style to apply.
"""

from __future__ import annotations

import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

#: Held while a figure is drawn under changed rcParams. Re-entrant: a
#: ``plot_`` function may itself call ``scistackplot.render``.
FIGURE_LOCK = threading.RLock()

_STYLE: "ContextVar[Mapping[str, Any]]" = ContextVar("scistack_figure_style", default={})


def figure_style() -> "dict[str, Any]":
    """The rcParams the project's "before" hooks set for the figure being
    drawn; empty outside :func:`figure_session`."""
    return dict(_STYLE.get())


@contextmanager
def figure_session(style: "Mapping[str, Any] | None") -> "Iterator[None]":
    """Draw, finish and save one figure under ``style``. Afterwards
    ``rcParams`` is as it was. Without a style this does nothing."""
    if not style:
        yield
        return
    import matplotlib.pyplot as plt

    with FIGURE_LOCK, plt.rc_context(dict(style)):
        token = _STYLE.set(dict(style))
        try:
            yield
        finally:
            _STYLE.reset(token)
