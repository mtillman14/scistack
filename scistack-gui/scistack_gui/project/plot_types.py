"""The project's ``plot_`` functions that need ``ax``: THE rule for which
ones Plot Studio does not draw.

They used to be "plot types", called once per panel. Retired 2026-12-15 (user
decision, docs/claude/custom-plot-kinds.md): a ``plot_`` function makes its own
figure, returns it, and goes on the canvas. One whose ``ax`` has a default can
still do that, so only a REQUIRED ``ax`` counts.
"""

from __future__ import annotations

import inspect
from typing import Any


def needs_ax(fn: Any) -> bool:
    """Whether calling ``fn`` needs an axes to be handed in."""
    try:
        ax = inspect.signature(fn).parameters.get("ax")
    except (TypeError, ValueError):  # no signature (a builtin)
        return False
    return ax is not None and ax.default is inspect.Parameter.empty


def ax_plot_functions() -> list[str]:
    """The discovered ``plot_`` functions that need ``ax``."""
    from scidb import function_role

    from scistack_gui.project import registry

    return sorted(
        name for name, fn in dict(registry._functions).items()
        if function_role(name) == "plot" and needs_ax(fn)
    )
