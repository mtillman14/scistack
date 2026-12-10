"""Plot Studio's side of figure hooks: which figures they finish, and the
preview of a finished figure.

``scidb.figure_hooks`` calls the hooks; scistackplot takes them as a
``finish(fig, resolved)`` callback (``write_figure``, ``custom.preview_payload``)
and never reads a project. This module builds that callback for one spec,
so a preview and a Save of the same figure are finished by the same call.

While a figure is finished by hooks its preview is the exact file
(user, 2026-12-02): the matplotlib figure, finished, then shown as an image.
``.claude/plan-plot-types-first-class.md`` (stage 6).
"""

from __future__ import annotations

import logging
from typing import Any, Callable

logger = logging.getLogger(__name__)


def finisher(spec, *, purpose: str, path: str | None = None) -> Callable | None:
    """``finish(fig, resolved) -> fig`` for ``spec``, or None when nothing
    finishes it (no project hooks, or the figure turned them off).

    Raises ``scidb.FigureHookError`` when a configured hook cannot be found:
    the panel shows it, rather than a figure silently missing its branding.
    """
    from scidb import FigureInfo
    from scidb import finish_figure as finish

    from scistack_gui.project.figure_hooks import resolved_hooks
    from scistack_gui.project.registry import get_project_root

    if not getattr(spec, "hooks", True):
        logger.debug("[figure-hooks] %s: turned off for this figure", spec.display_name())
        return None
    hooks = resolved_hooks()
    if not hooks:
        return None
    root = get_project_root()
    from scistackplot import compile_spec

    custom = compile_spec(spec).custom
    drawn_by = custom.function if custom is not None else " + ".join(str(layer.kind) for layer in spec.layers)

    def run(fig, resolved):
        info = FigureInfo(
            drawn_by=drawn_by,
            variables=spec.plotted_variables(),
            figure_key=dict(getattr(resolved, "figure_key", {}) or {}),
            path=path,
            purpose=purpose,
            project_root=str(root) if root else None,
        )
        return finish(fig, info, hooks=hooks)

    logger.info(
        "[figure-hooks] %s (%s): finished by %s",
        drawn_by, purpose, [h.function for h in hooks],
    )
    return run


def preview_fields(figure, preview: dict | None, finish: Callable) -> dict[str, Any]:
    """The preview of a figure the hooks finish: ``{"figure": None,
    "custom_preview": <image payload>}``, the same fields a plot type's
    preview has, so the panel draws it the same way."""
    from scistackplot import custom_preview

    from scistack_gui.services.custom_plot_service import _preview_size

    width_in, height_in, mode = _preview_size(figure.spec, preview)
    payload = custom_preview(figure, width_in=width_in, height_in=height_in, finish=finish)
    style = figure.spec.style
    payload["meta"] = {
        "preview": {
            "mode": mode,
            "width_in": round(width_in if width_in else style.width, 2),
            "height_in": round(height_in if height_in else style.height, 2),
        },
        "finished_by_hooks": True,
    }
    return {"figure": None, "custom_preview": payload}
