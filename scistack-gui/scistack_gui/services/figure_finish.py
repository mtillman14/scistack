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
from dataclasses import dataclass
from typing import Any, Callable

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Finish:
    """The project's hooks for one figure: call it on the drawn figure (the
    "after" hooks); ``rc`` is what the "before" hooks set."""

    run: Callable
    rc: dict[str, Any]

    def __call__(self, fig, resolved):
        return self.run(fig, resolved)


def finisher(spec, *, purpose: str, path: str | None = None) -> Finish | None:
    """The project's hooks for ``spec``, or None when nothing finishes it (no
    project hooks, or the figure turned them off).

    Raises ``scidb.FigureHookError`` when a configured hook cannot be found:
    the panel shows it, rather than a figure silently missing its branding.
    """
    from scidb import FigureInfo, figure_hook_settings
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
    return Finish(run, figure_hook_settings(hooks))


def preview_size(spec, preview: dict | None) -> tuple[float | None, float | None, str]:
    """``(width_in, height_in, mode)`` to draw the preview at: the pane's size
    in pane mode (1 pt = 1 px, ``plot_service.PREVIEW_PX_PER_IN``), else the
    spec's own."""
    from scistack_gui.services.plot_service import PREVIEW_PX_PER_IN

    preview = preview or {}
    if preview.get("mode") == "pane" and preview.get("width_px") and preview.get("height_px"):
        return (
            float(preview["width_px"]) / PREVIEW_PX_PER_IN,
            float(preview["height_px"]) / PREVIEW_PX_PER_IN,
            "pane",
        )
    return None, None, "export"


def preview_fields(figure, preview: dict | None, finish: Finish) -> dict[str, Any]:
    """The preview of a built-in figure the project's hooks finish: ``{"figure":
    None, "custom_preview": <payload>}``, an image of the file Save writes. Not
    converted to an interactive figure: the conversion can substitute fonts,
    and the fonts are what the hooks are for."""
    from scistackplot import custom_preview

    width_in, height_in, mode = preview_size(figure.spec, preview)
    payload = custom_preview(figure, width_in=width_in, height_in=height_in, finish=finish,
                             rc=finish.rc, interactive=False)
    style = figure.spec.style
    payload["meta"] = {
        "preview": {
            "mode": mode,
            "width_in": round(width_in if width_in else style.width, 2),
            "height_in": round(height_in if height_in else style.height, 2),
        },
    }
    payload["meta"]["finished_by_hooks"] = True
    return {"figure": None, "custom_preview": payload}
