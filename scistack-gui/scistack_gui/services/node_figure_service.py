"""Plot Studio as the viewer of a canvas ``plot_`` node.

The function's code and its node decide everything about the figure: Plot
Studio only shows it, one figure at a time. The node is compiled by the same
code a pipeline run uses (``execution_service.compile_node``) and drawn by
``scidb.preview_figure``, so what is shown is what Run writes, and nothing is
recorded. ``.claude/plan-custom-plot-fidelity.md``, docs/claude/custom-plot-kinds.md.
"""

from __future__ import annotations

import base64
import logging
import shutil
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

#: Image files a browser shows, for a function that saves its own file.
_IMAGE_MIME = {
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".svg": "image/svg+xml", ".gif": "image/gif", ".webp": "image/webp",
}


def describe(node_id: str, function: str, fn: Any) -> dict:
    """What the viewer needs before the first draw: the node, its function and
    where its code is. Nothing is loaded."""
    from scistack_gui.services.pipeline_service import get_function_source

    source = get_function_source(function)
    return {
        "node_id": node_id,
        "function": function,
        "file": source.get("file"),
        "line": source.get("line"),
        "hooks": _hook_names(fn),
    }


def _hook_names(fn: Any) -> list[str]:
    """The project's figure hooks that will run on this function's figures."""
    from scidb import FigureHookError, opted_out_of_figure_hooks, resolve_figure_hooks

    if opted_out_of_figure_hooks(fn):
        return []
    try:
        return [h.function for h in resolve_figure_hooks()]
    except FigureHookError:  # the draw itself says which hook and why
        return []


def draw(db, node_id: str, *, figure_index: int = 0) -> dict:
    """One figure of the node as an image, and the list of all of them."""
    return _with_figure(db, node_id, figure_index, _payload, "plot_node_figure")


def save(db, node_id: str, path: str, *, figure_index: int = 0) -> dict:
    """Write one figure to *path*, as a run would write it. The run's own file
    and records are left alone."""
    from scidb import save_figure

    target = Path(path)

    def write(figure: Any) -> dict:
        if isinstance(figure, Path):
            if figure.suffix.lower() != target.suffix.lower():
                raise ValueError(
                    f"The function saves its own {figure.suffix} file, so it can only be "
                    f"saved as {figure.suffix} here."
                )
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(figure, target)
        else:
            save_figure(figure, target)
        return {"path": str(target)}

    return _with_figure(db, node_id, figure_index, write, "plot_node_save")


def _with_figure(db, node_id: str, index: int, show: Callable[[Any], dict], label: str) -> dict:
    from scidb import preview_figure
    from scidb.run.pipeline import Pipeline
    from scifor.failures import run_failure, stopped_run_of

    from scistack_gui.domain.visibility import Visibility
    from scistack_gui.runtime.db import db_connection
    from scistack_gui.services import key_scope_service
    from scistack_gui.services.custom_plot_service import drawable_function
    from scistack_gui.services.execution_service import compile_node, no_targets_message
    from scistack_gui.services.run_service import enter_project_root
    from scistack_gui.stores.pipeline_store import resolve_node_redirect

    with db_connection(label, needed=True):
        node_id = resolve_node_redirect(db, node_id)  # re-keyed while the viewer was open
        function, fn = drawable_function(db, node_id)
        enter_project_root()  # as a run does: user code may open relative paths
        try:
            with key_scope_service.node_scope(db, node_id):
                pipe = Pipeline(f"figure of {function}", db=db)
                compile_node(
                    db, pipe, node_id, function, fn,
                    route="plot studio", vis=Visibility.load(db), claim=False,
                )
                if not pipe.steps:
                    return _failed(no_targets_message(db, function, node_id))
                preview = preview_figure(pipe.steps, show=show, index=index)
        except Exception as exc:
            logger.info("[plot] node %s (%s) did not draw", node_id, function, exc_info=True)
            # Which frames are the user's is scifor's to say (its frame_origin).
            stopped = stopped_run_of(exc)
            failure = stopped.failure if stopped else run_failure(exc, fn_name=function)
            if failure.user_frame is None:
                return _failed(failure.reason)
            trace = "".join(
                f'  File "{f.file}", line {f.line}, in {f.function}\n    {f.code}\n' for f in failure.frames
            )
            return _failed(f"{function} raised {failure.reason}", trace + failure.reason)

    if not preview.figures:
        return _failed(f"{function} has no data to draw. Check its inputs and locations on the canvas.")
    reply = {
        "ok": True, "error": None, "traceback": None,
        "figure_labels": preview.labels, "figure_index": preview.index,
        "figure": preview.figures[preview.index],
        "result": preview.result, "seconds": round(preview.seconds, 3),
    }
    if preview.result is None:
        reply.update(ok=False, error=f"Nothing was drawn for {preview.labels[preview.index]}: {preview.skipped or 'no data here'}.")
    return reply


def _failed(error: str, trace: str | None = None) -> dict:
    return {"ok": False, "error": error, "traceback": trace, "figure_labels": [],
            "figure_index": 0, "figure": None, "result": None, "seconds": 0.0}


def _payload(figure: Any) -> dict:
    """What the panel shows: the figure at its own size, with the colours and
    fonts the file gets; or the image the function saved itself."""
    from scistackplot import figure_payload

    if not isinstance(figure, Path):
        return figure_payload(figure)
    mime = _IMAGE_MIME.get(figure.suffix.lower())
    if mime is None:
        raise ValueError(
            f"The function saved its own {figure.suffix or 'file'}, which cannot be shown here. "
            f"Return the figure instead of saving it."
        )
    return {"kind": "image", "mime": mime, "data": base64.b64encode(figure.read_bytes()).decode("ascii")}
