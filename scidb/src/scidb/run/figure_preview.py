"""One figure of a ``plot_`` step, drawn the way a run draws it and handed
back instead of saved.

Plot Studio shows a canvas ``plot_`` node through :func:`preview_figure`. It
replays the step's own ``for_each`` call, so loading, glue, filters, EachOf,
variants, ``context`` and the project's figure hooks are the run's, not a second
implementation of them. A :class:`FigureRequest` on the call's context changes
two things:

* prepare lists every figure the call would draw and keeps only the chosen
  one (:meth:`FigureRequest.choose`);
* the plot wrapper hands the finished figure to ``show`` rather than writing
  it (``foreach_load._make_plot_wrapper``).

Nothing is recorded, stamped or written to the journal, and the function is
given a scratch path, so one that saves its own file does not touch the real one.

Cost: every alternative's inputs are loaded for each preview, because the list
of figures comes from the loaded records. The timing is logged.
"""

from __future__ import annotations

import inspect
import shutil
import tempfile
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import scifor as _scifor

from scidb.model.log import Log


@dataclass
class FigureRequest:
    """Which figure to draw, what to do with it, and what was found. One
    request spans every call of a node (its targets, and their EachOf
    alternatives)."""

    index: int
    #: Called once, under the figure's settings, with the finished figure, or
    #: the ``Path`` of the file when the function saved it itself.
    show: Callable[[Any], Any]
    figures: list[dict] = field(default_factory=list)
    scratch: Path | None = None
    drawn: bool = False
    result: Any = None
    #: Why the chosen figure did not draw when nothing raised (no data there).
    skipped: str | None = None

    def choose(self, combos: list[dict], inputs: dict, bindings: Any) -> list[dict]:
        """List *combos* as figures; return the chosen one, or nothing."""
        from scidb.model.input_spec import type_name
        from scidb.run.foreach_prepare import _input_path_label, _pathoutput_placeholders

        placeholders, path_outputs = _pathoutput_placeholders(inputs, set())
        labels = {p: label for p, spec in inputs.items() if (label := _input_path_label(spec))}
        variables = {p: name for p, spec in inputs.items() if (name := type_name(spec))}
        chosen = []
        for combo in combos:
            params, _conflicts = bindings.branch_params_for(bindings.for_combo(combo))
            location = {k: str(v) for k, v in combo.items() if not k.startswith("__")}
            if len(self.figures) == self.index:
                chosen = [combo]
            self.figures.append({
                "location": {k: v for k, v in location.items() if k not in placeholders or k in _scifor.get_schema()},
                "inputs": dict(labels),
                "variables": dict(variables),
                "variant": {k: str(v) for k, v in params.items()},
                "path": next((str(po.resolve(combo)) for po in path_outputs if not po.has_column_token), None),
            })
        return chosen

    def scratch_path(self, path: Any) -> str:
        """The real path's file name, in a folder that is thrown away."""
        return str(self.scratch / Path(str(path)).name)

    def take(self, figure: Any) -> None:
        if self.drawn:
            # for_columns: the one location draws a figure per column.
            Log.info("[figure-preview] another figure of the same location was not shown")
            return
        self.result = self.show(figure)
        self.drawn = True

    def note_progress(self, info: dict) -> None:
        failure = info.get("failure") or {}
        if info.get("event") == "combo_skip" and not self.drawn:
            self.skipped = str(failure.get("reason") or failure.get("message") or "no data here")


@dataclass
class FigurePreview:
    """What :func:`preview_figure` found and drew."""

    #: Every figure the step draws, in run order: ``location``, ``inputs``
    #: (variable names and values), ``variant`` (upstream settings), ``path``.
    figures: list[dict]
    index: int
    #: What ``show`` returned; None when nothing was drawn (``skipped`` says why).
    result: Any
    skipped: str | None
    seconds: float

    @property
    def labels(self) -> list[str]:
        """One label per figure: its location, then whatever else differs
        between the figures (variable, value, upstream setting)."""
        def varying(part: str) -> list[str]:
            keys = dict.fromkeys(k for f in self.figures for k in f[part])
            return [k for k in keys if len({f[part].get(k) for f in self.figures}) > 1]

        keep = [("location", dict.fromkeys(k for f in self.figures for k in f["location"])),
                ("inputs", varying("inputs")), ("variant", varying("variant"))]
        return [
            ", ".join(f"{k}={f[part][k]}" for part, keys in keep for k in keys if k in f[part])
            for f in self.figures
        ]


def _with_output_path(fn: Any, inputs: dict) -> dict:
    """*inputs* with a path for the function's one unfilled parameter when the
    step names none yet, so a node can be looked at before it is finished.
    Running it still needs one (``_endpoint_policy`` says so)."""
    if any(isinstance(v, _scifor.PathOutput) for v in inputs.values()):
        return inputs
    from scidb.model.figure_identity import default_output_name

    known = {*inputs, *_scifor.get_schema(), "context"}
    free = [
        p.name for p in inspect.signature(fn).parameters.values()
        if p.name not in known and p.default is p.empty and p.kind in (p.POSITIONAL_OR_KEYWORD, p.KEYWORD_ONLY)
    ]
    if len(free) != 1:
        return inputs
    Log.info("[figure-preview] %s has no output path yet; previewing without one", fn.__name__)
    return {**inputs, free[0]: _scifor.PathOutput("preview_{variant}.png", name=default_output_name(fn.__name__))}


def preview_figure(steps: Sequence[Any], *, show: Callable[[Any], Any], index: int = 0) -> FigurePreview:
    """Draw figure *index* of *steps* (``Pipeline.steps``: one node's calls).

    An *index* past the end draws the last figure (the node was rewired since
    the list was shown). The function's own exception is raised unchanged."""
    from scifor import LoopHooks

    from scidb.run.foreach import _run_for_each
    from scidb.run.foreach_call import ForEachCall

    started = time.perf_counter()

    def attempt(at: int) -> FigureRequest:
        request = FigureRequest(at, show)
        request.scratch = Path(tempfile.mkdtemp(prefix="scistack_figure_"))
        try:
            for spec in steps:
                options = {
                    **spec.options,
                    "save": False, "dry_run": False, "skip_computed": False, "introspect": False,
                    "on_error": "stop", "pipeline": None, "step": None,
                    "hooks": LoopHooks(progress_fn=request.note_progress),
                }
                call = ForEachCall.from_options(
                    spec.fn, _with_output_path(spec.fn, spec.inputs), spec.outputs, spec.metadata_iterables, **options
                )
                with Log.run(spec.name, write=False):
                    _run_for_each(call.with_context(preview=request))
        finally:
            shutil.rmtree(request.scratch, ignore_errors=True)
        return request

    request = attempt(max(0, index))
    if request.figures and index >= len(request.figures):
        request = attempt(len(request.figures) - 1)
    seconds = time.perf_counter() - started
    preview = FigurePreview(request.figures, request.index, request.result,
                            None if request.drawn else request.skipped, seconds)
    Log.info(
        "[figure-preview] %s: figure %d of %d (%s) in %.3fs%s",
        steps[0].name if steps else "(no step)", request.index + 1, len(request.figures),
        preview.labels[request.index] if request.figures else "none", seconds,
        "" if request.drawn else f"; not drawn: {request.skipped or 'no figure there'}",
    )
    return preview
