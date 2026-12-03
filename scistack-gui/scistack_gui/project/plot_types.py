"""The project's plot types, read off the function registry.

A plot type is a discovered ``plot_`` function that takes ``ax``
(``scistackplot.export.custom.CustomSignature.is_plot_type``, the one rule).
This module only lists them for the GUI: the Chart grid, presets, saved
plots and the sidebar (which leaves them out: a plot type is not a pipeline
step). ``.claude/plan-plot-types-first-class.md``.

Names are the registry's (``scifor.project.names``): ``plot_x`` for the
project's own code, ``lib.plot_x`` for a library's.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

#: ``(name, id(fn)) -> hash``: a function's code hash, until the registry
#: replaces the function object (a refresh re-imports changed code).
_HASHES: dict[tuple[str, int], str | None] = {}


def _registered() -> dict:
    from scistack_gui.project import registry

    return dict(registry._functions)


def is_plot_type(name: str, fn) -> bool:
    """Whether ``fn`` (registered as ``name``) is a plot type."""
    from scistackplot import inspect_function

    if not name.rsplit(".", 1)[-1].startswith("plot_"):
        return False
    try:
        return inspect_function(fn, name=name).is_plot_type
    except (TypeError, ValueError):  # no signature (a builtin)
        return False


def plot_type_functions() -> dict:
    """``{name: function}`` for every discovered plot type."""
    return {name: fn for name, fn in _registered().items() if is_plot_type(name, fn)}


def plot_type_signatures() -> list:
    """Every plot type's ``CustomSignature``, by name. What the Chart grid
    lists (``capabilities(plot_types=)``)."""
    from scistackplot import inspect_function

    signatures = [
        inspect_function(fn, name=name) for name, fn in sorted(plot_type_functions().items())
    ]
    logger.debug("[plot-kinds] %d plot type(s): %s", len(signatures), [s.function for s in signatures])
    return signatures


def plot_type_hash(name: str, fn) -> str | None:
    """The code hash of a plot type, as a run would record it."""
    key = (name, id(fn))
    if key not in _HASHES:
        try:
            from scicanonicalhash import compute_function_hash

            _HASHES[key] = compute_function_hash(fn)
        except Exception as exc:  # unreadable source: no hash, no note
            logger.info("[plot-kinds] %s: no code hash (%s)", name, exc)
            _HASHES[key] = None
    return _HASHES[key]


def plot_type_hashes() -> dict[str, str | None]:
    """``{name: code hash}`` for every plot type (saved plots compare it)."""
    return {name: plot_type_hash(name, fn) for name, fn in plot_type_functions().items()}


def find(name: str):
    """``(registered name, function, note)`` for the plot type ``name``, found
    by ``scistackplot.find_plot_type``; ``(None, None, note)`` when missing."""
    from scistackplot import find_plot_type

    functions = plot_type_functions()
    found, note = find_plot_type(name, functions)
    return found, (functions[found] if found else None), note
