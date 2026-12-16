"""Figure hooks: running the project's ``[[figure_hooks]]`` on a finished figure.

A figure hook is an ordinary function whose first parameter is ``fig``. It
runs on every finished figure, before the figure is shown or saved: built-in
kinds, user plot types and hand-written ``plot_`` endpoints alike, in Plot
Studio, in a pipeline run and in a script
(``.claude/plan-plot-types-first-class.md``)::

    def apply_branding(fig, context=None, footer: str = "ACME Lab"):
        fig.text(0.99, 0.01, footer, ha="right", fontsize=6)

* It edits ``fig`` in place (returns None) or returns the figure to use instead.
* ``context`` (optional) is a :class:`FigureInfo`: what was drawn, for which
  location, where it is going.
* Every other parameter with a default is an option, set in the config entry.
* While it runs, ``fig`` is pyplot's current figure, so code written with
  ``plt.gcf()`` / ``plt.tight_layout()`` acts on it.

**Two phases** (since 2026-12-15). The default hook runs on the finished
figure. One with ``when = "before"`` takes no ``fig``: it sets
``plt.rcParams`` (fonts, colours, sizes), and :func:`before_settings` returns
what it set. Every path draws inside ``scistacklog.figures.figure_session`` of
those settings, so a preview, a Save and a pipeline run agree, and nothing
leaks into the next figure.

THIS module owns calling them. Which hooks run is the project config's
(``scifor.project.figure_hooks``); showing their options as controls is
scistackplot's. A hook that raises fails the figure, naming the hook: a file
saved without its branding that looks finished is the silent-wrongness case.
"""

from __future__ import annotations

import hashlib
import importlib
import inspect
import json
import sys
import time
import typing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from scifor.project.figure_hooks import AFTER, BEFORE, PHASES
from scistacklog import Log
from scistacklog.figures import FIGURE_LOCK

LAYER = "scidb"

#: The function attribute that opts one ``plot_`` function out of the
#: project's hooks: ``plot_x.figure_hooks = False``.
OPT_OUT_ATTR = "figure_hooks"

FIG_PARAM = "fig"
CONTEXT_PARAM = "context"


class FigureHookError(RuntimeError):
    """A hook raised, returned something that is not a figure, or could not be
    found. The message names the hook; the cause is ``__cause__``."""


@dataclass
class FigureInfo:
    """What a hook is told about the figure it finishes (``context``)."""

    #: The plot type, the ``plot_`` endpoint, or the built-in kind that drew it.
    drawn_by: str = ""
    #: The variables drawn.
    variables: list[str] = field(default_factory=list)
    #: ``{param: variable}`` — which variable fed which input of a ``plot_``
    #: step (scidb resolved the edges, so it owns this). A generated plot
    #: function reads it to draw whatever variable its canvas instance is fed.
    inputs: dict[str, str] = field(default_factory=dict)
    #: This figure's location (the iterated schema keys), e.g. ``{"subject": "01"}``.
    figure_key: dict[str, Any] = field(default_factory=dict)
    #: Where the figure is being written, or None (a preview).
    path: str | None = None
    #: ``"preview"``, ``"save"``, ``"pipeline"`` or ``"script"``.
    purpose: str = "script"
    #: The project folder, or None outside a project.
    project_root: str | None = None


def is_figure_hook(fn: Any, name: str | None = None) -> bool:
    """Whether ``fn`` can be a figure hook: its first named parameter is
    ``fig``, and it is not a ``plot_`` / ``stat_`` endpoint. The GUI's
    picker and the sidebar partition use this one rule."""
    bare = (name or getattr(fn, "__name__", "") or "").rsplit(".", 1)[-1]
    if bare.startswith(("plot_", "stat_")) or not callable(fn):
        return False
    try:
        params = [
            p for p in inspect.signature(fn).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
    except (TypeError, ValueError):
        return False
    return bool(params) and params[0].name == FIG_PARAM


def is_before_hook_candidate(fn: Any, name: str | None = None) -> bool:
    """Whether the GUI offers ``fn`` as a "before" hook: its source touches
    matplotlib's settings, and it is neither a hook on ``fig`` nor an endpoint.
    Only an offer: any function can be listed with ``when = "before"``."""
    bare = (name or getattr(fn, "__name__", "") or "").rsplit(".", 1)[-1]
    if not callable(fn) or bare.startswith(("plot_", "stat_", "_")) or is_figure_hook(fn, name):
        return False
    try:
        source = inspect.getsource(fn)
    except (OSError, TypeError):
        return False
    return any(text in source for text in ("rcParams", "plt.rc(", "style.use(", "set_theme("))


# ---------------------------------------------------------------------------
# Finding the functions
# ---------------------------------------------------------------------------


#: How the program hosting scidb finds a function by its recorded name.
_HOST_LOOKUP: Callable[[str], Callable | None] | None = None


def set_figure_hook_lookup(lookup: Callable[[str], Callable | None] | None) -> None:
    """Have every reader of the project's hooks (a run, a figure's identity, a
    preview) find their functions with ``lookup`` first.

    For a program that loads the project's code itself, as the GUI does: its
    modules are not in ``sys.modules``, so :func:`_import_function` alone
    cannot see a hook written in the project's own files. Until 2026-12-15 the
    GUI passed its lookup to some calls only, so a run from the canvas failed
    on such a hook and its finished figures showed as out of date."""
    global _HOST_LOOKUP
    _HOST_LOOKUP = lookup


def _find_function(name: str) -> Callable:
    found = _HOST_LOOKUP(name) if _HOST_LOOKUP is not None else None
    return found if found is not None else _import_function(name)


def _import_function(name: str) -> Callable:
    """The function recorded as ``name`` (``scifor.project.names``), found
    without a host's lookup: by import (``lib.fn``, also when ``fn`` lives
    in a submodule of ``lib``), else among the modules already loaded (the
    project's own code, recorded by its bare name)."""
    from scifor.project.names import function_name

    if "." in name:
        module_name, _, attr = name.rpartition(".")
        try:
            module = importlib.import_module(module_name)
            fn = getattr(module, attr, None)
            if callable(fn):
                return fn
        except ImportError:
            module = None
        if module is not None and hasattr(module, "__path__"):
            import pkgutil

            for info in pkgutil.walk_packages(module.__path__, module_name + "."):
                try:
                    sub = importlib.import_module(info.name)
                except Exception:  # a submodule that does not import: not this one
                    continue
                fn = getattr(sub, attr, None)
                if callable(fn) and function_name(fn) == name:
                    return fn
    for module in list(sys.modules.values()):
        fn = getattr(module, name, None) if module is not None else None
        if callable(fn) and getattr(fn, "__module__", None) == getattr(module, "__name__", None):
            if function_name(fn) == name:
                return fn
    raise FigureHookError(
        f"The figure hook {name!r} (in scistack.toml's [[figure_hooks]]) was not found. "
        f"Check the name: a library's function is 'library.function'."
    )


@dataclass
class ResolvedHook:
    function: str
    fn: Callable
    options: dict[str, Any]
    #: ``scifor.project.figure_hooks.PHASES``.
    when: str = AFTER


def resolve_hooks(hooks=None, *, lookup: Callable[[str], Callable] | None = None) -> list[ResolvedHook]:
    """The project's hooks (or ``hooks``), each with its function.

    ``lookup`` finds a function by its recorded name; without it the host's
    (:func:`set_figure_hook_lookup`) and then an import do. String options naming a
    machine root (``{root}/...``) are expanded."""
    from scifor.project.figure_hooks import project_hooks
    from scifor.project.machine import expand_roots

    entries = project_hooks() if hooks is None else hooks
    resolved = []
    for entry in entries:
        try:
            fn = lookup(entry.function) if lookup is not None else _find_function(entry.function)
        except FigureHookError:
            raise
        except Exception as exc:
            raise FigureHookError(
                f"The figure hook {entry.function!r} could not be loaded: {exc}"
            ) from exc
        if fn is None:
            raise FigureHookError(f"The figure hook {entry.function!r} was not found.")
        if entry.when not in PHASES:
            raise FigureHookError(
                f"{entry.function} in [[figure_hooks]] has when = {entry.when!r}. "
                f"Use \"before\" (it sets plt.rcParams) or \"after\" (it edits fig)."
            )
        if entry.when == AFTER and not is_figure_hook(fn, entry.function):
            raise FigureHookError(
                f"{entry.function} is listed in [[figure_hooks]], but its first parameter "
                f"is not 'fig'. A hook is called as {entry.function}(fig, ...). If it sets "
                f"plt.rcParams instead, add when = \"before\" to its entry."
            )
        if entry.when == BEFORE and is_figure_hook(fn, entry.function) and _requires_fig(fn):
            raise FigureHookError(
                f"{entry.function} takes 'fig', so it cannot run before the figure is "
                f"drawn. Remove when = \"before\" from its [[figure_hooks]] entry."
            )
        options = {
            key: expand_roots(value) if isinstance(value, str) and "{" in value else value
            for key, value in entry.options.items()
        }
        resolved.append(ResolvedHook(entry.function, fn, options, entry.when))
    return resolved


# ---------------------------------------------------------------------------
# Running them
# ---------------------------------------------------------------------------


def _requires_fig(fn: Any) -> bool:
    return inspect.signature(fn).parameters[FIG_PARAM].default is inspect.Parameter.empty


def _call_options(hook: ResolvedHook) -> dict[str, Any]:
    """The hook's options as its function takes them: a parameter annotated
    ``Path`` gets a ``Path`` (the config can only hold text)."""
    try:
        hints = typing.get_type_hints(hook.fn)
    except Exception:  # an unresolvable annotation: pass the text
        hints = {}
    return {
        key: Path(value) if isinstance(value, str) and hints.get(key) is Path else value
        for key, value in hook.options.items()
    }


#: ``{hook identity: settings}``. A "before" hook runs once per process: it is
#: told nothing about the figure, and registering fonts again for every figure
#: grows matplotlib's font list.
_BEFORE: dict[tuple, dict[str, Any]] = {}


def _recording(written: set):
    """``RcParams`` noting each key set on it. Comparing before and after
    would miss a hook that chose the value already in force."""
    import matplotlib

    class Recording(matplotlib.RcParams):
        def __setitem__(self, key, value):
            super().__setitem__(key, value)
            written.add(key)

    return Recording


def before_settings(hooks: list[ResolvedHook] | None = None) -> dict[str, Any]:
    """The rcParams the "before" hooks set, in order; ``{}`` without any.

    The hooks run inside an ``rc_context``, so matplotlib's own settings are
    untouched afterwards. Draw inside ``scistacklog.figures.figure_session``
    of the result."""
    if hooks is None:
        hooks = resolve_hooks()
    before = [h for h in hooks if h.when == BEFORE]
    if not before:
        return {}
    key = tuple((h.function, id(h.fn), json.dumps(h.options, sort_keys=True)) for h in before)
    if key in _BEFORE:
        return dict(_BEFORE[key])
    import matplotlib
    import matplotlib.pyplot as plt

    rc = matplotlib.rcParams
    written: set = set()
    with FIGURE_LOCK, plt.rc_context():
        plain = type(rc)
        rc.__class__ = _recording(written)
        try:
            for hook in before:
                seen = set(written)
                started = time.perf_counter()
                try:
                    hook.fn(**_call_options(hook))
                except Exception as exc:
                    Log.error(
                        "[figure-hooks] %s raised before drawing: %s: %s",
                        hook.function, type(exc).__name__, exc, layer=LAYER, exc_info=True,
                    )
                    raise FigureHookError(
                        f"The figure hook {hook.function} raised {type(exc).__name__}: {exc}"
                    ) from exc
                Log.info(
                    "[figure-hooks] %s (before drawing): %.3fs, set %s",
                    hook.function, time.perf_counter() - started,
                    sorted(written - seen) or "nothing new", layer=LAYER,
                )
        finally:
            rc.__class__ = plain
        # The backend belongs to the process, not to a figure's look.
        settings = {k: rc[k] for k in sorted(written) if k != "backend"}
    if not settings:
        Log.warn(
            "[figure-hooks] %s set no rcParams, so it changes nothing. A hook that edits "
            "the figure takes 'fig' and has no when = \"before\".",
            ", ".join(h.function for h in before), layer=LAYER,
        )
    _BEFORE[key] = settings
    return dict(settings)


def _is_matplotlib_figure(value: Any) -> bool:
    return hasattr(value, "savefig") and hasattr(value, "get_axes")


def _make_current(fig) -> None:
    """Make ``fig`` pyplot's current figure, so ``plt.gcf()`` in a hook is it.
    A figure pyplot does not manage (made with ``Figure()``) cannot be."""
    try:
        import matplotlib.pyplot as plt

        number = getattr(fig, "number", None)
        if number is not None and number in plt.get_fignums():
            plt.figure(number)
    except Exception:  # pragma: no cover - pyplot unavailable
        pass


def opted_out(fn: Any) -> bool:
    """Whether a ``plot_`` function opted out (``plot_x.figure_hooks = False``)."""
    inner = getattr(fn, "__wrapped__", fn)
    return getattr(fn, OPT_OUT_ATTR, getattr(inner, OPT_OUT_ATTR, True)) is False


def finish(fig, info: FigureInfo | None = None, *, hooks: list[ResolvedHook] | None = None,
           lookup: Callable[[str], Callable] | None = None):
    """Run the hooks on ``fig`` in order and return the finished figure.

    ``hooks`` defaults to the project's (:func:`resolve_hooks`). A plotly
    figure (or anything not matplotlib) is returned unchanged, with a note in
    the log: hooks are matplotlib only for now. The "before" hooks among them
    are not run here (:func:`before_settings`)."""
    if hooks is None:
        hooks = resolve_hooks(lookup=lookup)
    hooks = [h for h in hooks if h.when == AFTER]
    if not hooks:
        return fig
    info = info or FigureInfo()
    if not _is_matplotlib_figure(fig):
        Log.info(
            "[figure-hooks] %s: a %s figure, not matplotlib; %d hook(s) skipped",
            info.drawn_by or "figure", type(fig).__name__, len(hooks), layer=LAYER,
        )
        return fig
    for hook in hooks:
        _make_current(fig)
        kwargs = _call_options(hook)
        try:
            params = inspect.signature(hook.fn).parameters
        except (TypeError, ValueError):
            params = {}
        if CONTEXT_PARAM in params:
            kwargs[CONTEXT_PARAM] = info
        started = time.perf_counter()
        try:
            result = hook.fn(fig, **kwargs)
        except Exception as exc:
            Log.error(
                "[figure-hooks] %s raised on %s (%s): %s: %s",
                hook.function, info.drawn_by or "a figure", info.figure_key or "-",
                type(exc).__name__, exc, layer=LAYER, exc_info=True,
            )
            raise FigureHookError(
                f"The figure hook {hook.function} raised {type(exc).__name__}: {exc}"
            ) from exc
        elapsed = time.perf_counter() - started
        if result is not None and result is not fig:
            if not _is_matplotlib_figure(result):
                raise FigureHookError(
                    f"The figure hook {hook.function} returned {type(result).__name__}; a "
                    f"hook returns None (it edited the figure) or a matplotlib Figure."
                )
            Log.info("[figure-hooks] %s returned a replacement figure", hook.function, layer=LAYER)
            fig = result
        Log.info(
            "[figure-hooks] %s on %s (%s, %s): %.3fs, options %s",
            hook.function, info.drawn_by or "a figure", info.purpose,
            info.figure_key or "one figure", elapsed, hook.options or "defaults",
            layer=LAYER,
        )
    return fig


#: The ``plot_`` endpoints already told that hooks skip them (one note per
#: function per process, not one per combo or per run).
_SKIP_NOTED: set[str] = set()


def note_skipped_language(fn_name: str, language: str) -> bool:
    """Log that the project's hooks do NOT run on ``fn_name``'s figures.

    Hooks are Python functions taking a matplotlib ``fig``; a figure drawn in
    another language (MATLAB) is saved there, so nothing finishes it. Without
    this note a project-wide branding hook would quietly leave those files
    unbranded. Reads the config only (no hook is imported). Returns whether a
    note was logged; once per function per process."""
    from scifor.project.figure_hooks import project_hooks

    try:
        hooks = project_hooks()
    except Exception as exc:  # pragma: no cover - a config read failing is reported elsewhere
        Log.debug("[figure-hooks] could not read hooks for %s: %s", fn_name, exc, layer=LAYER)
        return False
    if not hooks or fn_name in _SKIP_NOTED:
        return False
    _SKIP_NOTED.add(fn_name)
    names = ", ".join(h.function for h in hooks)
    Log.warn(
        "[figure-hooks] %s is a %s plot_ function: the project's figure hooks (%s) "
        "run on matplotlib figures only, so its figures are saved WITHOUT them.",
        fn_name, language, names, layer=LAYER,
    )
    return True


def apply_figure_hooks(fig, **info):
    """The project's hooks on a figure you made yourself (a script, a
    notebook). ``info`` fills :class:`FigureInfo` (``drawn_by``, ``path``…)."""
    return finish(fig, FigureInfo(**info))


# ---------------------------------------------------------------------------
# Identity: a hook change re-renders figures
# ---------------------------------------------------------------------------

_DIGESTS: dict[tuple, str] = {}


def hooks_digest(hooks: list[ResolvedHook] | None = None) -> str | None:
    """A digest of the active hooks (:func:`stamp_entries`), or None when
    there are none. Folded into a ``plot_`` function's code hash
    (``foreach_config._compute_fn_hash``), so changing a hook or its options
    marks figure endpoints stale and nothing else."""
    if hooks is None:
        try:
            hooks = resolve_hooks()
        except FigureHookError as exc:
            # Unresolvable hooks fail the run itself (`finish`); identity must
            # still be computable for status checks.
            Log.warn("[figure-hooks] identity without the hooks: %s", exc, layer=LAYER)
            return None
    if not hooks:
        return None
    key = tuple((h.function, id(h.fn), json.dumps(h.options, sort_keys=True), h.when) for h in hooks)
    if key not in _DIGESTS:
        parts = stamp_entries(hooks)
        _DIGESTS[key] = hashlib.sha256(
            json.dumps(parts, sort_keys=True, default=str).encode()
        ).hexdigest()
    return _DIGESTS[key]


def stamp_entries(hooks: list[ResolvedHook] | None) -> list[dict]:
    """``[{function, hash, options}]`` for an artifact's provenance stamp and
    the figure's identity. ``when`` is stated only for a "before" hook, so a
    list without one keeps the digest it always had (no figure goes stale)."""
    from scicanonicalhash import compute_function_hash

    return [
        {
            "function": h.function,
            "hash": compute_function_hash(h.fn),
            "options": h.options,
            **({} if h.when == AFTER else {"when": h.when}),
        }
        for h in hooks or []
    ]


#: ``{function name: [{function, hash, options}]}``: the hooks the last run of
#: each ``plot_`` function applied, read when its artifact is stamped (the
#: stamp is written after the call, in the save phase).
_APPLIED: dict[str, list[dict]] = {}


def record_applied(fn_name: str, hooks: list[ResolvedHook] | None) -> None:
    _APPLIED[fn_name] = stamp_entries(hooks) if hooks else []


def applied_for(fn_name: str) -> list[dict]:
    """The hooks the last run of ``fn_name`` applied (for its stamp)."""
    return list(_APPLIED.get(fn_name, []))


# ---------------------------------------------------------------------------
# The "New hook" template
# ---------------------------------------------------------------------------

_TEMPLATE = '''\
"""{name}: a figure hook. It finishes every figure (built-in kinds, plot types,
pipeline plot_ endpoints) before it is shown or saved. List it in
scistack.toml to turn it on:

    [[figure_hooks]]
    function = "{name}"
"""

from pathlib import Path

import matplotlib.figure
import matplotlib.font_manager as fm
import matplotlib.text

TEXT_COLOR = "#6e6259"


def {name}(fig, context=None, font_family: str = "", font_dir: str = "",
           title_size: float = 0.0, label_size: float = 0.0, text_color: str = TEXT_COLOR,
           remove_suptitle: bool = False):
    """Fonts, sizes and colours for every figure (shown in Plot Studio)."""
    # Everything is set on the FINISHED figure, so it works the same in Plot
    # Studio, in a pipeline run and in a script. (Setting plt.rcParams here
    # would be too late: the figure is already drawn. A function that sets them
    # takes no fig, and is listed with when = "before".)
    if font_dir:
        for font_file in Path(font_dir).glob("*.otf"):
            fm.fontManager.addfont(str(font_file))
    for text in fig.findobj(matplotlib.text.Text):
        if font_family:
            text.set_fontfamily(font_family)
        if text_color:
            text.set_color(text_color)
    for ax in fig.get_axes():
        if title_size:
            ax.title.set_fontsize(title_size)
        if label_size:
            ax.xaxis.label.set_fontsize(label_size)
            ax.yaxis.label.set_fontsize(label_size)
        if text_color:
            ax.tick_params(axis="both", colors=text_color)
        legend = ax.get_legend()
        if legend is not None:
            legend.get_frame().set_edgecolor(text_color or "black")
    if remove_suptitle and fig._suptitle is not None:
        fig._suptitle.remove()
    # `context` says what this figure is: context.drawn_by, context.figure_key,
    # context.path (None in a preview), context.purpose.
'''


def template_source(name: str) -> str:
    """The source "New hook" writes for a hook called ``name``."""
    if not name.isidentifier() or name.startswith(("plot_", "stat_", "_")):
        raise ValueError(
            f"{name!r} is not a hook name: it must be a Python name, not starting with "
            f"'plot_', 'stat_' or '_' (for example apply_branding)."
        )
    return _TEMPLATE.format(name=name)
