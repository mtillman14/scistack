"""Figure hooks: ``[[figure_hooks]]`` in the project config, the ONE owner of its grammar.

A figure hook is a function that runs on every finished figure (built-in
kinds, user plot types, hand-written ``plot_`` endpoints) before it is shown
or saved, such as organisation branding
(``.claude/plan-plot-types-first-class.md``):

.. code-block:: toml

    # scistack.toml
    [[figure_hooks]]                         # runs top to bottom
    function = "sralab_brand.apply_branding" # the function's recorded name
    font_dir = "{root}/branding/fonts"       # any option it declares

    [[figure_hooks]]
    function = "sralab_brand.set_fonts"      # sets plt.rcParams
    when = "before"                          # runs before the figure is drawn

``function`` names the hook as the project records function names
(``scifor.project.names``: ``lib.fn`` for a library's, ``fn`` for the
project's own). ``when`` is ``"after"`` (the default: the hook edits the
finished figure) or ``"before"`` (it sets matplotlib's rcParams, and the
figure is drawn with them). Every other key is an option, passed as a keyword
argument.

This module reads, checks the SHAPE of, and writes the list. Calling the
hooks is ``scidb.figure_hooks``; showing their options as controls is
scistackplot's (``custom.inspect_function``). Read like ``[colors]``: live,
through :func:`scifor.project.schema_order.locate_config`, cached on the
file's mtime.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from scistacklog import Log

from .aliases import _toml_key, _toml_str
from .config import read_scistack_section

#: The array of tables holding the hooks.
SECTION = "figure_hooks"

#: The key naming the function, and the one saying when it runs; every other
#: key is an option.
FUNCTION_KEY = "function"
WHEN_KEY = "when"

BEFORE, AFTER = "before", "after"
#: When a hook may run: before the figure is drawn, or on the finished one.
PHASES = (BEFORE, AFTER)

#: Option values a hook may be given: what TOML and JSON both carry.
_SCALARS = (bool, int, float, str)


@dataclass(frozen=True)
class FigureHook:
    """One ``[[figure_hooks]]`` entry."""

    function: str
    options: dict[str, Any] = field(default_factory=dict)
    #: One of :data:`PHASES`. Another value is kept as written, and refused by
    #: name when the hooks are resolved (``scidb.figure_hooks``): dropping the
    #: entry would leave figures silently unbranded.
    when: str = AFTER

    def to_dict(self) -> dict:
        when = {} if self.when == AFTER else {WHEN_KEY: self.when}
        return {FUNCTION_KEY: self.function, **when, **self.options}


def normalize(raw: Any, *, where: str = SECTION) -> list[FigureHook]:
    """``[[figure_hooks]]`` as a list of :class:`FigureHook`, dropping (and
    logging) what is not a hook: an entry that is not a table, has no
    function name, or an option whose value is not a scalar."""
    if raw is None:
        return []
    if not isinstance(raw, list):
        Log.warn(f"[figure-hooks] {where} must be a list of [[{where}]] tables, got {type(raw).__name__}; ignored")
        return []
    hooks: list[FigureHook] = []
    for index, entry in enumerate(raw):
        if not isinstance(entry, dict):
            Log.warn(f"[figure-hooks] {where}[{index}] is not a table; ignored")
            continue
        function = entry.get(FUNCTION_KEY)
        if not isinstance(function, str) or not function.strip():
            Log.warn(f"[figure-hooks] {where}[{index}] has no {FUNCTION_KEY} = \"...\"; ignored")
            continue
        options: dict[str, Any] = {}
        for key, value in entry.items():
            if key in (FUNCTION_KEY, WHEN_KEY):
                continue
            if isinstance(value, _SCALARS):
                options[str(key)] = value
            else:
                Log.warn(
                    f"[figure-hooks] {function}: option {key!r} is a {type(value).__name__}; "
                    f"only text, numbers and true/false are passed. Ignored."
                )
        when = str(entry.get(WHEN_KEY, AFTER)).strip().lower()
        hooks.append(FigureHook(function=function.strip(), options=options, when=when))
    return hooks


_cache: dict[str, tuple[float, list[FigureHook]]] = {}


def hooks_in(config: Path) -> list[FigureHook]:
    """The hooks declared in *config*, cached on its mtime, logged once per read."""
    key = str(config)
    try:
        mtime = config.stat().st_mtime
    except OSError:
        mtime = 0.0
    cached = _cache.get(key)
    if cached is not None and cached[0] == mtime:
        return cached[1]
    section = read_scistack_section(config) or {}
    hooks = normalize(section.get(SECTION))
    Log.info(
        f"[figure-hooks] {config}: "
        + (", ".join(f"{h.function}({', '.join(h.options) or 'defaults'}; {h.when})" for h in hooks) or "none")
    )
    _cache[key] = (mtime, hooks)
    return hooks


def project_hooks() -> list[FigureHook]:
    """The hooks of THIS process's project, read live."""
    from .schema_order import locate_config

    config = locate_config()
    if config is None:
        return []
    return hooks_in(config)


def clear_cache() -> None:
    """Forget every parsed config. For tests, and for a project switch."""
    _cache.clear()


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------


def render_figure_hooks_table(raw: Any) -> str:
    """``[[figure_hooks]]`` as TOML text ("" when there are none). Through
    :func:`normalize` first, so the file never holds what the reader drops.
    Tables only, so the caller emits it after every top-level key."""
    blocks = []
    for hook in normalize(raw):
        lines = [f"[[{SECTION}]]", f"{FUNCTION_KEY} = {_toml_str(hook.function)}"]
        if hook.when != AFTER:
            lines.append(f"{WHEN_KEY} = {_toml_str(hook.when)}")
        for key, value in hook.options.items():
            lines.append(f"{_toml_key(key)} = {_toml_value(value)}")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks) + ("\n" if blocks else "")


def _toml_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return repr(value)
    return _toml_str(str(value))


def with_hooks(hooks: "list[FigureHook] | list[dict]") -> list[dict]:
    """The list as it is stored in the config section (``to_dict`` of each),
    normalised: the one shape the GUI's writer hands to ``config_file``."""
    raw = [h.to_dict() if isinstance(h, FigureHook) else h for h in hooks]
    return [h.to_dict() for h in normalize(raw)]
